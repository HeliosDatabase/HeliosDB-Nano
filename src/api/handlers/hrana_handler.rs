//! Hrana / libSQL HTTP v2 pipeline protocol handler (`GET /v2`, `POST /v2/pipeline`).
//!
//! Implements the stateless and baton-stateful Hrana v2/v3 HTTP pipeline wire format
//! used by `@libsql/client`, Drizzle libSQL HTTP, and serverless edge clients:
//! - `execute`, `batch` (with `ok`/`error`/`not`/`and`/`or`/`is_autocommit` conditions),
//!   `sequence`, `describe`, `store_sql`, `close_sql`, `get_autocommit`, and `close`
//! - Single-use rotated `baton` tokens bound to `(engine_instance, authenticated_role, SessionId)`
//!   with idle-TTL eviction so interactive `BEGIN` ... `COMMIT` / `ROLLBACK` transactions work
//!   across HTTP round-trips without leaking sessions or crossing principals
//! - Full role grant, row-level security (RLS), and tamper-evident audit enforcement

use axum::{extract::State, http::HeaderMap, Json};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use dashmap::DashMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use crate::api::{caller::Caller, models::ApiError, server::AppState};
use crate::session::{IsolationLevel, SessionId};
use crate::{DataType, Error, Value};

const MAX_ACTIVE_BATONS: usize = 1024;
const BATON_IDLE_TTL: Duration = Duration::from_secs(300);

struct BatonSession {
    db_instance_id: u64,
    db: std::sync::Weak<crate::EmbeddedDatabase>,
    sid: SessionId,
    pid: i32,
    owner_role: Option<String>,
    /// Whom the token of the request that opened the stream names.
    caller: Caller,
    catalog_role: Option<String>,
    stored_sql: HashMap<i32, String>,
    last_used: Instant,
}

impl Drop for BatonSession {
    fn drop(&mut self) {
        if let Some(db) = self.db.upgrade() {
            let _ = db.destroy_session(self.sid);
        }
    }
}

fn baton_registry() -> &'static DashMap<String, Arc<Mutex<BatonSession>>> {
    static REGISTRY: OnceLock<DashMap<String, Arc<Mutex<BatonSession>>>> = OnceLock::new();
    REGISTRY.get_or_init(DashMap::new)
}

fn reap_expired_batons() {
    let reg = baton_registry();
    let now = Instant::now();
    reg.retain(|_, entry| now.duration_since(entry.lock().last_used) < BATON_IDLE_TTL);
}

/// `GET /v2` — Hrana server version and supported protocol identifiers.
pub async fn server_info() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "version": env!("CARGO_PKG_VERSION"),
        "protocols": ["hrana2", "hrana3"]
    }))
}

#[derive(Debug, Deserialize)]
pub struct PipelineRequest {
    #[serde(default)]
    pub baton: Option<String>,
    pub requests: Vec<StreamRequest>,
}

#[derive(Debug, Serialize)]
pub struct PipelineResponse {
    pub baton: Option<String>,
    pub base_url: Option<String>,
    pub results: Vec<StreamResult>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamRequest {
    Close,
    Execute {
        stmt: HranaStmt,
    },
    Batch {
        batch: HranaBatch,
    },
    Sequence {
        #[serde(default)]
        sql: Option<String>,
        #[serde(default)]
        sql_id: Option<i32>,
    },
    Describe {
        #[serde(default)]
        sql: Option<String>,
        #[serde(default)]
        sql_id: Option<i32>,
    },
    StoreSql {
        sql_id: i32,
        sql: String,
    },
    CloseSql {
        sql_id: i32,
    },
    GetAutocommit,
    /// Hrana v3 streaming cursor requests (fail-closed `HRANA_UNSUPPORTED`).
    OpenCursor,
    CloseCursor,
    FetchCursor,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HranaStmt {
    #[serde(default)]
    pub sql: Option<String>,
    #[serde(default)]
    pub sql_id: Option<i32>,
    #[serde(default)]
    pub args: Vec<HranaValue>,
    #[serde(default)]
    pub named_args: Vec<HranaNamedArg>,
    #[serde(default)]
    pub want_rows: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HranaNamedArg {
    pub name: String,
    pub value: HranaValue,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HranaValue {
    Null,
    Integer { value: String },
    Float { value: f64 },
    Text { value: String },
    Blob { base64: String },
}

#[derive(Debug, Clone, Deserialize)]
pub struct HranaBatch {
    pub steps: Vec<HranaBatchStep>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HranaBatchStep {
    #[serde(default)]
    pub condition: Option<HranaBatchCond>,
    pub stmt: HranaStmt,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HranaBatchCond {
    Ok { step: usize },
    Error { step: usize },
    Not { cond: Box<HranaBatchCond> },
    And { conds: Vec<HranaBatchCond> },
    Or { conds: Vec<HranaBatchCond> },
    IsAutocommit,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamResult {
    Ok { response: StreamResponse },
    Error { error: HranaError },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamResponse {
    Close,
    Execute { result: HranaStmtResult },
    Batch { result: HranaBatchResult },
    Sequence,
    Describe { result: HranaDescribeResult },
    StoreSql,
    CloseSql,
    GetAutocommit { is_autocommit: bool },
}

#[derive(Debug, Clone, Serialize)]
pub struct HranaError {
    pub message: String,
    pub code: String,
}

#[derive(Debug, Serialize)]
pub struct HranaCol {
    pub name: Option<String>,
    pub decltype: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct HranaStmtResult {
    pub cols: Vec<HranaCol>,
    pub rows: Vec<Vec<HranaValue>>,
    pub affected_row_count: u64,
    pub last_insert_rowid: Option<String>,
    pub replication_index: Option<String>,
    pub rows_read: u64,
    pub rows_written: u64,
}

#[derive(Debug, Serialize)]
pub struct HranaBatchResult {
    pub step_results: Vec<Option<HranaStmtResult>>,
    pub step_errors: Vec<Option<HranaError>>,
}

#[derive(Debug, Serialize)]
pub struct HranaDescribeParam {
    pub name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct HranaDescribeResult {
    pub params: Vec<HranaDescribeParam>,
    pub cols: Vec<HranaCol>,
    pub is_explain: bool,
    pub is_readonly: bool,
}

fn resolve_branch(headers: &HeaderMap, db: &crate::EmbeddedDatabase) -> Result<String, ApiError> {
    if let Some(name) = crate::api::protocol_common::extract_branch_header(headers)? {
        if name != "main" && !db.storage.active_branch_exists(&name) {
            return Err(ApiError::from(Error::branch_not_active(&name)));
        }
        return Ok(name);
    }
    Ok("main".to_string())
}

fn open_baton_session(
    db: &Arc<crate::EmbeddedDatabase>,
    branch_name: &str,
    role: Option<&str>,
    caller: Caller,
) -> Result<BatonSession, ApiError> {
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
        let created = db
            .create_session(role.unwrap_or("heliosdb"), IsolationLevel::ReadCommitted)
            .map_err(ApiError::from)?;
        if role.is_some() {
            db.set_session_login_user(created, None).map_err(ApiError::from)?;
        }
        created
    };
    let _ = db.set_session_surface_override(sid, "http", "hrana");
    let _ = db.set_session_database_name(sid, "heliosdb");
    let pid = db.session_backend_pid(sid).unwrap_or(0);
    if let Ok(lock) = db.session_manager.get_session(sid) {
        let scoped = Arc::clone(&lock.read().scoped);
        let _ = scoped.arm_cancel(rand::random());
        db.storage
            .bind_session_branch(&scoped, branch_name)
            .map_err(ApiError::from)?;
    }
    Ok(BatonSession {
        db_instance_id: db.storage.instance_id(),
        db: Arc::downgrade(db),
        sid,
        pid,
        owner_role: role.map(ToOwned::to_owned),
        caller,
        catalog_role,
        stored_sql: HashMap::new(),
        last_used: Instant::now(),
    })
}

fn hrana_to_value(hv: &HranaValue) -> Result<Value, HranaError> {
    match hv {
        HranaValue::Null => Ok(Value::Null),
        HranaValue::Integer { value } => value.trim().parse::<i64>().map(Value::Int8).map_err(|e| HranaError {
            message: format!("invalid integer parameter '{value}': {e}"),
            code: "22P02".to_string(),
        }),
        HranaValue::Float { value } => Ok(Value::Float8(*value)),
        HranaValue::Text { value } => Ok(Value::String(value.clone())),
        HranaValue::Blob { base64 } => BASE64.decode(base64.trim()).map(Value::Bytes).map_err(|e| HranaError {
            message: format!("invalid base64 blob parameter: {e}"),
            code: "22P02".to_string(),
        }),
    }
}

fn value_to_hrana(v: &Value) -> HranaValue {
    match v {
        Value::Null => HranaValue::Null,
        Value::Boolean(b) => HranaValue::Integer {
            value: if *b { "1".to_string() } else { "0".to_string() },
        },
        Value::Int2(n) => HranaValue::Integer { value: n.to_string() },
        Value::Int4(n) => HranaValue::Integer { value: n.to_string() },
        Value::Int8(n) => HranaValue::Integer { value: n.to_string() },
        Value::Float4(f) => {
            let v64 = f64::from(*f);
            if v64.is_finite() {
                HranaValue::Float { value: v64 }
            } else {
                HranaValue::Text { value: f.to_string() }
            }
        }
        Value::Float8(f) => {
            if f.is_finite() {
                HranaValue::Float { value: *f }
            } else {
                HranaValue::Text { value: f.to_string() }
            }
        }
        Value::Bytes(bytes) => HranaValue::Blob {
            base64: BASE64.encode(bytes),
        },
        Value::String(s) => HranaValue::Text { value: s.clone() },
        other => HranaValue::Text {
            value: other.to_string(),
        },
    }
}

fn decltype_for(dt: &DataType) -> &'static str {
    match dt {
        DataType::Boolean => "BOOLEAN",
        DataType::Int2 => "SMALLINT",
        DataType::Int4 => "INTEGER",
        DataType::Int8 => "BIGINT",
        DataType::Float4 => "REAL",
        DataType::Float8 => "DOUBLE PRECISION",
        DataType::Numeric => "NUMERIC",
        DataType::Text | DataType::Varchar(_) | DataType::Char(_) => "TEXT",
        DataType::Bytea => "BLOB",
        DataType::Date => "DATE",
        DataType::Time => "TIME",
        DataType::Timestamp => "TIMESTAMP",
        DataType::Timestamptz => "TIMESTAMPTZ",
        DataType::Interval => "INTERVAL",
        DataType::Uuid => "UUID",
        DataType::Json => "JSON",
        DataType::Jsonb => "JSONB",
        DataType::Vector(_) => "VECTOR",
        DataType::Array(_) => "ARRAY",
        _ => "TEXT",
    }
}

fn hrana_error_from_engine(err: &Error) -> HranaError {
    let code = crate::protocol::postgres::handler::sqlstate_for_error(err).to_string();
    HranaError {
        message: err.to_string(),
        code,
    }
}

fn resolve_stmt_sql<'a>(
    sql: Option<&'a str>,
    sql_id: Option<i32>,
    stored: &'a HashMap<i32, String>,
) -> Result<&'a str, HranaError> {
    match (sql, sql_id) {
        (Some(_), Some(_)) => Err(HranaError {
            message: "statement cannot specify both 'sql' and 'sql_id'".to_string(),
            code: "42601".to_string(),
        }),
        (Some(s), None) => Ok(s),
        (None, Some(id)) => stored.get(&id).map(String::as_str).ok_or_else(|| HranaError {
            message: format!("stored SQL id {id} not found in stream"),
            code: "26000".to_string(),
        }),
        (None, None) => Err(HranaError {
            message: "statement requires either 'sql' or 'sql_id'".to_string(),
            code: "42601".to_string(),
        }),
    }
}

/// Bind positional (`?`, `?1`, `$1`) and named (`:name`, `@name`, `$name`) Hrana arguments,
/// rewriting `?` and named placeholders outside quotes/comments into `$N` parameters.
fn prepare_hrana_sql_and_params(raw_sql: &str, stmt: &HranaStmt) -> Result<(String, Vec<Value>), HranaError> {
    let mut positional = Vec::with_capacity(stmt.args.len());
    for arg in &stmt.args {
        positional.push(hrana_to_value(arg)?);
    }
    if stmt.named_args.is_empty() && !raw_sql.contains('?') {
        return Ok((raw_sql.to_string(), positional));
    }

    let mut named_map: HashMap<String, Value> = HashMap::with_capacity(stmt.named_args.len());
    for na in &stmt.named_args {
        let trimmed = na.name.trim_start_matches([':', '@', '$']).to_string();
        named_map.insert(trimmed, hrana_to_value(&na.value)?);
    }
    let mut named_slots: HashMap<String, usize> = HashMap::with_capacity(stmt.named_args.len());

    let bytes = raw_sql.as_bytes();
    let mut out = String::with_capacity(raw_sql.len() + 16);
    let mut bound: Vec<Value> = positional;
    let mut next_qmark_idx = 0usize;
    let mut i = 0usize;

    while let Some(&b) = bytes.get(i) {
        if b == b'\'' || b == b'"' {
            let quote = b;
            let start = i;
            i += 1;
            while let Some(&c) = bytes.get(i) {
                if c == quote {
                    if bytes.get(i + 1) == Some(&quote) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            if let Some(slice) = raw_sql.get(start..i) {
                out.push_str(slice);
            }
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            let start = i;
            while bytes.get(i).is_some_and(|c| *c != b'\n') {
                i += 1;
            }
            if let Some(slice) = raw_sql.get(start..i) {
                out.push_str(slice);
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let start = i;
            i += 2;
            while i < bytes.len() && !(bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/')) {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            if let Some(slice) = raw_sql.get(start..i) {
                out.push_str(slice);
            }
            continue;
        }
        if b == b'?' && bytes.get(i + 1) != Some(&b'|') && bytes.get(i + 1) != Some(&b'&') {
            let prev = i.checked_sub(1).and_then(|p| bytes.get(p)).copied();
            if prev == Some(b'?') {
                out.push('?');
                i += 1;
                continue;
            }
            let mut j = i + 1;
            while bytes.get(j).is_some_and(u8::is_ascii_digit) {
                j += 1;
            }
            if j > i + 1 {
                let num_str = raw_sql.get(i + 1..j).unwrap_or("1");
                let idx1 = num_str.parse::<usize>().unwrap_or(0);
                if idx1 == 0 || idx1 > bound.len() {
                    return Err(HranaError {
                        message: format!("missing positional argument ?{idx1}"),
                        code: "08P01".to_string(),
                    });
                }
                out.push('$');
                out.push_str(&idx1.to_string());
                i = j;
                continue;
            }
            let slot = next_qmark_idx + 1;
            if slot > bound.len() {
                return Err(HranaError {
                    message: format!("not enough positional arguments for placeholder #{slot}"),
                    code: "08P01".to_string(),
                });
            }
            next_qmark_idx += 1;
            out.push('$');
            out.push_str(&slot.to_string());
            i += 1;
            continue;
        }
        if matches!(b, b':' | b'@' | b'$')
            && !(b == b':'
                && (bytes.get(i + 1) == Some(&b':') || i.checked_sub(1).and_then(|p| bytes.get(p)) == Some(&b':')))
            && bytes.get(i + 1).is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
        {
            let mut j = i + 1;
            while bytes.get(j).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_') {
                j += 1;
            }
            let name = raw_sql.get(i + 1..j).unwrap_or("");
            if let Some(val) = named_map.get(name) {
                let slot = if let Some(&existing) = named_slots.get(name) {
                    existing
                } else {
                    bound.push(val.clone());
                    let s = bound.len();
                    named_slots.insert(name.to_string(), s);
                    s
                };
                out.push('$');
                out.push_str(&slot.to_string());
                i = j;
                continue;
            }
        }

        if let Some(ch) = raw_sql.get(i..).and_then(|s| s.chars().next()) {
            out.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }

    Ok((out, bound))
}

fn is_autocommit_session(db: &crate::EmbeddedDatabase, sid: SessionId) -> bool {
    !db.session_has_open_transaction(sid)
}

fn statement_returns_rows(sql: &str) -> bool {
    let trimmed = crate::protocol::mysql::translator::skip_leading_comments(sql).trim();
    if trimmed.is_empty() {
        return false;
    }
    let upper = trimmed.to_ascii_uppercase();
    for prefix in ["SELECT", "WITH", "SHOW", "EXPLAIN", "VALUES", "TABLE", "PRAGMA"] {
        if let Some(rest) = upper.strip_prefix(prefix) {
            if rest.is_empty() || rest.starts_with(|c: char| c.is_ascii_whitespace() || c == '(') {
                return true;
            }
        }
    }
    upper.contains(" RETURNING ") || upper.ends_with(" RETURNING *")
}

fn record_hrana_audit(pid: i32, role: Option<&str>, branch: &str, sql: &str, outcome: &str, rows: u64) {
    if crate::audit::sink::active().is_none() {
        return;
    }
    let ctx = crate::audit::sink::Context {
        session: u64::try_from(pid).unwrap_or(0),
        role: role.unwrap_or("heliosdb").to_string(),
        client: "http-hrana".to_string(),
        database: "heliosdb".to_string(),
        branch: branch.to_string(),
    };
    let _ = crate::audit::sink::record_statement(&ctx, sql, outcome, rows);
}

fn run_one_hrana_stmt(
    db: &crate::EmbeddedDatabase,
    sid: SessionId,
    pid: i32,
    owner_role: Option<&str>,
    catalog_role: Option<&str>,
    branch: &str,
    stored_sql: &HashMap<i32, String>,
    stmt: &HranaStmt,
) -> Result<HranaStmtResult, HranaError> {
    let raw_sql = resolve_stmt_sql(stmt.sql.as_deref(), stmt.sql_id, stored_sql)?;
    if let Err(e) = crate::audit::sink::preflight(crate::audit::sink::recorded_class(raw_sql)) {
        return Err(HranaError {
            message: e.to_string(),
            code: "58030".to_string(),
        });
    }
    let (rewritten_sql, params) = prepare_hrana_sql_and_params(raw_sql, stmt)?;
    let want_rows = stmt.want_rows.unwrap_or(true);
    let _pin = catalog_role.map(crate::privileges::request::pin_account);

    let upper_start = rewritten_sql.trim_start().to_ascii_uppercase();
    let is_insert = upper_start.starts_with("INSERT");
    let prev_lastval = if is_insert {
        db.session_manager
            .get_session(sid)
            .ok()
            .and_then(|l| l.read().scoped.lastval())
    } else {
        None
    };

    if let Some((pragma_name, pragma_arg)) = crate::sql::sqlite_compat::parse_pragma(&rewritten_sql) {
        if pragma_name.eq_ignore_ascii_case("table_info") {
            let table = pragma_arg
                .unwrap_or_default()
                .trim()
                .trim_matches(|c| c == '\'' || c == '"' || c == '`')
                .to_string();
            let cols = vec![
                HranaCol { name: Some("cid".to_string()), decltype: Some("INTEGER".to_string()) },
                HranaCol { name: Some("name".to_string()), decltype: Some("TEXT".to_string()) },
                HranaCol { name: Some("type".to_string()), decltype: Some("TEXT".to_string()) },
                HranaCol { name: Some("notnull".to_string()), decltype: Some("INTEGER".to_string()) },
                HranaCol { name: Some("dflt_value".to_string()), decltype: Some("TEXT".to_string()) },
                HranaCol { name: Some("pk".to_string()), decltype: Some("INTEGER".to_string()) },
            ];
            let rows_res = if table.is_empty() {
                Ok(Vec::new())
            } else {
                db.with_request_branch_scope(branch, || {
                    if catalog_role.is_some() {
                        crate::privileges::gate::check_relation(&db.storage, &table, "SELECT", &[])?;
                    }
                    let catalog = db.storage.catalog();
                    let schema = catalog.get_table_schema(&table)?;
                    let mut out_rows = Vec::with_capacity(schema.columns.len());
                    for (idx, col) in schema.columns.iter().enumerate() {
                        out_rows.push(vec![
                            HranaValue::Integer { value: idx.to_string() },
                            HranaValue::Text { value: col.name.clone() },
                            HranaValue::Text { value: decltype_for(&col.data_type).to_string() },
                            HranaValue::Integer { value: if col.nullable { "0" } else { "1" }.to_string() },
                            match col.default_expr {
                                Some(ref d) => HranaValue::Text { value: d.clone() },
                                None => HranaValue::Null,
                            },
                            HranaValue::Integer { value: if col.primary_key { "1" } else { "0" }.to_string() },
                        ]);
                    }
                    Ok(out_rows)
                })
            };
            return match rows_res {
                Ok(rows) => {
                    let row_count = rows.len() as u64;
                    record_hrana_audit(pid, owner_role, branch, raw_sql, "ok", row_count);
                    Ok(HranaStmtResult {
                        cols,
                        rows: if want_rows { rows } else { Vec::new() },
                        affected_row_count: 0,
                        last_insert_rowid: None,
                        replication_index: Some(db.storage.current_wal_lsn().to_string()),
                        rows_read: row_count,
                        rows_written: 0,
                    })
                }
                Err(e) => {
                    let herr = hrana_error_from_engine(&e);
                    record_hrana_audit(pid, owner_role, branch, raw_sql, &herr.code, 0);
                    Err(herr)
                }
            };
        }
        record_hrana_audit(pid, owner_role, branch, raw_sql, "ok", 0);
        return Ok(HranaStmtResult {
            cols: Vec::new(),
            rows: Vec::new(),
            affected_row_count: 0,
            last_insert_rowid: None,
            replication_index: Some(db.storage.current_wal_lsn().to_string()),
            rows_read: 0,
            rows_written: 0,
        });
    }

    if statement_returns_rows(&rewritten_sql) {
        let res = if params.is_empty() {
            db.query_with_schema_for_session(sid, &rewritten_sql)
        } else {
            db.query_params_with_schema_for_session(sid, &rewritten_sql, &params)
        };
        match res {
            Ok((tuples, schema)) => {
                let row_count = tuples.len() as u64;
                record_hrana_audit(pid, owner_role, branch, raw_sql, "ok", row_count);
                let cols = schema
                    .columns
                    .iter()
                    .map(|c| HranaCol {
                        name: Some(c.name.clone()),
                        decltype: Some(decltype_for(&c.data_type).to_string()),
                    })
                    .collect();
                let rows = if want_rows {
                    tuples
                        .iter()
                        .map(|t| t.values.iter().map(value_to_hrana).collect())
                        .collect()
                } else {
                    Vec::new()
                };
                let is_dml_returning =
                    is_insert || upper_start.starts_with("UPDATE") || upper_start.starts_with("DELETE");
                let last_insert_rowid = if is_insert {
                    db.session_manager
                        .get_session(sid)
                        .ok()
                        .and_then(|l| l.read().scoped.lastval())
                        .filter(|v| Some(*v) != prev_lastval || row_count > 0)
                        .map(|v| v.to_string())
                } else {
                    None
                };
                let affected_row_count = if is_dml_returning { row_count } else { 0 };
                Ok(HranaStmtResult {
                    cols,
                    rows,
                    affected_row_count,
                    last_insert_rowid,
                    replication_index: Some(db.storage.current_wal_lsn().to_string()),
                    rows_read: if is_dml_returning { 0 } else { row_count },
                    rows_written: affected_row_count,
                })
            }
            Err(e) => {
                let herr = hrana_error_from_engine(&e);
                record_hrana_audit(pid, owner_role, branch, raw_sql, &herr.code, 0);
                Err(herr)
            }
        }
    } else {
        let res = if params.is_empty() {
            db.execute_for_session(sid, &rewritten_sql)
        } else {
            db.execute_params_for_session(sid, &rewritten_sql, &params)
        };
        match res {
            Ok(affected) => {
                record_hrana_audit(pid, owner_role, branch, raw_sql, "ok", affected);
                let last_insert_rowid = if is_insert {
                    db.session_manager
                        .get_session(sid)
                        .ok()
                        .and_then(|l| l.read().scoped.lastval())
                        .filter(|v| Some(*v) != prev_lastval || affected > 0)
                        .map(|v| v.to_string())
                } else {
                    None
                };
                Ok(HranaStmtResult {
                    cols: Vec::new(),
                    rows: Vec::new(),
                    affected_row_count: affected,
                    last_insert_rowid,
                    replication_index: Some(db.storage.current_wal_lsn().to_string()),
                    rows_read: 0,
                    rows_written: affected,
                })
            }
            Err(e) => {
                let herr = hrana_error_from_engine(&e);
                record_hrana_audit(pid, owner_role, branch, raw_sql, &herr.code, 0);
                Err(herr)
            }
        }
    }
}

fn eval_batch_cond(
    cond: &HranaBatchCond,
    step_results: &[Option<HranaStmtResult>],
    step_errors: &[Option<HranaError>],
    db: &crate::EmbeddedDatabase,
    sid: SessionId,
) -> bool {
    match cond {
        HranaBatchCond::Ok { step } => step_results.get(*step).is_some_and(Option::is_some),
        HranaBatchCond::Error { step } => step_errors.get(*step).is_some_and(Option::is_some),
        HranaBatchCond::Not { cond } => !eval_batch_cond(cond, step_results, step_errors, db, sid),
        HranaBatchCond::And { conds } => conds
            .iter()
            .all(|c| eval_batch_cond(c, step_results, step_errors, db, sid)),
        HranaBatchCond::Or { conds } => conds
            .iter()
            .any(|c| eval_batch_cond(c, step_results, step_errors, db, sid)),
        HranaBatchCond::IsAutocommit => is_autocommit_session(db, sid),
    }
}

fn describe_hrana_sql(
    db: &crate::EmbeddedDatabase,
    branch: &str,
    catalog_role: Option<&str>,
    raw_sql: &str,
) -> Result<HranaDescribeResult, HranaError> {
    let trimmed = crate::protocol::mysql::translator::skip_leading_comments(raw_sql).trim();
    let upper = trimmed.to_ascii_uppercase();
    let is_explain = upper.starts_with("EXPLAIN");
    let is_readonly = upper.starts_with("SELECT")
        || upper.starts_with("SHOW")
        || upper.starts_with("VALUES")
        || upper.starts_with("EXPLAIN")
        || upper.starts_with("PRAGMA")
        || (upper.starts_with("WITH")
            && !upper.contains(" INSERT ")
            && !upper.contains(" UPDATE ")
            && !upper.contains(" DELETE "));

    let mut params: Vec<HranaDescribeParam> = Vec::new();
    let mut named_slots: HashMap<String, usize> = HashMap::new();
    let mut next_qmark = 0usize;
    let mut rewritten = String::with_capacity(raw_sql.len() + 16);
    let bytes = raw_sql.as_bytes();
    let mut i = 0usize;
    while let Some(&b) = bytes.get(i) {
        if b == b'\'' || b == b'"' {
            let q = b;
            let start = i;
            i += 1;
            while let Some(&c) = bytes.get(i) {
                if c == q {
                    if bytes.get(i + 1) == Some(&q) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            if let Some(slice) = raw_sql.get(start..i) {
                rewritten.push_str(slice);
            }
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            let start = i;
            while bytes.get(i).is_some_and(|c| *c != b'\n') {
                i += 1;
            }
            if let Some(slice) = raw_sql.get(start..i) {
                rewritten.push_str(slice);
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let start = i;
            i += 2;
            while i < bytes.len() && !(bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/')) {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            if let Some(slice) = raw_sql.get(start..i) {
                rewritten.push_str(slice);
            }
            continue;
        }
        if b == b'?' && bytes.get(i + 1) != Some(&b'|') && bytes.get(i + 1) != Some(&b'&') {
            let prev = i.checked_sub(1).and_then(|p| bytes.get(p)).copied();
            if prev == Some(b'?') {
                rewritten.push('?');
                i += 1;
                continue;
            }
            let mut j = i + 1;
            while bytes.get(j).is_some_and(u8::is_ascii_digit) {
                j += 1;
            }
            let slot = if j > i + 1 {
                let n = raw_sql.get(i + 1..j).unwrap_or("1").parse::<usize>().unwrap_or(1).max(1);
                i = j;
                n
            } else {
                next_qmark += 1;
                i += 1;
                next_qmark
            };
            while params.len() < slot {
                params.push(HranaDescribeParam { name: None });
            }
            rewritten.push('$');
            rewritten.push_str(&slot.to_string());
            continue;
        }
        if b == b'$' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit) {
            let mut j = i + 1;
            while bytes.get(j).is_some_and(u8::is_ascii_digit) {
                j += 1;
            }
            if let Ok(n) = raw_sql.get(i + 1..j).unwrap_or("0").parse::<usize>() {
                while params.len() < n {
                    params.push(HranaDescribeParam { name: None });
                }
            }
            if let Some(slice) = raw_sql.get(i..j) {
                rewritten.push_str(slice);
            }
            i = j;
            continue;
        }
        if matches!(b, b':' | b'@' | b'$')
            && !(b == b':'
                && (bytes.get(i + 1) == Some(&b':') || i.checked_sub(1).and_then(|p| bytes.get(p)) == Some(&b':')))
            && bytes.get(i + 1).is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
        {
            let mut j = i + 1;
            while bytes.get(j).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_') {
                j += 1;
            }
            let full_name = raw_sql.get(i..j).unwrap_or("").to_string();
            let key = raw_sql.get(i + 1..j).unwrap_or("").to_string();
            let slot = if let Some(&existing) = named_slots.get(&key) {
                existing
            } else {
                params.push(HranaDescribeParam { name: Some(full_name) });
                let s = params.len();
                named_slots.insert(key, s);
                s
            };
            rewritten.push('$');
            rewritten.push_str(&slot.to_string());
            i = j;
            continue;
        }
        if let Some(ch) = raw_sql.get(i..).and_then(|s| s.chars().next()) {
            rewritten.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }

    let _pin = catalog_role.map(crate::privileges::request::pin_account);
    let plan_res = db.with_request_branch_scope(branch, || {
        let stmts = crate::sql::Parser::new().parse(&rewritten)?;
        let stmt = stmts
            .into_iter()
            .next()
            .ok_or_else(|| Error::sql_parse("empty SQL statement"))?;
        let catalog = db.storage.catalog();
        let planner = crate::sql::planner::Planner::with_catalog(&catalog);
        let plan = planner.statement_to_plan(stmt)?;
        if catalog_role.is_some() {
            crate::privileges::gate::check_plan(&db.storage, &plan)?;
        }
        Ok((*plan.schema()).clone())
    });
    let cols = match plan_res {
        Ok(schema) => schema
            .columns
            .into_iter()
            .map(|c| HranaCol {
                name: Some(c.name),
                decltype: Some(decltype_for(&c.data_type).to_string()),
            })
            .collect(),
        Err(ref e) if crate::protocol::postgres::handler::sqlstate_for_error(e) == "42501" => {
            return Err(hrana_error_from_engine(e));
        }
        Err(_) => Vec::new(),
    };

    Ok(HranaDescribeResult {
        params,
        cols,
        is_explain,
        is_readonly,
    })
}

/// `POST /v2/pipeline` — Execute a pipeline of Hrana requests on an optional stateful baton stream.
pub async fn execute_pipeline(
    State(state): State<AppState>,
    caller: Caller,
    headers: HeaderMap,
    Json(payload): Json<PipelineRequest>,
) -> Result<Json<PipelineResponse>, ApiError> {
    reap_expired_batons();
    let caller_role = caller.sql_role();
    let branch_name = resolve_branch(&headers, &state.db)?;

    let session_arc: Arc<Mutex<BatonSession>> = if let Some(ref baton_tok) = payload.baton {
        let Some((_, found)) = baton_registry().remove(baton_tok) else {
            return Err(ApiError::bad_request(
                "Invalid, expired, or already-consumed Hrana baton",
            ));
        };
        {
            let mut guard = found.lock();
            if guard.db_instance_id != state.db.storage.instance_id()
                || guard.owner_role != caller_role
                || !guard.caller.is_same(&caller)
            {
                return Err(ApiError::forbidden(
                    "Hrana baton belongs to a different session or role",
                ));
            }
            guard.last_used = Instant::now();
        }
        found
    } else {
        let opened = open_baton_session(&state.db, &branch_name, caller_role.as_deref(), caller)?;
        Arc::new(Mutex::new(opened))
    };

    let wants_close = payload.requests.iter().any(|r| matches!(r, StreamRequest::Close));
    let db = Arc::clone(&state.db);
    let requests = payload.requests;
    let session_for_work = Arc::clone(&session_arc);
    let branch_for_work = branch_name.clone();

    let (results, closed_in_loop) =
        crate::runtime_offload::offload_statement(move || -> crate::Result<(Vec<StreamResult>, bool)> {
            let mut guard = session_for_work.lock();
            let sid = guard.sid;
            let pid = guard.pid;
            let owner_role = guard.owner_role.clone();
            let catalog_role = guard.catalog_role.clone();
            let mut out = Vec::with_capacity(requests.len());
            let mut closed = false;

            for req in requests {
                if closed {
                    out.push(StreamResult::Error {
                        error: HranaError {
                            message: "stream is already closed".to_string(),
                            code: "08003".to_string(),
                        },
                    });
                    continue;
                }
                match req {
                    StreamRequest::Close => {
                        closed = true;
                        out.push(StreamResult::Ok {
                            response: StreamResponse::Close,
                        });
                    }
                    StreamRequest::StoreSql { sql_id, sql } => {
                        guard.stored_sql.insert(sql_id, sql);
                        out.push(StreamResult::Ok {
                            response: StreamResponse::StoreSql,
                        });
                    }
                    StreamRequest::CloseSql { sql_id } => {
                        guard.stored_sql.remove(&sql_id);
                        out.push(StreamResult::Ok {
                            response: StreamResponse::CloseSql,
                        });
                    }
                    StreamRequest::GetAutocommit => {
                        let is_autocommit = is_autocommit_session(&db, sid);
                        out.push(StreamResult::Ok {
                            response: StreamResponse::GetAutocommit { is_autocommit },
                        });
                    }
                    StreamRequest::Execute { stmt } => {
                        match run_one_hrana_stmt(
                            &db,
                            sid,
                            pid,
                            owner_role.as_deref(),
                            catalog_role.as_deref(),
                            &branch_for_work,
                            &guard.stored_sql,
                            &stmt,
                        ) {
                            Ok(result) => out.push(StreamResult::Ok {
                                response: StreamResponse::Execute { result },
                            }),
                            Err(error) => out.push(StreamResult::Error { error }),
                        }
                    }
                    StreamRequest::Batch { batch } => {
                        let mut step_results: Vec<Option<HranaStmtResult>> = Vec::with_capacity(batch.steps.len());
                        let mut step_errors: Vec<Option<HranaError>> = Vec::with_capacity(batch.steps.len());
                        for step in &batch.steps {
                            let should_run = step
                                .condition
                                .as_ref()
                                .is_none_or(|c| eval_batch_cond(c, &step_results, &step_errors, &db, sid));
                            if !should_run {
                                step_results.push(None);
                                step_errors.push(None);
                                continue;
                            }
                            match run_one_hrana_stmt(
                                &db,
                                sid,
                                pid,
                                owner_role.as_deref(),
                                catalog_role.as_deref(),
                                &branch_for_work,
                                &guard.stored_sql,
                                &step.stmt,
                            ) {
                                Ok(res) => {
                                    step_results.push(Some(res));
                                    step_errors.push(None);
                                }
                                Err(err) => {
                                    step_results.push(None);
                                    step_errors.push(Some(err));
                                }
                            }
                        }
                        out.push(StreamResult::Ok {
                            response: StreamResponse::Batch {
                                result: HranaBatchResult {
                                    step_results,
                                    step_errors,
                                },
                            },
                        });
                    }
                    StreamRequest::Sequence { sql, sql_id } => {
                        match resolve_stmt_sql(sql.as_deref(), sql_id, &guard.stored_sql) {
                            Ok(script_text) => {
                                let pieces = crate::protocol::mysql::batch::split_statements(script_text);
                                let statements: Vec<std::borrow::Cow<'_, str>> = if pieces.len() >= 2 {
                                    crate::sql::trigger_syntax::rejoin_inline_triggers(
                                        pieces.into_iter().map(str::to_owned).collect(),
                                    )
                                    .into_iter()
                                    .map(std::borrow::Cow::Owned)
                                    .collect()
                                } else {
                                    pieces.into_iter().map(std::borrow::Cow::Borrowed).collect()
                                };
                                let mut seq_err: Option<HranaError> = None;
                                for piece in &statements {
                                    let piece_stmt = HranaStmt {
                                        sql: Some(piece.as_ref().to_string()),
                                        sql_id: None,
                                        args: Vec::new(),
                                        named_args: Vec::new(),
                                        want_rows: Some(false),
                                    };
                                    if let Err(e) = run_one_hrana_stmt(
                                        &db,
                                        sid,
                                        pid,
                                        owner_role.as_deref(),
                                        catalog_role.as_deref(),
                                        &branch_for_work,
                                        &guard.stored_sql,
                                        &piece_stmt,
                                    ) {
                                        seq_err = Some(e);
                                        break;
                                    }
                                }
                                match seq_err {
                                    None => out.push(StreamResult::Ok {
                                        response: StreamResponse::Sequence,
                                    }),
                                    Some(error) => out.push(StreamResult::Error { error }),
                                }
                            }
                            Err(error) => out.push(StreamResult::Error { error }),
                        }
                    }
                    StreamRequest::Describe { sql, sql_id } => {
                        match resolve_stmt_sql(sql.as_deref(), sql_id, &guard.stored_sql)
                            .and_then(|s| describe_hrana_sql(&db, &branch_for_work, catalog_role.as_deref(), s))
                        {
                            Ok(result) => out.push(StreamResult::Ok {
                                response: StreamResponse::Describe { result },
                            }),
                            Err(error) => out.push(StreamResult::Error { error }),
                        }
                    }
                    StreamRequest::OpenCursor | StreamRequest::CloseCursor | StreamRequest::FetchCursor => {
                        out.push(StreamResult::Error {
                            error: HranaError {
                                message: "Hrana streaming cursors are not implemented in HeliosDB-Nano".to_string(),
                                code: "HRANA_UNSUPPORTED".to_string(),
                            },
                        });
                    }
                }
            }
            Ok((out, closed))
        })
        .map_err(ApiError::from)?;

    let next_baton = if wants_close || closed_in_loop {
        drop(session_arc);
        None
    } else {
        let reg = baton_registry();
        if reg.len() >= MAX_ACTIVE_BATONS {
            reap_expired_batons();
        }
        if reg.len() >= MAX_ACTIVE_BATONS {
            drop(session_arc);
            return Err(ApiError::new(
                axum::http::StatusCode::TOO_MANY_REQUESTS,
                "TooManyStreams",
                "Maximum concurrent Hrana baton streams reached",
            ));
        }
        let new_tok = format!("hdb-hrana-{}", uuid::Uuid::new_v4());
        reg.insert(new_tok.clone(), session_arc);
        Some(new_tok)
    };

    Ok(Json(PipelineResponse {
        baton: next_baton,
        base_url: None,
        results,
    }))
}
