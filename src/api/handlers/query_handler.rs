//! Query execution handlers
//!
//! Implements HTTP request handlers for SQL query execution and statement execution.

use axum::{
    extract::{Path, State},
    http::HeaderMap,
    Json,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tracing::{error, info, warn};

use crate::api::{
    models::{ApiError, AsOfSpec, ExecuteRequest, ExecuteResponse, QueryRequest, QueryResponse},
    server::AppState,
};
use crate::compute::QueryState;
use crate::session::{IsolationLevel, SessionId};
use crate::{DataType, Error, Schema, Tuple, Value};

fn resolve_database_or_branch(db: &crate::EmbeddedDatabase, name: &str) -> Option<String> {
    if db.storage.active_branch_exists(name) {
        return Some(name.to_string());
    }
    if matches!(
        name.trim().to_ascii_lowercase().as_str(),
        "heliosdb" | "postgres" | "default"
    ) {
        return Some("main".to_string());
    }
    None
}

fn extract_header_role(headers: Option<&HeaderMap>, state: &AppState) -> Result<Option<String>, ApiError> {
    if let Some(account) = crate::privileges::request::account() {
        return Ok(Some(account.to_string()));
    }
    let Some(hdrs) = headers else {
        return Ok(None);
    };
    let bearer_tok = hdrs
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

fn record_http_audit(
    session: u64,
    role: Option<&str>,
    branch: &str,
    sql: &str,
    outcome: &str,
    rows: u64,
) -> std::io::Result<()> {
    if crate::audit::sink::active().is_none() {
        return Ok(());
    }
    let ctx = crate::audit::sink::Context {
        session,
        role: role.unwrap_or("heliosdb").to_string(),
        client: "http".to_string(),
        database: "heliosdb".to_string(),
        branch: branch.to_string(),
    };
    crate::audit::sink::record_statement(&ctx, sql, outcome, rows)
}

struct HttpSessionGuard<'a> {
    db: &'a crate::EmbeddedDatabase,
    sid: SessionId,
    pid: i32,
    catalog_role: Option<String>,
}

impl Drop for HttpSessionGuard<'_> {
    fn drop(&mut self) {
        let _ = self.db.destroy_session(self.sid);
    }
}

fn open_http_session<'a>(
    db: &'a crate::EmbeddedDatabase,
    branch_name: &str,
    role: Option<&str>,
    timeout_ms: Option<u64>,
) -> crate::Result<HttpSessionGuard<'a>> {
    let catalog_role = match role {
        Some("service_role") | None => None,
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
        db.create_session(role.unwrap_or("heliosdb"), IsolationLevel::ReadCommitted)?
    };
    let _ = db.set_session_surface_override(sid, "http", "token");
    let _ = db.set_session_database_name(sid, "heliosdb");
    let pid = db.session_backend_pid(sid).unwrap_or(0);
    if let Ok(lock) = db.session_manager.get_session(sid) {
        let scoped = Arc::clone(&lock.read().scoped);
        let _ = scoped.arm_cancel(rand::random());
        db.storage.bind_session_branch(&scoped, branch_name)?;
        if let Some(ms) = timeout_ms {
            scoped.set_guc("statement_timeout", crate::sql::SettingValue::Duration(ms));
        }
    }
    Ok(HttpSessionGuard {
        db,
        sid,
        pid,
        catalog_role,
    })
}

fn sqlstate_for_http_error(err: &Error) -> &'static str {
    crate::protocol::postgres::handler::sqlstate_for_error(err)
}

/// Execute a SQL query on a database or branch (`POST /v1/databases/:name/query`).
pub async fn execute_database_query(
    State(state): State<AppState>,
    Path(target_name): Path<String>,
    headers: HeaderMap,
    Json(request): Json<QueryRequest>,
) -> Result<Json<QueryResponse>, ApiError> {
    let Some(branch_name) = resolve_database_or_branch(&state.db, &target_name) else {
        return Err(ApiError::from(Error::branch_not_active(&target_name)));
    };
    let role = extract_header_role(Some(&headers), &state)?;
    execute_query_inner(state, branch_name, role, request).await
}

/// Execute a DDL/DML statement on a database or branch (`POST /v1/databases/:name/execute`).
pub async fn execute_database_statement(
    State(state): State<AppState>,
    Path(target_name): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ExecuteRequest>,
) -> Result<Json<ExecuteResponse>, ApiError> {
    let Some(branch_name) = resolve_database_or_branch(&state.db, &target_name) else {
        return Err(ApiError::from(Error::branch_not_active(&target_name)));
    };
    let role = extract_header_role(Some(&headers), &state)?;
    #[cfg(feature = "oads")]
    if state.db.oads_runtime.trusttags.has_policies() {
        let env = headers.get("x-trust-envelope").and_then(|v| v.to_str().ok());
        state
            .db
            .oads_runtime
            .trusttags
            .check_write_sql_with_envelope(env, &request.sql)
            .map_err(|e| ApiError::from(Error::from(e)))?;
    }
    execute_statement_inner(state, branch_name, role, request).await
}

/// Execute a read-only SQL query on a branch (`POST /v1/branches/:name/query`).
pub async fn execute_query(
    State(state): State<AppState>,
    Path(branch_name): Path<String>,
    Json(request): Json<QueryRequest>,
) -> Result<Json<QueryResponse>, ApiError> {
    let role = crate::privileges::request::account().map(|a| a.to_string());
    execute_query_inner(state, branch_name, role, request).await
}

fn inject_as_of_into_select(sql: &str, as_of: Option<&AsOfSpec>) -> Result<String, ApiError> {
    let Some(spec) = as_of else {
        return Ok(sql.to_string());
    };
    let as_of_clause = match spec {
        AsOfSpec::Now => return Ok(sql.to_string()),
        AsOfSpec::Timestamp { value } => {
            let dt = if *value >= 10_000_000_000 {
                i64::try_from(*value)
                    .ok()
                    .and_then(chrono::DateTime::from_timestamp_millis)
            } else {
                i64::try_from(*value)
                    .ok()
                    .and_then(|s| chrono::DateTime::from_timestamp(s, 0))
            }
            .ok_or_else(|| ApiError::bad_request(format!("Invalid as_of timestamp: {value}")))?;
            format!("AS OF TIMESTAMP '{}'", dt.to_rfc3339())
        }
        AsOfSpec::Transaction { value } => format!("AS OF TRANSACTION {value}"),
        AsOfSpec::Scn { value } => format!("AS OF SCN {value}"),
    };

    use sqlparser::ast::{SetExpr, Statement, TableFactor};
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::keywords::Keyword;
    use sqlparser::tokenizer::{Location, Token, Tokenizer};

    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .with_unescape(false)
        .tokenize_with_location()
        .map_err(|e| ApiError::bad_request(format!("Invalid SQL for as_of: {e}")))?;
    let significant: Vec<&sqlparser::tokenizer::TokenWithSpan> = tokens
        .iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();

    for w in significant.windows(2) {
        if let [first, second] = w {
            if matches!(
                (&first.token, &second.token),
                (Token::Word(a), Token::Word(b))
                    if a.quote_style.is_none()
                        && b.quote_style.is_none()
                        && a.keyword == Keyword::AS
                        && b.keyword == Keyword::OF
            ) {
                return Err(ApiError::bad_request(
                    "Query already contains an AS OF clause; omit request-level as_of",
                ));
            }
        }
    }

    let stmts = crate::sql::parser::parse_sql_checked(&dialect, sql)
        .map_err(|e| ApiError::bad_request(format!("Invalid SQL for as_of: {e}")))?;
    let [Statement::Query(query)] = stmts.as_slice() else {
        return Err(ApiError::bad_request(
            "Request-level as_of requires a single SELECT query",
        ));
    };
    if query.with.is_some() {
        return Err(ApiError::bad_request(
            "Request-level as_of is not supported with WITH CTEs; specify AS OF inline",
        ));
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(ApiError::bad_request(
            "Request-level as_of requires a single-table SELECT query",
        ));
    };
    let [from_item] = select.from.as_slice() else {
        return Err(ApiError::bad_request(
            "Request-level as_of requires a single-table SELECT without joins or subqueries",
        ));
    };
    if !from_item.joins.is_empty() || !matches!(from_item.relation, TableFactor::Table { .. }) {
        return Err(ApiError::bad_request(
            "Request-level as_of requires a single-table SELECT without joins or subqueries",
        ));
    }

    let mut line_starts = vec![0usize];
    line_starts.extend(sql.match_indices('\n').map(|(at, _)| at + 1));
    let offset = |loc: Location| -> Option<usize> {
        let line = usize::try_from(loc.line).ok()?.checked_sub(1)?;
        let col = usize::try_from(loc.column).ok()?.checked_sub(1)?;
        let start = *line_starts.get(line)?;
        let within: usize = sql.get(start..)?.chars().take(col).map(char::len_utf8).sum();
        Some(start + within)
    };

    let mut depth = 0usize;
    let mut from_idx = None;
    for (idx, tok) in significant.iter().enumerate() {
        match &tok.token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            Token::Word(w) if depth == 0 && w.quote_style.is_none() && w.keyword == Keyword::FROM => {
                from_idx = Some(idx);
                break;
            }
            _ => {}
        }
    }
    let Some(fi) = from_idx else {
        return Err(ApiError::bad_request("Request-level as_of requires a FROM table clause"));
    };
    let mut last = fi + 1;
    if !matches!(significant.get(last).map(|t| &t.token), Some(Token::Word(_))) {
        return Err(ApiError::bad_request("Request-level as_of requires a table name after FROM"));
    }
    while matches!(significant.get(last + 1).map(|t| &t.token), Some(Token::Period)) {
        if !matches!(significant.get(last + 2).map(|t| &t.token), Some(Token::Word(_))) {
            return Err(ApiError::bad_request("Invalid qualified table name in FROM"));
        }
        last += 2;
    }
    let end_loc = significant
        .get(last)
        .ok_or_else(|| ApiError::bad_request("Failed to locate FROM table boundary for as_of"))?
        .span
        .end;
    let insert_at = offset(end_loc)
        .ok_or_else(|| ApiError::bad_request("Failed to locate FROM table boundary for as_of"))?;
    let mut rewritten = String::with_capacity(sql.len() + as_of_clause.len() + 2);
    rewritten.push_str(&sql[..insert_at]);
    rewritten.push(' ');
    rewritten.push_str(&as_of_clause);
    rewritten.push_str(&sql[insert_at..]);
    Ok(rewritten)
}

async fn execute_query_inner(
    state: AppState,
    branch_name: String,
    role: Option<String>,
    request: QueryRequest,
) -> Result<Json<QueryResponse>, ApiError> {
    info!("Executing query on branch '{}': {}", branch_name, request.sql);

    let effective_sql = inject_as_of_into_select(&request.sql, request.as_of.as_ref())?;

    if let Err(e) = crate::audit::sink::preflight(crate::audit::sink::recorded_class(&effective_sql)) {
        return Err(ApiError::from(Error::query_execution(e.to_string())));
    }

    if state.db.storage.is_ghost_branch(&branch_name) {
        let mut err = ApiError::forbidden(format!(
            "[GB001] ghost branch '{branch_name}' cannot be read via unmasked query endpoint"
        ));
        err.code = Some("GB001".to_string());
        return Err(err);
    }

    if !state.db.storage.active_branch_exists(&branch_name) {
        warn!("Branch '{}' is not an active branch", branch_name);
        return Err(ApiError::from(Error::branch_not_active(&branch_name)));
    }

    let http_session = open_http_session(&state.db, &branch_name, role.as_deref(), request.timeout_ms)?;
    let session_u64 = u64::try_from(http_session.pid).unwrap_or(0);

    let actor = role.as_deref().unwrap_or("api_user");
    let (query_id, cancel_token) =
        state
            .query_registry
            .register_query(&effective_sql, actor, &branch_name, Some(session_u64));

    state.query_registry.update_state(query_id, QueryState::Executing);

    let start = Instant::now();

    let params: Vec<Value> = request.params.unwrap_or_default().into_iter().map(Into::into).collect();

    if cancel_token.is_cancelled() {
        state.query_registry.update_state(query_id, QueryState::Cancelled);
        return Err(ApiError::from(Error::query_cancelled(
            "Query cancelled before execution",
        )));
    }

    let sid = http_session.sid;
    let catalog_role = http_session.catalog_role.clone();
    let sql_ref = &effective_sql;
    let db_ref = &state.db;
    let (tuples, schema) = crate::runtime_offload::offload_statement(|| {
        let _pin = catalog_role.as_deref().map(crate::privileges::request::pin_account);
        if params.is_empty() {
            db_ref.query_with_schema_for_session(sid, sql_ref)
        } else {
            db_ref.query_params_with_schema_for_session(sid, sql_ref, &params)
        }
    })
    .map_err(|e| {
        error!("Query execution failed: {}", e);
        let sqlstate = sqlstate_for_http_error(&e);
        let _ = record_http_audit(session_u64, role.as_deref(), &branch_name, &request.sql, sqlstate, 0);
        if cancel_token.is_cancelled() || matches!(e, Error::QueryCancelled(_)) {
            state.query_registry.update_state(query_id, QueryState::Cancelled);
        } else {
            state.query_registry.fail_query(query_id);
        }
        ApiError::from(e)
    })?;

    if cancel_token.is_cancelled() {
        state.query_registry.update_state(query_id, QueryState::Cancelled);
        return Err(ApiError::from(Error::query_cancelled(
            "Query cancelled during execution",
        )));
    }

    state.query_registry.complete_query(query_id);
    let execution_time_ms = start.elapsed().as_millis() as u64;

    if let Err(e) = record_http_audit(
        session_u64,
        role.as_deref(),
        &branch_name,
        &request.sql,
        "ok",
        tuples.len() as u64,
    ) {
        return Err(ApiError::from(Error::query_execution(e.to_string())));
    }

    let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
    let column_types: Vec<String> = schema
        .columns
        .iter()
        .map(|c| datatype_to_string(&c.data_type))
        .collect();
    let rows = tuples_to_rows(&tuples, &schema);

    let response = QueryResponse {
        columns,
        column_types,
        rows,
        row_count: tuples.len(),
        execution_time_ms,
    };

    info!(
        "Query {} on branch '{}' returned {} rows in {}ms",
        query_id, branch_name, response.row_count, execution_time_ms
    );

    Ok(Json(response))
}

/// Execute a DDL/DML SQL statement on a branch (`POST /v1/branches/:name/execute`).
pub async fn execute_statement(
    State(state): State<AppState>,
    Path(branch_name): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ExecuteRequest>,
) -> Result<Json<ExecuteResponse>, ApiError> {
    let role = crate::privileges::request::account().map(|a| a.to_string());
    #[cfg(feature = "oads")]
    if state.db.oads_runtime.trusttags.has_policies() {
        let env = headers.get("x-trust-envelope").and_then(|v| v.to_str().ok());
        state
            .db
            .oads_runtime
            .trusttags
            .check_write_sql_with_envelope(env, &request.sql)
            .map_err(|e| ApiError::from(Error::from(e)))?;
    }
    #[cfg(not(feature = "oads"))]
    let _ = headers;
    execute_statement_inner(state, branch_name, role, request).await
}

async fn execute_statement_inner(
    state: AppState,
    branch_name: String,
    role: Option<String>,
    request: ExecuteRequest,
) -> Result<Json<ExecuteResponse>, ApiError> {
    info!("Executing statement on branch '{}': {}", branch_name, request.sql);

    if let Err(e) = crate::audit::sink::preflight(crate::audit::sink::recorded_class(&request.sql)) {
        return Err(ApiError::from(Error::query_execution(e.to_string())));
    }

    if state.db.storage.is_ghost_branch(&branch_name) {
        let mut err = ApiError::forbidden(format!(
            "[GB001] ghost branch '{branch_name}' cannot be read via unmasked query endpoint"
        ));
        err.code = Some("GB001".to_string());
        return Err(err);
    }

    if !state.db.storage.active_branch_exists(&branch_name) {
        warn!("Branch '{}' is not an active branch", branch_name);
        return Err(ApiError::from(Error::branch_not_active(&branch_name)));
    }

    let statement_type = determine_statement_type(&request.sql);
    if matches!(statement_type.as_str(), "BEGIN" | "COMMIT" | "ROLLBACK") {
        return Err(ApiError::from(Error::query_execution(
            "Transaction control (BEGIN / COMMIT / ROLLBACK) is not supported on the REST \
             execute endpoint: an HTTP request carries no connection identity, so the \
             statements of a transaction cannot be tied together. Use the PostgreSQL or \
             MySQL wire protocol, which gives each connection its own session.",
        )));
    }

    let http_session = open_http_session(&state.db, &branch_name, role.as_deref(), None)?;
    let session_u64 = u64::try_from(http_session.pid).unwrap_or(0);
    let actor = role.as_deref().unwrap_or("api_user");

    // Register statement with cancellation support
    let (query_id, cancel_token) =
        state
            .query_registry
            .register_query(&request.sql, actor, &branch_name, Some(session_u64));

    state.query_registry.update_state(query_id, QueryState::Executing);

    let start = Instant::now();
    let params: Vec<Value> = request.params.unwrap_or_default().into_iter().map(Into::into).collect();

    if cancel_token.is_cancelled() {
        state.query_registry.update_state(query_id, QueryState::Cancelled);
        return Err(ApiError::from(Error::query_cancelled(
            "Statement cancelled before execution",
        )));
    }

    let sid = http_session.sid;
    let catalog_role = http_session.catalog_role.clone();
    let sql_ref = &request.sql;
    let db_ref = &state.db;
    let affected_rows = crate::runtime_offload::offload_statement(|| {
        let _pin = catalog_role.as_deref().map(crate::privileges::request::pin_account);
        if params.is_empty() {
            db_ref.execute_for_session(sid, sql_ref)
        } else {
            db_ref.execute_params_for_session(sid, sql_ref, &params)
        }
    })
    .map_err(|e| {
        error!("Statement execution failed: {}", e);
        let sqlstate = sqlstate_for_http_error(&e);
        let _ = record_http_audit(session_u64, role.as_deref(), &branch_name, &request.sql, sqlstate, 0);
        if cancel_token.is_cancelled() || matches!(e, Error::QueryCancelled(_)) {
            state.query_registry.update_state(query_id, QueryState::Cancelled);
        } else {
            state.query_registry.fail_query(query_id);
        }
        ApiError::from(e)
    })?;

    if cancel_token.is_cancelled() {
        state.query_registry.update_state(query_id, QueryState::Cancelled);
        return Err(ApiError::from(Error::query_cancelled(
            "Statement cancelled during execution",
        )));
    }

    state.query_registry.complete_query(query_id);
    let execution_time_ms = start.elapsed().as_millis() as u64;

    if let Err(e) = record_http_audit(
        session_u64,
        role.as_deref(),
        &branch_name,
        &request.sql,
        "ok",
        affected_rows,
    ) {
        return Err(ApiError::from(Error::query_execution(e.to_string())));
    }

    let message = format!(
        "{} statement executed successfully on branch '{}'",
        statement_type, branch_name
    );

    info!(
        "Query {} - {} - {} rows affected in {}ms",
        query_id, message, affected_rows, execution_time_ms
    );

    Ok(Json(ExecuteResponse {
        statement_type,
        affected_rows,
        execution_time_ms,
        message: Some(message),
    }))
}

/// Convert tuples to JSON row format keyed by the query's declared column names.
fn tuples_to_rows(tuples: &[Tuple], schema: &Schema) -> Vec<HashMap<String, serde_json::Value>> {
    tuples
        .iter()
        .map(|tuple| {
            let mut row = HashMap::with_capacity(schema.columns.len());
            for (idx, value) in tuple.values.iter().enumerate() {
                if let Some(column) = schema.columns.get(idx) {
                    let json_value: serde_json::Value = value.into();
                    row.insert(column.name.clone(), json_value);
                }
            }
            row
        })
        .collect()
}

/// Convert DataType to string representation.
fn datatype_to_string(data_type: &DataType) -> String {
    match data_type {
        DataType::Boolean => "boolean".to_string(),
        DataType::Int2 => "int2".to_string(),
        DataType::Int4 => "int4".to_string(),
        DataType::Int8 => "int8".to_string(),
        DataType::Float4 => "float4".to_string(),
        DataType::Float8 => "float8".to_string(),
        DataType::Numeric => "numeric".to_string(),
        DataType::Text => "text".to_string(),
        DataType::Varchar(n) => format!("varchar({})", n.map_or_else(String::new, |x| x.to_string())),
        DataType::Char(n) => format!("char({})", n),
        DataType::Bytea => "bytea".to_string(),
        DataType::Date => "date".to_string(),
        DataType::Time => "time".to_string(),
        DataType::Timestamp => "timestamp".to_string(),
        DataType::Timestamptz => "timestamptz".to_string(),
        DataType::Interval => "interval".to_string(),
        DataType::Uuid => "uuid".to_string(),
        DataType::Json => "json".to_string(),
        DataType::Jsonb => "jsonb".to_string(),
        DataType::Vector(dims) => format!("vector({})", dims),
        DataType::TsVector => "tsvector".to_string(),
        DataType::TsQuery => "tsquery".to_string(),
        DataType::Array(inner) => format!("{}[]", datatype_to_string(inner)),
        dt => dt.to_string().to_ascii_lowercase(),
    }
}

/// Determine statement type from SQL.
fn determine_statement_type(sql: &str) -> String {
    let trimmed = sql.trim().to_uppercase();
    let mut words = trimmed.split_whitespace();
    let w0 = words.next().unwrap_or("");
    let w1 = words.next().map(|w| w.trim_end_matches(';'));
    if w0 == "BEGIN" && w1 == Some("PROPOSAL") {
        return "BEGIN PROPOSAL".to_string();
    }
    if matches!(w0, "COMMIT" | "PROMOTE") && w1 == Some("PROPOSAL") {
        return "PROMOTE PROPOSAL".to_string();
    }
    if matches!(w0, "ROLLBACK" | "ABORT") && w1 == Some("PROPOSAL") {
        return "ROLLBACK PROPOSAL".to_string();
    }

    if trimmed.starts_with("INSERT") {
        "INSERT".to_string()
    } else if trimmed.starts_with("UPDATE") {
        "UPDATE".to_string()
    } else if trimmed.starts_with("DELETE") {
        "DELETE".to_string()
    } else if trimmed.starts_with("CREATE TABLE") {
        "CREATE TABLE".to_string()
    } else if trimmed.starts_with("CREATE INDEX") {
        "CREATE INDEX".to_string()
    } else if trimmed.starts_with("DROP TABLE") {
        "DROP TABLE".to_string()
    } else if trimmed.starts_with("DROP INDEX") {
        "DROP INDEX".to_string()
    } else if trimmed.starts_with("ALTER TABLE") {
        "ALTER TABLE".to_string()
    } else if trimmed.starts_with("TRUNCATE") {
        "TRUNCATE".to_string()
    } else if trimmed.starts_with("BEGIN") || trimmed.starts_with("START TRANSACTION") {
        "BEGIN".to_string()
    } else if trimmed.starts_with("COMMIT") {
        "COMMIT".to_string()
    } else if trimmed.starts_with("ROLLBACK") {
        "ROLLBACK".to_string()
    } else {
        "UNKNOWN".to_string()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::api::models::query::QueryParameter;
    use crate::compute::QueryRegistry;
    use crate::EmbeddedDatabase;
    use std::sync::Arc;

    fn create_test_state() -> AppState {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let query_registry = Arc::new(QueryRegistry::new());
        AppState {
            db,
            query_registry,
            auth_bridge: None,
            oauth_registry: None,
            change_notifier: None,
        }
    }

    #[tokio::test]
    async fn test_execute_query_empty_result() {
        let state = create_test_state();
        state.db.execute("CREATE TABLE test (id INT, name TEXT)").unwrap();

        let request = QueryRequest {
            sql: "SELECT * FROM test".to_string(),
            params: None,
            as_of: None,
            timeout_ms: None,
        };

        let result = execute_query(State(state), Path("main".to_string()), Json(request)).await;
        assert!(result.is_ok());
        let response = result.unwrap();
        assert_eq!(response.0.row_count, 0);
        assert_eq!(response.0.columns, vec!["id".to_string(), "name".to_string()]);
        assert_eq!(response.0.column_types, vec!["int4".to_string(), "text".to_string()]);
    }

    #[tokio::test]
    async fn test_execute_statement_insert() {
        let state = create_test_state();
        state.db.execute("CREATE TABLE test (id INT, name TEXT)").unwrap();

        let request = ExecuteRequest {
            sql: "INSERT INTO test (id, name) VALUES (1, 'Alice')".to_string(),
            params: None,
            timeout_ms: None,
        };

        let result = execute_statement(State(state), Path("main".to_string()), HeaderMap::new(), Json(request)).await;
        assert!(result.is_ok());
        let response = result.unwrap();
        assert_eq!(response.0.statement_type, "INSERT");
        assert_eq!(response.0.affected_rows, 1);
    }

    #[tokio::test]
    async fn test_execute_query_with_params() {
        let state = create_test_state();
        state.db.execute("CREATE TABLE test (id INT, name TEXT)").unwrap();
        state.db.execute("INSERT INTO test VALUES (1, 'Alice')").unwrap();

        let request = QueryRequest {
            sql: "SELECT * FROM test WHERE id = $1".to_string(),
            params: Some(vec![QueryParameter::Int4(1)]),
            as_of: None,
            timeout_ms: None,
        };

        let result = execute_query(State(state), Path("main".to_string()), Json(request)).await;
        assert!(result.is_ok());
        let response = result.unwrap();
        assert_eq!(response.0.row_count, 1);
        assert_eq!(response.0.columns, vec!["id".to_string(), "name".to_string()]);
    }

    #[test]
    fn test_determine_statement_type() {
        assert_eq!(determine_statement_type("INSERT INTO test VALUES (1)"), "INSERT");
        assert_eq!(determine_statement_type("UPDATE test SET x = 1"), "UPDATE");
        assert_eq!(determine_statement_type("DELETE FROM test"), "DELETE");
        assert_eq!(determine_statement_type("CREATE TABLE test (id INT)"), "CREATE TABLE");
        assert_eq!(determine_statement_type("TRUNCATE test"), "TRUNCATE");
        assert_eq!(determine_statement_type("BEGIN"), "BEGIN");
        assert_eq!(determine_statement_type("START TRANSACTION"), "BEGIN");
        assert_eq!(determine_statement_type("COMMIT"), "COMMIT");
        assert_eq!(determine_statement_type("ROLLBACK"), "ROLLBACK");
        assert_eq!(
            determine_statement_type("BEGIN PROPOSAL p1 GUARD 'ON t CHECK (x >= 0)'"),
            "BEGIN PROPOSAL"
        );
        assert_eq!(determine_statement_type("COMMIT PROPOSAL p1"), "PROMOTE PROPOSAL");
        assert_eq!(determine_statement_type("PROMOTE PROPOSAL p1"), "PROMOTE PROPOSAL");
        assert_eq!(determine_statement_type("ROLLBACK PROPOSAL p1"), "ROLLBACK PROPOSAL");
        assert_eq!(determine_statement_type("ABORT PROPOSAL p1"), "ROLLBACK PROPOSAL");
    }

    #[test]
    fn test_datatype_to_string() {
        assert_eq!(datatype_to_string(&DataType::Int4), "int4");
        assert_eq!(datatype_to_string(&DataType::Text), "text");
        assert_eq!(datatype_to_string(&DataType::Vector(128)), "vector(128)");
        assert_eq!(datatype_to_string(&DataType::Varchar(Some(255))), "varchar(255)");
    }
}
