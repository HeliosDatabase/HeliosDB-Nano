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
    models::{ApiError, ExecuteRequest, ExecuteResponse, QueryRequest, QueryResponse},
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

fn record_http_audit(role: Option<&str>, branch: &str, sql: &str, outcome: &str, rows: u64) {
    if crate::audit::sink::active().is_none() {
        return;
    }
    let ctx = crate::audit::sink::Context {
        session: 0,
        role: role.unwrap_or("heliosdb").to_string(),
        client: "http".to_string(),
        database: "heliosdb".to_string(),
        branch: branch.to_string(),
    };
    let _ = crate::audit::sink::record_statement(&ctx, sql, outcome, rows);
}

fn run_query_with_schema_for_role(
    db: &crate::EmbeddedDatabase,
    branch_name: &str,
    role: Option<&str>,
    sql: &str,
    params: &[Value],
    timeout_ms: Option<u64>,
) -> crate::Result<(Vec<Tuple>, Arc<Schema>)> {
    let catalog_role = match role {
        Some("service_role") | None => None,
        Some(candidate) => {
            let snap = crate::privileges::catalog::snapshot(&db.storage)?;
            snap.role(candidate).map(|_| candidate)
        }
    };

    if catalog_role.is_some() || timeout_ms.is_some() {
        let user = catalog_role.unwrap_or("heliosdb");
        let sid = db.create_session(user, IsolationLevel::ReadCommitted)?;
        struct SessionCleanup<'a> {
            db: &'a crate::EmbeddedDatabase,
            sid: SessionId,
        }
        impl Drop for SessionCleanup<'_> {
            fn drop(&mut self) {
                let _ = self.db.destroy_session(self.sid);
            }
        }
        let _cleanup = SessionCleanup { db, sid };
        if let Some(r) = catalog_role {
            db.set_session_login_user(sid, Some(r.to_string()))?;
        }
        if let Ok(lock) = db.session_manager.get_session(sid) {
            let scoped = Arc::clone(&lock.read().scoped);
            db.storage.bind_session_branch(&scoped, branch_name)?;
            if let Some(ms) = timeout_ms {
                scoped.set_guc("statement_timeout", crate::sql::SettingValue::Duration(ms));
            }
        }
        let _pin = catalog_role.map(crate::privileges::request::pin_account);
        if params.is_empty() {
            db.query_with_schema_for_session(sid, sql)
        } else {
            db.query_params_with_schema_for_session(sid, sql, params)
        }
    } else {
        db.with_request_branch_scope(branch_name, || {
            if params.is_empty() {
                db.query_with_schema(sql)
            } else {
                db.query_params_with_schema(sql, params)
            }
        })
    }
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
    let _role = extract_header_role(Some(&headers), &state)?;
    execute_statement(State(state), Path(branch_name), Json(request)).await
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

async fn execute_query_inner(
    state: AppState,
    branch_name: String,
    role: Option<String>,
    request: QueryRequest,
) -> Result<Json<QueryResponse>, ApiError> {
    info!("Executing query on branch '{}': {}", branch_name, request.sql);

    let actor = role.as_deref().unwrap_or("api_user");
    let (query_id, cancel_token) = state
        .query_registry
        .register_query(&request.sql, actor, &branch_name, None);

    state.query_registry.update_state(query_id, QueryState::Executing);

    if !state.db.storage.active_branch_exists(&branch_name) {
        warn!("Branch '{}' is not an active branch", branch_name);
        state.query_registry.fail_query(query_id);
        return Err(ApiError::from(Error::branch_not_active(&branch_name)));
    }

    let start = Instant::now();

    let params: Vec<Value> = request.params.unwrap_or_default().into_iter().map(Into::into).collect();

    if cancel_token.is_cancelled() {
        state.query_registry.update_state(query_id, QueryState::Cancelled);
        return Err(ApiError::from(Error::query_cancelled(
            "Query cancelled before execution",
        )));
    }

    let (tuples, schema) = run_query_with_schema_for_role(
        &state.db,
        &branch_name,
        role.as_deref(),
        &request.sql,
        &params,
        request.timeout_ms,
    )
    .map_err(|e| {
        error!("Query execution failed: {}", e);
        let sqlstate = e.raised_sqlstate().unwrap_or("XX000");
        record_http_audit(role.as_deref(), &branch_name, &request.sql, sqlstate, 0);
        if cancel_token.is_cancelled() {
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

    record_http_audit(role.as_deref(), &branch_name, &request.sql, "ok", tuples.len() as u64);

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
    Json(request): Json<ExecuteRequest>,
) -> Result<Json<ExecuteResponse>, ApiError> {
    info!("Executing statement on branch '{}': {}", branch_name, request.sql);

    // Register statement with cancellation support
    let (query_id, cancel_token) = state.query_registry.register_query(
        &request.sql,
        "api_user", // In production, get from auth context
        &branch_name,
        None,
    );

    state.query_registry.update_state(query_id, QueryState::Executing);

    if !state.db.storage.active_branch_exists(&branch_name) {
        warn!("Branch '{}' is not an active branch", branch_name);
        state.query_registry.fail_query(query_id);
        return Err(ApiError::from(Error::branch_not_active(&branch_name)));
    }

    let start = Instant::now();
    let statement_type = determine_statement_type(&request.sql);

    if matches!(statement_type.as_str(), "BEGIN" | "COMMIT" | "ROLLBACK") {
        state.query_registry.fail_query(query_id);
        return Err(ApiError::from(Error::query_execution(
            "Transaction control (BEGIN / COMMIT / ROLLBACK) is not supported on the REST \
             execute endpoint: an HTTP request carries no connection identity, so the \
             statements of a transaction cannot be tied together. Use the PostgreSQL or \
             MySQL wire protocol, which gives each connection its own session.",
        )));
    }

    let params: Vec<Value> = request.params.unwrap_or_default().into_iter().map(Into::into).collect();

    if cancel_token.is_cancelled() {
        state.query_registry.update_state(query_id, QueryState::Cancelled);
        return Err(ApiError::from(Error::query_cancelled(
            "Statement cancelled before execution",
        )));
    }

    let role = crate::privileges::request::account().map(|a| a.to_string());
    let affected_rows = state
        .db
        .with_request_branch_scope(&branch_name, || {
            if params.is_empty() {
                state.db.execute(&request.sql)
            } else {
                state.db.execute_params(&request.sql, &params)
            }
        })
        .map_err(|e| {
            error!("Statement execution failed: {}", e);
            let sqlstate = e.raised_sqlstate().unwrap_or("XX000");
            record_http_audit(role.as_deref(), &branch_name, &request.sql, sqlstate, 0);
            if cancel_token.is_cancelled() {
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

    record_http_audit(role.as_deref(), &branch_name, &request.sql, "ok", affected_rows);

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
    }
}

/// Determine statement type from SQL.
fn determine_statement_type(sql: &str) -> String {
    let trimmed = sql.trim().to_uppercase();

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

        let result = execute_statement(State(state), Path("main".to_string()), Json(request)).await;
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
        assert_eq!(determine_statement_type("COMMIT"), "COMMIT");
    }

    #[test]
    fn test_datatype_to_string() {
        assert_eq!(datatype_to_string(&DataType::Int4), "int4");
        assert_eq!(datatype_to_string(&DataType::Text), "text");
        assert_eq!(datatype_to_string(&DataType::Vector(128)), "vector(128)");
        assert_eq!(datatype_to_string(&DataType::Varchar(Some(255))), "varchar(255)");
    }
}
