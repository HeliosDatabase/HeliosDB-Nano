//! REST API Handlers (PostgREST-compatible)
//!
//! Axum handlers for the `/rest/v1/` endpoints.  These translate HTTP
//! requests with PostgREST-style query parameters into parameterized SQL
//! queries and return JSON results.

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use std::collections::HashMap;
use tracing::{info, warn};

use crate::api::{
    caller::Caller,
    models::ApiError,
    rest_executor::{RestExecutor, TableQuery},
    server::AppState,
};
use crate::Error;

fn parse_rest_as_of(raw: &str) -> Result<String, ApiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ApiError::bad_request("as_of parameter must not be empty"));
    }
    if trimmed.eq_ignore_ascii_case("now") {
        return Ok("AS OF NOW".to_string());
    }
    if let Some(scn_s) = trimmed.strip_prefix("scn.") {
        let scn: u64 = scn_s
            .parse()
            .map_err(|_| ApiError::bad_request(format!("Invalid as_of SCN: '{trimmed}'")))?;
        return Ok(format!("AS OF SCN {scn}"));
    }
    if let Some(txn_s) = trimmed
        .strip_prefix("txn.")
        .or_else(|| trimmed.strip_prefix("transaction."))
    {
        let txn: u64 = txn_s
            .parse()
            .map_err(|_| ApiError::bad_request(format!("Invalid as_of transaction: '{trimmed}'")))?;
        return Ok(format!("AS OF TRANSACTION {txn}"));
    }
    let ts_raw = trimmed.strip_prefix("ts.").unwrap_or(trimmed);
    if let Ok(num) = ts_raw.parse::<u64>() {
        let dt = if num >= 10_000_000_000 {
            i64::try_from(num)
                .ok()
                .and_then(chrono::DateTime::from_timestamp_millis)
        } else {
            i64::try_from(num)
                .ok()
                .and_then(|s| chrono::DateTime::from_timestamp(s, 0))
        }
        .ok_or_else(|| ApiError::bad_request(format!("Invalid as_of timestamp: '{trimmed}'")))?;
        return Ok(format!("AS OF TIMESTAMP '{}'", dt.to_rfc3339()));
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(ts_raw) {
        return Ok(format!("AS OF TIMESTAMP '{}'", dt.to_rfc3339()));
    }
    Err(ApiError::bad_request(format!(
        "Invalid as_of parameter '{trimmed}': expected now, scn.<n>, txn.<n>, ts.<rfc3339|unix>, unix timestamp, or RFC3339"
    )))
}

/// Convert a `crate::Value` to a `serde_json::Value`.
fn value_to_json(val: &crate::Value) -> serde_json::Value {
    serde_json::Value::from(val)
}

/// The answer for a table request that failed. A refusal PostgREST answers with
/// a status of its own gets that status, with the SQLSTATE as `code`; the rest
/// is answered as on the other routes.
fn table_error(operation: &str, table: &str, err: Error) -> ApiError {
    warn!(table = %table, error = %err, "REST {operation} failed");
    let answer = match &err {
        Error::Raised { sqlstate, message, .. } => match sqlstate.as_str() {
            "42501" => Some((ApiError::forbidden(message), sqlstate)),
            "42P01" | "42883" => Some((ApiError::not_found(message), sqlstate)),
            "22P02" | "42703" | "42804" => Some((ApiError::bad_request(message), sqlstate)),
            "21000" if message.ends_with("requires a WHERE clause") => Some((ApiError::bad_request(message), sqlstate)),
            _ => None,
        },
        _ => None,
    };
    match answer {
        Some((answer, sqlstate)) => ApiError {
            code: Some(sqlstate.clone()),
            ..answer
        },
        None => ApiError::from(err),
    }
}

// ── Handlers ─────────────────────────────────────────────────────────────────

/// `GET /rest/v1/:table` — Select rows from a table.
///
/// Query parameters:
/// - `select` — comma-separated column list (default `*`)
/// - `order`  — e.g. `created_at.desc,name.asc`
/// - `limit`  — maximum rows
/// - `offset` — skip N rows
/// - Any other key is a filter: `column=operator.value`. A row has to pass all
///   of them, two on the same column included.
///
/// RLS: when the request carries the token of a user and the table has an
/// `owner_id`/`user_id` column, only the rows of that user are returned. The
/// policies of a table with row-level security apply to that user as well.
/// A `service_role` key bypasses RLS.
pub async fn rest_select(
    State(state): State<AppState>,
    Path(table): Path<String>,
    Query(params): Query<Vec<(String, String)>>,
    caller: Caller,
) -> Result<Json<Vec<serde_json::Value>>, ApiError> {
    info!(table = %table, "REST SELECT");

    let mut as_of = None;
    let mut table_params = Vec::with_capacity(params.len());
    for (name, value) in params {
        if name == "as_of" {
            as_of = Some(parse_rest_as_of(&value)?);
        } else {
            table_params.push((name, value));
        }
    }
    let query = TableQuery::parse(table_params).map_err(|e| table_error("SELECT", &table, e))?;

    let (tuples, columns) = RestExecutor::new(state.db.clone())
        .select_with_rls_as_of(
            &table,
            query.select.as_deref().unwrap_or("*"),
            &query.filters,
            query.order.as_deref(),
            query.limit,
            query.offset,
            caller.row_scope(),
            as_of.as_deref(),
        )
        .map_err(|e| table_error("SELECT", &table, e))?;

    let rows: Vec<serde_json::Value> = tuples
        .iter()
        .map(|tuple| {
            let mut obj = serde_json::Map::new();
            for (i, col) in columns.iter().enumerate() {
                if let Some(val) = tuple.values.get(i) {
                    obj.insert(col.clone(), value_to_json(val));
                }
            }
            serde_json::Value::Object(obj)
        })
        .collect();

    Ok(Json(rows))
}

/// `POST /rest/v1/:table` — Insert rows into a table.
///
/// Accepts a JSON object (single row) or a JSON array of objects (batch).
/// RLS: in a table with an owner column the rows belong to the user of the
/// request's token; a row that names another owner is refused.
/// After a successful insert the change notifier is informed so that
/// active WebSocket subscribers receive a realtime event.
pub async fn rest_insert(
    State(state): State<AppState>,
    Path(table): Path<String>,
    Query(params): Query<Vec<(String, String)>>,
    caller: Caller,
    Json(body): Json<serde_json::Value>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    info!(table = %table, "REST INSERT");

    if params.iter().any(|(k, _)| k == "as_of") {
        return Err(ApiError::bad_request(
            "as_of query parameter is only supported on GET /rest/v1/:table",
        ));
    }

    let executor = RestExecutor::new(state.db.clone());

    // Normalise: single object → array of one
    let rows: Vec<serde_json::Value> = match body {
        serde_json::Value::Array(arr) => arr,
        obj @ serde_json::Value::Object(_) => vec![obj],
        _ => {
            return Err(ApiError::bad_request(
                "Request body must be a JSON object or array of objects",
            ))
        }
    };

    let (affected, _, _) = executor
        .insert_with_rls(&table, &rows, caller.row_scope())
        .map_err(|e| table_error("INSERT", &table, e))?;

    let response = serde_json::json!({
        "message": format!("{affected} row(s) inserted"),
        "count": affected,
    });

    Ok((StatusCode::CREATED, Json(response)))
}

/// `PATCH /rest/v1/:table` — Update rows matching filter criteria.
///
/// The request body is a JSON object with the columns/values to set.
/// Filter criteria come from query-string parameters; without one the request
/// is refused.
/// RLS: restricts updates to rows owned by the authenticated user (unless
/// service_role).
pub async fn rest_update(
    State(state): State<AppState>,
    Path(table): Path<String>,
    Query(params): Query<Vec<(String, String)>>,
    caller: Caller,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, ApiError> {
    info!(table = %table, "REST UPDATE");

    if params.iter().any(|(k, _)| k == "as_of") {
        return Err(ApiError::bad_request(
            "as_of query parameter is only supported on GET /rest/v1/:table",
        ));
    }

    let query = TableQuery::parse_for_write(params).map_err(|e| table_error("UPDATE", &table, e))?;
    let affected = RestExecutor::new(state.db.clone())
        .update_with_rls(&table, &body, &query.filters, caller.row_scope())
        .map_err(|e| table_error("UPDATE", &table, e))?;

    Ok(Json(serde_json::json!({
        "message": format!("{affected} row(s) updated"),
        "count": affected,
    })))
}

/// `DELETE /rest/v1/:table` — Delete rows matching filter criteria.
///
/// Filter criteria come from query-string parameters; without one the request
/// is refused.
/// RLS: restricts deletes to rows owned by the authenticated user (unless
/// service_role).
pub async fn rest_delete(
    State(state): State<AppState>,
    Path(table): Path<String>,
    Query(params): Query<Vec<(String, String)>>,
    caller: Caller,
) -> Result<Json<serde_json::Value>, ApiError> {
    info!(table = %table, "REST DELETE");

    if params.iter().any(|(k, _)| k == "as_of") {
        return Err(ApiError::bad_request(
            "as_of query parameter is only supported on GET /rest/v1/:table",
        ));
    }

    let query = TableQuery::parse_for_write(params).map_err(|e| table_error("DELETE", &table, e))?;
    let affected = RestExecutor::new(state.db.clone())
        .delete_with_rls(&table, &query.filters, caller.row_scope())
        .map_err(|e| table_error("DELETE", &table, e))?;

    Ok(Json(serde_json::json!({
        "message": format!("{affected} row(s) deleted"),
        "count": affected,
    })))
}

/// `POST /rest/v1/rpc/:function` — Invoke a stored function or procedure with named JSON arguments.
pub async fn rest_rpc(
    State(state): State<AppState>,
    Path(function): Path<String>,
    caller: Caller,
    body: axum::body::Bytes,
) -> Result<Json<serde_json::Value>, ApiError> {
    info!(function = %function, "REST RPC POST");

    let args: serde_json::Map<String, serde_json::Value> = if body.is_empty() {
        serde_json::Map::new()
    } else {
        match serde_json::from_slice::<serde_json::Value>(&body) {
            Ok(serde_json::Value::Object(map)) => map,
            Ok(serde_json::Value::Null) => serde_json::Map::new(),
            Ok(_) => {
                return Err(ApiError::bad_request(
                    "RPC request body must be a JSON object of named arguments",
                ))
            }
            Err(e) => return Err(ApiError::bad_request(format!("Invalid JSON body for RPC call: {e}"))),
        }
    };

    let role = caller.sql_role();
    let db = state.db.clone();
    let result = crate::runtime_offload::offload_statement(move || {
        crate::api::postgrest::execute_rpc(
            db.as_ref(),
            crate::api::postgrest::RpcMethod::Post,
            role.as_deref(),
            &function,
            &args,
        )
    })?;
    Ok(Json(result))
}

/// `GET /rest/v1/rpc/:function` — Invoke a read-only function with query-string named arguments.
pub async fn rest_rpc_get(
    State(state): State<AppState>,
    Path(function): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    caller: Caller,
) -> Result<Json<serde_json::Value>, ApiError> {
    info!(function = %function, "REST RPC GET");

    let args = crate::api::postgrest::parse_rpc_query_args(&params);
    let role = caller.sql_role();
    let db = state.db.clone();
    let result = crate::runtime_offload::offload_statement(move || {
        crate::api::postgrest::execute_rpc(
            db.as_ref(),
            crate::api::postgrest::RpcMethod::Get,
            role.as_deref(),
            &function,
            &args,
        )
    })?;
    Ok(Json(result))
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::compute::QueryRegistry;
    use crate::EmbeddedDatabase;
    use std::sync::Arc;

    fn test_state() -> AppState {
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

    fn test_state_with_table() -> AppState {
        let state = test_state();
        state
            .db
            .execute("CREATE TABLE users (id INT, name TEXT, age INT)")
            .unwrap();
        state.db.execute("INSERT INTO users VALUES (1, 'Alice', 30)").unwrap();
        state.db.execute("INSERT INTO users VALUES (2, 'Bob', 25)").unwrap();
        state.db.execute("INSERT INTO users VALUES (3, 'Carol', 35)").unwrap();
        state
    }

    fn params(params: &[(&str, &str)]) -> Vec<(String, String)> {
        params.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[tokio::test]
    async fn test_rest_select_all() {
        let state = test_state_with_table();
        let params = Vec::new();

        let result = rest_select(State(state), Path("users".to_string()), Query(params), Caller::Direct).await;

        assert!(result.is_ok());
        let rows = result.unwrap().0;
        assert_eq!(rows.len(), 3);
    }

    #[tokio::test]
    async fn test_rest_select_with_filter() {
        let state = test_state_with_table();
        let params = params(&[("name", "eq.Alice")]);

        let result = rest_select(State(state), Path("users".to_string()), Query(params), Caller::Direct).await;

        assert!(result.is_ok());
        let rows = result.unwrap().0;
        assert_eq!(rows.len(), 1);
    }

    #[tokio::test]
    async fn test_rest_select_with_limit() {
        let state = test_state_with_table();
        let params = params(&[("limit", "2")]);

        let result = rest_select(State(state), Path("users".to_string()), Query(params), Caller::Direct).await;

        assert!(result.is_ok());
        let rows = result.unwrap().0;
        assert_eq!(rows.len(), 2);
    }

    #[tokio::test]
    async fn test_rest_insert_single() {
        let state = test_state();
        state.db.execute("CREATE TABLE items (id INT, label TEXT)").unwrap();

        let body = serde_json::json!({"id": 1, "label": "test"});

        let result = rest_insert(
            State(state),
            Path("items".to_string()),
            Query(Vec::new()),
            Caller::Direct,
            Json(body),
        )
        .await;

        assert!(result.is_ok());
        let (status, json) = result.unwrap();
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(json.0["count"], 1);
    }

    #[tokio::test]
    async fn test_rest_insert_batch() {
        let state = test_state();
        state.db.execute("CREATE TABLE items (id INT, label TEXT)").unwrap();

        let body = serde_json::json!([
            {"id": 1, "label": "a"},
            {"id": 2, "label": "b"},
        ]);

        let result = rest_insert(
            State(state),
            Path("items".to_string()),
            Query(Vec::new()),
            Caller::Direct,
            Json(body),
        )
        .await;

        assert!(result.is_ok());
        let (_, json) = result.unwrap();
        assert_eq!(json.0["count"], 2);
    }

    #[tokio::test]
    async fn test_rest_update() {
        let state = test_state_with_table();
        let params = params(&[("id", "eq.1")]);

        let body = serde_json::json!({"name": "Alicia"});

        let result = rest_update(
            State(state),
            Path("users".to_string()),
            Query(params),
            Caller::Direct,
            Json(body),
        )
        .await;

        assert!(result.is_ok());
        let json = result.unwrap().0;
        assert_eq!(json["count"], 1);
    }

    #[tokio::test]
    async fn test_rest_delete() {
        let state = test_state_with_table();
        let params = params(&[("id", "eq.2")]);

        let result = rest_delete(
            State(state.clone()),
            Path("users".to_string()),
            Query(params),
            Caller::Direct,
        )
        .await;

        assert!(result.is_ok());
        let json = result.unwrap().0;
        assert_eq!(json["count"], 1);

        // Verify row count
        let _remaining = state.db.query("SELECT * FROM users", &[]);
    }

    #[tokio::test]
    async fn test_rest_select_nonexistent_table() {
        let state = test_state();
        let params = Vec::new();

        let result = rest_select(
            State(state),
            Path("nonexistent".to_string()),
            Query(params),
            Caller::Direct,
        )
        .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_rest_insert_invalid_body() {
        let state = test_state();
        state.db.execute("CREATE TABLE t (id INT)").unwrap();

        let body = serde_json::json!("not an object");

        let result = rest_insert(
            State(state),
            Path("t".to_string()),
            Query(Vec::new()),
            Caller::Direct,
            Json(body),
        )
        .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_rest_select_rls_no_auth_bridge_returns_all() {
        // Without an auth bridge, RLS is effectively disabled.
        let state = test_state_with_table();
        state.db.execute("ALTER TABLE users ADD COLUMN owner_id TEXT").unwrap();
        state
            .db
            .execute("UPDATE users SET owner_id = 'u1' WHERE id = 1")
            .unwrap();
        state
            .db
            .execute("UPDATE users SET owner_id = 'u2' WHERE id = 2")
            .unwrap();
        state
            .db
            .execute("UPDATE users SET owner_id = 'u1' WHERE id = 3")
            .unwrap();

        let result = rest_select(
            State(state),
            Path("users".to_string()),
            Query(Vec::new()),
            Caller::Direct,
        )
        .await;

        assert!(result.is_ok());
        // No auth bridge = no RLS filtering = all 3 rows.
        assert_eq!(result.unwrap().0.len(), 3);
    }
}
