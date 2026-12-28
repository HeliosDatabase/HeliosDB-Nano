//! PostgREST-compatible RPC execution (`POST /rest/v1/rpc/:function` and
//! `GET /rest/v1/rpc/:function`).
//!
//! Invokes user-defined SQL/PLpgSQL functions, stored procedures, built-in
//! table-valued functions, and built-in zero-argument scalar functions with
//! named arguments (`fn_name(arg := val, ...)`), executing inside a database
//! session bound to the authenticated request role so `EXECUTE` grants, table
//! grants, and row-level security policies are enforced identically to wire
//! clients.

use std::collections::HashMap;
use std::sync::Arc;

use axum::http::StatusCode;

use crate::api::internal_tables::{is_hidden_table, routine_reads_private_table};
use crate::api::models::ApiError;
use crate::session::{IsolationLevel, SessionId};
use crate::{DataType, EmbeddedDatabase, Schema, Tuple, Value};

/// HTTP verb used to invoke `/rest/v1/rpc/:function`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcMethod {
    Post,
    Get,
}

fn validate_rpc_identifier(name: &str) -> Result<String, ApiError> {
    let trimmed = name.trim();
    let mut chars = trimmed.chars();
    let ok_first = chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    if !ok_first || trimmed.len() > 63 || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(ApiError::bad_request(format!("Invalid RPC identifier '{name}'")));
    }
    Ok(trimmed.to_ascii_lowercase())
}

fn is_supported_table_function(name: &str) -> bool {
    matches!(
        name,
        "generate_series"
            | "unnest"
            | "pg_listening_channels"
            | "json_each"
            | "json_each_text"
            | "jsonb_each"
            | "jsonb_each_text"
    ) || crate::sql::branch_diff_functions::is_branch_diff_function(name)
}

fn coerce_json_to_value(raw: &serde_json::Value, target_type: Option<&DataType>) -> Result<Value, ApiError> {
    if raw.is_null() {
        return Ok(Value::Null);
    }

    if let Some(dt) = target_type {
        match dt {
            DataType::Boolean => match raw {
                serde_json::Value::Bool(b) => return Ok(Value::Boolean(*b)),
                serde_json::Value::String(s) => {
                    if let Some(b) = crate::bool_text::read(s) {
                        return Ok(Value::Boolean(b));
                    }
                }
                _ => {}
            },
            DataType::Int2 => {
                if let Some(n) = raw
                    .as_i64()
                    .or_else(|| raw.as_str().and_then(|s| s.parse::<i64>().ok()))
                {
                    let v = i16::try_from(n)
                        .map_err(|_| ApiError::bad_request(format!("Int2 parameter out of range: {n}")))?;
                    return Ok(Value::Int2(v));
                }
            }
            DataType::Int4 => {
                if let Some(n) = raw
                    .as_i64()
                    .or_else(|| raw.as_str().and_then(|s| s.parse::<i64>().ok()))
                {
                    let v = i32::try_from(n)
                        .map_err(|_| ApiError::bad_request(format!("Int4 parameter out of range: {n}")))?;
                    return Ok(Value::Int4(v));
                }
            }
            DataType::Int8 => {
                if let Some(n) = raw
                    .as_i64()
                    .or_else(|| raw.as_str().and_then(|s| s.parse::<i64>().ok()))
                {
                    return Ok(Value::Int8(n));
                }
            }
            DataType::Float4 => {
                if let Some(f) = raw
                    .as_f64()
                    .or_else(|| raw.as_str().and_then(|s| s.parse::<f64>().ok()))
                {
                    return Ok(Value::Float4(f as f32));
                }
            }
            DataType::Float8 => {
                if let Some(f) = raw
                    .as_f64()
                    .or_else(|| raw.as_str().and_then(|s| s.parse::<f64>().ok()))
                {
                    return Ok(Value::Float8(f));
                }
            }
            DataType::Numeric => match raw {
                serde_json::Value::Number(n) => return Ok(Value::Numeric(n.to_string())),
                serde_json::Value::String(s) => return Ok(Value::Numeric(s.clone())),
                _ => {}
            },
            DataType::Text | DataType::Varchar(_) | DataType::Char(_) => match raw {
                serde_json::Value::String(s) => return Ok(Value::String(s.clone())),
                other => return Ok(Value::String(other.to_string())),
            },
            DataType::Json | DataType::Jsonb => match raw {
                serde_json::Value::String(s) => return Ok(Value::Json(s.clone())),
                other => return Ok(Value::Json(other.to_string())),
            },
            DataType::Uuid => {
                if let Some(s) = raw.as_str() {
                    let u = uuid::Uuid::parse_str(s)
                        .map_err(|e| ApiError::bad_request(format!("Invalid UUID parameter: {e}")))?;
                    return Ok(Value::Uuid(u));
                }
            }
            _ => {}
        }
    }

    Ok(match raw {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Boolean(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if let Ok(i32_v) = i32::try_from(i) {
                    Value::Int4(i32_v)
                } else {
                    Value::Int8(i)
                }
            } else if let Some(f) = n.as_f64() {
                Value::Float8(f)
            } else {
                Value::Null
            }
        }
        serde_json::Value::String(s) => Value::String(s.clone()),
        serde_json::Value::Array(arr) => {
            let mut items = Vec::with_capacity(arr.len());
            for item in arr {
                items.push(coerce_json_to_value(item, None)?);
            }
            Value::Array(items)
        }
        serde_json::Value::Object(_) => Value::Json(raw.to_string()),
    })
}

fn resolve_named_routine_args(
    routine_name: &str,
    declared: &[crate::sql::logical_plan::FunctionParam],
    supplied: &serde_json::Map<String, serde_json::Value>,
) -> Result<(Vec<Value>, String), ApiError> {
    let mut lowered_map: HashMap<String, &serde_json::Value> = HashMap::with_capacity(supplied.len());
    for (k, v) in supplied {
        let key = validate_rpc_identifier(k)?;
        if lowered_map.insert(key.clone(), v).is_some() {
            return Err(ApiError::bad_request(format!(
                "Duplicate argument '{key}' in RPC call to '{routine_name}'"
            )));
        }
    }

    for key in lowered_map.keys() {
        let matches_param = declared.iter().any(|p| p.name.eq_ignore_ascii_case(key));
        if !matches_param {
            return Err(ApiError::bad_request(format!(
                "Unknown argument '{key}' for routine '{routine_name}'"
            )));
        }
    }

    let evaluator = crate::sql::Evaluator::new(Arc::new(Schema::new(Vec::new())));
    let empty_tuple = Tuple::new(Vec::new());
    let mut values = Vec::with_capacity(declared.len());
    let mut named_display = Vec::with_capacity(declared.len());

    for (idx, param) in declared.iter().enumerate() {
        let key = param.name.to_ascii_lowercase();
        let val = if let Some(raw) = lowered_map.get(&key) {
            coerce_json_to_value(raw, Some(&param.data_type))?
        } else if let Some(default_expr) = &param.default {
            evaluator.evaluate(default_expr, &empty_tuple).map_err(ApiError::from)?
        } else {
            return Err(ApiError::bad_request(format!(
                "Missing required argument '{}' for routine '{routine_name}'",
                param.name
            )));
        };
        values.push(val);
        named_display.push(format!("{key} := ${}", idx + 1));
    }

    let audit_sig = format!("{routine_name}({})", named_display.join(", "));
    Ok((values, audit_sig))
}

/// Convert query string parameters on `GET /rest/v1/rpc/:function` into typed JSON values.
#[must_use]
pub fn parse_rpc_query_args(query: &HashMap<String, String>) -> serde_json::Map<String, serde_json::Value> {
    let mut map = serde_json::Map::with_capacity(query.len());
    for (k, v) in query {
        if k == "apikey" {
            continue;
        }
        let parsed = if v.eq_ignore_ascii_case("null") {
            serde_json::Value::Null
        } else if v.eq_ignore_ascii_case("true") {
            serde_json::Value::Bool(true)
        } else if v.eq_ignore_ascii_case("false") {
            serde_json::Value::Bool(false)
        } else if let Ok(i) = v.parse::<i64>() {
            serde_json::Value::Number(i.into())
        } else if let Ok(f) = v.parse::<f64>() {
            serde_json::Number::from_f64(f)
                .map(serde_json::Value::Number)
                .unwrap_or_else(|| serde_json::Value::String(v.clone()))
        } else {
            serde_json::Value::String(v.clone())
        };
        map.insert(k.clone(), parsed);
    }
    map
}

fn format_rpc_rows(tuples: &[Tuple], schema: &Schema, scalar_collapse: bool) -> serde_json::Value {
    if scalar_collapse && schema.columns.len() == 1 {
        if let Some(first_row) = tuples.first() {
            if let Some(first_val) = first_row.values.first() {
                return serde_json::Value::from(first_val);
            }
        }
        return serde_json::Value::Null;
    }

    let rows: Vec<serde_json::Value> = tuples
        .iter()
        .map(|tuple| {
            let mut obj = serde_json::Map::with_capacity(schema.columns.len());
            for (idx, col) in schema.columns.iter().enumerate() {
                if let Some(val) = tuple.values.get(idx) {
                    obj.insert(col.name.clone(), serde_json::Value::from(val));
                }
            }
            serde_json::Value::Object(obj)
        })
        .collect();
    serde_json::Value::Array(rows)
}

/// The rows of a branch diff function without those about the server's own
/// tables.
fn without_hidden_tables(function: &str, mut rows: Vec<Tuple>, schema: &Schema) -> Vec<Tuple> {
    if crate::sql::branch_diff_functions::is_branch_diff_function(function) {
        let subject = schema
            .columns
            .iter()
            .position(|column| matches!(column.name.as_str(), "table_name" | "object_name"));
        rows.retain(|row| match subject.and_then(|at| row.values.get(at)) {
            Some(Value::String(name)) => !is_hidden_table(name),
            _ => true,
        });
    }
    rows
}

fn record_rpc_audit(role: Option<&str>, sql: &str, outcome: &str, rows: u64) {
    if crate::audit::sink::active().is_none() {
        return;
    }
    let ctx = crate::audit::sink::Context {
        session: 0,
        role: role.unwrap_or("heliosdb").to_string(),
        client: "http-rpc".to_string(),
        database: "heliosdb".to_string(),
        branch: "main".to_string(),
    };
    let _ = crate::audit::sink::record_statement(&ctx, sql, outcome, rows);
}

/// Invoke a SQL/PLpgSQL function, built-in table/scalar function, or procedure
/// with named arguments (`fn_name(arg := val, ...)`) inside a database session
/// bound to `request_role`.
///
/// # Errors
/// Returns [`ApiError`] (`400`, `403`, `404`, `405`, `422`) on validation,
/// privilege, RLS, or execution failure.
pub fn execute_rpc(
    db: &EmbeddedDatabase,
    method: RpcMethod,
    request_role: Option<&str>,
    function: &str,
    args: &serde_json::Map<String, serde_json::Value>,
) -> Result<serde_json::Value, ApiError> {
    let trimmed = function.trim();
    if routine_reads_private_table(db, trimmed) {
        return Err(ApiError {
            code: Some("42P01".to_string()),
            ..ApiError::not_found(format!("RPC function '{function}' does not exist"))
        });
    }
    let fn_name = validate_rpc_identifier(trimmed)?;

    let effective_role: Option<String> = match request_role {
        Some("service_role") | None => None,
        Some(role_candidate) => {
            let snap = crate::privileges::catalog::snapshot(&db.storage).map_err(ApiError::from)?;
            if snap.role(role_candidate).is_some() {
                Some(role_candidate.to_string())
            } else {
                None
            }
        }
    };

    let session_user = effective_role
        .as_deref()
        .or_else(|| request_role.filter(|r| *r != "service_role"))
        .unwrap_or("heliosdb");
    let sid = db
        .create_session(session_user, IsolationLevel::ReadCommitted)
        .map_err(ApiError::from)?;
    struct RpcSessionCleanup<'a> {
        db: &'a EmbeddedDatabase,
        sid: SessionId,
    }
    impl Drop for RpcSessionCleanup<'_> {
        fn drop(&mut self) {
            let _ = self.db.destroy_session(self.sid);
        }
    }
    let _session_guard = RpcSessionCleanup { db, sid };

    if let Some(role) = &effective_role {
        db.set_session_login_user(sid, Some(role.clone()))
            .map_err(ApiError::from)?;
    } else {
        db.set_session_login_user(sid, None)
            .map_err(ApiError::from)?;
    }
    if let Ok(lock) = db.session_manager.get_session(sid) {
        let scoped = Arc::clone(&lock.read().scoped);
        db.storage
            .bind_session_branch(&scoped, "main")
            .map_err(ApiError::from)?;
    }
    if method == RpcMethod::Get {
        db.execute_for_session(sid, "SET default_transaction_read_only = on")
            .map_err(ApiError::from)?;
    }

    let _pin_guard = effective_role.as_deref().map(crate::privileges::request::pin_account);

    // 1. User-defined stored function
    if let Some(stored_fn) = db.function_registry.get_function(&fn_name) {
        let (params, audit_call) = resolve_named_routine_args(&fn_name, &stored_fn.params, args)?;
        let placeholders: Vec<String> = (1..=params.len()).map(|i| format!("${i}")).collect();
        let sql = format!("SELECT {fn_name}({})", placeholders.join(", "));
        let audit_sql = format!("/* rpc {audit_call} */ {sql}");
        return match db.query_params_with_schema_for_session(sid, &sql, &params) {
            Ok((rows, schema)) => {
                record_rpc_audit(effective_role.as_deref(), &audit_sql, "ok", rows.len() as u64);
                Ok(format_rpc_rows(&rows, &schema, true))
            }
            Err(err) => {
                let code = err.raised_sqlstate().unwrap_or("XX000");
                record_rpc_audit(effective_role.as_deref(), &audit_sql, code, 0);
                Err(ApiError::from(err))
            }
        };
    }

    // 2. User-defined stored procedure
    if let Some(stored_proc) = db.function_registry.get_procedure(&fn_name) {
        if method == RpcMethod::Get {
            return Err(ApiError::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "MethodNotAllowed",
                format!("Procedure '{fn_name}' cannot be invoked via GET; use POST"),
            ));
        }
        let (params, audit_call) = resolve_named_routine_args(&fn_name, &stored_proc.params, args)?;
        let placeholders: Vec<String> = (1..=params.len()).map(|i| format!("${i}")).collect();
        let sql = format!("CALL {fn_name}({})", placeholders.join(", "));
        let audit_sql = format!("/* rpc {audit_call} */ {sql}");
        return match db.execute_params_for_session(sid, &sql, &params) {
            Ok(affected) => {
                record_rpc_audit(effective_role.as_deref(), &audit_sql, "ok", affected);
                Ok(serde_json::Value::Null)
            }
            Err(err) => {
                let code = err.raised_sqlstate().unwrap_or("XX000");
                record_rpc_audit(effective_role.as_deref(), &audit_sql, code, 0);
                Err(ApiError::from(err))
            }
        };
    }

    // 3. Built-in table-valued function supporting `arg := $N`
    if is_supported_table_function(&fn_name) {
        let mut named_parts = Vec::with_capacity(args.len());
        let mut params = Vec::with_capacity(args.len());
        for (idx, (k, v)) in args.iter().enumerate() {
            let clean_k = validate_rpc_identifier(k)?;
            let param_idx = idx + 1;
            named_parts.push(format!("{clean_k} := ${param_idx}"));
            params.push(coerce_json_to_value(v, None)?);
        }
        let sql = format!("SELECT * FROM {fn_name}({})", named_parts.join(", "));
        return match db.query_params_with_schema_for_session(sid, &sql, &params) {
            Ok((rows, schema)) => {
                let rows = without_hidden_tables(&fn_name, rows, &schema);
                record_rpc_audit(effective_role.as_deref(), &sql, "ok", rows.len() as u64);
                Ok(format_rpc_rows(&rows, &schema, false))
            }
            Err(err) => {
                let code = err.raised_sqlstate().unwrap_or("XX000");
                record_rpc_audit(effective_role.as_deref(), &sql, code, 0);
                Err(ApiError::from(err))
            }
        };
    }

    // 4. Built-in zero-argument scalar function (e.g. `version`, `current_user`)
    if args.is_empty() {
        let sql = format!("SELECT {fn_name}()");
        return match db.query_with_schema_for_session(sid, &sql) {
            Ok((rows, schema)) => {
                record_rpc_audit(effective_role.as_deref(), &sql, "ok", rows.len() as u64);
                Ok(format_rpc_rows(&rows, &schema, true))
            }
            Err(err) => {
                let msg = err.to_string();
                let lower = msg.to_ascii_lowercase();
                record_rpc_audit(effective_role.as_deref(), &sql, "42883", 0);
                if lower.contains("unknown scalar function")
                    || lower.contains("does not exist")
                    || lower.contains("not found")
                {
                    Err(ApiError::not_found(format!("RPC function '{function}' does not exist")))
                } else {
                    Err(ApiError::from(err))
                }
            }
        };
    }

    Err(ApiError::not_found(format!("RPC function '{function}' does not exist")))
}
