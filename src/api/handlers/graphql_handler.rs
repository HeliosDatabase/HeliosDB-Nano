//! GraphQL `/graphql/v1` handler reflecting live `Catalog` tables into queries & mutations.
//!
//! Differentiators vs. standalone GraphQL sidecars:
//! - Zero external service: single-binary live reflection of Nano's `Catalog` + FKs
//! - `O(1)` / `O(log N)` keyset cursor pagination via `after`
//! - Native vector kNN (`near: { column, vector, metric }`) and BM25 (`search: { column, query }`)
//! - Full native PostgreSQL RLS (`CREATE POLICY`) + BaaS JWT `owner_id`/`user_id` scoping
//! - Copy-on-write branch-per-PR previews via `X-Helios-Branch` / `X-HeliosDB-Branch`

#![forbid(unsafe_code)]

use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use serde::Deserialize;
use serde_json::{json, Map, Value as JsonValue};
use std::cell::Cell;
use std::collections::HashSet;
use std::sync::Arc;

use crate::api::caller::{Caller, RowScope};
use crate::api::graphql_parser::{
    parse_document, Directive, Document, Field, InputValue, Operation, OperationKind, Selection, MAX_DEPTH,
};
use crate::api::graphql_schema::{build_introspection_schema, reflect_catalog, ReflectedSchema, TableMeta};
use crate::api::protocol_common::{
    extract_branch_header, open_protocol_session, quote_sql_ident, run_as_role, ProtocolSessionGuard,
};
use crate::api::server::AppState;
use crate::search::Bm25Index;
use crate::types::{DataType, Value};
use crate::EmbeddedDatabase;

#[derive(Debug, Deserialize)]
pub struct GraphqlPostBody {
    pub query: String,
    #[serde(rename = "operationName", default)]
    pub operation_name: Option<String>,
    #[serde(default)]
    pub variables: Option<JsonValue>,
}

#[derive(Debug, Deserialize)]
pub struct GraphqlGetQuery {
    pub query: String,
    #[serde(rename = "operationName", default)]
    pub operation_name: Option<String>,
    #[serde(default)]
    pub variables: Option<String>,
}

fn gql_err_resp(status: StatusCode, msg: impl Into<String>) -> Response {
    (
        status,
        Json(json!({ "errors": [{ "message": msg.into() }] })),
    )
        .into_response()
}

pub async fn graphql_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<GraphqlPostBody>,
) -> Response {
    let vars = match body.variables {
        Some(JsonValue::Object(m)) => m,
        _ => Map::new(),
    };
    execute_graphql(&state, &headers, &body.query, body.operation_name.as_deref(), &vars, false)
}

pub async fn graphql_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<GraphqlGetQuery>,
) -> Response {
    let vars = match q.variables {
        Some(ref s) if !s.trim().is_empty() => match serde_json::from_str::<JsonValue>(s) {
            Ok(JsonValue::Object(m)) => m,
            _ => return gql_err_resp(StatusCode::BAD_REQUEST, "variables query parameter must be a JSON object"),
        },
        _ => Map::new(),
    };
    execute_graphql(&state, &headers, &q.query, q.operation_name.as_deref(), &vars, true)
}

struct ExecCtx<'a> {
    db: &'a EmbeddedDatabase,
    guard: &'a ProtocolSessionGuard,
    schema: &'a ReflectedSchema,
    doc: &'a Document,
    vars: &'a Map<String, JsonValue>,
    /// Rows, relations and fragments the answer is inside of at the moment.
    levels: Cell<usize>,
    row_scope: RowScope<'a>,
}

/// Read something one level further down. A fragment may contain itself: then the
/// data ends it (the children of a leaf), or this does.
fn one_level_down<T>(ctx: &ExecCtx<'_>, read: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    let levels = ctx.levels.get();
    if levels >= MAX_DEPTH || crate::stack_guard::check().is_err() {
        return Err("The answer is nested too deeply".to_string());
    }
    ctx.levels.set(levels + 1);
    let result = read();
    ctx.levels.set(levels);
    result
}

/// How many values the defaults of all variables of an operation may hold. A default
/// can repeat the variable before it several times, so a few can ask for any amount.
const MOST_DEFAULT_VALUES: usize = 1_000_000;

/// The levels of `value` with its variables filled in, after its values were taken
/// off `left`. `None` when that is too much.
fn levels_of_default(
    value: &InputValue,
    vars: &Map<String, JsonValue>,
    left: &mut usize,
    depth: usize,
) -> Option<usize> {
    if depth >= MAX_DEPTH {
        return None;
    }
    crate::stack_guard::check().ok()?;
    let mut below = 0;
    match value {
        InputValue::Variable(name) => {
            return match vars.get(name) {
                Some(filled_in) => levels_of_json(filled_in, left, depth).filter(|l| *l <= MAX_DEPTH),
                None => Some(1),
            };
        }
        InputValue::List(items) => {
            for item in items {
                below = levels_of_default(item, vars, left, depth + 1)?.max(below);
            }
        }
        InputValue::Object(entries) => {
            for (_, item) in entries {
                below = levels_of_default(item, vars, left, depth + 1)?.max(below);
            }
        }
        _ => {}
    }
    *left = left.checked_sub(1)?;
    Some(below + 1)
}

fn levels_of_json(value: &JsonValue, left: &mut usize, depth: usize) -> Option<usize> {
    if depth >= MAX_DEPTH {
        return None;
    }
    crate::stack_guard::check().ok()?;
    let mut below = 0;
    match value {
        JsonValue::Array(items) => {
            for item in items {
                below = levels_of_json(item, left, depth + 1)?.max(below);
            }
        }
        JsonValue::Object(entries) => {
            for item in entries.values() {
                below = levels_of_json(item, left, depth + 1)?.max(below);
            }
        }
        _ => {}
    }
    *left = left.checked_sub(1)?;
    Some(below + 1)
}

fn execute_graphql(
    state: &AppState,
    headers: &HeaderMap,
    query_str: &str,
    op_name: Option<&str>,
    raw_vars: &Map<String, JsonValue>,
    read_only_http: bool,
) -> Response {
    let doc = match parse_document(query_str) {
        Ok(d) => d,
        Err(e) => {
            let status = if e.unsupported {
                StatusCode::NOT_IMPLEMENTED
            } else {
                StatusCode::BAD_REQUEST
            };
            return gql_err_resp(status, e.message);
        }
    };
    let op = match select_operation(&doc, op_name) {
        Ok(o) => o,
        Err(msg) => return gql_err_resp(StatusCode::BAD_REQUEST, msg),
    };
    if read_only_http && op.kind == OperationKind::Mutation {
        return gql_err_resp(
            StatusCode::METHOD_NOT_ALLOWED,
            "Mutations are not allowed over GET; use POST /graphql/v1",
        );
    }

    let caller = match Caller::resolve(state, headers, &[], None) {
        Ok(caller) => caller,
        Err(e) => return gql_err_resp(e.status, e.message),
    };
    let branch = match extract_branch_header(headers) {
        Ok(b) => b,
        Err(e) => return gql_err_resp(e.status, e.message),
    };
    let role = caller.sql_role();
    let db = Arc::clone(&state.db);
    let guard = match open_protocol_session(&db, role.as_deref(), branch.as_deref(), "graphql") {
        Ok(g) => g,
        Err(e) => return gql_err_resp(e.status, e.message),
    };

    // Merge declared variable defaults with provided variables
    let mut vars = raw_vars.clone();
    let mut left = MOST_DEFAULT_VALUES;
    for vdef in &op.variables {
        if !vars.contains_key(&vdef.name) {
            if let Some(ref dv) = vdef.default_value {
                if levels_of_default(dv, &vars, &mut left, 0).is_none() {
                    return gql_err_resp(
                        StatusCode::BAD_REQUEST,
                        "The default values of the variables are too large or exceed maximum depth",
                    );
                }
                match input_to_json(dv, &vars, 0) {
                    Ok(resolved) => {
                        vars.insert(vdef.name.clone(), resolved);
                    }
                    Err(msg) => return gql_err_resp(StatusCode::BAD_REQUEST, msg),
                }
            }
        }
    }

    // Reflect catalog inside the request's branch scope!
    let branch_name = branch.unwrap_or_else(|| "main".to_string());
    if db.storage.is_ghost_branch(&branch_name) {
        return gql_err_resp(
            StatusCode::FORBIDDEN,
            format!("[GB001] ghost branch '{branch_name}' cannot be queried via unmasked GraphQL"),
        );
    }
    let schema = match db.with_request_branch_scope(&branch_name, || Ok(reflect_catalog(&db.storage.catalog()))) {
        Ok(s) => s,
        Err(e) => return gql_err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };

    let ctx = ExecCtx {
        db: &db,
        guard: &guard,
        schema: &schema,
        doc: &doc,
        vars: &vars,
        levels: Cell::new(0),
        // The grants and policies of a catalog role the token names decide what
        // it reaches. The account of the listener is shared by the users of an
        // application, so there the owner column still counts.
        row_scope: if guard.catalog_role().is_some() && !crate::privileges::request::account_is_set() {
            RowScope::All
        } else {
            caller.row_scope()
        },
    };

    let fields = match collect_fields(
        &ctx,
        &op.selection_set,
        if op.kind == OperationKind::Query {
            "Query"
        } else {
            "Mutation"
        },
    ) {
        Ok(fields) => fields,
        Err(msg) => return gql_err_resp(StatusCode::BAD_REQUEST, msg),
    };
    let mut data = Map::new();
    let mut errors: Vec<JsonValue> = Vec::new();
    for f in fields {
        let res = match op.kind {
            OperationKind::Query => resolve_query_field(&ctx, f),
            OperationKind::Mutation => resolve_mutation_field(&ctx, f),
        };
        match res {
            Ok(v) => {
                data.insert(f.response_key().to_string(), v);
            }
            Err(msg) => {
                data.insert(f.response_key().to_string(), JsonValue::Null);
                errors.push(json!({ "message": msg }));
            }
        }
    }

    let mut out = json!({ "data": data });
    if !errors.is_empty() {
        if let Some(obj) = out.as_object_mut() {
            obj.insert("errors".to_string(), JsonValue::Array(errors));
        }
    }
    (StatusCode::OK, Json(out)).into_response()
}

fn select_operation<'a>(doc: &'a Document, op_name: Option<&str>) -> Result<&'a Operation, String> {
    if let Some(name) = op_name.filter(|s| !s.is_empty()) {
        return doc
            .operations
            .iter()
            .find(|o| o.name.as_deref() == Some(name))
            .ok_or_else(|| format!("Operation '{name}' not found in document"));
    }
    match doc.operations.as_slice() {
        [only] => Ok(only),
        [] => Err("Document contains no operations".to_string()),
        _ => Err("Multiple operations in document; specify operationName".to_string()),
    }
}

fn should_include(dirs: &[Directive], vars: &Map<String, JsonValue>) -> Result<bool, String> {
    for d in dirs {
        let flag = match d.arguments.iter().find(|(k, _)| k == "if") {
            Some((_, v)) => input_to_json(v, vars, 0)?.as_bool(),
            None => None,
        };
        match (d.name.as_str(), flag) {
            ("include", Some(false)) => return Ok(false),
            ("skip", Some(true)) => return Ok(false),
            _ => {}
        }
    }
    Ok(true)
}

fn collect_fields<'a>(ctx: &ExecCtx<'a>, sels: &'a [Selection], runtime_type: &str) -> Result<Vec<&'a Field>, String> {
    let mut out = Vec::new();
    collect_fields_into(ctx, sels, runtime_type, &mut HashSet::new(), &mut out)?;
    Ok(out)
}

/// Every fragment counts once per selection set, however often it is spread
/// there (GraphQL, 6.3.2).
fn collect_fields_into<'a>(
    ctx: &ExecCtx<'a>,
    sels: &'a [Selection],
    runtime_type: &str,
    visited: &mut HashSet<&'a str>,
    out: &mut Vec<&'a Field>,
) -> Result<(), String> {
    for sel in sels {
        match sel {
            Selection::Field(f) => {
                if should_include(&f.directives, ctx.vars)? {
                    out.push(f);
                }
            }
            Selection::InlineFragment {
                type_condition,
                directives,
                selection_set,
            } => {
                if !should_include(directives, ctx.vars)? {
                    continue;
                }
                if type_condition
                    .as_deref()
                    .is_none_or(|tc| tc == runtime_type)
                {
                    one_level_down(ctx, || {
                        collect_fields_into(ctx, selection_set, runtime_type, visited, out)
                    })?;
                }
            }
            Selection::FragmentSpread { name, directives } => {
                if !should_include(directives, ctx.vars)? {
                    continue;
                }
                if !visited.insert(name.as_str()) {
                    continue;
                }
                if let Some(frag) = ctx.doc.fragments.get(name) {
                    if frag.type_condition == runtime_type {
                        one_level_down(ctx, || {
                            collect_fields_into(ctx, &frag.selection_set, runtime_type, visited, out)
                        })?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn input_to_json(val: &InputValue, vars: &Map<String, JsonValue>, depth: usize) -> Result<JsonValue, String> {
    if depth >= MAX_DEPTH {
        return Err("GraphQL input value exceeds maximum nesting depth".to_string());
    }
    crate::stack_guard::check().map_err(|e| e.to_string())?;
    match val {
        InputValue::Variable(name) => Ok(vars.get(name).cloned().unwrap_or(JsonValue::Null)),
        InputValue::Int(i) => Ok(json!(i)),
        InputValue::Float(f) => Ok(json!(f)),
        InputValue::String(s) => Ok(JsonValue::String(s.clone())),
        InputValue::Boolean(b) => Ok(JsonValue::Bool(*b)),
        InputValue::Null => Ok(JsonValue::Null),
        InputValue::Enum(e) => Ok(JsonValue::String(e.clone())),
        InputValue::List(items) => {
            let mut arr = Vec::with_capacity(items.len());
            for it in items {
                arr.push(input_to_json(it, vars, depth + 1)?);
            }
            Ok(JsonValue::Array(arr))
        }
        InputValue::Object(entries) => {
            let mut m = Map::new();
            for (k, v) in entries {
                m.insert(k.clone(), input_to_json(v, vars, depth + 1)?);
            }
            Ok(JsonValue::Object(m))
        }
    }
}

fn get_arg_json(ctx: &ExecCtx<'_>, field: &Field, name: &str) -> Result<Option<JsonValue>, String> {
    let Some((_, val)) = field.arguments.iter().find(|(k, _)| k == name) else {
        return Ok(None);
    };
    input_to_json(val, ctx.vars, 0).map(Some)
}

fn parse_non_neg_int_arg(ctx: &ExecCtx<'_>, field: &Field, name: &str) -> Result<Option<usize>, String> {
    let Some(val) = get_arg_json(ctx, field, name)? else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let Some(u) = val.as_u64() else {
        return Err(format!("Argument '{name}' must be a non-negative integer"));
    };
    usize::try_from(u)
        .map(Some)
        .map_err(|_| format!("Argument '{name}' is out of range"))
}

fn json_to_sql_value(v: &JsonValue, col_ty: Option<&DataType>) -> Result<Value, String> {
    if v.is_null() {
        return Ok(Value::Null);
    }
    if let Some(DataType::Vector(_)) = col_ty {
        let Some(arr) = v.as_array() else {
            return Err("Expected array for vector column".to_string());
        };
        let mut vec = Vec::with_capacity(arr.len());
        for x in arr {
            let Some(f) = x.as_f64() else {
                return Err("Vector elements must be numeric".to_string());
            };
            if !f.is_finite() {
                return Err("Vector elements must be finite numbers".to_string());
            }
            vec.push(f as f32);
        }
        return Ok(Value::Vector(vec));
    }
    if let Some(DataType::Json | DataType::Jsonb) = col_ty {
        return Ok(Value::Json(v.to_string()));
    }
    match v {
        JsonValue::Null => Ok(Value::Null),
        JsonValue::Bool(b) => Ok(Value::Boolean(*b)),
        JsonValue::Number(n) => {
            if matches!(col_ty, Some(DataType::Int2)) {
                let i = n
                    .as_i64()
                    .ok_or_else(|| format!("Value {v} is not a valid Int2 integer"))?;
                let i16_val =
                    i16::try_from(i).map_err(|_| format!("Value {v} is out of range for Int2"))?;
                return Ok(Value::Int2(i16_val));
            }
            if matches!(col_ty, Some(DataType::Int4)) {
                let i = n
                    .as_i64()
                    .ok_or_else(|| format!("Value {v} is not a valid Int4 integer"))?;
                let i32_val =
                    i32::try_from(i).map_err(|_| format!("Value {v} is out of range for Int4"))?;
                return Ok(Value::Int4(i32_val));
            }
            if matches!(col_ty, Some(DataType::Int8)) {
                let i = n
                    .as_i64()
                    .ok_or_else(|| format!("Value {v} is out of range or not a valid Int8 integer"))?;
                return Ok(Value::Int8(i));
            }
            if let Some(i) = n.as_i64() {
                Ok(Value::Int8(i))
            } else {
                Ok(Value::Float8(n.as_f64().unwrap_or(0.0)))
            }
        }
        JsonValue::String(s) => Ok(Value::String(s.clone())),
        JsonValue::Array(_) | JsonValue::Object(_) => Ok(Value::Json(v.to_string())),
    }
}

fn sql_val_to_json(v: &Value) -> JsonValue {
    match v {
        Value::Json(s) => serde_json::from_str(s).unwrap_or_else(|_| JsonValue::String(s.clone())),
        Value::Vector(vec) => json!(vec),
        other => JsonValue::from(other),
    }
}

fn baas_rls_col(tm: &TableMeta) -> Option<&str> {
    if tm.columns.iter().any(|c| c.name == "owner_id") {
        Some("owner_id")
    } else if tm.columns.iter().any(|c| c.name == "user_id") {
        Some("user_id")
    } else {
        None
    }
}

/// The condition that limits a request to the rows its caller owns.
fn owner_condition(tm: &TableMeta, ctx: &ExecCtx<'_>, params: &mut Vec<Value>) -> Result<Option<String>, String> {
    let Some(rcol) = baas_rls_col(tm) else {
        return Ok(None);
    };
    match ctx.row_scope {
        RowScope::All => Ok(None),
        RowScope::Nobody => Ok(Some("1 = 0".to_string())),
        RowScope::Owner(uid) => {
            let qcol = quote_sql_ident(rcol).map_err(|e| e.message)?;
            params.push(Value::String(uid.to_string()));
            Ok(Some(format!("{qcol} = ${}", params.len())))
        }
    }
}

/// Refuse values that make a row somebody else's. A new row without an owner
/// gets the caller, so it is refused only for a caller who is nobody.
fn require_own_row(
    tm: &TableMeta,
    ctx: &ExecCtx<'_>,
    values: &Map<String, JsonValue>,
    is_new: bool,
) -> Result<(), String> {
    let Some(rcol) = baas_rls_col(tm) else {
        return Ok(());
    };
    let own = match (ctx.row_scope, values.get(rcol)) {
        (RowScope::All, _) => true,
        (RowScope::Nobody, given) => given.is_none() && !is_new,
        (RowScope::Owner(_), None) => true,
        (RowScope::Owner(uid), Some(given)) => given.as_str() == Some(uid),
    };
    if own {
        Ok(())
    } else {
        Err(format!(
            "new row violates row-level security policy for table \"{}\"",
            tm.name
        ))
    }
}

fn col_type<'a>(tm: &'a TableMeta, col_name: &str) -> Option<&'a DataType> {
    tm.columns.iter().find(|c| c.name == col_name).map(|c| &c.data_type)
}

fn build_where_clause(
    tm: &TableMeta,
    where_json: Option<&JsonValue>,
    ctx: &ExecCtx<'_>,
    params: &mut Vec<Value>,
) -> Result<String, String> {
    let mut clauses = Vec::new();
    if let Some(w) = where_json {
        let compiled = compile_bool_exp(tm, w, params, 0)?;
        if !compiled.is_empty() {
            clauses.push(compiled);
        }
    }
    clauses.extend(owner_condition(tm, ctx, params)?);
    if clauses.is_empty() {
        Ok(String::new())
    } else {
        Ok(clauses.join(" AND "))
    }
}

fn compile_bool_exp(
    tm: &TableMeta,
    expr: &JsonValue,
    params: &mut Vec<Value>,
    depth: usize,
) -> Result<String, String> {
    if depth >= MAX_DEPTH {
        return Err("GraphQL where expression exceeds maximum nesting depth".to_string());
    }
    crate::stack_guard::check().map_err(|e| e.to_string())?;
    let JsonValue::Object(map) = expr else {
        return Err("where expression must be an object".to_string());
    };
    let mut parts = Vec::new();
    for (k, v) in map {
        match k.as_str() {
            "_and" => {
                let arr = v.as_array().ok_or_else(|| "_and requires a list".to_string())?;
                let mut sub = Vec::new();
                for item in arr {
                    let s = compile_bool_exp(tm, item, params, depth + 1)?;
                    if !s.is_empty() {
                        sub.push(format!("({s})"));
                    }
                }
                if !sub.is_empty() {
                    parts.push(format!("({})", sub.join(" AND ")));
                }
            }
            "_or" => {
                let arr = v.as_array().ok_or_else(|| "_or requires a list".to_string())?;
                let mut sub = Vec::new();
                for item in arr {
                    let s = compile_bool_exp(tm, item, params, depth + 1)?;
                    if !s.is_empty() {
                        sub.push(format!("({s})"));
                    }
                }
                if !sub.is_empty() {
                    parts.push(format!("({})", sub.join(" OR ")));
                }
            }
            "_not" => {
                let s = compile_bool_exp(tm, v, params, depth + 1)?;
                if !s.is_empty() {
                    parts.push(format!("NOT ({s})"));
                }
            }
            col_name => {
                let cty = col_type(tm, col_name)
                    .ok_or_else(|| format!("Unknown column '{col_name}' on table '{}'", tm.name))?;
                let qcol = quote_sql_ident(col_name).map_err(|e| e.message)?;
                let ops = v
                    .as_object()
                    .ok_or_else(|| format!("Filter for column '{col_name}' must be an operator object"))?;
                for (op, operand) in ops {
                    match op.as_str() {
                        "_is_null" => {
                            if operand.as_bool() == Some(true) {
                                parts.push(format!("{qcol} IS NULL"));
                            } else {
                                parts.push(format!("{qcol} IS NOT NULL"));
                            }
                        }
                        "_eq" | "_neq" | "_gt" | "_gte" | "_lt" | "_lte" | "_like" | "_ilike" => {
                            let sql_op = match op.as_str() {
                                "_eq" => "=",
                                "_neq" => "<>",
                                "_gt" => ">",
                                "_gte" => ">=",
                                "_lt" => "<",
                                "_lte" => "<=",
                                "_like" => "LIKE",
                                "_ilike" => "ILIKE",
                                _ => "=",
                            };
                            params.push(json_to_sql_value(operand, Some(cty))?);
                            parts.push(format!("{qcol} {sql_op} ${}", params.len()));
                        }
                        "_in" | "_nin" => {
                            let arr = operand
                                .as_array()
                                .ok_or_else(|| format!("{op} requires a list"))?;
                            if arr.is_empty() {
                                parts.push(if op == "_in" { "1 = 0".to_string() } else { "1 = 1".to_string() });
                            } else {
                                let mut phs = Vec::with_capacity(arr.len());
                                for item in arr {
                                    params.push(json_to_sql_value(item, Some(cty))?);
                                    phs.push(format!("${}", params.len()));
                                }
                                let kw = if op == "_in" { "IN" } else { "NOT IN" };
                                parts.push(format!("{qcol} {kw} ({})", phs.join(", ")));
                            }
                        }
                        other => {
                            return Err(format!("Unsupported where operator '{other}'"));
                        }
                    }
                }
            }
        }
    }
    Ok(parts.join(" AND "))
}

fn compile_order_by(tm: &TableMeta, order_json: Option<&JsonValue>) -> Result<String, String> {
    let Some(oj) = order_json else {
        return Ok(String::new());
    };
    let entries: Vec<&Map<String, JsonValue>> = match oj {
        JsonValue::Object(m) => vec![m],
        JsonValue::Array(arr) => arr.iter().filter_map(JsonValue::as_object).collect(),
        _ => return Err("order_by must be an object or array of objects".to_string()),
    };
    let mut parts = Vec::new();
    for m in entries {
        for (col_name, dir_v) in m {
            if col_type(tm, col_name).is_none() {
                return Err(format!("Unknown order_by column '{col_name}' on table '{}'", tm.name));
            }
            let qcol = quote_sql_ident(col_name).map_err(|e| e.message)?;
            let dir = match dir_v.as_str().map(str::to_ascii_lowercase).as_deref() {
                Some("desc") | Some("desc_nulls_last") => "DESC",
                Some("asc") | Some("asc_nulls_first") | None => "ASC",
                Some(other) => return Err(format!("Invalid order_by direction '{other}'")),
            };
            parts.push(format!("{qcol} {dir}"));
        }
    }
    Ok(parts.join(", "))
}

// ── Query resolvers ──────────────────────────────────────────────────────────

fn resolve_query_field(ctx: &ExecCtx<'_>, field: &Field) -> Result<JsonValue, String> {
    match field.name.as_str() {
        "__typename" => return Ok(JsonValue::String("Query".to_string())),
        "__schema" => {
            let schema_json = build_introspection_schema(ctx.schema);
            return project_json(ctx, &schema_json, &field.selection_set, "__Schema");
        }
        "__type" => {
            let want = get_arg_json(ctx, field, "name")?
                .and_then(|v| v.as_str().map(ToOwned::to_owned))
                .ok_or_else(|| "__type requires string argument 'name'".to_string())?;
            let schema_json = build_introspection_schema(ctx.schema);
            let found = schema_json
                .get("types")
                .and_then(JsonValue::as_array)
                .and_then(|arr| arr.iter().find(|t| t.get("name").and_then(JsonValue::as_str) == Some(want.as_str())));
            return match found {
                Some(t) => project_json(ctx, t, &field.selection_set, "__Type"),
                None => Ok(JsonValue::Null),
            };
        }
        _ => {}
    }

    if let Some(tname) = field.name.strip_suffix("_by_pk") {
        let tm = ctx
            .schema
            .tables
            .get(tname)
            .ok_or_else(|| format!("Unknown query field '{}'", field.name))?;
        if tm.pk_columns.is_empty() {
            return Err(format!("Table '{tname}' has no primary key"));
        }
        let mut params = Vec::new();
        let mut conds = Vec::new();
        for pk in &tm.pk_columns {
            let val = get_arg_json(ctx, field, pk)?
                .ok_or_else(|| format!("{}_by_pk missing primary key argument '{pk}'", tname))?;
            let qcol = quote_sql_ident(pk).map_err(|e| e.message)?;
            params.push(json_to_sql_value(&val, col_type(tm, pk))?);
            conds.push(format!("{qcol} = ${}", params.len()));
        }
        conds.extend(owner_condition(tm, ctx, &mut params)?);
        let qtable = quote_sql_ident(&tm.name).map_err(|e| e.message)?;
        let sql = format!("SELECT * FROM {qtable} WHERE {} LIMIT 1", conds.join(" AND "));
        let rows = query_rows_as_maps(ctx, tm, &sql, &params)?;
        return match rows.first() {
            Some(row) => project_row(ctx, tm, row, &field.selection_set),
            None => Ok(JsonValue::Null),
        };
    }

    if let Some(tname) = field.name.strip_suffix("_aggregate") {
        let tm = ctx
            .schema
            .tables
            .get(tname)
            .ok_or_else(|| format!("Unknown query field '{}'", field.name))?;
        let where_j = get_arg_json(ctx, field, "where")?;
        let mut params = Vec::new();
        let where_sql = build_where_clause(tm, where_j.as_ref(), ctx, &mut params)?;
        let qtable = quote_sql_ident(&tm.name).map_err(|e| e.message)?;
        let sql = if where_sql.is_empty() {
            format!("SELECT COUNT(*) FROM {qtable}")
        } else {
            format!("SELECT COUNT(*) FROM {qtable} WHERE {where_sql}")
        };
        let tuples = run_as_role(ctx.guard.catalog_role(), || {
            ctx.db.query_params_for_session(ctx.guard.session_id(), &sql, &params)
        })
        .map_err(|e| e.to_string())?;
        let count = tuples
            .first()
            .and_then(|t| t.values.first())
            .map_or(0i64, |v| match v {
                Value::Int8(i) => *i,
                Value::Int4(i) => i64::from(*i),
                _ => 0,
            });
        let full = json!({ "aggregate": { "count": count } });
        return project_json(ctx, &full, &field.selection_set, &field.name);
    }

    let tm = ctx
        .schema
        .tables
        .get(&field.name)
        .ok_or_else(|| format!("Unknown query field '{}'", field.name))?;
    let where_j = get_arg_json(ctx, field, "where")?;
    let order_j = get_arg_json(ctx, field, "order_by")?;
    let limit = parse_non_neg_int_arg(ctx, field, "limit")?;
    let offset = parse_non_neg_int_arg(ctx, field, "offset")?;
    let after = get_arg_json(ctx, field, "after")?.and_then(|v| v.as_str().map(ToOwned::to_owned));
    let near = get_arg_json(ctx, field, "near")?;
    let search = get_arg_json(ctx, field, "search")?;

    resolve_table_list(
        ctx,
        tm,
        where_j.as_ref(),
        order_j.as_ref(),
        limit,
        offset,
        after.as_deref(),
        near.as_ref(),
        search.as_ref(),
        None,
        &field.selection_set,
    )
}

#[allow(clippy::too_many_arguments)]
fn resolve_table_list(
    ctx: &ExecCtx<'_>,
    tm: &TableMeta,
    where_j: Option<&JsonValue>,
    order_j: Option<&JsonValue>,
    limit: Option<usize>,
    offset: Option<usize>,
    after_cursor: Option<&str>,
    near_j: Option<&JsonValue>,
    search_j: Option<&JsonValue>,
    extra_filter: Option<(&str, Value)>,
    selection_set: &[Selection],
) -> Result<JsonValue, String> {
    let mut params = Vec::new();
    let mut where_sql = build_where_clause(tm, where_j, ctx, &mut params)?;
    if let Some((col, val)) = extra_filter {
        let qcol = quote_sql_ident(col).map_err(|e| e.message)?;
        params.push(val);
        let cond = format!("{qcol} = ${}", params.len());
        if where_sql.is_empty() {
            where_sql = cond;
        } else {
            where_sql = format!("({where_sql}) AND {cond}");
        }
    }

    let force_order: Option<String> = if let Some(cursor) = after_cursor {
        let pk_col = tm
            .pk_columns
            .first()
            .ok_or_else(|| format!("Table '{}' has no primary key for 'after' cursor", tm.name))?;
        let decoded = BASE64
            .decode(cursor)
            .map_err(|_| "Invalid base64 'after' cursor".to_string())?;
        let raw_s = String::from_utf8(decoded).map_err(|_| "Invalid UTF-8 'after' cursor".to_string())?;
        let jval: JsonValue = serde_json::from_str(&raw_s).unwrap_or(JsonValue::String(raw_s));
        let qpk = quote_sql_ident(pk_col).map_err(|e| e.message)?;
        params.push(json_to_sql_value(&jval, col_type(tm, pk_col))?);
        let cond = format!("{qpk} > ${}", params.len());
        if where_sql.is_empty() {
            where_sql = cond;
        } else {
            where_sql = format!("({where_sql}) AND {cond}");
        }
        Some(format!("{qpk} ASC"))
    } else {
        None
    };

    let order_sql = if let Some(near) = near_j {
        let col = near
            .get("column")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| "near.column is required".to_string())?;
        if col_type(tm, col).is_none() {
            return Err(format!("Unknown vector column '{col}' on table '{}'", tm.name));
        }
        let vec_arr = near
            .get("vector")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| "near.vector array is required".to_string())?;
        let qvec: Vec<f32> = vec_arr.iter().filter_map(|x| x.as_f64().map(|f| f as f32)).collect();
        let op = match near.get("metric").and_then(JsonValue::as_str).unwrap_or("cosine") {
            "cosine" => "<=>",
            "l2" | "euclidean" => "<->",
            "dot" | "inner_product" => "<#>",
            other => return Err(format!("Unsupported near.metric '{other}'")),
        };
        let qcol = quote_sql_ident(col).map_err(|e| e.message)?;
        params.push(Value::Vector(qvec));
        format!("{qcol} {op} ${}", params.len())
    } else if let Some(fo) = force_order {
        fo
    } else {
        compile_order_by(tm, order_j)?
    };

    let qtable = quote_sql_ident(&tm.name).map_err(|e| e.message)?;
    let mut sql = format!("SELECT * FROM {qtable}");
    if !where_sql.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_sql);
    }
    if !order_sql.is_empty() {
        sql.push_str(" ORDER BY ");
        sql.push_str(&order_sql);
    }
    if search_j.is_none() {
        if let Some(lim) = limit {
            sql.push_str(&format!(" LIMIT {lim}"));
        }
        if let Some(off) = offset {
            sql.push_str(&format!(" OFFSET {off}"));
        }
    }

    let mut rows = query_rows_as_maps(ctx, tm, &sql, &params)?;

    if let Some(srch) = search_j {
        let col = srch
            .get("column")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| "search.column is required".to_string())?;
        let qtext = srch
            .get("query")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| "search.query is required".to_string())?;
        let bm25 = Bm25Index::new();
        for (i, row) in rows.iter().enumerate() {
            if let Some(JsonValue::String(text)) = row.get(col) {
                bm25.add_document(i as u64, text);
            }
        }
        let ranked = bm25.score(qtext, None);
        let mut reordered = Vec::with_capacity(ranked.len());
        for s in ranked {
            if let Ok(idx) = usize::try_from(s.doc_id) {
                if let Some(r) = rows.get(idx) {
                    reordered.push(r.clone());
                }
            }
        }
        let off = offset.unwrap_or(0);
        let lim = limit.unwrap_or(reordered.len());
        rows = reordered.into_iter().skip(off).take(lim).collect();
    }

    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        out.push(project_row(ctx, tm, row, selection_set)?);
    }
    Ok(JsonValue::Array(out))
}

fn query_rows_as_maps(
    ctx: &ExecCtx<'_>,
    tm: &TableMeta,
    sql: &str,
    params: &[Value],
) -> Result<Vec<Map<String, JsonValue>>, String> {
    let tuples = run_as_role(ctx.guard.catalog_role(), || {
        ctx.db.query_params_for_session(ctx.guard.session_id(), sql, params)
    })
    .map_err(|e| e.to_string())?;
    let mut rows = Vec::with_capacity(tuples.len());
    for t in &tuples {
        let mut map = Map::new();
        for (i, col) in tm.columns.iter().enumerate() {
            if let Some(v) = t.values.get(i) {
                map.insert(col.name.clone(), sql_val_to_json(v));
            }
        }
        rows.push(map);
    }
    Ok(rows)
}

fn project_row(
    ctx: &ExecCtx<'_>,
    tm: &TableMeta,
    row: &Map<String, JsonValue>,
    selection_set: &[Selection],
) -> Result<JsonValue, String> {
    let fields = collect_fields(ctx, selection_set, &tm.name)?;
    let mut obj = Map::new();
    for f in fields {
        if f.name == "__typename" {
            obj.insert(f.response_key().to_string(), JsonValue::String(tm.name.clone()));
            continue;
        }
        if let Some(val) = row.get(&f.name) {
            obj.insert(f.response_key().to_string(), val.clone());
            continue;
        }
        if let Some(fk) = tm.outgoing_fks.iter().find(|e| e.field_name == f.name) {
            let Some(local_val) = row.get(&fk.local_col) else {
                obj.insert(f.response_key().to_string(), JsonValue::Null);
                continue;
            };
            if local_val.is_null() {
                obj.insert(f.response_key().to_string(), JsonValue::Null);
                continue;
            }
            if let Some(target_tm) = ctx.schema.tables.get(&fk.target_table) {
                let mut params = Vec::new();
                let mut where_sql = build_where_clause(target_tm, None, ctx, &mut params)?;
                let qtarget_col = quote_sql_ident(&fk.target_col).map_err(|e| e.message)?;
                params.push(json_to_sql_value(local_val, col_type(target_tm, &fk.target_col))?);
                let cond = format!("{qtarget_col} = ${}", params.len());
                if where_sql.is_empty() {
                    where_sql = cond;
                } else {
                    where_sql = format!("({where_sql}) AND {cond}");
                }
                let qtable = quote_sql_ident(&target_tm.name).map_err(|e| e.message)?;
                let sql = format!("SELECT * FROM {qtable} WHERE {where_sql} LIMIT 1");
                let rows = query_rows_as_maps(ctx, target_tm, &sql, &params)?;
                let nested = match rows.first() {
                    Some(parent) => {
                        one_level_down(ctx, || project_row(ctx, target_tm, parent, &f.selection_set))?
                    }
                    None => JsonValue::Null,
                };
                obj.insert(f.response_key().to_string(), nested);
                continue;
            }
        }
        if let Some(fk) = tm.incoming_fks.iter().find(|e| e.field_name == f.name) {
            let Some(local_val) = row.get(&fk.local_col) else {
                obj.insert(f.response_key().to_string(), JsonValue::Array(Vec::new()));
                continue;
            };
            if let Some(child_tm) = ctx.schema.tables.get(&fk.child_table) {
                let where_j = get_arg_json(ctx, f, "where")?;
                let order_j = get_arg_json(ctx, f, "order_by")?;
                let limit = parse_non_neg_int_arg(ctx, f, "limit")?;
                let offset = parse_non_neg_int_arg(ctx, f, "offset")?;
                let extra_val = json_to_sql_value(local_val, col_type(child_tm, &fk.child_col))?;
                let list = one_level_down(ctx, || {
                    resolve_table_list(
                        ctx,
                        child_tm,
                        where_j.as_ref(),
                        order_j.as_ref(),
                        limit,
                        offset,
                        None,
                        None,
                        None,
                        Some((&fk.child_col, extra_val)),
                        &f.selection_set,
                    )
                })?;
                obj.insert(f.response_key().to_string(), list);
                continue;
            }
        }
        return Err(format!("Unknown field '{}' on type '{}'", f.name, tm.name));
    }
    Ok(JsonValue::Object(obj))
}

fn project_json(
    ctx: &ExecCtx<'_>,
    val: &JsonValue,
    selection_set: &[Selection],
    runtime_type: &str,
) -> Result<JsonValue, String> {
    if selection_set.is_empty() {
        return Ok(val.clone());
    }
    Ok(match val {
        JsonValue::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for el in arr {
                out.push(one_level_down(ctx, || {
                    project_json(ctx, el, selection_set, runtime_type)
                })?);
            }
            JsonValue::Array(out)
        }
        JsonValue::Object(map) => {
            let fields = collect_fields(ctx, selection_set, runtime_type)?;
            let mut out = Map::new();
            for f in fields {
                if f.name == "__typename" {
                    out.insert(f.response_key().to_string(), JsonValue::String(runtime_type.to_string()));
                } else if let Some(inner) = map.get(&f.name) {
                    out.insert(
                        f.response_key().to_string(),
                        one_level_down(ctx, || project_json(ctx, inner, &f.selection_set, &f.name))?,
                    );
                } else {
                    out.insert(f.response_key().to_string(), JsonValue::Null);
                }
            }
            JsonValue::Object(out)
        }
        other => other.clone(),
    })
}

// ── Mutation resolvers ───────────────────────────────────────────────────────

fn resolve_mutation_field(ctx: &ExecCtx<'_>, field: &Field) -> Result<JsonValue, String> {
    if field.name == "__typename" {
        return Ok(JsonValue::String("Mutation".to_string()));
    }
    // insert_<table>_one
    if let Some(tname) = field.name.strip_prefix("insert_").and_then(|s| s.strip_suffix("_one")) {
        let tm = ctx.schema.tables.get(tname).ok_or_else(|| format!("Unknown mutation '{}'", field.name))?;
        let obj = get_arg_json(ctx, field, "object")?
            .and_then(|v| v.as_object().cloned())
            .ok_or_else(|| "insert_*_one requires object argument".to_string())?;
        let rows = exec_insert(ctx, tm, &[obj])?;
        return match rows.first() {
            Some(r) => project_row(ctx, tm, r, &field.selection_set),
            None => Ok(JsonValue::Null),
        };
    }
    // insert_<table>
    if let Some(tname) = field.name.strip_prefix("insert_") {
        let tm = ctx.schema.tables.get(tname).ok_or_else(|| format!("Unknown mutation '{}'", field.name))?;
        let objs: Vec<Map<String, JsonValue>> = get_arg_json(ctx, field, "objects")?
            .and_then(|v| v.as_array().cloned())
            .ok_or_else(|| "insert_* requires objects array argument".to_string())?
            .into_iter()
            .map(|v| {
                v.as_object()
                    .cloned()
                    .ok_or_else(|| "insert_* objects elements must be objects".to_string())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let rows = exec_insert(ctx, tm, &objs)?;
        return project_mutation_response(ctx, tm, &rows, &field.selection_set);
    }
    // update_<table>_by_pk
    if let Some(tname) = field.name.strip_prefix("update_").and_then(|s| s.strip_suffix("_by_pk")) {
        let tm = ctx.schema.tables.get(tname).ok_or_else(|| format!("Unknown mutation '{}'", field.name))?;
        let pk_cols = get_arg_json(ctx, field, "pk_columns")?
            .and_then(|v| v.as_object().cloned())
            .ok_or_else(|| "update_*_by_pk requires pk_columns object".to_string())?;
        let set_obj = get_arg_json(ctx, field, "_set")?
            .and_then(|v| v.as_object().cloned())
            .ok_or_else(|| "update_*_by_pk requires _set object".to_string())?;
        let rows = exec_update(ctx, tm, None, Some(&pk_cols), &set_obj)?;
        return match rows.first() {
            Some(r) => project_row(ctx, tm, r, &field.selection_set),
            None => Ok(JsonValue::Null),
        };
    }
    // update_<table>
    if let Some(tname) = field.name.strip_prefix("update_") {
        let tm = ctx.schema.tables.get(tname).ok_or_else(|| format!("Unknown mutation '{}'", field.name))?;
        let where_j = get_arg_json(ctx, field, "where")?;
        let set_obj = get_arg_json(ctx, field, "_set")?
            .and_then(|v| v.as_object().cloned())
            .ok_or_else(|| "update_* requires _set object".to_string())?;
        let rows = exec_update(ctx, tm, where_j.as_ref(), None, &set_obj)?;
        return project_mutation_response(ctx, tm, &rows, &field.selection_set);
    }
    // delete_<table>_by_pk
    if let Some(tname) = field.name.strip_prefix("delete_").and_then(|s| s.strip_suffix("_by_pk")) {
        let tm = ctx.schema.tables.get(tname).ok_or_else(|| format!("Unknown mutation '{}'", field.name))?;
        let mut pk_cols = Map::new();
        for pk in &tm.pk_columns {
            let v = get_arg_json(ctx, field, pk)?
                .ok_or_else(|| format!("delete_{tname}_by_pk missing pk argument '{pk}'"))?;
            pk_cols.insert(pk.clone(), v);
        }
        let rows = exec_delete(ctx, tm, None, Some(&pk_cols))?;
        return match rows.first() {
            Some(r) => project_row(ctx, tm, r, &field.selection_set),
            None => Ok(JsonValue::Null),
        };
    }
    // delete_<table>
    if let Some(tname) = field.name.strip_prefix("delete_") {
        let tm = ctx.schema.tables.get(tname).ok_or_else(|| format!("Unknown mutation '{}'", field.name))?;
        let where_j = get_arg_json(ctx, field, "where")?;
        let rows = exec_delete(ctx, tm, where_j.as_ref(), None)?;
        return project_mutation_response(ctx, tm, &rows, &field.selection_set);
    }
    Err(format!("Unknown mutation field '{}'", field.name))
}

fn exec_insert(
    ctx: &ExecCtx<'_>,
    tm: &TableMeta,
    objects: &[Map<String, JsonValue>],
) -> Result<Vec<Map<String, JsonValue>>, String> {
    for obj in objects {
        require_own_row(tm, ctx, obj, true)?;
    }
    if objects.is_empty() {
        return Ok(Vec::new());
    }
    let qtable = quote_sql_ident(&tm.name).map_err(|e| e.message)?;
    let sid = ctx.guard.session_id();
    ctx.db
        .begin_transaction_for_session(sid)
        .map_err(|e| e.to_string())?;
    let mut returned = Vec::with_capacity(objects.len());
    // The owner of a row is the user who inserts it.
    let owner = match (ctx.row_scope, baas_rls_col(tm)) {
        (RowScope::Owner(uid), Some(rcol)) => Some((rcol, uid)),
        _ => None,
    };
    // Rows that a policy checks are written by one statement: a refused row
    // leaves none of the others behind.
    let checked = crate::privileges::request::token_user().is_some()
        && ctx.db.tenant_manager.should_apply_rls(&tm.name, "INSERT");
    let run = (|| -> Result<(), String> {
        for chunk in objects.chunks(if checked { objects.len().max(1) } else { 1 }) {
            let mut names: Vec<&str> = Vec::new();
            for name in chunk.iter().flat_map(Map::keys).map(String::as_str) {
                if !names.contains(&name) {
                    names.push(name);
                }
            }
            if let Some((rcol, _)) = owner.filter(|(rcol, _)| !names.contains(rcol)) {
                names.push(rcol);
            }
            if names.is_empty() {
                for _ in chunk {
                    let sql = format!("INSERT INTO {qtable} DEFAULT VALUES RETURNING *");
                    let rows = query_rows_as_maps(ctx, tm, &sql, &[])?;
                    returned.extend(rows);
                }
                continue;
            }
            let mut params = Vec::new();
            let mut tuples = Vec::with_capacity(chunk.len());
            for obj in chunk {
                let mut terms = Vec::with_capacity(names.len());
                for name in &names {
                    let value = match (obj.get(*name), owner) {
                        (Some(given), _) => {
                            let cty = col_type(tm, name)
                                .ok_or_else(|| format!("Unknown column '{name}' on table '{}'", tm.name))?;
                            json_to_sql_value(given, Some(cty))?
                        }
                        (None, Some((rcol, uid))) if rcol == *name => Value::String(uid.to_string()),
                        (None, _) => {
                            terms.push("DEFAULT".to_string());
                            continue;
                        }
                    };
                    params.push(value);
                    terms.push(format!("${}", params.len()));
                }
                tuples.push(format!("({})", terms.join(", ")));
            }
            let cols = names
                .iter()
                .map(|name| quote_sql_ident(name).map_err(|e| e.message))
                .collect::<Result<Vec<_>, _>>()?;
            let sql = format!(
                "INSERT INTO {qtable} ({}) VALUES {} RETURNING *",
                cols.join(", "),
                tuples.join(", ")
            );
            let rows = query_rows_as_maps(ctx, tm, &sql, &params)?;
            returned.extend(rows);
        }
        Ok(())
    })();
    if let Err(err) = run {
        let _ = ctx.db.rollback_transaction_for_session(sid);
        return Err(err);
    }
    if let Err(err) = ctx.db.commit_transaction_for_session(sid) {
        let _ = ctx.db.rollback_transaction_for_session(sid);
        return Err(err.to_string());
    }
    Ok(returned)
}

fn exec_update(
    ctx: &ExecCtx<'_>,
    tm: &TableMeta,
    where_j: Option<&JsonValue>,
    pk_cols: Option<&Map<String, JsonValue>>,
    set_obj: &Map<String, JsonValue>,
) -> Result<Vec<Map<String, JsonValue>>, String> {
    if set_obj.is_empty() {
        return Err("_set must contain at least one column".to_string());
    }
    require_own_row(tm, ctx, set_obj, false)?;
    let qtable = quote_sql_ident(&tm.name).map_err(|e| e.message)?;
    let mut params = Vec::new();
    let mut sets = Vec::new();
    for (k, v) in set_obj {
        let cty = col_type(tm, k).ok_or_else(|| format!("Unknown column '{k}' on table '{}'", tm.name))?;
        let qcol = quote_sql_ident(k).map_err(|e| e.message)?;
        params.push(json_to_sql_value(v, Some(cty))?);
        sets.push(format!("{qcol} = ${}", params.len()));
    }
    let mut where_sql = build_where_clause(tm, where_j, ctx, &mut params)?;
    if let Some(pks) = pk_cols {
        for (pk, pv) in pks {
            let cty = col_type(tm, pk).ok_or_else(|| format!("Unknown pk column '{pk}'"))?;
            let qcol = quote_sql_ident(pk).map_err(|e| e.message)?;
            params.push(json_to_sql_value(pv, Some(cty))?);
            let cond = format!("{qcol} = ${}", params.len());
            if where_sql.is_empty() {
                where_sql = cond;
            } else {
                where_sql = format!("({where_sql}) AND {cond}");
            }
        }
    }
    let sql = if where_sql.is_empty() {
        format!("UPDATE {qtable} SET {} RETURNING *", sets.join(", "))
    } else {
        format!("UPDATE {qtable} SET {} WHERE {where_sql} RETURNING *", sets.join(", "))
    };
    query_rows_as_maps(ctx, tm, &sql, &params)
}

fn exec_delete(
    ctx: &ExecCtx<'_>,
    tm: &TableMeta,
    where_j: Option<&JsonValue>,
    pk_cols: Option<&Map<String, JsonValue>>,
) -> Result<Vec<Map<String, JsonValue>>, String> {
    let qtable = quote_sql_ident(&tm.name).map_err(|e| e.message)?;
    let mut params = Vec::new();
    let mut where_sql = build_where_clause(tm, where_j, ctx, &mut params)?;
    if let Some(pks) = pk_cols {
        for (pk, pv) in pks {
            let cty = col_type(tm, pk).ok_or_else(|| format!("Unknown pk column '{pk}'"))?;
            let qcol = quote_sql_ident(pk).map_err(|e| e.message)?;
            params.push(json_to_sql_value(pv, Some(cty))?);
            let cond = format!("{qcol} = ${}", params.len());
            if where_sql.is_empty() {
                where_sql = cond;
            } else {
                where_sql = format!("({where_sql}) AND {cond}");
            }
        }
    }
    let sql = if where_sql.is_empty() {
        format!("DELETE FROM {qtable} RETURNING *")
    } else {
        format!("DELETE FROM {qtable} WHERE {where_sql} RETURNING *")
    };
    query_rows_as_maps(ctx, tm, &sql, &params)
}

fn project_mutation_response(
    ctx: &ExecCtx<'_>,
    tm: &TableMeta,
    rows: &[Map<String, JsonValue>],
    selection_set: &[Selection],
) -> Result<JsonValue, String> {
    let fields = collect_fields(ctx, selection_set, &format!("{}_mutation_response", tm.name))?;
    let mut obj = Map::new();
    for f in fields {
        match f.name.as_str() {
            "affected_rows" => {
                obj.insert(f.response_key().to_string(), json!(rows.len()));
            }
            "returning" => {
                let mut ret = Vec::with_capacity(rows.len());
                for r in rows {
                    ret.push(project_row(ctx, tm, r, &f.selection_set)?);
                }
                obj.insert(f.response_key().to_string(), JsonValue::Array(ret));
            }
            "__typename" => {
                obj.insert(
                    f.response_key().to_string(),
                    JsonValue::String(format!("{}_mutation_response", tm.name)),
                );
            }
            other => return Err(format!("Unknown field '{other}' on mutation response")),
        }
    }
    Ok(JsonValue::Object(obj))
}
