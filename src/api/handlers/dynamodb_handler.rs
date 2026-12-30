//! DynamoDB-compatible HTTP JSON API backed by HeliosDB-Nano SQL tables and ACID MVCC transactions.
//!
//! Differentiators vs. `DynamoDB Local` / `LocalStack`:
//! - Native Rust binary (zero JVM / Docker startup penalty)
//! - Instant copy-on-write branch-per-test CI sandboxes via `X-Helios-Branch`
//! - Real SQL tables readable/JOINable directly via PostgreSQL/MySQL wire
//! - Real ACID MVCC transactions for `TransactWriteItems` / `TransactGetItems`
//! - Persistent RocksDB storage + AES-256-GCM TDE

#![forbid(unsafe_code)]

use axum::{
    extract::State,
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Map, Value as JsonValue};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::api::caller::Caller;
use crate::api::dynamodb_expr::{
    apply_projection, apply_update_expression, encode_key_attr, eval_condition, parse_decimal, ExprError, ItemMap,
};
use crate::api::internal_tables::is_hidden_table;
use crate::api::protocol_common::{
    extract_branch_header, open_protocol_session, quote_sql_ident, run_as_role, run_server_meta, sanitize_table_ident,
    ProtocolSessionGuard,
};
use crate::api::server::AppState;
use crate::types::Value;
use crate::EmbeddedDatabase;

const META_TABLE: &str = "_hdb_dynamodb_tables";
const AMZ_JSON_CT: &str = "application/x-amz-json-1.0";
const TARGET_PREFIX: &str = "DynamoDB_20120810.";
const ERR_PREFIX: &str = "com.amazonaws.dynamodb.v20120810#";

#[derive(Debug, Clone)]
struct KeyDef {
    name: String,
    attr_type: String,
}

#[derive(Debug, Clone)]
struct TableMeta {
    table_name: String,
    sql_table_name: String,
    pk: KeyDef,
    sk: Option<KeyDef>,
    key_schema: JsonValue,
    attr_defs: JsonValue,
    gsis: Vec<JsonValue>,
    lsis: Vec<JsonValue>,
    ttl_attr: Option<String>,
    ttl_enabled: bool,
    created_at: f64,
}

fn ddb_ok(body: JsonValue) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, HeaderValue::from_static(AMZ_JSON_CT))],
        Json(body),
    )
        .into_response()
}

fn ddb_err(status: StatusCode, err_type: &str, message: impl Into<String>) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, HeaderValue::from_static(AMZ_JSON_CT))],
        Json(json!({
            "__type": format!("{ERR_PREFIX}{err_type}"),
            "message": message.into(),
        })),
    )
        .into_response()
}

fn ddb_err_with_reasons(message: impl Into<String>, reasons: Vec<JsonValue>) -> Response {
    (
        StatusCode::BAD_REQUEST,
        [(header::CONTENT_TYPE, HeaderValue::from_static(AMZ_JSON_CT))],
        Json(json!({
            "__type": format!("{ERR_PREFIX}TransactionCanceledException"),
            "Message": message.into(),
            "CancellationReasons": reasons,
        })),
    )
        .into_response()
}

fn from_expr_err(e: ExprError) -> Response {
    ddb_err(StatusCode::BAD_REQUEST, e.err_type, e.message)
}

fn now_epoch_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

fn encode_ddb_key(pk_val: &str, sk_val: Option<&str>) -> String {
    match sk_val {
        Some(sk) => format!("{}:{}:{}", pk_val.len(), pk_val, sk),
        None => format!("{}:{}", pk_val.len(), pk_val),
    }
}

fn chosen_sql_table_name(table_name: &str) -> String {
    let lower = table_name.to_ascii_lowercase();
    let is_safe_ident = !table_name.is_empty()
        && table_name.len() <= 60
        && table_name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && table_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !is_hidden_table(table_name)
        && !lower.starts_with("_hdb_")
        && !lower.starts_with("_auth_")
        && !lower.starts_with("pg_")
        && !lower.starts_with("helios_")
        && !lower.starts_with("information_schema");
    if is_safe_ident {
        table_name.to_string()
    } else {
        sanitize_table_ident("ddb", table_name)
    }
}

fn val_to_str(v: &Value) -> String {
    match v {
        Value::String(s) | Value::Json(s) => s.clone(),
        Value::Int2(i) => i.to_string(),
        Value::Int4(i) => i.to_string(),
        Value::Int8(i) => i.to_string(),
        Value::Float4(f) => f.to_string(),
        Value::Float8(f) => f.to_string(),
        Value::Boolean(b) => b.to_string(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn val_to_json(v: &Value) -> JsonValue {
    match v {
        Value::Json(s) | Value::String(s) => serde_json::from_str(s).unwrap_or(JsonValue::Null),
        Value::Null => JsonValue::Null,
        other => JsonValue::from(other),
    }
}

fn val_to_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Int2(i) => Some(i64::from(*i)),
        Value::Int4(i) => Some(i64::from(*i)),
        Value::Int8(i) => Some(*i),
        Value::Float8(f) => Some(*f as i64),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

fn ensure_meta_table(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard) -> Result<(), String> {
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {META_TABLE} (\
            table_name TEXT PRIMARY KEY, \
            sql_table_name TEXT NOT NULL, \
            pk_name TEXT NOT NULL, \
            pk_type TEXT NOT NULL, \
            sk_name TEXT, \
            sk_type TEXT, \
            key_schema JSONB NOT NULL, \
            attr_defs JSONB NOT NULL, \
            gsis JSONB NOT NULL DEFAULT '[]'::jsonb, \
            lsis JSONB NOT NULL DEFAULT '[]'::jsonb, \
            ttl_attr TEXT, \
            ttl_enabled BOOLEAN NOT NULL DEFAULT FALSE, \
            created_at DOUBLE PRECISION NOT NULL\
        )"
    );
    run_server_meta(db, guard.branch(), || {
        if db.storage.catalog().table_exists(META_TABLE).unwrap_or(false) {
            return Ok(());
        }
        db.execute(&sql).map(|_| ())
    })
    .map_err(|e| e.to_string())
}

fn parse_meta_row(values: &[Value]) -> Option<TableMeta> {
    let table_name = val_to_str(values.first()?);
    let sql_table_name = val_to_str(values.get(1)?);
    let pk_name = val_to_str(values.get(2)?);
    let pk_type = val_to_str(values.get(3)?);
    let sk_name = match values.get(4) {
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    };
    let sk_type = match values.get(5) {
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    };
    let sk = match (sk_name, sk_type) {
        (Some(name), Some(attr_type)) => Some(KeyDef { name, attr_type }),
        _ => None,
    };
    let key_schema = val_to_json(values.get(6)?);
    let attr_defs = val_to_json(values.get(7)?);
    let gsis = val_to_json(values.get(8)?)
        .as_array()
        .cloned()
        .unwrap_or_default();
    let lsis = val_to_json(values.get(9)?)
        .as_array()
        .cloned()
        .unwrap_or_default();
    let ttl_attr = match values.get(10) {
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    };
    let ttl_enabled = matches!(values.get(11), Some(Value::Boolean(true)));
    let created_at = match values.get(12) {
        Some(Value::Float8(f)) => *f,
        Some(Value::Int8(i)) => *i as f64,
        _ => 0.0,
    };
    Some(TableMeta {
        table_name,
        sql_table_name,
        pk: KeyDef {
            name: pk_name,
            attr_type: pk_type,
        },
        sk,
        key_schema,
        attr_defs,
        gsis,
        lsis,
        ttl_attr,
        ttl_enabled,
        created_at,
    })
}

fn get_table_meta(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    table_name: &str,
) -> Result<Option<TableMeta>, String> {
    ensure_meta_table(db, guard)?;
    let sql = format!(
        "SELECT table_name, sql_table_name, pk_name, pk_type, sk_name, sk_type, \
                key_schema, attr_defs, gsis, lsis, ttl_attr, ttl_enabled, created_at \
         FROM {META_TABLE} WHERE table_name = $1"
    );
    let rows = run_server_meta(db, guard.branch(), || {
        db.query_params(&sql, &[Value::String(table_name.to_string())])
    })
    .map_err(|e| e.to_string())?;
    Ok(rows
        .first()
        .and_then(|t| parse_meta_row(&t.values))
        .filter(|meta| !is_hidden_table(&meta.sql_table_name)))
}

fn table_description(meta: &TableMeta, item_count: usize) -> JsonValue {
    let mut desc = json!({
        "TableName": meta.table_name,
        "TableStatus": "ACTIVE",
        "CreationDateTime": meta.created_at,
        "KeySchema": meta.key_schema,
        "AttributeDefinitions": meta.attr_defs,
        "ItemCount": item_count,
        "TableSizeBytes": 0,
        "ProvisionedThroughput": {
            "ReadCapacityUnits": 0,
            "WriteCapacityUnits": 0
        },
        "BillingModeSummary": {
            "BillingMode": "PAY_PER_REQUEST"
        },
        "TableArn": format!("arn:aws:dynamodb:local:000000000000:table/{}", meta.table_name)
    });
    if let Some(obj) = desc.as_object_mut() {
        if !meta.gsis.is_empty() {
            let gsi_out: Vec<JsonValue> = meta
                .gsis
                .iter()
                .map(|g| {
                    let mut gm = g.as_object().cloned().unwrap_or_default();
                    gm.entry("IndexStatus").or_insert_with(|| json!("ACTIVE"));
                    JsonValue::Object(gm)
                })
                .collect();
            obj.insert("GlobalSecondaryIndexes".to_string(), JsonValue::Array(gsi_out));
        }
        if !meta.lsis.is_empty() {
            obj.insert("LocalSecondaryIndexes".to_string(), JsonValue::Array(meta.lsis.clone()));
        }
    }
    desc
}

fn parse_key_schema(
    key_schema: &JsonValue,
    attr_defs: &JsonValue,
) -> Result<(KeyDef, Option<KeyDef>), ExprError> {
    let defs: HashMap<String, String> = attr_defs
        .as_array()
        .ok_or_else(|| ExprError::validation("AttributeDefinitions must be an array"))?
        .iter()
        .filter_map(|d| {
            let name = d.get("AttributeName")?.as_str()?.to_string();
            let ty = d.get("AttributeType")?.as_str()?.to_string();
            Some((name, ty))
        })
        .collect();

    let schema_arr = key_schema
        .as_array()
        .ok_or_else(|| ExprError::validation("KeySchema must be an array"))?;
    let mut pk: Option<KeyDef> = None;
    let mut sk: Option<KeyDef> = None;
    for entry in schema_arr {
        let name = entry
            .get("AttributeName")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| ExprError::validation("KeySchema entry missing AttributeName"))?;
        let key_type = entry
            .get("KeyType")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| ExprError::validation("KeySchema entry missing KeyType"))?;
        let attr_type = defs
            .get(name)
            .cloned()
            .ok_or_else(|| ExprError::validation(format!("Attribute '{name}' missing from AttributeDefinitions")))?;
        match key_type {
            "HASH" => pk = Some(KeyDef { name: name.to_string(), attr_type }),
            "RANGE" => sk = Some(KeyDef { name: name.to_string(), attr_type }),
            other => return Err(ExprError::validation(format!("Invalid KeyType '{other}'"))),
        }
    }
    let pk = pk.ok_or_else(|| ExprError::validation("KeySchema requires a HASH key"))?;
    Ok((pk, sk))
}

fn extract_key_pair(meta: &TableMeta, key_obj: &Map<String, JsonValue>) -> Result<(String, String, Option<String>), ExprError> {
    let pk_attr = key_obj
        .get(&meta.pk.name)
        .ok_or_else(|| ExprError::validation(format!("Missing HASH key '{}'", meta.pk.name)))?;
    let pk_enc = encode_key_attr(pk_attr, &meta.pk.attr_type)?;
    let sk_enc = match meta.sk {
        Some(ref sk_def) => {
            let sk_attr = key_obj
                .get(&sk_def.name)
                .ok_or_else(|| ExprError::validation(format!("Missing RANGE key '{}'", sk_def.name)))?;
            Some(encode_key_attr(sk_attr, &sk_def.attr_type)?)
        }
        None => None,
    };
    let ddb_key = encode_ddb_key(&pk_enc, sk_enc.as_deref());
    Ok((ddb_key, pk_enc, sk_enc))
}

fn extract_ttl_epoch(meta: &TableMeta, item: &ItemMap) -> Option<i64> {
    if !meta.ttl_enabled {
        return None;
    }
    let attr = meta.ttl_attr.as_deref()?;
    let val = item.get(attr)?;
    let dec = parse_decimal(val)?;
    let s = dec.trunc().to_string();
    s.parse::<i64>().ok()
}

fn is_expired(meta: &TableMeta, item: &ItemMap, ttl_epoch: Option<i64>, now: i64) -> bool {
    if !meta.ttl_enabled {
        return false;
    }
    let eff = ttl_epoch.or_else(|| extract_ttl_epoch(meta, item));
    eff.is_some_and(|exp| exp <= now)
}

fn parse_string_map(v: Option<&JsonValue>) -> HashMap<String, String> {
    let mut out = HashMap::new();
    if let Some(JsonValue::Object(m)) = v {
        for (k, val) in m {
            if let Some(s) = val.as_str() {
                out.insert(k.clone(), s.to_string());
            }
        }
    }
    out
}

fn parse_attr_values_map(v: Option<&JsonValue>) -> HashMap<String, JsonValue> {
    let mut out = HashMap::new();
    if let Some(JsonValue::Object(m)) = v {
        for (k, val) in m {
            out.insert(k.clone(), val.clone());
        }
    }
    out
}

const MAX_DDB_RETRIES: usize = 32;

fn begin_rr_txn(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard) -> crate::Result<()> {
    run_as_role(guard.catalog_role(), || {
        db.begin_transaction_for_session_with_modes(
            guard.session_id(),
            crate::session::isolation::TransactionModes {
                isolation: Some(crate::session::IsolationLevel::RepeatableRead),
                ..Default::default()
            },
        )
    })
}

fn is_unique_or_pk_conflict(e: &crate::Error) -> bool {
    match e {
        crate::Error::ConstraintViolation(msg)
        | crate::Error::Storage(msg)
        | crate::Error::QueryExecution(msg) => {
            let lower = msg.to_ascii_lowercase();
            lower.contains("unique") || lower.contains("duplicate") || lower.contains("primary key")
        }
        _ => false,
    }
}

fn is_txn_conflict(e: &crate::Error) -> bool {
    e.is_retryable() || e.is_serialization_failure() || is_unique_or_pk_conflict(e)
}

fn load_item_by_key_locked(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    meta: &TableMeta,
    ddb_key: &str,
    for_update: bool,
) -> crate::Result<(Option<(ItemMap, Option<i64>)>, bool)> {
    let q_table = quote_sql_ident(&meta.sql_table_name).map_err(|e| crate::Error::SqlParse(e.message))?;
    let suffix = if for_update { " FOR UPDATE" } else { "" };
    let sql = format!("SELECT _item, _ttl_epoch FROM {q_table} WHERE _ddb_key = $1{suffix}");
    let rows = run_as_role(guard.catalog_role(), || {
        db.query_params_for_session(guard.session_id(), &sql, &[Value::String(ddb_key.to_string())])
    })?;
    let Some(t) = rows.first() else {
        return Ok((None, false));
    };
    let item = t
        .values
        .first()
        .map(val_to_json)
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    let ttl_epoch = t.values.get(1).and_then(val_to_i64);
    Ok((Some((item, ttl_epoch)), true))
}

fn load_item_by_key(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    meta: &TableMeta,
    ddb_key: &str,
) -> Result<Option<(ItemMap, Option<i64>)>, String> {
    load_item_by_key_locked(db, guard, meta, ddb_key, false)
        .map(|(item, _)| item)
        .map_err(|e| e.to_string())
}

fn write_item_checked(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    meta: &TableMeta,
    ddb_key: &str,
    pk_val: &str,
    sk_val: Option<&str>,
    item: &ItemMap,
    sql_row_exists: bool,
) -> crate::Result<()> {
    let q_table = quote_sql_ident(&meta.sql_table_name).map_err(|e| crate::Error::SqlParse(e.message))?;
    let q_pk = quote_sql_ident(&meta.pk.name).map_err(|e| crate::Error::SqlParse(e.message))?;
    let ttl_param = extract_ttl_epoch(meta, item).map_or(Value::Null, Value::Int8);
    let item_json = Value::Json(JsonValue::Object(item.clone()).to_string());

    if let (Some(ref sk_def), Some(sk)) = (&meta.sk, sk_val) {
        let q_sk = quote_sql_ident(&sk_def.name).map_err(|e| crate::Error::SqlParse(e.message))?;
        let sql = if sql_row_exists {
            format!(
                "UPDATE {q_table} SET {q_pk} = $2, {q_sk} = $3, _item = $4, _ttl_epoch = $5 \
                 WHERE _ddb_key = $1"
            )
        } else {
            format!(
                "INSERT INTO {q_table} (_ddb_key, {q_pk}, {q_sk}, _item, _ttl_epoch) \
                 VALUES ($1, $2, $3, $4, $5)"
            )
        };
        run_as_role(guard.catalog_role(), || {
            db.execute_params_for_session(
                guard.session_id(),
                &sql,
                &[
                    Value::String(ddb_key.to_string()),
                    Value::String(pk_val.to_string()),
                    Value::String(sk.to_string()),
                    item_json,
                    ttl_param,
                ],
            )
        })
        .map(|_| ())
    } else {
        let sql = if sql_row_exists {
            format!(
                "UPDATE {q_table} SET {q_pk} = $2, _item = $3, _ttl_epoch = $4 \
                 WHERE _ddb_key = $1"
            )
        } else {
            format!(
                "INSERT INTO {q_table} (_ddb_key, {q_pk}, _item, _ttl_epoch) \
                 VALUES ($1, $2, $3, $4)"
            )
        };
        run_as_role(guard.catalog_role(), || {
            db.execute_params_for_session(
                guard.session_id(),
                &sql,
                &[
                    Value::String(ddb_key.to_string()),
                    Value::String(pk_val.to_string()),
                    item_json,
                    ttl_param,
                ],
            )
        })
        .map(|_| ())
    }
}

fn write_item(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    meta: &TableMeta,
    ddb_key: &str,
    pk_val: &str,
    sk_val: Option<&str>,
    item: &ItemMap,
) -> Result<(), String> {
    let q_table = quote_sql_ident(&meta.sql_table_name).map_err(|e| e.message)?;
    let q_pk = quote_sql_ident(&meta.pk.name).map_err(|e| e.message)?;
    let ttl_param = extract_ttl_epoch(meta, item).map_or(Value::Null, Value::Int8);
    let item_json = Value::Json(JsonValue::Object(item.clone()).to_string());

    if let (Some(ref sk_def), Some(sk)) = (&meta.sk, sk_val) {
        let q_sk = quote_sql_ident(&sk_def.name).map_err(|e| e.message)?;
        let sql = format!(
            "INSERT INTO {q_table} (_ddb_key, {q_pk}, {q_sk}, _item, _ttl_epoch) \
             VALUES ($1, $2, $3, $4, $5) \
             ON CONFLICT (_ddb_key) DO UPDATE SET \
                 {q_pk} = EXCLUDED.{q_pk}, \
                 {q_sk} = EXCLUDED.{q_sk}, \
                 _item = EXCLUDED._item, \
                 _ttl_epoch = EXCLUDED._ttl_epoch"
        );
        run_as_role(guard.catalog_role(), || {
            db.execute_params_for_session(
                guard.session_id(),
                &sql,
                &[
                    Value::String(ddb_key.to_string()),
                    Value::String(pk_val.to_string()),
                    Value::String(sk.to_string()),
                    item_json,
                    ttl_param,
                ],
            )
        })
        .map(|_| ())
        .map_err(|e| e.to_string())
    } else {
        let sql = format!(
            "INSERT INTO {q_table} (_ddb_key, {q_pk}, _item, _ttl_epoch) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (_ddb_key) DO UPDATE SET \
                 {q_pk} = EXCLUDED.{q_pk}, \
                 _item = EXCLUDED._item, \
                 _ttl_epoch = EXCLUDED._ttl_epoch"
        );
        run_as_role(guard.catalog_role(), || {
            db.execute_params_for_session(
                guard.session_id(),
                &sql,
                &[
                    Value::String(ddb_key.to_string()),
                    Value::String(pk_val.to_string()),
                    item_json,
                    ttl_param,
                ],
            )
        })
        .map(|_| ())
        .map_err(|e| e.to_string())
    }
}

fn delete_item_row_res(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    meta: &TableMeta,
    ddb_key: &str,
) -> crate::Result<()> {
    let q_table = quote_sql_ident(&meta.sql_table_name).map_err(|e| crate::Error::SqlParse(e.message))?;
    let sql = format!("DELETE FROM {q_table} WHERE _ddb_key = $1");
    run_as_role(guard.catalog_role(), || {
        db.execute_params_for_session(guard.session_id(), &sql, &[Value::String(ddb_key.to_string())])
    })
    .map(|_| ())
}

fn delete_item_row(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    meta: &TableMeta,
    ddb_key: &str,
) -> Result<(), String> {
    delete_item_row_res(db, guard, meta, ddb_key).map_err(|e| e.to_string())
}

fn load_all_items(
    db: &EmbeddedDatabase,
    guard: &ProtocolSessionGuard,
    meta: &TableMeta,
) -> Result<Vec<(String, ItemMap, Option<i64>)>, String> {
    let q_table = quote_sql_ident(&meta.sql_table_name).map_err(|e| e.message)?;
    let sql = format!("SELECT _ddb_key, _item, _ttl_epoch FROM {q_table}");
    let rows = run_as_role(guard.catalog_role(), || {
        db.query_params_for_session(guard.session_id(), &sql, &[])
    })
    .map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(rows.len());
    for t in &rows {
        let Some(k) = t.values.first().map(val_to_str) else {
            continue;
        };
        let item = t
            .values
            .get(1)
            .map(val_to_json)
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default();
        let ttl_epoch = t.values.get(2).and_then(val_to_i64);
        out.push((k, item, ttl_epoch));
    }
    Ok(out)
}

fn resolve_index_keys(meta: &TableMeta, index_name: Option<&str>) -> Result<(KeyDef, Option<KeyDef>), Box<Response>> {
    let Some(idx_name) = index_name else {
        return Ok((meta.pk.clone(), meta.sk.clone()));
    };
    for idx in meta.gsis.iter().chain(meta.lsis.iter()) {
        if idx.get("IndexName").and_then(JsonValue::as_str) == Some(idx_name) {
            let ks = idx.get("KeySchema").unwrap_or(&JsonValue::Null);
            return parse_key_schema(ks, &meta.attr_defs).map_err(|e| Box::new(from_expr_err(e)));
        }
    }
    Err(Box::new(ddb_err(
        StatusCode::BAD_REQUEST,
        "ValidationException",
        format!("The table does not have the specified index: {idx_name}"),
    )))
}

fn compare_item_key(a: &ItemMap, b: &ItemMap, key_def: &KeyDef) -> std::cmp::Ordering {
    match (a.get(&key_def.name), b.get(&key_def.name)) {
        (Some(va), Some(vb)) => crate::api::dynamodb_expr::compare_attr(va, vb).unwrap_or(std::cmp::Ordering::Equal),
        (Some(_), None) => std::cmp::Ordering::Greater,
        (None, Some(_)) => std::cmp::Ordering::Less,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

fn compare_cursor_keys(
    a: &ItemMap,
    b: &ItemMap,
    idx_pk: &KeyDef,
    idx_sk: Option<&KeyDef>,
    base_pk: &KeyDef,
    base_sk: Option<&KeyDef>,
) -> std::cmp::Ordering {
    let ord = compare_item_key(a, b, idx_pk);
    if ord != std::cmp::Ordering::Equal {
        return ord;
    }
    if let Some(sk) = idx_sk {
        let ord = compare_item_key(a, b, sk);
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    let ord = compare_item_key(a, b, base_pk);
    if ord != std::cmp::Ordering::Equal {
        return ord;
    }
    if let Some(sk) = base_sk {
        return compare_item_key(a, b, sk);
    }
    std::cmp::Ordering::Equal
}

fn cursor_key_defs<'a>(
    idx_pk: &'a KeyDef,
    idx_sk: Option<&'a KeyDef>,
    base_pk: &'a KeyDef,
    base_sk: Option<&'a KeyDef>,
) -> Vec<&'a KeyDef> {
    let mut keys = Vec::with_capacity(4);
    keys.push(idx_pk);
    if let Some(sk) = idx_sk {
        keys.push(sk);
    }
    if base_pk.name != idx_pk.name && idx_sk.is_none_or(|s| s.name != base_pk.name) {
        keys.push(base_pk);
    }
    if let Some(sk) = base_sk {
        if sk.name != idx_pk.name && idx_sk.is_none_or(|s| s.name != sk.name) {
            keys.push(sk);
        }
    }
    keys
}

fn validate_exclusive_start_key<'a>(
    body: &'a JsonValue,
    idx_pk: &KeyDef,
    idx_sk: Option<&KeyDef>,
    base_pk: &KeyDef,
    base_sk: Option<&KeyDef>,
) -> Result<Option<&'a Map<String, JsonValue>>, Box<Response>> {
    let Some(raw) = body.get("ExclusiveStartKey").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let Some(obj) = raw.as_object() else {
        return Err(Box::new(ddb_err(
            StatusCode::BAD_REQUEST,
            "ValidationException",
            "ExclusiveStartKey must be an AttributeValue map",
        )));
    };
    let expected = cursor_key_defs(idx_pk, idx_sk, base_pk, base_sk);
    for kdef in &expected {
        let Some(val) = obj.get(&kdef.name) else {
            return Err(Box::new(ddb_err(
                StatusCode::BAD_REQUEST,
                "ValidationException",
                format!("ExclusiveStartKey missing required key attribute '{}'", kdef.name),
            )));
        };
        if val.as_object().is_none_or(|m| m.len() != 1) {
            return Err(Box::new(ddb_err(
                StatusCode::BAD_REQUEST,
                "ValidationException",
                format!(
                    "ExclusiveStartKey attribute '{}' must be a single-typed AttributeValue",
                    kdef.name
                ),
            )));
        }
        encode_key_attr(val, &kdef.attr_type).map_err(|e| Box::new(from_expr_err(e)))?;
    }
    if obj.len() != expected.len() {
        return Err(Box::new(ddb_err(
            StatusCode::BAD_REQUEST,
            "ValidationException",
            "ExclusiveStartKey contains unrecognized non-key attribute(s)",
        )));
    }
    Ok(Some(obj))
}

fn parse_limit(body: &JsonValue, max_limit: Option<usize>) -> Result<Option<usize>, Box<Response>> {
    let Some(raw) = body.get("Limit").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let Some(n) = raw.as_u64() else {
        return Err(Box::new(ddb_err(
            StatusCode::BAD_REQUEST,
            "ValidationException",
            "Limit must be a positive integer",
        )));
    };
    if n == 0 {
        return Err(Box::new(ddb_err(
            StatusCode::BAD_REQUEST,
            "ValidationException",
            "Limit must be greater than or equal to 1",
        )));
    }
    let max_allowed = (i64::MAX as u64).min(usize::MAX as u64);
    if n > max_allowed {
        return Err(Box::new(ddb_err(
            StatusCode::BAD_REQUEST,
            "ValidationException",
            "Limit exceeds maximum allowed integer value",
        )));
    }
    let lim = usize::try_from(n).map_err(|_| {
        Box::new(ddb_err(
            StatusCode::BAD_REQUEST,
            "ValidationException",
            "Limit exceeds maximum allowed integer value",
        ))
    })?;
    match max_limit {
        Some(upper) if lim > upper => {
            return Err(Box::new(ddb_err(
                StatusCode::BAD_REQUEST,
                "ValidationException",
                format!("Limit must be less than or equal to {upper}"),
            )));
        }
        _ => {}
    }
    Ok(Some(lim))
}

fn key_matches_exclusive_start(
    item: &ItemMap,
    start: &Map<String, JsonValue>,
    idx_pk: &KeyDef,
    idx_sk: Option<&KeyDef>,
    base_pk: &KeyDef,
    base_sk: Option<&KeyDef>,
    forward: bool,
) -> bool {
    if start.is_empty() {
        return true;
    }
    let keys = cursor_key_defs(idx_pk, idx_sk, base_pk, base_sk);
    let mut matched_any = false;
    for kdef in keys {
        let Some(start_v) = start.get(&kdef.name) else {
            continue;
        };
        matched_any = true;
        let Some(item_v) = item.get(&kdef.name) else {
            return false;
        };
        let ord = crate::api::dynamodb_expr::compare_attr(item_v, start_v).unwrap_or(std::cmp::Ordering::Equal);
        if ord != std::cmp::Ordering::Equal {
            return if forward { ord.is_gt() } else { ord.is_lt() };
        }
    }
    !matched_any
}

fn extract_last_key(
    item: &ItemMap,
    idx_pk: &KeyDef,
    idx_sk: Option<&KeyDef>,
    base_pk: &KeyDef,
    base_sk: Option<&KeyDef>,
) -> JsonValue {
    let mut k = Map::new();
    for kdef in [Some(idx_pk), idx_sk, Some(base_pk), base_sk].into_iter().flatten() {
        if let Some(v) = item.get(&kdef.name) {
            k.insert(kdef.name.clone(), v.clone());
        }
    }
    JsonValue::Object(k)
}

// ── HTTP entry point ─────────────────────────────────────────────────────────

/// `POST /`, `POST /dynamodb`, `POST /dynamodb/v1` — dispatch by `X-Amz-Target`.
///
/// Accepts raw bytes instead of `axum::Json` so real AWS SDK requests carrying
/// `Content-Type: application/x-amz-json-1.0` (rather than `application/json`)
/// are not rejected with HTTP 415 Unsupported Media Type.
pub async fn dispatch(
    State(state): State<AppState>,
    headers: HeaderMap,
    raw_body: axum::body::Bytes,
) -> Response {
    let body: JsonValue = if raw_body.is_empty() {
        json!({})
    } else {
        match serde_json::from_slice(&raw_body) {
            Ok(v) => v,
            Err(e) => {
                return ddb_err(
                    StatusCode::BAD_REQUEST,
                    "SerializationException",
                    format!("Invalid JSON body: {e}"),
                );
            }
        }
    };
    let Some(target) = headers.get("x-amz-target").and_then(|v| v.to_str().ok()) else {
        return ddb_err(
            StatusCode::BAD_REQUEST,
            "MissingAction",
            "Missing X-Amz-Target header (expected DynamoDB_20120810.<Action>)",
        );
    };
    let action = target.strip_prefix(TARGET_PREFIX).unwrap_or(target);

    let role = match Caller::resolve(&state, &headers, &[], None) {
        Ok(caller) => caller.sql_role(),
        Err(e) => return ddb_err(e.status, "UnrecognizedClientException", e.message),
    };
    let branch = match extract_branch_header(&headers) {
        Ok(b) => b,
        Err(e) => return ddb_err(e.status, "ValidationException", e.message),
    };
    let db = Arc::clone(&state.db);
    let guard = match open_protocol_session(&db, role.as_deref(), branch.as_deref(), "dynamodb") {
        Ok(g) => g,
        Err(e) => return ddb_err(e.status, "ResourceNotFoundException", e.message),
    };

    match action {
        "CreateTable" => handle_create_table(&db, &guard, &body),
        "DeleteTable" => handle_delete_table(&db, &guard, &body),
        "DescribeTable" => handle_describe_table(&db, &guard, &body),
        "ListTables" => handle_list_tables(&db, &guard, &body),
        "PutItem" => handle_put_item(&db, &guard, &body),
        "GetItem" => handle_get_item(&db, &guard, &body),
        "UpdateItem" => handle_update_item(&db, &guard, &body),
        "DeleteItem" => handle_delete_item(&db, &guard, &body),
        "BatchGetItem" => handle_batch_get_item(&db, &guard, &body),
        "BatchWriteItem" => handle_batch_write_item(&db, &guard, &body),
        "Query" => handle_query(&db, &guard, &body),
        "Scan" => handle_scan(&db, &guard, &body),
        "TransactWriteItems" => handle_transact_write_items(&db, &guard, &body),
        "TransactGetItems" => handle_transact_get_items(&db, &guard, &body),
        "UpdateTimeToLive" => handle_update_ttl(&db, &guard, &body),
        "DescribeTimeToLive" => handle_describe_ttl(&db, &guard, &body),
        other => ddb_err(
            StatusCode::NOT_IMPLEMENTED,
            "UnsupportedOperationException",
            format!("DynamoDB action '{other}' is not implemented in HeliosDB-Nano"),
        ),
    }
}

// ── Table DDL handlers ───────────────────────────────────────────────────────

fn handle_create_table(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(table_name) = body.get("TableName").and_then(JsonValue::as_str).filter(|s| !s.is_empty()) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TableName is required");
    };
    let key_schema = body.get("KeySchema").unwrap_or(&JsonValue::Null);
    let attr_defs = body.get("AttributeDefinitions").unwrap_or(&JsonValue::Null);
    let (pk, sk) = match parse_key_schema(key_schema, attr_defs) {
        Ok(k) => k,
        Err(e) => return from_expr_err(e),
    };
    match get_table_meta(db, guard, table_name) {
        Ok(Some(_)) => {
            return ddb_err(
                StatusCode::BAD_REQUEST,
                "ResourceInUseException",
                format!("Table already exists: {table_name}"),
            );
        }
        Err(e) => return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e),
        Ok(None) => {}
    }

    let sql_table_name = chosen_sql_table_name(table_name);
    let q_table = match quote_sql_ident(&sql_table_name) {
        Ok(q) => q,
        Err(e) => return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", e.message),
    };
    let q_pk = match quote_sql_ident(&pk.name) {
        Ok(q) => q,
        Err(e) => return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", e.message),
    };
    let gsis = body
        .get("GlobalSecondaryIndexes")
        .and_then(JsonValue::as_array)
        .cloned()
        .unwrap_or_default();
    let lsis = body
        .get("LocalSecondaryIndexes")
        .and_then(JsonValue::as_array)
        .cloned()
        .unwrap_or_default();
    let created_at = chrono::Utc::now().timestamp() as f64;

    enum CreateErr {
        InUse(String),
        Internal(String),
    }

    let ddl_res = run_as_role(guard.catalog_role(), || -> Result<(), CreateErr> {
        let create_sql = if let Some(ref sk_def) = sk {
            let q_sk = quote_sql_ident(&sk_def.name).map_err(|e| CreateErr::Internal(e.message))?;
            format!(
                "CREATE TABLE {q_table} (\
                    _ddb_key TEXT PRIMARY KEY, \
                    {q_pk} TEXT NOT NULL, \
                    {q_sk} TEXT NOT NULL, \
                    _item JSONB NOT NULL, \
                    _ttl_epoch BIGINT\
                )"
            )
        } else {
            format!(
                "CREATE TABLE {q_table} (\
                    _ddb_key TEXT PRIMARY KEY, \
                    {q_pk} TEXT NOT NULL, \
                    _item JSONB NOT NULL, \
                    _ttl_epoch BIGINT\
                )"
            )
        };
        db.execute_for_session(guard.session_id(), &create_sql).map_err(|e| {
            let msg = e.to_string();
            if msg.to_ascii_lowercase().contains("already exists") {
                CreateErr::InUse(format!("Table already exists in SQL catalog: {table_name}"))
            } else {
                CreateErr::Internal(msg)
            }
        })?;
        let rollback_table = || {
            let _ = db.execute_for_session(guard.session_id(), &format!("DROP TABLE IF EXISTS {q_table}"));
        };
        if sk.is_some() {
            let idx_name = sanitize_table_ident("ddb_pk", &sql_table_name);
            let q_idx = quote_sql_ident(&idx_name).map_err(|e| {
                rollback_table();
                CreateErr::Internal(e.message)
            })?;
            let idx_sql = format!("CREATE INDEX {q_idx} ON {q_table} ({q_pk})");
            db.execute_for_session(guard.session_id(), &idx_sql).map_err(|e| {
                rollback_table();
                CreateErr::Internal(e.to_string())
            })?;
        }
        Ok(())
    });

    if let Err(e) = ddl_res {
        return match e {
            CreateErr::InUse(msg) => ddb_err(StatusCode::BAD_REQUEST, "ResourceInUseException", msg),
            CreateErr::Internal(msg) => ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", msg),
        };
    }

    let ins_sql = format!(
        "INSERT INTO {META_TABLE} \
         (table_name, sql_table_name, pk_name, pk_type, sk_name, sk_type, \
          key_schema, attr_defs, gsis, lsis, ttl_attr, ttl_enabled, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NULL, FALSE, $11)"
    );
    let (sk_name_v, sk_type_v) = match &sk {
        Some(s) => (Value::String(s.name.clone()), Value::String(s.attr_type.clone())),
        None => (Value::Null, Value::Null),
    };
    if let Err(e) = run_server_meta(db, guard.branch(), || {
        db.execute_params(
            &ins_sql,
            &[
                Value::String(table_name.to_string()),
                Value::String(sql_table_name.clone()),
                Value::String(pk.name.clone()),
                Value::String(pk.attr_type.clone()),
                sk_name_v,
                sk_type_v,
                Value::Json(key_schema.to_string()),
                Value::Json(attr_defs.to_string()),
                Value::Json(JsonValue::Array(gsis.clone()).to_string()),
                Value::Json(JsonValue::Array(lsis.clone()).to_string()),
                Value::Float8(created_at),
            ],
        )
    }) {
        let _ = run_as_role(guard.catalog_role(), || {
            db.execute_for_session(guard.session_id(), &format!("DROP TABLE IF EXISTS {q_table}"))
        });
        return if is_unique_or_pk_conflict(&e) {
            ddb_err(
                StatusCode::BAD_REQUEST,
                "ResourceInUseException",
                format!("Table already exists: {table_name}"),
            )
        } else {
            ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string())
        };
    }

    let meta = TableMeta {
        table_name: table_name.to_string(),
        sql_table_name,
        pk,
        sk,
        key_schema: key_schema.clone(),
        attr_defs: attr_defs.clone(),
        gsis,
        lsis,
        ttl_attr: None,
        ttl_enabled: false,
        created_at,
    };
    ddb_ok(json!({ "TableDescription": table_description(&meta, 0) }))
}

fn handle_delete_table(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(table_name) = body.get("TableName").and_then(JsonValue::as_str) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TableName is required");
    };
    let meta = match get_table_meta(db, guard, table_name) {
        Ok(Some(m)) => m,
        Ok(None) => {
            return ddb_err(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("Requested resource not found: Table: {table_name} not found"),
            );
        }
        Err(e) => return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e),
    };
    let q_table = match quote_sql_ident(&meta.sql_table_name) {
        Ok(q) => q,
        Err(e) => return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", e.message),
    };
    enum DelErr {
        NotOwned(String),
        Internal(String),
    }
    let res = run_as_role(guard.catalog_role(), || -> Result<(), DelErr> {
        let verify_sql = format!("SELECT _ddb_key, _item, _ttl_epoch FROM {q_table} LIMIT 0");
        if let Err(e) = db.query_params_for_session(guard.session_id(), &verify_sql, &[]) {
            let msg = e.to_string();
            let lower = msg.to_ascii_lowercase();
            if lower.contains("does not exist") && !lower.contains("column") {
                // Backing table already absent; clean up metadata below.
            } else {
                return Err(DelErr::NotOwned(format!(
                    "Refusing to drop non-DynamoDB SQL table '{}': {msg}",
                    meta.sql_table_name
                )));
            }
        } else {
            let drop_sql = format!("DROP TABLE {q_table}");
            db.execute_for_session(guard.session_id(), &drop_sql)
                .map_err(|e| DelErr::Internal(e.to_string()))?;
        }
        Ok(())
    });
    if let Err(e) = res {
        return match e {
            DelErr::NotOwned(msg) => ddb_err(StatusCode::BAD_REQUEST, "ResourceInUseException", msg),
            DelErr::Internal(msg) => ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", msg),
        };
    }
    let del_sql = format!("DELETE FROM {META_TABLE} WHERE table_name = $1");
    if let Err(e) = run_server_meta(db, guard.branch(), || {
        db.execute_params(&del_sql, &[Value::String(table_name.to_string())])
    }) {
        return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
    }
    let mut desc = table_description(&meta, 0);
    if let Some(obj) = desc.as_object_mut() {
        obj.insert("TableStatus".to_string(), json!("DELETING"));
    }
    ddb_ok(json!({ "TableDescription": desc }))
}

fn handle_describe_table(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(table_name) = body.get("TableName").and_then(JsonValue::as_str) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TableName is required");
    };
    let meta = match get_table_meta(db, guard, table_name) {
        Ok(Some(m)) => m,
        Ok(None) => {
            return ddb_err(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("Requested resource not found: Table: {table_name} not found"),
            );
        }
        Err(e) => return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e),
    };
    let count = load_all_items(db, guard, &meta).map_or(0, |items| {
        let now = now_epoch_secs();
        items
            .iter()
            .filter(|(_, item, ttl)| !is_expired(&meta, item, *ttl, now))
            .count()
    });
    ddb_ok(json!({ "Table": table_description(&meta, count) }))
}

fn handle_list_tables(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    if let Err(e) = ensure_meta_table(db, guard) {
        return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e);
    }
    let limit = match parse_limit(body, Some(100)) {
        Ok(Some(l)) => l,
        Ok(None) => 100,
        Err(r) => return *r,
    };
    let sql = format!("SELECT table_name FROM {META_TABLE} ORDER BY table_name");
    let rows = match run_server_meta(db, guard.branch(), || db.query_params(&sql, &[])) {
        Ok(r) => r,
        Err(e) => return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string()),
    };
    let start_after = body.get("ExclusiveStartTableName").and_then(JsonValue::as_str);

    let matched: Vec<String> = rows
        .iter()
        .filter_map(|t| t.values.first().map(val_to_str))
        .filter(|name| match start_after {
            Some(after) => name.as_str() > after,
            None => true,
        })
        .collect();
    let has_more = matched.len() > limit;
    let page: Vec<String> = matched.into_iter().take(limit).collect();
    let mut out = json!({ "TableNames": page });
    if has_more {
        if let (Some(last), Some(obj)) = (page.last().cloned(), out.as_object_mut()) {
            obj.insert("LastEvaluatedTableName".to_string(), JsonValue::String(last));
        }
    }
    ddb_ok(out)
}

// ── Single-item CRUD handlers ────────────────────────────────────────────────

fn require_table(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, table_name: &str) -> Result<TableMeta, Box<Response>> {
    match get_table_meta(db, guard, table_name) {
        Ok(Some(m)) => Ok(m),
        Ok(None) => Err(Box::new(ddb_err(
            StatusCode::BAD_REQUEST,
            "ResourceNotFoundException",
            format!("Requested resource not found: Table: {table_name} not found"),
        ))),
        Err(e) => Err(Box::new(ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e))),
    }
}

fn check_item_condition(
    body: &JsonValue,
    existing: Option<&ItemMap>,
    names: &HashMap<String, String>,
    values: &HashMap<String, JsonValue>,
) -> Result<(), ExprError> {
    let Some(cond) = body.get("ConditionExpression").and_then(JsonValue::as_str) else {
        return Ok(());
    };
    let empty = ItemMap::new();
    let target = existing.unwrap_or(&empty);
    if eval_condition(cond, target, names, values)? {
        Ok(())
    } else {
        Err(ExprError::condition_failed("The conditional request failed"))
    }
}

fn handle_put_item(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(table_name) = body.get("TableName").and_then(JsonValue::as_str) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TableName is required");
    };
    let Some(item) = body.get("Item").and_then(JsonValue::as_object) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "Item is required");
    };
    let meta = match require_table(db, guard, table_name) {
        Ok(m) => m,
        Err(r) => return *r,
    };
    let (ddb_key, pk_val, sk_val) = match extract_key_pair(&meta, item) {
        Ok(k) => k,
        Err(e) => return from_expr_err(e),
    };
    let names = parse_string_map(body.get("ExpressionAttributeNames"));
    let values = parse_attr_values_map(body.get("ExpressionAttributeValues"));
    let return_vals = body.get("ReturnValues").and_then(JsonValue::as_str).unwrap_or("NONE");

    for attempt in 0..MAX_DDB_RETRIES {
        if let Err(e) = begin_rr_txn(db, guard) {
            return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
        }
        let rollback = || {
            let _ = run_as_role(guard.catalog_role(), || db.rollback_transaction_for_session(guard.session_id()));
        };
        let now = now_epoch_secs();
        let (raw_existing, sql_row_exists) = match load_item_by_key_locked(db, guard, &meta, &ddb_key, true) {
            Ok(v) => v,
            Err(e) => {
                rollback();
                if is_txn_conflict(&e) && attempt + 1 < MAX_DDB_RETRIES {
                    std::thread::sleep(std::time::Duration::from_millis((attempt as u64).min(8) + 1));
                    continue;
                }
                return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
            }
        };
        let existing = match raw_existing {
            Some((it, ttl)) if !is_expired(&meta, &it, ttl, now) => Some(it),
            _ => None,
        };
        if let Err(e) = check_item_condition(body, existing.as_ref(), &names, &values) {
            rollback();
            return from_expr_err(e);
        }
        if let Err(e) = write_item_checked(
            db,
            guard,
            &meta,
            &ddb_key,
            &pk_val,
            sk_val.as_deref(),
            item,
            sql_row_exists,
        ) {
            rollback();
            if is_txn_conflict(&e) && attempt + 1 < MAX_DDB_RETRIES {
                std::thread::sleep(std::time::Duration::from_millis((attempt as u64).min(8) + 1));
                continue;
            }
            return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
        }
        match run_as_role(guard.catalog_role(), || db.commit_transaction_for_session(guard.session_id())) {
            Ok(()) => {
                if return_vals == "ALL_OLD" {
                    if let Some(old) = existing {
                        return ddb_ok(json!({ "Attributes": old }));
                    }
                }
                return ddb_ok(json!({}));
            }
            Err(e) => {
                rollback();
                if is_txn_conflict(&e) && attempt + 1 < MAX_DDB_RETRIES {
                    std::thread::sleep(std::time::Duration::from_millis((attempt as u64).min(8) + 1));
                    continue;
                }
                return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
            }
        }
    }
    ddb_err(
        StatusCode::BAD_REQUEST,
        "ProvisionedThroughputExceededException",
        "Concurrent write conflict persisted after retries",
    )
}

fn handle_get_item(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(table_name) = body.get("TableName").and_then(JsonValue::as_str) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TableName is required");
    };
    let Some(key_obj) = body.get("Key").and_then(JsonValue::as_object) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "Key is required");
    };
    let meta = match require_table(db, guard, table_name) {
        Ok(m) => m,
        Err(r) => return *r,
    };
    let (ddb_key, _, _) = match extract_key_pair(&meta, key_obj) {
        Ok(k) => k,
        Err(e) => return from_expr_err(e),
    };
    let now = now_epoch_secs();
    let found = match load_item_by_key(db, guard, &meta, &ddb_key) {
        Ok(Some((it, ttl))) if !is_expired(&meta, &it, ttl, now) => Some(it),
        Ok(_) => None,
        Err(e) => return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e),
    };
    match found {
        Some(item) => {
            let names = parse_string_map(body.get("ExpressionAttributeNames"));
            let projected = match apply_projection(&item, body.get("ProjectionExpression").and_then(JsonValue::as_str), &names) {
                Ok(p) => p,
                Err(e) => return from_expr_err(e),
            };
            ddb_ok(json!({ "Item": projected }))
        }
        None => ddb_ok(json!({})),
    }
}

fn handle_update_item(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(table_name) = body.get("TableName").and_then(JsonValue::as_str) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TableName is required");
    };
    let Some(key_obj) = body.get("Key").and_then(JsonValue::as_object) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "Key is required");
    };
    let meta = match require_table(db, guard, table_name) {
        Ok(m) => m,
        Err(r) => return *r,
    };
    let (ddb_key, pk_val, sk_val) = match extract_key_pair(&meta, key_obj) {
        Ok(k) => k,
        Err(e) => return from_expr_err(e),
    };
    let names = parse_string_map(body.get("ExpressionAttributeNames"));
    let values = parse_attr_values_map(body.get("ExpressionAttributeValues"));
    let update_expr_opt = body.get("UpdateExpression").and_then(JsonValue::as_str);
    let return_vals = body.get("ReturnValues").and_then(JsonValue::as_str).unwrap_or("NONE");

    for attempt in 0..MAX_DDB_RETRIES {
        if let Err(e) = begin_rr_txn(db, guard) {
            return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
        }
        let rollback = || {
            let _ = run_as_role(guard.catalog_role(), || db.rollback_transaction_for_session(guard.session_id()));
        };
        let now = now_epoch_secs();
        let (raw_existing, sql_row_exists) = match load_item_by_key_locked(db, guard, &meta, &ddb_key, true) {
            Ok(v) => v,
            Err(e) => {
                rollback();
                if is_txn_conflict(&e) && attempt + 1 < MAX_DDB_RETRIES {
                    std::thread::sleep(std::time::Duration::from_millis((attempt as u64).min(8) + 1));
                    continue;
                }
                return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
            }
        };
        let existing = match raw_existing {
            Some((it, ttl)) if !is_expired(&meta, &it, ttl, now) => Some(it),
            _ => None,
        };
        if let Err(e) = check_item_condition(body, existing.as_ref(), &names, &values) {
            rollback();
            return from_expr_err(e);
        }

        let old_item = existing.unwrap_or_default();
        let mut new_item = old_item.clone();
        // Ensure key attributes are present on upsert
        for (k, v) in key_obj {
            new_item.insert(k.clone(), v.clone());
        }
        let mut touched: HashSet<String> = HashSet::new();
        if let Some(update_expr) = update_expr_opt {
            match apply_update_expression(update_expr, &mut new_item, &names, &values) {
                Ok(t) => touched = t,
                Err(e) => {
                    rollback();
                    return from_expr_err(e);
                }
            }
        }
        if let Err(e) = write_item_checked(
            db,
            guard,
            &meta,
            &ddb_key,
            &pk_val,
            sk_val.as_deref(),
            &new_item,
            sql_row_exists,
        ) {
            rollback();
            if is_txn_conflict(&e) && attempt + 1 < MAX_DDB_RETRIES {
                std::thread::sleep(std::time::Duration::from_millis((attempt as u64).min(8) + 1));
                continue;
            }
            return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
        }
        match run_as_role(guard.catalog_role(), || db.commit_transaction_for_session(guard.session_id())) {
            Ok(()) => {
                return match return_vals {
                    "ALL_OLD" => {
                        if old_item.is_empty() { ddb_ok(json!({})) } else { ddb_ok(json!({ "Attributes": old_item })) }
                    }
                    "ALL_NEW" => ddb_ok(json!({ "Attributes": new_item })),
                    "UPDATED_OLD" => {
                        let sub: ItemMap = old_item.into_iter().filter(|(k, _)| touched.contains(k)).collect();
                        if sub.is_empty() { ddb_ok(json!({})) } else { ddb_ok(json!({ "Attributes": sub })) }
                    }
                    "UPDATED_NEW" => {
                        let sub: ItemMap = new_item.into_iter().filter(|(k, _)| touched.contains(k)).collect();
                        if sub.is_empty() { ddb_ok(json!({})) } else { ddb_ok(json!({ "Attributes": sub })) }
                    }
                    _ => ddb_ok(json!({})),
                };
            }
            Err(e) => {
                rollback();
                if is_txn_conflict(&e) && attempt + 1 < MAX_DDB_RETRIES {
                    std::thread::sleep(std::time::Duration::from_millis((attempt as u64).min(8) + 1));
                    continue;
                }
                return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
            }
        }
    }
    ddb_err(
        StatusCode::BAD_REQUEST,
        "ProvisionedThroughputExceededException",
        "Concurrent update conflict persisted after retries",
    )
}

fn handle_delete_item(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(table_name) = body.get("TableName").and_then(JsonValue::as_str) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TableName is required");
    };
    let Some(key_obj) = body.get("Key").and_then(JsonValue::as_object) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "Key is required");
    };
    let meta = match require_table(db, guard, table_name) {
        Ok(m) => m,
        Err(r) => return *r,
    };
    let (ddb_key, _, _) = match extract_key_pair(&meta, key_obj) {
        Ok(k) => k,
        Err(e) => return from_expr_err(e),
    };
    let names = parse_string_map(body.get("ExpressionAttributeNames"));
    let values = parse_attr_values_map(body.get("ExpressionAttributeValues"));
    let return_vals = body.get("ReturnValues").and_then(JsonValue::as_str).unwrap_or("NONE");

    for attempt in 0..MAX_DDB_RETRIES {
        if let Err(e) = begin_rr_txn(db, guard) {
            return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
        }
        let rollback = || {
            let _ = run_as_role(guard.catalog_role(), || db.rollback_transaction_for_session(guard.session_id()));
        };
        let now = now_epoch_secs();
        let (raw_existing, sql_row_exists) = match load_item_by_key_locked(db, guard, &meta, &ddb_key, true) {
            Ok(v) => v,
            Err(e) => {
                rollback();
                if is_txn_conflict(&e) && attempt + 1 < MAX_DDB_RETRIES {
                    std::thread::sleep(std::time::Duration::from_millis((attempt as u64).min(8) + 1));
                    continue;
                }
                return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
            }
        };
        let existing = match raw_existing {
            Some((it, ttl)) if !is_expired(&meta, &it, ttl, now) => Some(it),
            _ => None,
        };
        if let Err(e) = check_item_condition(body, existing.as_ref(), &names, &values) {
            rollback();
            return from_expr_err(e);
        }
        if sql_row_exists {
            if let Err(e) = delete_item_row_res(db, guard, &meta, &ddb_key) {
                rollback();
                if is_txn_conflict(&e) && attempt + 1 < MAX_DDB_RETRIES {
                    std::thread::sleep(std::time::Duration::from_millis((attempt as u64).min(8) + 1));
                    continue;
                }
                return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
            }
        }
        match run_as_role(guard.catalog_role(), || db.commit_transaction_for_session(guard.session_id())) {
            Ok(()) => {
                if return_vals == "ALL_OLD" {
                    if let Some(old) = existing {
                        return ddb_ok(json!({ "Attributes": old }));
                    }
                }
                return ddb_ok(json!({}));
            }
            Err(e) => {
                rollback();
                if is_txn_conflict(&e) && attempt + 1 < MAX_DDB_RETRIES {
                    std::thread::sleep(std::time::Duration::from_millis((attempt as u64).min(8) + 1));
                    continue;
                }
                return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
            }
        }
    }
    ddb_err(
        StatusCode::BAD_REQUEST,
        "ProvisionedThroughputExceededException",
        "Concurrent delete conflict persisted after retries",
    )
}

// ── Batch handlers ───────────────────────────────────────────────────────────

fn handle_batch_get_item(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(req_items) = body.get("RequestItems").and_then(JsonValue::as_object) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "RequestItems is required");
    };
    let now = now_epoch_secs();
    let mut responses = Map::new();
    for (table_name, spec) in req_items {
        let meta = match require_table(db, guard, table_name) {
            Ok(m) => m,
            Err(r) => return *r,
        };
        let keys = spec
            .get("Keys")
            .and_then(JsonValue::as_array)
            .cloned()
            .unwrap_or_default();
        let names = parse_string_map(spec.get("ExpressionAttributeNames"));
        let proj = spec.get("ProjectionExpression").and_then(JsonValue::as_str);
        let mut found_items = Vec::new();
        for key_v in keys {
            let Some(key_obj) = key_v.as_object() else {
                return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "Key must be object");
            };
            let (ddb_key, _, _) = match extract_key_pair(&meta, key_obj) {
                Ok(k) => k,
                Err(e) => return from_expr_err(e),
            };
            if let Ok(Some((it, ttl))) = load_item_by_key(db, guard, &meta, &ddb_key) {
                if !is_expired(&meta, &it, ttl, now) {
                    let projected = match apply_projection(&it, proj, &names) {
                        Ok(p) => p,
                        Err(e) => return from_expr_err(e),
                    };
                    found_items.push(JsonValue::Object(projected));
                }
            }
        }
        responses.insert(table_name.clone(), JsonValue::Array(found_items));
    }
    ddb_ok(json!({ "Responses": responses, "UnprocessedKeys": {} }))
}

fn handle_batch_write_item(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(req_items) = body.get("RequestItems").and_then(JsonValue::as_object) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "RequestItems is required");
    };
    for (table_name, ops) in req_items {
        let meta = match require_table(db, guard, table_name) {
            Ok(m) => m,
            Err(r) => return *r,
        };
        let Some(arr) = ops.as_array() else {
            return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "BatchWriteItem ops must be array");
        };
        for op in arr {
            if let Some(put_item) = op.get("PutRequest").and_then(|p| p.get("Item")).and_then(JsonValue::as_object) {
                let (ddb_key, pk_val, sk_val) = match extract_key_pair(&meta, put_item) {
                    Ok(k) => k,
                    Err(e) => return from_expr_err(e),
                };
                if let Err(e) = write_item(db, guard, &meta, &ddb_key, &pk_val, sk_val.as_deref(), put_item) {
                    return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e);
                }
            } else if let Some(del_key) = op.get("DeleteRequest").and_then(|d| d.get("Key")).and_then(JsonValue::as_object) {
                let (ddb_key, _, _) = match extract_key_pair(&meta, del_key) {
                    Ok(k) => k,
                    Err(e) => return from_expr_err(e),
                };
                if let Err(e) = delete_item_row(db, guard, &meta, &ddb_key) {
                    return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e);
                }
            } else {
                return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "WriteRequest requires PutRequest or DeleteRequest");
            }
        }
    }
    ddb_ok(json!({ "UnprocessedItems": {} }))
}

// ── Query & Scan handlers ────────────────────────────────────────────────────

fn handle_query(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(table_name) = body.get("TableName").and_then(JsonValue::as_str) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TableName is required");
    };
    let meta = match require_table(db, guard, table_name) {
        Ok(m) => m,
        Err(r) => return *r,
    };
    let (pk_def, sk_def) = match resolve_index_keys(&meta, body.get("IndexName").and_then(JsonValue::as_str)) {
        Ok(k) => k,
        Err(r) => return *r,
    };
    let names = parse_string_map(body.get("ExpressionAttributeNames"));
    let values = parse_attr_values_map(body.get("ExpressionAttributeValues"));
    let key_cond = body.get("KeyConditionExpression").and_then(JsonValue::as_str).unwrap_or("");
    let filter_expr = body.get("FilterExpression").and_then(JsonValue::as_str);
    let proj_expr = body.get("ProjectionExpression").and_then(JsonValue::as_str);
    let forward = body.get("ScanIndexForward").and_then(JsonValue::as_bool).unwrap_or(true);
    let limit = match parse_limit(body, None) {
        Ok(l) => l,
        Err(r) => return *r,
    };
    let start_key = match validate_exclusive_start_key(body, &pk_def, sk_def.as_ref(), &meta.pk, meta.sk.as_ref()) {
        Ok(k) => k,
        Err(r) => return *r,
    };
    let select_count = body.get("Select").and_then(JsonValue::as_str) == Some("COUNT");
    let now = now_epoch_secs();

    let all_rows = match load_all_items(db, guard, &meta) {
        Ok(r) => r,
        Err(e) => return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e),
    };

    // Match KeyConditionExpression against live items containing the index key(s)
    let mut matched_key: Vec<ItemMap> = Vec::new();
    for (_, item, ttl) in all_rows {
        if is_expired(&meta, &item, ttl, now) {
            continue;
        }
        if !item.contains_key(&pk_def.name) {
            continue;
        }
        if let Some(ref sk) = sk_def {
            if !item.contains_key(&sk.name) {
                continue;
            }
        }
        if !key_cond.is_empty() {
            match eval_condition(key_cond, &item, &names, &values) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => return from_expr_err(e),
            }
        }
        matched_key.push(item);
    }

    // Sort by total order (idx_pk, idx_sk, base_pk, base_sk) respecting ScanIndexForward
    matched_key.sort_by(|a, b| {
        let ord = compare_cursor_keys(a, b, &pk_def, sk_def.as_ref(), &meta.pk, meta.sk.as_ref());
        if forward { ord } else { ord.reverse() }
    });

    if let Some(sk_obj) = start_key {
        matched_key.retain(|it| {
            key_matches_exclusive_start(
                it,
                sk_obj,
                &pk_def,
                sk_def.as_ref(),
                &meta.pk,
                meta.sk.as_ref(),
                forward,
            )
        });
    }

    let mut scanned_count = 0usize;
    let mut out_items: Vec<ItemMap> = Vec::new();
    let mut last_evaluated: Option<JsonValue> = None;
    let total = matched_key.len();

    for (idx, item) in matched_key.into_iter().enumerate() {
        scanned_count += 1;
        let pass = if let Some(fe) = filter_expr {
            match eval_condition(fe, &item, &names, &values) {
                Ok(b) => b,
                Err(e) => return from_expr_err(e),
            }
        } else {
            true
        };
        if pass {
            out_items.push(item.clone());
        }
        if let Some(lim) = limit {
            if scanned_count >= lim {
                if idx + 1 < total {
                    last_evaluated = Some(extract_last_key(
                        &item,
                        &pk_def,
                        sk_def.as_ref(),
                        &meta.pk,
                        meta.sk.as_ref(),
                    ));
                }
                break;
            }
        }
    }

    let count = out_items.len();
    let mut resp = if select_count {
        json!({ "Count": count, "ScannedCount": scanned_count })
    } else {
        let mut projected = Vec::with_capacity(out_items.len());
        for it in &out_items {
            match apply_projection(it, proj_expr, &names) {
                Ok(p) => projected.push(JsonValue::Object(p)),
                Err(e) => return from_expr_err(e),
            }
        }
        json!({ "Items": projected, "Count": count, "ScannedCount": scanned_count })
    };
    if let (Some(lk), Some(obj)) = (last_evaluated, resp.as_object_mut()) {
        obj.insert("LastEvaluatedKey".to_string(), lk);
    }
    ddb_ok(resp)
}

fn handle_scan(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(table_name) = body.get("TableName").and_then(JsonValue::as_str) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TableName is required");
    };
    let meta = match require_table(db, guard, table_name) {
        Ok(m) => m,
        Err(r) => return *r,
    };
    let (pk_def, sk_def) = match resolve_index_keys(&meta, body.get("IndexName").and_then(JsonValue::as_str)) {
        Ok(k) => k,
        Err(r) => return *r,
    };
    let names = parse_string_map(body.get("ExpressionAttributeNames"));
    let values = parse_attr_values_map(body.get("ExpressionAttributeValues"));
    let filter_expr = body.get("FilterExpression").and_then(JsonValue::as_str);
    let proj_expr = body.get("ProjectionExpression").and_then(JsonValue::as_str);
    let limit = match parse_limit(body, None) {
        Ok(l) => l,
        Err(r) => return *r,
    };
    let start_key = match validate_exclusive_start_key(body, &pk_def, sk_def.as_ref(), &meta.pk, meta.sk.as_ref()) {
        Ok(k) => k,
        Err(r) => return *r,
    };
    let select_count = body.get("Select").and_then(JsonValue::as_str) == Some("COUNT");
    let now = now_epoch_secs();

    let all_rows = match load_all_items(db, guard, &meta) {
        Ok(r) => r,
        Err(e) => return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e),
    };
    let mut items: Vec<ItemMap> = all_rows
        .into_iter()
        .filter(|(_, it, ttl)| {
            !is_expired(&meta, it, *ttl, now)
                && it.contains_key(&pk_def.name)
                && sk_def.as_ref().is_none_or(|sk| it.contains_key(&sk.name))
        })
        .map(|(_, it, _)| it)
        .collect();
    items.sort_by(|a, b| compare_cursor_keys(a, b, &pk_def, sk_def.as_ref(), &meta.pk, meta.sk.as_ref()));
    if let Some(sk_obj) = start_key {
        items.retain(|it| {
            key_matches_exclusive_start(
                it,
                sk_obj,
                &pk_def,
                sk_def.as_ref(),
                &meta.pk,
                meta.sk.as_ref(),
                true,
            )
        });
    }

    let mut scanned_count = 0usize;
    let mut out_items: Vec<ItemMap> = Vec::new();
    let mut last_evaluated: Option<JsonValue> = None;
    let total = items.len();

    for (idx, item) in items.into_iter().enumerate() {
        scanned_count += 1;
        let pass = if let Some(fe) = filter_expr {
            match eval_condition(fe, &item, &names, &values) {
                Ok(b) => b,
                Err(e) => return from_expr_err(e),
            }
        } else {
            true
        };
        if pass {
            out_items.push(item.clone());
        }
        if let Some(lim) = limit {
            if scanned_count >= lim {
                if idx + 1 < total {
                    last_evaluated = Some(extract_last_key(
                        &item,
                        &pk_def,
                        sk_def.as_ref(),
                        &meta.pk,
                        meta.sk.as_ref(),
                    ));
                }
                break;
            }
        }
    }

    let count = out_items.len();
    let mut resp = if select_count {
        json!({ "Count": count, "ScannedCount": scanned_count })
    } else {
        let mut projected = Vec::with_capacity(out_items.len());
        for it in &out_items {
            match apply_projection(it, proj_expr, &names) {
                Ok(p) => projected.push(JsonValue::Object(p)),
                Err(e) => return from_expr_err(e),
            }
        }
        json!({ "Items": projected, "Count": count, "ScannedCount": scanned_count })
    };
    if let (Some(lk), Some(obj)) = (last_evaluated, resp.as_object_mut()) {
        obj.insert("LastEvaluatedKey".to_string(), lk);
    }
    ddb_ok(resp)
}

// ── ACID Transaction handlers ────────────────────────────────────────────────

fn handle_transact_write_items(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(items) = body.get("TransactItems").and_then(JsonValue::as_array) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TransactItems is required");
    };
    // Pre-fetch table metadata and reject duplicate target keys before starting write txn.
    let mut metas: HashMap<String, TableMeta> = HashMap::new();
    let mut seen_targets: HashSet<(String, String)> = HashSet::new();
    for entry in items {
        let (kind, spec) = if let Some(p) = entry.get("Put") {
            ("Put", p)
        } else if let Some(u) = entry.get("Update") {
            ("Update", u)
        } else if let Some(d) = entry.get("Delete") {
            ("Delete", d)
        } else if let Some(c) = entry.get("ConditionCheck") {
            ("ConditionCheck", c)
        } else {
            return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "Invalid TransactItem action");
        };
        let Some(name) = spec.get("TableName").and_then(JsonValue::as_str) else {
            return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TransactItem missing TableName");
        };
        if !metas.contains_key(name) {
            match require_table(db, guard, name) {
                Ok(m) => {
                    metas.insert(name.to_string(), m);
                }
                Err(r) => return *r,
            }
        }
        if let Some(meta) = metas.get(name) {
            let key_obj = if kind == "Put" {
                spec.get("Item").and_then(JsonValue::as_object)
            } else {
                spec.get("Key").and_then(JsonValue::as_object)
            };
            if let Some(km) = key_obj {
                if let Ok((ddb_key, _, _)) = extract_key_pair(meta, km) {
                    if !seen_targets.insert((name.to_string(), ddb_key)) {
                        return ddb_err(
                            StatusCode::BAD_REQUEST,
                            "ValidationException",
                            "Transaction request cannot include multiple operations on one item",
                        );
                    }
                }
            }
        }
    }

    if let Err(e) = begin_rr_txn(db, guard) {
        return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
    }

    let now = now_epoch_secs();
    let mut reasons: Vec<JsonValue> = Vec::with_capacity(items.len());
    let mut any_failed = false;
    let mut fatal_err: Option<crate::Error> = None;

    for entry in items {
        let (kind, spec) = if let Some(p) = entry.get("Put") {
            ("Put", p)
        } else if let Some(u) = entry.get("Update") {
            ("Update", u)
        } else if let Some(d) = entry.get("Delete") {
            ("Delete", d)
        } else if let Some(c) = entry.get("ConditionCheck") {
            ("ConditionCheck", c)
        } else {
            fatal_err = Some(crate::Error::QueryExecution("Invalid TransactItem action".to_string()));
            break;
        };
        let tname = spec.get("TableName").and_then(JsonValue::as_str).unwrap_or("");
        let Some(meta) = metas.get(tname) else {
            fatal_err = Some(crate::Error::QueryExecution(format!("Table '{tname}' metadata missing")));
            break;
        };
        let names = parse_string_map(spec.get("ExpressionAttributeNames"));
        let values = parse_attr_values_map(spec.get("ExpressionAttributeValues"));

        let key_obj = if kind == "Put" {
            spec.get("Item").and_then(JsonValue::as_object)
        } else {
            spec.get("Key").and_then(JsonValue::as_object)
        };
        let Some(key_map) = key_obj else {
            reasons.push(json!({ "Code": "ValidationError", "Message": "Missing Item/Key" }));
            any_failed = true;
            continue;
        };
        let (ddb_key, pk_val, sk_val) = match extract_key_pair(meta, key_map) {
            Ok(k) => k,
            Err(e) => {
                reasons.push(json!({ "Code": "ValidationError", "Message": e.message }));
                any_failed = true;
                continue;
            }
        };
        let (raw_existing, sql_row_exists) = match load_item_by_key_locked(db, guard, meta, &ddb_key, true) {
            Ok(v) => v,
            Err(e) => {
                fatal_err = Some(e);
                break;
            }
        };
        let existing = match raw_existing {
            Some((it, ttl)) if !is_expired(meta, &it, ttl, now) => Some(it),
            _ => None,
        };
        if let Err(e) = check_item_condition(spec, existing.as_ref(), &names, &values) {
            let code = if e.err_type == "ValidationException" {
                "ValidationError"
            } else {
                "ConditionalCheckFailed"
            };
            reasons.push(json!({ "Code": code, "Message": e.message }));
            any_failed = true;
            continue;
        }
        match kind {
            "ConditionCheck" => reasons.push(json!({ "Code": "None" })),
            "Put" => {
                if let Err(e) = write_item_checked(
                    db,
                    guard,
                    meta,
                    &ddb_key,
                    &pk_val,
                    sk_val.as_deref(),
                    key_map,
                    sql_row_exists,
                ) {
                    fatal_err = Some(e);
                    break;
                }
                reasons.push(json!({ "Code": "None" }));
            }
            "Delete" => {
                if sql_row_exists {
                    if let Err(e) = delete_item_row_res(db, guard, meta, &ddb_key) {
                        fatal_err = Some(e);
                        break;
                    }
                }
                reasons.push(json!({ "Code": "None" }));
            }
            "Update" => {
                let mut new_item = existing.unwrap_or_default();
                for (k, v) in key_map {
                    new_item.insert(k.clone(), v.clone());
                }
                if let Some(uexpr) = spec.get("UpdateExpression").and_then(JsonValue::as_str) {
                    if let Err(e) = apply_update_expression(uexpr, &mut new_item, &names, &values) {
                        reasons.push(json!({ "Code": "ValidationError", "Message": e.message }));
                        any_failed = true;
                        continue;
                    }
                }
                if let Err(e) = write_item_checked(
                    db,
                    guard,
                    meta,
                    &ddb_key,
                    &pk_val,
                    sk_val.as_deref(),
                    &new_item,
                    sql_row_exists,
                ) {
                    fatal_err = Some(e);
                    break;
                }
                reasons.push(json!({ "Code": "None" }));
            }
            _ => {}
        }
    }

    if fatal_err.is_some() || any_failed {
        let _ = run_as_role(guard.catalog_role(), || db.rollback_transaction_for_session(guard.session_id()));
        if let Some(e) = fatal_err {
            if is_txn_conflict(&e) {
                return ddb_err(StatusCode::BAD_REQUEST, "TransactionConflictException", e.to_string());
            }
            return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
        }
        return ddb_err_with_reasons("Transaction cancelled, please refer cancellation reasons for specific reasons", reasons);
    }

    if let Err(e) = run_as_role(guard.catalog_role(), || db.commit_transaction_for_session(guard.session_id())) {
        let _ = run_as_role(guard.catalog_role(), || db.rollback_transaction_for_session(guard.session_id()));
        if is_txn_conflict(&e) {
            return ddb_err(StatusCode::BAD_REQUEST, "TransactionConflictException", e.to_string());
        }
        return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
    }
    ddb_ok(json!({}))
}

fn handle_transact_get_items(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(items) = body.get("TransactItems").and_then(JsonValue::as_array) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TransactItems is required");
    };
    let mut metas: HashMap<String, TableMeta> = HashMap::new();
    for entry in items {
        let Some(name) = entry
            .get("Get")
            .and_then(|g| g.get("TableName"))
            .and_then(JsonValue::as_str)
        else {
            return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TransactGetItem requires Get.TableName");
        };
        if !metas.contains_key(name) {
            match require_table(db, guard, name) {
                Ok(m) => {
                    metas.insert(name.to_string(), m);
                }
                Err(r) => return *r,
            }
        }
    }

    if let Err(e) = begin_rr_txn(db, guard) {
        return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
    }
    let now = now_epoch_secs();
    let mut responses: Vec<JsonValue> = Vec::with_capacity(items.len());
    for entry in items {
        let Some(get_spec) = entry.get("Get") else { continue };
        let tname = get_spec.get("TableName").and_then(JsonValue::as_str).unwrap_or("");
        let Some(meta) = metas.get(tname) else { continue };
        let Some(key_obj) = get_spec.get("Key").and_then(JsonValue::as_object) else {
            let _ = run_as_role(guard.catalog_role(), || db.rollback_transaction_for_session(guard.session_id()));
            return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "Get.Key is required");
        };
        let (ddb_key, _, _) = match extract_key_pair(meta, key_obj) {
            Ok(k) => k,
            Err(e) => {
                let _ = run_as_role(guard.catalog_role(), || db.rollback_transaction_for_session(guard.session_id()));
                return from_expr_err(e);
            }
        };
        match load_item_by_key(db, guard, meta, &ddb_key) {
            Ok(Some((it, ttl))) if !is_expired(meta, &it, ttl, now) => {
                let names = parse_string_map(get_spec.get("ExpressionAttributeNames"));
                let projected = match apply_projection(&it, get_spec.get("ProjectionExpression").and_then(JsonValue::as_str), &names) {
                    Ok(p) => p,
                    Err(e) => {
                        let _ = run_as_role(guard.catalog_role(), || db.rollback_transaction_for_session(guard.session_id()));
                        return from_expr_err(e);
                    }
                };
                responses.push(json!({ "Item": projected }));
            }
            Ok(_) => responses.push(json!({})),
            Err(e) => {
                let _ = run_as_role(guard.catalog_role(), || db.rollback_transaction_for_session(guard.session_id()));
                return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e);
            }
        }
    }
    let _ = run_as_role(guard.catalog_role(), || db.commit_transaction_for_session(guard.session_id()));
    ddb_ok(json!({ "Responses": responses }))
}

// ── TTL handlers ─────────────────────────────────────────────────────────────

fn handle_update_ttl(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(table_name) = body.get("TableName").and_then(JsonValue::as_str) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TableName is required");
    };
    let Some(spec) = body.get("TimeToLiveSpecification") else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TimeToLiveSpecification is required");
    };
    let enabled = spec.get("Enabled").and_then(JsonValue::as_bool).unwrap_or(false);
    let attr_name = spec.get("AttributeName").and_then(JsonValue::as_str).map(ToOwned::to_owned);
    if enabled && attr_name.as_deref().is_none_or(str::is_empty) {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "AttributeName is required when enabling TTL");
    }
    let mut meta = match require_table(db, guard, table_name) {
        Ok(m) => m,
        Err(r) => return *r,
    };
    meta.ttl_enabled = enabled;
    meta.ttl_attr = attr_name.clone();

    if let Err(e) = run_as_role(guard.catalog_role(), || {
        db.with_request_branch_scope(guard.branch(), || {
            crate::privileges::gate::check_relation_owner(&db.storage, &meta.sql_table_name)
        })
    }) {
        return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
    }

    let upd_sql = format!("UPDATE {META_TABLE} SET ttl_attr = $1, ttl_enabled = $2 WHERE table_name = $3");
    if let Err(e) = run_server_meta(db, guard.branch(), || {
        db.execute_params(
            &upd_sql,
            &[
                attr_name.clone().map_or(Value::Null, Value::String),
                Value::Boolean(enabled),
                Value::String(table_name.to_string()),
            ],
        )
    }) {
        return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e.to_string());
    }
    let res = run_as_role(guard.catalog_role(), || -> Result<(), String> {
        // Backfill _ttl_epoch on existing rows so SQL queries can inspect/filter TTL too.
        let q_table = quote_sql_ident(&meta.sql_table_name).map_err(|e| e.message)?;
        let rows = load_all_items(db, guard, &meta)?;
        let row_upd = format!("UPDATE {q_table} SET _ttl_epoch = $1 WHERE _ddb_key = $2");
        for (rk, it, _) in rows {
            let ttl_val = extract_ttl_epoch(&meta, &it).map_or(Value::Null, Value::Int8);
            db.execute_params_for_session(guard.session_id(), &row_upd, &[ttl_val, Value::String(rk)])
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    });
    if let Err(e) = res {
        return ddb_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError", e);
    }
    let mut out = json!({ "Enabled": enabled });
    if let (Some(a), Some(obj)) = (attr_name, out.as_object_mut()) {
        obj.insert("AttributeName".to_string(), JsonValue::String(a));
    }
    ddb_ok(json!({ "TimeToLiveSpecification": out }))
}

fn handle_describe_ttl(db: &EmbeddedDatabase, guard: &ProtocolSessionGuard, body: &JsonValue) -> Response {
    let Some(table_name) = body.get("TableName").and_then(JsonValue::as_str) else {
        return ddb_err(StatusCode::BAD_REQUEST, "ValidationException", "TableName is required");
    };
    let meta = match require_table(db, guard, table_name) {
        Ok(m) => m,
        Err(r) => return *r,
    };
    let status = if meta.ttl_enabled { "ENABLED" } else { "DISABLED" };
    let mut desc = json!({ "TimeToLiveStatus": status });
    if let (Some(a), Some(obj)) = (meta.ttl_attr, desc.as_object_mut()) {
        obj.insert("AttributeName".to_string(), JsonValue::String(a));
    }
    ddb_ok(json!({ "TimeToLiveDescription": desc }))
}
