//! Set-Returning Functions (SRFs), `WITH ORDINALITY` column-alias encoding,
//! user routine argument resolution (named `=>` / `:=`, defaults, `VARIADIC`),
//! and MySQL `SHOW CREATE {PROCEDURE|FUNCTION}` / `SHOW {PROCEDURE|FUNCTION} STATUS`
//! / `information_schema.routines` table-function producers.

use std::sync::Arc;

use sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArgOperator};

use super::meta::{unpack_body, RoutineMeta, RoutineReturnShape};
use crate::sql::dict::DictContext;
use crate::sql::executor::Executor;
use crate::sql::functions::{FunctionRegistry, StoredFunction, StoredProcedure};
use crate::sql::logical_plan::{FunctionParam, LogicalExpr, ParamMode};
use crate::sql::{udf_bridge, Evaluator};
use crate::storage::StorageEngine;
use crate::{Column, DataType, Error, Result, Schema, Tuple, Value};

/// Marker suffix appended to `LogicalPlan::TableFunction::column_alias` when
/// `WITH ORDINALITY` is requested. Kept inside `column_alias` so `LogicalPlan`
/// keeps its exact bincode discriminant order and `privileges/gate` sees an
/// untouched `function_name`.
const ORDINALITY_SUFFIX: &str = "\x1fordinality";

/// Marker prefix inside `column_alias` carrying typed column definitions
/// (`AS alias(col1 type1, col2 type2)`) for `RETURNS [SETOF] RECORD`.
const COLDEFS_PREFIX: &str = "\x1fcoldefs\x1f";

/// Decoded `TableFunction::column_alias` payload.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedColumnAlias {
    /// Single-column alias when present (`AS f(x)`).
    pub single_alias: Option<String>,
    /// Typed column definitions (`AS f(a INT, b TEXT)`).
    pub typed_cols: Vec<(String, DataType)>,
    /// Whether `WITH ORDINALITY` was written on the table factor.
    pub with_ordinality: bool,
}

/// Encode single-column alias, optional typed column definitions, and `WITH ORDINALITY`
/// into the `Option<String>` slot on `LogicalPlan::TableFunction`.
pub fn encode_column_alias(
    single_alias: Option<String>,
    typed_cols: &[(String, DataType)],
    with_ordinality: bool,
) -> Option<String> {
    if single_alias.is_none() && typed_cols.is_empty() && !with_ordinality {
        return None;
    }
    let mut base = if !typed_cols.is_empty() {
        let mut s = String::from(COLDEFS_PREFIX);
        for (idx, (name, dt)) in typed_cols.iter().enumerate() {
            if idx > 0 {
                s.push('\x1e');
            }
            if let Ok(json) = serde_json::to_string(&(name, dt)) {
                s.push_str(&json);
            }
        }
        s
    } else {
        single_alias.unwrap_or_default()
    };
    if with_ordinality {
        base.push_str(ORDINALITY_SUFFIX);
    }
    Some(base)
}

/// Decode `LogicalPlan::TableFunction::column_alias` back into its components.
pub fn decode_column_alias(encoded: &Option<String>) -> DecodedColumnAlias {
    let Some(raw) = encoded.as_deref() else {
        return DecodedColumnAlias::default();
    };
    let (body, with_ordinality) = match raw.strip_suffix(ORDINALITY_SUFFIX) {
        Some(prefix) => (prefix, true),
        None => (raw, false),
    };
    if let Some(defs_raw) = body.strip_prefix(COLDEFS_PREFIX) {
        let mut typed_cols = Vec::new();
        for item in defs_raw.split('\x1e') {
            if item.is_empty() {
                continue;
            }
            if let Ok(pair) = serde_json::from_str::<(String, DataType)>(item) {
                typed_cols.push(pair);
            }
        }
        return DecodedColumnAlias {
            single_alias: None,
            typed_cols,
            with_ordinality,
        };
    }
    DecodedColumnAlias {
        single_alias: (!body.is_empty()).then(|| body.to_string()),
        typed_cols: Vec::new(),
        with_ordinality,
    }
}

/// Append the `ordinality BIGINT` column to `schema`.
pub fn append_ordinality_column(schema: &mut Schema, src_table: &str) {
    schema
        .columns
        .push(Column::new("ordinality", DataType::Int8).with_source_table(src_table));
}

/// Append `1..=N` `Value::Int8` ordinality values to materialized rows.
pub fn append_ordinality_values(rows: Vec<Tuple>) -> Vec<Tuple> {
    rows.into_iter()
        .enumerate()
        .map(|(idx, mut row)| {
            let ord = i64::try_from(idx.saturating_add(1)).unwrap_or(i64::MAX);
            row.values.push(Value::Int8(ord));
            row
        })
        .collect()
}

/// Internal table functions backing MySQL `SHOW` routine commands and `information_schema.routines`.
pub fn is_show_routine_table_function(name: &str) -> bool {
    matches!(
        name,
        "hdb_show_create_procedure"
            | "hdb_show_create_function"
            | "hdb_show_procedure_status"
            | "hdb_show_function_status"
            | "hdb_info_schema_routines"
    )
}

/// Schema of one of the internal routine-introspection table functions.
pub fn show_routine_schema(name: &str, alias: Option<&str>) -> Option<Schema> {
    let src = alias.unwrap_or(name);
    let cols: Vec<(&str, DataType)> = match name {
        "hdb_show_create_procedure" => vec![
            ("Procedure", DataType::Text),
            ("sql_mode", DataType::Text),
            ("Create Procedure", DataType::Text),
            ("character_set_client", DataType::Text),
            ("collation_connection", DataType::Text),
            ("Database Collation", DataType::Text),
        ],
        "hdb_show_create_function" => vec![
            ("Function", DataType::Text),
            ("sql_mode", DataType::Text),
            ("Create Function", DataType::Text),
            ("character_set_client", DataType::Text),
            ("collation_connection", DataType::Text),
            ("Database Collation", DataType::Text),
        ],
        "hdb_show_procedure_status" | "hdb_show_function_status" => vec![
            ("Db", DataType::Text),
            ("Name", DataType::Text),
            ("Type", DataType::Text),
            ("Definer", DataType::Text),
            ("Modified", DataType::Text),
            ("Created", DataType::Text),
            ("Security_type", DataType::Text),
            ("Comment", DataType::Text),
            ("character_set_client", DataType::Text),
            ("collation_connection", DataType::Text),
            ("Database Collation", DataType::Text),
        ],
        "hdb_info_schema_routines" => vec![
            ("specific_catalog", DataType::Text),
            ("specific_schema", DataType::Text),
            ("specific_name", DataType::Text),
            ("routine_catalog", DataType::Text),
            ("routine_schema", DataType::Text),
            ("routine_name", DataType::Text),
            ("routine_type", DataType::Text),
            ("data_type", DataType::Text),
            ("routine_body", DataType::Text),
            ("routine_definition", DataType::Text),
            ("external_language", DataType::Text),
            ("parameter_style", DataType::Text),
            ("is_deterministic", DataType::Text),
            ("sql_data_access", DataType::Text),
            ("security_type", DataType::Text),
            ("definer", DataType::Text),
            ("routine_comment", DataType::Text),
            ("created", DataType::Timestamp),
            ("last_altered", DataType::Timestamp),
        ],
        _ => return None,
    };
    Some(Schema {
        columns: cols
            .into_iter()
            .map(|(col_name, dt)| Column::new(col_name, dt).with_source_table(src))
            .collect(),
    })
}

/// Execute one of the internal routine-introspection table functions.
pub fn execute_show_routine(
    storage: &StorageEngine,
    name: &str,
    args: &[LogicalExpr],
    params: &[Value],
) -> Result<Vec<Tuple>> {
    let ctx = DictContext::for_engine(storage);
    let fallback_bridge = udf_bridge::bridge_for_engine(storage);
    let registry: Option<&FunctionRegistry> = ctx
        .functions()
        .or_else(|| fallback_bridge.as_deref().map(|b| b.registry.as_ref()));

    let empty_schema = Arc::new(Schema { columns: vec![] });
    let eval = Evaluator::with_parameters(empty_schema, params.to_vec());

    match name {
        "hdb_show_create_procedure" => {
            let target = eval_single_text_arg(&eval, args, "SHOW CREATE PROCEDURE")?;
            let Some(reg) = registry else {
                return Err(Error::sql_state("42000", format!("PROCEDURE {target} does not exist")));
            };
            let Some((proc_def, meta)) = reg.get_procedure_with_meta(&target) else {
                return Err(Error::sql_state("42000", format!("PROCEDURE {target} does not exist")));
            };
            let create_sql = format_create_procedure(&proc_def, &meta);
            Ok(vec![Tuple::new(vec![
                Value::String(proc_def.name),
                Value::String("ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES".to_string()),
                Value::String(create_sql),
                Value::String("utf8mb4".to_string()),
                Value::String("utf8mb4_0900_ai_ci".to_string()),
                Value::String("utf8mb4_0900_ai_ci".to_string()),
            ])])
        }
        "hdb_show_create_function" => {
            let target = eval_single_text_arg(&eval, args, "SHOW CREATE FUNCTION")?;
            let Some(reg) = registry else {
                return Err(Error::sql_state("42000", format!("FUNCTION {target} does not exist")));
            };
            let Some((func_def, meta)) = reg.get_function_with_meta(&target) else {
                return Err(Error::sql_state("42000", format!("FUNCTION {target} does not exist")));
            };
            let create_sql = format_create_function(&func_def, &meta);
            Ok(vec![Tuple::new(vec![
                Value::String(func_def.name),
                Value::String("ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES".to_string()),
                Value::String(create_sql),
                Value::String("utf8mb4".to_string()),
                Value::String("utf8mb4_0900_ai_ci".to_string()),
                Value::String("utf8mb4_0900_ai_ci".to_string()),
            ])])
        }
        "hdb_show_procedure_status" => {
            let Some(reg) = registry else {
                return Ok(Vec::new());
            };
            let owners = crate::privileges::catalog::snapshot(storage)?;
            let mut names = reg.list_procedures();
            names.sort();
            let mut rows = Vec::with_capacity(names.len());
            for proc_name in names {
                if let Some((proc_def, meta)) = reg.get_procedure_with_meta(&proc_name) {
                    let owner = owners
                        .owner_of(
                            crate::privileges::catalog::FUNCTION,
                            &crate::privileges::gate::routine_key(&proc_def.name),
                        )
                        .to_string();
                    rows.push(status_row(
                        &proc_def.name,
                        "PROCEDURE",
                        proc_def.created_at,
                        &owner,
                        &meta,
                    ));
                }
            }
            Ok(rows)
        }
        "hdb_show_function_status" => {
            let Some(reg) = registry else {
                return Ok(Vec::new());
            };
            let owners = crate::privileges::catalog::snapshot(storage)?;
            let mut names = reg.list_functions();
            names.sort();
            let mut rows = Vec::with_capacity(names.len());
            for fn_name in names {
                if let Some((func_def, meta)) = reg.get_function_with_meta(&fn_name) {
                    let owner = owners
                        .owner_of(
                            crate::privileges::catalog::FUNCTION,
                            &crate::privileges::gate::routine_key(&func_def.name),
                        )
                        .to_string();
                    rows.push(status_row(
                        &func_def.name,
                        "FUNCTION",
                        func_def.created_at,
                        &owner,
                        &meta,
                    ));
                }
            }
            Ok(rows)
        }
        "hdb_info_schema_routines" => {
            let Some(reg) = registry else {
                return Ok(Vec::new());
            };
            let owners = crate::privileges::catalog::snapshot(storage)?;
            let mut rows = Vec::new();
            let mut fn_names = reg.list_functions();
            fn_names.sort();
            for fn_name in fn_names {
                if let Some((func_def, meta)) = reg.get_function_with_meta(&fn_name) {
                    let owner = owners
                        .owner_of(
                            crate::privileges::catalog::FUNCTION,
                            &crate::privileges::gate::routine_key(&func_def.name),
                        )
                        .to_string();
                    rows.push(info_schema_routine_row(
                        &func_def.name,
                        "FUNCTION",
                        func_def.return_type.as_ref().map(ToString::to_string),
                        &func_def.language,
                        func_def.volatility.as_deref(),
                        &func_def.body,
                        func_def.created_at,
                        &owner,
                        &meta,
                    ));
                }
            }
            let mut proc_names = reg.list_procedures();
            proc_names.sort();
            for proc_name in proc_names {
                if let Some((proc_def, meta)) = reg.get_procedure_with_meta(&proc_name) {
                    let owner = owners
                        .owner_of(
                            crate::privileges::catalog::FUNCTION,
                            &crate::privileges::gate::routine_key(&proc_def.name),
                        )
                        .to_string();
                    rows.push(info_schema_routine_row(
                        &proc_def.name,
                        "PROCEDURE",
                        None,
                        &proc_def.language,
                        None,
                        &proc_def.body,
                        proc_def.created_at,
                        &owner,
                        &meta,
                    ));
                }
            }
            Ok(rows)
        }
        _ => Err(Error::query_execution(format!("Unknown table function: {name}"))),
    }
}

fn eval_single_text_arg(eval: &Evaluator, args: &[LogicalExpr], ctx_label: &str) -> Result<String> {
    let expr = args
        .first()
        .ok_or_else(|| Error::query_execution(format!("{ctx_label} requires a routine name")))?;
    let val = eval.evaluate(expr, &Tuple::new(vec![]))?;
    match val {
        Value::String(s) => Ok(s),
        other => Ok(other.to_string()),
    }
}

fn format_timestamp_str(created_at_ms: u64) -> String {
    i64::try_from(created_at_ms)
        .ok()
        .filter(|ms| *ms > 0)
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map_or_else(
            || "1970-01-01 00:00:00".to_string(),
            |dt| dt.format("%Y-%m-%d %H:%M:%S").to_string(),
        )
}

fn status_row(routine_name: &str, routine_type: &str, created_at_ms: u64, owner: &str, meta: &RoutineMeta) -> Tuple {
    let definer = meta
        .mysql
        .as_ref()
        .map(|m| m.definer.clone())
        .filter(|d| !d.is_empty())
        .unwrap_or_else(|| {
            if owner.contains('@') {
                owner.to_string()
            } else {
                format!("{owner}@localhost")
            }
        });
    let comment = meta.mysql.as_ref().map(|m| m.comment.clone()).unwrap_or_default();
    let sec_type = if meta.security_definer { "DEFINER" } else { "INVOKER" };
    let ts = format_timestamp_str(created_at_ms);
    Tuple::new(vec![
        Value::String("public".to_string()),
        Value::String(routine_name.to_string()),
        Value::String(routine_type.to_string()),
        Value::String(definer),
        Value::String(ts.clone()),
        Value::String(ts),
        Value::String(sec_type.to_string()),
        Value::String(comment),
        Value::String("utf8mb4".to_string()),
        Value::String("utf8mb4_0900_ai_ci".to_string()),
        Value::String("utf8mb4_0900_ai_ci".to_string()),
    ])
}

#[allow(clippy::too_many_arguments)]
fn info_schema_routine_row(
    routine_name: &str,
    routine_type: &str,
    return_type: Option<String>,
    language: &str,
    volatility: Option<&str>,
    raw_stored_body: &str,
    created_at_ms: u64,
    owner: &str,
    meta: &RoutineMeta,
) -> Tuple {
    let (clean_body, _) = unpack_body(raw_stored_body);
    let (definition, ext_lang, is_det, data_access, definer, comment) = if let Some(my) = meta.mysql.as_ref() {
        let def_body = if my.raw_body.is_empty() {
            clean_body.to_string()
        } else {
            my.raw_body.clone()
        };
        (
            def_body,
            "MYSQL".to_string(),
            if my.deterministic { "YES" } else { "NO" }.to_string(),
            my.sql_data_access.clone(),
            my.definer.clone(),
            my.comment.clone(),
        )
    } else {
        let det = matches!(volatility, Some(v) if v.eq_ignore_ascii_case("IMMUTABLE"));
        (
            clean_body.to_string(),
            language.to_ascii_uppercase(),
            if det { "YES" } else { "NO" }.to_string(),
            "CONTAINS SQL".to_string(),
            owner.to_string(),
            String::new(),
        )
    };
    let sec_type = if meta.security_definer { "DEFINER" } else { "INVOKER" };
    let ts_val = i64::try_from(created_at_ms)
        .ok()
        .filter(|ms| *ms > 0)
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map_or(Value::Null, Value::Timestamp);

    Tuple::new(vec![
        Value::String("heliosdb".to_string()),
        Value::String("public".to_string()),
        Value::String(routine_name.to_string()),
        Value::String("heliosdb".to_string()),
        Value::String("public".to_string()),
        Value::String(routine_name.to_string()),
        Value::String(routine_type.to_string()),
        return_type.map_or(Value::Null, Value::String),
        Value::String("SQL".to_string()),
        Value::String(definition),
        Value::String(ext_lang),
        Value::String("SQL".to_string()),
        Value::String(is_det),
        Value::String(data_access),
        Value::String(sec_type.to_string()),
        Value::String(definer),
        Value::String(comment),
        ts_val.clone(),
        ts_val,
    ])
}

fn format_mysql_params(params: &[FunctionParam], include_mode: bool) -> String {
    params
        .iter()
        .map(|p| {
            let mode_prefix = if include_mode {
                match p.mode {
                    ParamMode::In => "IN ",
                    ParamMode::Out => "OUT ",
                    ParamMode::InOut => "INOUT ",
                }
            } else {
                ""
            };
            format!("{mode_prefix}`{}` {}", p.name, p.data_type)
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn format_create_procedure(proc_def: &StoredProcedure, meta: &RoutineMeta) -> String {
    if let Some(my) = meta.mysql.as_ref() {
        if !my.create_sql.is_empty() {
            return my.create_sql.clone();
        }
    }
    let (clean_body, _) = unpack_body(&proc_def.body);
    let params = format_mysql_params(&proc_def.params, true);
    format!(
        "CREATE DEFINER=`root`@`localhost` PROCEDURE `{}`({}) {}",
        proc_def.name, params, clean_body
    )
}

fn format_create_function(func_def: &StoredFunction, meta: &RoutineMeta) -> String {
    if let Some(my) = meta.mysql.as_ref() {
        if !my.create_sql.is_empty() {
            return my.create_sql.clone();
        }
    }
    let (clean_body, _) = unpack_body(&func_def.body);
    let params = format_mysql_params(&func_def.params, false);
    let ret = func_def
        .return_type
        .as_ref()
        .map_or_else(|| "TEXT".to_string(), ToString::to_string);
    format!(
        "CREATE DEFINER=`root`@`localhost` FUNCTION `{}`({}) RETURNS {} {}",
        func_def.name, params, ret, clean_body
    )
}

/// Whether `func_name` resolves to a user-defined function in the active engine's registry.
pub fn is_user_table_function(func_name: &str) -> bool {
    lookup_user_function(func_name).is_some()
}

/// Declared scalar return type for a user-defined scalar function in the active engine,
/// disambiguating overloads when `arg_types` are known.
pub fn user_scalar_function_return_type_for_args(func_name: &str, arg_types: &[Option<DataType>]) -> Option<DataType> {
    let key = crate::sql::functions::canonical_routine_key(func_name);
    let resolved = if let Ok(Some(bridge)) = udf_bridge::resolve_owned(&key) {
        bridge.registry.resolve_function_for_arg_types(&key, arg_types)
    } else if let Some(engine) = crate::sql::sequences::current_engine() {
        DictContext::for_engine(&engine)
            .functions()
            .and_then(|reg| reg.resolve_function_for_arg_types(&key, arg_types))
    } else {
        None
    };
    let (func, meta) = resolved?;
    if matches!(meta.return_shape, RoutineReturnShape::Scalar) {
        func.return_type
    } else {
        None
    }
}

/// Declared scalar return type for a user-defined scalar function in the active engine.
pub fn user_scalar_function_return_type(func_name: &str) -> Option<DataType> {
    user_scalar_function_return_type_for_args(func_name, &[])
}

/// Declared positional `IN` / `INOUT` parameter types for a user-defined function.
pub fn user_function_in_param_types(func_name: &str) -> Option<Vec<DataType>> {
    let (func, _) = lookup_user_function(func_name)?;
    let types: Vec<DataType> = func
        .params
        .iter()
        .filter(|p| !matches!(p.mode, ParamMode::Out))
        .map(|p| p.data_type.clone())
        .collect();
    Some(types)
}

/// Look up `(StoredFunction, RoutineMeta)` for `func_name` in the active engine.
pub fn lookup_user_function(func_name: &str) -> Option<(StoredFunction, RoutineMeta)> {
    let key = crate::sql::functions::canonical_routine_key(func_name);
    if let Ok(Some(bridge)) = udf_bridge::resolve_owned(&key) {
        return bridge.registry.get_function_with_meta(&key);
    }
    if let Some(engine) = crate::sql::sequences::current_engine() {
        let ctx = DictContext::for_engine(&engine);
        if let Some(reg) = ctx.functions() {
            return reg.get_function_with_meta(&key);
        }
    }
    None
}

/// Look up `(StoredProcedure, RoutineMeta)` for `proc_name` in the active engine.
pub fn lookup_user_procedure(proc_name: &str) -> Option<(StoredProcedure, RoutineMeta)> {
    let key = crate::sql::functions::canonical_routine_key(proc_name);
    if let Some(engine) = crate::sql::sequences::current_engine() {
        let ctx = DictContext::for_engine(&engine);
        if let Some(reg) = ctx.functions() {
            return reg.get_procedure_with_meta(&key);
        }
        if let Some(bridge) = udf_bridge::bridge_for_engine(&engine) {
            return bridge.registry.get_procedure_with_meta(&key);
        }
    }
    None
}

/// Output `Schema` of a `CALL` statement: the procedure's `OUT` and `INOUT` parameters,
/// or an empty schema when the procedure declares none.
pub fn procedure_out_schema(proc_name: &str) -> Schema {
    let Some((proc_def, _)) = lookup_user_procedure(proc_name) else {
        return Schema { columns: vec![] };
    };
    let columns = proc_def
        .params
        .iter()
        .filter(|p| matches!(p.mode, ParamMode::Out | ParamMode::InOut))
        .enumerate()
        .map(|(i, p)| {
            let col_name = if p.name.is_empty() {
                format!("column{}", i + 1)
            } else {
                p.name.clone()
            };
            Column::new(col_name, p.data_type.clone())
        })
        .collect();
    Schema { columns }
}

fn strip_public_prefix(name: &str) -> &str {
    match name.split_once('.') {
        Some((schema, rest)) if schema.eq_ignore_ascii_case("public") && !rest.is_empty() => rest,
        _ => name,
    }
}

/// Compute the output columns `(name, DataType)` of a user function when queried in `FROM`.
pub fn resolve_srf_columns(
    func: &StoredFunction,
    meta: &RoutineMeta,
    decoded_alias: &DecodedColumnAlias,
) -> Result<Vec<(String, DataType)>> {
    if !decoded_alias.typed_cols.is_empty() {
        return Ok(decoded_alias.typed_cols.clone());
    }
    let default_col_name = || -> String {
        let base = crate::sql::functions::routine_key_base(&func.name);
        base.rsplit('.').next().unwrap_or(base).to_string()
    };
    let cols = match &meta.return_shape {
        RoutineReturnShape::Table(cols) | RoutineReturnShape::CompositeOut(cols) => cols.clone(),
        RoutineReturnShape::SetOfScalar(dt) => {
            let col_name = decoded_alias.single_alias.clone().unwrap_or_else(default_col_name);
            vec![(col_name, dt.clone())]
        }
        RoutineReturnShape::SetOfTable(tbl_name) => {
            let engine = crate::sql::sequences::current_engine().ok_or_else(|| {
                Error::query_execution(format!(
                    "Cannot resolve table type '{tbl_name}' for function '{}'",
                    func.name
                ))
            })?;
            resolve_composite_or_relation_columns(&engine, tbl_name)
                .ok_or_else(|| Error::sql_state("42P01", format!("relation \"{tbl_name}\" does not exist")))?
        }
        RoutineReturnShape::CompositeType(tbl_name) => {
            if let Some(resolved) = crate::sql::sequences::current_engine()
                .and_then(|engine| resolve_composite_or_relation_columns(&engine, tbl_name))
            {
                resolved
            } else {
                let dt = func.return_type.clone().unwrap_or(DataType::Text);
                let col_name = decoded_alias.single_alias.clone().unwrap_or_else(default_col_name);
                vec![(col_name, dt)]
            }
        }
        RoutineReturnShape::SetOfRecord => {
            let out_cols: Vec<(String, DataType)> = func
                .params
                .iter()
                .filter(|p| matches!(p.mode, ParamMode::Out | ParamMode::InOut))
                .map(|p| {
                    let nm = if p.name.is_empty() {
                        default_col_name()
                    } else {
                        p.name.clone()
                    };
                    (nm, p.data_type.clone())
                })
                .collect();
            if out_cols.is_empty() {
                return Err(Error::sql_state(
                    "42601",
                    format!(
                        "a column definition list is required for functions returning \"record\" ('{}')",
                        func.name
                    ),
                ));
            }
            out_cols
        }
        RoutineReturnShape::Scalar | RoutineReturnShape::RefCursor => {
            let dt = func.return_type.clone().unwrap_or(DataType::Text);
            let col_name = decoded_alias.single_alias.clone().unwrap_or_else(default_col_name);
            vec![(col_name, dt)]
        }
        RoutineReturnShape::Void => {
            let col_name = decoded_alias.single_alias.clone().unwrap_or_else(default_col_name);
            vec![(col_name, DataType::Text)]
        }
    };

    // Apply single-column alias override when the function returns 1 column.
    if cols.len() == 1 {
        if let Some(single) = &decoded_alias.single_alias {
            if let Some((_, dt)) = cols.first() {
                return Ok(vec![(single.clone(), dt.clone())]);
            }
        }
    }
    Ok(cols)
}

/// Build the `Schema` for a user function referenced in `LogicalPlan::TableFunction::schema()`.
pub fn user_table_function_schema(
    func_name: &str,
    alias: Option<&str>,
    decoded_alias: &DecodedColumnAlias,
) -> Option<Schema> {
    let (func, meta) = lookup_user_function(func_name)?;
    let cols = if !decoded_alias.typed_cols.is_empty() {
        decoded_alias.typed_cols.clone()
    } else {
        match resolve_srf_columns(&func, &meta, decoded_alias) {
            Ok(c) => c,
            Err(_) => {
                // Schema-computation fallback when a record SRF lacks a column definition list:
                // execution surfaces the exact 42601 error cleanly.
                vec![(func.name.clone(), DataType::Text)]
            }
        }
    };
    let src = alias.unwrap_or(func_name);
    let mut schema = Schema {
        columns: cols
            .into_iter()
            .map(|(c_name, dt)| Column::new(c_name, dt).with_source_table(src))
            .collect(),
    };
    if decoded_alias.with_ordinality {
        append_ordinality_column(&mut schema, src);
    }
    Some(schema)
}

/// Resolve positional, named (`=>` / `:=`), defaulted, and `VARIADIC` arguments for a
/// user-defined routine call (`SELECT fn(...)`, `FROM fn(...)`, or `CALL proc(...)`).
pub fn resolve_routine_call_args<F>(
    routine_name: &str,
    params: &[FunctionParam],
    raw_args: &[FunctionArg],
    mut lower_expr: F,
) -> Result<Vec<LogicalExpr>>
where
    F: FnMut(&Expr) -> Result<LogicalExpr>,
{
    let in_params: Vec<&FunctionParam> = params.iter().filter(|p| p.mode != ParamMode::Out).collect();

    let has_named = raw_args.iter().any(|arg| !matches!(arg, FunctionArg::Unnamed(_)));

    // Check if the final input parameter is `ARRAY` (candidate for `VARIADIC` packing when
    // extra positional arguments are supplied).
    let variadic_elem = in_params.last().and_then(|last| match &last.data_type {
        DataType::Array(inner) => Some((**inner).clone()),
        _ => None,
    });

    if !has_named {
        let mut lowered = Vec::with_capacity(raw_args.len());
        for arg in raw_args {
            lowered.push(lower_unnamed_fn_arg(routine_name, arg, &mut lower_expr)?);
        }
        let has_variadic = variadic_elem.is_some();
        if has_variadic && !in_params.is_empty() && lowered.len() >= in_params.len() {
            let prefix_len = in_params.len().saturating_sub(1);
            if lowered.len() > in_params.len() {
                let tail = lowered.split_off(prefix_len);
                lowered.push(pack_array_expr(tail));
                return Ok(lowered);
            }
            if let Some(last_arg) = lowered.last() {
                if is_obviously_scalar_for_variadic(last_arg) {
                    let tail = lowered.split_off(prefix_len);
                    lowered.push(pack_array_expr(tail));
                    return Ok(lowered);
                }
            }
        }
        if has_variadic
            && !in_params.is_empty()
            && lowered.len() == in_params.len().saturating_sub(1)
            && in_params.last().is_some_and(|p| p.default.is_none())
        {
            // Zero variadic trailing arguments -> empty array `ARRAY[]`.
            lowered.push(LogicalExpr::Literal(Value::Array(Vec::new())));
            return Ok(lowered);
        }
        return Ok(lowered);
    }

    let mut slots: Vec<Option<LogicalExpr>> = vec![None; in_params.len()];
    let mut seen_named = false;
    let mut pos_idx = 0usize;

    for arg in raw_args {
        match arg {
            FunctionArg::Unnamed(arg_expr) => {
                if seen_named {
                    return Err(Error::sql_state(
                        "42601",
                        format!("{routine_name}(): positional argument cannot follow named argument"),
                    ));
                }
                if pos_idx >= in_params.len() {
                    return Err(Error::sql_state(
                        "42883",
                        format!("{routine_name}() accepts at most {} arguments", in_params.len()),
                    ));
                }
                let expr = lower_fn_arg_expr(routine_name, arg_expr, &mut lower_expr)?;
                if let Some(slot) = slots.get_mut(pos_idx) {
                    *slot = Some(expr);
                }
                pos_idx += 1;
            }
            FunctionArg::Named {
                name,
                arg: arg_expr,
                operator,
            } => {
                seen_named = true;
                validate_named_op(routine_name, operator)?;
                let target_name = name.value.as_str();
                let idx = find_param_slot(routine_name, &in_params, target_name)?;
                if slots.get(idx).is_some_and(Option::is_some) {
                    return Err(Error::sql_state(
                        "42601",
                        format!("{routine_name}(): argument \"{target_name}\" specified more than once"),
                    ));
                }
                let expr = lower_fn_arg_expr(routine_name, arg_expr, &mut lower_expr)?;
                if let Some(slot) = slots.get_mut(idx) {
                    *slot = Some(expr);
                }
            }
            FunctionArg::ExprNamed {
                name,
                arg: arg_expr,
                operator,
            } => {
                seen_named = true;
                validate_named_op(routine_name, operator)?;
                let target_name = match name {
                    Expr::Identifier(ident) => ident.value.as_str(),
                    other => {
                        return Err(Error::sql_state(
                            "42601",
                            format!("{routine_name}(): invalid named argument '{other}'"),
                        ));
                    }
                };
                let idx = find_param_slot(routine_name, &in_params, target_name)?;
                if slots.get(idx).is_some_and(Option::is_some) {
                    return Err(Error::sql_state(
                        "42601",
                        format!("{routine_name}(): argument \"{target_name}\" specified more than once"),
                    ));
                }
                let expr = lower_fn_arg_expr(routine_name, arg_expr, &mut lower_expr)?;
                if let Some(slot) = slots.get_mut(idx) {
                    *slot = Some(expr);
                }
            }
        }
    }

    let mut resolved = Vec::with_capacity(in_params.len());
    for (idx, param) in in_params.iter().enumerate() {
        if let Some(Some(expr)) = slots.get(idx) {
            resolved.push(expr.clone());
        } else if let Some(default_expr) = &param.default {
            resolved.push(default_expr.clone());
        } else {
            return Err(Error::sql_state(
                "42883",
                format!("function {routine_name}() missing required argument \"{}\"", param.name),
            ));
        }
    }
    Ok(resolved)
}

fn pack_array_expr(elems: Vec<LogicalExpr>) -> LogicalExpr {
    elems
        .into_iter()
        .fold(LogicalExpr::Literal(Value::Array(Vec::new())), |acc, item| {
            LogicalExpr::ScalarFunction {
                fun: "array_append".to_string(),
                args: vec![acc, item],
            }
        })
}

fn is_obviously_scalar_for_variadic(expr: &LogicalExpr) -> bool {
    matches!(
        expr,
        LogicalExpr::Literal(
            Value::Int2(_)
                | Value::Int4(_)
                | Value::Int8(_)
                | Value::Float4(_)
                | Value::Float8(_)
                | Value::Numeric(_)
                | Value::Boolean(_)
                | Value::String(_)
        )
    )
}

fn validate_named_op(routine_name: &str, op: &FunctionArgOperator) -> Result<()> {
    match op {
        FunctionArgOperator::RightArrow | FunctionArgOperator::Assignment => Ok(()),
        other => Err(Error::sql_state(
            "42601",
            format!("{routine_name}(): unsupported named-argument operator '{other}'"),
        )),
    }
}

fn find_param_slot(routine_name: &str, in_params: &[&FunctionParam], param_name: &str) -> Result<usize> {
    in_params
        .iter()
        .position(|p| p.name.eq_ignore_ascii_case(param_name))
        .ok_or_else(|| {
            Error::sql_state(
                "42883",
                format!("{routine_name}() has no parameter named \"{param_name}\""),
            )
        })
}

fn lower_unnamed_fn_arg<F>(routine_name: &str, arg: &FunctionArg, lower_expr: &mut F) -> Result<LogicalExpr>
where
    F: FnMut(&Expr) -> Result<LogicalExpr>,
{
    match arg {
        FunctionArg::Unnamed(arg_expr) => lower_fn_arg_expr(routine_name, arg_expr, lower_expr),
        _ => Err(Error::sql_state(
            "42601",
            format!("{routine_name}(): unexpected named argument"),
        )),
    }
}

fn lower_fn_arg_expr<F>(routine_name: &str, arg_expr: &FunctionArgExpr, lower_expr: &mut F) -> Result<LogicalExpr>
where
    F: FnMut(&Expr) -> Result<LogicalExpr>,
{
    match arg_expr {
        FunctionArgExpr::Expr(e) => lower_expr(e),
        FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_) => Err(Error::sql_state(
            "42601",
            format!("{routine_name}(): wildcard is not a valid argument"),
        )),
    }
}

/// Resolve columns of a table, composite `CREATE TYPE`, regular view, or materialized view
/// using exact, `search_path`-prefixed, and bare candidates.
pub(crate) fn resolve_composite_or_relation_columns(
    engine: &crate::storage::StorageEngine,
    raw_name: &str,
) -> Option<Vec<(String, DataType)>> {
    let norm = crate::sql::functions::canonical_routine_key(raw_name);
    let mut candidates = Vec::new();
    if norm.contains('.') {
        candidates.push(norm.clone());
        if let Some((_, bare)) = norm.rsplit_once('.') {
            candidates.push(bare.to_string());
        }
    } else {
        for s in crate::sql::functions::active_search_path_schemas() {
            if s == "public" || s == "pg_catalog" {
                candidates.push(norm.clone());
            } else {
                candidates.push(format!("{s}.{norm}"));
            }
        }
        if !candidates.contains(&norm) {
            candidates.push(norm.clone());
        }
    }
    // Also try suffix match across existing schemas if bare didn't hit active search_path.
    let catalog = engine.catalog();
    for cand in &candidates {
        if let Ok(tbl) = catalog.get_table_schema(cand) {
            return Some(
                tbl.columns
                    .iter()
                    .map(|c| (c.name.clone(), c.data_type.clone()))
                    .collect(),
            );
        }
    }
    for cand in &candidates {
        if let Ok(Some(ut)) = catalog.get_user_type(cand) {
            if let crate::storage::pg_objects::UserTypeKind::Composite { fields } = ut.kind {
                return Some(fields.into_iter().map(|f| (f.name, f.data_type)).collect());
            }
        }
    }
    for cand in &candidates {
        if let Ok(view) = engine.view_catalog().get_view(cand) {
            return Some(
                view.schema
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), c.data_type.clone()))
                    .collect(),
            );
        }
    }
    for cand in &candidates {
        if let Ok(mv) = engine.mv_catalog().get_view(cand) {
            return Some(
                mv.schema
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), c.data_type.clone()))
                    .collect(),
            );
        }
    }
    if !norm.contains('.') {
        let suffix = format!(".{norm}");
        if let Ok(uts) = catalog.list_user_types() {
            let mut found: Vec<_> = uts
                .into_iter()
                .filter(|u| u.name.eq_ignore_ascii_case(&norm) || u.name.to_ascii_lowercase().ends_with(&suffix))
                .filter_map(|u| match u.kind {
                    crate::storage::pg_objects::UserTypeKind::Composite { fields } => {
                        Some(fields.into_iter().map(|f| (f.name, f.data_type)).collect::<Vec<_>>())
                    }
                    _ => None,
                })
                .collect();
            if found.len() == 1 {
                return found.pop();
            }
        }
    }
    None
}

/// Execute a user-defined function as a `TableFunction` scan operator, returning
/// `(rows, schema)` with optional `WITH ORDINALITY` column appended.
pub fn execute_user_table_function(
    executor: &Executor<'_>,
    func_name: &str,
    args: &[LogicalExpr],
    alias: Option<&str>,
    decoded_alias: &DecodedColumnAlias,
) -> Result<(Vec<Tuple>, Schema)> {
    let bare = crate::sql::functions::canonical_routine_key(func_name);
    let bridge = udf_bridge::resolve_owned(&bare)?
        .ok_or_else(|| Error::sql_state("42883", format!("Unknown table function: {func_name}")))?;

    let empty_schema = Arc::new(Schema { columns: vec![] });
    let eval = Evaluator::with_parameters(empty_schema, executor.parameters().to_vec());
    let empty_tuple = Tuple::new(vec![]);
    let mut arg_values = Vec::with_capacity(args.len());
    for arg in args {
        arg_values.push(eval.evaluate(arg, &empty_tuple)?);
    }

    let (func, meta) = bridge
        .registry
        .resolve_function_for_args(&bare, &arg_values)?
        .ok_or_else(|| Error::sql_state("42883", format!("Function '{func_name}' does not exist")))?;

    let mut cols = resolve_srf_columns(&func, &meta, decoded_alias)?;
    if let Some(poly_dt) = crate::sql::functions::resolve_polymorphic_return_type(&meta, &func.params, &arg_values) {
        if cols.len() == 1 {
            if let Some(first_col) = cols.first_mut() {
                first_col.1 = poly_dt;
            }
        }
    }

    let is_composite_type = matches!(
        meta.return_shape,
        RoutineReturnShape::CompositeType(ref tbl)
            if cols.len() > 1
                || crate::sql::sequences::current_engine()
                    .is_some_and(|eng| resolve_composite_or_relation_columns(&eng, tbl).is_some())
    );
    let raw_rows = if meta.return_shape.is_set_returning()
        || matches!(meta.return_shape, RoutineReturnShape::CompositeOut(_))
        || is_composite_type
    {
        udf_bridge::call_set(&bridge, &bare, &arg_values, Some(&cols))?
    } else {
        let single = udf_bridge::call_scalar(&bridge, &bare, &arg_values)?;
        vec![vec![single]]
    };

    let mut tuples = Vec::with_capacity(raw_rows.len());
    for raw in raw_rows {
        let mut coerced = Vec::with_capacity(cols.len());
        for (col_idx, (_, col_dt)) in cols.iter().enumerate() {
            let val = raw.get(col_idx).cloned().unwrap_or(Value::Null);
            let cast_val = if matches!(val, Value::Null) {
                Value::Null
            } else {
                eval.cast_value(val, col_dt)?
            };
            coerced.push(cast_val);
        }
        tuples.push(Tuple::new(coerced));
    }

    let src = alias.unwrap_or(func_name);
    let mut schema = Schema {
        columns: cols
            .into_iter()
            .map(|(c_name, dt)| Column::new(c_name, dt).with_source_table(src))
            .collect(),
    };
    if decoded_alias.with_ordinality {
        append_ordinality_column(&mut schema, src);
        tuples = append_ordinality_values(tuples);
    }
    Ok((tuples, schema))
}
