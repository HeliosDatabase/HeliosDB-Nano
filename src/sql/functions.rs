//! Function Registry and Execution
//!
//! This module provides storage and execution of user-defined functions and procedures.
//! Functions are stored in-memory and can be called from SQL queries.

use super::evaluator::Evaluator;
use super::interpolate::{interpolate_sql_placeholders, value_to_sql_literal, Placeholder};
use super::logical_plan::{FunctionParam, ParamMode};
use super::procedural::{ExecutionContext, ProceduralBlock, ProceduralExecutor, ProceduralStatement};
use crate::{DataType, Error, Result, Value};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock, RwLockWriteGuard};

/// Stored function definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredFunction {
    /// Function name
    pub name: String,
    /// Whether this can replace existing
    pub or_replace: bool,
    /// Function parameters
    pub params: Vec<FunctionParam>,
    /// Return type
    pub return_type: Option<DataType>,
    /// Function body (raw source)
    pub body: String,
    /// Language (plpgsql, sql)
    pub language: String,
    /// Volatility (IMMUTABLE, STABLE, VOLATILE)
    pub volatility: Option<String>,
    /// Creation timestamp
    pub created_at: u64,
}

/// Stored procedure definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredProcedure {
    /// Procedure name
    pub name: String,
    /// Whether this can replace existing
    pub or_replace: bool,
    /// Procedure parameters
    pub params: Vec<FunctionParam>,
    /// Procedure body (raw source)
    pub body: String,
    /// Language (plpgsql, sql)
    pub language: String,
    /// Creation timestamp
    pub created_at: u64,
}

/// A cold DDL edit owns the existing map write guard until its durable
/// outcome is settled. Readers never observe an uncommitted routine body.
/// Previous entries move into this guard instead of cloning their bodies.
pub(crate) struct RoutineDdlEdit<'a, T> {
    entries: RwLockWriteGuard<'a, HashMap<String, T>>,
    unavailable: &'a RwLock<HashMap<&'static str, HashSet<String>>>,
    kind: &'static str,
    name: String,
    previous: Option<T>,
    outcome: RoutineEditOutcome,
}

#[derive(Clone, Copy)]
enum RoutineEditOutcome {
    Unwritten,
    Applied,
    Unknown,
}

impl<T: Serialize> RoutineDdlEdit<'_, T> {
    pub(crate) fn unchanged(&self) -> Result<bool> {
        match (self.previous.as_ref(), self.entries.get(&self.name)) {
            (None, None) => Ok(true),
            (Some(before), Some(after)) => {
                let before = bincode::serialize(before)
                    .map_err(|error| Error::storage(format!("Cannot compare routine BEFORE: {error}")))?;
                let after = bincode::serialize(after)
                    .map_err(|error| Error::storage(format!("Cannot compare routine AFTER: {error}")))?;
                Ok(before == after)
            }
            _ => Ok(false),
        }
    }
}

impl<T> RoutineDdlEdit<'_, T> {
    pub(crate) fn begin_commit(&mut self) {
        // A panic after entering the commit must not blindly restore an old
        // body over a possibly-applied group.
        self.outcome = RoutineEditOutcome::Unknown;
    }

    pub(crate) fn target_key(&self) -> &str {
        &self.name
    }

    pub(crate) fn settle(&mut self, applied: Option<bool>) {
        self.outcome = match applied {
            Some(true) => RoutineEditOutcome::Applied,
            Some(false) => RoutineEditOutcome::Unwritten,
            None => RoutineEditOutcome::Unknown,
        };
    }
}

impl<T> Drop for RoutineDdlEdit<'_, T> {
    fn drop(&mut self) {
        match self.outcome {
            RoutineEditOutcome::Applied => {}
            RoutineEditOutcome::Unwritten => match self.previous.take() {
                Some(previous) => {
                    self.entries.insert(self.name.clone(), previous);
                }
                None => {
                    self.entries.remove(&self.name);
                }
            },
            RoutineEditOutcome::Unknown => {
                // No durable repair: retire only this unreconstructible name.
                // Every mutator checks the fence under this same map owner.
                if let Ok(mut unavailable) = self.unavailable.write() {
                    unavailable.entry(self.kind).or_default().insert(self.name.clone());
                }
                self.entries.remove(&self.name);
            }
        }
    }
}

/// Whether any registry of this process has ever held a function.
static ANY_FUNCTION: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// `false`: there is no user-defined function a query could call. One atomic load.
pub(crate) fn any_function_known() -> bool {
    ANY_FUNCTION.load(std::sync::atomic::Ordering::Acquire)
}

/// To be called before a function gets into a registry.
fn note_function() {
    ANY_FUNCTION.store(true, std::sync::atomic::Ordering::Release);
}

/// Registry for user-defined functions and procedures
pub struct FunctionRegistry {
    /// Stored functions
    functions: Arc<RwLock<HashMap<String, StoredFunction>>>,
    /// Stored procedures
    procedures: Arc<RwLock<HashMap<String, StoredProcedure>>>,
    /// Only unresolved native outcomes populate this cold writer fence.
    /// Read/query paths keep their original map lookup and allocation cost.
    unavailable: RwLock<HashMap<&'static str, HashSet<String>>>,
    /// Set once any secondary `base@@sig` overload key is registered.
    has_function_overloads: std::sync::atomic::AtomicBool,
    /// Set once any secondary `base@@sig` procedure overload key is registered.
    has_procedure_overloads: std::sync::atomic::AtomicBool,
    /// `[procedural] max_loop_iterations` (0 = unlimited).
    max_loop_iterations: std::sync::atomic::AtomicU64,
    /// `[storage] statement_timeout_ms` for routine loops (0 = none).
    default_statement_timeout_ms: std::sync::atomic::AtomicU64,
}

pub(crate) const ROUTINE_ADMIN_PROCEDURE: &str = "__hdb_routine_admin";

/// Canonicalize an explicit routine name (`public.foo` -> `foo`, `u1.foo` -> `u1.foo`).
pub(crate) fn canonical_routine_key(raw: &str) -> String {
    let lower = raw.trim().to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("public.") {
        return rest.to_string();
    }
    if let Some(rest) = lower.strip_prefix("pg_catalog.") {
        return rest.to_string();
    }
    lower
}

/// Strip any overloaded `@@<sig>` suffix from a routine registry key.
pub(crate) fn routine_key_base(key: &str) -> &str {
    key.split_once("@@").map(|(b, _)| b).unwrap_or(key)
}

/// Active session schemas ordered by search precedence.
pub(crate) fn active_search_path_schemas() -> Vec<String> {
    let mut schemas = Vec::new();
    for s in crate::session_search_path_tls() {
        let low = s.to_ascii_lowercase();
        if !schemas.contains(&low) {
            schemas.push(low);
        }
    }
    if let Some(cur) = crate::session_current_schema_tls() {
        let low = cur.to_ascii_lowercase();
        if !schemas.contains(&low) {
            schemas.insert(0, low);
        }
    }
    if !schemas.iter().any(|s| s == "public") {
        schemas.push("public".to_string());
    }
    schemas
}

/// Candidate base keys ordered by resolution precedence (`search_path` for bare names).
fn candidate_routine_bases(raw_name: &str) -> Vec<String> {
    candidate_routine_bases_in_schemas(raw_name, &active_search_path_schemas())
}

fn candidate_routine_bases_in_schemas(raw_name: &str, search_schemas: &[String]) -> Vec<String> {
    let trimmed_unquoted = raw_name.trim().replace('"', "");
    let has_explicit_qualifier = trimmed_unquoted.contains('.');
    let norm = canonical_routine_key(&trimmed_unquoted);
    let mut cands = Vec::new();
    if has_explicit_qualifier {
        cands.push(norm.clone());
        if norm.contains('.') {
            if let Some((_, bare)) = norm.rsplit_once('.') {
                if !cands.iter().any(|c| c == bare) {
                    cands.push(bare.to_string());
                }
            }
        }
        return cands;
    }
    for s in search_schemas {
        let low = s.to_ascii_lowercase();
        let cand = if low == "public" || low == "pg_catalog" {
            norm.clone()
        } else {
            format!("{low}.{norm}")
        };
        if !cands.contains(&cand) {
            cands.push(cand);
        }
    }
    if !cands.contains(&norm) {
        cands.push(norm);
    }
    cands
}

fn lookup_entries_for_candidates<'a, T>(
    entries: &'a HashMap<String, T>,
    has_ol: bool,
    raw_name: &str,
    candidates: Vec<String>,
) -> Vec<(&'a String, &'a T)> {
    for cand in candidates {
        let mut found = Vec::new();
        if let Some((k, v)) = entries.get_key_value(&cand) {
            found.push((k, v));
        }
        if has_ol {
            let prefix = format!("{cand}@@");
            for (k, v) in entries.iter() {
                if k.starts_with(&prefix) {
                    found.push((k, v));
                }
            }
        }
        if !found.is_empty() {
            return found;
        }
    }
    // Unambiguous suffix fallback when a non-qualified routine in another schema is invoked.
    let trimmed_unquoted = raw_name.trim().replace('"', "");
    if !trimmed_unquoted.contains('.') {
        let norm = canonical_routine_key(&trimmed_unquoted);
        let suffix = format!(".{norm}");
        let mut by_schema: HashMap<&str, Vec<(&String, &T)>> = HashMap::new();
        for (k, v) in entries.iter() {
            let base = routine_key_base(k);
            if base.ends_with(&suffix) {
                by_schema.entry(base).or_default().push((k, v));
            }
        }
        if by_schema.len() == 1 {
            if let Some(only) = by_schema.into_values().next() {
                return only;
            }
        }
    }
    Vec::new()
}

fn lookup_all_entries_matching<'a, T>(
    entries: &'a HashMap<String, T>,
    has_ol: bool,
    raw_name: &str,
) -> Vec<(&'a String, &'a T)> {
    let trimmed_unquoted = raw_name.trim().replace('"', "");
    if trimmed_unquoted.contains('.') {
        let cands = candidate_routine_bases_in_schemas(raw_name, &[]);
        return lookup_entries_for_candidates(entries, has_ol, raw_name, cands);
    }
    let norm = canonical_routine_key(&trimmed_unquoted);
    let suffix = format!(".{norm}");
    entries
        .iter()
        .filter(|(k, _)| {
            let base = routine_key_base(k);
            base == norm || base.ends_with(&suffix)
        })
        .collect()
}

fn datatype_sig_tag(dt: &DataType) -> String {
    match dt {
        DataType::Boolean => "bool".to_string(),
        DataType::Int2 => "int2".to_string(),
        DataType::Int4 => "int4".to_string(),
        DataType::Int8 => "int8".to_string(),
        DataType::Float4 => "float4".to_string(),
        DataType::Float8 => "float8".to_string(),
        DataType::Numeric => "numeric".to_string(),
        DataType::Varchar(_) | DataType::Char(_) | DataType::Text => "text".to_string(),
        DataType::Bytea => "bytea".to_string(),
        DataType::Date => "date".to_string(),
        DataType::Time => "time".to_string(),
        DataType::Timestamp => "timestamp".to_string(),
        DataType::Timestamptz => "timestamptz".to_string(),
        DataType::Interval => "interval".to_string(),
        DataType::Uuid => "uuid".to_string(),
        DataType::Json | DataType::Jsonb => "jsonb".to_string(),
        DataType::Array(inner) => format!("{}[]", datatype_sig_tag(inner)),
        other => format!("{other:?}").to_ascii_lowercase(),
    }
}

fn routine_input_sig_tag(params: &[FunctionParam], body: &str) -> String {
    let (_, meta) = super::procedural::meta::unpack_body(body);
    let mut parts = Vec::new();
    for (idx, p) in params.iter().enumerate() {
        if p.mode == ParamMode::Out {
            continue;
        }
        if let Some((_, poly)) = meta.polymorphic_params.iter().find(|(i, _)| *i == idx) {
            parts.push(poly.clone());
        } else {
            parts.push(datatype_sig_tag(&p.data_type));
        }
    }
    if parts.is_empty() {
        "void".to_string()
    } else {
        parts.join(",")
    }
}

fn score_value_for_param(arg: &Value, param_dt: &DataType, is_poly: Option<&str>) -> Option<i32> {
    if let Some(poly) = is_poly {
        let is_arr_poly = matches!(poly, "anyarray" | "anycompatiblearray");
        return match arg {
            Value::Null => Some(25),
            Value::Array(_) if is_arr_poly => Some(45),
            _ if !is_arr_poly => Some(40),
            _ => None,
        };
    }
    match (arg, param_dt) {
        (Value::Null, _) => Some(25),
        (Value::Boolean(_), DataType::Boolean) => Some(100),
        (Value::Int2(_), DataType::Int2) => Some(100),
        (Value::Int4(_), DataType::Int4) => Some(100),
        (Value::Int8(_), DataType::Int8) => Some(100),
        (Value::Int2(_), DataType::Int4) | (Value::Int4(_), DataType::Int8) => Some(85),
        (Value::Int2(_), DataType::Int8) | (Value::Int4(_), DataType::Int2) | (Value::Int8(_), DataType::Int4) => {
            Some(75)
        }
        (Value::Int8(_), DataType::Int2) => Some(65),
        (Value::Int2(_) | Value::Int4(_) | Value::Int8(_), DataType::Numeric | DataType::Float8 | DataType::Float4) => {
            Some(60)
        }
        (Value::Float4(_), DataType::Float4) => Some(100),
        (Value::Float8(_), DataType::Float8) => Some(100),
        (Value::Float4(_), DataType::Float8) | (Value::Float8(_), DataType::Float4) => Some(85),
        (Value::Float4(_) | Value::Float8(_), DataType::Numeric) => Some(70),
        (Value::Numeric(_), DataType::Numeric) => Some(100),
        (Value::Numeric(_), DataType::Float8 | DataType::Float4) => Some(75),
        (Value::String(_), DataType::Varchar(_) | DataType::Text | DataType::Char(_)) => Some(100),
        (Value::Date(_), DataType::Date) => Some(100),
        (Value::Date(_), DataType::Timestamp | DataType::Timestamptz) => Some(45),
        (Value::Timestamp(_), DataType::Timestamp | DataType::Timestamptz) => Some(100),
        (Value::Timestamp(_), DataType::Date) => Some(40),
        (Value::Time(_), DataType::Time) => Some(100),
        (Value::Interval(_), DataType::Interval) => Some(100),
        (Value::Uuid(_), DataType::Uuid) => Some(100),
        (Value::Bytes(_), DataType::Bytea) => Some(100),
        (Value::Json(_), DataType::Json | DataType::Jsonb) => Some(100),
        (Value::Json(_), DataType::Text | DataType::Varchar(_)) => Some(35),
        (Value::Array(_), DataType::Array(_)) => Some(100),
        (Value::Vector(_), DataType::Vector(_)) => Some(100),
        (Value::String(s), DataType::Boolean) => crate::bool_text::read(s).map(|_| 20),
        (Value::String(s), DataType::Int2 | DataType::Int4 | DataType::Int8) => {
            s.trim().parse::<i64>().is_ok().then_some(20)
        }
        (Value::String(s), DataType::Float4 | DataType::Float8 | DataType::Numeric) => {
            s.trim().parse::<f64>().is_ok().then_some(25)
        }
        (Value::String(s), DataType::Date) => chrono::NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d")
            .is_ok()
            .then_some(30),
        (
            Value::String(_),
            DataType::Timestamp
            | DataType::Timestamptz
            | DataType::Time
            | DataType::Uuid
            | DataType::Json
            | DataType::Jsonb,
        ) => Some(25),
        (
            Value::Int2(_)
            | Value::Int4(_)
            | Value::Int8(_)
            | Value::Float4(_)
            | Value::Float8(_)
            | Value::Numeric(_)
            | Value::Boolean(_),
            DataType::Text | DataType::Varchar(_) | DataType::Char(_),
        ) => Some(10),
        _ => None,
    }
}

fn score_type_for_param(arg_dt: Option<&DataType>, param_dt: &DataType, is_poly: Option<&str>) -> Option<i32> {
    if let Some(poly) = is_poly {
        let is_arr_poly = matches!(poly, "anyarray" | "anycompatiblearray");
        return match arg_dt {
            None => Some(25),
            Some(DataType::Array(_)) if is_arr_poly => Some(45),
            Some(_) if !is_arr_poly => Some(40),
            Some(_) => None,
        };
    }
    let Some(dt) = arg_dt else {
        return Some(25);
    };
    match (dt, param_dt) {
        (DataType::Boolean, DataType::Boolean)
        | (DataType::Int2, DataType::Int2)
        | (DataType::Int4, DataType::Int4)
        | (DataType::Int8, DataType::Int8)
        | (DataType::Float4, DataType::Float4)
        | (DataType::Float8, DataType::Float8)
        | (DataType::Numeric, DataType::Numeric)
        | (DataType::Date, DataType::Date)
        | (DataType::Time, DataType::Time)
        | (DataType::Interval, DataType::Interval)
        | (DataType::Uuid, DataType::Uuid)
        | (DataType::Bytea, DataType::Bytea)
        | (DataType::Timestamp | DataType::Timestamptz, DataType::Timestamp | DataType::Timestamptz)
        | (DataType::Json | DataType::Jsonb, DataType::Json | DataType::Jsonb)
        | (DataType::Array(_), DataType::Array(_))
        | (DataType::Vector(_), DataType::Vector(_))
        | (
            DataType::Varchar(_) | DataType::Text | DataType::Char(_),
            DataType::Varchar(_) | DataType::Text | DataType::Char(_),
        ) => Some(100),
        (DataType::Int2, DataType::Int4)
        | (DataType::Int4, DataType::Int8)
        | (DataType::Float4, DataType::Float8)
        | (DataType::Float8, DataType::Float4) => Some(85),
        (DataType::Int2, DataType::Int8)
        | (DataType::Int4, DataType::Int2)
        | (DataType::Int8, DataType::Int4)
        | (DataType::Numeric, DataType::Float8 | DataType::Float4) => Some(75),
        (DataType::Float4 | DataType::Float8, DataType::Numeric) => Some(70),
        (DataType::Int8, DataType::Int2) => Some(65),
        (DataType::Int2 | DataType::Int4 | DataType::Int8, DataType::Numeric | DataType::Float8 | DataType::Float4) => {
            Some(60)
        }
        (DataType::Date, DataType::Timestamp | DataType::Timestamptz) => Some(45),
        (DataType::Timestamp | DataType::Timestamptz, DataType::Date) => Some(40),
        (DataType::Json | DataType::Jsonb, DataType::Text | DataType::Varchar(_)) => Some(35),
        (DataType::Varchar(_) | DataType::Text | DataType::Char(_), _) => Some(15),
        (
            DataType::Int2
            | DataType::Int4
            | DataType::Int8
            | DataType::Float4
            | DataType::Float8
            | DataType::Numeric
            | DataType::Boolean,
            DataType::Text | DataType::Varchar(_) | DataType::Char(_),
        ) => Some(10),
        _ => None,
    }
}

fn score_candidate_generic<T>(
    params: &[FunctionParam],
    body: &str,
    args: &[T],
    score_item: impl Fn(&T, &DataType, Option<&str>) -> Option<i32>,
) -> Option<i64> {
    let in_params: Vec<(usize, &FunctionParam)> = params
        .iter()
        .enumerate()
        .filter(|(_, p)| p.mode != ParamMode::Out)
        .collect();
    let max_arity = in_params.len();
    let min_arity = in_params.iter().filter(|(_, p)| p.default.is_none()).count();
    let last_is_array = in_params
        .last()
        .is_some_and(|(_, p)| matches!(p.data_type, DataType::Array(_)));
    if args.len() < min_arity && !(last_is_array && args.len() + 1 == min_arity) {
        return None;
    }
    if args.len() > max_arity && !last_is_array {
        return None;
    }
    let (_, meta) = super::procedural::meta::unpack_body(body);
    let mut total: i64 = 0;
    for (pos, arg) in args.iter().enumerate() {
        let param_slot = if let Some(slot) = in_params.get(pos) {
            *slot
        } else if last_is_array {
            *in_params.last()?
        } else {
            return None;
        };
        let poly = meta
            .polymorphic_params
            .iter()
            .find(|(idx, _)| *idx == param_slot.0)
            .map(|(_, s)| s.as_str());
        if pos >= in_params.len() && last_is_array {
            if let DataType::Array(inner) = &param_slot.1.data_type {
                total += i64::from(score_item(arg, inner, poly)?);
                continue;
            }
        }
        total += i64::from(score_item(arg, &param_slot.1.data_type, poly)?);
    }
    if args.len() == max_arity {
        total += 5;
    }
    Some(total)
}

fn score_candidate_for_args(params: &[FunctionParam], body: &str, args: &[Value]) -> Option<i64> {
    score_candidate_generic(params, body, args, score_value_for_param)
}

fn score_candidate_for_arg_types(params: &[FunctionParam], body: &str, arg_types: &[Option<DataType>]) -> Option<i64> {
    score_candidate_generic(params, body, arg_types, |dt, param_dt, poly| {
        score_type_for_param(dt.as_ref(), param_dt, poly)
    })
}

pub(crate) fn resolve_polymorphic_return_type(
    meta: &super::procedural::meta::RoutineMeta,
    params: &[FunctionParam],
    args: &[Value],
) -> Option<DataType> {
    let poly_ret = meta.polymorphic_return.as_deref()?;
    let ret_is_array = matches!(poly_ret, "anyarray" | "anycompatiblearray");
    let mut arg_idx = 0usize;
    for (idx, p) in params.iter().enumerate() {
        if p.mode == ParamMode::Out {
            continue;
        }
        let val = args.get(arg_idx);
        arg_idx += 1;
        if let Some((_, poly_in)) = meta.polymorphic_params.iter().find(|(pi, _)| *pi == idx) {
            if let Some(v) = val {
                if !matches!(v, Value::Null) {
                    let in_is_array = matches!(poly_in.as_str(), "anyarray" | "anycompatiblearray");
                    let concrete_in = v.data_type();
                    return match (in_is_array, ret_is_array) {
                        (false, false) | (true, true) => Some(concrete_in),
                        (false, true) => Some(DataType::Array(Box::new(concrete_in))),
                        (true, false) => {
                            if let Value::Array(items) = v {
                                items.iter().find(|it| !matches!(it, Value::Null)).map(Value::data_type)
                            } else {
                                None
                            }
                        }
                    };
                }
            }
        }
    }
    None
}

impl FunctionRegistry {
    /// Create a new function registry
    pub fn new() -> Self {
        Self {
            functions: Arc::new(RwLock::new(HashMap::new())),
            procedures: Arc::new(RwLock::new(HashMap::new())),
            unavailable: RwLock::new(HashMap::new()),
            has_function_overloads: std::sync::atomic::AtomicBool::new(false),
            has_procedure_overloads: std::sync::atomic::AtomicBool::new(false),
            max_loop_iterations: std::sync::atomic::AtomicU64::new(0),
            default_statement_timeout_ms: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Install the loop limits a PL/pgSQL routine runs under: `[procedural]
    /// max_loop_iterations` (0 = unlimited) and the configured statement
    /// timeout, which every loop iteration checks.
    pub fn set_procedural_limits(&self, max_loop_iterations: u64, statement_timeout_ms: Option<u64>) {
        use std::sync::atomic::Ordering;
        self.max_loop_iterations.store(max_loop_iterations, Ordering::Relaxed);
        self.default_statement_timeout_ms
            .store(statement_timeout_ms.unwrap_or(0), Ordering::Relaxed);
    }

    /// `(max loop iterations, statement timeout in ms)` as a routine body
    /// gets them (see [`Self::set_procedural_limits`]).
    pub(crate) fn procedural_limits(&self) -> (u64, Option<u64>) {
        use std::sync::atomic::Ordering;
        let timeout = self.default_statement_timeout_ms.load(Ordering::Relaxed);
        (
            self.max_loop_iterations.load(Ordering::Relaxed),
            (timeout > 0).then_some(timeout),
        )
    }

    fn apply_procedural_limits(&self, ctx: &mut ExecutionContext<'_>) {
        use std::sync::atomic::Ordering;
        ctx.max_loop_iterations = self.max_loop_iterations.load(Ordering::Relaxed);
        let timeout = self.default_statement_timeout_ms.load(Ordering::Relaxed);
        ctx.default_statement_timeout_ms = (timeout > 0).then_some(timeout);
    }

    fn check_routine_available(&self, kind: &'static str, name: &str) -> Result<()> {
        let unavailable = self
            .unavailable
            .read()
            .map_err(|error| Error::storage(format!("Cannot read routine availability: {error}")))?;
        if unavailable.get(kind).is_some_and(|names| names.contains(name)) {
            return Err(Error::storage(format!("{kind} '{name}' is unavailable after an unresolved native DDL outcome; reopen to reload its durable definition")));
        }
        Ok(())
    }

    pub(crate) fn begin_function_create(&self, func: StoredFunction) -> Result<RoutineDdlEdit<'_, StoredFunction>> {
        let mut entries = self
            .functions
            .write()
            .map_err(|error| Error::internal(format!("Failed to acquire function lock: {error}")))?;
        let base = canonical_routine_key(&func.name);
        let new_sig = routine_input_sig_tag(&func.params, &func.body);
        let has_ol = self.has_function_overloads.load(std::sync::atomic::Ordering::Acquire);
        let mut existing_same_sig: Option<String> = None;
        let mut any_overload_for_base = false;

        if let Some(primary) = entries.get(&base) {
            any_overload_for_base = true;
            if routine_input_sig_tag(&primary.params, &primary.body) == new_sig {
                existing_same_sig = Some(base.clone());
            }
        }
        if existing_same_sig.is_none() && has_ol {
            let prefix = format!("{base}@@");
            for (k, existing) in entries.iter() {
                if k.starts_with(&prefix) {
                    any_overload_for_base = true;
                    if routine_input_sig_tag(&existing.params, &existing.body) == new_sig {
                        existing_same_sig = Some(k.clone());
                        break;
                    }
                }
            }
        }

        let name = if let Some(dup_key) = existing_same_sig {
            self.check_routine_available("function", &dup_key)?;
            if !func.or_replace {
                return Err(Error::query_execution(format!(
                    "Function '{}' already exists",
                    func.name
                )));
            }
            dup_key
        } else if !any_overload_for_base {
            self.check_routine_available("function", &base)?;
            base
        } else {
            let key = format!("{base}@@{new_sig}");
            self.check_routine_available("function", &key)?;
            self.has_function_overloads
                .store(true, std::sync::atomic::Ordering::Release);
            key
        };

        note_function();
        let previous = entries.insert(name.clone(), func);
        if let Some(old) = &previous {
            super::routine_cache::forget(&old.body);
        }
        Ok(RoutineDdlEdit {
            entries,
            unavailable: &self.unavailable,
            kind: "function",
            name,
            previous,
            outcome: RoutineEditOutcome::Unwritten,
        })
    }

    /// Register a function without a durable DDL owner (standalone registry API).
    pub fn register_function(&self, func: StoredFunction) -> Result<()> {
        let mut edit = self.begin_function_create(func)?;
        edit.settle(Some(true));
        Ok(())
    }

    /// Load a persisted function under its exact durable `storage_key` (which may carry `@@<sig>`).
    pub(crate) fn load_function_with_key(&self, storage_key: &str, func: StoredFunction) -> Result<()> {
        let mut functions = self
            .functions
            .write()
            .map_err(|e| Error::internal(format!("Failed to acquire function lock: {}", e)))?;
        let key = canonical_routine_key(storage_key);
        self.check_routine_available("function", &key)?;
        if key.contains("@@") {
            self.has_function_overloads
                .store(true, std::sync::atomic::Ordering::Release);
        }
        note_function();
        functions.insert(key, func);
        Ok(())
    }

    /// Load a function definition read back from durable storage.
    pub fn load_function(&self, func: StoredFunction) -> Result<()> {
        let mut functions = self
            .functions
            .write()
            .map_err(|e| Error::internal(format!("Failed to acquire function lock: {}", e)))?;
        let base = canonical_routine_key(&func.name);
        let sig = routine_input_sig_tag(&func.params, &func.body);
        let key = if let Some(existing) = functions.get(&base) {
            if routine_input_sig_tag(&existing.params, &existing.body) == sig {
                base
            } else {
                self.has_function_overloads
                    .store(true, std::sync::atomic::Ordering::Release);
                format!("{base}@@{sig}")
            }
        } else {
            base
        };
        self.check_routine_available("function", &key)?;
        note_function();
        functions.insert(key, func);
        Ok(())
    }

    /// Load a persisted procedure under its exact durable `storage_key` (which may carry `@@<sig>`).
    pub(crate) fn load_procedure_with_key(&self, storage_key: &str, proc: StoredProcedure) -> Result<()> {
        let mut procedures = self
            .procedures
            .write()
            .map_err(|e| Error::internal(format!("Failed to acquire procedure lock: {}", e)))?;
        let key = canonical_routine_key(storage_key);
        self.check_routine_available("procedure", &key)?;
        if key.contains("@@") {
            self.has_procedure_overloads
                .store(true, std::sync::atomic::Ordering::Release);
        }
        procedures.insert(key, proc);
        Ok(())
    }

    /// Load a procedure definition read back from durable storage. See
    /// [`FunctionRegistry::load_function`].
    pub fn load_procedure(&self, proc: StoredProcedure) -> Result<()> {
        let mut procedures = self
            .procedures
            .write()
            .map_err(|e| Error::internal(format!("Failed to acquire procedure lock: {}", e)))?;
        let base = canonical_routine_key(&proc.name);
        let sig = routine_input_sig_tag(&proc.params, &proc.body);
        let key = if let Some(existing) = procedures.get(&base) {
            if routine_input_sig_tag(&existing.params, &existing.body) == sig {
                base
            } else {
                self.has_procedure_overloads
                    .store(true, std::sync::atomic::Ordering::Release);
                format!("{base}@@{sig}")
            }
        } else {
            base
        };
        self.check_routine_available("procedure", &key)?;
        procedures.insert(key, proc);
        Ok(())
    }

    pub(crate) fn begin_procedure_create(&self, proc: StoredProcedure) -> Result<RoutineDdlEdit<'_, StoredProcedure>> {
        let mut entries = self
            .procedures
            .write()
            .map_err(|error| Error::internal(format!("Failed to acquire procedure lock: {error}")))?;
        let base = canonical_routine_key(&proc.name);
        let new_sig = routine_input_sig_tag(&proc.params, &proc.body);
        let has_ol = self.has_procedure_overloads.load(std::sync::atomic::Ordering::Acquire);
        let mut existing_same_sig: Option<String> = None;
        let mut any_overload_for_base = false;

        if let Some(primary) = entries.get(&base) {
            any_overload_for_base = true;
            if routine_input_sig_tag(&primary.params, &primary.body) == new_sig {
                existing_same_sig = Some(base.clone());
            }
        }
        if existing_same_sig.is_none() && has_ol {
            let prefix = format!("{base}@@");
            for (k, existing) in entries.iter() {
                if k.starts_with(&prefix) {
                    any_overload_for_base = true;
                    if routine_input_sig_tag(&existing.params, &existing.body) == new_sig {
                        existing_same_sig = Some(k.clone());
                        break;
                    }
                }
            }
        }

        let name = if let Some(dup_key) = existing_same_sig {
            self.check_routine_available("procedure", &dup_key)?;
            if !proc.or_replace {
                return Err(Error::query_execution(format!(
                    "Procedure '{}' already exists",
                    proc.name
                )));
            }
            dup_key
        } else if !any_overload_for_base {
            self.check_routine_available("procedure", &base)?;
            base
        } else {
            let key = format!("{base}@@{new_sig}");
            self.check_routine_available("procedure", &key)?;
            self.has_procedure_overloads
                .store(true, std::sync::atomic::Ordering::Release);
            key
        };

        let previous = entries.insert(name.clone(), proc);
        if let Some(old) = &previous {
            super::routine_cache::forget(&old.body);
        }
        Ok(RoutineDdlEdit {
            entries,
            unavailable: &self.unavailable,
            kind: "procedure",
            name,
            previous,
            outcome: RoutineEditOutcome::Unwritten,
        })
    }

    /// Register a procedure without a durable DDL owner.
    pub fn register_procedure(&self, proc: StoredProcedure) -> Result<()> {
        let mut edit = self.begin_procedure_create(proc)?;
        edit.settle(Some(true));
        Ok(())
    }

    /// Get a function by name (with internal metadata header stripped and dialect surfaced).
    pub fn get_function(&self, name: &str) -> Option<StoredFunction> {
        let (mut func, meta) = self.get_function_with_meta(name)?;
        let (clean_body, _) = super::procedural::meta::unpack_body(&func.body);
        if let Some(my) = meta.mysql {
            func.language = "mysql".to_string();
            func.body = if my.raw_body.is_empty() {
                clean_body.to_string()
            } else {
                my.raw_body
            };
        } else {
            func.body = clean_body.to_string();
        }
        Some(func)
    }

    /// Is there a function `name`, and does every one of that name say it is `STABLE` or
    /// `IMMUTABLE`? Which of them a call means is known only with its arguments.
    pub(crate) fn is_declared_stable(&self, name: &str) -> bool {
        let Ok(functions) = self.functions.read() else {
            return false;
        };
        let found = self.lookup_function_entries_locked(&functions, name);
        !found.is_empty()
            && found.iter().all(|(_, function)| {
                function
                    .volatility
                    .as_ref()
                    .is_some_and(|v| v.eq_ignore_ascii_case("IMMUTABLE") || v.eq_ignore_ascii_case("STABLE"))
            })
    }

    fn lookup_function_entries_locked<'a>(
        &self,
        functions: &'a HashMap<String, StoredFunction>,
        raw_name: &str,
    ) -> Vec<(&'a String, &'a StoredFunction)> {
        let has_ol = self.has_function_overloads.load(std::sync::atomic::Ordering::Acquire);
        lookup_entries_for_candidates(functions, has_ol, raw_name, candidate_routine_bases(raw_name))
    }

    fn lookup_procedure_entries_locked<'a>(
        &self,
        procedures: &'a HashMap<String, StoredProcedure>,
        raw_name: &str,
    ) -> Vec<(&'a String, &'a StoredProcedure)> {
        let has_ol = self.has_procedure_overloads.load(std::sync::atomic::Ordering::Acquire);
        lookup_entries_for_candidates(procedures, has_ol, raw_name, candidate_routine_bases(raw_name))
    }

    /// Get a function together with its parsed [`super::procedural::meta::RoutineMeta`],
    /// preserving the exact stored body text for `routine_cache` lookups.
    pub fn get_function_with_meta(&self, name: &str) -> Option<(StoredFunction, super::procedural::meta::RoutineMeta)> {
        let functions = self.functions.read().ok()?;
        let stored = self
            .lookup_function_entries_locked(&functions, name)
            .into_iter()
            .next()?
            .1
            .clone();
        let (_, meta) = super::procedural::meta::unpack_body(&stored.body);
        Some((stored, meta))
    }

    /// Return all registered function overloads matching `name`, preserving
    /// raw metadata headers in [`StoredFunction::body`].
    pub(crate) fn get_function_overloads(&self, name: &str) -> Result<Vec<StoredFunction>> {
        let functions = self
            .functions
            .read()
            .map_err(|e| Error::internal(format!("Failed to acquire function lock: {e}")))?;
        Ok(self
            .lookup_function_entries_locked(&functions, name)
            .into_iter()
            .map(|(_, f)| f.clone())
            .collect())
    }

    /// Return function overloads matching `name` resolved against an explicit
    /// ordered `search_schemas` list (stopping at the first matching schema).
    pub(crate) fn get_function_overloads_in_schemas(
        &self,
        name: &str,
        search_schemas: &[String],
    ) -> Result<Vec<StoredFunction>> {
        let functions = self
            .functions
            .read()
            .map_err(|e| Error::internal(format!("Failed to acquire function lock: {e}")))?;
        let has_ol = self.has_function_overloads.load(std::sync::atomic::Ordering::Acquire);
        let cands = candidate_routine_bases_in_schemas(name, search_schemas);
        Ok(lookup_entries_for_candidates(&functions, has_ol, name, cands)
            .into_iter()
            .map(|(_, f)| f.clone())
            .collect())
    }

    /// Return all registered function overloads matching bare `name` across every
    /// schema (used when a stored plan's creator `search_path` is unknown).
    pub(crate) fn get_all_function_overloads_matching(&self, name: &str) -> Result<Vec<StoredFunction>> {
        let functions = self
            .functions
            .read()
            .map_err(|e| Error::internal(format!("Failed to acquire function lock: {e}")))?;
        let has_ol = self.has_function_overloads.load(std::sync::atomic::Ordering::Acquire);
        Ok(lookup_all_entries_matching(&functions, has_ol, name)
            .into_iter()
            .map(|(_, f)| f.clone())
            .collect())
    }

    /// Return all registered procedure overloads matching `name`, preserving
    /// raw metadata headers in [`StoredProcedure::body`].
    pub(crate) fn get_procedure_overloads(&self, name: &str) -> Result<Vec<StoredProcedure>> {
        let procedures = self
            .procedures
            .read()
            .map_err(|e| Error::internal(format!("Failed to acquire procedure lock: {e}")))?;
        Ok(self
            .lookup_procedure_entries_locked(&procedures, name)
            .into_iter()
            .map(|(_, p)| p.clone())
            .collect())
    }

    /// Return procedure overloads matching `name` resolved against an explicit
    /// ordered `search_schemas` list (stopping at the first matching schema).
    pub(crate) fn get_procedure_overloads_in_schemas(
        &self,
        name: &str,
        search_schemas: &[String],
    ) -> Result<Vec<StoredProcedure>> {
        let procedures = self
            .procedures
            .read()
            .map_err(|e| Error::internal(format!("Failed to acquire procedure lock: {e}")))?;
        let has_ol = self.has_procedure_overloads.load(std::sync::atomic::Ordering::Acquire);
        let cands = candidate_routine_bases_in_schemas(name, search_schemas);
        Ok(lookup_entries_for_candidates(&procedures, has_ol, name, cands)
            .into_iter()
            .map(|(_, p)| p.clone())
            .collect())
    }

    /// Return all registered procedure overloads matching bare `name` across every
    /// schema (used when a stored plan's creator `search_path` is unknown).
    pub(crate) fn get_all_procedure_overloads_matching(&self, name: &str) -> Result<Vec<StoredProcedure>> {
        let procedures = self
            .procedures
            .read()
            .map_err(|e| Error::internal(format!("Failed to acquire procedure lock: {e}")))?;
        let has_ol = self.has_procedure_overloads.load(std::sync::atomic::Ordering::Acquire);
        Ok(lookup_all_entries_matching(&procedures, has_ol, name)
            .into_iter()
            .map(|(_, p)| p.clone())
            .collect())
    }

    /// Resolve the best matching function overload for `args` (`O(1)` when unique).
    pub(crate) fn resolve_function_for_args(
        &self,
        name: &str,
        args: &[Value],
    ) -> Result<Option<(StoredFunction, super::procedural::meta::RoutineMeta)>> {
        let functions = self
            .functions
            .read()
            .map_err(|e| Error::internal(format!("Failed to acquire function lock: {e}")))?;
        let matches = self.lookup_function_entries_locked(&functions, name);
        let Some(first_match) = matches.first().map(|(_, f)| *f) else {
            drop(functions);
            for cand in candidate_routine_bases(name) {
                self.check_routine_available("function", &cand)?;
            }
            return Ok(None);
        };
        let chosen = if matches.len() == 1 {
            first_match.clone()
        } else {
            let mut best: Option<(i64, &StoredFunction)> = None;
            for (_, f) in &matches {
                if let Some(score) = score_candidate_for_args(&f.params, &f.body, args) {
                    if best.is_none_or(|(b, _)| score > b) {
                        best = Some((score, *f));
                    }
                }
            }
            best.map(|(_, f)| f).unwrap_or(first_match).clone()
        };
        let (_, meta) = super::procedural::meta::unpack_body(&chosen.body);
        Ok(Some((chosen, meta)))
    }

    /// Resolve the best matching function overload using compile-time inferred argument types.
    pub(crate) fn resolve_function_for_arg_types(
        &self,
        name: &str,
        arg_types: &[Option<DataType>],
    ) -> Option<(StoredFunction, super::procedural::meta::RoutineMeta)> {
        let functions = self.functions.read().ok()?;
        let matches = self.lookup_function_entries_locked(&functions, name);
        let first_match = matches.first().map(|(_, f)| *f)?;
        let chosen = if matches.len() == 1 {
            first_match.clone()
        } else {
            let mut best: Option<(i64, &StoredFunction)> = None;
            for (_, f) in &matches {
                if let Some(score) = score_candidate_for_arg_types(&f.params, &f.body, arg_types) {
                    if best.is_none_or(|(b, _)| score > b) {
                        best = Some((score, *f));
                    }
                }
            }
            best.map(|(_, f)| f).unwrap_or(first_match).clone()
        };
        let (_, meta) = super::procedural::meta::unpack_body(&chosen.body);
        Some((chosen, meta))
    }

    /// Get a procedure by name (with internal metadata header stripped and dialect surfaced).
    pub fn get_procedure(&self, name: &str) -> Option<StoredProcedure> {
        let (mut proc, meta) = self.get_procedure_with_meta(name)?;
        let (clean_body, _) = super::procedural::meta::unpack_body(&proc.body);
        if let Some(my) = meta.mysql {
            proc.language = "mysql".to_string();
            proc.body = if my.raw_body.is_empty() {
                clean_body.to_string()
            } else {
                my.raw_body
            };
        } else {
            proc.body = clean_body.to_string();
        }
        Some(proc)
    }

    /// Get a procedure together with its parsed [`super::procedural::meta::RoutineMeta`],
    /// preserving the exact stored body text for `routine_cache` lookups.
    pub fn get_procedure_with_meta(
        &self,
        name: &str,
    ) -> Option<(StoredProcedure, super::procedural::meta::RoutineMeta)> {
        let procedures = self.procedures.read().ok()?;
        let stored = self
            .lookup_procedure_entries_locked(&procedures, name)
            .into_iter()
            .next()?
            .1
            .clone();
        let (_, meta) = super::procedural::meta::unpack_body(&stored.body);
        Some((stored, meta))
    }

    /// Resolve the best matching procedure overload for `args`.
    pub(crate) fn resolve_procedure_for_args(
        &self,
        name: &str,
        args: &[Value],
    ) -> Result<Option<(StoredProcedure, super::procedural::meta::RoutineMeta)>> {
        let procedures = self
            .procedures
            .read()
            .map_err(|e| Error::internal(format!("Failed to acquire procedure lock: {e}")))?;
        let matches = self.lookup_procedure_entries_locked(&procedures, name);
        let Some(first_match) = matches.first().map(|(_, p)| *p) else {
            drop(procedures);
            for cand in candidate_routine_bases(name) {
                self.check_routine_available("procedure", &cand)?;
            }
            return Ok(None);
        };
        let chosen = if matches.len() == 1 {
            first_match.clone()
        } else {
            let mut best: Option<(i64, &StoredProcedure)> = None;
            for (_, p) in &matches {
                if let Some(score) = score_candidate_for_args(&p.params, &p.body, args) {
                    if best.is_none_or(|(b, _)| score > b) {
                        best = Some((score, *p));
                    }
                }
            }
            best.map(|(_, p)| p).unwrap_or(first_match).clone()
        };
        let (_, meta) = super::procedural::meta::unpack_body(&chosen.body);
        Ok(Some((chosen, meta)))
    }

    pub(crate) fn begin_function_drop(
        &self,
        name: &str,
        if_exists: bool,
    ) -> Result<RoutineDdlEdit<'_, StoredFunction>> {
        let mut entries = self
            .functions
            .write()
            .map_err(|error| Error::internal(format!("Failed to acquire function lock: {error}")))?;
        let exact = canonical_routine_key(name);
        let resolved_key = if entries.contains_key(&exact) {
            Some(exact)
        } else {
            self.lookup_function_entries_locked(&entries, name)
                .into_iter()
                .map(|(k, _)| k.clone())
                .next()
        };
        let normalized = resolved_key.unwrap_or_else(|| canonical_routine_key(name));
        self.check_routine_available("function", &normalized)?;
        if !entries.contains_key(&normalized) && !if_exists {
            return Err(Error::query_execution(format!("Function '{name}' does not exist")));
        }
        let previous = entries.remove(&normalized);
        if let Some(old) = &previous {
            super::routine_cache::forget(&old.body);
        }
        Ok(RoutineDdlEdit {
            entries,
            unavailable: &self.unavailable,
            kind: "function",
            name: normalized,
            previous,
            outcome: RoutineEditOutcome::Unwritten,
        })
    }

    pub(crate) fn begin_procedure_drop(
        &self,
        name: &str,
        if_exists: bool,
    ) -> Result<RoutineDdlEdit<'_, StoredProcedure>> {
        let mut entries = self
            .procedures
            .write()
            .map_err(|error| Error::internal(format!("Failed to acquire procedure lock: {error}")))?;
        let exact = canonical_routine_key(name);
        let resolved_key = if entries.contains_key(&exact) {
            Some(exact)
        } else {
            self.lookup_procedure_entries_locked(&entries, name)
                .into_iter()
                .map(|(k, _)| k.clone())
                .next()
        };
        let normalized = resolved_key.unwrap_or_else(|| canonical_routine_key(name));
        self.check_routine_available("procedure", &normalized)?;
        if !entries.contains_key(&normalized) && !if_exists {
            return Err(Error::query_execution(format!("Procedure '{name}' does not exist")));
        }
        let previous = entries.remove(&normalized);
        if let Some(old) = &previous {
            super::routine_cache::forget(&old.body);
        }
        Ok(RoutineDdlEdit {
            entries,
            unavailable: &self.unavailable,
            kind: "procedure",
            name: normalized,
            previous,
            outcome: RoutineEditOutcome::Unwritten,
        })
    }

    fn get_function_with_meta_checked(
        &self,
        name: &str,
    ) -> Result<Option<(StoredFunction, super::procedural::meta::RoutineMeta)>> {
        let found = self.get_function_with_meta(name);
        if found.is_none() {
            for cand in candidate_routine_bases(name) {
                self.check_routine_available("function", &cand)?;
            }
        }
        Ok(found)
    }

    fn get_procedure_with_meta_checked(
        &self,
        name: &str,
    ) -> Result<Option<(StoredProcedure, super::procedural::meta::RoutineMeta)>> {
        let found = self.get_procedure_with_meta(name);
        if found.is_none() {
            for cand in candidate_routine_bases(name) {
                self.check_routine_available("procedure", &cand)?;
            }
        }
        Ok(found)
    }

    pub(crate) fn function_exists_checked(&self, name: &str) -> Result<bool> {
        let exists = self.function_exists(name);
        if !exists {
            for cand in candidate_routine_bases(name) {
                self.check_routine_available("function", &cand)?;
            }
        }
        Ok(exists)
    }

    /// Check if a function exists
    pub fn function_exists(&self, name: &str) -> bool {
        self.functions
            .read()
            .map(|f| !self.lookup_function_entries_locked(&f, name).is_empty())
            .unwrap_or(false)
    }

    /// Check if a procedure exists
    pub fn procedure_exists(&self, name: &str) -> bool {
        self.procedures
            .read()
            .map(|p| !self.lookup_procedure_entries_locked(&p, name).is_empty())
            .unwrap_or(false)
    }

    /// Drop a function without a durable DDL owner.
    pub fn drop_function(&self, name: &str, if_exists: bool) -> Result<bool> {
        let mut edit = self.begin_function_drop(name, if_exists)?;
        let existed = edit.previous.is_some();
        edit.settle(Some(true));
        Ok(existed)
    }

    /// Drop a procedure without a durable DDL owner.
    pub fn drop_procedure(&self, name: &str, if_exists: bool) -> Result<bool> {
        let mut edit = self.begin_procedure_drop(name, if_exists)?;
        let existed = edit.previous.is_some();
        edit.settle(Some(true));
        Ok(existed)
    }

    /// Rename all registered entries whose canonical base key matches `old_key`
    /// to `new_name` (updates in-memory map entries; durable persistence is
    /// coordinated by `EmbeddedDatabase::execute_routine_admin`).
    pub(crate) fn collect_and_rename_function_keys(
        &self,
        old_key: &str,
        new_name: &str,
    ) -> Result<Vec<(String, StoredFunction)>> {
        let mut functions = self
            .functions
            .write()
            .map_err(|e| Error::internal(format!("Failed to acquire function lock: {e}")))?;
        let old_base = old_key
            .split_once("@@")
            .map(|(b, _)| b)
            .unwrap_or(old_key)
            .to_lowercase();
        let new_base = new_name.to_lowercase();
        let mut matched_keys: Vec<String> = functions
            .keys()
            .filter(|k| {
                let kb = k.split_once("@@").map(|(b, _)| b).unwrap_or(k.as_str());
                kb == old_base
            })
            .cloned()
            .collect();
        matched_keys.sort();
        let mut moved = Vec::with_capacity(matched_keys.len());
        for old_k in matched_keys {
            if let Some(mut func) = functions.remove(&old_k) {
                super::routine_cache::forget(&func.body);
                func.name = new_name.to_string();
                let new_k = if let Some((_, sig)) = old_k.split_once("@@") {
                    self.has_function_overloads
                        .store(true, std::sync::atomic::Ordering::Release);
                    format!("{new_base}@@{sig}")
                } else {
                    new_base.clone()
                };
                functions.insert(new_k.clone(), func.clone());
                moved.push((old_k, func));
            }
        }
        Ok(moved)
    }

    /// List all function names
    pub fn list_functions(&self) -> Vec<String> {
        self.functions
            .read()
            .map(|f| f.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// List all procedure names
    pub fn list_procedures(&self) -> Vec<String> {
        self.procedures
            .read()
            .map(|p| p.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// Execute a stored function with arguments (scalar invocation).
    pub fn execute_function(
        &self,
        name: &str,
        args: &[Value],
        sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>>,
    ) -> Result<Value> {
        let (func, meta) = self
            .resolve_function_for_args(name, args)?
            .ok_or_else(|| Error::query_execution(format!("Function '{}' does not exist", name)))?;

        let effective_args = build_effective_function_args(&func.name, &func.params, args)?;
        let span = super::procedural::trace::TraceSpanGuard::enter(|| {
            format!(
                "-> CALL FUNCTION {}({})",
                func.name,
                super::procedural::trace::preview_args(&effective_args)
            )
        });
        if meta.strict_on_null && effective_args.iter().any(|v| matches!(v, Value::Null)) {
            if let Some(s) = span {
                s.finish(|us| format!("<- EXIT FUNCTION {} => NULL (STRICT short-circuit, {us} us)", func.name));
            }
            return Ok(Value::Null);
        }

        let res = match func.language.to_lowercase().as_str() {
            "sql" => self.execute_sql_function(&func, &meta, &effective_args, sql_executor),
            "plpgsql" => self.execute_plpgsql_function(&func, &meta, &effective_args, sql_executor),
            lang => Err(Error::query_execution(format!(
                "Unsupported function language: {}",
                lang
            ))),
        };
        if let Some(s) = span {
            s.finish(|us| match &res {
                Ok(val) => format!(
                    "<- EXIT FUNCTION {} => {} ({us} us)",
                    func.name,
                    super::procedural::trace::preview_value(val)
                ),
                Err(err) => format!("!! ERROR FUNCTION {}: {err} ({us} us)", func.name),
            });
        }
        res
    }

    /// Execute a set-returning or composite-OUT stored function, returning its output rows.
    pub fn execute_set_function(
        &self,
        name: &str,
        args: &[Value],
        expected_cols: Option<&[(String, DataType)]>,
        sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>>,
    ) -> Result<Vec<Vec<Value>>> {
        let (func, meta) = self
            .resolve_function_for_args(name, args)?
            .ok_or_else(|| Error::query_execution(format!("Function '{}' does not exist", name)))?;

        let effective_args = build_effective_function_args(&func.name, &func.params, args)?;
        let span = super::procedural::trace::TraceSpanGuard::enter(|| {
            format!(
                "-> CALL FUNCTION {}({})",
                func.name,
                super::procedural::trace::preview_args(&effective_args)
            )
        });
        if meta.strict_on_null && effective_args.iter().any(|v| matches!(v, Value::Null)) {
            if let Some(s) = span {
                s.finish(|us| {
                    format!(
                        "<- EXIT FUNCTION {} => rows=0 (STRICT short-circuit, {us} us)",
                        func.name
                    )
                });
            }
            return Ok(Vec::new());
        }

        let res = match func.language.to_lowercase().as_str() {
            "sql" => self.execute_sql_set_function(&func, &meta, &effective_args, sql_executor),
            "plpgsql" => self.execute_plpgsql_set_function(&func, &meta, &effective_args, expected_cols, sql_executor),
            lang => Err(Error::query_execution(format!(
                "Unsupported function language: {}",
                lang
            ))),
        };
        if let Some(s) = span {
            s.finish(|us| match &res {
                Ok(rows) => format!("<- EXIT FUNCTION {} => rows={} ({us} us)", func.name, rows.len()),
                Err(err) => format!("!! ERROR FUNCTION {}: {err} ({us} us)", func.name),
            });
        }
        res
    }

    /// Execute a SQL language function (single- or multi-statement).
    fn execute_sql_function(
        &self,
        func: &StoredFunction,
        meta: &super::procedural::meta::RoutineMeta,
        args: &[Value],
        mut sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>>,
    ) -> Result<Value> {
        let in_params: Vec<FunctionParam> = func
            .params
            .iter()
            .filter(|p| p.mode != ParamMode::Out)
            .cloned()
            .collect();
        let raw_body = super::procedural::meta::unpack_body(&func.body).0;
        let body = interpolate_sql_placeholders(raw_body, |ph| resolve_from_args(&in_params, args, ph));

        let _forbid_txn = super::procedural::runtime::forbid_txn_control();
        let stmts = split_sql_statements(&body);
        let last_rows = if stmts.is_empty() {
            sql_executor(&body)?
        } else {
            let mut rows = Vec::new();
            for stmt_sql in stmts {
                rows = sql_executor(stmt_sql)?;
            }
            rows
        };

        if matches!(meta.return_shape, super::procedural::meta::RoutineReturnShape::Void) {
            return Ok(Value::Null);
        }
        if let super::procedural::meta::RoutineReturnShape::CompositeOut(ref cols) = meta.return_shape {
            if let Some(first_row) = last_rows.first() {
                return Ok(format_composite_row(first_row, cols.len()));
            }
            return Ok(Value::Null);
        }
        if matches!(
            meta.return_shape,
            super::procedural::meta::RoutineReturnShape::CompositeType(_)
        ) {
            let cols = default_srf_columns_from_meta(func, meta);
            let width = cols.len().max(last_rows.first().map_or(0, Vec::len));
            if cols.len() > 1 || last_rows.first().is_some_and(|r| r.len() > 1) {
                if let Some(first_row) = last_rows.first() {
                    return Ok(format_composite_row(first_row, width));
                }
                return Ok(Value::Null);
            }
        }

        let raw_val = last_rows
            .first()
            .and_then(|r| r.first())
            .cloned()
            .unwrap_or(Value::Null);
        let poly_ret = resolve_polymorphic_return_type(meta, &func.params, args);
        cast_optional_return(raw_val, poly_ret.as_ref().or(func.return_type.as_ref()))
    }

    /// Execute a SQL language set-returning function (single- or multi-statement).
    fn execute_sql_set_function(
        &self,
        func: &StoredFunction,
        meta: &super::procedural::meta::RoutineMeta,
        args: &[Value],
        mut sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>>,
    ) -> Result<Vec<Vec<Value>>> {
        let in_params: Vec<FunctionParam> = func
            .params
            .iter()
            .filter(|p| p.mode != ParamMode::Out)
            .cloned()
            .collect();
        let raw_body = super::procedural::meta::unpack_body(&func.body).0;
        let body = interpolate_sql_placeholders(raw_body, |ph| resolve_from_args(&in_params, args, ph));

        let _forbid_txn = super::procedural::runtime::forbid_txn_control();
        let stmts = split_sql_statements(&body);
        let mut last_rows = if stmts.is_empty() {
            sql_executor(&body)?
        } else {
            let mut rows = Vec::new();
            for stmt_sql in stmts {
                rows = sql_executor(stmt_sql)?;
            }
            rows
        };
        if matches!(
            meta.return_shape,
            super::procedural::meta::RoutineReturnShape::CompositeType(_)
        ) && last_rows.len() > 1
        {
            last_rows.truncate(1);
        }
        Ok(last_rows)
    }

    /// Refuse a PL/pgSQL FUNCTION body that contains a construct this engine
    /// cannot run in a function (`PRINT` or `CALL`), instead of running it and
    /// returning a wrong answer.
    pub(crate) fn reject_unevaluable_constructs(func_name: &str, block: &ProceduralBlock) -> Result<()> {
        let refuse = |construct: &str| -> Error {
            Error::query_execution(format!(
                "Function '{}' was NOT executed: its PL/pgSQL body uses {}, which HeliosDB Nano \
                 does not run inside a function. Supported in a PL/pgSQL function body: SQL \
                 statements, `SELECT … INTO <var>`, PERFORM, `:=` assignments, DECLARE defaults, \
                 IF/ELSIF/ELSE, CASE, LOOP, WHILE, REPEAT, FOR, FOREACH, EXIT, CONTINUE, RETURN, \
                 RETURN NEXT, RETURN QUERY, RAISE, ASSERT, GET DIAGNOSTICS, EXECUTE, cursor \
                 variables, EXCEPTION handlers and nested BEGIN/END blocks.",
                func_name, construct
            ))
        };
        Self::reject_unevaluable_block(&refuse, block)
    }

    fn reject_unevaluable_block(refuse: &dyn Fn(&str) -> Error, block: &ProceduralBlock) -> Result<()> {
        Self::reject_unevaluable_statements(refuse, &block.statements)?;
        for handler in &block.exception_handlers {
            Self::reject_unevaluable_statements(refuse, &handler.body)?;
        }
        for handler in &block.continue_handlers {
            Self::reject_unevaluable_statements(refuse, &handler.body)?;
        }
        Ok(())
    }

    /// Statement-level half of [`FunctionRegistry::reject_unevaluable_constructs`].
    ///
    /// Written as an EXHAUSTIVE allow-list on purpose: there is NO catch-all
    /// `_` arm, so a `ProceduralStatement` variant added later is a compile
    /// error here rather than being silently admitted as evaluable.
    fn reject_unevaluable_statements(refuse: &dyn Fn(&str) -> Error, statements: &[ProceduralStatement]) -> Result<()> {
        for stmt in statements {
            match stmt {
                ProceduralStatement::Execute { .. }
                | ProceduralStatement::SelectInto { .. }
                | ProceduralStatement::Raise { .. }
                | ProceduralStatement::Assert { .. }
                | ProceduralStatement::GetDiagnostics { .. }
                | ProceduralStatement::ExecuteDynamic { .. }
                | ProceduralStatement::OpenCursor { .. }
                | ProceduralStatement::FetchCursor { .. }
                | ProceduralStatement::CloseCursor { .. }
                | ProceduralStatement::Null
                | ProceduralStatement::Return { .. }
                | ProceduralStatement::ReturnNext { .. }
                | ProceduralStatement::ReturnQuery { .. }
                | ProceduralStatement::ReturnQueryExecute { .. }
                | ProceduralStatement::Assignment { .. }
                | ProceduralStatement::Exit { .. }
                | ProceduralStatement::Continue { .. } => {}
                ProceduralStatement::Block(inner) => Self::reject_unevaluable_block(refuse, inner)?,
                ProceduralStatement::If {
                    then_block,
                    elsif_branches,
                    else_block,
                    ..
                } => {
                    Self::reject_unevaluable_statements(refuse, then_block)?;
                    for (_, branch) in elsif_branches {
                        Self::reject_unevaluable_statements(refuse, branch)?;
                    }
                    if let Some(branch) = else_block {
                        Self::reject_unevaluable_statements(refuse, branch)?;
                    }
                }
                ProceduralStatement::Case {
                    when_branches,
                    else_block,
                }
                | ProceduralStatement::SimpleCase {
                    when_branches,
                    else_block,
                    ..
                } => {
                    for (_, branch) in when_branches {
                        Self::reject_unevaluable_statements(refuse, branch)?;
                    }
                    if let Some(branch) = else_block {
                        Self::reject_unevaluable_statements(refuse, branch)?;
                    }
                }
                ProceduralStatement::Loop { body, .. }
                | ProceduralStatement::While { body, .. }
                | ProceduralStatement::Repeat { body, .. }
                | ProceduralStatement::ForNumeric { body, .. }
                | ProceduralStatement::ForQuery { body, .. }
                | ProceduralStatement::ForExecute { body, .. }
                | ProceduralStatement::ForEachArray { body, .. } => {
                    Self::reject_unevaluable_statements(refuse, body)?;
                }
                ProceduralStatement::Print { .. } => return Err(refuse("a PRINT statement")),
                ProceduralStatement::Call { .. } => {}
            }
        }
        Ok(())
    }

    /// Execute a PL/pgSQL function in scalar position.
    fn execute_plpgsql_function(
        &self,
        func: &StoredFunction,
        meta: &super::procedural::meta::RoutineMeta,
        args: &[Value],
        sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>>,
    ) -> Result<Value> {
        let block = super::routine_cache::parsed_block(&func.body)
            .map_err(|e| Error::query_execution(format!("Failed to parse function body: {}", e)))?;

        Self::reject_unevaluable_constructs(&func.name, &block)?;
        super::procedural::meta::validate_function_return_shape(&func.name, &func.params, meta, &block)?;

        let schema = Arc::new(crate::Schema { columns: vec![] });
        let evaluator = Evaluator::new(schema);
        let mut ctx = ExecutionContext::new(&evaluator, sql_executor);
        self.apply_procedural_limits(&mut ctx);
        ctx.set_routine_name(&func.name);
        ctx.disallow_txn_control = true;
        let _forbid_txn = super::procedural::runtime::forbid_txn_control();
        ctx.keep_returned_cursor = matches!(
            meta.return_shape,
            super::procedural::meta::RoutineReturnShape::RefCursor
        );
        if meta.return_shape.is_set_returning() {
            ctx.srf_columns = Some(default_srf_columns_from_meta(func, meta));
        }

        bind_plpgsql_params(&mut ctx, &evaluator, &func.params, args, None)?;
        for (idx, elem_type) in &meta.composite_array_params {
            if let Some(p) = func.params.get(*idx) {
                if !p.name.is_empty() {
                    ctx.register_composite_array_var(&p.name, elem_type);
                }
            }
        }
        ctx.positional_params = args.to_vec();

        ProceduralExecutor::execute_routine(&block, &mut ctx)?;

        if matches!(meta.return_shape, super::procedural::meta::RoutineReturnShape::Void) {
            return Ok(Value::Null);
        }
        if let super::procedural::meta::RoutineReturnShape::CompositeOut(ref cols) = meta.return_shape {
            let mut vals = Vec::with_capacity(cols.len());
            for (col_name, _) in cols {
                let v = ctx
                    .scope
                    .find(col_name, false)
                    .map(|(_, var)| var.value.clone())
                    .unwrap_or(Value::Null);
                vals.push(v);
            }
            return Ok(format_composite_row(&vals, cols.len()));
        }
        if meta.return_shape.is_set_returning() {
            if let Some(first_row) = ctx.result_rows.first() {
                if first_row.len() <= 1 {
                    return Ok(first_row.first().cloned().unwrap_or(Value::Null));
                }
                return Ok(format_composite_row(first_row, first_row.len()));
            }
            return Ok(Value::Null);
        }
        // Single OUT or INOUT parameter returns that parameter's final value when no RETURN value was given.
        if ctx.return_value.is_none() {
            let out_params: Vec<&FunctionParam> = func
                .params
                .iter()
                .filter(|p| matches!(p.mode, ParamMode::Out | ParamMode::InOut))
                .collect();
            if let [single_out] = out_params.as_slice() {
                let v = ctx
                    .scope
                    .find(&single_out.name, false)
                    .map(|(_, var)| var.value.clone())
                    .unwrap_or(Value::Null);
                return cast_optional_return(v, func.return_type.as_ref());
            }
        }

        let poly_ret = resolve_polymorphic_return_type(meta, &func.params, args);
        cast_optional_return(
            ctx.return_value.unwrap_or(Value::Null),
            poly_ret.as_ref().or(func.return_type.as_ref()),
        )
    }

    /// Execute a PL/pgSQL set-returning or composite-OUT function, returning all emitted rows.
    fn execute_plpgsql_set_function(
        &self,
        func: &StoredFunction,
        meta: &super::procedural::meta::RoutineMeta,
        args: &[Value],
        expected_cols: Option<&[(String, DataType)]>,
        sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>>,
    ) -> Result<Vec<Vec<Value>>> {
        let block = super::routine_cache::parsed_block(&func.body)
            .map_err(|e| Error::query_execution(format!("Failed to parse function body: {}", e)))?;

        Self::reject_unevaluable_constructs(&func.name, &block)?;
        super::procedural::meta::validate_function_return_shape(&func.name, &func.params, meta, &block)?;

        let cols = expected_cols
            .map(|c| c.to_vec())
            .unwrap_or_else(|| default_srf_columns_from_meta(func, meta));

        let schema = Arc::new(crate::Schema { columns: vec![] });
        let evaluator = Evaluator::new(schema);
        let mut ctx = ExecutionContext::new(&evaluator, sql_executor);
        self.apply_procedural_limits(&mut ctx);
        ctx.set_routine_name(&func.name);
        ctx.disallow_txn_control = true;
        let _forbid_txn = super::procedural::runtime::forbid_txn_control();
        if meta.return_shape.is_set_returning() {
            ctx.srf_columns = Some(cols.clone());
        }

        let table_vars = matches!(meta.return_shape, super::procedural::meta::RoutineReturnShape::Table(_))
            .then_some(cols.as_slice());
        bind_plpgsql_params(&mut ctx, &evaluator, &func.params, args, table_vars)?;
        for (idx, elem_type) in &meta.composite_array_params {
            if let Some(p) = func.params.get(*idx) {
                if !p.name.is_empty() {
                    ctx.register_composite_array_var(&p.name, elem_type);
                }
            }
        }
        ctx.positional_params = args.to_vec();

        ProceduralExecutor::execute_routine(&block, &mut ctx)?;

        if let super::procedural::meta::RoutineReturnShape::CompositeOut(ref out_cols) = meta.return_shape {
            let mut row = Vec::with_capacity(out_cols.len());
            for (col_name, _) in out_cols {
                let v = ctx
                    .scope
                    .find(col_name, false)
                    .map(|(_, var)| var.value.clone())
                    .unwrap_or(Value::Null);
                row.push(v);
            }
            return Ok(vec![row]);
        }
        if matches!(
            meta.return_shape,
            super::procedural::meta::RoutineReturnShape::CompositeType(_)
        ) && ctx.result_rows.is_empty()
        {
            if let Some(val) = ctx.return_value {
                let row = match val {
                    Value::Null => vec![Value::Null; cols.len()],
                    Value::String(ref s) if s.starts_with('(') && s.ends_with(')') => {
                        parse_composite_row(s, cols.len())
                    }
                    other => {
                        let mut r = vec![other];
                        r.resize(cols.len(), Value::Null);
                        r
                    }
                };
                return Ok(vec![row]);
            }
            return Ok(Vec::new());
        }

        Ok(ctx.result_rows)
    }

    /// Execute a stored procedure with arguments.
    pub fn execute_procedure(
        &self,
        name: &str,
        args: &[Value],
        sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>>,
    ) -> Result<()> {
        let _ = self.execute_procedure_with_outs(name, args, sql_executor)?;
        Ok(())
    }

    /// Execute a stored procedure and return `(param_index, param_name, final_value)` for all
    /// `OUT` and `INOUT` parameters.
    pub fn execute_procedure_with_outs(
        &self,
        name: &str,
        args: &[Value],
        sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>>,
    ) -> Result<Vec<(usize, String, Value)>> {
        let (proc, _meta) = self
            .resolve_procedure_for_args(name, args)?
            .ok_or_else(|| Error::query_execution(format!("Procedure '{}' does not exist", name)))?;

        let span = super::procedural::trace::TraceSpanGuard::enter(|| {
            format!(
                "-> CALL PROCEDURE {}({})",
                proc.name,
                super::procedural::trace::preview_args(args)
            )
        });
        let res = match proc.language.to_lowercase().as_str() {
            "sql" => {
                self.execute_sql_procedure(&proc, args, sql_executor)?;
                Ok(Vec::new())
            }
            "plpgsql" => self.execute_plpgsql_procedure(&proc, args, sql_executor),
            lang => Err(Error::query_execution(format!(
                "Unsupported procedure language: {}",
                lang
            ))),
        };
        if let Some(s) = span {
            s.finish(|us| match &res {
                Ok(outs) if outs.is_empty() => format!("<- EXIT PROCEDURE {} ({us} us)", proc.name),
                Ok(outs) => format!("<- EXIT PROCEDURE {} => outs={} ({us} us)", proc.name, outs.len()),
                Err(err) => format!("!! ERROR PROCEDURE {}: {err} ({us} us)", proc.name),
            });
        }
        res
    }

    /// Execute a SQL language procedure (single- or multi-statement).
    fn execute_sql_procedure(
        &self,
        proc: &StoredProcedure,
        args: &[Value],
        mut sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>>,
    ) -> Result<()> {
        let raw_body = super::procedural::meta::unpack_body(&proc.body).0;
        let effective_args = build_effective_procedure_args(&proc.params, args)?;
        let body = interpolate_sql_placeholders(raw_body, |ph| resolve_from_args(&proc.params, &effective_args, ph));

        let _forbid_txn = super::procedural::runtime::forbid_txn_control();
        let stmts = split_sql_statements(&body);
        if stmts.is_empty() {
            sql_executor(&body)?;
        } else {
            for stmt_sql in stmts {
                sql_executor(stmt_sql)?;
            }
        }
        Ok(())
    }

    /// Execute a PL/pgSQL procedure and collect any `OUT` / `INOUT` parameter values.
    fn execute_plpgsql_procedure(
        &self,
        proc: &StoredProcedure,
        args: &[Value],
        sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>>,
    ) -> Result<Vec<(usize, String, Value)>> {
        let block = super::routine_cache::parsed_block(&proc.body)
            .map_err(|e| Error::query_execution(format!("Failed to parse procedure body: {}", e)))?;
        let (_, meta) = super::procedural::meta::unpack_body(&proc.body);

        let schema = Arc::new(crate::Schema { columns: vec![] });
        let evaluator = Evaluator::new(schema);
        let mut ctx = ExecutionContext::new(&evaluator, sql_executor);
        self.apply_procedural_limits(&mut ctx);
        ctx.set_routine_name(&proc.name);
        ctx.capture_unbound_selects =
            meta.mysql.is_some() && super::procedural::host_channel::call_result_sets_enabled();

        let all_slots_supplied = !proc.params.is_empty()
            && args.len() == proc.params.len()
            && proc.params.iter().any(|p| p.mode == ParamMode::Out);

        let mut pos_args = Vec::with_capacity(args.len().max(proc.params.len()));
        let mut in_idx = 0usize;
        for (slot_idx, param) in proc.params.iter().enumerate() {
            let value = if all_slots_supplied {
                match param.mode {
                    ParamMode::Out => Value::Null,
                    ParamMode::In | ParamMode::InOut => args.get(slot_idx).cloned().unwrap_or(Value::Null),
                }
            } else if param.mode == ParamMode::Out {
                Value::Null
            } else if let Some(supplied) = args.get(in_idx) {
                in_idx += 1;
                supplied.clone()
            } else if let Some(ref default) = param.default {
                in_idx += 1;
                evaluator.evaluate(default, &crate::Tuple::new(vec![]))?
            } else {
                in_idx += 1;
                Value::Null
            };
            pos_args.push(value.clone());
            if !param.name.is_empty() {
                ctx.scope.declare(
                    param.name.clone(),
                    super::procedural::Variable {
                        value,
                        data_type: Some(param.data_type.clone()),
                        is_constant: false,
                        not_null: false,
                    },
                )?;
            }
        }
        // Preserve any extra positional arguments passed beyond `proc.params`.
        if !all_slots_supplied && args.len() > in_idx {
            if let Some(rest) = args.get(in_idx..) {
                pos_args.extend_from_slice(rest);
            }
        }

        for (idx, elem_type) in &meta.composite_array_params {
            if let Some(p) = proc.params.get(*idx) {
                if !p.name.is_empty() {
                    ctx.register_composite_array_var(&p.name, elem_type);
                }
            }
        }

        ctx.positional_params = if pos_args.is_empty() { args.to_vec() } else { pos_args };

        ProceduralExecutor::execute_routine(&block, &mut ctx)?;

        let mut outs = Vec::new();
        for (idx, param) in proc.params.iter().enumerate() {
            if matches!(param.mode, ParamMode::Out | ParamMode::InOut) {
                let val = ctx
                    .scope
                    .find(&param.name, false)
                    .map(|(_, var)| var.value.clone())
                    .unwrap_or(Value::Null);
                outs.push((idx, param.name.clone(), val));
            }
        }
        Ok(outs)
    }

    /// Run an anonymous PL/pgSQL block (`DO`): a procedure with no name and
    /// no parameters, under the same loop and statement-time limits.
    pub fn execute_anonymous_block(
        &self,
        block: &ProceduralBlock,
        sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>>,
    ) -> Result<()> {
        let span = super::procedural::trace::TraceSpanGuard::enter(|| "-> CALL DO BLOCK".to_string());
        let schema = Arc::new(crate::Schema { columns: vec![] });
        let evaluator = Evaluator::new(schema);
        let mut ctx = ExecutionContext::new(&evaluator, sql_executor);
        self.apply_procedural_limits(&mut ctx);
        let res = ProceduralExecutor::execute_routine(block, &mut ctx);
        if let Some(s) = span {
            s.finish(|us| match &res {
                Ok(()) => format!("<- EXIT DO BLOCK ({us} us)"),
                Err(err) => format!("!! ERROR DO BLOCK: {err} ({us} us)"),
            });
        }
        res
    }
}

fn build_effective_function_args(name: &str, params: &[FunctionParam], args: &[Value]) -> Result<Vec<Value>> {
    let in_params: Vec<&FunctionParam> = params.iter().filter(|p| p.mode != ParamMode::Out).collect();
    let required_count = in_params.iter().filter(|p| p.default.is_none()).count();
    if args.len() < required_count {
        return Err(Error::query_execution(format!(
            "Function '{}' requires at least {} arguments, got {}",
            name,
            required_count,
            args.len()
        )));
    }
    if args.len() > in_params.len() {
        return Err(Error::query_execution(format!(
            "Function '{}' accepts at most {} arguments, got {}",
            name,
            in_params.len(),
            args.len()
        )));
    }
    if args.len() == in_params.len() {
        return Ok(args.to_vec());
    }
    let eval = Evaluator::new(Arc::new(crate::Schema { columns: vec![] }));
    let empty_tuple = crate::Tuple::new(vec![]);
    let mut out = Vec::with_capacity(in_params.len());
    for (idx, param) in in_params.iter().enumerate() {
        if let Some(supplied) = args.get(idx) {
            out.push(supplied.clone());
        } else if let Some(ref def_expr) = param.default {
            out.push(eval.evaluate(def_expr, &empty_tuple)?);
        } else {
            out.push(Value::Null);
        }
    }
    Ok(out)
}

fn build_effective_procedure_args(params: &[FunctionParam], args: &[Value]) -> Result<Vec<Value>> {
    if args.len() >= params.len() {
        return Ok(args.to_vec());
    }
    let eval = Evaluator::new(Arc::new(crate::Schema { columns: vec![] }));
    let empty_tuple = crate::Tuple::new(vec![]);
    let mut out = Vec::with_capacity(params.len());
    for (idx, param) in params.iter().enumerate() {
        if let Some(supplied) = args.get(idx) {
            out.push(supplied.clone());
        } else if let Some(ref def_expr) = param.default {
            out.push(eval.evaluate(def_expr, &empty_tuple)?);
        } else {
            break;
        }
    }
    Ok(out)
}

fn bind_plpgsql_params(
    ctx: &mut ExecutionContext<'_>,
    evaluator: &Evaluator,
    params: &[FunctionParam],
    in_args: &[Value],
    table_cols: Option<&[(String, DataType)]>,
) -> Result<()> {
    let mut in_idx = 0usize;
    for param in params {
        let value = if param.mode == ParamMode::Out {
            Value::Null
        } else {
            let raw = if let Some(v) = in_args.get(in_idx) {
                v.clone()
            } else if let Some(ref default) = param.default {
                evaluator.evaluate(default, &crate::Tuple::new(vec![]))?
            } else {
                Value::Null
            };
            in_idx += 1;
            raw
        };
        if !param.name.is_empty() {
            ctx.scope.declare(
                param.name.clone(),
                super::procedural::Variable {
                    value,
                    data_type: Some(param.data_type.clone()),
                    is_constant: false,
                    not_null: false,
                },
            )?;
        }
    }
    if let Some(cols) = table_cols {
        for (col_name, dt) in cols {
            if !col_name.is_empty() && ctx.scope.find(col_name, false).is_none() {
                ctx.scope.declare(
                    col_name.clone(),
                    super::procedural::Variable {
                        value: Value::Null,
                        data_type: Some(dt.clone()),
                        is_constant: false,
                        not_null: false,
                    },
                )?;
            }
        }
    }
    Ok(())
}

fn default_srf_columns_from_meta(
    func: &StoredFunction,
    meta: &super::procedural::meta::RoutineMeta,
) -> Vec<(String, DataType)> {
    match &meta.return_shape {
        super::procedural::meta::RoutineReturnShape::Table(cols)
        | super::procedural::meta::RoutineReturnShape::CompositeOut(cols) => cols.clone(),
        super::procedural::meta::RoutineReturnShape::SetOfScalar(dt) => {
            vec![(func.name.clone(), dt.clone())]
        }
        super::procedural::meta::RoutineReturnShape::SetOfTable(_)
        | super::procedural::meta::RoutineReturnShape::CompositeType(_) => super::procedural::srf::resolve_srf_columns(
            func,
            meta,
            &super::procedural::srf::DecodedColumnAlias::default(),
        )
        .unwrap_or_default(),
        _ => Vec::new(),
    }
}

fn cast_optional_return(val: Value, return_type: Option<&DataType>) -> Result<Value> {
    match (&val, return_type) {
        (Value::Null, _) | (_, None) => Ok(val),
        (_, Some(dt)) => {
            let eval = Evaluator::new(Arc::new(crate::Schema { columns: vec![] }));
            eval.cast_value(val, dt)
        }
    }
}

pub(crate) fn format_composite_row(values: &[Value], width: usize) -> Value {
    let mut out = String::from("(");
    for idx in 0..width {
        if idx > 0 {
            out.push(',');
        }
        match values.get(idx).unwrap_or(&Value::Null) {
            Value::Null => {}
            Value::String(s) => {
                let needs_quotes = s.is_empty()
                    || s.chars()
                        .any(|c| matches!(c, ',' | '(' | ')' | '"' | '\\') || c.is_whitespace());
                if needs_quotes {
                    out.push('"');
                    for ch in s.chars() {
                        if ch == '"' || ch == '\\' {
                            out.push('\\');
                        }
                        out.push(ch);
                    }
                    out.push('"');
                } else {
                    out.push_str(s);
                }
            }
            other => out.push_str(&other.to_string()),
        }
    }
    out.push(')');
    Value::String(out)
}

pub(crate) fn parse_composite_row(raw: &str, width: usize) -> Vec<Value> {
    let inner = raw.strip_prefix('(').and_then(|s| s.strip_suffix(')')).unwrap_or(raw);
    let mut out = Vec::with_capacity(width);
    let mut chars = inner.chars().peekable();
    loop {
        if chars.peek() == Some(&'"') {
            chars.next();
            let mut buf = String::new();
            while let Some(ch) = chars.next() {
                if ch == '\\' {
                    if let Some(esc) = chars.next() {
                        buf.push(esc);
                    }
                } else if ch == '"' {
                    if chars.peek() == Some(&'"') {
                        chars.next();
                        buf.push('"');
                    } else {
                        break;
                    }
                } else {
                    buf.push(ch);
                }
            }
            out.push(Value::String(buf));
            match chars.next() {
                Some(',') => continue,
                _ => break,
            }
        }
        let mut buf = String::new();
        let mut ended_with_comma = false;
        for ch in chars.by_ref() {
            if ch == ',' {
                ended_with_comma = true;
                break;
            }
            buf.push(ch);
        }
        if buf.is_empty() {
            out.push(Value::Null);
        } else {
            out.push(Value::String(buf));
        }
        if !ended_with_comma {
            break;
        }
    }
    if width > 0 {
        out.resize(width, Value::Null);
    }
    out
}

fn split_sql_statements(sql: &str) -> Vec<&str> {
    let toks = super::sql_scan::tokens(sql);
    let mut stmts = Vec::new();
    let mut start = 0usize;
    for tok in &toks {
        if tok.depth == 0 && tok.is_punct(sql, ';') {
            if let Some(piece) = sql.get(start..tok.start) {
                let trimmed = piece.trim();
                if !trimmed.is_empty() {
                    stmts.push(trimmed);
                }
            }
            start = tok.end;
        }
    }
    if let Some(tail) = sql.get(start..) {
        let trimmed = tail.trim();
        if !trimmed.is_empty() {
            stmts.push(trimmed);
        }
    }
    stmts
}

impl Default for FunctionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Resolve one placeholder from a routine's declared parameters and the call's arguments.
///
/// Shared by the `LANGUAGE sql` function and procedure paths. Behavioural contract,
/// unchanged from the `String::replace` implementation this replaced:
///
/// * positional indices range over the ARGUMENTS, not the declared parameters, so a
///   caller who passes more arguments than the routine declares can still reference the
///   extras as `$N`;
/// * a named reference resolves only when an argument was actually supplied for that
///   parameter — a reference to a defaulted-but-unsupplied parameter stays verbatim and
///   errors downstream, because this path has never evaluated parameter defaults;
/// * name matching is exact-case (PostgreSQL folds unquoted identifiers; Nano does not);
/// * a body that never mentions a parameter silently discards the argument.
fn resolve_from_args(params: &[FunctionParam], args: &[Value], ph: Placeholder<'_>) -> Option<String> {
    match ph {
        // `checked_sub` — not `args.get(n - 1)`, which would underflow-panic on `$0`.
        Placeholder::Positional(n) => n.checked_sub(1).and_then(|i| args.get(i)).map(value_to_sql_literal),
        Placeholder::Named(name) => params
            .iter()
            .position(|p| p.name == name)
            .and_then(|i| args.get(i))
            .map(value_to_sql_literal),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn test_register_function() {
        let registry = FunctionRegistry::new();

        let func = StoredFunction {
            name: "add_numbers".to_string(),
            or_replace: false,
            params: vec![
                FunctionParam {
                    name: "a".to_string(),
                    data_type: DataType::Int4,
                    mode: ParamMode::In,
                    default: None,
                },
                FunctionParam {
                    name: "b".to_string(),
                    data_type: DataType::Int4,
                    mode: ParamMode::In,
                    default: None,
                },
            ],
            return_type: Some(DataType::Int4),
            body: "SELECT $1 + $2".to_string(),
            language: "sql".to_string(),
            volatility: Some("IMMUTABLE".to_string()),
            created_at: 0,
        };

        registry.register_function(func).unwrap();
        assert!(registry.function_exists("add_numbers"));
        assert!(registry.function_exists("ADD_NUMBERS")); // case insensitive
    }

    #[test]
    fn test_duplicate_function_error() {
        let registry = FunctionRegistry::new();

        let func = StoredFunction {
            name: "my_func".to_string(),
            or_replace: false,
            params: vec![],
            return_type: Some(DataType::Int4),
            body: "SELECT 1".to_string(),
            language: "sql".to_string(),
            volatility: None,
            created_at: 0,
        };

        registry.register_function(func.clone()).unwrap();

        // Second registration should fail
        let result = registry.register_function(func);
        assert!(result.is_err());
    }

    #[test]
    fn test_or_replace() {
        let registry = FunctionRegistry::new();

        let func1 = StoredFunction {
            name: "my_func".to_string(),
            or_replace: false,
            params: vec![],
            return_type: Some(DataType::Int4),
            body: "SELECT 1".to_string(),
            language: "sql".to_string(),
            volatility: None,
            created_at: 0,
        };

        registry.register_function(func1).unwrap();

        let func2 = StoredFunction {
            name: "my_func".to_string(),
            or_replace: true,
            params: vec![],
            return_type: Some(DataType::Int4),
            body: "SELECT 2".to_string(),
            language: "sql".to_string(),
            volatility: None,
            created_at: 0,
        };

        // Should succeed with or_replace
        registry.register_function(func2).unwrap();

        let stored = registry.get_function("my_func").unwrap();
        assert_eq!(stored.body, "SELECT 2");
    }

    #[test]
    fn test_drop_function() {
        let registry = FunctionRegistry::new();

        let func = StoredFunction {
            name: "to_drop".to_string(),
            or_replace: false,
            params: vec![],
            return_type: Some(DataType::Int4),
            body: "SELECT 1".to_string(),
            language: "sql".to_string(),
            volatility: None,
            created_at: 0,
        };

        registry.register_function(func).unwrap();
        assert!(registry.function_exists("to_drop"));

        registry.drop_function("to_drop", false).unwrap();
        assert!(!registry.function_exists("to_drop"));
    }

    #[test]
    fn test_execute_sql_function() {
        let registry = FunctionRegistry::new();

        let func = StoredFunction {
            name: "double_it".to_string(),
            or_replace: false,
            params: vec![FunctionParam {
                name: "x".to_string(),
                data_type: DataType::Int4,
                mode: ParamMode::In,
                default: None,
            }],
            return_type: Some(DataType::Int4),
            body: "SELECT $1 * 2".to_string(),
            language: "sql".to_string(),
            volatility: Some("IMMUTABLE".to_string()),
            created_at: 0,
        };

        registry.register_function(func).unwrap();

        // Mock SQL executor
        let result = registry
            .execute_function("double_it", &[Value::Int4(21)], |sql| {
                // The SQL should be "SELECT 21 * 2"
                assert!(sql.contains("21"));
                Ok(vec![vec![Value::Int4(42)]])
            })
            .unwrap();

        assert_eq!(result, Value::Int4(42));
    }
}

#[cfg(all(test, feature = "internal-tests"))]
#[path = "routine_outcome_guard_tests.rs"]
mod routine_outcome_guard_tests;

#[cfg(all(test, feature = "internal-tests"))]
#[path = "routine_lookup_fence_tests.rs"]
mod routine_lookup_fence_tests;

#[cfg(all(test, feature = "internal-tests"))]
#[path = "routine_bridge_owner_tests.rs"]
mod routine_bridge_owner_tests;

#[cfg(all(test, feature = "internal-tests"))]
#[path = "routine_trigger_lookup_tests.rs"]
mod routine_trigger_lookup_tests;
