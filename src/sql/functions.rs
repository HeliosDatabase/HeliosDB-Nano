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

/// Registry for user-defined functions and procedures
pub struct FunctionRegistry {
    /// Stored functions
    functions: Arc<RwLock<HashMap<String, StoredFunction>>>,
    /// Stored procedures
    procedures: Arc<RwLock<HashMap<String, StoredProcedure>>>,
    /// Only unresolved native outcomes populate this cold writer fence.
    /// Read/query paths keep their original map lookup and allocation cost.
    unavailable: RwLock<HashMap<&'static str, HashSet<String>>>,
    /// `[procedural] max_loop_iterations` (0 = unlimited).
    max_loop_iterations: std::sync::atomic::AtomicU64,
    /// `[storage] statement_timeout_ms` for routine loops (0 = none).
    default_statement_timeout_ms: std::sync::atomic::AtomicU64,
}

impl FunctionRegistry {
    /// Create a new function registry
    pub fn new() -> Self {
        Self {
            functions: Arc::new(RwLock::new(HashMap::new())),
            procedures: Arc::new(RwLock::new(HashMap::new())),
            unavailable: RwLock::new(HashMap::new()),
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
        let name = func.name.to_lowercase();
        self.check_routine_available("function", &name)?;
        if entries.contains_key(&name) && !func.or_replace {
            return Err(Error::query_execution(format!(
                "Function '{}' already exists",
                func.name
            )));
        }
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

    /// Load a function definition read back from durable storage.
    ///
    /// Deliberately NOT `register_function`: loading is not user DDL. The
    /// open-time loader replays whatever `meta:function:<name>` records survived
    /// the last shutdown, and every one of them was already accepted once — so
    /// the `or_replace` "already exists" gate must not fire (it would make the
    /// SECOND record for a name fail on a re-open, or make a reload after a
    /// partial load error out). Same key derivation as `register_function`:
    /// lowercase name, no signature (no overloading — see the module docs).
    pub fn load_function(&self, func: StoredFunction) -> Result<()> {
        let mut functions = self
            .functions
            .write()
            .map_err(|e| Error::internal(format!("Failed to acquire function lock: {}", e)))?;
        self.check_routine_available("function", &func.name.to_lowercase())?;
        functions.insert(func.name.to_lowercase(), func);
        Ok(())
    }

    /// Load a procedure definition read back from durable storage. See
    /// [`FunctionRegistry::load_function`].
    pub fn load_procedure(&self, proc: StoredProcedure) -> Result<()> {
        let mut procedures = self
            .procedures
            .write()
            .map_err(|e| Error::internal(format!("Failed to acquire procedure lock: {}", e)))?;
        self.check_routine_available("procedure", &proc.name.to_lowercase())?;
        procedures.insert(proc.name.to_lowercase(), proc);
        Ok(())
    }

    pub(crate) fn begin_procedure_create(&self, proc: StoredProcedure) -> Result<RoutineDdlEdit<'_, StoredProcedure>> {
        let mut entries = self
            .procedures
            .write()
            .map_err(|error| Error::internal(format!("Failed to acquire procedure lock: {error}")))?;
        let name = proc.name.to_lowercase();
        self.check_routine_available("procedure", &name)?;
        if entries.contains_key(&name) && !proc.or_replace {
            return Err(Error::query_execution(format!(
                "Procedure '{}' already exists",
                proc.name
            )));
        }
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

    /// Get a function together with its parsed [`super::procedural::meta::RoutineMeta`],
    /// preserving the exact stored body text for `routine_cache` lookups.
    pub fn get_function_with_meta(&self, name: &str) -> Option<(StoredFunction, super::procedural::meta::RoutineMeta)> {
        let functions = self.functions.read().ok()?;
        let stored = functions.get(&name.to_lowercase()).cloned()?;
        let (_, meta) = super::procedural::meta::unpack_body(&stored.body);
        Some((stored, meta))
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
        let stored = procedures.get(&name.to_lowercase()).cloned()?;
        let (_, meta) = super::procedural::meta::unpack_body(&stored.body);
        Some((stored, meta))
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
        let normalized = name.to_lowercase();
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
        let normalized = name.to_lowercase();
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
            self.check_routine_available("function", &name.to_lowercase())?;
        }
        Ok(found)
    }

    fn get_procedure_with_meta_checked(
        &self,
        name: &str,
    ) -> Result<Option<(StoredProcedure, super::procedural::meta::RoutineMeta)>> {
        let found = self.get_procedure_with_meta(name);
        if found.is_none() {
            self.check_routine_available("procedure", &name.to_lowercase())?;
        }
        Ok(found)
    }

    pub(crate) fn function_exists_checked(&self, name: &str) -> Result<bool> {
        let exists = self.function_exists(name);
        if !exists {
            self.check_routine_available("function", &name.to_lowercase())?;
        }
        Ok(exists)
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

    /// Check if a function exists
    pub fn function_exists(&self, name: &str) -> bool {
        self.functions
            .read()
            .map(|f| f.contains_key(&name.to_lowercase()))
            .unwrap_or(false)
    }

    /// Check if a procedure exists
    pub fn procedure_exists(&self, name: &str) -> bool {
        self.procedures
            .read()
            .map(|p| p.contains_key(&name.to_lowercase()))
            .unwrap_or(false)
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
            .get_function_with_meta_checked(name)?
            .ok_or_else(|| Error::query_execution(format!("Function '{}' does not exist", name)))?;

        let effective_args = build_effective_function_args(&func.name, &func.params, args)?;
        if meta.strict_on_null && effective_args.iter().any(|v| matches!(v, Value::Null)) {
            return Ok(Value::Null);
        }

        match func.language.to_lowercase().as_str() {
            "sql" => self.execute_sql_function(&func, &meta, &effective_args, sql_executor),
            "plpgsql" => self.execute_plpgsql_function(&func, &meta, &effective_args, sql_executor),
            lang => Err(Error::query_execution(format!(
                "Unsupported function language: {}",
                lang
            ))),
        }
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
            .get_function_with_meta_checked(name)?
            .ok_or_else(|| Error::query_execution(format!("Function '{}' does not exist", name)))?;

        let effective_args = build_effective_function_args(&func.name, &func.params, args)?;
        if meta.strict_on_null && effective_args.iter().any(|v| matches!(v, Value::Null)) {
            return Ok(Vec::new());
        }

        match func.language.to_lowercase().as_str() {
            "sql" => self.execute_sql_set_function(&func, &effective_args, sql_executor),
            "plpgsql" => self.execute_plpgsql_set_function(&func, &meta, &effective_args, expected_cols, sql_executor),
            lang => Err(Error::query_execution(format!(
                "Unsupported function language: {}",
                lang
            ))),
        }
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

        let raw_val = last_rows
            .first()
            .and_then(|r| r.first())
            .cloned()
            .unwrap_or(Value::Null);
        cast_optional_return(raw_val, func.return_type.as_ref())
    }

    /// Execute a SQL language set-returning function (single- or multi-statement).
    fn execute_sql_set_function(
        &self,
        func: &StoredFunction,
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
                ProceduralStatement::Call { .. } => return Err(refuse("a CALL statement")),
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
        ctx.keep_returned_cursor = matches!(
            meta.return_shape,
            super::procedural::meta::RoutineReturnShape::RefCursor
        );
        if meta.return_shape.is_set_returning() {
            ctx.srf_columns = Some(default_srf_columns_from_meta(func, meta));
        }

        bind_plpgsql_params(&mut ctx, &evaluator, &func.params, args, None)?;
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

        cast_optional_return(ctx.return_value.unwrap_or(Value::Null), func.return_type.as_ref())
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
        if meta.return_shape.is_set_returning() {
            ctx.srf_columns = Some(cols.clone());
        }

        let table_vars = matches!(meta.return_shape, super::procedural::meta::RoutineReturnShape::Table(_))
            .then_some(cols.as_slice());
        bind_plpgsql_params(&mut ctx, &evaluator, &func.params, args, table_vars)?;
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
            .get_procedure_with_meta_checked(name)?
            .ok_or_else(|| Error::query_execution(format!("Procedure '{}' does not exist", name)))?;

        match proc.language.to_lowercase().as_str() {
            "sql" => {
                self.execute_sql_procedure(&proc, args, sql_executor)?;
                Ok(Vec::new())
            }
            "plpgsql" => self.execute_plpgsql_procedure(&proc, args, sql_executor),
            lang => Err(Error::query_execution(format!(
                "Unsupported procedure language: {}",
                lang
            ))),
        }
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

        let schema = Arc::new(crate::Schema { columns: vec![] });
        let evaluator = Evaluator::new(schema);
        let mut ctx = ExecutionContext::new(&evaluator, sql_executor);
        self.apply_procedural_limits(&mut ctx);
        ctx.set_routine_name(&proc.name);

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
        let schema = Arc::new(crate::Schema { columns: vec![] });
        let evaluator = Evaluator::new(schema);
        let mut ctx = ExecutionContext::new(&evaluator, sql_executor);
        self.apply_procedural_limits(&mut ctx);
        ProceduralExecutor::execute_routine(block, &mut ctx)?;
        Ok(())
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

fn format_composite_row(values: &[Value], width: usize) -> Value {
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
