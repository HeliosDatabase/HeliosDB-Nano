//! Procedural Language Runtime
//!
//! Execution engine for procedural code blocks. Provides variable scoping,
//! control flow execution, and SQL statement execution within procedural context.

use super::ast::*;
use crate::sql::Evaluator;
use crate::{DataType, Error, Result, Value};
use std::collections::HashMap;

mod cursor_vars; // cursor variables: OPEN, FETCH … INTO, MOVE, CLOSE, FOR … IN cursor
mod pg_ext; // bare names bound as parameters, FOUND, records, RAISE, EXCEPTION
pub(crate) use pg_ext::BLOCK_SAVEPOINT_PREFIX;

/// Maximum recursion depth for procedure calls
pub const MAX_CALL_DEPTH: usize = 100;

/// Safety bounds on materialized `RETURN NEXT` / `RETURN QUERY` sets.
pub const MAX_SRF_RESULT_ROWS: usize = 1_000_000;
pub const MAX_SRF_RESULT_BYTES: usize = 64 * 1024 * 1024;

/// Variable scope for procedural execution
#[derive(Debug, Clone)]
pub struct VariableScope {
    /// Variables in this scope
    variables: HashMap<String, Variable>,
    /// Case-folded alias -> canonical target name within scopes
    aliases: HashMap<String, String>,
    /// Parent scope (for nested blocks)
    parent: Option<Box<VariableScope>>,
}

/// A variable with its value and metadata
#[derive(Debug, Clone)]
pub struct Variable {
    pub value: Value,
    pub data_type: Option<DataType>,
    pub is_constant: bool,
    pub not_null: bool,
}

impl VariableScope {
    pub fn new() -> Self {
        Self {
            variables: HashMap::new(),
            aliases: HashMap::new(),
            parent: None,
        }
    }

    pub fn with_parent(parent: VariableScope) -> Self {
        Self {
            variables: HashMap::new(),
            aliases: HashMap::new(),
            parent: Some(Box::new(parent)),
        }
    }

    /// Declare an alias name referencing `target` in this scope.
    pub fn declare_alias(&mut self, alias: String, target: String) {
        self.aliases.insert(alias.to_ascii_lowercase(), target);
    }

    /// True if this scope or any ancestor scope declares a variable alias.
    pub fn has_any_aliases_in_chain(&self) -> bool {
        if !self.aliases.is_empty() {
            return true;
        }
        self.parent.as_ref().is_some_and(|p| p.has_any_aliases_in_chain())
    }

    /// Declare a new variable in the current scope
    pub fn declare(&mut self, name: String, var: Variable) -> Result<()> {
        if self.variables.contains_key(&name) {
            return Err(Error::query_execution(format!(
                "Variable '{}' already declared in this scope",
                name
            )));
        }
        self.variables.insert(name, var);
        Ok(())
    }

    /// Get a variable's value (searches parent scopes)
    pub fn get(&self, name: &str) -> Option<&Variable> {
        if !self.aliases.is_empty() {
            if let Some(target) = self.aliases.get(&name.to_ascii_lowercase()) {
                return self.get(target);
            }
        }
        if let Some(var) = self.variables.get(name) {
            Some(var)
        } else if let Some(ref parent) = self.parent {
            parent.get(name)
        } else {
            None
        }
    }

    /// The variable `name` means, with its declared spelling: the exact
    /// spelling first, then (unless `exact`, for a quoted name) any spelling
    /// that differs in case only, innermost scope first.
    pub fn find(&self, name: &str, exact: bool) -> Option<(&str, &Variable)> {
        if let Some((declared, var)) = self.variables.get_key_value(name) {
            return Some((declared.as_str(), var));
        }
        if !exact {
            if let Some((declared, var)) = self.variables.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)) {
                return Some((declared.as_str(), var));
            }
            if !self.aliases.is_empty() {
                if let Some(target) = self.aliases.get(&name.to_ascii_lowercase()) {
                    return self.find(target, false);
                }
            }
        }
        self.parent.as_ref().and_then(|parent| parent.find(name, exact))
    }

    /// Set a variable's value (searches parent scopes)
    pub fn set(&mut self, name: &str, value: Value) -> Result<()> {
        if !self.aliases.is_empty() {
            if let Some(target) = self.aliases.get(&name.to_ascii_lowercase()).cloned() {
                return self.set(&target, value);
            }
        }
        if let Some(var) = self.variables.get_mut(name) {
            if var.is_constant {
                return Err(Error::query_execution(format!("Cannot assign to constant '{}'", name)));
            }
            if var.not_null && matches!(value, Value::Null) {
                return Err(Error::query_execution(format!(
                    "Cannot assign NULL to NOT NULL variable '{}'",
                    name
                )));
            }
            var.value = value;
            if let Some(uvar) = name.strip_prefix("__hdb_uvar_") {
                super::host_channel::set_mysql_user_var(uvar, var.value.clone());
            }
            Ok(())
        } else if let Some(ref mut parent) = self.parent {
            parent.set(name, value)
        } else {
            Err(Error::query_execution(format!("Variable '{}' not declared", name)))
        }
    }

    /// Fast in-place assignment when `name` matches an exact variable key,
    /// no aliases exist along the lookup path, the variable is mutable, and
    /// `value` already matches the declared scalar `DataType`.
    pub fn try_set_same_type(&mut self, name: &str, value: &Value) -> bool {
        if !self.aliases.is_empty() {
            return false;
        }
        if let Some(var) = self.variables.get_mut(name) {
            if var.is_constant || (var.not_null && matches!(value, Value::Null)) {
                return false;
            }
            match (value, &var.data_type) {
                (Value::Int4(v), Some(DataType::Int4)) => {
                    var.value = Value::Int4(*v);
                    true
                }
                (Value::Int8(v), Some(DataType::Int8)) => {
                    var.value = Value::Int8(*v);
                    true
                }
                (Value::Float8(v), Some(DataType::Float8)) => {
                    var.value = Value::Float8(*v);
                    true
                }
                (Value::Boolean(v), Some(DataType::Boolean)) => {
                    var.value = Value::Boolean(*v);
                    true
                }
                (Value::String(s), Some(DataType::Text)) => {
                    if let Value::String(existing) = &mut var.value {
                        existing.clone_from(s);
                    } else {
                        var.value = Value::String(s.clone());
                    }
                    true
                }
                _ => false,
            }
        } else if !self.variables.is_empty() && self.variables.keys().any(|k| k.eq_ignore_ascii_case(name)) {
            false
        } else if let Some(ref mut parent) = self.parent {
            parent.try_set_same_type(name, value)
        } else {
            false
        }
    }

    /// Refresh any synthesized MySQL `__hdb_uvar_*` variables in scope after a nested `CALL`.
    pub fn refresh_mysql_user_vars(&mut self) {
        for (name, var) in &mut self.variables {
            if let Some(uvar) = name.strip_prefix("__hdb_uvar_") {
                var.value = super::host_channel::get_mysql_user_var(uvar);
            }
        }
        if let Some(ref mut parent) = self.parent {
            parent.refresh_mysql_user_vars();
        }
    }
}

impl Default for VariableScope {
    fn default() -> Self {
        Self::new()
    }
}

/// Execution context for procedural code
pub struct ExecutionContext<'a> {
    /// Current variable scope
    pub scope: VariableScope,
    /// Expression evaluator
    pub evaluator: &'a Evaluator,
    /// SQL executor function
    pub sql_executor: Box<dyn FnMut(&str) -> Result<Vec<Vec<Value>>> + 'a>,
    /// Current call depth (for recursion detection)
    pub call_depth: usize,
    /// Whether to exit the current block
    pub exit_requested: bool,
    /// Exit label (for labeled EXIT)
    pub exit_label: Option<String>,
    /// Whether to continue to next iteration
    pub continue_requested: bool,
    /// Continue label (for labeled CONTINUE)
    pub continue_label: Option<String>,
    /// Return value (if RETURN was executed)
    pub return_value: Option<Value>,
    /// Whether RETURN was executed
    pub returned: bool,
    /// Call-site arguments, for `$1..$N` in body SQL. Empty outside a routine call.
    pub positional_params: Vec<Value>,
    /// `[procedural] max_loop_iterations`: the most iterations one loop may run
    /// before the routine fails (0 = unlimited).
    pub max_loop_iterations: u64,
    /// The configured statement timeout (`[storage] statement_timeout_ms`),
    /// used when the session has not `SET statement_timeout`.
    pub default_statement_timeout_ms: Option<u64>,
    /// Declared output columns `(name, data_type)` when running a set-returning function.
    /// `None` outside a set-returning function; `Some(vec![])` for `RETURNS SETOF RECORD` with no OUT params.
    pub srf_columns: Option<Vec<(String, DataType)>>,
    /// Rows emitted by `RETURN NEXT` and `RETURN QUERY` during set-returning execution.
    pub result_rows: Vec<Vec<Value>>,
    /// Approximate memory accumulated in `result_rows`, bounded by [`MAX_SRF_RESULT_BYTES`].
    pub result_bytes: usize,
    /// True for `RETURNS refcursor`, keeping the returned portal open when the function exits.
    pub keep_returned_cursor: bool,
    /// True inside functions, triggers, and exception sub-blocks where `COMMIT`/`ROLLBACK` are illegal (`2D000`).
    pub disallow_txn_control: bool,
    /// True inside a MySQL wire `CALL` when unbound `SELECT`s should be streamed to the caller.
    pub capture_unbound_selects: bool,
    /// Labels in scope, the row count, records and the error being handled.
    pub(crate) pg: pg_ext::PgState,
}

/// What a loop does after one pass over its body.
enum LoopFlow {
    /// Run the next iteration.
    Next,
    /// Leave the loop (EXIT of this loop, or a RETURN / an EXIT or CONTINUE
    /// aimed at an enclosing loop, whose flag is still set).
    Leave,
}

impl<'a> ExecutionContext<'a> {
    pub fn new(evaluator: &'a Evaluator, sql_executor: impl FnMut(&str) -> Result<Vec<Vec<Value>>> + 'a) -> Self {
        Self {
            scope: VariableScope::new(),
            evaluator,
            sql_executor: Box::new(sql_executor),
            call_depth: 0,
            exit_requested: false,
            exit_label: None,
            continue_requested: false,
            continue_label: None,
            return_value: None,
            returned: false,
            positional_params: Vec::new(),
            max_loop_iterations: 0,
            default_statement_timeout_ms: None,
            srf_columns: None,
            result_rows: Vec::new(),
            result_bytes: 0,
            keep_returned_cursor: false,
            disallow_txn_control: false,
            capture_unbound_selects: false,
            pg: pg_ext::PgState::default(),
        }
    }

    /// Name the routine being run, so its body can write `routine.variable`.
    pub fn set_routine_name(&mut self, name: &str) {
        let bare = name.rsplit('.').next().unwrap_or(name);
        self.pg.routine_name = Some(bare.to_lowercase());
    }

    /// Register a PL/pgSQL variable as a composite array (`comp_t[]`) for field extraction.
    pub fn register_composite_array_var(&mut self, var_name: &str, elem_type: &str) {
        pg_ext::init_composite_array(self, var_name, elem_type);
    }

    /// True when statements of the current list must stop running: RETURN,
    /// EXIT or CONTINUE is in flight.
    fn interrupted(&self) -> bool {
        self.returned || self.exit_requested || self.continue_requested
    }

    /// Interpolate `$<name>` from the variable scope and `$N` from the call's arguments
    /// into a body SQL statement, immediately before it is handed to `sql_executor`.
    ///
    /// This is the PL/pgSQL half of the shared placeholder contract; the `LANGUAGE sql`
    /// half lives in `FunctionRegistry::execute_sql_procedure`. Both go through
    /// `crate::sql::interpolate` — see that module before changing either.
    ///
    /// Only the `$` spellings are replaced here: a bare identifier is left alone.
    /// The names of variables written bare are bound as parameters afterwards
    /// (`pg_ext::bind_statement`). Name lookup is exact-case, matching `VariableScope`.
    pub fn interpolate(&self, sql: &str) -> String {
        use crate::sql::interpolate::{interpolate_sql_placeholders, value_to_sql_literal, Placeholder};

        interpolate_sql_placeholders(sql, |ph| match ph {
            // `checked_sub` — `$0` must resolve to None, not underflow.
            Placeholder::Positional(n) => n
                .checked_sub(1)
                .and_then(|i| self.positional_params.get(i))
                .map(value_to_sql_literal),
            Placeholder::Named(name) => self.scope.get(name).map(|var| value_to_sql_literal(&var.value)),
        })
    }

    /// Push a new variable scope
    pub fn push_scope(&mut self) {
        let old_scope = std::mem::take(&mut self.scope);
        self.scope = VariableScope::with_parent(old_scope);
    }

    /// Pop the current variable scope
    pub fn pop_scope(&mut self) {
        if let Some(parent) = self.scope.parent.take() {
            self.scope = *parent;
        }
    }
}

/// Procedural code executor
pub struct ProceduralExecutor;

impl ProceduralExecutor {
    /// Run a routine's top-level block, then refuse an EXIT or CONTINUE that
    /// no enclosing loop or block took (an unknown label, or one used outside
    /// any loop) instead of letting it silently end the routine.
    pub fn execute_routine(block: &ProceduralBlock, ctx: &mut ExecutionContext<'_>) -> Result<()> {
        pg_ext::begin_routine(ctx);
        let result = Self::execute_block(block, ctx);
        // A cursor the routine left open ends with it.
        cursor_vars::close_all(ctx);
        result?;
        if ctx.exit_requested {
            return Err(Error::query_execution(match ctx.exit_label.as_deref() {
                Some(label) => format!(
                    "EXIT names label \"{}\", which is not an enclosing loop or block",
                    label
                ),
                None => "EXIT cannot be used outside a loop, unless it has a label".to_string(),
            }));
        }
        if ctx.continue_requested {
            return Err(Error::query_execution(match ctx.continue_label.as_deref() {
                Some(label) => format!("CONTINUE names label \"{}\", which is not an enclosing loop", label),
                None => "CONTINUE cannot be used outside a loop".to_string(),
            }));
        }
        Ok(())
    }

    /// Execute a procedural block
    pub fn execute_block(block: &ProceduralBlock, ctx: &mut ExecutionContext<'_>) -> Result<()> {
        // Push new scope for this block
        ctx.push_scope();
        let labelled = pg_ext::enter_label(ctx, block.label.as_deref());
        let result = Self::execute_block_in_scope(block, ctx);
        pg_ext::leave_label(ctx, labelled);
        // Pop on every path, so an EXCEPTION handler further out sees its own scope.
        ctx.pop_scope();
        result?;

        // `EXIT <block label>` leaves this block and continues after it.
        if ctx.exit_requested
            && ctx.exit_label.is_some()
            && Self::label_matches(ctx.exit_label.as_deref(), block.label.as_deref())
        {
            ctx.exit_requested = false;
            ctx.exit_label = None;
        }
        Ok(())
    }

    fn execute_block_in_scope(block: &ProceduralBlock, ctx: &mut ExecutionContext<'_>) -> Result<()> {
        // Declare variables
        for decl in &block.declarations {
            if let Some(ref alias_target) = decl.alias_for {
                let target_key = if let Some(stripped) = alias_target.strip_prefix('$') {
                    if let Ok(idx) = stripped.parse::<usize>() {
                        let slot_name = format!("__hdb_param_{idx}");
                        if ctx.scope.find(&slot_name, true).is_none() {
                            let val = idx
                                .checked_sub(1)
                                .and_then(|i| ctx.positional_params.get(i))
                                .cloned()
                                .unwrap_or(Value::Null);
                            let _ = ctx.scope.declare(
                                slot_name.clone(),
                                Variable {
                                    value: val,
                                    data_type: None,
                                    is_constant: false,
                                    not_null: false,
                                },
                            );
                        }
                        slot_name
                    } else {
                        alias_target.clone()
                    }
                } else {
                    alias_target.clone()
                };
                ctx.scope.declare_alias(decl.name.clone(), target_key);
                continue;
            }
            let resolved_type = match (&decl.data_type, &decl.copied_type) {
                (Some(dt), _) => Some(dt.clone()),
                (None, Some((tbl, col))) if tbl.is_empty() => {
                    ctx.scope.find(col, false).and_then(|(_, v)| v.data_type.clone())
                }
                (None, Some((tbl, col))) => pg_ext::resolve_copied_type(ctx, tbl, col),
                (None, None) => None,
            };
            let default_value = match decl.default {
                Some(ref expr) => {
                    let value = Self::eval_expr(expr, ctx, "DECLARE default")?;
                    Self::cast_to_declared(ctx, value, resolved_type.as_ref(), &decl.name)?
                }
                None => {
                    if let Some(uvar) = decl.name.strip_prefix("__hdb_uvar_") {
                        super::host_channel::get_mysql_user_var(uvar)
                    } else {
                        Value::Null
                    }
                }
            };
            if decl.not_null && matches!(default_value, Value::Null) {
                return Err(Error::query_execution(format!(
                    "variable \"{}\" is declared NOT NULL, so it needs a non-null default value",
                    decl.name
                )));
            }

            ctx.scope.declare(
                decl.name.clone(),
                Variable {
                    value: default_value,
                    data_type: resolved_type,
                    is_constant: decl.is_constant,
                    not_null: decl.not_null,
                },
            )?;
            if let Some(ref table) = decl.rowtype_table {
                pg_ext::init_rowtype(ctx, &decl.name, table);
                if decl.default.is_some() {
                    let cur_val = ctx.scope.get(&decl.name).map(|v| v.value.clone()).unwrap_or(Value::Null);
                    pg_ext::assign_rowtype_or_forget(ctx, &decl.name, &cur_val);
                }
            } else {
                pg_ext::clear_declared_record(ctx, &decl.name);
            }
            if let Some(ref elem_type) = decl.composite_array_elem {
                pg_ext::init_composite_array(ctx, &decl.name, elem_type);
            }
            if let Some(cursor) = &decl.cursor {
                cursor_vars::declare(ctx, &decl.name, cursor);
            }
        }

        let cont_entered = pg_ext::enter_continue_frame(ctx, &block.continue_handlers, block.not_found_watched);
        let run_result = if block.exception_handlers.is_empty() {
            Self::execute_statements(&block.statements, ctx)
        } else {
            // A block with an EXCEPTION clause is undone to its start when one of
            // its handlers takes an error, and disallows COMMIT/ROLLBACK inside it.
            let prev_disallow = ctx.disallow_txn_control;
            ctx.disallow_txn_control = true;
            let _forbid_txn = forbid_txn_control();
            let mark = pg_ext::mark_block(ctx);
            let res = match Self::execute_statements(&block.statements, ctx) {
                Ok(()) => {
                    pg_ext::release_block(ctx, mark);
                    Ok(())
                }
                Err(err) => {
                    ctx.disallow_txn_control = prev_disallow;
                    match pg_ext::matching_handler(&block.exception_handlers, &err) {
                        Some(handler) => {
                            super::trace::emit_stmt(|| {
                                format!(
                                    "EXCEPTION CAUGHT: {} -> entering EXCEPTION WHEN handler",
                                    super::trace::preview_text(&err.to_string(), 140)
                                )
                            });
                            pg_ext::run_handler(ctx, mark, handler, &err)
                        }
                        None => {
                            pg_ext::release_block(ctx, mark);
                            Err(err)
                        }
                    }
                }
            };
            ctx.disallow_txn_control = prev_disallow;
            res
        };
        pg_ext::leave_continue_frame(ctx, cont_entered);
        run_result
    }

    /// Run a statement list, stopping when RETURN, EXIT or CONTINUE is in flight.
    fn execute_statements(statements: &[ProceduralStatement], ctx: &mut ExecutionContext<'_>) -> Result<()> {
        let watch_errors = pg_ext::has_error_continue_handlers(ctx);
        for stmt in statements {
            if watch_errors {
                let mark = pg_ext::mark_block(ctx);
                match Self::execute_statement(stmt, ctx) {
                    Ok(()) => pg_ext::release_block(ctx, mark),
                    Err(err) => match pg_ext::find_continue_handler_body(ctx, &err) {
                        Some(body) => {
                            let synth = ExceptionHandler {
                                conditions: Vec::new(),
                                body,
                            };
                            pg_ext::run_handler(ctx, mark, &synth, &err)?;
                        }
                        None => {
                            pg_ext::release_block(ctx, mark);
                            return Err(err);
                        }
                    },
                }
            } else {
                Self::execute_statement(stmt, ctx)?;
            }
            if ctx.interrupted() {
                break;
            }
        }
        Ok(())
    }

    /// Evaluate a procedural expression (see [`PlExpr`]).
    ///
    /// The text goes through `ExecutionContext::interpolate` (the shared
    /// `$`-sigil scanner — `$name` from the variable scope, `$N` from the
    /// call's arguments) and is then evaluated by the engine as
    /// `SELECT <text>`. This is the one rule RETURN has used since UDFs became
    /// callable; conditions, assignments, loop bounds and DECLARE defaults now
    /// use it too, instead of taking the expression's TEXT as its value. The
    /// `$` sigil stays mandatory, so a bare identifier reaches the planner as
    /// a column reference and errors loudly rather than silently resolving.
    ///
    /// No rows yields NULL, matching `execute_sql_function`'s empty-result
    /// rule and PostgreSQL's `SELECT (SELECT … WHERE false)`.
    pub fn eval_expr(expr: &PlExpr, ctx: &mut ExecutionContext<'_>, what: &str) -> Result<Value> {
        let text = expr.text.trim();
        if text.is_empty() {
            return Ok(Value::Null);
        }
        if expr.text == ROW_COUNT_EXPR {
            return Ok(pg_ext::row_count(ctx));
        }
        if let Some(compiled) = expr
            .compiled
            .get_or_init(|| super::compiled_expr::CompiledPlExpr::compile(text))
        {
            if !pg_ext::has_records(ctx) && !compiled.has_record_or_dollar {
                if let Some(val) = compiled.eval_if_bound(&ctx.scope, &ctx.positional_params)? {
                    return Ok(val);
                }
            } else if compiled.can_eval_in_scope(&ctx.scope, |decl| pg_ext::is_record(ctx, decl)) {
                return compiled.eval(&ctx.scope, &ctx.positional_params);
            }
        }
        // Variables the expression names are bound as parameters; the count
        // and FOUND of the routine's last statement are not this read's.
        let sql = format!("SELECT {text}");
        let results = pg_ext::run_sql(ctx, &sql)
            .map_err(|e| Self::explain_eval_error(what, text, e))?
            .rows;
        Ok(results
            .first()
            .and_then(|row| row.first())
            .cloned()
            .unwrap_or(Value::Null))
    }

    /// An expression that named an unknown column almost always wrote a
    /// variable without its `$` sigil: say so. Any other error (a division by
    /// zero, a RAISE in a called function) passes through unchanged, keeping
    /// its SQLSTATE.
    fn explain_eval_error(what: &str, text: &str, e: Error) -> Error {
        let msg = e.to_string();
        let lower = msg.to_lowercase();
        if lower.contains("column") && (lower.contains("not found") || lower.contains("does not exist")) {
            Error::query_execution(format!(
                "{} could not evaluate `{}`: {}. A routine body evaluates its expressions as SQL: \
                 a name that is not a parameter or a declared variable in scope is read as a column.",
                what, text, msg
            ))
        } else {
            e
        }
    }

    /// Evaluate a condition: TRUE runs the branch; FALSE and NULL do not; any
    /// other value is an error rather than a silent "false".
    pub fn eval_condition(expr: &PlExpr, ctx: &mut ExecutionContext<'_>, what: &str) -> Result<bool> {
        match Self::eval_expr(expr, ctx, what)? {
            Value::Boolean(b) => Ok(b),
            Value::Null => Ok(false),
            other => Err(Error::query_execution(format!(
                "{} condition `{}` must be boolean, but it evaluated to {} ({})",
                what,
                expr.text.trim(),
                other,
                other.data_type()
            ))),
        }
    }

    /// Cast a value assigned to a variable to the variable's declared type.
    fn cast_to_declared(
        ctx: &ExecutionContext<'_>,
        value: Value,
        data_type: Option<&DataType>,
        name: &str,
    ) -> Result<Value> {
        match data_type {
            Some(dt) if !matches!(value, Value::Null) => ctx.evaluator.cast_value(value, dt).map_err(|e| {
                Error::query_execution(format!(
                    "value assigned to variable \"{}\" does not convert to {}: {}",
                    name, dt, e
                ))
            }),
            _ => Ok(value),
        }
    }

    /// An EXIT/CONTINUE aimed at `requested` applies to a loop or block
    /// labelled `label`: an unlabelled one applies to the innermost loop.
    fn label_matches(requested: Option<&str>, label: Option<&str>) -> bool {
        match requested {
            None => true,
            Some(r) => label.is_some_and(|l| l.eq_ignore_ascii_case(r)),
        }
    }

    /// One pass over a loop body, resolving EXIT/CONTINUE aimed at this loop
    /// and leaving the flags set for one aimed further out.
    fn run_loop_body(
        body: &[ProceduralStatement],
        label: Option<&str>,
        ctx: &mut ExecutionContext<'_>,
    ) -> Result<LoopFlow> {
        Self::execute_statements(body, ctx)?;
        if ctx.returned {
            return Ok(LoopFlow::Leave);
        }
        if ctx.exit_requested {
            if Self::label_matches(ctx.exit_label.as_deref(), label) {
                ctx.exit_requested = false;
                ctx.exit_label = None;
            }
            return Ok(LoopFlow::Leave);
        }
        if ctx.continue_requested {
            if Self::label_matches(ctx.continue_label.as_deref(), label) {
                ctx.continue_requested = false;
                ctx.continue_label = None;
                return Ok(LoopFlow::Next);
            }
            return Ok(LoopFlow::Leave);
        }
        Ok(LoopFlow::Next)
    }

    /// Count one loop iteration against `[procedural] max_loop_iterations`,
    /// session cancel requests, and the statement timeout, so a runaway loop
    /// fails with SQLSTATE `57014` instead of hanging.
    fn loop_tick(ctx: &ExecutionContext<'_>, iterations: &mut u64) -> Result<()> {
        *iterations += 1;
        if ctx.max_loop_iterations > 0 && *iterations > ctx.max_loop_iterations {
            return Err(Error::sql_state(
                "57014",
                format!(
                    "loop exceeded {} iterations ([procedural] max_loop_iterations); \
                     raise the setting or set it to 0 for no limit",
                    ctx.max_loop_iterations
                ),
            ));
        }
        if (*iterations & 63) == 1 {
            if crate::session_take_cancel_request() {
                return Err(Error::QueryCancelled(
                    "canceling statement due to user request".to_string(),
                ));
            }
            let timeout_ms = match crate::session_statement_timeout_tls() {
                Some(ms) => (ms > 0).then_some(ms),
                None => ctx.default_statement_timeout_ms,
            };
            if let (Some(ms), Some(started)) = (timeout_ms, crate::statement_started_tls()) {
                if started.elapsed() >= std::time::Duration::from_millis(ms) {
                    return Err(Error::query_timeout(format!(
                        "canceling statement due to statement timeout ({} ms) in a routine loop",
                        ms
                    )));
                }
            }
        }
        Ok(())
    }

    /// Append one output row to `ctx.result_rows`, enforcing row and memory safety bounds.
    fn push_srf_row(ctx: &mut ExecutionContext<'_>, raw_row: Vec<Value>) -> Result<()> {
        let Some(cols) = ctx.srf_columns.clone() else {
            return Err(Error::sql_state(
                "42804",
                "RETURN NEXT / RETURN QUERY requires set-returning function context",
            ));
        };
        let row = if cols.is_empty() {
            raw_row
        } else {
            if raw_row.len() != cols.len() {
                return Err(Error::sql_state(
                    "42804",
                    format!(
                        "structure of query does not match function result type: expected {} column(s), got {}",
                        cols.len(),
                        raw_row.len()
                    ),
                ));
            }
            let mut casted = Vec::with_capacity(cols.len());
            for (val, (col_name, dt)) in raw_row.into_iter().zip(cols.iter()) {
                casted.push(Self::cast_to_declared(ctx, val, Some(dt), col_name)?);
            }
            casted
        };
        let row_bytes: usize = 32 + row.iter().map(approx_value_bytes).sum::<usize>();
        if ctx.result_rows.len() >= MAX_SRF_RESULT_ROWS
            || ctx.result_bytes.saturating_add(row_bytes) > MAX_SRF_RESULT_BYTES
        {
            return Err(Error::sql_state(
                "54000",
                "set-returning function result exceeded memory limit",
            ));
        }
        ctx.result_bytes = ctx.result_bytes.saturating_add(row_bytes);
        ctx.result_rows.push(row);
        Ok(())
    }

    /// Execute a single statement
    #[allow(clippy::indexing_slicing)]
    // SAFETY: All indexing is guarded by `.is_empty()` and `.len()` checks within each match arm
    pub fn execute_statement(stmt: &ProceduralStatement, ctx: &mut ExecutionContext<'_>) -> Result<()> {
        match stmt {
            ProceduralStatement::Assignment { target, value } => {
                if let Some((rec_name, field_name)) = target.split_once('.') {
                    let clean_rec = rec_name.trim().trim_matches('"');
                    if pg_ext::declared_name(ctx, clean_rec).is_none()
                        && (clean_rec.eq_ignore_ascii_case("NEW") || clean_rec.eq_ignore_ascii_case("OLD"))
                    {
                        if clean_rec.eq_ignore_ascii_case("OLD") {
                            super::trace::emit_stmt(|| format!("TRIGGER SET {target} := NULL"));
                            (ctx.sql_executor)(&format!("{target} := NULL"))?;
                        } else {
                            let val = Self::eval_expr(value, ctx, "assignment")?;
                            super::trace::emit_stmt(|| {
                                format!("TRIGGER SET {target} := {}", super::trace::preview_value(&val))
                            });
                            let lit = crate::sql::interpolate::value_to_sql_literal(&val);
                            (ctx.sql_executor)(&format!("{target} := {lit}"))?;
                        }
                    } else {
                        let val = Self::eval_expr(value, ctx, "assignment")?;
                        super::trace::emit_stmt(|| {
                            format!("ASSIGN {target} := {}", super::trace::preview_value(&val))
                        });
                        pg_ext::set_record_field(ctx, rec_name, field_name, val)?;
                    }
                } else {
                    let val = Self::eval_expr(value, ctx, "assignment")?;
                    if pg_ext::has_records(ctx) || !ctx.scope.try_set_same_type(target, &val) {
                        // The name as declared: an unquoted name matches in any case.
                        let target = &pg_ext::declared_name(ctx, target).unwrap_or_else(|| target.clone());
                        let declared = ctx
                            .scope
                            .get(target)
                            .ok_or_else(|| Error::query_execution(format!("Variable '{}' not declared", target)))?
                            .data_type
                            .clone();
                        let val_casted = Self::cast_to_declared(ctx, val, declared.as_ref(), target)?;
                        pg_ext::assign_rowtype_or_forget(ctx, target, &val_casted);
                        super::trace::emit_stmt(|| {
                            format!("ASSIGN {target} := {}", super::trace::preview_value(&val_casted))
                        });
                        ctx.scope.set(target, val_casted)?;
                    } else {
                        super::trace::emit_stmt(|| {
                            format!("ASSIGN {target} := {}", super::trace::preview_value(&val))
                        });
                    }
                }
            }

            ProceduralStatement::If {
                condition,
                then_block,
                elsif_branches,
                else_block,
            } => {
                if Self::eval_condition(condition, ctx, "IF")? {
                    super::trace::emit_stmt(|| {
                        format!(
                            "IF {} => true (THEN)",
                            super::trace::preview_text(&condition.text, 100)
                        )
                    });
                    Self::execute_statements(then_block, ctx)?;
                } else {
                    let mut executed = false;
                    for (elsif_cond, elsif_stmts) in elsif_branches {
                        if Self::eval_condition(elsif_cond, ctx, "ELSIF")? {
                            super::trace::emit_stmt(|| {
                                format!(
                                    "ELSIF {} => true",
                                    super::trace::preview_text(&elsif_cond.text, 100)
                                )
                            });
                            Self::execute_statements(elsif_stmts, ctx)?;
                            executed = true;
                            break;
                        }
                    }
                    if !executed {
                        if let Some(else_stmts) = else_block {
                            super::trace::emit_stmt(|| {
                                format!(
                                    "IF {} => false (ELSE)",
                                    super::trace::preview_text(&condition.text, 100)
                                )
                            });
                            Self::execute_statements(else_stmts, ctx)?;
                        } else {
                            super::trace::emit_stmt(|| {
                                format!(
                                    "IF {} => false (skip)",
                                    super::trace::preview_text(&condition.text, 100)
                                )
                            });
                        }
                    }
                }
            }

            ProceduralStatement::While { label, condition, body } => {
                let slow_ctx = pg_ext::has_records(ctx)
                    || pg_ext::has_error_continue_handlers(ctx)
                    || super::trace::statements_enabled();
                if let Some(vm_res) =
                    super::loop_vm::try_exec_while_vm(label.as_deref(), condition, body, ctx, slow_ctx)
                {
                    vm_res?;
                } else {
                    let mut iterations = 0u64;
                    while Self::eval_condition(condition, ctx, "WHILE")? {
                        Self::loop_tick(ctx, &mut iterations)?;
                        if matches!(Self::run_loop_body(body, label.as_deref(), ctx)?, LoopFlow::Leave) {
                            break;
                        }
                    }
                }
            }

            ProceduralStatement::Repeat {
                label,
                body,
                until_condition,
            } => {
                let mut iterations = 0u64;
                loop {
                    Self::loop_tick(ctx, &mut iterations)?;
                    if matches!(Self::run_loop_body(body, label.as_deref(), ctx)?, LoopFlow::Leave) {
                        break;
                    }
                    if Self::eval_condition(until_condition, ctx, "REPEAT UNTIL")? {
                        break;
                    }
                }
            }

            ProceduralStatement::Loop { label, body } => {
                let mut iterations = 0u64;
                loop {
                    Self::loop_tick(ctx, &mut iterations)?;
                    if matches!(Self::run_loop_body(body, label.as_deref(), ctx)?, LoopFlow::Leave) {
                        break;
                    }
                }
            }

            ProceduralStatement::ForNumeric {
                label,
                variable,
                lower_bound,
                upper_bound,
                step,
                reverse,
                body,
            } => {
                let first = Self::eval_expr(lower_bound, ctx, "FOR lower bound")?;
                let last = Self::eval_expr(upper_bound, ctx, "FOR upper bound")?;
                let step_val = match step {
                    Some(s) => Self::eval_expr(s, ctx, "FOR BY")?,
                    None => Value::Int8(1),
                };
                if matches!(first, Value::Null) || matches!(last, Value::Null) {
                    return Err(Error::query_execution(
                        "lower and upper bounds of FOR loop cannot be null",
                    ));
                }
                if matches!(step_val, Value::Null) {
                    return Err(Error::query_execution("BY value of FOR loop cannot be null"));
                }
                let first = value_to_i64(&first)?;
                let last = value_to_i64(&last)?;
                let step = value_to_i64(&step_val)?;
                if step <= 0 {
                    return Err(Error::query_execution("BY value of FOR loop must be greater than zero"));
                }
                // PostgreSQL's loop variable is an integer local to the loop.
                let fits_int4 = i32::try_from(first).is_ok() && i32::try_from(last).is_ok();
                let as_value = |i: i64| -> Value {
                    match i32::try_from(i) {
                        Ok(v) if fits_int4 => Value::Int4(v),
                        _ => Value::Int8(i),
                    }
                };

                ctx.push_scope();
                let result = (|| -> Result<()> {
                    ctx.scope.declare(
                        variable.clone(),
                        Variable {
                            value: as_value(first),
                            data_type: None,
                            is_constant: false,
                            not_null: false,
                        },
                    )?;
                    let slow_ctx = pg_ext::has_records(ctx)
                        || pg_ext::has_error_continue_handlers(ctx)
                        || super::trace::statements_enabled();
                    if let Some(vm_res) = super::loop_vm::try_exec_for_numeric_vm(
                        label.as_deref(),
                        variable,
                        first,
                        last,
                        step,
                        *reverse,
                        body,
                        ctx,
                        slow_ctx,
                    ) {
                        return vm_res;
                    }
                    let mut iterations = 0u64;
                    let mut i = first;
                    // `REVERSE first .. last` counts DOWN from `first` (PostgreSQL).
                    while if *reverse { i >= last } else { i <= last } {
                        Self::loop_tick(ctx, &mut iterations)?;
                        ctx.scope.set(variable, as_value(i))?;
                        if matches!(Self::run_loop_body(body, label.as_deref(), ctx)?, LoopFlow::Leave) {
                            break;
                        }
                        let next = if *reverse {
                            i.checked_sub(step)
                        } else {
                            i.checked_add(step)
                        };
                        match next {
                            Some(n) => i = n,
                            None => break,
                        }
                    }
                    Ok(())
                })();
                ctx.pop_scope();
                result?;
            }

            ProceduralStatement::Exit { label, when_condition } => {
                let should_exit = match when_condition {
                    Some(cond) => Self::eval_condition(cond, ctx, "EXIT WHEN")?,
                    None => true,
                };
                if should_exit {
                    ctx.exit_requested = true;
                    ctx.exit_label = label.clone();
                }
            }

            ProceduralStatement::Continue { label, when_condition } => {
                let should_continue = match when_condition {
                    Some(cond) => Self::eval_condition(cond, ctx, "CONTINUE WHEN")?,
                    None => true,
                };
                if should_continue {
                    ctx.continue_requested = true;
                    ctx.continue_label = label.clone();
                }
            }

            ProceduralStatement::Return { value } => {
                let evaluated = match value {
                    Some(expr) => Some(Self::eval_expr(expr, ctx, "RETURN")?),
                    None => None,
                };
                super::trace::emit_stmt(|| match &evaluated {
                    None => "RETURN".to_string(),
                    Some(Value::String(s)) if s == "\u{1}helios-trigger-return:NEW" => "RETURN NEW".to_string(),
                    Some(Value::String(s)) if s == "\u{1}helios-trigger-return:OLD" => "RETURN OLD".to_string(),
                    Some(val) => format!("RETURN {}", super::trace::preview_value(val)),
                });
                ctx.return_value = evaluated;
                ctx.returned = true;
            }

            ProceduralStatement::Execute {
                sql,
                into_variables,
                strict,
            } => {
                let head = sql.trim_start();
                let txn_ctrl = super::meta::classify_routine_txn_control(head);
                if txn_ctrl.is_some() && (ctx.disallow_txn_control || is_txn_control_forbidden()) {
                    return Err(Error::sql_state("2D000", "invalid transaction termination"));
                }
                // A statement of the routine, or a DML statement with
                // `RETURNING … INTO [STRICT]`. It sets the row count and FOUND.
                let capture_select = ctx.capture_unbound_selects
                    && into_variables.is_empty()
                    && is_unbound_select_head(head);
                let outcome = Self::run_sql_traced(ctx, "SQL", sql)?;
                if let Some(ctrl) = txn_ctrl {
                    cursor_vars::on_transaction_end(ctx, matches!(ctrl, super::meta::RoutineTxnControl::Commit));
                }
                pg_ext::set_row_count(ctx, outcome.row_count);
                let found = outcome.row_count > 0;
                if !into_variables.is_empty() {
                    pg_ext::assign_into(ctx, into_variables, outcome, *strict)?;
                } else if capture_select {
                    super::host_channel::push_call_result_set(outcome.columns, outcome.rows);
                }
                pg_ext::set_found(ctx, found);
            }

            ProceduralStatement::Raise {
                level,
                condition,
                format,
                args,
                options,
            } => {
                pg_ext::raise(ctx, *level, condition.as_deref(), format.as_deref(), args, options)?;
            }

            ProceduralStatement::Block(inner_block) => {
                Self::execute_block(inner_block, ctx)?;
            }

            ProceduralStatement::Null => {
                // No-op
            }

            ProceduralStatement::Print { message } => {
                let val = ctx.evaluator.evaluate(message, &crate::Tuple::new(vec![]))?;
                println!("{}", val);
            }

            ProceduralStatement::Case {
                when_branches,
                else_block,
            } => {
                // Searched CASE: the first true condition runs.
                let mut executed = false;
                for (condition, statements) in when_branches {
                    if Self::eval_condition(condition, ctx, "CASE WHEN")? {
                        super::trace::emit_stmt(|| {
                            format!(
                                "CASE matched WHEN {}",
                                super::trace::preview_text(&condition.text, 100)
                            )
                        });
                        Self::execute_statements(statements, ctx)?;
                        executed = true;
                        break;
                    }
                }
                if !executed {
                    super::trace::emit_stmt(|| "CASE -> ELSE".to_string());
                    Self::run_case_else(else_block.as_deref(), ctx)?;
                }
            }

            ProceduralStatement::SimpleCase {
                operand,
                when_branches,
                else_block,
            } => {
                // Simple CASE: the operand is evaluated once and compared with
                // each WHEN list by SQL equality (`operand IN (values)`), so a
                // NULL operand matches nothing, as in PostgreSQL.
                let operand_val = Self::eval_expr(operand, ctx, "CASE")?;
                let operand_sql = crate::sql::interpolate::value_to_sql_literal(&operand_val);
                let mut executed = false;
                for (when_vals, statements) in when_branches {
                    let test = PlExpr::new(format!("({}) IN ({})", operand_sql, when_vals.text));
                    if Self::eval_condition(&test, ctx, "CASE WHEN")? {
                        super::trace::emit_stmt(|| {
                            format!(
                                "CASE {} matched WHEN {}",
                                super::trace::preview_value(&operand_val),
                                super::trace::preview_text(&when_vals.text, 80)
                            )
                        });
                        Self::execute_statements(statements, ctx)?;
                        executed = true;
                        break;
                    }
                }
                if !executed {
                    super::trace::emit_stmt(|| {
                        format!(
                            "CASE {} -> ELSE",
                            super::trace::preview_value(&operand_val)
                        )
                    });
                    Self::run_case_else(else_block.as_deref(), ctx)?;
                }
            }

            ProceduralStatement::SelectInto {
                query,
                variables,
                strict,
            } => {
                // The first row goes into the targets (NULLs when there is
                // none); STRICT wants exactly one row.
                let outcome = Self::run_sql_traced(ctx, "SQL", query)?;
                let found = pg_ext::assign_into(ctx, variables, outcome, *strict)?;
                pg_ext::set_row_count(ctx, u64::from(found));
                pg_ext::set_found(ctx, found);
                if !found && !*strict {
                    pg_ext::notify_not_found(ctx)?;
                }
            }

            ProceduralStatement::ExecuteDynamic {
                sql_expression,
                into_variables,
                using_parameters,
                strict,
            } => {
                // The command is computed, then run with the USING values as
                // its parameters: a value is never part of the command text
                // unless the routine itself concatenates it in.
                let command = match Self::eval_expr(sql_expression, ctx, "EXECUTE")? {
                    Value::String(command) => command,
                    Value::Null => return Err(Error::sql_state("22004", "query string argument of EXECUTE is null")),
                    other => {
                        return Err(Error::sql_state(
                            "42804",
                            format!("the command of EXECUTE must be text, not {}", other.data_type()),
                        ))
                    }
                };
                let mut params = Vec::with_capacity(using_parameters.len());
                for value in using_parameters {
                    params.push(Self::eval_expr(value, ctx, "EXECUTE … USING")?);
                }
                let command = if !params.is_empty() && command.contains('?') {
                    rewrite_question_placeholders(&command)
                } else {
                    command
                };
                let capture_select = ctx.capture_unbound_selects
                    && into_variables.is_empty()
                    && is_unbound_select_head(command.trim_start());
                let outcome = Self::run_dynamic_traced(ctx, "EXECUTE DYNAMIC", &command, params)?;
                pg_ext::set_row_count(ctx, outcome.row_count);
                if !into_variables.is_empty() {
                    let found = pg_ext::assign_into(ctx, into_variables, outcome, *strict)?;
                    pg_ext::set_found(ctx, found);
                } else if capture_select {
                    super::host_channel::push_call_result_set(outcome.columns, outcome.rows);
                }
            }

            ProceduralStatement::Assert { condition, message } => {
                if !Self::eval_condition(condition, ctx, "ASSERT")? {
                    let msg = match message {
                        Some(expr) => {
                            let val = Self::eval_expr(expr, ctx, "ASSERT message")?;
                            match val {
                                Value::String(s) => s,
                                Value::Null => "assertion failed".to_string(),
                                other => other.to_string(),
                            }
                        }
                        None => "assertion failed".to_string(),
                    };
                    return Err(Error::Raised {
                        sqlstate: "P0004".to_string(),
                        message: msg,
                        detail: None,
                        hint: None,
                    });
                }
            }

            ProceduralStatement::GetDiagnostics { stacked, items } => {
                pg_ext::exec_get_diagnostics(ctx, *stacked, items)?;
            }

            // Cursor variables: cursors of the session running the routine.
            ProceduralStatement::OpenCursor {
                cursor_name,
                query,
                dynamic_query,
                arguments,
            } => cursor_vars::open(ctx, cursor_name, query.as_deref(), dynamic_query.as_ref(), arguments)?,
            ProceduralStatement::FetchCursor {
                cursor_name,
                into_variables,
                direction,
                move_only,
            } => cursor_vars::fetch(ctx, cursor_name, *direction, into_variables, *move_only)?,
            ProceduralStatement::CloseCursor { cursor_name } => cursor_vars::close(ctx, cursor_name)?,

            ProceduralStatement::ReturnNext { value } => {
                super::trace::emit_stmt(|| "RETURN NEXT".to_string());
                let Some(cols) = ctx.srf_columns.clone() else {
                    return Err(Error::sql_state(
                        "42804",
                        "RETURN NEXT requires set-returning function context",
                    ));
                };
                match value {
                    None => {
                        if cols.is_empty() {
                            return Err(Error::sql_state(
                                "42601",
                                "RETURN NEXT must have a parameter unless function has OUT or TABLE parameters",
                            ));
                        }
                        let mut row = Vec::with_capacity(cols.len());
                        for (col_name, _) in &cols {
                            let val = ctx
                                .scope
                                .find(col_name, false)
                                .map(|(_, v)| v.value.clone())
                                .unwrap_or(Value::Null);
                            row.push(val);
                        }
                        Self::push_srf_row(ctx, row)?;
                    }
                    Some(expr) => {
                        let trimmed = expr.text.trim();
                        if let Some(rec_vals) = pg_ext::record_values(ctx, trimmed) {
                            Self::push_srf_row(ctx, rec_vals)?;
                        } else if let Some(fn_head) =
                            extract_call_head(trimmed).filter(|fn_head| {
                                crate::sql::procedural::srf::lookup_user_function(fn_head).is_some_and(
                                    |(_, meta)| {
                                        meta.return_shape.is_set_returning()
                                            || matches!(
                                                meta.return_shape,
                                                crate::sql::procedural::meta::RoutineReturnShape::CompositeOut(_)
                                                    | crate::sql::procedural::meta::RoutineReturnShape::CompositeType(_)
                                            )
                                    },
                                )
                            })
                        {
                            let _ = fn_head;
                            let sql = format!("SELECT * FROM {trimmed}");
                            let outcome = Self::run_sql_traced(ctx, "SQL", &sql)?;
                            for row in outcome.rows {
                                Self::push_srf_row(ctx, row)?;
                            }
                        } else if cols.len() <= 1 {
                            let val = Self::eval_expr(expr, ctx, "RETURN NEXT")?;
                            Self::push_srf_row(ctx, vec![val])?;
                        } else {
                            // Composite / multi-column expression such as `ROW(a, b)` -> `(a, b)`.
                            let inner = trimmed
                                .strip_prefix("ROW(")
                                .or_else(|| trimmed.strip_prefix("row("))
                                .or_else(|| trimmed.strip_prefix('('))
                                .and_then(|s| s.strip_suffix(')'))
                                .unwrap_or(trimmed);
                            let sql = format!("SELECT {inner}");
                            let outcome = Self::run_sql_traced(ctx, "SQL", &sql)?;
                            let row = outcome.rows.into_iter().next().unwrap_or_default();
                            Self::push_srf_row(ctx, row)?;
                        }
                    }
                }
            }

            ProceduralStatement::ReturnQuery { query } => {
                if ctx.srf_columns.is_none() {
                    return Err(Error::sql_state(
                        "42804",
                        "RETURN QUERY requires set-returning function context",
                    ));
                }
                let outcome = Self::run_sql_traced(ctx, "RETURN QUERY", query)?;
                for row in outcome.rows {
                    Self::push_srf_row(ctx, row)?;
                }
            }

            ProceduralStatement::ReturnQueryExecute {
                sql_expression,
                using_parameters,
            } => {
                if ctx.srf_columns.is_none() {
                    return Err(Error::sql_state(
                        "42804",
                        "RETURN QUERY EXECUTE requires set-returning function context",
                    ));
                }
                let command = match Self::eval_expr(sql_expression, ctx, "RETURN QUERY EXECUTE")? {
                    Value::String(s) => s,
                    Value::Null => {
                        return Err(Error::sql_state(
                            "22004",
                            "query string argument of RETURN QUERY EXECUTE is null",
                        ))
                    }
                    other => {
                        return Err(Error::sql_state(
                            "42804",
                            format!("RETURN QUERY EXECUTE command must be text, got {}", other.data_type()),
                        ))
                    }
                };
                let mut params = Vec::with_capacity(using_parameters.len());
                for arg in using_parameters {
                    params.push(Self::eval_expr(arg, ctx, "RETURN QUERY EXECUTE USING")?);
                }
                let outcome = Self::run_dynamic_traced(ctx, "RETURN QUERY EXECUTE", &command, params)?;
                for row in outcome.rows {
                    Self::push_srf_row(ctx, row)?;
                }
            }

            ProceduralStatement::ForExecute {
                label,
                record_variable,
                sql_expression,
                using_parameters,
                body,
            } => {
                let command = match Self::eval_expr(sql_expression, ctx, "FOR … IN EXECUTE")? {
                    Value::String(s) => s,
                    Value::Null => {
                        return Err(Error::sql_state(
                            "22004",
                            "query string argument of FOR … IN EXECUTE is null",
                        ))
                    }
                    other => {
                        return Err(Error::sql_state(
                            "42804",
                            format!("FOR … IN EXECUTE command must be text, got {}", other.data_type()),
                        ))
                    }
                };
                let mut params = Vec::with_capacity(using_parameters.len());
                for arg in using_parameters {
                    params.push(Self::eval_expr(arg, ctx, "FOR … IN EXECUTE USING")?);
                }
                let outcome = Self::run_dynamic_traced(ctx, "FOR EXECUTE", &command, params)?;
                Self::run_for_rows(ctx, label.as_deref(), record_variable, outcome, body)?;
            }

            ProceduralStatement::ForEachArray {
                label,
                variable,
                slice,
                array_expr,
                body,
            } => {
                let arr_val = Self::eval_expr(array_expr, ctx, "FOREACH")?;
                let items = match arr_val {
                    Value::Null => Vec::new(),
                    Value::Array(arr) => slice_array_items(arr, *slice),
                    other => {
                        return Err(Error::sql_state(
                            "42804",
                            format!("FOREACH expression must yield an array, not {}", other.data_type()),
                        ))
                    }
                };
                let target_name = pg_ext::declared_name(ctx, variable).ok_or_else(|| {
                    Error::sql_state("42601", format!("FOREACH variable \"{variable}\" is not declared"))
                })?;
                let declared_dt = ctx
                    .scope
                    .find(&target_name, true)
                    .and_then(|(_, v)| v.data_type.clone());
                let mut looped = false;
                let mut iterations = 0u64;
                for item in items {
                    Self::loop_tick(ctx, &mut iterations)?;
                    looped = true;
                    let casted = Self::cast_to_declared(ctx, item, declared_dt.as_ref(), &target_name)?;
                    pg_ext::assign_rowtype_or_forget(ctx, &target_name, &casted);
                    ctx.scope.set(&target_name, casted)?;
                    if matches!(Self::run_loop_body(body, label.as_deref(), ctx)?, LoopFlow::Leave) {
                        break;
                    }
                }
                pg_ext::set_found(ctx, looped);
            }

            ProceduralStatement::ForQuery {
                label,
                record_variable,
                query,
                body,
            } => {
                if let Some((declared_cursor, portal)) = cursor_vars::try_open_for_loop(ctx, query)? {
                    Self::run_for_cursor_loop(ctx, label.as_deref(), record_variable, &declared_cursor, &portal, body)?;
                } else {
                    let outcome = Self::run_sql_traced(ctx, "FOR QUERY", query)?;
                    Self::run_for_rows(ctx, label.as_deref(), record_variable, outcome, body)?;
                }
            }

            ProceduralStatement::Call {
                procedure_name,
                arguments,
            } => {
                let mut rendered = Vec::with_capacity(arguments.len());
                let empty = crate::Tuple::new(vec![]);
                for arg in arguments {
                    let v = ctx.evaluator.evaluate(arg, &empty)?;
                    rendered.push(crate::sql::interpolate::value_to_sql_literal(&v));
                }
                let call_sql = format!("CALL {procedure_name}({})", rendered.join(", "));
                let _ = Self::run_sql_traced(ctx, "CALL", &call_sql)?;
            }
        }

        Ok(())
    }

    fn emit_sql_outcome(label: &str, sql: &str, elapsed_us: u128, res: &Result<pg_ext::SqlOutcome>) {
        let preview = super::trace::preview_text(sql, 160);
        match res {
            Ok(outcome) => {
                super::trace::emit_stmt(|| format!("{label}: {preview} => rows={} ({elapsed_us} us)", outcome.row_count));
            }
            Err(err) => {
                super::trace::emit_stmt(|| format!("{label}: {preview} => ERROR: {err} ({elapsed_us} us)"));
            }
        }
    }

    fn run_sql_traced(ctx: &mut ExecutionContext<'_>, label: &str, sql: &str) -> Result<pg_ext::SqlOutcome> {
        if !super::trace::statements_enabled() || sql.starts_with('\u{1}') {
            return pg_ext::run_sql(ctx, sql);
        }
        let started = std::time::Instant::now();
        let res = pg_ext::run_sql(ctx, sql);
        Self::emit_sql_outcome(label, sql, started.elapsed().as_micros(), &res);
        res
    }

    fn run_dynamic_traced(
        ctx: &mut ExecutionContext<'_>,
        label: &str,
        sql: &str,
        params: Vec<Value>,
    ) -> Result<pg_ext::SqlOutcome> {
        if !super::trace::statements_enabled() {
            return pg_ext::run_dynamic(ctx, sql, params);
        }
        let started = std::time::Instant::now();
        let res = pg_ext::run_dynamic(ctx, sql, params);
        Self::emit_sql_outcome(label, sql, started.elapsed().as_micros(), &res);
        res
    }

    /// The ELSE of a CASE statement; with no ELSE and no matching WHEN,
    /// PostgreSQL raises `case not found` (SQLSTATE 20000).
    fn run_case_else(else_block: Option<&[ProceduralStatement]>, ctx: &mut ExecutionContext<'_>) -> Result<()> {
        match else_block {
            Some(stmts) => Self::execute_statements(stmts, ctx),
            None => Err(Error::sql_state(
                "20000",
                "case not found: no WHEN branch of the CASE statement matched and it has no ELSE",
            )),
        }
    }

    /// Shared row-iteration helper for `ForQuery` and `ForExecute`.
    fn run_for_rows(
        ctx: &mut ExecutionContext<'_>,
        label: Option<&str>,
        record_variable: &str,
        outcome: pg_ext::SqlOutcome,
        body: &[ProceduralStatement],
    ) -> Result<()> {
        let columns = outcome.columns;
        let rows = outcome.rows;
        let mut looped = false;
        let declared_var = pg_ext::declared_name(ctx, record_variable);
        let declared = declared_var
            .as_deref()
            .and_then(|n| ctx.scope.get(n).map(|v| v.data_type.clone()));
        let var_name = declared_var.unwrap_or_else(|| record_variable.to_string());
        ctx.push_scope();
        let result = (|| -> Result<()> {
            if declared.is_none() {
                ctx.scope.declare(
                    var_name.clone(),
                    Variable {
                        value: Value::Null,
                        data_type: None,
                        is_constant: false,
                        not_null: false,
                    },
                )?;
            }
            let mut iterations = 0u64;
            for row in rows {
                Self::loop_tick(ctx, &mut iterations)?;
                looped = true;
                pg_ext::set_loop_row(
                    ctx,
                    &var_name,
                    &columns,
                    row,
                    declared.as_ref().and_then(|d| d.as_ref()),
                )?;
                if matches!(Self::run_loop_body(body, label, ctx)?, LoopFlow::Leave) {
                    break;
                }
            }
            Ok(())
        })();
        ctx.pop_scope();
        result?;
        pg_ext::set_found(ctx, looped);
        Ok(())
    }

    /// Stream rows one at a time from an open bound cursor variable so `WHERE CURRENT OF`
    /// sees the cursor positioned on the current iteration's row inside the loop body.
    fn run_for_cursor_loop(
        ctx: &mut ExecutionContext<'_>,
        label: Option<&str>,
        record_variable: &str,
        declared_cursor: &str,
        portal: &str,
        body: &[ProceduralStatement],
    ) -> Result<()> {
        let mut looped = false;
        let declared_var = pg_ext::declared_name(ctx, record_variable);
        let declared = declared_var
            .as_deref()
            .and_then(|n| ctx.scope.get(n).map(|v| v.data_type.clone()));
        let var_name = declared_var.unwrap_or_else(|| record_variable.to_string());
        ctx.push_scope();
        let result = (|| -> Result<()> {
            if declared.is_none() {
                ctx.scope.declare(
                    var_name.clone(),
                    Variable {
                        value: Value::Null,
                        data_type: None,
                        is_constant: false,
                        not_null: false,
                    },
                )?;
            }
            let mut iterations = 0u64;
            loop {
                let outcome = cursor_vars::fetch_next_for_loop(ctx, portal)?;
                let Some(row) = outcome.rows.into_iter().next() else {
                    break;
                };
                Self::loop_tick(ctx, &mut iterations)?;
                looped = true;
                pg_ext::set_loop_row(
                    ctx,
                    &var_name,
                    &outcome.columns,
                    row,
                    declared.as_ref().and_then(|d| d.as_ref()),
                )?;
                if matches!(Self::run_loop_body(body, label, ctx)?, LoopFlow::Leave) {
                    break;
                }
            }
            Ok(())
        })();
        cursor_vars::close_for_loop(ctx, declared_cursor, portal);
        ctx.pop_scope();
        result?;
        pg_ext::set_found(ctx, looped);
        Ok(())
    }
}

std::thread_local! {
    static TXN_CONTROL_FORBIDDEN: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// RAII guard preventing `COMMIT`/`ROLLBACK` inside functions, triggers, and `EXCEPTION` handlers (`2D000`).
pub(crate) struct TxnControlForbiddenGuard;

impl Drop for TxnControlForbiddenGuard {
    fn drop(&mut self) {
        TXN_CONTROL_FORBIDDEN.with(|c| c.set(c.get().saturating_sub(1)));
    }
}

/// Enter a scope (function, trigger, or `EXCEPTION` block) where `COMMIT`/`ROLLBACK` are forbidden (`2D000`).
pub(crate) fn forbid_txn_control() -> TxnControlForbiddenGuard {
    TXN_CONTROL_FORBIDDEN.with(|c| c.set(c.get().saturating_add(1)));
    TxnControlForbiddenGuard
}

/// True when the executing stack is inside a function, trigger, or `EXCEPTION` subblock.
#[inline]
pub(crate) fn is_txn_control_forbidden() -> bool {
    TXN_CONTROL_FORBIDDEN.with(|c| c.get() > 0)
}

/// Approximate heap footprint of a [`Value`] for bounding set-returning accumulation.
fn approx_value_bytes(val: &Value) -> usize {
    match val {
        Value::String(s) | Value::Json(s) | Value::Numeric(s) => 24 + s.len(),
        Value::Bytes(b) => 24 + b.len(),
        Value::Array(items) => 24 + items.iter().map(approx_value_bytes).sum::<usize>(),
        _ => 16,
    }
}

/// Flatten or slice an array value for `FOREACH var [SLICE n] IN ARRAY`.
fn slice_array_items(items: Vec<Value>, slice: u32) -> Vec<Value> {
    if slice == 0 {
        let mut flat = Vec::with_capacity(items.len());
        flatten_scalars(items, &mut flat);
        flat
    } else {
        items
    }
}

fn flatten_scalars(items: Vec<Value>, out: &mut Vec<Value>) {
    for item in items {
        match item {
            Value::Array(nested) => flatten_scalars(nested, out),
            scalar => out.push(scalar),
        }
    }
}

/// True if `trimmed` begins an unbound row-returning SQL query for MySQL `CALL` capture.
fn is_unbound_select_head(trimmed: &str) -> bool {
    crate::starts_with_icase(trimmed, "SELECT")
        || crate::starts_with_icase(trimmed, "WITH")
        || crate::starts_with_icase(trimmed, "VALUES")
}

/// Rewrite unquoted `?` parameter markers (MySQL `PREPARE ... EXECUTE ... USING`)
/// sequentially into PostgreSQL `$1`, `$2`, ... placeholders.
fn rewrite_question_placeholders(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 8);
    let mut i = 0usize;
    let mut param_idx = 0usize;
    while i < bytes.len() {
        let b = *bytes.get(i).unwrap_or(&0);
        if b == b'\'' || b == b'"' {
            let q = b;
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes.get(i) == Some(&q) {
                    if bytes.get(i + 1) == Some(&q) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str(sql.get(start..i).unwrap_or(""));
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            let start = i;
            while i < bytes.len() && bytes.get(i) != Some(&b'\n') {
                i += 1;
            }
            out.push_str(sql.get(start..i).unwrap_or(""));
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let start = i;
            i += 2;
            while i < bytes.len() {
                if bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/') {
                    i += 2;
                    break;
                }
                i += 1;
            }
            out.push_str(sql.get(start..i).unwrap_or(""));
            continue;
        }
        if b == b'?' && !matches!(bytes.get(i + 1), Some(b'|' | b'&')) {
            param_idx += 1;
            out.push('$');
            out.push_str(&param_idx.to_string());
            i += 1;
            continue;
        }
        if let Some(ch) = sql.get(i..).and_then(|s| s.chars().next()) {
            out.push(ch);
            i += ch.len_utf8();
        } else {
            i += 1;
        }
    }
    out
}

/// If `trimmed` is a single balanced function call `[schema.]fn(args)`, return `[schema.]fn`.
fn extract_call_head(trimmed: &str) -> Option<&str> {
    if !trimmed.ends_with(')') {
        return None;
    }
    let bytes = trimmed.as_bytes();
    let open = trimmed.find('(')?;
    let head = trimmed.get(..open)?.trim();
    if head.is_empty() || head.eq_ignore_ascii_case("ROW") {
        return None;
    }
    if !head
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'"' | b'$'))
    {
        return None;
    }
    let mut depth = 0usize;
    let mut in_sq = false;
    let mut i = open;
    while i < bytes.len() {
        let b = *bytes.get(i)?;
        if in_sq {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_sq = false;
            }
        } else if b == b'\'' {
            in_sq = true;
        } else if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return (i + 1 == bytes.len()).then_some(head);
            }
        }
        i += 1;
    }
    None
}

/// Convert a Value to i64 for loop iteration
fn value_to_i64(value: &Value) -> Result<i64> {
    match value {
        Value::Int2(v) => Ok(*v as i64),
        Value::Int4(v) => Ok(*v as i64),
        Value::Int8(v) => Ok(*v),
        Value::Float4(v) if v.is_finite() => Ok(v.round() as i64),
        Value::Float8(v) if v.is_finite() => Ok(v.round() as i64),
        Value::Numeric(s) => {
            use rust_decimal::prelude::{Decimal, ToPrimitive};
            let dec = s.trim().parse::<Decimal>().map_err(|_| {
                Error::type_conversion(format!("Cannot convert NUMERIC '{}' to integer for loop iteration", s))
            })?;
            dec.round().to_i64().ok_or_else(|| {
                Error::type_conversion(format!("NUMERIC '{}' out of range for loop iteration", s))
            })
        }
        _ => Err(Error::type_conversion(format!(
            "Cannot convert {} to integer for loop iteration",
            value.data_type()
        ))),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn test_variable_scope() {
        let mut scope = VariableScope::new();

        scope
            .declare(
                "x".to_string(),
                Variable {
                    value: Value::Int4(10),
                    data_type: Some(DataType::Int4),
                    is_constant: false,
                    not_null: false,
                },
            )
            .unwrap();

        assert_eq!(scope.get("x").unwrap().value, Value::Int4(10));

        scope.set("x", Value::Int4(20)).unwrap();
        assert_eq!(scope.get("x").unwrap().value, Value::Int4(20));
    }

    #[test]
    fn test_constant_assignment() {
        let mut scope = VariableScope::new();

        scope
            .declare(
                "PI".to_string(),
                Variable {
                    value: Value::Float8(3.14159),
                    data_type: Some(DataType::Float8),
                    is_constant: true,
                    not_null: false,
                },
            )
            .unwrap();

        // Should fail
        let result = scope.set("PI", Value::Float8(3.0));
        assert!(result.is_err());
    }

    #[test]
    fn test_nested_scope() {
        let mut parent = VariableScope::new();
        parent
            .declare(
                "outer".to_string(),
                Variable {
                    value: Value::Int4(1),
                    data_type: Some(DataType::Int4),
                    is_constant: false,
                    not_null: false,
                },
            )
            .unwrap();

        let child = VariableScope::with_parent(parent);

        // Should find variable from parent
        assert!(child.get("outer").is_some());
    }

    #[test]
    fn test_try_set_same_type() {
        let mut scope = VariableScope::new();
        scope
            .declare(
                "i".to_string(),
                Variable {
                    value: Value::Int4(1),
                    data_type: Some(DataType::Int4),
                    is_constant: false,
                    not_null: false,
                },
            )
            .unwrap();
        scope
            .declare(
                "big".to_string(),
                Variable {
                    value: Value::Int8(1),
                    data_type: Some(DataType::Int8),
                    is_constant: false,
                    not_null: false,
                },
            )
            .unwrap();
        scope
            .declare(
                "f".to_string(),
                Variable {
                    value: Value::Float8(1.5),
                    data_type: Some(DataType::Float8),
                    is_constant: false,
                    not_null: false,
                },
            )
            .unwrap();
        scope
            .declare(
                "flag".to_string(),
                Variable {
                    value: Value::Boolean(false),
                    data_type: Some(DataType::Boolean),
                    is_constant: false,
                    not_null: false,
                },
            )
            .unwrap();
        scope
            .declare(
                "s".to_string(),
                Variable {
                    value: Value::String("init".to_string()),
                    data_type: Some(DataType::Text),
                    is_constant: false,
                    not_null: false,
                },
            )
            .unwrap();
        scope
            .declare(
                "c".to_string(),
                Variable {
                    value: Value::Int4(7),
                    data_type: Some(DataType::Int4),
                    is_constant: true,
                    not_null: false,
                },
            )
            .unwrap();
        scope
            .declare(
                "nn".to_string(),
                Variable {
                    value: Value::Int4(9),
                    data_type: Some(DataType::Int4),
                    is_constant: false,
                    not_null: true,
                },
            )
            .unwrap();

        assert!(scope.try_set_same_type("i", &Value::Int4(42)));
        assert_eq!(scope.get("i").unwrap().value, Value::Int4(42));
        assert!(scope.try_set_same_type("big", &Value::Int8(99)));
        assert_eq!(scope.get("big").unwrap().value, Value::Int8(99));
        assert!(scope.try_set_same_type("f", &Value::Float8(2.5)));
        assert_eq!(scope.get("f").unwrap().value, Value::Float8(2.5));
        assert!(scope.try_set_same_type("flag", &Value::Boolean(true)));
        assert_eq!(scope.get("flag").unwrap().value, Value::Boolean(true));
        assert!(scope.try_set_same_type("s", &Value::String("next".to_string())));
        assert_eq!(scope.get("s").unwrap().value, Value::String("next".to_string()));

        // Reject constant, null on NOT NULL, mismatched type, and undeclared.
        assert!(!scope.try_set_same_type("c", &Value::Int4(8)));
        assert!(!scope.try_set_same_type("nn", &Value::Null));
        assert!(!scope.try_set_same_type("i", &Value::Int8(5)));
        assert!(!scope.try_set_same_type("missing", &Value::Int4(1)));

        // Inner scope case-insensitive shadow must fall back rather than update outer `i`.
        let mut child = VariableScope::with_parent(scope);
        child
            .declare(
                "I".to_string(),
                Variable {
                    value: Value::Int4(0),
                    data_type: Some(DataType::Int4),
                    is_constant: false,
                    not_null: false,
                },
            )
            .unwrap();
        assert!(!child.try_set_same_type("i", &Value::Int4(123)));
        assert!(child.try_set_same_type("big", &Value::Int8(555)));
        assert_eq!(child.get("big").unwrap().value, Value::Int8(555));
        assert_eq!(child.parent.as_ref().unwrap().get("i").unwrap().value, Value::Int4(42));

        // Alias presence must fall back.
        child.declare_alias("alias_big".to_string(), "big".to_string());
        assert!(!child.try_set_same_type("big", &Value::Int8(777)));
    }
}
