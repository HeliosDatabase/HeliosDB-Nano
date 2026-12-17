//! Procedural Language AST
//!
//! Unified AST for procedural SQL dialects (PL/pgSQL, T-SQL, PL/SQL, DB2 PL).
//! This module provides a common representation that all dialects can be translated to.

use crate::sql::LogicalExpr;
use crate::DataType;
use serde::{Deserialize, Serialize};

/// A procedural expression (a condition, an assigned value, a loop bound, a
/// DECLARE default, a RETURN value), kept as the SQL text the routine was
/// written with.
///
/// It is evaluated at run time as `SELECT <text>`, after the `$`-sigil
/// interpolation every body statement already goes through (`$name` from the
/// variable scope, `$N` from the call's arguments). The parser used to wrap
/// this text in a string literal that the runtime then took at face value, so
/// every IF condition was false and `x := 1 + 1` stored the text `1 + 1`.
#[derive(Debug, Serialize, Deserialize)]
pub struct PlExpr {
    /// The expression as written (trimmed).
    pub text: String,
    /// Lazily compiled scalar fast-VM representation.
    #[serde(skip, default)]
    pub compiled: std::sync::OnceLock<Option<super::compiled_expr::CompiledPlExpr>>,
}

impl Clone for PlExpr {
    fn clone(&self) -> Self {
        let compiled = std::sync::OnceLock::new();
        if let Some(cached) = self.compiled.get() {
            let _ = compiled.set(cached.clone());
        }
        Self {
            text: self.text.clone(),
            compiled,
        }
    }
}

impl PartialEq for PlExpr {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}

impl Eq for PlExpr {}

/// The expression text `GET DIAGNOSTICS target = ROW_COUNT` assigns from:
/// the row count of the routine's last statement. Not SQL: no body can write it.
pub const ROW_COUNT_EXPR: &str = "\u{1}row_count";

impl PlExpr {
    /// An expression with the given SQL text.
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            compiled: std::sync::OnceLock::new(),
        }
    }
}

/// Procedural SQL dialect
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProceduralDialect {
    /// PostgreSQL PL/pgSQL
    PlPgSql,
    /// Microsoft T-SQL
    TSql,
    /// Oracle PL/SQL
    PlSql,
    /// IBM DB2 SQL PL
    Db2Pl,
    /// Auto-detected (based on syntax patterns)
    Auto,
}

impl Default for ProceduralDialect {
    fn default() -> Self {
        ProceduralDialect::Auto
    }
}

impl std::fmt::Display for ProceduralDialect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProceduralDialect::PlPgSql => write!(f, "PL/pgSQL"),
            ProceduralDialect::TSql => write!(f, "T-SQL"),
            ProceduralDialect::PlSql => write!(f, "PL/SQL"),
            ProceduralDialect::Db2Pl => write!(f, "DB2 SQL PL"),
            ProceduralDialect::Auto => write!(f, "Auto"),
        }
    }
}

/// A procedural code block (BEGIN...END)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProceduralBlock {
    /// Optional label for the block
    pub label: Option<String>,
    /// Variable declarations (DECLARE section)
    pub declarations: Vec<VariableDeclaration>,
    /// Statements in the block
    pub statements: Vec<ProceduralStatement>,
    /// Exception handlers (exit the block after running)
    pub exception_handlers: Vec<ExceptionHandler>,
    /// MySQL `DECLARE CONTINUE HANDLER` handlers (resume at next statement)
    #[serde(default)]
    pub continue_handlers: Vec<ExceptionHandler>,
    /// Whether `NOT FOUND` (`02000`) is watched by a handler in this block
    #[serde(default)]
    pub not_found_watched: bool,
}

impl ProceduralBlock {
    pub fn new() -> Self {
        Self {
            label: None,
            declarations: Vec::new(),
            statements: Vec::new(),
            exception_handlers: Vec::new(),
            continue_handlers: Vec::new(),
            not_found_watched: false,
        }
    }

    /// Return `true` when this block performs only pure local scalar
    /// computation and control flow: no `%ROWTYPE`, `%TYPE`, bound cursors,
    /// SQL statements, dynamic execution, `PERFORM`, `CALL`, record-field
    /// references, or exception/continue handlers.
    pub fn is_pure_compute(&self) -> bool {
        self.exception_handlers.is_empty()
            && self.continue_handlers.is_empty()
            && !self.not_found_watched
            && self.declarations.iter().all(VariableDeclaration::is_pure_compute)
            && self.statements.iter().all(ProceduralStatement::is_pure_compute)
    }
}

fn is_pure_pl_expr(expr: &PlExpr) -> bool {
    let text = expr.text.trim();
    if text.is_empty() || expr.text == ROW_COUNT_EXPR {
        return false;
    }
    expr.compiled
        .get_or_init(|| super::compiled_expr::CompiledPlExpr::compile(text))
        .as_ref()
        .is_some_and(super::compiled_expr::CompiledPlExpr::is_pure_scalar)
}

impl Default for ProceduralBlock {
    fn default() -> Self {
        Self::new()
    }
}

/// Variable declaration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VariableDeclaration {
    /// Variable name
    pub name: String,
    /// Data type (optional for some dialects)
    pub data_type: Option<DataType>,
    /// Default/initial value
    pub default: Option<PlExpr>,
    /// Whether this is a constant
    pub is_constant: bool,
    /// NOT NULL constraint
    pub not_null: bool,
    /// `name CURSOR [(arguments)] FOR query`: the variable is a bound cursor.
    #[serde(default)]
    pub cursor: Option<CursorDeclaration>,
    /// `name table%ROWTYPE`: composite row variable pre-populated with `table`'s columns.
    #[serde(default)]
    pub rowtype_table: Option<String>,
    /// `name table.column%TYPE` or `name other_var%TYPE`.
    #[serde(default)]
    pub copied_type: Option<(String, String)>,
    /// `name ALIAS FOR target`: binds `name` directly to `$n` or another variable.
    #[serde(default)]
    pub alias_for: Option<String>,
    /// `name composite_type[]`: PL/pgSQL array whose element type is a user-defined composite or table rowtype.
    #[serde(default)]
    pub composite_array_elem: Option<String>,
}

impl VariableDeclaration {
    fn is_pure_compute(&self) -> bool {
        self.cursor.is_none()
            && self.rowtype_table.is_none()
            && self.copied_type.is_none()
            && self.composite_array_elem.is_none()
            && self.default.as_ref().is_none_or(is_pure_pl_expr)
    }
}

/// A bound cursor variable's declaration: `CURSOR [(arguments)] [WITH | WITHOUT HOLD] FOR query`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CursorDeclaration {
    /// The names of the cursor's arguments, in order.
    pub arguments: Vec<String>,
    /// The query, as written.
    pub query: String,
    /// `WITH HOLD`: survive intra-routine `COMMIT` (still closes at routine exit unless returned `refcursor`).
    #[serde(default)]
    pub with_hold: bool,
}

/// Procedural statement
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ProceduralStatement {
    /// Variable assignment (SET, :=, =)
    Assignment { target: String, value: PlExpr },

    /// IF statement
    If {
        condition: PlExpr,
        then_block: Vec<ProceduralStatement>,
        elsif_branches: Vec<(PlExpr, Vec<ProceduralStatement>)>,
        else_block: Option<Vec<ProceduralStatement>>,
    },

    /// CASE statement (searched)
    Case {
        when_branches: Vec<(PlExpr, Vec<ProceduralStatement>)>,
        else_block: Option<Vec<ProceduralStatement>>,
    },

    /// CASE statement (simple)
    SimpleCase {
        operand: PlExpr,
        when_branches: Vec<(PlExpr, Vec<ProceduralStatement>)>,
        else_block: Option<Vec<ProceduralStatement>>,
    },

    /// LOOP statement (infinite)
    Loop {
        label: Option<String>,
        body: Vec<ProceduralStatement>,
    },

    /// WHILE loop
    While {
        label: Option<String>,
        condition: PlExpr,
        body: Vec<ProceduralStatement>,
    },

    /// REPEAT ... UNTIL cond END REPEAT loop (MySQL)
    Repeat {
        label: Option<String>,
        body: Vec<ProceduralStatement>,
        until_condition: PlExpr,
    },

    /// FOR loop (numeric range)
    ForNumeric {
        label: Option<String>,
        variable: String,
        lower_bound: PlExpr,
        upper_bound: PlExpr,
        step: Option<PlExpr>,
        reverse: bool,
        body: Vec<ProceduralStatement>,
    },

    /// FOR loop (cursor/query result)
    ForQuery {
        label: Option<String>,
        record_variable: String,
        query: String,
        body: Vec<ProceduralStatement>,
    },

    /// `FOR rec IN EXECUTE dyn_sql [USING a, b] LOOP ... END LOOP`
    ForExecute {
        label: Option<String>,
        record_variable: String,
        sql_expression: PlExpr,
        using_parameters: Vec<PlExpr>,
        body: Vec<ProceduralStatement>,
    },

    /// `FOREACH var [SLICE n] IN ARRAY expr LOOP ... END LOOP`
    ForEachArray {
        label: Option<String>,
        variable: String,
        slice: u32,
        array_expr: PlExpr,
        body: Vec<ProceduralStatement>,
    },

    /// EXIT (break out of loop)
    Exit {
        label: Option<String>,
        when_condition: Option<PlExpr>,
    },

    /// CONTINUE (next iteration)
    Continue {
        label: Option<String>,
        when_condition: Option<PlExpr>,
    },

    /// RETURN statement
    Return { value: Option<PlExpr> },

    /// RETURN NEXT [expr] (for set-returning functions)
    ReturnNext { value: Option<PlExpr> },

    /// RETURN QUERY <static sql> (for set-returning functions)
    ReturnQuery { query: String },

    /// RETURN QUERY EXECUTE <dyn sql> [USING a, b] (for set-returning functions)
    ReturnQueryExecute {
        sql_expression: PlExpr,
        using_parameters: Vec<PlExpr>,
    },

    /// `ASSERT condition [, message]`
    Assert { condition: PlExpr, message: Option<PlExpr> },

    /// `GET [CURRENT | STACKED] DIAGNOSTICS var = item [, ...]`
    GetDiagnostics {
        stacked: bool,
        items: Vec<(String, String)>,
    },

    /// `RAISE [level] 'format', args… [USING option = expr, …]`,
    /// `RAISE [level] condition_name | SQLSTATE 'code' [USING …]`, or a bare
    /// `RAISE` (re-raise the error being handled).
    Raise {
        level: RaiseLevel,
        /// The SQLSTATE given by a condition name or `SQLSTATE 'code'`.
        condition: Option<String>,
        /// The format string; each `%` takes the next argument.
        format: Option<String>,
        args: Vec<PlExpr>,
        /// `USING` options by upper-case name: MESSAGE, DETAIL, HINT, ERRCODE.
        options: Vec<(String, PlExpr)>,
    },

    /// Execute SQL statement
    Execute {
        sql: String,
        into_variables: Vec<String>,
        #[serde(default)]
        strict: bool,
    },

    /// `EXECUTE command [INTO [STRICT] targets] [USING values]`: the command
    /// is computed, then run with the USING values bound as `$1`, `$2`, ….
    ExecuteDynamic {
        sql_expression: PlExpr,
        into_variables: Vec<String>,
        using_parameters: Vec<PlExpr>,
        strict: bool,
    },

    /// Nested block
    Block(ProceduralBlock),

    /// NULL statement (no-op)
    Null,

    /// PRINT (T-SQL)
    Print { message: LogicalExpr },

    /// SELECT INTO (fetch into variables)
    SelectInto {
        query: String,
        variables: Vec<String>,
        /// `INTO STRICT`: exactly one row, or an error.
        strict: bool,
    },

    /// `OPEN cursor [(arguments)]` for a bound cursor variable,
    /// `OPEN cursor FOR query` for an unbound static cursor, or
    /// `OPEN cursor FOR EXECUTE dyn_sql [USING ...]` for a dynamic cursor.
    OpenCursor {
        cursor_name: String,
        query: Option<String>,
        #[serde(default)]
        dynamic_query: Option<PlExpr>,
        /// The argument values of a bound cursor (or `USING` values of `FOR EXECUTE`), in order.
        arguments: Vec<PlExpr>,
    },

    /// `FETCH [direction FROM] cursor INTO targets`, or `MOVE [direction FROM]
    /// cursor` (`move_only`, no targets).
    FetchCursor {
        cursor_name: String,
        into_variables: Vec<String>,
        direction: FetchDirection,
        move_only: bool,
    },

    /// CLOSE cursor
    CloseCursor { cursor_name: String },

    /// CALL procedure
    Call {
        procedure_name: String,
        arguments: Vec<LogicalExpr>,
    },
}

impl ProceduralStatement {
    fn is_pure_compute(&self) -> bool {
        match self {
            ProceduralStatement::Assignment { target, value } => !target.contains('.') && is_pure_pl_expr(value),
            ProceduralStatement::If {
                condition,
                then_block,
                elsif_branches,
                else_block,
            } => {
                is_pure_pl_expr(condition)
                    && then_block.iter().all(Self::is_pure_compute)
                    && elsif_branches
                        .iter()
                        .all(|(cond, stmts)| is_pure_pl_expr(cond) && stmts.iter().all(Self::is_pure_compute))
                    && else_block
                        .as_ref()
                        .is_none_or(|stmts| stmts.iter().all(Self::is_pure_compute))
            }
            ProceduralStatement::Case {
                when_branches,
                else_block,
            } => {
                when_branches
                    .iter()
                    .all(|(cond, stmts)| is_pure_pl_expr(cond) && stmts.iter().all(Self::is_pure_compute))
                    && else_block
                        .as_ref()
                        .is_none_or(|stmts| stmts.iter().all(Self::is_pure_compute))
            }
            ProceduralStatement::Loop { label: _, body } => body.iter().all(Self::is_pure_compute),
            ProceduralStatement::While {
                label: _,
                condition,
                body,
            } => is_pure_pl_expr(condition) && body.iter().all(Self::is_pure_compute),
            ProceduralStatement::Repeat {
                label: _,
                body,
                until_condition,
            } => is_pure_pl_expr(until_condition) && body.iter().all(Self::is_pure_compute),
            ProceduralStatement::ForNumeric {
                label: _,
                variable,
                lower_bound,
                upper_bound,
                step,
                reverse: _,
                body,
            } => {
                !variable.contains('.')
                    && is_pure_pl_expr(lower_bound)
                    && is_pure_pl_expr(upper_bound)
                    && step.as_ref().is_none_or(is_pure_pl_expr)
                    && body.iter().all(Self::is_pure_compute)
            }
            ProceduralStatement::Exit {
                label: _,
                when_condition,
            }
            | ProceduralStatement::Continue {
                label: _,
                when_condition,
            } => when_condition.as_ref().is_none_or(is_pure_pl_expr),
            ProceduralStatement::Return { value } => value.as_ref().is_none_or(is_pure_pl_expr),
            ProceduralStatement::Block(inner) => inner.is_pure_compute(),
            ProceduralStatement::Null => true,
            ProceduralStatement::SimpleCase { .. }
            | ProceduralStatement::ForQuery { .. }
            | ProceduralStatement::ForExecute { .. }
            | ProceduralStatement::ForEachArray { .. }
            | ProceduralStatement::ReturnNext { .. }
            | ProceduralStatement::ReturnQuery { .. }
            | ProceduralStatement::ReturnQueryExecute { .. }
            | ProceduralStatement::Assert { .. }
            | ProceduralStatement::GetDiagnostics { .. }
            | ProceduralStatement::Raise { .. }
            | ProceduralStatement::Execute { .. }
            | ProceduralStatement::ExecuteDynamic { .. }
            | ProceduralStatement::Print { .. }
            | ProceduralStatement::SelectInto { .. }
            | ProceduralStatement::OpenCursor { .. }
            | ProceduralStatement::FetchCursor { .. }
            | ProceduralStatement::CloseCursor { .. }
            | ProceduralStatement::Call { .. } => false,
        }
    }
}

/// RAISE severity level
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaiseLevel {
    Debug,
    Log,
    Info,
    Notice,
    Warning,
    Exception,
}

impl Default for RaiseLevel {
    fn default() -> Self {
        RaiseLevel::Exception
    }
}

/// Cursor fetch direction
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FetchDirection {
    Next,
    Prior,
    First,
    Last,
    Absolute(i64),
    Relative(i64),
    All,
    Forward(Option<i64>),
    ForwardAll,
    Backward(Option<i64>),
    BackwardAll,
}

impl Default for FetchDirection {
    fn default() -> Self {
        FetchDirection::Next
    }
}

/// Exception handler
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExceptionHandler {
    /// Conditions to catch (e.g., "no_data_found", "others", "SQLSTATE '23505'")
    pub conditions: Vec<ExceptionCondition>,
    /// Handler body
    pub body: Vec<ProceduralStatement>,
}

/// Exception condition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ExceptionCondition {
    /// Named condition (e.g., "no_data_found", "division_by_zero")
    Named(String),
    /// SQLSTATE code
    SqlState(String),
    /// OTHERS (catch-all)
    Others,
}

/// Function/Procedure definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutineDefinition {
    /// Name of the routine
    pub name: String,
    /// Schema/owner (optional)
    pub schema: Option<String>,
    /// Parameters
    pub parameters: Vec<RoutineParameter>,
    /// Return type (None for procedures)
    pub return_type: Option<ReturnType>,
    /// Language (PLPGSQL, SQL, etc.)
    pub language: String,
    /// Volatility (VOLATILE, STABLE, IMMUTABLE)
    pub volatility: Volatility,
    /// Whether it's a SECURITY DEFINER
    pub security_definer: bool,
    /// Procedure/Function body
    pub body: ProceduralBlock,
    /// Original dialect
    pub dialect: ProceduralDialect,
}

/// Routine parameter
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutineParameter {
    /// Parameter name
    pub name: String,
    /// Data type
    pub data_type: DataType,
    /// Parameter mode (IN, OUT, INOUT)
    pub mode: ParameterMode,
    /// Default value
    pub default: Option<LogicalExpr>,
}

/// Parameter mode
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum ParameterMode {
    #[default]
    In,
    Out,
    InOut,
}

/// Return type for functions
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ReturnType {
    /// Single value
    Scalar(DataType),
    /// TABLE (set of rows)
    Table { columns: Vec<(String, DataType)> },
    /// SETOF (set of single type)
    SetOf(DataType),
    /// VOID
    Void,
}

/// Function volatility
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum Volatility {
    #[default]
    Volatile,
    Stable,
    Immutable,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn test_procedural_block() {
        let mut block = ProceduralBlock::new();
        block.label = Some("outer_block".to_string());
        block.declarations.push(VariableDeclaration {
            name: "counter".to_string(),
            data_type: Some(DataType::Int4),
            default: None,
            is_constant: false,
            not_null: false,
            cursor: None,
            rowtype_table: None,
            copied_type: None,
            alias_for: None,
            composite_array_elem: None,
        });
        block.statements.push(ProceduralStatement::Null);

        assert_eq!(block.label, Some("outer_block".to_string()));
        assert_eq!(block.declarations.len(), 1);
        assert_eq!(block.statements.len(), 1);
    }

    #[test]
    fn test_dialect_display() {
        assert_eq!(ProceduralDialect::PlPgSql.to_string(), "PL/pgSQL");
        assert_eq!(ProceduralDialect::TSql.to_string(), "T-SQL");
        assert_eq!(ProceduralDialect::PlSql.to_string(), "PL/SQL");
        assert_eq!(ProceduralDialect::Db2Pl.to_string(), "DB2 SQL PL");
    }

    #[test]
    fn test_variable_declaration() {
        let decl = VariableDeclaration {
            name: "my_var".to_string(),
            data_type: Some(DataType::Text),
            default: None,
            is_constant: true,
            not_null: true,
            cursor: None,
            rowtype_table: None,
            copied_type: None,
            alias_for: None,
            composite_array_elem: None,
        };

        assert!(decl.is_constant);
        assert!(decl.not_null);
    }

    #[test]
    fn test_is_pure_compute() {
        let make_decl = |name: &str, default: Option<&str>| VariableDeclaration {
            name: name.to_string(),
            data_type: Some(DataType::Int8),
            default: default.map(PlExpr::new),
            is_constant: false,
            not_null: false,
            cursor: None,
            rowtype_table: None,
            copied_type: None,
            alias_for: None,
            composite_array_elem: None,
        };

        let mut pure_block = ProceduralBlock::new();
        pure_block.declarations.push(make_decl("acc", Some("0")));
        pure_block.statements.push(ProceduralStatement::ForNumeric {
            label: None,
            variable: "i".to_string(),
            lower_bound: PlExpr::new("1"),
            upper_bound: PlExpr::new("10"),
            step: None,
            reverse: false,
            body: vec![ProceduralStatement::Assignment {
                target: "acc".to_string(),
                value: PlExpr::new("acc + i"),
            }],
        });
        pure_block.statements.push(ProceduralStatement::Return {
            value: Some(PlExpr::new("acc")),
        });
        assert!(pure_block.is_pure_compute());

        let mut rowtype_block = pure_block.clone();
        rowtype_block.declarations = vec![VariableDeclaration {
            rowtype_table: Some("users".to_string()),
            ..make_decl("rec", None)
        }];
        assert!(!rowtype_block.is_pure_compute());

        let mut sql_default = pure_block.clone();
        sql_default.declarations = vec![make_decl("acc", Some("(SELECT count(*) FROM users)"))];
        assert!(!sql_default.is_pure_compute());

        let mut with_sql_stmt = pure_block.clone();
        with_sql_stmt.statements.push(ProceduralStatement::Execute {
            sql: "SELECT 1".to_string(),
            into_variables: Vec::new(),
            strict: false,
        });
        assert!(!with_sql_stmt.is_pure_compute());

        let mut with_exc = pure_block.clone();
        with_exc.exception_handlers.push(ExceptionHandler {
            conditions: vec![ExceptionCondition::Others],
            body: vec![ProceduralStatement::Null],
        });
        assert!(!with_exc.is_pure_compute());

        let mut with_return_query = pure_block.clone();
        with_return_query.statements.push(ProceduralStatement::ReturnQuery {
            query: "SELECT 1".to_string(),
        });
        assert!(!with_return_query.is_pure_compute());
    }
}
