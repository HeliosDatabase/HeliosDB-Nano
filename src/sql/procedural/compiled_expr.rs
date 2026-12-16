//! Fast, zero-SQL-planner scalar expression VM for PL/pgSQL expressions.
//!
//! Compiles a scalar PL/pgSQL expression text once via `sqlparser` into an
//! in-memory expression tree ([`CompiledPlExpr`]) and evaluates it directly
//! against a [`VariableScope`] and positional parameters without invoking the
//! SQL planner or executor.
//!
//! Any expression containing constructs outside the fast VM's exact PostgreSQL
//! semantics (such as subqueries, `FROM` clauses, unknown functions, pattern
//! matching, or JSON operators) returns `None` from [`CompiledPlExpr::compile`]
//! so callers fall back cleanly to `SELECT <expr>`.

use super::runtime::VariableScope;
use crate::{Error, Result, Value};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use sqlparser::ast::{
    BinaryOperator as SqlBinaryOp, CastKind, DataType as SqlDataType, Expr, FunctionArg, FunctionArgExpr,
    FunctionArguments, GroupByExpr, SelectItem, SetExpr, Statement, Subscript, UnaryOperator as SqlUnaryOp,
    Value as SqlValue,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser as SqlParser;
use std::cmp::Ordering;

/// A compiled scalar PL/pgSQL expression ready for repeated evaluation.
#[derive(Debug, Clone, PartialEq)]
pub struct CompiledPlExpr {
    root: ExprNode,
    /// Precomputed flag indicating whether the expression references a record
    /// field (`rec.field`), trigger `tg_argv[...]`, or named `$var` parameter
    /// that requires per-evaluation `can_eval_in_scope` checks.
    pub has_record_or_dollar: bool,
}

#[derive(Debug, Clone, PartialEq)]
enum ExprNode {
    Literal(Value),
    PositionalParam(usize),
    NamedDollarVar(String),
    Var {
        name: String,
        exact: bool,
    },
    RecordField {
        record: String,
        record_exact: bool,
        field: String,
        field_exact: bool,
    },
    Neg(Box<ExprNode>),
    Pos(Box<ExprNode>),
    Not(Box<ExprNode>),
    Binary {
        left: Box<ExprNode>,
        op: BinOp,
        right: Box<ExprNode>,
    },
    IsNull {
        expr: Box<ExprNode>,
        negated: bool,
    },
    IsBool {
        expr: Box<ExprNode>,
        target: bool,
        negated: bool,
    },
    Distinct {
        left: Box<ExprNode>,
        right: Box<ExprNode>,
        is_distinct: bool,
    },
    Between {
        expr: Box<ExprNode>,
        low: Box<ExprNode>,
        high: Box<ExprNode>,
        negated: bool,
    },
    Case {
        operand: Option<Box<ExprNode>>,
        when_then: Vec<(ExprNode, ExprNode)>,
        else_result: Option<Box<ExprNode>>,
    },
    Cast {
        expr: Box<ExprNode>,
        target: CastTarget,
    },
    TgArgvSubscript {
        index: Box<ExprNode>,
    },
    ArraySubscript {
        array: Box<ExprNode>,
        index: Box<ExprNode>,
    },
    Coalesce(Vec<ExprNode>),
    NullIf(Box<ExprNode>, Box<ExprNode>),
    Greatest(Vec<ExprNode>),
    Least(Vec<ExprNode>),
    Abs(Box<ExprNode>),
    Lower(Box<ExprNode>),
    Upper(Box<ExprNode>),
    Length(Box<ExprNode>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    And,
    Or,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CastTarget {
    Boolean,
    Int2,
    Int4,
    Int8,
    Float8,
    Text,
}

impl CompiledPlExpr {
    /// Compile a scalar PL/pgSQL expression into a fast-path VM tree.
    ///
    /// Returns `None` if the expression is empty, contains disallowed tokens
    /// (`;`, `--`, `/*` outside quotes, or a `FROM` clause), fails to parse as
    /// a single `SELECT <expr>` query with one unnamed projection item, or uses
    /// any construct not supported with exact PostgreSQL semantics.
    pub fn compile(expr_text: &str) -> Option<Self> {
        let trimmed = expr_text.trim();
        if trimmed.is_empty() || has_disallowed_syntax(trimmed) {
            return None;
        }

        let norm = crate::sql::pg_frontend::lexer_norm::normalize_pg_tokens(trimmed);
        let sql = format!("SELECT {norm}");
        let dialect = PostgreSqlDialect {};
        let mut statements = SqlParser::parse_sql(&dialect, &sql).ok()?;
        let stmt = statements.pop()?;
        if !statements.is_empty() {
            return None;
        }

        let Statement::Query(query) = stmt else {
            return None;
        };
        if query.with.is_some()
            || query.order_by.is_some()
            || query.limit.is_some()
            || !query.limit_by.is_empty()
            || query.offset.is_some()
            || query.fetch.is_some()
            || !query.locks.is_empty()
            || query.for_clause.is_some()
        {
            return None;
        }

        let SetExpr::Select(select) = query.body.as_ref() else {
            return None;
        };
        if select.distinct.is_some()
            || select.top.is_some()
            || select.into.is_some()
            || !select.from.is_empty()
            || !select.lateral_views.is_empty()
            || select.prewhere.is_some()
            || select.selection.is_some()
            || !matches!(
                select.group_by,
                GroupByExpr::Expressions(ref exprs, ref mods) if exprs.is_empty() && mods.is_empty()
            )
            || !select.cluster_by.is_empty()
            || !select.distribute_by.is_empty()
            || !select.sort_by.is_empty()
            || select.having.is_some()
            || !select.named_window.is_empty()
            || select.qualify.is_some()
            || select.value_table_mode.is_some()
            || select.connect_by.is_some()
        {
            return None;
        }

        let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
            return None;
        };

        let root = compile_expr(expr)?;
        let has_record_or_dollar = node_any(&root, &|n| {
            matches!(
                n,
                ExprNode::RecordField { .. } | ExprNode::TgArgvSubscript { .. } | ExprNode::NamedDollarVar(_)
            )
        });
        Some(Self {
            root,
            has_record_or_dollar,
        })
    }

    /// Evaluate the compiled expression against `scope` and `positional_params`.
    pub fn eval(&self, scope: &VariableScope, positional_params: &[Value]) -> Result<Value> {
        eval_node(&self.root, scope, positional_params).map_err(|err| match err {
            EvalErr::UnboundVar { name, is_dollar: true } => {
                Error::query_execution(format!("variable \"${}\" does not exist", name))
            }
            EvalErr::UnboundVar { name, is_dollar: false } => {
                Error::query_execution(format!("column \"{}\" does not exist", name))
            }
            EvalErr::Query(e) => e,
        })
    }

    /// Evaluate the compiled expression when there are no active records/dollars,
    /// returning `Ok(None)` if a bare `Var` is not declared in `scope` so the
    /// caller can fall back to full SQL evaluation.
    pub(crate) fn eval_if_bound(&self, scope: &VariableScope, positional_params: &[Value]) -> Result<Option<Value>> {
        match eval_node(&self.root, scope, positional_params) {
            Ok(val) => Ok(Some(val)),
            Err(EvalErr::UnboundVar { .. }) => Ok(None),
            Err(EvalErr::Query(e)) => Err(e),
        }
    }

    /// Return `true` when this compiled expression contains no record-field or
    /// trigger-`tg_argv` references.
    pub fn is_pure_scalar(&self) -> bool {
        !node_any(&self.root, &|n| {
            matches!(n, ExprNode::RecordField { .. } | ExprNode::TgArgvSubscript { .. })
        })
    }

    /// Evaluate the compiled expression as a PL/pgSQL boolean condition.
    pub fn eval_condition(&self, scope: &VariableScope, positional_params: &[Value]) -> Result<bool> {
        let val = self.eval(scope, positional_params)?;
        value_to_bool(&val)
    }

    /// Return `true` only when every variable, `$name` parameter, JSON record
    /// field, and trigger array reference in this tree resolves safely in `scope`
    /// without colliding with external `RECORD`/`%ROWTYPE` state or trigger rows.
    pub fn can_eval_in_scope<F>(&self, scope: &VariableScope, is_record_name: F) -> bool
    where
        F: Fn(&str) -> bool,
    {
        node_can_eval_in_scope(&self.root, scope, &is_record_name)
    }
}

fn node_any(node: &ExprNode, pred: &impl Fn(&ExprNode) -> bool) -> bool {
    if pred(node) {
        return true;
    }
    match node {
        ExprNode::Literal(_)
        | ExprNode::PositionalParam(_)
        | ExprNode::NamedDollarVar(_)
        | ExprNode::Var { .. }
        | ExprNode::RecordField { .. } => false,
        ExprNode::Neg(inner)
        | ExprNode::Pos(inner)
        | ExprNode::Not(inner)
        | ExprNode::IsNull { expr: inner, .. }
        | ExprNode::IsBool { expr: inner, .. }
        | ExprNode::Cast { expr: inner, .. }
        | ExprNode::TgArgvSubscript { index: inner }
        | ExprNode::Abs(inner)
        | ExprNode::Lower(inner)
        | ExprNode::Upper(inner)
        | ExprNode::Length(inner) => node_any(inner, pred),
        ExprNode::Binary { left, right, .. }
        | ExprNode::Distinct { left, right, .. }
        | ExprNode::ArraySubscript {
            array: left,
            index: right,
        }
        | ExprNode::NullIf(left, right) => node_any(left, pred) || node_any(right, pred),
        ExprNode::Between { expr, low, high, .. } => {
            node_any(expr, pred) || node_any(low, pred) || node_any(high, pred)
        }
        ExprNode::Case {
            operand,
            when_then,
            else_result,
        } => {
            operand.as_deref().is_some_and(|op| node_any(op, pred))
                || when_then.iter().any(|(c, r)| node_any(c, pred) || node_any(r, pred))
                || else_result.as_deref().is_some_and(|el| node_any(el, pred))
        }
        ExprNode::Coalesce(items) | ExprNode::Greatest(items) | ExprNode::Least(items) => {
            items.iter().any(|item| node_any(item, pred))
        }
    }
}

fn node_can_eval_in_scope<F>(node: &ExprNode, scope: &VariableScope, is_record_name: &F) -> bool
where
    F: Fn(&str) -> bool,
{
    match node {
        ExprNode::Literal(_) | ExprNode::PositionalParam(_) => true,
        ExprNode::NamedDollarVar(name) => scope.find(name, true).is_some_and(|(decl, _)| !is_record_name(decl)),
        ExprNode::Var { name, exact } => scope.find(name, *exact).is_some_and(|(decl, _)| !is_record_name(decl)),
        ExprNode::RecordField {
            record, record_exact, ..
        } => scope
            .find(record, *record_exact)
            .is_some_and(|(decl, var)| !is_record_name(decl) && matches!(var.value, Value::Json(_))),
        ExprNode::Neg(inner)
        | ExprNode::Pos(inner)
        | ExprNode::Not(inner)
        | ExprNode::IsNull { expr: inner, .. }
        | ExprNode::IsBool { expr: inner, .. }
        | ExprNode::Cast { expr: inner, .. }
        | ExprNode::Abs(inner)
        | ExprNode::Lower(inner)
        | ExprNode::Upper(inner)
        | ExprNode::Length(inner) => node_can_eval_in_scope(inner, scope, is_record_name),
        ExprNode::Binary { left, right, .. }
        | ExprNode::Distinct { left, right, .. }
        | ExprNode::NullIf(left, right) => {
            node_can_eval_in_scope(left, scope, is_record_name) && node_can_eval_in_scope(right, scope, is_record_name)
        }
        ExprNode::Between { expr, low, high, .. } => {
            node_can_eval_in_scope(expr, scope, is_record_name)
                && node_can_eval_in_scope(low, scope, is_record_name)
                && node_can_eval_in_scope(high, scope, is_record_name)
        }
        ExprNode::Case {
            operand,
            when_then,
            else_result,
        } => {
            operand
                .as_deref()
                .is_none_or(|op| node_can_eval_in_scope(op, scope, is_record_name))
                && when_then.iter().all(|(c, r)| {
                    node_can_eval_in_scope(c, scope, is_record_name) && node_can_eval_in_scope(r, scope, is_record_name)
                })
                && else_result
                    .as_deref()
                    .is_none_or(|el| node_can_eval_in_scope(el, scope, is_record_name))
        }
        ExprNode::TgArgvSubscript { index } => {
            scope.find("tg_argv", false).is_some() && node_can_eval_in_scope(index, scope, is_record_name)
        }
        ExprNode::ArraySubscript { array, index } => {
            node_can_eval_in_scope(array, scope, is_record_name) && node_can_eval_in_scope(index, scope, is_record_name)
        }
        ExprNode::Coalesce(items) | ExprNode::Greatest(items) | ExprNode::Least(items) => items
            .iter()
            .all(|item| node_can_eval_in_scope(item, scope, is_record_name)),
    }
}

/// Convert a PL/pgSQL condition [`Value`] to `bool`, matching `ProceduralExecutor::eval_condition`.
///
/// `Value::Boolean(b)` yields `Ok(b)`, `Value::Null` yields `Ok(false)`, and any
/// non-boolean value returns an error.
pub fn value_to_bool(val: &Value) -> Result<bool> {
    match val {
        Value::Boolean(b) => Ok(*b),
        Value::Null => Ok(false),
        other => Err(Error::query_execution(format!(
            "condition must be boolean, but it evaluated to {} ({})",
            other,
            other.data_type()
        ))),
    }
}

/// Scan outside single-quoted, double-quoted, and dollar-quoted spans for `;`,
/// `--`, or `/*`.
fn has_disallowed_syntax(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while let Some(&b) = bytes.get(i) {
        match b {
            b'\'' => {
                let prev_is_e = i > 0
                    && matches!(bytes.get(i - 1), Some(b'e' | b'E'))
                    && (i == 1
                        || !bytes
                            .get(i - 2)
                            .is_some_and(|p| p.is_ascii_alphanumeric() || *p == b'_'));
                i = skip_quoted(bytes, i + 1, b'\'', prev_is_e);
            }
            b'"' => {
                i = skip_quoted(bytes, i + 1, b'"', false);
            }
            b'$' => {
                if let Some(next_i) = try_skip_dollar_quoted(bytes, i) {
                    i = next_i;
                } else {
                    i += 1;
                }
            }
            b';' => return true,
            b'-' if bytes.get(i + 1) == Some(&b'-') => return true,
            b'/' if bytes.get(i + 1) == Some(&b'*') => return true,
            _ => {
                i += 1;
            }
        }
    }
    false
}

fn skip_quoted(bytes: &[u8], mut i: usize, quote: u8, backslash_escape: bool) -> usize {
    while let Some(&b) = bytes.get(i) {
        if backslash_escape && b == b'\\' {
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == quote {
            if bytes.get(i + 1) == Some(&quote) {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    bytes.len()
}

fn try_skip_dollar_quoted(bytes: &[u8], start: usize) -> Option<usize> {
    let mut j = start + 1;
    if let Some(&first) = bytes.get(j) {
        if first != b'$' && !(first.is_ascii_alphabetic() || first == b'_') {
            return None;
        }
    } else {
        return None;
    }
    while let Some(&b) = bytes.get(j) {
        if b == b'$' {
            let tag = bytes.get(start..=j)?;
            let mut k = j + 1;
            while k + tag.len() <= bytes.len() {
                if bytes.get(k..k + tag.len()) == Some(tag) {
                    return Some(k + tag.len());
                }
                k += 1;
            }
            return Some(bytes.len());
        }
        if !(b.is_ascii_alphanumeric() || b == b'_') {
            return None;
        }
        j += 1;
    }
    None
}

fn compile_expr(expr: &Expr) -> Option<ExprNode> {
    match expr {
        Expr::Nested(inner) => compile_expr(inner),
        Expr::Value(val) => compile_sql_value(val),
        Expr::Identifier(ident) => {
            if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("current_role") {
                return None;
            }
            Some(ExprNode::Var {
                name: ident.value.clone(),
                exact: ident.quote_style.is_some(),
            })
        }
        Expr::CompoundIdentifier(parts) => {
            let [rec, field] = parts.as_slice() else {
                return None;
            };
            Some(ExprNode::RecordField {
                record: rec.value.clone(),
                record_exact: rec.quote_style.is_some(),
                field: field.value.clone(),
                field_exact: field.quote_style.is_some(),
            })
        }
        Expr::UnaryOp { op, expr: inner } => compile_unary_op(*op, inner),
        Expr::BinaryOp { left, op, right } => {
            let bin_op = match op {
                SqlBinaryOp::Plus => BinOp::Add,
                SqlBinaryOp::Minus => BinOp::Sub,
                SqlBinaryOp::Multiply => BinOp::Mul,
                SqlBinaryOp::Divide => BinOp::Div,
                SqlBinaryOp::Modulo => BinOp::Mod,
                SqlBinaryOp::StringConcat => BinOp::Concat,
                SqlBinaryOp::Eq => BinOp::Eq,
                SqlBinaryOp::NotEq => BinOp::NotEq,
                SqlBinaryOp::Lt => BinOp::Lt,
                SqlBinaryOp::LtEq => BinOp::LtEq,
                SqlBinaryOp::Gt => BinOp::Gt,
                SqlBinaryOp::GtEq => BinOp::GtEq,
                SqlBinaryOp::And => BinOp::And,
                SqlBinaryOp::Or => BinOp::Or,
                _ => return None,
            };
            Some(ExprNode::Binary {
                left: Box::new(compile_expr(left)?),
                op: bin_op,
                right: Box::new(compile_expr(right)?),
            })
        }
        Expr::IsNull(inner) | Expr::IsUnknown(inner) => Some(ExprNode::IsNull {
            expr: Box::new(compile_expr(inner)?),
            negated: false,
        }),
        Expr::IsNotNull(inner) | Expr::IsNotUnknown(inner) => Some(ExprNode::IsNull {
            expr: Box::new(compile_expr(inner)?),
            negated: true,
        }),
        Expr::IsTrue(inner) => Some(ExprNode::IsBool {
            expr: Box::new(compile_expr(inner)?),
            target: true,
            negated: false,
        }),
        Expr::IsNotTrue(inner) => Some(ExprNode::IsBool {
            expr: Box::new(compile_expr(inner)?),
            target: true,
            negated: true,
        }),
        Expr::IsFalse(inner) => Some(ExprNode::IsBool {
            expr: Box::new(compile_expr(inner)?),
            target: false,
            negated: false,
        }),
        Expr::IsNotFalse(inner) => Some(ExprNode::IsBool {
            expr: Box::new(compile_expr(inner)?),
            target: false,
            negated: true,
        }),
        Expr::IsDistinctFrom(left, right) => Some(ExprNode::Distinct {
            left: Box::new(compile_expr(left)?),
            right: Box::new(compile_expr(right)?),
            is_distinct: true,
        }),
        Expr::IsNotDistinctFrom(left, right) => Some(ExprNode::Distinct {
            left: Box::new(compile_expr(left)?),
            right: Box::new(compile_expr(right)?),
            is_distinct: false,
        }),
        Expr::Between {
            expr: target,
            negated,
            low,
            high,
        } => Some(ExprNode::Between {
            expr: Box::new(compile_expr(target)?),
            low: Box::new(compile_expr(low)?),
            high: Box::new(compile_expr(high)?),
            negated: *negated,
        }),
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            if conditions.is_empty() || conditions.len() != results.len() {
                return None;
            }
            let compiled_op = match operand {
                Some(op) => Some(Box::new(compile_expr(op)?)),
                None => None,
            };
            let mut when_then = Vec::with_capacity(conditions.len());
            for (cond, res) in conditions.iter().zip(results.iter()) {
                when_then.push((compile_expr(cond)?, compile_expr(res)?));
            }
            let compiled_else = match else_result {
                Some(e) => Some(Box::new(compile_expr(e)?)),
                None => None,
            };
            Some(ExprNode::Case {
                operand: compiled_op,
                when_then,
                else_result: compiled_else,
            })
        }
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr: inner,
            data_type,
            format: None,
        } => {
            let target = compile_cast_target(data_type)?;
            Some(ExprNode::Cast {
                expr: Box::new(compile_expr(inner)?),
                target,
            })
        }
        Expr::Subscript { expr: base, subscript } => {
            let Subscript::Index { index } = subscript.as_ref() else {
                return None;
            };
            let compiled_idx = Box::new(compile_expr(index)?);
            let is_tg_argv = match base.as_ref() {
                Expr::Identifier(ident) => ident.value.eq_ignore_ascii_case("tg_argv"),
                Expr::Value(SqlValue::Placeholder(ph)) => ph
                    .strip_prefix('$')
                    .is_some_and(|name| name.eq_ignore_ascii_case("tg_argv")),
                _ => false,
            };
            if is_tg_argv {
                Some(ExprNode::TgArgvSubscript { index: compiled_idx })
            } else {
                Some(ExprNode::ArraySubscript {
                    array: Box::new(compile_expr(base)?),
                    index: compiled_idx,
                })
            }
        }
        Expr::Function(func) => compile_function(func),
        _ => None,
    }
}

fn compile_sql_value(val: &SqlValue) -> Option<ExprNode> {
    match val {
        SqlValue::Null => Some(ExprNode::Literal(Value::Null)),
        SqlValue::Boolean(b) => Some(ExprNode::Literal(Value::Boolean(*b))),
        SqlValue::Number(text, is_long) => {
            if *is_long {
                return None;
            }
            parse_number_literal(text).map(ExprNode::Literal)
        }
        SqlValue::SingleQuotedString(s) => Some(ExprNode::Literal(Value::String(repair_sqlparser_string(s)))),
        SqlValue::EscapedStringLiteral(s) | SqlValue::UnicodeStringLiteral(s) => {
            Some(ExprNode::Literal(Value::String(s.clone())))
        }
        SqlValue::DollarQuotedString(dqs) => {
            Some(ExprNode::Literal(Value::String(repair_sqlparser_string(&dqs.value))))
        }
        SqlValue::Placeholder(ph) => {
            let rest = ph.strip_prefix('$')?;
            if rest.is_empty() {
                return None;
            }
            if rest.bytes().all(|b| b.is_ascii_digit()) {
                let idx = rest.parse::<usize>().ok()?;
                if idx == 0 {
                    return None;
                }
                Some(ExprNode::PositionalParam(idx))
            } else if is_valid_ident_name(rest) {
                Some(ExprNode::NamedDollarVar(rest.to_string()))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn compile_unary_op(op: SqlUnaryOp, inner: &Expr) -> Option<ExprNode> {
    match op {
        SqlUnaryOp::Minus => {
            if let Expr::Value(SqlValue::Number(text, false)) = inner {
                let negated = format!("-{text}");
                return parse_number_literal(&negated).map(ExprNode::Literal);
            }
            Some(ExprNode::Neg(Box::new(compile_expr(inner)?)))
        }
        SqlUnaryOp::Plus => {
            if let Expr::Value(SqlValue::Number(text, false)) = inner {
                return parse_number_literal(text).map(ExprNode::Literal);
            }
            Some(ExprNode::Pos(Box::new(compile_expr(inner)?)))
        }
        SqlUnaryOp::Not => Some(ExprNode::Not(Box::new(compile_expr(inner)?))),
        _ => None,
    }
}

fn compile_cast_target(dt: &SqlDataType) -> Option<CastTarget> {
    match dt {
        SqlDataType::Bool | SqlDataType::Boolean => Some(CastTarget::Boolean),
        SqlDataType::SmallInt(None) | SqlDataType::Int2(None) => Some(CastTarget::Int2),
        SqlDataType::Int(None) | SqlDataType::Integer(None) | SqlDataType::Int4(None) => Some(CastTarget::Int4),
        SqlDataType::BigInt(None) | SqlDataType::Int8(None) => Some(CastTarget::Int8),
        SqlDataType::Float8 | SqlDataType::DoublePrecision | SqlDataType::Double | SqlDataType::Float(None) => {
            Some(CastTarget::Float8)
        }
        SqlDataType::Text
        | SqlDataType::Varchar(None)
        | SqlDataType::CharacterVarying(None)
        | SqlDataType::CharVarying(None) => Some(CastTarget::Text),
        SqlDataType::Custom(name, modifiers) if modifiers.is_empty() => {
            let [ident] = name.0.as_slice() else {
                return None;
            };
            match ident.value.to_ascii_lowercase().as_str() {
                "bool" | "boolean" => Some(CastTarget::Boolean),
                "int2" | "smallint" => Some(CastTarget::Int2),
                "int" | "int4" | "integer" => Some(CastTarget::Int4),
                "int8" | "bigint" => Some(CastTarget::Int8),
                "float8" => Some(CastTarget::Float8),
                "text" | "varchar" => Some(CastTarget::Text),
                _ => None,
            }
        }
        _ => None,
    }
}

fn compile_function(func: &sqlparser::ast::Function) -> Option<ExprNode> {
    if func.over.is_some()
        || func.filter.is_some()
        || func.null_treatment.is_some()
        || !func.within_group.is_empty()
        || func.uses_odbc_syntax
        || !matches!(func.parameters, FunctionArguments::None)
    {
        return None;
    }

    let fn_ident = match func.name.0.as_slice() {
        [single] => single,
        [schema, name] if schema.quote_style.is_none() && schema.value.eq_ignore_ascii_case("pg_catalog") => name,
        _ => return None,
    };
    let fn_name = fn_ident.value.to_ascii_lowercase();

    let FunctionArguments::List(arg_list) = &func.args else {
        return None;
    };
    if arg_list.duplicate_treatment.is_some() || !arg_list.clauses.is_empty() {
        return None;
    }

    let mut args = Vec::with_capacity(arg_list.args.len());
    for arg in &arg_list.args {
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = arg else {
            return None;
        };
        args.push(compile_expr(e)?);
    }

    match fn_name.as_str() {
        "coalesce" => {
            if args.is_empty() {
                return None;
            }
            Some(ExprNode::Coalesce(args))
        }
        "nullif" => {
            if args.len() != 2 {
                return None;
            }
            let mut it = args.into_iter();
            let a = it.next()?;
            let b = it.next()?;
            Some(ExprNode::NullIf(Box::new(a), Box::new(b)))
        }
        "greatest" => {
            if args.is_empty() {
                return None;
            }
            Some(ExprNode::Greatest(args))
        }
        "least" => {
            if args.is_empty() {
                return None;
            }
            Some(ExprNode::Least(args))
        }
        "abs" => {
            let [arg] = <[ExprNode; 1]>::try_from(args).ok()?;
            Some(ExprNode::Abs(Box::new(arg)))
        }
        "lower" => {
            let [arg] = <[ExprNode; 1]>::try_from(args).ok()?;
            Some(ExprNode::Lower(Box::new(arg)))
        }
        "upper" => {
            let [arg] = <[ExprNode; 1]>::try_from(args).ok()?;
            Some(ExprNode::Upper(Box::new(arg)))
        }
        "length" | "char_length" | "character_length" => {
            let [arg] = <[ExprNode; 1]>::try_from(args).ok()?;
            Some(ExprNode::Length(Box::new(arg)))
        }
        _ => None,
    }
}

fn parse_number_literal(text: &str) -> Option<Value> {
    let has_float_marker = text.contains('.') || text.contains('e') || text.contains('E');
    if !has_float_marker {
        if let Ok(i) = text.parse::<i64>() {
            return Some(Value::Int8(i));
        }
        return None;
    }
    let f = text.parse::<f64>().ok()?;
    if f.is_finite() {
        Some(Value::Float8(f))
    } else {
        None
    }
}

fn is_valid_ident_name(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_alphabetic() || first == '_') && chars.all(|c| c.is_alphanumeric() || c == '_')
}

fn repair_sqlparser_string(s: &str) -> String {
    let mut bytes = Vec::with_capacity(s.len());
    for ch in s.chars() {
        let code = ch as u32;
        if code > u32::from(u8::MAX) {
            return s.to_string();
        }
        bytes.push(code as u8);
    }
    match String::from_utf8(bytes) {
        Ok(decoded) if decoded != s => decoded,
        _ => s.to_string(),
    }
}

enum EvalErr<'a> {
    UnboundVar { name: &'a str, is_dollar: bool },
    Query(Error),
}

impl From<Error> for EvalErr<'_> {
    fn from(err: Error) -> Self {
        Self::Query(err)
    }
}

fn eval_node<'a>(
    node: &'a ExprNode,
    scope: &VariableScope,
    params: &[Value],
) -> std::result::Result<Value, EvalErr<'a>> {
    match node {
        ExprNode::Literal(v) => Ok(v.clone()),
        ExprNode::PositionalParam(idx) => Ok(idx
            .checked_sub(1)
            .and_then(|i| params.get(i))
            .cloned()
            .unwrap_or(Value::Null)),
        ExprNode::NamedDollarVar(name) => scope
            .find(name, true)
            .map(|(_, var)| var.value.clone())
            .ok_or(EvalErr::UnboundVar { name, is_dollar: true }),
        ExprNode::Var { name, exact } => scope
            .find(name, *exact)
            .map(|(_, var)| var.value.clone())
            .ok_or(EvalErr::UnboundVar { name, is_dollar: false }),
        ExprNode::RecordField {
            record,
            record_exact,
            field,
            field_exact,
        } => eval_record_field(scope, record, *record_exact, field, *field_exact).map_err(EvalErr::Query),
        ExprNode::Neg(inner) => eval_neg(&eval_node(inner, scope, params)?).map_err(EvalErr::Query),
        ExprNode::Pos(inner) => eval_pos(&eval_node(inner, scope, params)?).map_err(EvalErr::Query),
        ExprNode::Not(inner) => match eval_node(inner, scope, params)? {
            Value::Null => Ok(Value::Null),
            Value::Boolean(b) => Ok(Value::Boolean(!b)),
            other => Err(EvalErr::Query(Error::query_execution(format!(
                "Cannot apply NOT to {} ({})",
                other,
                other.data_type()
            )))),
        },
        ExprNode::Binary { left, op, right } => eval_binary(left, *op, right, scope, params),
        ExprNode::IsNull { expr, negated } => {
            let val = eval_node(expr, scope, params)?;
            let is_null = matches!(val, Value::Null);
            Ok(Value::Boolean(if *negated { !is_null } else { is_null }))
        }
        ExprNode::IsBool { expr, target, negated } => {
            let val = eval_node(expr, scope, params)?;
            let matches_target = match val {
                Value::Boolean(b) => b == *target,
                Value::Null => false,
                other => {
                    return Err(EvalErr::Query(Error::query_execution(format!(
                        "IS {} requires boolean, got {} ({})",
                        if *target { "TRUE" } else { "FALSE" },
                        other,
                        other.data_type()
                    ))))
                }
            };
            Ok(Value::Boolean(if *negated { !matches_target } else { matches_target }))
        }
        ExprNode::Distinct {
            left,
            right,
            is_distinct,
        } => {
            let l = eval_node(left, scope, params)?;
            let r = eval_node(right, scope, params)?;
            let distinct = match (&l, &r) {
                (Value::Null, Value::Null) => false,
                (Value::Null, _) | (_, Value::Null) => true,
                _ => !values_equal(&l, &r),
            };
            Ok(Value::Boolean(if *is_distinct { distinct } else { !distinct }))
        }
        ExprNode::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let v = eval_node(expr, scope, params)?;
            let lo = eval_node(low, scope, params)?;
            let hi = eval_node(high, scope, params)?;
            let gte_lo = compare_values(&v, &lo, |o| o != Ordering::Less)?;
            let lte_hi = compare_values(&v, &hi, |o| o != Ordering::Greater)?;
            let in_range = three_valued_and(&gte_lo, &lte_hi)?;
            if *negated {
                match in_range {
                    Value::Null => Ok(Value::Null),
                    Value::Boolean(b) => Ok(Value::Boolean(!b)),
                    other => Err(EvalErr::Query(Error::query_execution(format!(
                        "Cannot apply NOT to {} ({})",
                        other,
                        other.data_type()
                    )))),
                }
            } else {
                Ok(in_range)
            }
        }
        ExprNode::Case {
            operand,
            when_then,
            else_result,
        } => {
            if let Some(op_node) = operand {
                let op_val = eval_node(op_node, scope, params)?;
                for (w, r) in when_then {
                    let w_val = eval_node(w, scope, params)?;
                    if values_equal(&op_val, &w_val) {
                        return eval_node(r, scope, params);
                    }
                }
            } else {
                for (cond, r) in when_then {
                    let cond_val = eval_node(cond, scope, params)?;
                    if value_to_bool(&cond_val)? {
                        return eval_node(r, scope, params);
                    }
                }
            }
            match else_result {
                Some(e) => eval_node(e, scope, params),
                None => Ok(Value::Null),
            }
        }
        ExprNode::Cast { expr, target } => {
            let val = eval_node(expr, scope, params)?;
            cast_value(val, *target).map_err(EvalErr::Query)
        }
        ExprNode::TgArgvSubscript { index } => {
            let Some((_, var)) = scope.find("tg_argv", false) else {
                return Err(EvalErr::Query(Error::query_execution(
                    "column \"tg_argv\" does not exist",
                )));
            };
            let idx_val = eval_node(index, scope, params)?;
            if matches!(var.value, Value::Null) || matches!(idx_val, Value::Null) {
                return Ok(Value::Null);
            }
            let idx = subscript_to_i64(&idx_val)?;
            let Value::Array(ref arr) = var.value else {
                return Err(EvalErr::Query(Error::query_execution(format!(
                    "Array subscript requires array and integer index, got {:?}[{:?}]",
                    var.value, idx_val
                ))));
            };
            if idx < 0 {
                return Ok(Value::Null);
            }
            Ok(usize::try_from(idx)
                .ok()
                .and_then(|i| arr.get(i))
                .cloned()
                .unwrap_or(Value::Null))
        }
        ExprNode::ArraySubscript { array, index } => {
            let arr_val = eval_node(array, scope, params)?;
            let idx_val = eval_node(index, scope, params)?;
            if matches!(arr_val, Value::Null) || matches!(idx_val, Value::Null) {
                return Ok(Value::Null);
            }
            let idx = subscript_to_i64(&idx_val)?;
            let Value::Array(ref arr) = arr_val else {
                return Err(EvalErr::Query(Error::query_execution(format!(
                    "Array subscript requires array and integer index, got {:?}[{:?}]",
                    arr_val, idx_val
                ))));
            };
            if idx < 1 {
                return Ok(Value::Null);
            }
            Ok(usize::try_from(idx - 1)
                .ok()
                .and_then(|i| arr.get(i))
                .cloned()
                .unwrap_or(Value::Null))
        }
        ExprNode::Coalesce(args) => {
            for arg in args {
                let val = eval_node(arg, scope, params)?;
                if !matches!(val, Value::Null) {
                    return Ok(val);
                }
            }
            Ok(Value::Null)
        }
        ExprNode::NullIf(left, right) => {
            let l = eval_node(left, scope, params)?;
            let r = eval_node(right, scope, params)?;
            if matches!(l, Value::Null) || values_equal(&l, &r) {
                Ok(Value::Null)
            } else {
                Ok(l)
            }
        }
        ExprNode::Greatest(args) => eval_extremum(args, scope, params, Ordering::Greater),
        ExprNode::Least(args) => eval_extremum(args, scope, params, Ordering::Less),
        ExprNode::Abs(inner) => eval_abs(&eval_node(inner, scope, params)?).map_err(EvalErr::Query),
        ExprNode::Lower(inner) => match eval_node(inner, scope, params)? {
            Value::Null => Ok(Value::Null),
            Value::String(s) => Ok(Value::String(s.to_lowercase())),
            other => Err(EvalErr::Query(Error::query_execution(format!(
                "LOWER requires a string argument, got {}",
                other.data_type()
            )))),
        },
        ExprNode::Upper(inner) => match eval_node(inner, scope, params)? {
            Value::Null => Ok(Value::Null),
            Value::String(s) => Ok(Value::String(s.to_uppercase())),
            other => Err(EvalErr::Query(Error::query_execution(format!(
                "UPPER requires a string argument, got {}",
                other.data_type()
            )))),
        },
        ExprNode::Length(inner) => match eval_node(inner, scope, params)? {
            Value::Null => Ok(Value::Null),
            Value::String(s) => {
                let len = s.chars().count();
                Ok(i32::try_from(len).map_or(Value::Int8(len as i64), Value::Int4))
            }
            Value::Bytes(b) => {
                let len = b.len();
                Ok(i32::try_from(len).map_or(Value::Int8(len as i64), Value::Int4))
            }
            other => Err(EvalErr::Query(Error::query_execution(format!(
                "LENGTH requires a string argument, got {}",
                other.data_type()
            )))),
        },
    }
}

fn eval_record_field(
    scope: &VariableScope,
    record: &str,
    record_exact: bool,
    field: &str,
    field_exact: bool,
) -> Result<Value> {
    let Some((_, var)) = scope.find(record, record_exact) else {
        return Err(Error::sql_state(
            "42703",
            format!("record variable \"{record}\" is not declared"),
        ));
    };
    match &var.value {
        Value::Json(json_str) => {
            let parsed: serde_json::Value = serde_json::from_str(json_str)
                .map_err(|e| Error::query_execution(format!("invalid JSON record for \"{record}\": {e}")))?;
            let serde_json::Value::Object(map) = parsed else {
                return Err(Error::sql_state(
                    "42809",
                    format!("\"{record}\" is not a composite or record variable"),
                ));
            };
            if let Some(val) = map.get(field) {
                return Ok(json_to_value(val));
            }
            if !field_exact {
                if let Some((_, val)) = map.iter().find(|(k, _)| k.eq_ignore_ascii_case(field)) {
                    return Ok(json_to_value(val));
                }
            }
            Err(Error::sql_state(
                "42703",
                format!("record \"{record}\" has no field \"{field}\""),
            ))
        }
        Value::Null if record.eq_ignore_ascii_case("new") || record.eq_ignore_ascii_case("old") => Ok(Value::Null),
        _ => Err(Error::sql_state(
            "42809",
            format!("\"{record}\" is not a composite or record variable"),
        )),
    }
}

fn json_to_value(v: &serde_json::Value) -> Value {
    match v {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Boolean(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int8(i)
            } else if let Some(u) = n.as_u64() {
                i64::try_from(u).map_or_else(|_| Value::Float8(u as f64), Value::Int8)
            } else if let Some(f) = n.as_f64() {
                Value::Float8(f)
            } else {
                Value::Numeric(n.to_string())
            }
        }
        serde_json::Value::String(s) => Value::String(s.clone()),
        serde_json::Value::Array(items) => Value::Array(items.iter().map(json_to_value).collect()),
        serde_json::Value::Object(_) => Value::Json(v.to_string()),
    }
}

fn eval_neg(val: &Value) -> Result<Value> {
    match val {
        Value::Null => Ok(Value::Null),
        Value::Int2(i) => i
            .checked_neg()
            .map(Value::Int2)
            .ok_or_else(|| Error::query_execution("integer out of range")),
        Value::Int4(i) => i
            .checked_neg()
            .map(Value::Int4)
            .ok_or_else(|| Error::query_execution("integer out of range")),
        Value::Int8(i) => i
            .checked_neg()
            .map(Value::Int8)
            .ok_or_else(|| Error::query_execution("integer out of range")),
        Value::Float4(f) => Ok(Value::Float4(-f)),
        Value::Float8(f) => Ok(Value::Float8(-f)),
        Value::Numeric(n) => {
            let negated = if n == crate::sql::numeric_special::NAN_TEXT {
                n.clone()
            } else if let Some(rest) = n.strip_prefix('-') {
                rest.to_string()
            } else {
                format!("-{n}")
            };
            Ok(Value::Numeric(negated))
        }
        other => Err(Error::query_execution(format!(
            "Cannot apply unary minus to {} ({})",
            other,
            other.data_type()
        ))),
    }
}

fn eval_pos(val: &Value) -> Result<Value> {
    match val {
        Value::Null
        | Value::Int2(_)
        | Value::Int4(_)
        | Value::Int8(_)
        | Value::Float4(_)
        | Value::Float8(_)
        | Value::Numeric(_) => Ok(val.clone()),
        other => Err(Error::query_execution(format!(
            "Cannot apply unary plus to {} ({})",
            other,
            other.data_type()
        ))),
    }
}

fn eval_abs(val: &Value) -> Result<Value> {
    match val {
        Value::Null => Ok(Value::Null),
        Value::Int2(n) => n
            .checked_abs()
            .map(Value::Int2)
            .ok_or_else(|| Error::query_execution("integer out of range")),
        Value::Int4(n) => n
            .checked_abs()
            .map(Value::Int4)
            .ok_or_else(|| Error::query_execution("integer out of range")),
        Value::Int8(n) => n
            .checked_abs()
            .map(Value::Int8)
            .ok_or_else(|| Error::query_execution("integer out of range")),
        Value::Float4(f) => Ok(Value::Float4(f.abs())),
        Value::Float8(f) => Ok(Value::Float8(f.abs())),
        Value::Numeric(s) => {
            if let Some(sp) = crate::sql::numeric_special::special_of(s) {
                Ok(sp.abs().to_value())
            } else if let Ok(d) = s.parse::<Decimal>() {
                Ok(Value::Numeric(d.abs().to_string()))
            } else {
                Err(Error::query_execution("Invalid numeric value"))
            }
        }
        other => Err(Error::query_execution(format!(
            "ABS requires a numeric argument, got {}",
            other.data_type()
        ))),
    }
}

fn eval_extremum<'a>(
    args: &'a [ExprNode],
    scope: &VariableScope,
    params: &[Value],
    want: Ordering,
) -> std::result::Result<Value, EvalErr<'a>> {
    let mut best: Option<Value> = None;
    for arg in args {
        let val = eval_node(arg, scope, params)?;
        if matches!(val, Value::Null) {
            continue;
        }
        match &best {
            None => best = Some(val),
            Some(cur) => {
                if compare_order(&val, cur)? == want {
                    best = Some(val);
                }
            }
        }
    }
    Ok(best.unwrap_or(Value::Null))
}

fn eval_binary<'a>(
    left_node: &'a ExprNode,
    op: BinOp,
    right_node: &'a ExprNode,
    scope: &VariableScope,
    params: &[Value],
) -> std::result::Result<Value, EvalErr<'a>> {
    match op {
        BinOp::And => {
            let l = eval_node(left_node, scope, params)?;
            if matches!(l, Value::Boolean(false)) {
                return Ok(Value::Boolean(false));
            }
            let r = eval_node(right_node, scope, params)?;
            three_valued_and(&l, &r).map_err(EvalErr::Query)
        }
        BinOp::Or => {
            let l = eval_node(left_node, scope, params)?;
            if matches!(l, Value::Boolean(true)) {
                return Ok(Value::Boolean(true));
            }
            let r = eval_node(right_node, scope, params)?;
            three_valued_or(&l, &r).map_err(EvalErr::Query)
        }
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
            let l = eval_node(left_node, scope, params)?;
            let r = eval_node(right_node, scope, params)?;
            eval_arithmetic(&l, op, &r).map_err(EvalErr::Query)
        }
        BinOp::Concat => {
            let l = eval_node(left_node, scope, params)?;
            let r = eval_node(right_node, scope, params)?;
            eval_concat(l, r).map_err(EvalErr::Query)
        }
        BinOp::Eq => {
            let l = eval_node(left_node, scope, params)?;
            let r = eval_node(right_node, scope, params)?;
            compare_values(&l, &r, Ordering::is_eq).map_err(EvalErr::Query)
        }
        BinOp::NotEq => {
            let l = eval_node(left_node, scope, params)?;
            let r = eval_node(right_node, scope, params)?;
            compare_values(&l, &r, Ordering::is_ne).map_err(EvalErr::Query)
        }
        BinOp::Lt => {
            let l = eval_node(left_node, scope, params)?;
            let r = eval_node(right_node, scope, params)?;
            compare_values(&l, &r, Ordering::is_lt).map_err(EvalErr::Query)
        }
        BinOp::LtEq => {
            let l = eval_node(left_node, scope, params)?;
            let r = eval_node(right_node, scope, params)?;
            compare_values(&l, &r, Ordering::is_le).map_err(EvalErr::Query)
        }
        BinOp::Gt => {
            let l = eval_node(left_node, scope, params)?;
            let r = eval_node(right_node, scope, params)?;
            compare_values(&l, &r, Ordering::is_gt).map_err(EvalErr::Query)
        }
        BinOp::GtEq => {
            let l = eval_node(left_node, scope, params)?;
            let r = eval_node(right_node, scope, params)?;
            compare_values(&l, &r, Ordering::is_ge).map_err(EvalErr::Query)
        }
    }
}

fn to_tri_bool(val: &Value) -> Result<Option<bool>> {
    match val {
        Value::Boolean(b) => Ok(Some(*b)),
        Value::Null => Ok(None),
        other => Err(Error::query_execution(format!(
            "Cannot convert {} ({}) to boolean",
            other,
            other.data_type()
        ))),
    }
}

fn three_valued_and(left: &Value, right: &Value) -> Result<Value> {
    let l = to_tri_bool(left)?;
    let r = to_tri_bool(right)?;
    match (l, r) {
        (Some(false), _) | (_, Some(false)) => Ok(Value::Boolean(false)),
        (Some(true), Some(true)) => Ok(Value::Boolean(true)),
        _ => Ok(Value::Null),
    }
}

fn three_valued_or(left: &Value, right: &Value) -> Result<Value> {
    let l = to_tri_bool(left)?;
    let r = to_tri_bool(right)?;
    match (l, r) {
        (Some(true), _) | (_, Some(true)) => Ok(Value::Boolean(true)),
        (Some(false), Some(false)) => Ok(Value::Boolean(false)),
        _ => Ok(Value::Null),
    }
}

fn eval_arithmetic(left: &Value, op: BinOp, right: &Value) -> Result<Value> {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(Value::Null);
    }

    if let Some(special_op) = match op {
        BinOp::Add => Some(crate::sql::numeric_special::ArithOp::Add),
        BinOp::Sub => Some(crate::sql::numeric_special::ArithOp::Sub),
        BinOp::Mul => Some(crate::sql::numeric_special::ArithOp::Mul),
        BinOp::Div => Some(crate::sql::numeric_special::ArithOp::Div),
        _ => None,
    } {
        if let Some(v) = crate::sql::numeric_special::special_arith(special_op, left, right)? {
            return Ok(v);
        }
    }

    match (left, right) {
        // Same-width or mixed integers
        (Value::Int2(a), Value::Int2(b)) => {
            let res = checked_i64_op(i64::from(*a), op, i64::from(*b))?;
            Ok(i16::try_from(res).map_or_else(
                |_| i32::try_from(res).map_or(Value::Int8(res), Value::Int4),
                Value::Int2,
            ))
        }
        (Value::Int4(a), Value::Int4(b)) => {
            let res = checked_i64_op(i64::from(*a), op, i64::from(*b))?;
            Ok(i32::try_from(res).map_or(Value::Int8(res), Value::Int4))
        }
        (Value::Int2(a), Value::Int4(b)) => {
            let res = checked_i64_op(i64::from(*a), op, i64::from(*b))?;
            Ok(i32::try_from(res).map_or(Value::Int8(res), Value::Int4))
        }
        (Value::Int4(a), Value::Int2(b)) => {
            let res = checked_i64_op(i64::from(*a), op, i64::from(*b))?;
            Ok(i32::try_from(res).map_or(Value::Int8(res), Value::Int4))
        }
        (Value::Int8(a), Value::Int8(b)) => checked_i64_op(*a, op, *b).map(Value::Int8),
        (Value::Int8(a), Value::Int4(b)) => checked_i64_op(*a, op, i64::from(*b)).map(Value::Int8),
        (Value::Int4(a), Value::Int8(b)) => checked_i64_op(i64::from(*a), op, *b).map(Value::Int8),
        (Value::Int8(a), Value::Int2(b)) => checked_i64_op(*a, op, i64::from(*b)).map(Value::Int8),
        (Value::Int2(a), Value::Int8(b)) => checked_i64_op(i64::from(*a), op, *b).map(Value::Int8),

        // Float4 / Float8 and mixed int/float
        (Value::Float4(a), Value::Float4(b)) => float4_op(*a, op, *b),
        (Value::Float4(a), Value::Int2(b)) => float4_op(*a, op, f32::from(*b)),
        (Value::Int2(a), Value::Float4(b)) => float4_op(f32::from(*a), op, *b),
        (Value::Float4(a), Value::Int4(b)) => float4_op(*a, op, *b as f32),
        (Value::Int4(a), Value::Float4(b)) => float4_op(*a as f32, op, *b),
        (Value::Float8(a), Value::Float8(b)) => float8_op(*a, op, *b),
        (Value::Float8(a), Value::Float4(b)) => float8_op(*a, op, f64::from(*b)),
        (Value::Float4(a), Value::Float8(b)) => float8_op(f64::from(*a), op, *b),
        (Value::Float8(a), Value::Int2(b)) => float8_op(*a, op, f64::from(*b)),
        (Value::Int2(a), Value::Float8(b)) => float8_op(f64::from(*a), op, *b),
        (Value::Float8(a), Value::Int4(b)) => float8_op(*a, op, f64::from(*b)),
        (Value::Int4(a), Value::Float8(b)) => float8_op(f64::from(*a), op, *b),
        (Value::Float8(a), Value::Int8(b)) => float8_op(*a, op, *b as f64),
        (Value::Int8(a), Value::Float8(b)) => float8_op(*a as f64, op, *b),
        (Value::Float4(a), Value::Int8(b)) => float8_op(f64::from(*a), op, *b as f64),
        (Value::Int8(a), Value::Float4(b)) => float8_op(*a as f64, op, f64::from(*b)),

        // Numeric
        (Value::Numeric(a), Value::Numeric(b)) => decimal_op(&parse_decimal(a)?, op, &parse_decimal(b)?),
        (Value::Numeric(a), Value::Int2(b)) => decimal_op(&parse_decimal(a)?, op, &Decimal::from(*b)),
        (Value::Int2(a), Value::Numeric(b)) => decimal_op(&Decimal::from(*a), op, &parse_decimal(b)?),
        (Value::Numeric(a), Value::Int4(b)) => decimal_op(&parse_decimal(a)?, op, &Decimal::from(*b)),
        (Value::Int4(a), Value::Numeric(b)) => decimal_op(&Decimal::from(*a), op, &parse_decimal(b)?),
        (Value::Numeric(a), Value::Int8(b)) => decimal_op(&parse_decimal(a)?, op, &Decimal::from(*b)),
        (Value::Int8(a), Value::Numeric(b)) => decimal_op(&Decimal::from(*a), op, &parse_decimal(b)?),
        (Value::Numeric(a), Value::Float8(b)) => float8_op(parse_f64(a)?, op, *b),
        (Value::Float8(a), Value::Numeric(b)) => float8_op(*a, op, parse_f64(b)?),
        (Value::Numeric(a), Value::Float4(b)) => float4_op(parse_f32(a)?, op, *b),
        (Value::Float4(a), Value::Numeric(b)) => float4_op(*a, op, parse_f32(b)?),

        _ => Err(Error::query_execution(format!(
            "Unsupported arithmetic between {} and {}",
            left.data_type(),
            right.data_type()
        ))),
    }
}

fn checked_i64_op(a: i64, op: BinOp, b: i64) -> Result<i64> {
    match op {
        BinOp::Add => a
            .checked_add(b)
            .ok_or_else(|| Error::query_execution("integer out of range")),
        BinOp::Sub => a
            .checked_sub(b)
            .ok_or_else(|| Error::query_execution("integer out of range")),
        BinOp::Mul => a
            .checked_mul(b)
            .ok_or_else(|| Error::query_execution("integer out of range")),
        BinOp::Div => {
            if b == 0 {
                return Err(Error::query_execution("division by zero"));
            }
            a.checked_div(b)
                .ok_or_else(|| Error::query_execution("integer out of range"))
        }
        BinOp::Mod => {
            if b == 0 {
                return Err(Error::query_execution("division by zero"));
            }
            a.checked_rem(b)
                .ok_or_else(|| Error::query_execution("integer out of range"))
        }
        _ => Err(Error::query_execution("invalid arithmetic operator")),
    }
}

fn float4_op(a: f32, op: BinOp, b: f32) -> Result<Value> {
    match op {
        BinOp::Add => Ok(Value::Float4(a + b)),
        BinOp::Sub => Ok(Value::Float4(a - b)),
        BinOp::Mul => Ok(Value::Float4(a * b)),
        BinOp::Div => {
            if b == 0.0 {
                return Err(Error::query_execution("division by zero"));
            }
            Ok(Value::Float4(a / b))
        }
        BinOp::Mod => Err(Error::query_execution("Modulo requires integer operands")),
        _ => Err(Error::query_execution("invalid arithmetic operator")),
    }
}

fn float8_op(a: f64, op: BinOp, b: f64) -> Result<Value> {
    match op {
        BinOp::Add => Ok(Value::Float8(a + b)),
        BinOp::Sub => Ok(Value::Float8(a - b)),
        BinOp::Mul => Ok(Value::Float8(a * b)),
        BinOp::Div => {
            if b == 0.0 {
                return Err(Error::query_execution("division by zero"));
            }
            Ok(Value::Float8(a / b))
        }
        BinOp::Mod => Err(Error::query_execution("Modulo requires integer operands")),
        _ => Err(Error::query_execution("invalid arithmetic operator")),
    }
}

fn decimal_op(a: &Decimal, op: BinOp, b: &Decimal) -> Result<Value> {
    match op {
        BinOp::Add => a
            .checked_add(*b)
            .map(|d| Value::Numeric(d.to_string()))
            .ok_or_else(|| Error::query_execution("numeric out of range")),
        BinOp::Sub => a
            .checked_sub(*b)
            .map(|d| Value::Numeric(d.to_string()))
            .ok_or_else(|| Error::query_execution("numeric out of range")),
        BinOp::Mul => a
            .checked_mul(*b)
            .map(|d| Value::Numeric(d.to_string()))
            .ok_or_else(|| Error::query_execution("numeric out of range")),
        BinOp::Div => {
            if b.is_zero() {
                return Err(Error::query_execution("division by zero"));
            }
            a.checked_div(*b)
                .map(|d| Value::Numeric(d.to_string()))
                .ok_or_else(|| Error::query_execution("numeric out of range"))
        }
        BinOp::Mod => {
            if b.is_zero() {
                return Err(Error::query_execution("division by zero"));
            }
            a.checked_rem(*b)
                .map(|d| Value::Numeric(d.to_string()))
                .ok_or_else(|| Error::query_execution("numeric out of range"))
        }
        _ => Err(Error::query_execution("invalid arithmetic operator")),
    }
}

fn eval_concat(left: Value, right: Value) -> Result<Value> {
    match (left, right) {
        (Value::Array(mut l), Value::Array(r)) => {
            l.extend(r);
            Ok(Value::Array(l))
        }
        (Value::Array(mut l), r) => {
            l.push(r);
            Ok(Value::Array(l))
        }
        (l, Value::Array(r)) => {
            let mut out = Vec::with_capacity(1 + r.len());
            out.push(l);
            out.extend(r);
            Ok(Value::Array(out))
        }
        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
        (l, r) => {
            let l_str = value_to_text_unquoted(l);
            let r_str = value_to_text_unquoted(r);
            Ok(Value::String(format!("{l_str}{r_str}")))
        }
    }
}

fn value_to_text_unquoted(val: Value) -> String {
    match val {
        Value::String(s) => s,
        Value::Uuid(u) => u.to_string(),
        Value::Timestamp(ts) => ts.format("%Y-%m-%d %H:%M:%S%.6f+00").to_string(),
        Value::Date(d) => d.format("%Y-%m-%d").to_string(),
        Value::Time(t) => t.format("%H:%M:%S%.6f").to_string(),
        Value::Numeric(n) => n,
        other => other.to_string(),
    }
}

fn compare_values<F>(left: &Value, right: &Value, pred: F) -> Result<Value>
where
    F: FnOnce(Ordering) -> bool,
{
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(Value::Null);
    }
    let ord = compare_order(left, right)?;
    Ok(Value::Boolean(pred(ord)))
}

fn compare_order(left: &Value, right: &Value) -> Result<Ordering> {
    if let Some(ord) = crate::sql::numeric_special::special_operator_cmp(left, right) {
        return Ok(ord);
    }
    match (left, right) {
        (Value::Int2(a), Value::Int2(b)) => Ok(a.cmp(b)),
        (Value::Int4(a), Value::Int4(b)) => Ok(a.cmp(b)),
        (Value::Int8(a), Value::Int8(b)) => Ok(a.cmp(b)),
        (Value::Int2(a), Value::Int4(b)) => Ok(i64::from(*a).cmp(&i64::from(*b))),
        (Value::Int4(a), Value::Int2(b)) => Ok(i64::from(*a).cmp(&i64::from(*b))),
        (Value::Int2(a), Value::Int8(b)) => Ok(i64::from(*a).cmp(b)),
        (Value::Int8(a), Value::Int2(b)) => Ok(a.cmp(&i64::from(*b))),
        (Value::Int4(a), Value::Int8(b)) => Ok(i64::from(*a).cmp(b)),
        (Value::Int8(a), Value::Int4(b)) => Ok(a.cmp(&i64::from(*b))),

        (Value::Float4(a), Value::Float4(b)) => Ok(cmp_f64(f64::from(*a), f64::from(*b))),
        (Value::Float8(a), Value::Float8(b)) => Ok(cmp_f64(*a, *b)),
        (Value::Float4(a), Value::Float8(b)) => Ok(cmp_f64(f64::from(*a), *b)),
        (Value::Float8(a), Value::Float4(b)) => Ok(cmp_f64(*a, f64::from(*b))),
        (Value::Int2(a), Value::Float4(b)) => Ok(cmp_f64(f64::from(*a), f64::from(*b))),
        (Value::Float4(a), Value::Int2(b)) => Ok(cmp_f64(f64::from(*a), f64::from(*b))),
        (Value::Int4(a), Value::Float4(b)) => Ok(cmp_f64(f64::from(*a), f64::from(*b))),
        (Value::Float4(a), Value::Int4(b)) => Ok(cmp_f64(f64::from(*a), f64::from(*b))),
        (Value::Int8(a), Value::Float4(b)) => Ok(cmp_f64(*a as f64, f64::from(*b))),
        (Value::Float4(a), Value::Int8(b)) => Ok(cmp_f64(f64::from(*a), *b as f64)),
        (Value::Int2(a), Value::Float8(b)) => Ok(cmp_f64(f64::from(*a), *b)),
        (Value::Float8(a), Value::Int2(b)) => Ok(cmp_f64(*a, f64::from(*b))),
        (Value::Int4(a), Value::Float8(b)) => Ok(cmp_f64(f64::from(*a), *b)),
        (Value::Float8(a), Value::Int4(b)) => Ok(cmp_f64(*a, f64::from(*b))),
        (Value::Int8(a), Value::Float8(b)) => Ok(cmp_f64(*a as f64, *b)),
        (Value::Float8(a), Value::Int8(b)) => Ok(cmp_f64(*a, *b as f64)),

        (Value::Numeric(a), Value::Numeric(b)) => Ok(parse_decimal(a)?.cmp(&parse_decimal(b)?)),
        (Value::Numeric(a), Value::Int2(b)) => Ok(parse_decimal(a)?.cmp(&Decimal::from(*b))),
        (Value::Int2(a), Value::Numeric(b)) => Ok(Decimal::from(*a).cmp(&parse_decimal(b)?)),
        (Value::Numeric(a), Value::Int4(b)) => Ok(parse_decimal(a)?.cmp(&Decimal::from(*b))),
        (Value::Int4(a), Value::Numeric(b)) => Ok(Decimal::from(*a).cmp(&parse_decimal(b)?)),
        (Value::Numeric(a), Value::Int8(b)) => Ok(parse_decimal(a)?.cmp(&Decimal::from(*b))),
        (Value::Int8(a), Value::Numeric(b)) => Ok(Decimal::from(*a).cmp(&parse_decimal(b)?)),
        (Value::Numeric(a), Value::Float4(b)) => Ok(cmp_f64(parse_f64(a)?, f64::from(*b))),
        (Value::Float4(a), Value::Numeric(b)) => Ok(cmp_f64(f64::from(*a), parse_f64(b)?)),
        (Value::Numeric(a), Value::Float8(b)) => Ok(cmp_f64(parse_f64(a)?, *b)),
        (Value::Float8(a), Value::Numeric(b)) => Ok(cmp_f64(*a, parse_f64(b)?)),

        (Value::String(a), Value::String(b)) => Ok(a.cmp(b)),
        (Value::Boolean(a), Value::Boolean(b)) => Ok(a.cmp(b)),
        (Value::Uuid(a), Value::Uuid(b)) => Ok(a.cmp(b)),
        (Value::Date(a), Value::Date(b)) => Ok(a.cmp(b)),
        (Value::Time(a), Value::Time(b)) => Ok(a.cmp(b)),
        (Value::Timestamp(a), Value::Timestamp(b)) => Ok(a.cmp(b)),
        (Value::Interval(a), Value::Interval(b)) => Ok(a.cmp(b)),
        (Value::Bytes(a), Value::Bytes(b)) => Ok(a.cmp(b)),

        (Value::String(a), Value::Int2(b)) => match a.trim().parse::<i16>() {
            Ok(ai) => Ok(ai.cmp(b)),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type smallint: \"{a}\""
            ))),
        },
        (Value::Int2(a), Value::String(b)) => match b.trim().parse::<i16>() {
            Ok(bi) => Ok(a.cmp(&bi)),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type smallint: \"{b}\""
            ))),
        },
        (Value::String(a), Value::Int4(b)) => match a.trim().parse::<i32>() {
            Ok(ai) => Ok(ai.cmp(b)),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type integer: \"{a}\""
            ))),
        },
        (Value::Int4(a), Value::String(b)) => match b.trim().parse::<i32>() {
            Ok(bi) => Ok(a.cmp(&bi)),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type integer: \"{b}\""
            ))),
        },
        (Value::String(a), Value::Int8(b)) => match a.trim().parse::<i64>() {
            Ok(ai) => Ok(ai.cmp(b)),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type bigint: \"{a}\""
            ))),
        },
        (Value::Int8(a), Value::String(b)) => match b.trim().parse::<i64>() {
            Ok(bi) => Ok(a.cmp(&bi)),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type bigint: \"{b}\""
            ))),
        },
        (Value::String(a), Value::Float4(b)) => match a.trim().parse::<f32>() {
            Ok(af) => Ok(cmp_f64(f64::from(af), f64::from(*b))),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type real: \"{a}\""
            ))),
        },
        (Value::Float4(a), Value::String(b)) => match b.trim().parse::<f32>() {
            Ok(bf) => Ok(cmp_f64(f64::from(*a), f64::from(bf))),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type real: \"{b}\""
            ))),
        },
        (Value::String(a), Value::Float8(b)) => match a.trim().parse::<f64>() {
            Ok(af) => Ok(cmp_f64(af, *b)),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type double precision: \"{a}\""
            ))),
        },
        (Value::Float8(a), Value::String(b)) => match b.trim().parse::<f64>() {
            Ok(bf) => Ok(cmp_f64(*a, bf)),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type double precision: \"{b}\""
            ))),
        },
        (Value::Uuid(a), Value::String(b)) => match uuid::Uuid::parse_str(b) {
            Ok(bu) => Ok(a.cmp(&bu)),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type uuid: \"{b}\""
            ))),
        },
        (Value::String(a), Value::Uuid(b)) => match uuid::Uuid::parse_str(a) {
            Ok(au) => Ok(au.cmp(b)),
            Err(_) => Err(Error::query_execution(format!(
                "invalid input syntax for type uuid: \"{a}\""
            ))),
        },
        _ => Err(Error::query_execution(format!(
            "Cannot compare {} and {}",
            left.data_type(),
            right.data_type()
        ))),
    }
}

fn values_equal(left: &Value, right: &Value) -> bool {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return false;
    }
    compare_order(left, right).is_ok_and(|o| o == Ordering::Equal)
}

fn cmp_f64(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

fn cast_value(value: Value, target: CastTarget) -> Result<Value> {
    if matches!(value, Value::Null) {
        return Ok(Value::Null);
    }
    match target {
        CastTarget::Boolean => match value {
            Value::Boolean(b) => Ok(Value::Boolean(b)),
            Value::Int2(i) => Ok(Value::Boolean(i != 0)),
            Value::Int4(i) => Ok(Value::Boolean(i != 0)),
            Value::Int8(i) => Ok(Value::Boolean(i != 0)),
            Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
                "true" | "t" | "yes" | "y" | "1" | "on" => Ok(Value::Boolean(true)),
                "false" | "f" | "no" | "n" | "0" | "off" => Ok(Value::Boolean(false)),
                _ => Err(Error::query_execution(format!("Cannot cast '{}' to BOOLEAN", s))),
            },
            other => Err(Error::query_execution(format!(
                "Cannot cast {} to BOOLEAN",
                other.data_type()
            ))),
        },
        CastTarget::Int2 => match value {
            Value::Int2(i) => Ok(Value::Int2(i)),
            Value::Int4(i) => i16::try_from(i)
                .map(Value::Int2)
                .map_err(|_| Error::query_execution(format!("value out of range for SMALLINT: {i}"))),
            Value::Int8(i) => i16::try_from(i)
                .map(Value::Int2)
                .map_err(|_| Error::query_execution(format!("value out of range for SMALLINT: {i}"))),
            Value::Float4(f) => float_to_i16(f64::from(f)),
            Value::Float8(f) => float_to_i16(f),
            Value::Boolean(b) => Ok(Value::Int2(i16::from(b))),
            Value::Numeric(n) => {
                let dec = parse_decimal(&n)?;
                let int_val = dec
                    .trunc()
                    .to_i128()
                    .ok_or_else(|| Error::query_execution(format!("Numeric value {n} out of range for INT2")))?;
                i16::try_from(int_val)
                    .map(Value::Int2)
                    .map_err(|_| Error::query_execution(format!("Numeric value {n} out of range for INT2")))
            }
            Value::String(s) => s
                .trim()
                .parse::<i16>()
                .map(Value::Int2)
                .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to INT2: {}", s, e))),
            other => Err(Error::query_execution(format!(
                "Cannot cast {} to INT2",
                other.data_type()
            ))),
        },
        CastTarget::Int4 => match value {
            Value::Int2(i) => Ok(Value::Int4(i32::from(i))),
            Value::Int4(i) => Ok(Value::Int4(i)),
            Value::Int8(i) => i32::try_from(i)
                .map(Value::Int4)
                .map_err(|_| Error::query_execution(format!("integer out of range: {i}"))),
            Value::Float4(f) => float_to_i32(f64::from(f)),
            Value::Float8(f) => float_to_i32(f),
            Value::Boolean(b) => Ok(Value::Int4(i32::from(b))),
            Value::Numeric(n) => {
                let dec = parse_decimal(&n)?;
                let int_val = dec
                    .trunc()
                    .to_i128()
                    .ok_or_else(|| Error::query_execution(format!("Numeric value {n} out of range for INT4")))?;
                i32::try_from(int_val)
                    .map(Value::Int4)
                    .map_err(|_| Error::query_execution(format!("Numeric value {n} out of range for INT4")))
            }
            Value::String(s) => s
                .trim()
                .parse::<i32>()
                .map(Value::Int4)
                .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to INT4: {}", s, e))),
            other => Err(Error::query_execution(format!(
                "Cannot cast {} to INT4",
                other.data_type()
            ))),
        },
        CastTarget::Int8 => match value {
            Value::Int2(i) => Ok(Value::Int8(i64::from(i))),
            Value::Int4(i) => Ok(Value::Int8(i64::from(i))),
            Value::Int8(i) => Ok(Value::Int8(i)),
            Value::Float4(f) => float_to_i64(f64::from(f)),
            Value::Float8(f) => float_to_i64(f),
            Value::Boolean(b) => Ok(Value::Int8(i64::from(b))),
            Value::Numeric(n) => {
                let dec = parse_decimal(&n)?;
                let int_val = dec
                    .trunc()
                    .to_i128()
                    .ok_or_else(|| Error::query_execution(format!("Numeric value {n} out of range for INT8")))?;
                i64::try_from(int_val)
                    .map(Value::Int8)
                    .map_err(|_| Error::query_execution(format!("Numeric value {n} out of range for INT8")))
            }
            Value::String(s) => s
                .trim()
                .parse::<i64>()
                .map(Value::Int8)
                .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to INT8: {}", s, e))),
            other => Err(Error::query_execution(format!(
                "Cannot cast {} to INT8",
                other.data_type()
            ))),
        },
        CastTarget::Float8 => match value {
            Value::Int2(i) => Ok(Value::Float8(f64::from(i))),
            Value::Int4(i) => Ok(Value::Float8(f64::from(i))),
            Value::Int8(i) => Ok(Value::Float8(i as f64)),
            Value::Float4(f) => Ok(Value::Float8(f64::from(f))),
            Value::Float8(f) => Ok(Value::Float8(f)),
            Value::Numeric(n) => {
                if let Some(sp) = crate::sql::numeric_special::special_of(&n) {
                    Ok(Value::Float8(sp.to_f64()))
                } else {
                    parse_f64(&n).map(Value::Float8)
                }
            }
            Value::String(s) => s
                .trim()
                .parse::<f64>()
                .map(Value::Float8)
                .map_err(|e| Error::query_execution(format!("Cannot cast '{}' to FLOAT8: {}", s, e))),
            other => Err(Error::query_execution(format!(
                "Cannot cast {} to FLOAT8",
                other.data_type()
            ))),
        },
        CastTarget::Text => Ok(Value::String(value_to_text_unquoted(value))),
    }
}

fn float_to_i16(f: f64) -> Result<Value> {
    let t = f.trunc();
    if t.is_nan() || t < f64::from(i16::MIN) || t > f64::from(i16::MAX) {
        return Err(Error::query_execution(format!("smallint out of range: {f}")));
    }
    Ok(Value::Int2(t as i16))
}

fn float_to_i32(f: f64) -> Result<Value> {
    let t = f.trunc();
    if t.is_nan() || t < f64::from(i32::MIN) || t > f64::from(i32::MAX) {
        return Err(Error::query_execution(format!("integer out of range: {f}")));
    }
    Ok(Value::Int4(t as i32))
}

fn float_to_i64(f: f64) -> Result<Value> {
    let t = f.trunc();
    // 9223372036854775808.0 == 2^63 is the exact boundary above i64::MAX in IEEE-754 f64.
    if t.is_nan() || t < -9_223_372_036_854_775_808.0 || t >= 9_223_372_036_854_775_808.0 {
        return Err(Error::query_execution(format!("bigint out of range: {f}")));
    }
    Ok(Value::Int8(t as i64))
}

fn subscript_to_i64(val: &Value) -> Result<i64> {
    match val {
        Value::Int2(i) => Ok(i64::from(*i)),
        Value::Int4(i) => Ok(i64::from(*i)),
        Value::Int8(i) => Ok(*i),
        other => Err(Error::query_execution(format!(
            "Array subscript requires integer index, got {}",
            other.data_type()
        ))),
    }
}

fn parse_decimal(s: &str) -> Result<Decimal> {
    s.trim()
        .parse::<Decimal>()
        .map_err(|e| Error::query_execution(format!("Invalid numeric value '{s}': {e}")))
}

fn parse_f64(s: &str) -> Result<f64> {
    s.trim()
        .parse::<f64>()
        .map_err(|e| Error::query_execution(format!("Invalid numeric value '{s}': {e}")))
}

fn parse_f32(s: &str) -> Result<f32> {
    s.trim()
        .parse::<f32>()
        .map_err(|e| Error::query_execution(format!("Invalid numeric value '{s}': {e}")))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::sql::procedural::runtime::Variable;
    use crate::DataType;

    fn make_var(value: Value) -> Variable {
        Variable {
            data_type: Some(value.data_type()),
            value,
            is_constant: false,
            not_null: false,
        }
    }

    #[test]
    fn test_compile_rejects_disallowed_and_complex_sql() {
        assert!(CompiledPlExpr::compile("").is_none());
        assert!(CompiledPlExpr::compile("   ").is_none());
        assert!(CompiledPlExpr::compile("1; SELECT 2").is_none());
        assert!(CompiledPlExpr::compile("1;").is_none());
        assert!(CompiledPlExpr::compile("1 -- trailing comment").is_none());
        assert!(CompiledPlExpr::compile("1 /* block comment */").is_none());
        assert!(CompiledPlExpr::compile("x FROM users").is_none());
        assert!(CompiledPlExpr::compile("1, 2").is_none());
        assert!(CompiledPlExpr::compile("1 AS alias").is_none());
        assert!(CompiledPlExpr::compile("1 LIMIT 1").is_none());
        assert!(CompiledPlExpr::compile("1 ORDER BY 1").is_none());
        assert!(CompiledPlExpr::compile("(SELECT count(*) FROM t)").is_none());
        assert!(CompiledPlExpr::compile("EXISTS (SELECT 1 FROM t)").is_none());
        assert!(CompiledPlExpr::compile("x IN (SELECT id FROM t)").is_none());
        assert!(CompiledPlExpr::compile("some_unknown_fn(x)").is_none());
        assert!(CompiledPlExpr::compile("sum(x) OVER ()").is_none());
        assert!(CompiledPlExpr::compile("doc->>'key'").is_none());
        assert!(CompiledPlExpr::compile("name SIMILAR TO 'a%'").is_none());
        assert!(CompiledPlExpr::compile("name ~ '^a'").is_none());
        assert!(CompiledPlExpr::compile("INTERVAL '1 day'").is_none());
        assert!(CompiledPlExpr::compile("CURRENT_TIMESTAMP").is_none());
        assert!(CompiledPlExpr::compile("CURRENT_ROLE").is_none());
        assert!(CompiledPlExpr::compile("arr[1:3]").is_none());

        // Quoted semicolon/comment inside string literal is valid.
        let s = CompiledPlExpr::compile("'a;b -- c'").unwrap();
        assert_eq!(
            s.eval(&VariableScope::new(), &[]).unwrap(),
            Value::String("a;b -- c".to_string())
        );

        // IS DISTINCT FROM contains FROM keyword as part of the operator, not a FROM clause.
        assert!(CompiledPlExpr::compile("a IS DISTINCT FROM b").is_some());
        assert!(CompiledPlExpr::compile("a IS NOT DISTINCT FROM b").is_some());
    }

    #[test]
    fn test_literals_and_unary() {
        let scope = VariableScope::new();
        assert_eq!(
            CompiledPlExpr::compile("42").unwrap().eval(&scope, &[]).unwrap(),
            Value::Int8(42)
        );
        assert_eq!(
            CompiledPlExpr::compile("-42").unwrap().eval(&scope, &[]).unwrap(),
            Value::Int8(-42)
        );
        assert_eq!(
            CompiledPlExpr::compile("+42").unwrap().eval(&scope, &[]).unwrap(),
            Value::Int8(42)
        );
        assert_eq!(
            CompiledPlExpr::compile("-9223372036854775808")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Int8(i64::MIN)
        );
        assert_eq!(
            CompiledPlExpr::compile("3.5").unwrap().eval(&scope, &[]).unwrap(),
            Value::Float8(3.5)
        );
        assert_eq!(
            CompiledPlExpr::compile("-2.25").unwrap().eval(&scope, &[]).unwrap(),
            Value::Float8(-2.25)
        );
        assert_eq!(
            CompiledPlExpr::compile("true").unwrap().eval(&scope, &[]).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            CompiledPlExpr::compile("NULL").unwrap().eval(&scope, &[]).unwrap(),
            Value::Null
        );
        assert_eq!(
            CompiledPlExpr::compile("'hello'").unwrap().eval(&scope, &[]).unwrap(),
            Value::String("hello".to_string())
        );
    }

    #[test]
    fn test_bindings_and_record_fields() {
        let mut scope = VariableScope::new();
        scope.declare("x".to_string(), make_var(Value::Int4(10))).unwrap();
        scope
            .declare("MixedCase".to_string(), make_var(Value::Int8(7)))
            .unwrap();
        scope
            .declare(
                "new".to_string(),
                make_var(Value::Json(
                    r#"{"id": 99, "name": "alice", "active": true}"#.to_string(),
                )),
            )
            .unwrap();

        let params = vec![Value::Int8(100), Value::String("ok".to_string())];

        assert_eq!(
            CompiledPlExpr::compile("$1 + x")
                .unwrap()
                .eval(&scope, &params)
                .unwrap(),
            Value::Int8(110)
        );
        assert_eq!(
            CompiledPlExpr::compile("$3").unwrap().eval(&scope, &params).unwrap(),
            Value::Null
        );
        assert_eq!(
            CompiledPlExpr::compile("$MixedCase")
                .unwrap()
                .eval(&scope, &params)
                .unwrap(),
            Value::Int8(7)
        );
        assert!(CompiledPlExpr::compile("$mixedcase")
            .unwrap()
            .eval(&scope, &params)
            .is_err());
        assert_eq!(
            CompiledPlExpr::compile("mixedcase")
                .unwrap()
                .eval(&scope, &params)
                .unwrap(),
            Value::Int8(7)
        );
        assert!(CompiledPlExpr::compile("\"mixedcase\"")
            .unwrap()
            .eval(&scope, &params)
            .is_err());
        assert_eq!(
            CompiledPlExpr::compile("NEW.id")
                .unwrap()
                .eval(&scope, &params)
                .unwrap(),
            Value::Int8(99)
        );
        assert_eq!(
            CompiledPlExpr::compile("NEW.name")
                .unwrap()
                .eval(&scope, &params)
                .unwrap(),
            Value::String("alice".to_string())
        );
        assert_eq!(
            CompiledPlExpr::compile("NEW.active")
                .unwrap()
                .eval(&scope, &params)
                .unwrap(),
            Value::Boolean(true)
        );
        assert!(CompiledPlExpr::compile("NEW.missing")
            .unwrap()
            .eval(&scope, &params)
            .is_err());
        assert!(CompiledPlExpr::compile("unknown_var")
            .unwrap()
            .eval(&scope, &params)
            .is_err());
    }

    #[test]
    fn test_arithmetic_overflow_divzero_and_concat() {
        let mut scope = VariableScope::new();
        scope.declare("a".to_string(), make_var(Value::Int4(20))).unwrap();
        scope.declare("b".to_string(), make_var(Value::Int4(6))).unwrap();
        scope
            .declare("big".to_string(), make_var(Value::Int8(i64::MAX)))
            .unwrap();
        scope.declare("z".to_string(), make_var(Value::Int8(0))).unwrap();
        scope.declare("n".to_string(), make_var(Value::Null)).unwrap();

        assert_eq!(
            CompiledPlExpr::compile("a + b").unwrap().eval(&scope, &[]).unwrap(),
            Value::Int4(26)
        );
        assert_eq!(
            CompiledPlExpr::compile("a - b").unwrap().eval(&scope, &[]).unwrap(),
            Value::Int4(14)
        );
        assert_eq!(
            CompiledPlExpr::compile("a * b").unwrap().eval(&scope, &[]).unwrap(),
            Value::Int4(120)
        );
        assert_eq!(
            CompiledPlExpr::compile("a / b").unwrap().eval(&scope, &[]).unwrap(),
            Value::Int4(3)
        );
        assert_eq!(
            CompiledPlExpr::compile("a % b").unwrap().eval(&scope, &[]).unwrap(),
            Value::Int4(2)
        );

        let div_zero = CompiledPlExpr::compile("a / z").unwrap().eval(&scope, &[]).unwrap_err();
        assert!(div_zero.to_string().to_lowercase().contains("division by zero"));

        let overflow = CompiledPlExpr::compile("big + 1")
            .unwrap()
            .eval(&scope, &[])
            .unwrap_err();
        assert!(overflow.to_string().to_lowercase().contains("integer out of range"));

        assert_eq!(
            CompiledPlExpr::compile("a + 2.5").unwrap().eval(&scope, &[]).unwrap(),
            Value::Float8(22.5)
        );
        assert_eq!(
            CompiledPlExpr::compile("'hi ' || 'there'")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::String("hi there".to_string())
        );
        assert_eq!(
            CompiledPlExpr::compile("'hi ' || n")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Null
        );
    }

    #[test]
    fn test_comparisons_kleene_logic_and_between() {
        let mut scope = VariableScope::new();
        scope.declare("x".to_string(), make_var(Value::Int8(5))).unwrap();
        scope.declare("z".to_string(), make_var(Value::Int8(0))).unwrap();
        scope.declare("n".to_string(), make_var(Value::Null)).unwrap();

        assert_eq!(
            CompiledPlExpr::compile("x = 5").unwrap().eval(&scope, &[]).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            CompiledPlExpr::compile("x <> 5").unwrap().eval(&scope, &[]).unwrap(),
            Value::Boolean(false)
        );
        assert_eq!(
            CompiledPlExpr::compile("x = n").unwrap().eval(&scope, &[]).unwrap(),
            Value::Null
        );
        assert_eq!(
            CompiledPlExpr::compile("x IS DISTINCT FROM n")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            CompiledPlExpr::compile("n IS NOT DISTINCT FROM NULL")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Boolean(true)
        );

        // Kleene 3VL + short-circuiting
        assert_eq!(
            CompiledPlExpr::compile("false AND (1 / z = 1)")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Boolean(false)
        );
        assert_eq!(
            CompiledPlExpr::compile("true OR (1 / z = 1)")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            CompiledPlExpr::compile("true AND n")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            CompiledPlExpr::compile("n AND false")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Boolean(false)
        );
        assert_eq!(
            CompiledPlExpr::compile("n OR true").unwrap().eval(&scope, &[]).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            CompiledPlExpr::compile("NOT n").unwrap().eval(&scope, &[]).unwrap(),
            Value::Null
        );
        assert_eq!(
            CompiledPlExpr::compile("n IS NULL").unwrap().eval(&scope, &[]).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            CompiledPlExpr::compile("n IS NOT TRUE")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            CompiledPlExpr::compile("n IS FALSE")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Boolean(false)
        );
        assert_eq!(
            CompiledPlExpr::compile("x BETWEEN 1 AND 10")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            CompiledPlExpr::compile("x NOT BETWEEN 1 AND 4")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            CompiledPlExpr::compile("x BETWEEN n AND 3")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Boolean(false)
        );
    }

    #[test]
    fn test_case_functions_casts_and_subscripts() {
        let mut scope = VariableScope::new();
        scope.declare("x".to_string(), make_var(Value::Int8(2))).unwrap();
        scope.declare("n".to_string(), make_var(Value::Null)).unwrap();
        scope
            .declare(
                "TG_ARGV".to_string(),
                make_var(Value::Array(vec![
                    Value::String("arg0".to_string()),
                    Value::String("arg1".to_string()),
                ])),
            )
            .unwrap();
        scope
            .declare(
                "arr".to_string(),
                make_var(Value::Array(vec![Value::Int8(10), Value::Int8(20), Value::Int8(30)])),
            )
            .unwrap();

        assert_eq!(
            CompiledPlExpr::compile("CASE x WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'other' END")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::String("two".to_string())
        );
        assert_eq!(
            CompiledPlExpr::compile("CASE WHEN x > 5 THEN 'big' ELSE 'small' END")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::String("small".to_string())
        );
        assert_eq!(
            CompiledPlExpr::compile("CASE n WHEN NULL THEN 'hit' END")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Null
        );

        assert_eq!(
            CompiledPlExpr::compile("COALESCE(n, x, 99)")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Int8(2)
        );
        assert_eq!(
            CompiledPlExpr::compile("NULLIF(x, 2)")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            CompiledPlExpr::compile("NULLIF(x, 3)")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Int8(2)
        );
        assert_eq!(
            CompiledPlExpr::compile("GREATEST(1, n, 7, 3)")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Int8(7)
        );
        assert_eq!(
            CompiledPlExpr::compile("LEAST(n, 7, 3)")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Int8(3)
        );
        assert_eq!(
            CompiledPlExpr::compile("ABS(-15)").unwrap().eval(&scope, &[]).unwrap(),
            Value::Int8(15)
        );
        assert_eq!(
            CompiledPlExpr::compile("LOWER('AbC')")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::String("abc".to_string())
        );
        assert_eq!(
            CompiledPlExpr::compile("UPPER('AbC')")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::String("ABC".to_string())
        );
        assert_eq!(
            CompiledPlExpr::compile("CHAR_LENGTH('hello')")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Int4(5)
        );

        assert_eq!(
            CompiledPlExpr::compile("'42'::int4")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Int4(42)
        );
        assert_eq!(
            CompiledPlExpr::compile("CAST(123 AS text)")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::String("123".to_string())
        );
        assert_eq!(
            CompiledPlExpr::compile("'3.5'::double precision")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Float8(3.5)
        );
        assert_eq!(
            CompiledPlExpr::compile("'yes'::boolean")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Boolean(true)
        );

        // TG_ARGV is 0-based; ordinary PostgreSQL arrays are 1-based.
        assert_eq!(
            CompiledPlExpr::compile("tg_argv[0]")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::String("arg0".to_string())
        );
        assert_eq!(
            CompiledPlExpr::compile("TG_ARGV[1]")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::String("arg1".to_string())
        );
        assert_eq!(
            CompiledPlExpr::compile("tg_argv[-1]")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            CompiledPlExpr::compile("tg_argv[5]")
                .unwrap()
                .eval(&scope, &[])
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            CompiledPlExpr::compile("arr[1]").unwrap().eval(&scope, &[]).unwrap(),
            Value::Int8(10)
        );
        assert_eq!(
            CompiledPlExpr::compile("arr[0]").unwrap().eval(&scope, &[]).unwrap(),
            Value::Null
        );
        assert_eq!(
            CompiledPlExpr::compile("arr[3]").unwrap().eval(&scope, &[]).unwrap(),
            Value::Int8(30)
        );
        assert_eq!(
            CompiledPlExpr::compile("arr[4]").unwrap().eval(&scope, &[]).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn test_value_to_bool() {
        assert!(value_to_bool(&Value::Boolean(true)).unwrap());
        assert!(!value_to_bool(&Value::Boolean(false)).unwrap());
        assert!(!value_to_bool(&Value::Null).unwrap());
        assert!(value_to_bool(&Value::Int4(1)).is_err());
        assert!(value_to_bool(&Value::String("true".to_string())).is_err());

        let mut scope = VariableScope::new();
        scope
            .declare(
                "flag".to_string(),
                Variable {
                    value: Value::Boolean(true),
                    data_type: Some(DataType::Boolean),
                    is_constant: false,
                    not_null: false,
                },
            )
            .unwrap();
        assert!(CompiledPlExpr::compile("flag")
            .unwrap()
            .eval_condition(&scope, &[])
            .unwrap());
    }

    #[test]
    fn test_has_record_or_dollar_and_eval_if_bound() {
        let simple = CompiledPlExpr::compile("x + 1").unwrap();
        assert!(!simple.has_record_or_dollar);
        assert!(simple.is_pure_scalar());

        let pos = CompiledPlExpr::compile("$1 + 1").unwrap();
        assert!(!pos.has_record_or_dollar);
        assert!(pos.is_pure_scalar());

        let dollar_var = CompiledPlExpr::compile("$x + 1").unwrap();
        assert!(dollar_var.has_record_or_dollar);
        assert!(dollar_var.is_pure_scalar());

        let rec = CompiledPlExpr::compile("rec.field + 1").unwrap();
        assert!(rec.has_record_or_dollar);
        assert!(!rec.is_pure_scalar());

        let tg = CompiledPlExpr::compile("tg_argv[0]").unwrap();
        assert!(tg.has_record_or_dollar);
        assert!(!tg.is_pure_scalar());

        let mut scope = VariableScope::new();
        scope.declare("x".to_string(), make_var(Value::Int8(41))).unwrap();
        assert_eq!(simple.eval_if_bound(&scope, &[]).unwrap(), Some(Value::Int8(42)));

        let missing = CompiledPlExpr::compile("NEW").unwrap();
        assert!(!missing.has_record_or_dollar);
        assert_eq!(missing.eval_if_bound(&scope, &[]).unwrap(), None);

        let div_zero = CompiledPlExpr::compile("x / 0").unwrap();
        assert!(div_zero.eval_if_bound(&scope, &[]).is_err());
    }
}
