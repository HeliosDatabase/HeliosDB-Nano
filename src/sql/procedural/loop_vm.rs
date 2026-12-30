//! Register-slot bytecode VM for hot scalar PL/pgSQL `WHILE` and `FOR` loops.
//!
//! Binds declared scalar variables (`SMALLINT`, `INT`, `BIGINT`, `FLOAT8`, `BOOLEAN`)
//! to dense `Copy` register slots (`RegVal`) once at loop entry, runs arithmetic,
//! comparisons, `IF`/`ELSIF`/`ELSE`, and `EXIT`/`CONTINUE` in-place with zero
//! per-iteration `HashMap` lookups or heap allocations, and flushes final slot
//! values back to `VariableScope` on loop exit (including before returning any
//! runtime error so `EXCEPTION` handlers observe exact variable state).
//!
//! Any construct outside pure scalar semantics (`RECORD`, aliases, SQL execution,
//! string/array/JSON ops, `RAISE`, cursors) returns `None` so the caller runs the
//! general interpreter unchanged.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use dashmap::DashMap;
use sqlparser::ast::{
    BinaryOperator as SqlBinaryOp, Expr, SelectItem, SetExpr, Statement, UnaryOperator as SqlUnaryOp, Value as SqlValue,
};

use super::ast::{PlExpr, ProceduralStatement};
use super::runtime::{ExecutionContext, VariableScope};
use crate::{DataType, Error, Result, Value};

const MAX_CACHED_LOOP_PROGRAMS: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq)]
enum RegVal {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotType {
    Int2,
    Int4,
    Int8,
    Float8,
    Boolean,
}

impl SlotType {
    fn from_data_type_or_value(dt: Option<&DataType>, val: &Value) -> Option<Self> {
        match dt {
            Some(DataType::Int2) => Some(Self::Int2),
            Some(DataType::Int4) => Some(Self::Int4),
            Some(DataType::Int8) => Some(Self::Int8),
            Some(DataType::Float8) => Some(Self::Float8),
            Some(DataType::Boolean) => Some(Self::Boolean),
            Some(_) => None,
            None => match val {
                Value::Int2(_) => Some(Self::Int2),
                Value::Int4(_) => Some(Self::Int4),
                Value::Int8(_) => Some(Self::Int8),
                Value::Float8(_) => Some(Self::Float8),
                Value::Boolean(_) => Some(Self::Boolean),
                _ => None,
            },
        }
    }

    #[inline]
    fn coerce_assign(self, v: RegVal, var_name: &str, not_null: bool) -> Result<RegVal> {
        if matches!(v, RegVal::Null) {
            if not_null {
                return Err(Error::query_execution(format!(
                    "Cannot assign NULL to NOT NULL variable '{var_name}'"
                )));
            }
            return Ok(RegVal::Null);
        }
        match (self, v) {
            (Self::Int2, RegVal::Int(n)) => i16::try_from(n)
                .map(|x| RegVal::Int(i64::from(x)))
                .map_err(|_| Error::sql_state("22003", "smallint out of range")),
            (Self::Int4, RegVal::Int(n)) => i32::try_from(n)
                .map(|x| RegVal::Int(i64::from(x)))
                .map_err(|_| Error::sql_state("22003", "integer out of range")),
            (Self::Int8, RegVal::Int(n)) => Ok(RegVal::Int(n)),
            (Self::Float8, RegVal::Float(f)) => Ok(RegVal::Float(f)),
            (Self::Float8, RegVal::Int(n)) => Ok(RegVal::Float(n as f64)),
            (Self::Boolean, RegVal::Bool(b)) => Ok(RegVal::Bool(b)),
            _ => Err(Error::sql_state(
                "42804",
                format!("type mismatch assigning to variable \"{var_name}\""),
            )),
        }
    }

    #[inline]
    fn to_value(self, v: RegVal) -> Option<Value> {
        match (self, v) {
            (_, RegVal::Null) => Some(Value::Null),
            (Self::Int2, RegVal::Int(n)) => i16::try_from(n).ok().map(Value::Int2),
            (Self::Int4, RegVal::Int(n)) => i32::try_from(n).ok().map(Value::Int4),
            (Self::Int8, RegVal::Int(n)) => Some(Value::Int8(n)),
            (Self::Float8, RegVal::Float(f)) => Some(Value::Float8(f)),
            (Self::Float8, RegVal::Int(n)) => Some(Value::Float8(n as f64)),
            (Self::Boolean, RegVal::Bool(b)) => Some(Value::Boolean(b)),
            _ => None,
        }
    }

    #[inline]
    fn decode_value(self, v: &Value) -> Option<RegVal> {
        match (self, v) {
            (_, Value::Null) => Some(RegVal::Null),
            (Self::Int2, Value::Int2(n)) => Some(RegVal::Int(i64::from(*n))),
            (Self::Int4, Value::Int4(n)) => Some(RegVal::Int(i64::from(*n))),
            (Self::Int8, Value::Int8(n)) => Some(RegVal::Int(*n)),
            (Self::Int8, Value::Int4(n)) => Some(RegVal::Int(i64::from(*n))),
            (Self::Int8, Value::Int2(n)) => Some(RegVal::Int(i64::from(*n))),
            (Self::Float8, Value::Float8(f)) => Some(RegVal::Float(*f)),
            (Self::Float8, Value::Float4(f)) => Some(RegVal::Float(f64::from(*f))),
            (Self::Boolean, Value::Boolean(b)) => Some(RegVal::Bool(*b)),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
struct VarSymbol {
    name: String,
    exact: bool,
    assigned: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RegBinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    And,
    Or,
}

#[derive(Debug, Clone)]
enum RegExpr {
    Const(RegVal),
    Slot(usize),
    Param(usize),
    Neg(Box<RegExpr>),
    Not(Box<RegExpr>),
    IsNull {
        expr: Box<RegExpr>,
        negated: bool,
    },
    Binary {
        left: Box<RegExpr>,
        op: RegBinOp,
        right: Box<RegExpr>,
    },
}

#[derive(Debug, Clone)]
enum RegStmt {
    Assign {
        slot: usize,
        expr: RegExpr,
    },
    /// Specialized fused `slot = slot + const_int` / `slot = slot + other_slot`
    AddAssignConst {
        slot: usize,
        delta: i64,
    },
    AddAssignSlot {
        dst: usize,
        src: usize,
        sign: i64,
    },
    If {
        condition: RegExpr,
        then_body: Vec<RegStmt>,
        elsif_branches: Vec<(RegExpr, Vec<RegStmt>)>,
        else_body: Vec<RegStmt>,
    },
    Exit {
        label: Option<String>,
        when_cond: Option<RegExpr>,
    },
    Continue {
        label: Option<String>,
        when_cond: Option<RegExpr>,
    },
    Null,
}

#[derive(Debug, Clone)]
struct CompiledScalarLoop {
    vars: Vec<VarSymbol>,
    condition: Option<RegExpr>,
    body: Vec<RegStmt>,
}

static LOOP_VM_CACHE: std::sync::OnceLock<DashMap<u64, Option<Arc<CompiledScalarLoop>>>> = std::sync::OnceLock::new();

fn loop_cache() -> &'static DashMap<u64, Option<Arc<CompiledScalarLoop>>> {
    LOOP_VM_CACHE.get_or_init(DashMap::new)
}

fn scope_has_any_aliases(scope: &VariableScope) -> bool {
    scope.has_any_aliases_in_chain()
}

fn hash_stmt_tree(stmt: &ProceduralStatement, hasher: &mut DefaultHasher) {
    match stmt {
        ProceduralStatement::Assignment { target, value } => {
            1u8.hash(hasher);
            target.hash(hasher);
            value.text.hash(hasher);
        }
        ProceduralStatement::If {
            condition,
            then_block,
            elsif_branches,
            else_block,
        } => {
            2u8.hash(hasher);
            condition.text.hash(hasher);
            then_block.len().hash(hasher);
            for s in then_block {
                hash_stmt_tree(s, hasher);
            }
            elsif_branches.len().hash(hasher);
            for (c, b) in elsif_branches {
                c.text.hash(hasher);
                b.len().hash(hasher);
                for s in b {
                    hash_stmt_tree(s, hasher);
                }
            }
            if let Some(eb) = else_block {
                1u8.hash(hasher);
                eb.len().hash(hasher);
                for s in eb {
                    hash_stmt_tree(s, hasher);
                }
            } else {
                0u8.hash(hasher);
            }
        }
        ProceduralStatement::Exit { label, when_condition } => {
            3u8.hash(hasher);
            label.hash(hasher);
            when_condition.as_ref().map(|e| &e.text).hash(hasher);
        }
        ProceduralStatement::Continue { label, when_condition } => {
            4u8.hash(hasher);
            label.hash(hasher);
            when_condition.as_ref().map(|e| &e.text).hash(hasher);
        }
        ProceduralStatement::Null => {
            5u8.hash(hasher);
        }
        _ => {
            255u8.hash(hasher);
        }
    }
}

struct LoopCompiler {
    vars: Vec<VarSymbol>,
}

impl LoopCompiler {
    fn intern_var(&mut self, raw_name: &str, exact: bool, assigned: bool) -> Option<usize> {
        let trimmed = raw_name.trim();
        if trimmed.is_empty() || trimmed.contains('.') {
            return None;
        }
        let (clean, is_exact) = if let Some(inner) = trimmed.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            if inner.is_empty() || inner.contains('"') {
                return None;
            }
            (inner, true)
        } else {
            if trimmed.contains('"') {
                return None;
            }
            (trimmed, exact)
        };
        if clean.eq_ignore_ascii_case("found")
            || clean.eq_ignore_ascii_case("sqlstate")
            || clean.eq_ignore_ascii_case("sqlerrm")
            || clean.eq_ignore_ascii_case("new")
            || clean.eq_ignore_ascii_case("old")
        {
            return None;
        }
        for (idx, sym) in self.vars.iter_mut().enumerate() {
            let same = if is_exact || sym.exact {
                sym.exact == is_exact && sym.name == clean
            } else {
                sym.name.eq_ignore_ascii_case(clean)
            };
            if same {
                if assigned {
                    sym.assigned = true;
                }
                return Some(idx);
            }
        }
        if self.vars.len() >= 64 {
            return None;
        }
        let idx = self.vars.len();
        self.vars.push(VarSymbol {
            name: clean.to_string(),
            exact: is_exact,
            assigned,
        });
        Some(idx)
    }

    fn compile_pl_expr(&mut self, expr: &PlExpr) -> Option<RegExpr> {
        let text = expr.text.trim();
        if text.is_empty() || text.contains(';') || text.contains("--") || text.contains("/*") {
            return None;
        }
        let sql = format!("SELECT {text}");
        let dialect = crate::sql::pg_dialect::PgDialect;
        crate::sql::parser::check_sql_lexical_depth(&sql).ok()?;
        let stmts = crate::sql::parser::SafeStatements(crate::sql::stmt_depth::parse_sql(&dialect, &sql).ok()?);
        crate::sql::parser::check_statements_expr_depth(&stmts.0).ok()?;
        let mut stmts = stmts.into_inner();
        let stmt = stmts.pop()?;
        if !stmts.is_empty() {
            return None;
        }
        let Statement::Query(q) = stmt else {
            return None;
        };
        if q.with.is_some() || q.order_by.is_some() || q.limit.is_some() || q.offset.is_some() || q.fetch.is_some() {
            return None;
        }
        let SetExpr::Select(sel) = *q.body else {
            return None;
        };
        if !sel.from.is_empty() || sel.selection.is_some() || sel.having.is_some() || sel.projection.len() != 1 {
            return None;
        }
        let SelectItem::UnnamedExpr(ast_expr) = sel.projection.first()? else {
            return None;
        };
        self.lower_ast_expr(ast_expr)
    }

    fn lower_ast_expr(&mut self, expr: &Expr) -> Option<RegExpr> {
        match expr {
            Expr::Nested(inner) => self.lower_ast_expr(inner),
            Expr::Value(val) => match val {
                SqlValue::Null => Some(RegExpr::Const(RegVal::Null)),
                SqlValue::Boolean(b) => Some(RegExpr::Const(RegVal::Bool(*b))),
                SqlValue::Number(num, false) => {
                    if let Ok(i) = num.parse::<i64>() {
                        Some(RegExpr::Const(RegVal::Int(i)))
                    } else if let Ok(f) = num.parse::<f64>() {
                        Some(RegExpr::Const(RegVal::Float(f)))
                    } else {
                        None
                    }
                }
                SqlValue::Placeholder(ph) => {
                    let rest = ph.strip_prefix('$')?;
                    if let Ok(idx1) = rest.parse::<usize>() {
                        if idx1 == 0 {
                            return None;
                        }
                        Some(RegExpr::Param(idx1 - 1))
                    } else {
                        let slot = self.intern_var(rest, false, false)?;
                        Some(RegExpr::Slot(slot))
                    }
                }
                _ => None,
            },
            Expr::Identifier(ident) => {
                let exact = ident.quote_style == Some('"');
                let slot = self.intern_var(&ident.value, exact, false)?;
                Some(RegExpr::Slot(slot))
            }
            Expr::UnaryOp { op, expr: inner } => match op {
                SqlUnaryOp::Minus => {
                    if let Expr::Value(vs) = inner.as_ref() {
                        if let SqlValue::Number(num, false) = vs {
                            if let Ok(i) = format!("-{num}").parse::<i64>() {
                                return Some(RegExpr::Const(RegVal::Int(i)));
                            }
                        }
                    }
                    Some(RegExpr::Neg(Box::new(self.lower_ast_expr(inner)?)))
                }
                SqlUnaryOp::Plus => self.lower_ast_expr(inner),
                SqlUnaryOp::Not => Some(RegExpr::Not(Box::new(self.lower_ast_expr(inner)?))),
                _ => None,
            },
            Expr::IsNull(inner) => Some(RegExpr::IsNull {
                expr: Box::new(self.lower_ast_expr(inner)?),
                negated: false,
            }),
            Expr::IsNotNull(inner) => Some(RegExpr::IsNull {
                expr: Box::new(self.lower_ast_expr(inner)?),
                negated: true,
            }),
            Expr::BinaryOp { left, op, right } => {
                let reg_op = match op {
                    SqlBinaryOp::Plus => RegBinOp::Add,
                    SqlBinaryOp::Minus => RegBinOp::Sub,
                    SqlBinaryOp::Multiply => RegBinOp::Mul,
                    SqlBinaryOp::Divide => RegBinOp::Div,
                    SqlBinaryOp::Modulo => RegBinOp::Mod,
                    SqlBinaryOp::Eq => RegBinOp::Eq,
                    SqlBinaryOp::NotEq => RegBinOp::NotEq,
                    SqlBinaryOp::Lt => RegBinOp::Lt,
                    SqlBinaryOp::LtEq => RegBinOp::LtEq,
                    SqlBinaryOp::Gt => RegBinOp::Gt,
                    SqlBinaryOp::GtEq => RegBinOp::GtEq,
                    SqlBinaryOp::And => RegBinOp::And,
                    SqlBinaryOp::Or => RegBinOp::Or,
                    _ => return None,
                };
                Some(RegExpr::Binary {
                    left: Box::new(self.lower_ast_expr(left)?),
                    op: reg_op,
                    right: Box::new(self.lower_ast_expr(right)?),
                })
            }
            _ => None,
        }
    }

    fn compile_stmts(&mut self, stmts: &[ProceduralStatement]) -> Option<Vec<RegStmt>> {
        let mut out = Vec::with_capacity(stmts.len());
        for s in stmts {
            match s {
                ProceduralStatement::Assignment { target, value } => {
                    let slot = self.intern_var(target, false, true)?;
                    let expr = self.compile_pl_expr(value)?;
                    let specialized = match &expr {
                        RegExpr::Binary {
                            left,
                            op: RegBinOp::Add,
                            right,
                        } => match (left.as_ref(), right.as_ref()) {
                            (RegExpr::Slot(lhs), RegExpr::Const(RegVal::Int(c))) if *lhs == slot => {
                                Some(RegStmt::AddAssignConst { slot, delta: *c })
                            }
                            (RegExpr::Const(RegVal::Int(c)), RegExpr::Slot(rhs)) if *rhs == slot => {
                                Some(RegStmt::AddAssignConst { slot, delta: *c })
                            }
                            (RegExpr::Slot(lhs), RegExpr::Slot(rhs)) if *lhs == slot => Some(RegStmt::AddAssignSlot {
                                dst: slot,
                                src: *rhs,
                                sign: 1,
                            }),
                            _ => None,
                        },
                        RegExpr::Binary {
                            left,
                            op: RegBinOp::Sub,
                            right,
                        } => match (left.as_ref(), right.as_ref()) {
                            (RegExpr::Slot(lhs), RegExpr::Const(RegVal::Int(c))) if *lhs == slot => {
                                c.checked_neg().map(|neg| RegStmt::AddAssignConst { slot, delta: neg })
                            }
                            (RegExpr::Slot(lhs), RegExpr::Slot(rhs)) if *lhs == slot => Some(RegStmt::AddAssignSlot {
                                dst: slot,
                                src: *rhs,
                                sign: -1,
                            }),
                            _ => None,
                        },
                        _ => None,
                    };
                    out.push(specialized.unwrap_or(RegStmt::Assign { slot, expr }));
                }
                ProceduralStatement::If {
                    condition,
                    then_block,
                    elsif_branches,
                    else_block,
                } => {
                    let cond = self.compile_pl_expr(condition)?;
                    let tb = self.compile_stmts(then_block)?;
                    let mut eb_list = Vec::with_capacity(elsif_branches.len());
                    for (ec, es) in elsif_branches {
                        eb_list.push((self.compile_pl_expr(ec)?, self.compile_stmts(es)?));
                    }
                    let elb = match else_block {
                        Some(stmts) => self.compile_stmts(stmts)?,
                        None => Vec::new(),
                    };
                    out.push(RegStmt::If {
                        condition: cond,
                        then_body: tb,
                        elsif_branches: eb_list,
                        else_body: elb,
                    });
                }
                ProceduralStatement::Exit { label, when_condition } => {
                    let wc = match when_condition {
                        Some(e) => Some(self.compile_pl_expr(e)?),
                        None => None,
                    };
                    out.push(RegStmt::Exit {
                        label: label.clone(),
                        when_cond: wc,
                    });
                }
                ProceduralStatement::Continue { label, when_condition } => {
                    let wc = match when_condition {
                        Some(e) => Some(self.compile_pl_expr(e)?),
                        None => None,
                    };
                    out.push(RegStmt::Continue {
                        label: label.clone(),
                        when_cond: wc,
                    });
                }
                ProceduralStatement::Null => out.push(RegStmt::Null),
                _ => return None,
            }
        }
        Some(out)
    }
}

fn compile_or_lookup_while(condition: &PlExpr, body: &[ProceduralStatement]) -> Option<Arc<CompiledScalarLoop>> {
    let mut hasher = DefaultHasher::new();
    0x5748_494C_455F_564Du64.hash(&mut hasher);
    condition.text.hash(&mut hasher);
    body.len().hash(&mut hasher);
    for s in body {
        hash_stmt_tree(s, &mut hasher);
    }
    let key = hasher.finish();
    let cache = loop_cache();
    if let Some(entry) = cache.get(&key) {
        return entry.value().clone();
    }
    let mut compiler = LoopCompiler { vars: Vec::new() };
    let compiled = (|| {
        let cond = compiler.compile_pl_expr(condition)?;
        let stmts = compiler.compile_stmts(body)?;
        Some(Arc::new(CompiledScalarLoop {
            vars: compiler.vars,
            condition: Some(cond),
            body: stmts,
        }))
    })();
    if cache.len() >= MAX_CACHED_LOOP_PROGRAMS {
        cache.clear();
    }
    cache.insert(key, compiled.clone());
    compiled
}

fn compile_or_lookup_for_body(var_name: &str, body: &[ProceduralStatement]) -> Option<Arc<CompiledScalarLoop>> {
    let mut hasher = DefaultHasher::new();
    0x464F_525F_564D_3031u64.hash(&mut hasher);
    var_name.hash(&mut hasher);
    body.len().hash(&mut hasher);
    for s in body {
        hash_stmt_tree(s, &mut hasher);
    }
    let key = hasher.finish();
    let cache = loop_cache();
    if let Some(entry) = cache.get(&key) {
        return entry.value().clone();
    }
    let mut compiler = LoopCompiler { vars: Vec::new() };
    let compiled = (|| {
        // Slot 0 is always the FOR loop variable.
        let loop_slot = compiler.intern_var(var_name, false, true)?;
        if loop_slot != 0 {
            return None;
        }
        let stmts = compiler.compile_stmts(body)?;
        Some(Arc::new(CompiledScalarLoop {
            vars: compiler.vars,
            condition: None,
            body: stmts,
        }))
    })();
    if cache.len() >= MAX_CACHED_LOOP_PROGRAMS {
        cache.clear();
    }
    cache.insert(key, compiled.clone());
    compiled
}

#[inline]
fn eval_reg_expr(expr: &RegExpr, slots: &[RegVal], params: &[RegVal]) -> Result<RegVal> {
    match expr {
        RegExpr::Const(v) => Ok(*v),
        RegExpr::Slot(idx) => Ok(slots.get(*idx).copied().unwrap_or(RegVal::Null)),
        RegExpr::Param(idx) => Ok(params.get(*idx).copied().unwrap_or(RegVal::Null)),
        RegExpr::Neg(inner) => match eval_reg_expr(inner, slots, params)? {
            RegVal::Null => Ok(RegVal::Null),
            RegVal::Int(n) => n
                .checked_neg()
                .map(RegVal::Int)
                .ok_or_else(|| Error::sql_state("22003", "bigint out of range")),
            RegVal::Float(f) => Ok(RegVal::Float(-f)),
            RegVal::Bool(_) => Err(Error::sql_state("42883", "operator does not exist: - boolean")),
        },
        RegExpr::Not(inner) => match eval_reg_expr(inner, slots, params)? {
            RegVal::Null => Ok(RegVal::Null),
            RegVal::Bool(b) => Ok(RegVal::Bool(!b)),
            _ => Err(Error::sql_state("42804", "argument of NOT must be type boolean")),
        },
        RegExpr::IsNull { expr: inner, negated } => {
            let is_null = matches!(eval_reg_expr(inner, slots, params)?, RegVal::Null);
            Ok(RegVal::Bool(if *negated { !is_null } else { is_null }))
        }
        RegExpr::Binary { left, op, right } => {
            if matches!(op, RegBinOp::And) {
                let lv = eval_reg_expr(left, slots, params)?;
                if lv == RegVal::Bool(false) {
                    return Ok(RegVal::Bool(false));
                }
                let rv = eval_reg_expr(right, slots, params)?;
                return match (lv, rv) {
                    (_, RegVal::Bool(false)) => Ok(RegVal::Bool(false)),
                    (RegVal::Bool(true), RegVal::Bool(true)) => Ok(RegVal::Bool(true)),
                    (RegVal::Bool(_) | RegVal::Null, RegVal::Bool(_) | RegVal::Null) => Ok(RegVal::Null),
                    _ => Err(Error::sql_state("42804", "argument of AND must be type boolean")),
                };
            }
            if matches!(op, RegBinOp::Or) {
                let lv = eval_reg_expr(left, slots, params)?;
                if lv == RegVal::Bool(true) {
                    return Ok(RegVal::Bool(true));
                }
                let rv = eval_reg_expr(right, slots, params)?;
                return match (lv, rv) {
                    (_, RegVal::Bool(true)) => Ok(RegVal::Bool(true)),
                    (RegVal::Bool(false), RegVal::Bool(false)) => Ok(RegVal::Bool(false)),
                    (RegVal::Bool(_) | RegVal::Null, RegVal::Bool(_) | RegVal::Null) => Ok(RegVal::Null),
                    _ => Err(Error::sql_state("42804", "argument of OR must be type boolean")),
                };
            }
            let lv = eval_reg_expr(left, slots, params)?;
            let rv = eval_reg_expr(right, slots, params)?;
            if matches!(lv, RegVal::Null) || matches!(rv, RegVal::Null) {
                return Ok(RegVal::Null);
            }
            match (lv, rv) {
                (RegVal::Int(a), RegVal::Int(b)) => match op {
                    RegBinOp::Add => a
                        .checked_add(b)
                        .map(RegVal::Int)
                        .ok_or_else(|| Error::sql_state("22003", "bigint out of range")),
                    RegBinOp::Sub => a
                        .checked_sub(b)
                        .map(RegVal::Int)
                        .ok_or_else(|| Error::sql_state("22003", "bigint out of range")),
                    RegBinOp::Mul => a
                        .checked_mul(b)
                        .map(RegVal::Int)
                        .ok_or_else(|| Error::sql_state("22003", "bigint out of range")),
                    RegBinOp::Div => {
                        if b == 0 {
                            return Err(Error::sql_state("22012", "division by zero"));
                        }
                        a.checked_div(b)
                            .map(RegVal::Int)
                            .ok_or_else(|| Error::sql_state("22003", "bigint out of range"))
                    }
                    RegBinOp::Mod => {
                        if b == 0 {
                            return Err(Error::sql_state("22012", "division by zero"));
                        }
                        a.checked_rem(b)
                            .map(RegVal::Int)
                            .ok_or_else(|| Error::sql_state("22003", "bigint out of range"))
                    }
                    RegBinOp::Eq => Ok(RegVal::Bool(a == b)),
                    RegBinOp::NotEq => Ok(RegVal::Bool(a != b)),
                    RegBinOp::Lt => Ok(RegVal::Bool(a < b)),
                    RegBinOp::LtEq => Ok(RegVal::Bool(a <= b)),
                    RegBinOp::Gt => Ok(RegVal::Bool(a > b)),
                    RegBinOp::GtEq => Ok(RegVal::Bool(a >= b)),
                    RegBinOp::And | RegBinOp::Or => Ok(RegVal::Null),
                },
                (RegVal::Float(a), RegVal::Float(b)) => eval_float_bin(a, b, *op),
                (RegVal::Int(a), RegVal::Float(b)) => eval_float_bin(a as f64, b, *op),
                (RegVal::Float(a), RegVal::Int(b)) => eval_float_bin(a, b as f64, *op),
                (RegVal::Bool(a), RegVal::Bool(b)) => match op {
                    RegBinOp::Eq => Ok(RegVal::Bool(a == b)),
                    RegBinOp::NotEq => Ok(RegVal::Bool(a != b)),
                    RegBinOp::Lt => Ok(RegVal::Bool(!a && b)),
                    RegBinOp::LtEq => Ok(RegVal::Bool(!a || b)),
                    RegBinOp::Gt => Ok(RegVal::Bool(a && !b)),
                    RegBinOp::GtEq => Ok(RegVal::Bool(a || !b)),
                    _ => Err(Error::sql_state("42883", "unsupported boolean operator")),
                },
                _ => Err(Error::sql_state("42883", "incompatible operand types")),
            }
        }
    }
}

#[inline]
fn cmp_pg_f64(a: f64, b: f64) -> std::cmp::Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal),
    }
}

#[inline]
fn eval_float_bin(a: f64, b: f64, op: RegBinOp) -> Result<RegVal> {
    match op {
        RegBinOp::Add => Ok(RegVal::Float(a + b)),
        RegBinOp::Sub => Ok(RegVal::Float(a - b)),
        RegBinOp::Mul => Ok(RegVal::Float(a * b)),
        RegBinOp::Div => {
            if b == 0.0 {
                return Err(Error::sql_state("22012", "division by zero"));
            }
            Ok(RegVal::Float(a / b))
        }
        RegBinOp::Mod => Err(Error::sql_state("42883", "Modulo requires integer operands")),
        RegBinOp::Eq => Ok(RegVal::Bool(cmp_pg_f64(a, b) == std::cmp::Ordering::Equal)),
        RegBinOp::NotEq => Ok(RegVal::Bool(cmp_pg_f64(a, b) != std::cmp::Ordering::Equal)),
        RegBinOp::Lt => Ok(RegVal::Bool(cmp_pg_f64(a, b) == std::cmp::Ordering::Less)),
        RegBinOp::LtEq => Ok(RegVal::Bool(cmp_pg_f64(a, b) != std::cmp::Ordering::Greater)),
        RegBinOp::Gt => Ok(RegVal::Bool(cmp_pg_f64(a, b) == std::cmp::Ordering::Greater)),
        RegBinOp::GtEq => Ok(RegVal::Bool(cmp_pg_f64(a, b) != std::cmp::Ordering::Less)),
        RegBinOp::And | RegBinOp::Or => Ok(RegVal::Null),
    }
}

#[inline]
fn eval_reg_cond(expr: &RegExpr, slots: &[RegVal], params: &[RegVal], what: &str) -> Result<bool> {
    match eval_reg_expr(expr, slots, params)? {
        RegVal::Bool(b) => Ok(b),
        RegVal::Null => Ok(false),
        _ => Err(Error::query_execution(format!("{what} condition must be boolean"))),
    }
}

enum StepFlow {
    Normal,
    Exit(Option<String>),
    Continue(Option<String>),
}

struct BoundSlot {
    declared_name: String,
    slot_type: SlotType,
    not_null: bool,
    assigned: bool,
}

#[inline]
fn exec_reg_stmts(stmts: &[RegStmt], slots: &mut [RegVal], meta: &[BoundSlot], params: &[RegVal]) -> Result<StepFlow> {
    crate::stack_guard::check()?;
    for stmt in stmts {
        match stmt {
            RegStmt::AddAssignConst { slot, delta } => {
                let cur = slots.get(*slot).copied().unwrap_or(RegVal::Null);
                let next = match cur {
                    RegVal::Int(a) => a
                        .checked_add(*delta)
                        .map(RegVal::Int)
                        .ok_or_else(|| Error::sql_state("22003", "bigint out of range"))?,
                    RegVal::Float(a) => RegVal::Float(a + (*delta as f64)),
                    RegVal::Null => RegVal::Null,
                    RegVal::Bool(_) => return Err(Error::sql_state("42883", "cannot add to boolean")),
                };
                if let (Some(m), Some(dst_slot)) = (meta.get(*slot), slots.get_mut(*slot)) {
                    *dst_slot = m.slot_type.coerce_assign(next, &m.declared_name, m.not_null)?;
                }
            }
            RegStmt::AddAssignSlot { dst, src, sign } => {
                let lv = slots.get(*dst).copied().unwrap_or(RegVal::Null);
                let rv = slots.get(*src).copied().unwrap_or(RegVal::Null);
                let next = match (lv, rv) {
                    (RegVal::Null, _) | (_, RegVal::Null) => RegVal::Null,
                    (RegVal::Int(a), RegVal::Int(b)) => {
                        let res = if *sign >= 0 { a.checked_add(b) } else { a.checked_sub(b) };
                        RegVal::Int(res.ok_or_else(|| Error::sql_state("22003", "bigint out of range"))?)
                    }
                    (RegVal::Float(a), RegVal::Float(b)) => RegVal::Float(a + (*sign as f64) * b),
                    (RegVal::Float(a), RegVal::Int(b)) => RegVal::Float(a + (*sign as f64) * (b as f64)),
                    (RegVal::Int(a), RegVal::Float(b)) => RegVal::Float((a as f64) + (*sign as f64) * b),
                    _ => return Err(Error::sql_state("42883", "incompatible arithmetic types")),
                };
                if let (Some(m), Some(dst_slot)) = (meta.get(*dst), slots.get_mut(*dst)) {
                    *dst_slot = m.slot_type.coerce_assign(next, &m.declared_name, m.not_null)?;
                }
            }
            RegStmt::Assign { slot, expr } => {
                let raw = eval_reg_expr(expr, slots, params)?;
                if let (Some(m), Some(dst_slot)) = (meta.get(*slot), slots.get_mut(*slot)) {
                    *dst_slot = m.slot_type.coerce_assign(raw, &m.declared_name, m.not_null)?;
                }
            }
            RegStmt::If {
                condition,
                then_body,
                elsif_branches,
                else_body,
            } => {
                if eval_reg_cond(condition, slots, params, "IF")? {
                    let flow = exec_reg_stmts(then_body, slots, meta, params)?;
                    if !matches!(flow, StepFlow::Normal) {
                        return Ok(flow);
                    }
                } else {
                    let mut matched = false;
                    for (ec, eb) in elsif_branches {
                        if eval_reg_cond(ec, slots, params, "ELSIF")? {
                            matched = true;
                            let flow = exec_reg_stmts(eb, slots, meta, params)?;
                            if !matches!(flow, StepFlow::Normal) {
                                return Ok(flow);
                            }
                            break;
                        }
                    }
                    if !matched && !else_body.is_empty() {
                        let flow = exec_reg_stmts(else_body, slots, meta, params)?;
                        if !matches!(flow, StepFlow::Normal) {
                            return Ok(flow);
                        }
                    }
                }
            }
            RegStmt::Exit { label, when_cond } => {
                let fire = match when_cond {
                    Some(c) => eval_reg_cond(c, slots, params, "EXIT WHEN")?,
                    None => true,
                };
                if fire {
                    return Ok(StepFlow::Exit(label.clone()));
                }
            }
            RegStmt::Continue { label, when_cond } => {
                let fire = match when_cond {
                    Some(c) => eval_reg_cond(c, slots, params, "CONTINUE WHEN")?,
                    None => true,
                };
                if fire {
                    return Ok(StepFlow::Continue(label.clone()));
                }
            }
            RegStmt::Null => {}
        }
    }
    Ok(StepFlow::Normal)
}

fn bind_slots_from_scope(
    prog: &CompiledScalarLoop,
    ctx: &ExecutionContext<'_>,
) -> Option<(Vec<RegVal>, Vec<BoundSlot>, Vec<RegVal>)> {
    if scope_has_any_aliases(&ctx.scope) {
        return None;
    }
    let mut slots = Vec::with_capacity(prog.vars.len());
    let mut meta = Vec::with_capacity(prog.vars.len());
    for sym in &prog.vars {
        let (declared_name, var) = ctx.scope.find(&sym.name, sym.exact)?;
        if sym.assigned && var.is_constant {
            return None;
        }
        // If mixed quoted/unquoted references (`"x"` and `x`) resolved to the
        // same underlying variable, fall back to the interpreter rather than
        // splitting one variable across two register slots.
        if meta.iter().any(|m: &BoundSlot| m.declared_name == declared_name) {
            return None;
        }
        let st = SlotType::from_data_type_or_value(var.data_type.as_ref(), &var.value)?;
        let reg_val = st.decode_value(&var.value)?;
        slots.push(reg_val);
        meta.push(BoundSlot {
            declared_name: declared_name.to_string(),
            slot_type: st,
            not_null: var.not_null,
            assigned: sym.assigned,
        });
    }

    let mut params = Vec::with_capacity(ctx.positional_params.len());
    for p in &ctx.positional_params {
        let rv = match p {
            Value::Null => RegVal::Null,
            Value::Int2(n) => RegVal::Int(i64::from(*n)),
            Value::Int4(n) => RegVal::Int(i64::from(*n)),
            Value::Int8(n) => RegVal::Int(*n),
            Value::Float4(f) => RegVal::Float(f64::from(*f)),
            Value::Float8(f) => RegVal::Float(*f),
            Value::Boolean(b) => RegVal::Bool(*b),
            _ => return None,
        };
        params.push(rv);
    }

    Some((slots, meta, params))
}

fn flush_slots_to_scope(slots: &[RegVal], meta: &[BoundSlot], scope: &mut VariableScope) -> Result<()> {
    for (idx, m) in meta.iter().enumerate() {
        if !m.assigned {
            continue;
        }
        if let Some(&rv) = slots.get(idx) {
            if let Some(val) = m.slot_type.to_value(rv) {
                scope.set(&m.declared_name, val)?;
            }
        }
    }
    Ok(())
}

#[inline]
fn label_matches(requested: Option<&str>, loop_label: Option<&str>) -> bool {
    match requested {
        None => true,
        Some(r) => loop_label.is_some_and(|l| l.eq_ignore_ascii_case(r)),
    }
}

#[inline]
fn vm_tick(ctx: &ExecutionContext<'_>, iterations: &mut u64) -> Result<()> {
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
    if (*iterations & 255) == 1 {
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
                    "canceling statement due to statement timeout ({ms} ms) in a routine loop"
                )));
            }
        }
    }
    Ok(())
}

/// Try to execute a `WHILE` loop via the register-slot VM.
/// Returns `Some(Ok(()))` or `Some(Err(e))` when handled, or `None` to fall back.
pub(super) fn try_exec_while_vm(
    label: Option<&str>,
    condition: &PlExpr,
    body: &[ProceduralStatement],
    ctx: &mut ExecutionContext<'_>,
    has_records_or_handlers: bool,
) -> Option<Result<()>> {
    if has_records_or_handlers {
        return None;
    }
    let prog = compile_or_lookup_while(condition, body)?;
    let cond = prog.condition.as_ref()?;
    let (mut slots, meta, params) = bind_slots_from_scope(&prog, ctx)?;

    let mut iterations = 0u64;
    let run_res: Result<()> = (|| {
        while eval_reg_cond(cond, &slots, &params, "WHILE")? {
            vm_tick(ctx, &mut iterations)?;
            match exec_reg_stmts(&prog.body, &mut slots, &meta, &params)? {
                StepFlow::Normal => {}
                StepFlow::Exit(req) => {
                    if !label_matches(req.as_deref(), label) {
                        ctx.exit_requested = true;
                        ctx.exit_label = req;
                    }
                    break;
                }
                StepFlow::Continue(req) => {
                    if !label_matches(req.as_deref(), label) {
                        ctx.continue_requested = true;
                        ctx.continue_label = req;
                        break;
                    }
                }
            }
        }
        Ok(())
    })();

    let flush_res = flush_slots_to_scope(&slots, &meta, &mut ctx.scope);
    Some(run_res.and(flush_res))
}

/// Try to execute a `FOR var IN first..last [BY step]` loop body via the register-slot VM
/// once `ctx.scope` already has the loop's inner scope with `variable` declared.
pub(super) fn try_exec_for_numeric_vm(
    label: Option<&str>,
    variable: &str,
    first: i64,
    last: i64,
    step: i64,
    reverse: bool,
    body: &[ProceduralStatement],
    ctx: &mut ExecutionContext<'_>,
    has_records_or_handlers: bool,
) -> Option<Result<()>> {
    if has_records_or_handlers || step <= 0 {
        return None;
    }
    let prog = compile_or_lookup_for_body(variable, body)?;
    let (mut slots, meta, params) = bind_slots_from_scope(&prog, ctx)?;
    let loop_meta = meta.first()?;

    let mut cur = first;
    let mut iterations = 0u64;
    let run_res: Result<()> = (|| {
        loop {
            let in_bounds = if reverse { cur >= last } else { cur <= last };
            if !in_bounds {
                break;
            }
            if let Some(s0) = slots.first_mut() {
                *s0 = loop_meta.slot_type.coerce_assign(
                    RegVal::Int(cur),
                    &loop_meta.declared_name,
                    loop_meta.not_null,
                )?;
            }
            vm_tick(ctx, &mut iterations)?;
            match exec_reg_stmts(&prog.body, &mut slots, &meta, &params)? {
                StepFlow::Normal => {}
                StepFlow::Exit(req) => {
                    if !label_matches(req.as_deref(), label) {
                        ctx.exit_requested = true;
                        ctx.exit_label = req;
                    }
                    break;
                }
                StepFlow::Continue(req) => {
                    if !label_matches(req.as_deref(), label) {
                        ctx.continue_requested = true;
                        ctx.continue_label = req;
                        break;
                    }
                }
            }
            let next = if reverse {
                cur.checked_sub(step)
            } else {
                cur.checked_add(step)
            };
            let Some(next) = next else {
                break;
            };
            cur = next;
        }
        Ok(())
    })();

    let flush_res = flush_slots_to_scope(&slots, &meta, &mut ctx.scope);
    Some(run_res.and(flush_res))
}
