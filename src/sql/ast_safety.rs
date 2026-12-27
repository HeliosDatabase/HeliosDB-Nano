#![forbid(unsafe_code)]

//! Iterative stack-safe AST helpers for `sqlparser::ast::{Statement, Query, SetExpr}`.
//!
//! `sqlparser`'s derived `Drop`, `Clone`, `Display`, and `Visit` recurse through
//! `Box<SetExpr>` / `Box<Query>` / `Box<Statement>`. For deep left-skewed
//! `SetExpr::SetOperation` chains (up to and beyond `MAX_UNBALANCED_SET_OP_DEPTH`),
//! those derived recursive passes can overflow `2 MiB` test stacks or `16 MiB`
//! server worker stacks. Every helper here operates with explicit heap work stacks
//! (`O(1)` call stack depth over `SetOperation` / `Query` spines).

use crate::{Error, Result};
use sqlparser::ast::{
    self, Cte, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, JoinConstraint,
    JoinOperator, OrderBy, PivotValueSource, Query, Select, SelectItem, SetExpr, SetOperator,
    SetQuantifier, Statement, Subscript, TableFactor, TableWithJoins, Visit, Visitor, WindowType,
    With,
};
use std::fmt::Write as _;
use std::ops::{ControlFlow, Deref, DerefMut};

/// Maximum unbalanced set-operation nesting depth (`INTERSECT` / `EXCEPT` /
/// alternating `UNION` boundaries) accepted by the planner.
pub(crate) const MAX_UNBALANCED_SET_OP_DEPTH: usize = 4096;

/// Heap-allocated `Statement` wrapper whose `Drop` and `Clone` run iteratively
/// over `SetExpr` / `Query` / `Statement` spines.
#[derive(Debug, PartialEq, Eq)]
pub struct SafeStatement(Option<Statement>);

impl SafeStatement {
    #[inline]
    pub fn new(stmt: Statement) -> Self {
        Self(Some(stmt))
    }

    #[inline]
    pub fn into_inner(mut self) -> Statement {
        self.0
            .take()
            .unwrap_or(Statement::Commit { chain: false })
    }
}

impl From<Statement> for SafeStatement {
    #[inline]
    fn from(stmt: Statement) -> Self {
        Self::new(stmt)
    }
}

impl Deref for SafeStatement {
    type Target = Statement;

    #[inline]
    fn deref(&self) -> &Self::Target {
        let Some(stmt) = self.0.as_ref() else {
            unreachable!("SafeStatement inner statement missing")
        };
        stmt
    }
}

impl DerefMut for SafeStatement {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        let Some(stmt) = self.0.as_mut() else {
            unreachable!("SafeStatement inner statement missing")
        };
        stmt
    }
}

impl Clone for SafeStatement {
    fn clone(&self) -> Self {
        Self::new(clone_statement_iterative(self))
    }
}

impl Drop for SafeStatement {
    fn drop(&mut self) {
        if let Some(stmt) = self.0.take() {
            drop_statement_iterative(stmt);
        }
    }
}

/// Drop guard for an optional `Box<Query>` on pre-`set_expr_to_plan` error paths.
pub(crate) struct QueryDropGuard(pub Option<Box<Query>>);

impl Drop for QueryDropGuard {
    fn drop(&mut self) {
        if let Some(q) = self.0.take() {
            drop_query_iterative(*q);
        }
    }
}

/// Drop guard for an optional `Box<SetExpr>` on pre-`set_expr_to_plan` error paths.
pub(crate) struct SetExprDropGuard(pub Option<Box<SetExpr>>);

impl Drop for SetExprDropGuard {
    fn drop(&mut self) {
        if let Some(expr) = self.0.take() {
            drop_set_expr_iterative(*expr);
        }
    }
}

struct DrainQueues {
    stmts: Vec<Statement>,
    queries: Vec<Query>,
    set_exprs: Vec<SetExpr>,
    factors: Vec<TableFactor>,
    exprs: Vec<Expr>,
}

impl DrainQueues {
    fn new() -> Self {
        Self {
            stmts: Vec::new(),
            queries: Vec::new(),
            set_exprs: Vec::new(),
            factors: Vec::new(),
            exprs: Vec::new(),
        }
    }

    fn push_twj(&mut self, twj: TableWithJoins) {
        self.factors.push(twj.relation);
        for join in twj.joins {
            self.factors.push(join.relation);
            match join.join_operator {
                JoinOperator::Inner(c)
                | JoinOperator::LeftOuter(c)
                | JoinOperator::RightOuter(c)
                | JoinOperator::FullOuter(c)
                | JoinOperator::Semi(c)
                | JoinOperator::LeftSemi(c)
                | JoinOperator::RightSemi(c)
                | JoinOperator::Anti(c)
                | JoinOperator::LeftAnti(c)
                | JoinOperator::RightAnti(c) => {
                    if let JoinConstraint::On(e) = c {
                        self.exprs.push(e);
                    }
                }
                JoinOperator::AsOf {
                    match_condition,
                    constraint,
                } => {
                    self.exprs.push(match_condition);
                    if let JoinConstraint::On(e) = constraint {
                        self.exprs.push(e);
                    }
                }
                JoinOperator::CrossJoin | JoinOperator::CrossApply | JoinOperator::OuterApply => {}
            }
        }
    }

    fn push_select_items(&mut self, items: Vec<SelectItem>) {
        for item in items {
            match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                    self.exprs.push(e);
                }
                SelectItem::QualifiedWildcard(_, _) | SelectItem::Wildcard(_) => {}
            }
        }
    }

    fn push_fn_args(&mut self, args: FunctionArguments) {
        if let FunctionArguments::List(list) = args {
            for arg in list.args {
                match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(e),
                        ..
                    }
                    | FunctionArg::ExprNamed {
                        arg: FunctionArgExpr::Expr(e),
                        ..
                    } => self.exprs.push(e),
                    _ => {}
                }
            }
        }
    }

    fn drain_all(&mut self) {
        loop {
            if let Some(stmt) = self.stmts.pop() {
                match stmt {
                    Statement::Query(q) => self.queries.push(*q),
                    Statement::Explain { statement, .. }
                    | Statement::Prepare { statement, .. } => self.stmts.push(*statement),
                    Statement::CreateView { query, .. }
                    | Statement::AlterView { query, .. }
                    | Statement::Unload { query, .. } => self.queries.push(*query),
                    Statement::Directory { source, .. } => self.queries.push(*source),
                    Statement::Cache { query: Some(q), .. } => self.queries.push(*q),
                    Statement::CreateTable(mut ct) => {
                        if let Some(q) = ct.query.take() {
                            self.queries.push(*q);
                        }
                    }
                    Statement::Insert(mut ins) => {
                        if let Some(q) = ins.source.take() {
                            self.queries.push(*q);
                        }
                        if let Some(ret) = ins.returning.take() {
                            self.push_select_items(ret);
                        }
                        if let Some(parts) = ins.partitioned.take() {
                            self.exprs.extend(parts);
                        }
                    }
                    Statement::Update {
                        table,
                        assignments,
                        from,
                        selection,
                        returning,
                        ..
                    } => {
                        self.push_twj(table);
                        if let Some(f) = from {
                            self.push_twj(f);
                        }
                        for a in assignments {
                            self.exprs.push(a.value);
                        }
                        if let Some(s) = selection {
                            self.exprs.push(s);
                        }
                        if let Some(ret) = returning {
                            self.push_select_items(ret);
                        }
                    }
                    Statement::Delete(mut del) => {
                        match del.from {
                            ast::FromTable::WithFromKeyword(twjs)
                            | ast::FromTable::WithoutKeyword(twjs) => {
                                for twj in twjs {
                                    self.push_twj(twj);
                                }
                            }
                        }
                        if let Some(using) = del.using.take() {
                            for twj in using {
                                self.push_twj(twj);
                            }
                        }
                        if let Some(s) = del.selection.take() {
                            self.exprs.push(s);
                        }
                        if let Some(ret) = del.returning.take() {
                            self.push_select_items(ret);
                        }
                        if let Some(lim) = del.limit.take() {
                            self.exprs.push(lim);
                        }
                    }
                    Statement::Merge {
                        table, source, on, ..
                    } => {
                        self.factors.push(table);
                        self.factors.push(source);
                        self.exprs.push(*on);
                    }
                    _ => {}
                }
                continue;
            }
            if let Some(query) = self.queries.pop() {
                if let Some(with) = query.with {
                    for cte in with.cte_tables {
                        self.queries.push(*cte.query);
                    }
                }
                self.set_exprs.push(*query.body);
                if let Some(ob) = query.order_by {
                    for obe in ob.exprs {
                        self.exprs.push(obe.expr);
                    }
                }
                if let Some(lim) = query.limit {
                    self.exprs.push(lim);
                }
                self.exprs.extend(query.limit_by);
                if let Some(off) = query.offset {
                    self.exprs.push(off.value);
                }
                if let Some(fetch) = query.fetch {
                    if let Some(q) = fetch.quantity {
                        self.exprs.push(q);
                    }
                }
                continue;
            }
            if let Some(set_expr) = self.set_exprs.pop() {
                match set_expr {
                    SetExpr::SetOperation { left, right, .. } => {
                        self.set_exprs.push(*right);
                        self.set_exprs.push(*left);
                    }
                    SetExpr::Query(q) => self.queries.push(*q),
                    SetExpr::Select(sel) => {
                        let sel = *sel;
                        self.push_select_items(sel.projection);
                        for twj in sel.from {
                            self.push_twj(twj);
                        }
                        for lv in sel.lateral_views {
                            self.exprs.push(lv.lateral_view);
                        }
                        if let Some(p) = sel.prewhere {
                            self.exprs.push(p);
                        }
                        if let Some(s) = sel.selection {
                            self.exprs.push(s);
                        }
                        if let GroupByExpr::Expressions(exprs, _) = sel.group_by {
                            self.exprs.extend(exprs);
                        }
                        self.exprs.extend(sel.cluster_by);
                        self.exprs.extend(sel.distribute_by);
                        self.exprs.extend(sel.sort_by);
                        if let Some(h) = sel.having {
                            self.exprs.push(h);
                        }
                        if let Some(q) = sel.qualify {
                            self.exprs.push(q);
                        }
                        if let Some(cb) = sel.connect_by {
                            self.exprs.push(cb.condition);
                            self.exprs.extend(cb.relationships);
                        }
                    }
                    SetExpr::Values(v) => {
                        for row in v.rows {
                            self.exprs.extend(row);
                        }
                    }
                    SetExpr::Insert(st) | SetExpr::Update(st) => {
                        self.stmts.push(st);
                    }
                    SetExpr::Table(_) => {}
                }
                continue;
            }
            if let Some(tf) = self.factors.pop() {
                match tf {
                    TableFactor::Derived { subquery, .. } => self.queries.push(*subquery),
                    TableFactor::NestedJoin {
                        table_with_joins, ..
                    } => self.push_twj(*table_with_joins),
                    TableFactor::Pivot {
                        table,
                        value_source,
                        default_on_null,
                        ..
                    } => {
                        self.factors.push(*table);
                        if let PivotValueSource::Subquery(q) = value_source {
                            self.queries.push(*q);
                        }
                        if let Some(e) = default_on_null {
                            self.exprs.push(e);
                        }
                    }
                    TableFactor::Unpivot { table, .. }
                    | TableFactor::MatchRecognize { table, .. } => {
                        self.factors.push(*table);
                    }
                    TableFactor::Table {
                        args, with_hints, ..
                    } => {
                        if let Some(targs) = args {
                            for arg in targs.args {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                                | FunctionArg::Named {
                                    arg: FunctionArgExpr::Expr(e),
                                    ..
                                }
                                | FunctionArg::ExprNamed {
                                    arg: FunctionArgExpr::Expr(e),
                                    ..
                                } = arg
                                {
                                    self.exprs.push(e);
                                }
                            }
                        }
                        self.exprs.extend(with_hints);
                    }
                    TableFactor::TableFunction { expr, .. } => self.exprs.push(expr),
                    TableFactor::UNNEST { array_exprs, .. } => {
                        self.exprs.extend(array_exprs);
                    }
                    TableFactor::Function { args, .. } => {
                        for arg in args {
                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                            | FunctionArg::Named {
                                arg: FunctionArgExpr::Expr(e),
                                ..
                            }
                            | FunctionArg::ExprNamed {
                                arg: FunctionArgExpr::Expr(e),
                                ..
                            } = arg
                            {
                                self.exprs.push(e);
                            }
                        }
                    }
                    TableFactor::JsonTable { json_expr, .. }
                    | TableFactor::OpenJsonTable { json_expr, .. } => {
                        self.exprs.push(json_expr);
                    }
                }
                continue;
            }
            if let Some(expr) = self.exprs.pop() {
                match expr {
                    Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
                        self.queries.push(*q);
                    }
                    Expr::InSubquery { expr, subquery, .. } => {
                        self.exprs.push(*expr);
                        self.queries.push(*subquery);
                    }
                    Expr::BinaryOp { left, right, .. }
                    | Expr::IsDistinctFrom(left, right)
                    | Expr::IsNotDistinctFrom(left, right)
                    | Expr::AnyOp { left, right, .. }
                    | Expr::AllOp { left, right, .. } => {
                        self.exprs.push(*right);
                        self.exprs.push(*left);
                    }
                    Expr::UnaryOp { expr, .. }
                    | Expr::Nested(expr)
                    | Expr::Cast { expr, .. }
                    | Expr::IsFalse(expr)
                    | Expr::IsNotFalse(expr)
                    | Expr::IsTrue(expr)
                    | Expr::IsNotTrue(expr)
                    | Expr::IsNull(expr)
                    | Expr::IsNotNull(expr)
                    | Expr::IsUnknown(expr)
                    | Expr::IsNotUnknown(expr)
                    | Expr::CompositeAccess { expr, .. }
                    | Expr::Collate { expr, .. }
                    | Expr::Extract { expr, .. }
                    | Expr::Ceil { expr, .. }
                    | Expr::Floor { expr, .. }
                    | Expr::Convert { expr, .. }
                    | Expr::OuterJoin(expr)
                    | Expr::Prior(expr)
                    | Expr::Named { expr, .. }
                    | Expr::JsonAccess { value: expr, .. } => self.exprs.push(*expr),
                    Expr::InList { expr, list, .. } => {
                        self.exprs.push(*expr);
                        self.exprs.extend(list);
                    }
                    Expr::InUnnest {
                        expr, array_expr, ..
                    } => {
                        self.exprs.push(*expr);
                        self.exprs.push(*array_expr);
                    }
                    Expr::Between {
                        expr, low, high, ..
                    } => {
                        self.exprs.push(*expr);
                        self.exprs.push(*low);
                        self.exprs.push(*high);
                    }
                    Expr::Like { expr, pattern, .. }
                    | Expr::ILike { expr, pattern, .. }
                    | Expr::SimilarTo { expr, pattern, .. }
                    | Expr::RLike { expr, pattern, .. }
                    | Expr::Position {
                        expr,
                        r#in: pattern,
                    } => {
                        self.exprs.push(*expr);
                        self.exprs.push(*pattern);
                    }
                    Expr::AtTimeZone {
                        timestamp,
                        time_zone,
                    } => {
                        self.exprs.push(*timestamp);
                        self.exprs.push(*time_zone);
                    }
                    Expr::Substring {
                        expr,
                        substring_from,
                        substring_for,
                        ..
                    } => {
                        self.exprs.push(*expr);
                        if let Some(e) = substring_from {
                            self.exprs.push(*e);
                        }
                        if let Some(e) = substring_for {
                            self.exprs.push(*e);
                        }
                    }
                    Expr::Trim {
                        expr,
                        trim_what,
                        trim_characters,
                        ..
                    } => {
                        self.exprs.push(*expr);
                        if let Some(e) = trim_what {
                            self.exprs.push(*e);
                        }
                        if let Some(chars) = trim_characters {
                            self.exprs.extend(chars);
                        }
                    }
                    Expr::Overlay {
                        expr,
                        overlay_what,
                        overlay_from,
                        overlay_for,
                    } => {
                        self.exprs.push(*expr);
                        self.exprs.push(*overlay_what);
                        self.exprs.push(*overlay_from);
                        if let Some(e) = overlay_for {
                            self.exprs.push(*e);
                        }
                    }
                    Expr::Case {
                        operand,
                        conditions,
                        results,
                        else_result,
                    } => {
                        if let Some(e) = operand {
                            self.exprs.push(*e);
                        }
                        self.exprs.extend(conditions);
                        self.exprs.extend(results);
                        if let Some(e) = else_result {
                            self.exprs.push(*e);
                        }
                    }
                    Expr::Tuple(items) | Expr::Struct { values: items, .. } => {
                        self.exprs.extend(items);
                    }
                    Expr::Array(a) => self.exprs.extend(a.elem),
                    Expr::GroupingSets(v) | Expr::Cube(v) | Expr::Rollup(v) => {
                        for group in v {
                            self.exprs.extend(group);
                        }
                    }
                    Expr::Function(f) => {
                        self.push_fn_args(f.args);
                        if let Some(filter) = f.filter {
                            self.exprs.push(*filter);
                        }
                        if let Some(WindowType::WindowSpec(spec)) = f.over {
                            self.exprs.extend(spec.partition_by);
                            for obe in spec.order_by {
                                self.exprs.push(obe.expr);
                            }
                        }
                    }
                    Expr::Lambda(l) => self.exprs.push(*l.body),
                    Expr::Subscript { expr, subscript } => {
                        self.exprs.push(*expr);
                        match *subscript {
                            Subscript::Index { index } => self.exprs.push(index),
                            Subscript::Slice {
                                lower_bound,
                                upper_bound,
                                stride,
                            } => {
                                if let Some(e) = lower_bound {
                                    self.exprs.push(e);
                                }
                                if let Some(e) = upper_bound {
                                    self.exprs.push(e);
                                }
                                if let Some(e) = stride {
                                    self.exprs.push(e);
                                }
                            }
                        }
                    }
                    Expr::MapAccess { column, .. } => self.exprs.push(*column),
                    _ => {}
                }
                continue;
            }
            break;
        }
    }
}

/// Iteratively drop a `Statement` without overflowing the call stack.
pub(crate) fn drop_statement_iterative(stmt: Statement) {
    let mut q = DrainQueues::new();
    q.stmts.push(stmt);
    q.drain_all();
}

/// Iteratively drop a `Query` without overflowing the call stack.
pub(crate) fn drop_query_iterative(query: Query) {
    let mut q = DrainQueues::new();
    q.queries.push(query);
    q.drain_all();
}

/// Iteratively drop a `SetExpr` without overflowing the call stack.
pub(crate) fn drop_set_expr_iterative(set_expr: SetExpr) {
    let mut q = DrainQueues::new();
    q.set_exprs.push(set_expr);
    q.drain_all();
}

/// Iteratively enforce `max_unbalanced` across every `Query` / `SetExpr` in
/// `statement`, matching `Planner::set_expr_to_plan`'s flattening of contiguous
/// same-`all` `UNION`s. Returns SQLSTATE `54001` on exceed.
pub(crate) fn validate_set_op_depth(stmt: &Statement, max_unbalanced: usize) -> Result<()> {
    let mut stmt_stack: Vec<&Statement> = vec![stmt];
    let mut query_stack: Vec<&Query> = Vec::new();
    let mut expr_stack: Vec<&Expr> = Vec::new();
    let mut factor_stack: Vec<&TableFactor> = Vec::new();
    let mut set_expr_stack: Vec<(&SetExpr, usize)> = Vec::new();

    while !stmt_stack.is_empty()
        || !query_stack.is_empty()
        || !set_expr_stack.is_empty()
        || !factor_stack.is_empty()
        || !expr_stack.is_empty()
    {
        if let Some(st) = stmt_stack.pop() {
            match st {
                Statement::Query(q) => query_stack.push(q),
                Statement::Explain { statement, .. }
                | Statement::Prepare { statement, .. } => stmt_stack.push(statement),
                Statement::CreateView { query, .. }
                | Statement::AlterView { query, .. }
                | Statement::Unload { query, .. } => query_stack.push(query),
                Statement::Directory { source, .. } => query_stack.push(source),
                Statement::Cache { query: Some(q), .. } => query_stack.push(q),
                Statement::CreateTable(ct) => {
                    if let Some(q) = &ct.query {
                        query_stack.push(q);
                    }
                }
                Statement::Insert(ins) => {
                    if let Some(q) = &ins.source {
                        query_stack.push(q);
                    }
                }
                Statement::Update {
                    table,
                    assignments,
                    from,
                    selection,
                    ..
                } => {
                    factor_stack.push(&table.relation);
                    for j in &table.joins {
                        factor_stack.push(&j.relation);
                    }
                    if let Some(f) = from {
                        factor_stack.push(&f.relation);
                        for j in &f.joins {
                            factor_stack.push(&j.relation);
                        }
                    }
                    for a in assignments {
                        expr_stack.push(&a.value);
                    }
                    if let Some(s) = selection {
                        expr_stack.push(s);
                    }
                }
                Statement::Delete(del) => {
                    let twjs = match &del.from {
                        ast::FromTable::WithFromKeyword(v)
                        | ast::FromTable::WithoutKeyword(v) => v,
                    };
                    for twj in twjs {
                        factor_stack.push(&twj.relation);
                        for j in &twj.joins {
                            factor_stack.push(&j.relation);
                        }
                    }
                    if let Some(using) = &del.using {
                        for twj in using {
                            factor_stack.push(&twj.relation);
                            for j in &twj.joins {
                                factor_stack.push(&j.relation);
                            }
                        }
                    }
                    if let Some(s) = &del.selection {
                        expr_stack.push(s);
                    }
                }
                Statement::Merge {
                    table, source, on, ..
                } => {
                    factor_stack.push(table);
                    factor_stack.push(source);
                    expr_stack.push(on);
                }
                _ => {}
            }
            continue;
        }
        if let Some(q) = query_stack.pop() {
            if let Some(with) = &q.with {
                for cte in &with.cte_tables {
                    query_stack.push(&cte.query);
                }
            }
            set_expr_stack.push((&q.body, 0));
            if let Some(ob) = &q.order_by {
                for obe in &ob.exprs {
                    expr_stack.push(&obe.expr);
                }
            }
            if let Some(lim) = &q.limit {
                expr_stack.push(lim);
            }
            for e in &q.limit_by {
                expr_stack.push(e);
            }
            continue;
        }
        if let Some((se, depth)) = set_expr_stack.pop() {
            if depth > max_unbalanced {
                return Err(Error::sql_state(
                    "54001",
                    "query exceeds maximum set-operation nesting depth",
                ));
            }
            match se {
                SetExpr::SetOperation {
                    op: SetOperator::Union,
                    set_quantifier,
                    left,
                    right,
                } => {
                    let target_all =
                        matches!(set_quantifier, SetQuantifier::All | SetQuantifier::AllByName);
                    let mut walk: Vec<&SetExpr> = vec![right, left];
                    while let Some(node) = walk.pop() {
                        match node {
                            SetExpr::SetOperation {
                                op: SetOperator::Union,
                                set_quantifier: sq,
                                left: l,
                                right: r,
                            } if matches!(sq, SetQuantifier::All | SetQuantifier::AllByName)
                                == target_all =>
                            {
                                walk.push(r);
                                walk.push(l);
                            }
                            other => set_expr_stack.push((other, depth + 1)),
                        }
                    }
                }
                SetExpr::SetOperation { left, right, .. } => {
                    set_expr_stack.push((right, depth + 1));
                    set_expr_stack.push((left, depth + 1));
                }
                SetExpr::Query(q) => query_stack.push(q),
                SetExpr::Select(sel) => {
                    for item in &sel.projection {
                        match item {
                            SelectItem::UnnamedExpr(e)
                            | SelectItem::ExprWithAlias { expr: e, .. } => expr_stack.push(e),
                            _ => {}
                        }
                    }
                    for twj in &sel.from {
                        factor_stack.push(&twj.relation);
                        for j in &twj.joins {
                            factor_stack.push(&j.relation);
                            match &j.join_operator {
                                JoinOperator::Inner(JoinConstraint::On(e))
                                | JoinOperator::LeftOuter(JoinConstraint::On(e))
                                | JoinOperator::RightOuter(JoinConstraint::On(e))
                                | JoinOperator::FullOuter(JoinConstraint::On(e))
                                | JoinOperator::Semi(JoinConstraint::On(e))
                                | JoinOperator::LeftSemi(JoinConstraint::On(e))
                                | JoinOperator::RightSemi(JoinConstraint::On(e))
                                | JoinOperator::Anti(JoinConstraint::On(e))
                                | JoinOperator::LeftAnti(JoinConstraint::On(e))
                                | JoinOperator::RightAnti(JoinConstraint::On(e)) => {
                                    expr_stack.push(e);
                                }
                                JoinOperator::AsOf {
                                    match_condition,
                                    constraint,
                                } => {
                                    expr_stack.push(match_condition);
                                    if let JoinConstraint::On(e) = constraint {
                                        expr_stack.push(e);
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    if let Some(p) = &sel.prewhere {
                        expr_stack.push(p);
                    }
                    if let Some(s) = &sel.selection {
                        expr_stack.push(s);
                    }
                    if let GroupByExpr::Expressions(exprs, _) = &sel.group_by {
                        for e in exprs {
                            expr_stack.push(e);
                        }
                    }
                    if let Some(h) = &sel.having {
                        expr_stack.push(h);
                    }
                    if let Some(q) = &sel.qualify {
                        expr_stack.push(q);
                    }
                }
                SetExpr::Insert(st) | SetExpr::Update(st) => stmt_stack.push(st),
                SetExpr::Values(v) => {
                    for row in &v.rows {
                        for e in row {
                            expr_stack.push(e);
                        }
                    }
                }
                SetExpr::Table(_) => {}
            }
            continue;
        }
        if let Some(tf) = factor_stack.pop() {
            match tf {
                TableFactor::Derived { subquery, .. } => query_stack.push(subquery),
                TableFactor::NestedJoin {
                    table_with_joins, ..
                } => {
                    factor_stack.push(&table_with_joins.relation);
                    for j in &table_with_joins.joins {
                        factor_stack.push(&j.relation);
                    }
                }
                TableFactor::Pivot {
                    table,
                    value_source,
                    ..
                } => {
                    factor_stack.push(table);
                    if let PivotValueSource::Subquery(q) = value_source {
                        query_stack.push(q);
                    }
                }
                TableFactor::Unpivot { table, .. }
                | TableFactor::MatchRecognize { table, .. } => {
                    factor_stack.push(table);
                }
                _ => {}
            }
            continue;
        }
        if let Some(e) = expr_stack.pop() {
            match e {
                Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
                    query_stack.push(q);
                }
                Expr::InSubquery { expr, subquery, .. } => {
                    expr_stack.push(expr);
                    query_stack.push(subquery);
                }
                Expr::BinaryOp { left, right, .. }
                | Expr::IsDistinctFrom(left, right)
                | Expr::IsNotDistinctFrom(left, right)
                | Expr::AnyOp { left, right, .. }
                | Expr::AllOp { left, right, .. } => {
                    expr_stack.push(right);
                    expr_stack.push(left);
                }
                Expr::UnaryOp { expr, .. }
                | Expr::Nested(expr)
                | Expr::Cast { expr, .. }
                | Expr::IsFalse(expr)
                | Expr::IsNotFalse(expr)
                | Expr::IsTrue(expr)
                | Expr::IsNotTrue(expr)
                | Expr::IsNull(expr)
                | Expr::IsNotNull(expr)
                | Expr::IsUnknown(expr)
                | Expr::IsNotUnknown(expr)
                | Expr::CompositeAccess { expr, .. }
                | Expr::Collate { expr, .. }
                | Expr::Extract { expr, .. }
                | Expr::Ceil { expr, .. }
                | Expr::Floor { expr, .. }
                | Expr::Convert { expr, .. }
                | Expr::OuterJoin(expr)
                | Expr::Prior(expr)
                | Expr::Named { expr, .. }
                | Expr::JsonAccess { value: expr, .. } => expr_stack.push(expr),
                Expr::InList { expr, list, .. } => {
                    expr_stack.push(expr);
                    for item in list {
                        expr_stack.push(item);
                    }
                }
                Expr::InUnnest {
                    expr, array_expr, ..
                } => {
                    expr_stack.push(expr);
                    expr_stack.push(array_expr);
                }
                Expr::Between {
                    expr, low, high, ..
                } => {
                    expr_stack.push(expr);
                    expr_stack.push(low);
                    expr_stack.push(high);
                }
                Expr::Like { expr, pattern, .. }
                | Expr::ILike { expr, pattern, .. }
                | Expr::SimilarTo { expr, pattern, .. }
                | Expr::RLike { expr, pattern, .. }
                | Expr::Position {
                    expr,
                    r#in: pattern,
                } => {
                    expr_stack.push(expr);
                    expr_stack.push(pattern);
                }
                Expr::AtTimeZone {
                    timestamp,
                    time_zone,
                } => {
                    expr_stack.push(timestamp);
                    expr_stack.push(time_zone);
                }
                Expr::Case {
                    operand,
                    conditions,
                    results,
                    else_result,
                } => {
                    if let Some(op) = operand {
                        expr_stack.push(op);
                    }
                    for c in conditions {
                        expr_stack.push(c);
                    }
                    for r in results {
                        expr_stack.push(r);
                    }
                    if let Some(el) = else_result {
                        expr_stack.push(el);
                    }
                }
                Expr::Tuple(items) | Expr::Struct { values: items, .. } => {
                    for item in items {
                        expr_stack.push(item);
                    }
                }
                Expr::Array(a) => {
                    for item in &a.elem {
                        expr_stack.push(item);
                    }
                }
                Expr::Function(f) => {
                    if let FunctionArguments::List(list) = &f.args {
                        for arg in &list.args {
                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))
                            | FunctionArg::Named {
                                arg: FunctionArgExpr::Expr(inner),
                                ..
                            }
                            | FunctionArg::ExprNamed {
                                arg: FunctionArgExpr::Expr(inner),
                                ..
                            } = arg
                            {
                                expr_stack.push(inner);
                            }
                        }
                    }
                    if let Some(filter) = &f.filter {
                        expr_stack.push(filter);
                    }
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// Iteratively clone a `SetExpr` without stack recursion on `SetOperation` or `Query`.
pub(crate) fn clone_set_expr_iterative(expr: &SetExpr) -> SetExpr {
    enum Task<'a> {
        Visit(&'a SetExpr),
        BuildOp {
            op: SetOperator,
            set_quantifier: SetQuantifier,
        },
        BuildQuery(&'a Query),
    }

    let mut stack = vec![Task::Visit(expr)];
    let mut out: Vec<SetExpr> = Vec::new();
    while let Some(task) = stack.pop() {
        match task {
            Task::Visit(node) => match node {
                SetExpr::SetOperation {
                    op,
                    set_quantifier,
                    left,
                    right,
                } => {
                    stack.push(Task::BuildOp {
                        op: *op,
                        set_quantifier: *set_quantifier,
                    });
                    stack.push(Task::Visit(right));
                    stack.push(Task::Visit(left));
                }
                SetExpr::Query(q) => {
                    stack.push(Task::BuildQuery(q));
                    stack.push(Task::Visit(&q.body));
                }
                SetExpr::Select(sel) => {
                    out.push(SetExpr::Select(Box::new(clone_select_iterative(sel))));
                }
                SetExpr::Values(v) => {
                    out.push(SetExpr::Values(ast::Values {
                        explicit_row: v.explicit_row,
                        rows: v
                            .rows
                            .iter()
                            .map(|row| row.iter().map(clone_expr_safe).collect())
                            .collect(),
                    }));
                }
                SetExpr::Insert(st) => {
                    out.push(SetExpr::Insert(clone_statement_iterative(st)));
                }
                SetExpr::Update(st) => {
                    out.push(SetExpr::Update(clone_statement_iterative(st)));
                }
                SetExpr::Table(t) => out.push(SetExpr::Table(t.clone())),
            },
            Task::BuildOp { op, set_quantifier } => {
                let Some(right) = out.pop() else {
                    unreachable!("clone_set_expr_iterative missing right")
                };
                let Some(left) = out.pop() else {
                    unreachable!("clone_set_expr_iterative missing left")
                };
                out.push(SetExpr::SetOperation {
                    op,
                    set_quantifier,
                    left: Box::new(left),
                    right: Box::new(right),
                });
            }
            Task::BuildQuery(q) => {
                let Some(body) = out.pop() else {
                    unreachable!("clone_set_expr_iterative missing query body")
                };
                out.push(SetExpr::Query(Box::new(build_query_with_body(q, body))));
            }
        }
    }
    let Some(res) = out.pop() else {
        unreachable!("clone_set_expr_iterative empty output")
    };
    res
}

/// Iteratively clone a `Query` without stack recursion on `SetOperation` or `Query`.
pub(crate) fn clone_query_iterative(query: &Query) -> Query {
    let body = clone_set_expr_iterative(&query.body);
    build_query_with_body(query, body)
}

fn build_query_with_body(query: &Query, body: SetExpr) -> Query {
    Query {
        with: query.with.as_ref().map(clone_with_iterative),
        body: Box::new(body),
        order_by: query.order_by.as_ref().map(clone_order_by_safe),
        limit: query.limit.as_ref().map(clone_expr_safe),
        limit_by: query.limit_by.iter().map(clone_expr_safe).collect(),
        offset: query.offset.as_ref().map(|o| ast::Offset {
            value: clone_expr_safe(&o.value),
            rows: o.rows,
        }),
        fetch: query.fetch.as_ref().map(|f| ast::Fetch {
            with_ties: f.with_ties,
            percent: f.percent,
            quantity: f.quantity.as_ref().map(clone_expr_safe),
        }),
        locks: query.locks.clone(),
        for_clause: query.for_clause.clone(),
        settings: query.settings.clone(),
        format_clause: query.format_clause.clone(),
    }
}

fn clone_with_iterative(with: &With) -> With {
    With {
        with_token: with.with_token.clone(),
        recursive: with.recursive,
        cte_tables: with
            .cte_tables
            .iter()
            .map(|cte| Cte {
                alias: cte.alias.clone(),
                query: Box::new(clone_query_iterative(&cte.query)),
                from: cte.from.clone(),
                materialized: cte.materialized.clone(),
                closing_paren_token: cte.closing_paren_token.clone(),
            })
            .collect(),
    }
}

fn clone_order_by_safe(ob: &OrderBy) -> OrderBy {
    OrderBy {
        exprs: ob
            .exprs
            .iter()
            .map(|e| ast::OrderByExpr {
                expr: clone_expr_safe(&e.expr),
                asc: e.asc,
                nulls_first: e.nulls_first,
                with_fill: e.with_fill.clone(),
            })
            .collect(),
        interpolate: ob.interpolate.clone(),
    }
}

fn clone_select_iterative(sel: &Select) -> Select {
    Select {
        select_token: sel.select_token.clone(),
        distinct: sel.distinct.as_ref().map(|d| match d {
            ast::Distinct::Distinct => ast::Distinct::Distinct,
            ast::Distinct::On(exprs) => {
                ast::Distinct::On(exprs.iter().map(clone_expr_safe).collect())
            }
        }),
        top: sel.top.clone(),
        top_before_distinct: sel.top_before_distinct,
        projection: sel.projection.iter().map(clone_select_item_safe).collect(),
        into: sel.into.clone(),
        from: sel.from.iter().map(clone_twj_iterative).collect(),
        lateral_views: sel.lateral_views.clone(),
        prewhere: sel.prewhere.as_ref().map(clone_expr_safe),
        selection: sel.selection.as_ref().map(clone_expr_safe),
        group_by: match &sel.group_by {
            GroupByExpr::All(m) => GroupByExpr::All(m.clone()),
            GroupByExpr::Expressions(exprs, m) => {
                GroupByExpr::Expressions(exprs.iter().map(clone_expr_safe).collect(), m.clone())
            }
        },
        cluster_by: sel.cluster_by.iter().map(clone_expr_safe).collect(),
        distribute_by: sel.distribute_by.iter().map(clone_expr_safe).collect(),
        sort_by: sel.sort_by.iter().map(clone_expr_safe).collect(),
        having: sel.having.as_ref().map(clone_expr_safe),
        named_window: sel.named_window.clone(),
        qualify: sel.qualify.as_ref().map(clone_expr_safe),
        window_before_qualify: sel.window_before_qualify,
        value_table_mode: sel.value_table_mode,
        connect_by: sel.connect_by.clone(),
    }
}

fn clone_select_item_safe(item: &SelectItem) -> SelectItem {
    match item {
        SelectItem::UnnamedExpr(e) => SelectItem::UnnamedExpr(clone_expr_safe(e)),
        SelectItem::ExprWithAlias { expr, alias } => SelectItem::ExprWithAlias {
            expr: clone_expr_safe(expr),
            alias: alias.clone(),
        },
        SelectItem::QualifiedWildcard(n, o) => SelectItem::QualifiedWildcard(n.clone(), o.clone()),
        SelectItem::Wildcard(o) => SelectItem::Wildcard(o.clone()),
    }
}

fn clone_twj_iterative(twj: &TableWithJoins) -> TableWithJoins {
    TableWithJoins {
        relation: clone_table_factor_iterative(&twj.relation),
        joins: twj
            .joins
            .iter()
            .map(|j| ast::Join {
                relation: clone_table_factor_iterative(&j.relation),
                global: j.global,
                join_operator: clone_join_operator_safe(&j.join_operator),
            })
            .collect(),
    }
}

fn clone_join_constraint_safe(c: &JoinConstraint) -> JoinConstraint {
    match c {
        JoinConstraint::On(e) => JoinConstraint::On(clone_expr_safe(e)),
        other => other.clone(),
    }
}

fn clone_join_operator_safe(op: &JoinOperator) -> JoinOperator {
    match op {
        JoinOperator::Inner(c) => JoinOperator::Inner(clone_join_constraint_safe(c)),
        JoinOperator::LeftOuter(c) => JoinOperator::LeftOuter(clone_join_constraint_safe(c)),
        JoinOperator::RightOuter(c) => JoinOperator::RightOuter(clone_join_constraint_safe(c)),
        JoinOperator::FullOuter(c) => JoinOperator::FullOuter(clone_join_constraint_safe(c)),
        JoinOperator::Semi(c) => JoinOperator::Semi(clone_join_constraint_safe(c)),
        JoinOperator::LeftSemi(c) => JoinOperator::LeftSemi(clone_join_constraint_safe(c)),
        JoinOperator::RightSemi(c) => JoinOperator::RightSemi(clone_join_constraint_safe(c)),
        JoinOperator::Anti(c) => JoinOperator::Anti(clone_join_constraint_safe(c)),
        JoinOperator::LeftAnti(c) => JoinOperator::LeftAnti(clone_join_constraint_safe(c)),
        JoinOperator::RightAnti(c) => JoinOperator::RightAnti(clone_join_constraint_safe(c)),
        JoinOperator::AsOf {
            match_condition,
            constraint,
        } => JoinOperator::AsOf {
            match_condition: clone_expr_safe(match_condition),
            constraint: clone_join_constraint_safe(constraint),
        },
        other => other.clone(),
    }
}

fn clone_table_factor_iterative(tf: &TableFactor) -> TableFactor {
    match tf {
        TableFactor::Derived {
            lateral,
            subquery,
            alias,
        } => TableFactor::Derived {
            lateral: *lateral,
            subquery: Box::new(clone_query_iterative(subquery)),
            alias: alias.clone(),
        },
        TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => TableFactor::NestedJoin {
            table_with_joins: Box::new(clone_twj_iterative(table_with_joins)),
            alias: alias.clone(),
        },
        TableFactor::Pivot {
            table,
            aggregate_functions,
            value_column,
            value_source,
            default_on_null,
            alias,
        } => TableFactor::Pivot {
            table: Box::new(clone_table_factor_iterative(table)),
            aggregate_functions: aggregate_functions.clone(),
            value_column: value_column.clone(),
            value_source: match value_source {
                PivotValueSource::Subquery(q) => {
                    PivotValueSource::Subquery(Box::new(clone_query_iterative(q)))
                }
                other => other.clone(),
            },
            default_on_null: default_on_null.as_ref().map(clone_expr_safe),
            alias: alias.clone(),
        },
        other => other.clone(),
    }
}

fn clone_expr_safe(expr: &Expr) -> Expr {
    match expr {
        Expr::Subquery(q) => Expr::Subquery(Box::new(clone_query_iterative(q))),
        Expr::Exists { subquery, negated } => Expr::Exists {
            subquery: Box::new(clone_query_iterative(subquery)),
            negated: *negated,
        },
        Expr::InSubquery {
            expr,
            subquery,
            negated,
        } => Expr::InSubquery {
            expr: Box::new(clone_expr_safe(expr)),
            subquery: Box::new(clone_query_iterative(subquery)),
            negated: *negated,
        },
        Expr::BinaryOp { left, op, right } => Expr::BinaryOp {
            left: Box::new(clone_expr_safe(left)),
            op: op.clone(),
            right: Box::new(clone_expr_safe(right)),
        },
        Expr::UnaryOp { op, expr } => Expr::UnaryOp {
            op: *op,
            expr: Box::new(clone_expr_safe(expr)),
        },
        Expr::Nested(inner) => Expr::Nested(Box::new(clone_expr_safe(inner))),
        Expr::AnyOp {
            left,
            compare_op,
            right,
            is_some,
        } => Expr::AnyOp {
            left: Box::new(clone_expr_safe(left)),
            compare_op: compare_op.clone(),
            right: Box::new(clone_expr_safe(right)),
            is_some: *is_some,
        },
        Expr::AllOp {
            left,
            compare_op,
            right,
        } => Expr::AllOp {
            left: Box::new(clone_expr_safe(left)),
            compare_op: compare_op.clone(),
            right: Box::new(clone_expr_safe(right)),
        },
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => Expr::Case {
            operand: operand.as_ref().map(|e| Box::new(clone_expr_safe(e))),
            conditions: conditions.iter().map(clone_expr_safe).collect(),
            results: results.iter().map(clone_expr_safe).collect(),
            else_result: else_result.as_ref().map(|e| Box::new(clone_expr_safe(e))),
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(clone_expr_safe(expr)),
            list: list.iter().map(clone_expr_safe).collect(),
            negated: *negated,
        },
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => Expr::Between {
            expr: Box::new(clone_expr_safe(expr)),
            negated: *negated,
            low: Box::new(clone_expr_safe(low)),
            high: Box::new(clone_expr_safe(high)),
        },
        Expr::Cast {
            kind,
            expr,
            data_type,
            format,
        } => Expr::Cast {
            kind: kind.clone(),
            expr: Box::new(clone_expr_safe(expr)),
            data_type: data_type.clone(),
            format: format.clone(),
        },
        Expr::Tuple(items) => Expr::Tuple(items.iter().map(clone_expr_safe).collect()),
        other => other.clone(),
    }
}

/// Iteratively clone a `Statement` without overflowing the stack on deep set-ops.
pub(crate) fn clone_statement_iterative(stmt: &Statement) -> Statement {
    match stmt {
        Statement::Query(q) => Statement::Query(Box::new(clone_query_iterative(q))),
        Statement::Explain {
            describe_alias,
            analyze,
            verbose,
            query_plan,
            statement,
            format,
            options,
        } => Statement::Explain {
            describe_alias: *describe_alias,
            analyze: *analyze,
            verbose: *verbose,
            query_plan: *query_plan,
            statement: Box::new(clone_statement_iterative(statement)),
            format: format.clone(),
            options: options.clone(),
        },
        Statement::Prepare {
            name,
            data_types,
            statement,
        } => Statement::Prepare {
            name: name.clone(),
            data_types: data_types.clone(),
            statement: Box::new(clone_statement_iterative(statement)),
        },
        Statement::CreateView {
            or_replace,
            materialized,
            name,
            columns,
            query,
            options,
            cluster_by,
            comment,
            with_no_schema_binding,
            if_not_exists,
            temporary,
            to,
        } => Statement::CreateView {
            or_replace: *or_replace,
            materialized: *materialized,
            name: name.clone(),
            columns: columns.clone(),
            query: Box::new(clone_query_iterative(query)),
            options: options.clone(),
            cluster_by: cluster_by.clone(),
            comment: comment.clone(),
            with_no_schema_binding: *with_no_schema_binding,
            if_not_exists: *if_not_exists,
            temporary: *temporary,
            to: to.clone(),
        },
        Statement::Insert(ins) => {
            let mut cloned = ast::Insert {
                or: ins.or,
                ignore: ins.ignore,
                into: ins.into,
                table_name: ins.table_name.clone(),
                table_alias: ins.table_alias.clone(),
                columns: ins.columns.clone(),
                overwrite: ins.overwrite,
                source: None,
                partitioned: ins.partitioned.clone(),
                after_columns: ins.after_columns.clone(),
                table: ins.table,
                on: ins.on.clone(),
                returning: ins.returning.clone(),
                replace_into: ins.replace_into,
                priority: ins.priority,
                insert_alias: ins.insert_alias.clone(),
            };
            if let Some(src) = &ins.source {
                cloned.source = Some(Box::new(clone_query_iterative(src)));
            }
            Statement::Insert(cloned)
        }
        Statement::CreateTable(ct) => {
            let mut cloned = ct.clone();
            if let Some(q) = &ct.query {
                cloned.query = Some(Box::new(clone_query_iterative(q)));
            }
            Statement::CreateTable(cloned)
        }
        other => other.clone(),
    }
}

/// Format a `Query` to SQL iteratively over `SetExpr::SetOperation` and `Query`
/// spines (matching `sqlparser`'s `Display` output without recursion overflow).
pub(crate) fn format_query_iterative(query: &Query) -> String {
    enum Task<'a> {
        Query(&'a Query),
        QuerySuffix(&'a Query),
        SetExpr(&'a SetExpr),
        With(&'a With),
        Cte(&'a Cte),
        Lit(&'static str),
        Str(String),
        Op(SetOperator, SetQuantifier),
    }

    let mut out = String::new();
    let mut stack = vec![Task::Query(query)];
    while let Some(task) = stack.pop() {
        match task {
            Task::Lit(s) => out.push_str(s),
            Task::Str(s) => out.push_str(&s),
            Task::Op(op, sq) => {
                let _ = write!(out, " {op}");
                match sq {
                    SetQuantifier::All
                    | SetQuantifier::Distinct
                    | SetQuantifier::ByName
                    | SetQuantifier::AllByName
                    | SetQuantifier::DistinctByName => {
                        let _ = write!(out, " {sq} ");
                    }
                    SetQuantifier::None => {
                        let _ = write!(out, "{sq} ");
                    }
                }
            }
            Task::With(w) => {
                out.push_str("WITH ");
                if w.recursive {
                    out.push_str("RECURSIVE ");
                }
                for (i, cte) in w.cte_tables.iter().enumerate().rev() {
                    if i + 1 < w.cte_tables.len() {
                        stack.push(Task::Lit(", "));
                    }
                    stack.push(Task::Cte(cte));
                }
            }
            Task::Cte(cte) => {
                if let Some(ref fr) = cte.from {
                    stack.push(Task::Str(format!(" FROM {fr}")));
                }
                stack.push(Task::Lit(")"));
                stack.push(Task::Query(&cte.query));
                match cte.materialized.as_ref() {
                    None => stack.push(Task::Str(format!("{} AS (", cte.alias))),
                    Some(mat) => stack.push(Task::Str(format!("{} AS {mat} (", cte.alias))),
                }
            }
            Task::Query(q) => {
                stack.push(Task::QuerySuffix(q));
                stack.push(Task::SetExpr(&q.body));
                if let Some(ref with) = q.with {
                    stack.push(Task::Lit(" "));
                    stack.push(Task::With(with));
                }
            }
            Task::QuerySuffix(q) => {
                if let Some(ref order_by) = q.order_by {
                    let _ = write!(out, " {order_by}");
                }
                if let Some(ref limit) = q.limit {
                    let _ = write!(out, " LIMIT {limit}");
                }
                if let Some(ref offset) = q.offset {
                    let _ = write!(out, " {offset}");
                }
                if !q.limit_by.is_empty() {
                    out.push_str(" BY ");
                    for (i, e) in q.limit_by.iter().enumerate() {
                        if i > 0 {
                            out.push_str(", ");
                        }
                        let _ = write!(out, "{e}");
                    }
                }
                if let Some(ref settings) = q.settings {
                    out.push_str(" SETTINGS ");
                    for (i, s) in settings.iter().enumerate() {
                        if i > 0 {
                            out.push_str(", ");
                        }
                        let _ = write!(out, "{s}");
                    }
                }
                if let Some(ref fetch) = q.fetch {
                    let _ = write!(out, " {fetch}");
                }
                if !q.locks.is_empty() {
                    for l in &q.locks {
                        let _ = write!(out, " {l}");
                    }
                }
                if let Some(ref fc) = q.for_clause {
                    let _ = write!(out, " {fc}");
                }
                if let Some(ref fmt_c) = q.format_clause {
                    let _ = write!(out, " {fmt_c}");
                }
            }
            Task::SetExpr(se) => match se {
                SetExpr::SetOperation {
                    op,
                    set_quantifier,
                    left,
                    right,
                } => {
                    stack.push(Task::SetExpr(right));
                    stack.push(Task::Op(*op, *set_quantifier));
                    stack.push(Task::SetExpr(left));
                }
                SetExpr::Query(q) => {
                    stack.push(Task::Lit(")"));
                    stack.push(Task::Query(q));
                    stack.push(Task::Lit("("));
                }
                SetExpr::Select(s) => {
                    let _ = write!(out, "{s}");
                }
                SetExpr::Values(v) => {
                    let _ = write!(out, "{v}");
                }
                SetExpr::Insert(st) | SetExpr::Update(st) => {
                    out.push_str(&format_statement_iterative(st));
                }
                SetExpr::Table(t) => {
                    let _ = write!(out, "{t}");
                }
            },
        }
    }
    out
}

/// Format a `Statement` to SQL iteratively over deep `Query`/`SetExpr` spines.
pub(crate) fn format_statement_iterative(stmt: &Statement) -> String {
    match stmt {
        Statement::Query(q) => format_query_iterative(q),
        Statement::Insert(ins) => {
            if let Some(ref src) = ins.source {
                let stub = ast::Insert {
                    or: ins.or,
                    ignore: ins.ignore,
                    into: ins.into,
                    table_name: ins.table_name.clone(),
                    table_alias: ins.table_alias.clone(),
                    columns: ins.columns.clone(),
                    overwrite: ins.overwrite,
                    source: None,
                    partitioned: ins.partitioned.clone(),
                    after_columns: ins.after_columns.clone(),
                    table: ins.table,
                    on: None,
                    returning: None,
                    replace_into: ins.replace_into,
                    priority: ins.priority,
                    insert_alias: None,
                };
                // Render without `DEFAULT VALUES` trick by rendering prefix and appending query.
                let mut prefix = stub.to_string();
                if prefix.ends_with("DEFAULT VALUES") && ins.columns.is_empty() {
                    prefix.truncate(prefix.len() - "DEFAULT VALUES".len());
                }
                prefix.push_str(&format_query_iterative(src));
                if let Some(ref alias) = ins.insert_alias {
                    let _ = write!(prefix, " AS {}", alias.row_alias);
                    if let Some(ref cols) = alias.col_aliases {
                        if !cols.is_empty() {
                            prefix.push_str(" (");
                            for (i, c) in cols.iter().enumerate() {
                                if i > 0 {
                                    prefix.push_str(", ");
                                }
                                let _ = write!(prefix, "{c}");
                            }
                            prefix.push(')');
                        }
                    }
                }
                if let Some(ref on) = ins.on {
                    let _ = write!(prefix, "{on}");
                }
                if let Some(ref ret) = ins.returning {
                    prefix.push_str(" RETURNING ");
                    for (i, r) in ret.iter().enumerate() {
                        if i > 0 {
                            prefix.push_str(", ");
                        }
                        let _ = write!(prefix, "{r}");
                    }
                }
                prefix
            } else {
                ins.to_string()
            }
        }
        other => other.to_string(),
    }
}

/// Iterative pre-order AST visitor over `Statement` / `Query` / `SetExpr` spines
/// (avoids `sqlparser::ast::Visit` stack overflow on deep set-operations).
pub(crate) fn visit_statement_iterative<V: Visitor>(
    statement: &Statement,
    visitor: &mut V,
) -> ControlFlow<V::Break> {
    enum Task<'a> {
        Stmt(&'a Statement),
        PostStmt(&'a Statement),
        Query(&'a Query),
        PostQuery(&'a Query),
        SetExpr(&'a SetExpr),
        Factor(&'a TableFactor),
        Expr(&'a Expr),
    }

    let mut stack: Vec<Task<'_>> = vec![Task::Stmt(statement)];

    fn push_twj<'a>(twj: &'a TableWithJoins, stack: &mut Vec<Task<'a>>) {
        for join in twj.joins.iter().rev() {
            match &join.join_operator {
                JoinOperator::Inner(JoinConstraint::On(e))
                | JoinOperator::LeftOuter(JoinConstraint::On(e))
                | JoinOperator::RightOuter(JoinConstraint::On(e))
                | JoinOperator::FullOuter(JoinConstraint::On(e))
                | JoinOperator::Semi(JoinConstraint::On(e))
                | JoinOperator::LeftSemi(JoinConstraint::On(e))
                | JoinOperator::RightSemi(JoinConstraint::On(e))
                | JoinOperator::Anti(JoinConstraint::On(e))
                | JoinOperator::LeftAnti(JoinConstraint::On(e))
                | JoinOperator::RightAnti(JoinConstraint::On(e)) => {
                    stack.push(Task::Expr(e));
                }
                JoinOperator::AsOf {
                    match_condition,
                    constraint,
                } => {
                    if let JoinConstraint::On(e) = constraint {
                        stack.push(Task::Expr(e));
                    }
                    stack.push(Task::Expr(match_condition));
                }
                _ => {}
            }
            stack.push(Task::Factor(&join.relation));
        }
        stack.push(Task::Factor(&twj.relation));
    }

    while let Some(task) = stack.pop() {
        match task {
            Task::PostStmt(st) => visitor.post_visit_statement(st)?,
            Task::PostQuery(q) => visitor.post_visit_query(q)?,
            Task::Stmt(st) => match st {
                Statement::Query(q) => {
                    visitor.pre_visit_statement(st)?;
                    stack.push(Task::PostStmt(st));
                    stack.push(Task::Query(q));
                }
                Statement::Explain { statement, .. }
                | Statement::Prepare { statement, .. } => {
                    visitor.pre_visit_statement(st)?;
                    stack.push(Task::PostStmt(st));
                    stack.push(Task::Stmt(statement));
                }
                Statement::CreateView { name, query, .. } => {
                    visitor.pre_visit_statement(st)?;
                    visitor.pre_visit_relation(name)?;
                    stack.push(Task::PostStmt(st));
                    stack.push(Task::Query(query));
                }
                Statement::AlterView { name, query, .. } => {
                    visitor.pre_visit_statement(st)?;
                    visitor.pre_visit_relation(name)?;
                    stack.push(Task::PostStmt(st));
                    stack.push(Task::Query(query));
                }
                Statement::Insert(ins) => {
                    visitor.pre_visit_statement(st)?;
                    visitor.pre_visit_relation(&ins.table_name)?;
                    stack.push(Task::PostStmt(st));
                    if let Some(ref ret) = ins.returning {
                        for item in ret.iter().rev() {
                            match item {
                                SelectItem::UnnamedExpr(e)
                                | SelectItem::ExprWithAlias { expr: e, .. } => {
                                    stack.push(Task::Expr(e));
                                }
                                _ => {}
                            }
                        }
                    }
                    if let Some(ref on) = ins.on {
                        match on {
                            ast::OnInsert::DuplicateKeyUpdate(assigns) => {
                                for a in assigns.iter().rev() {
                                    stack.push(Task::Expr(&a.value));
                                }
                            }
                            ast::OnInsert::OnConflict(oc) => match &oc.action {
                                ast::OnConflictAction::DoNothing => {}
                                ast::OnConflictAction::DoUpdate(du) => {
                                    if let Some(ref sel) = du.selection {
                                        stack.push(Task::Expr(sel));
                                    }
                                    for a in du.assignments.iter().rev() {
                                        stack.push(Task::Expr(&a.value));
                                    }
                                }
                            },
                            _ => {}
                        }
                    }
                    if let Some(ref parts) = ins.partitioned {
                        for e in parts.iter().rev() {
                            stack.push(Task::Expr(e));
                        }
                    }
                    if let Some(ref src) = ins.source {
                        stack.push(Task::Query(src));
                    }
                }
                Statement::CreateTable(ct) => {
                    visitor.pre_visit_statement(st)?;
                    visitor.pre_visit_relation(&ct.name)?;
                    stack.push(Task::PostStmt(st));
                    if let Some(ref q) = ct.query {
                        stack.push(Task::Query(q));
                    }
                }
                Statement::Update {
                    table,
                    assignments,
                    from,
                    selection,
                    returning,
                    ..
                } => {
                    visitor.pre_visit_statement(st)?;
                    stack.push(Task::PostStmt(st));
                    if let Some(ret) = returning {
                        for item in ret.iter().rev() {
                            match item {
                                SelectItem::UnnamedExpr(e)
                                | SelectItem::ExprWithAlias { expr: e, .. } => {
                                    stack.push(Task::Expr(e));
                                }
                                _ => {}
                            }
                        }
                    }
                    if let Some(s) = selection {
                        stack.push(Task::Expr(s));
                    }
                    if let Some(f) = from {
                        push_twj(f, &mut stack);
                    }
                    for a in assignments.iter().rev() {
                        stack.push(Task::Expr(&a.value));
                    }
                    push_twj(table, &mut stack);
                }
                Statement::Delete(del) => {
                    visitor.pre_visit_statement(st)?;
                    stack.push(Task::PostStmt(st));
                    if let Some(ref lim) = del.limit {
                        stack.push(Task::Expr(lim));
                    }
                    for obe in del.order_by.iter().rev() {
                        stack.push(Task::Expr(&obe.expr));
                    }
                    if let Some(ref ret) = del.returning {
                        for item in ret.iter().rev() {
                            match item {
                                SelectItem::UnnamedExpr(e)
                                | SelectItem::ExprWithAlias { expr: e, .. } => {
                                    stack.push(Task::Expr(e));
                                }
                                _ => {}
                            }
                        }
                    }
                    if let Some(ref sel) = del.selection {
                        stack.push(Task::Expr(sel));
                    }
                    if let Some(ref using) = del.using {
                        for twj in using.iter().rev() {
                            push_twj(twj, &mut stack);
                        }
                    }
                    let twjs = match &del.from {
                        ast::FromTable::WithFromKeyword(v)
                        | ast::FromTable::WithoutKeyword(v) => v,
                    };
                    for twj in twjs.iter().rev() {
                        push_twj(twj, &mut stack);
                    }
                }
                other => {
                    other.visit(visitor)?;
                }
            },
            Task::Query(q) => {
                visitor.pre_visit_query(q)?;
                stack.push(Task::PostQuery(q));
                if let Some(ref fetch) = q.fetch {
                    if let Some(ref qty) = fetch.quantity {
                        stack.push(Task::Expr(qty));
                    }
                }
                if let Some(ref off) = q.offset {
                    stack.push(Task::Expr(&off.value));
                }
                for e in q.limit_by.iter().rev() {
                    stack.push(Task::Expr(e));
                }
                if let Some(ref lim) = q.limit {
                    stack.push(Task::Expr(lim));
                }
                if let Some(ref ob) = q.order_by {
                    for obe in ob.exprs.iter().rev() {
                        stack.push(Task::Expr(&obe.expr));
                    }
                }
                stack.push(Task::SetExpr(&q.body));
                if let Some(ref with) = q.with {
                    for cte in with.cte_tables.iter().rev() {
                        stack.push(Task::Query(&cte.query));
                    }
                }
            }
            Task::SetExpr(se) => match se {
                SetExpr::SetOperation { left, right, .. } => {
                    stack.push(Task::SetExpr(right));
                    stack.push(Task::SetExpr(left));
                }
                SetExpr::Query(q) => stack.push(Task::Query(q)),
                SetExpr::Select(sel) => {
                    if let Some(ref cb) = sel.connect_by {
                        for r in cb.relationships.iter().rev() {
                            stack.push(Task::Expr(r));
                        }
                        stack.push(Task::Expr(&cb.condition));
                    }
                    if let Some(ref q) = sel.qualify {
                        stack.push(Task::Expr(q));
                    }
                    if let Some(ref h) = sel.having {
                        stack.push(Task::Expr(h));
                    }
                    for e in sel.sort_by.iter().rev() {
                        stack.push(Task::Expr(e));
                    }
                    for e in sel.distribute_by.iter().rev() {
                        stack.push(Task::Expr(e));
                    }
                    for e in sel.cluster_by.iter().rev() {
                        stack.push(Task::Expr(e));
                    }
                    if let GroupByExpr::Expressions(exprs, _) = &sel.group_by {
                        for e in exprs.iter().rev() {
                            stack.push(Task::Expr(e));
                        }
                    }
                    if let Some(ref s) = sel.selection {
                        stack.push(Task::Expr(s));
                    }
                    if let Some(ref p) = sel.prewhere {
                        stack.push(Task::Expr(p));
                    }
                    for lv in sel.lateral_views.iter().rev() {
                        stack.push(Task::Expr(&lv.lateral_view));
                    }
                    for twj in sel.from.iter().rev() {
                        push_twj(twj, &mut stack);
                    }
                    for item in sel.projection.iter().rev() {
                        match item {
                            SelectItem::UnnamedExpr(e)
                            | SelectItem::ExprWithAlias { expr: e, .. } => {
                                stack.push(Task::Expr(e));
                            }
                            _ => {}
                        }
                    }
                    if let Some(ast::Distinct::On(exprs)) = &sel.distinct {
                        for e in exprs.iter().rev() {
                            stack.push(Task::Expr(e));
                        }
                    }
                }
                SetExpr::Values(v) => {
                    for row in v.rows.iter().rev() {
                        for e in row.iter().rev() {
                            stack.push(Task::Expr(e));
                        }
                    }
                }
                SetExpr::Insert(st) | SetExpr::Update(st) => stack.push(Task::Stmt(st)),
                SetExpr::Table(_) => {}
            },
            Task::Factor(tf) => {
                visitor.pre_visit_table_factor(tf)?;
                match tf {
                    TableFactor::Table {
                        name,
                        args,
                        with_hints,
                        ..
                    } => {
                        visitor.pre_visit_relation(name)?;
                        for h in with_hints.iter().rev() {
                            stack.push(Task::Expr(h));
                        }
                        if let Some(targs) = args {
                            for arg in targs.args.iter().rev() {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                                | FunctionArg::Named {
                                    arg: FunctionArgExpr::Expr(e),
                                    ..
                                }
                                | FunctionArg::ExprNamed {
                                    arg: FunctionArgExpr::Expr(e),
                                    ..
                                } = arg
                                {
                                    stack.push(Task::Expr(e));
                                }
                            }
                        }
                    }
                    TableFactor::Derived { subquery, .. } => stack.push(Task::Query(subquery)),
                    TableFactor::NestedJoin {
                        table_with_joins, ..
                    } => {
                        push_twj(table_with_joins, &mut stack);
                    }
                    TableFactor::Function { args, .. } => {
                        for arg in args.iter().rev() {
                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                            | FunctionArg::Named {
                                arg: FunctionArgExpr::Expr(e),
                                ..
                            }
                            | FunctionArg::ExprNamed {
                                arg: FunctionArgExpr::Expr(e),
                                ..
                            } = arg
                            {
                                stack.push(Task::Expr(e));
                            }
                        }
                    }
                    TableFactor::TableFunction { expr, .. } => stack.push(Task::Expr(expr)),
                    TableFactor::UNNEST { array_exprs, .. } => {
                        for e in array_exprs.iter().rev() {
                            stack.push(Task::Expr(e));
                        }
                    }
                    TableFactor::Pivot {
                        table,
                        value_source,
                        default_on_null,
                        ..
                    } => {
                        if let Some(e) = default_on_null {
                            stack.push(Task::Expr(e));
                        }
                        if let PivotValueSource::Subquery(q) = value_source {
                            stack.push(Task::Query(q));
                        }
                        stack.push(Task::Factor(table));
                    }
                    TableFactor::Unpivot { table, .. }
                    | TableFactor::MatchRecognize { table, .. } => {
                        stack.push(Task::Factor(table));
                    }
                    TableFactor::JsonTable { json_expr, .. }
                    | TableFactor::OpenJsonTable { json_expr, .. } => {
                        stack.push(Task::Expr(json_expr));
                    }
                }
            }
            Task::Expr(expr) => {
                visitor.pre_visit_expr(expr)?;
                match expr {
                    Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
                        stack.push(Task::Query(q));
                    }
                    Expr::InSubquery { expr, subquery, .. } => {
                        stack.push(Task::Query(subquery));
                        stack.push(Task::Expr(expr));
                    }
                    Expr::BinaryOp { left, right, .. }
                    | Expr::IsDistinctFrom(left, right)
                    | Expr::IsNotDistinctFrom(left, right)
                    | Expr::AnyOp { left, right, .. }
                    | Expr::AllOp { left, right, .. } => {
                        stack.push(Task::Expr(right));
                        stack.push(Task::Expr(left));
                    }
                    Expr::UnaryOp { expr, .. }
                    | Expr::Nested(expr)
                    | Expr::Cast { expr, .. }
                    | Expr::IsFalse(expr)
                    | Expr::IsNotFalse(expr)
                    | Expr::IsTrue(expr)
                    | Expr::IsNotTrue(expr)
                    | Expr::IsNull(expr)
                    | Expr::IsNotNull(expr)
                    | Expr::IsUnknown(expr)
                    | Expr::IsNotUnknown(expr)
                    | Expr::CompositeAccess { expr, .. }
                    | Expr::Collate { expr, .. }
                    | Expr::Extract { expr, .. }
                    | Expr::Ceil { expr, .. }
                    | Expr::Floor { expr, .. }
                    | Expr::Convert { expr, .. }
                    | Expr::OuterJoin(expr)
                    | Expr::Prior(expr)
                    | Expr::Named { expr, .. }
                    | Expr::JsonAccess { value: expr, .. } => stack.push(Task::Expr(expr)),
                    Expr::InList { expr, list, .. } => {
                        for item in list.iter().rev() {
                            stack.push(Task::Expr(item));
                        }
                        stack.push(Task::Expr(expr));
                    }
                    Expr::InUnnest {
                        expr, array_expr, ..
                    } => {
                        stack.push(Task::Expr(array_expr));
                        stack.push(Task::Expr(expr));
                    }
                    Expr::Between {
                        expr, low, high, ..
                    } => {
                        stack.push(Task::Expr(high));
                        stack.push(Task::Expr(low));
                        stack.push(Task::Expr(expr));
                    }
                    Expr::Like { expr, pattern, .. }
                    | Expr::ILike { expr, pattern, .. }
                    | Expr::SimilarTo { expr, pattern, .. }
                    | Expr::RLike { expr, pattern, .. }
                    | Expr::Position {
                        expr,
                        r#in: pattern,
                    } => {
                        stack.push(Task::Expr(pattern));
                        stack.push(Task::Expr(expr));
                    }
                    Expr::AtTimeZone {
                        timestamp,
                        time_zone,
                    } => {
                        stack.push(Task::Expr(time_zone));
                        stack.push(Task::Expr(timestamp));
                    }
                    Expr::Substring {
                        expr,
                        substring_from,
                        substring_for,
                        ..
                    } => {
                        if let Some(e) = substring_for {
                            stack.push(Task::Expr(e));
                        }
                        if let Some(e) = substring_from {
                            stack.push(Task::Expr(e));
                        }
                        stack.push(Task::Expr(expr));
                    }
                    Expr::Trim {
                        expr,
                        trim_what,
                        trim_characters,
                        ..
                    } => {
                        if let Some(chars) = trim_characters {
                            for c in chars.iter().rev() {
                                stack.push(Task::Expr(c));
                            }
                        }
                        if let Some(e) = trim_what {
                            stack.push(Task::Expr(e));
                        }
                        stack.push(Task::Expr(expr));
                    }
                    Expr::Overlay {
                        expr,
                        overlay_what,
                        overlay_from,
                        overlay_for,
                    } => {
                        if let Some(e) = overlay_for {
                            stack.push(Task::Expr(e));
                        }
                        stack.push(Task::Expr(overlay_from));
                        stack.push(Task::Expr(overlay_what));
                        stack.push(Task::Expr(expr));
                    }
                    Expr::Case {
                        operand,
                        conditions,
                        results,
                        else_result,
                    } => {
                        if let Some(e) = else_result {
                            stack.push(Task::Expr(e));
                        }
                        for (c, r) in conditions.iter().zip(results.iter()).rev() {
                            stack.push(Task::Expr(r));
                            stack.push(Task::Expr(c));
                        }
                        if let Some(e) = operand {
                            stack.push(Task::Expr(e));
                        }
                    }
                    Expr::Tuple(items) | Expr::Struct { values: items, .. } => {
                        for item in items.iter().rev() {
                            stack.push(Task::Expr(item));
                        }
                    }
                    Expr::Array(a) => {
                        for item in a.elem.iter().rev() {
                            stack.push(Task::Expr(item));
                        }
                    }
                    Expr::GroupingSets(v) | Expr::Cube(v) | Expr::Rollup(v) => {
                        for group in v.iter().rev() {
                            for e in group.iter().rev() {
                                stack.push(Task::Expr(e));
                            }
                        }
                    }
                    Expr::Function(f) => {
                        if let Some(WindowType::WindowSpec(spec)) = &f.over {
                            for obe in spec.order_by.iter().rev() {
                                stack.push(Task::Expr(&obe.expr));
                            }
                            for e in spec.partition_by.iter().rev() {
                                stack.push(Task::Expr(e));
                            }
                        }
                        if let Some(filter) = &f.filter {
                            stack.push(Task::Expr(filter));
                        }
                        if let FunctionArguments::List(list) = &f.args {
                            for arg in list.args.iter().rev() {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                                | FunctionArg::Named {
                                    arg: FunctionArgExpr::Expr(e),
                                    ..
                                }
                                | FunctionArg::ExprNamed {
                                    arg: FunctionArgExpr::Expr(e),
                                    ..
                                } = arg
                                {
                                    stack.push(Task::Expr(e));
                                }
                            }
                        }
                    }
                    Expr::Lambda(l) => stack.push(Task::Expr(&l.body)),
                    Expr::Subscript { expr, subscript } => {
                        match subscript.as_ref() {
                            Subscript::Index { index } => stack.push(Task::Expr(index)),
                            Subscript::Slice {
                                lower_bound,
                                upper_bound,
                                stride,
                            } => {
                                if let Some(e) = stride {
                                    stack.push(Task::Expr(e));
                                }
                                if let Some(e) = upper_bound {
                                    stack.push(Task::Expr(e));
                                }
                                if let Some(e) = lower_bound {
                                    stack.push(Task::Expr(e));
                                }
                            }
                        }
                        stack.push(Task::Expr(expr));
                    }
                    Expr::MapAccess { column, .. } => stack.push(Task::Expr(column)),
                    _ => {}
                }
            }
        }
    }
    ControlFlow::Continue(())
}
