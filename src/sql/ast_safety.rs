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
    const fn new() -> Self {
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
                SelectItem::QualifiedWildcard(_, opts) | SelectItem::Wildcard(opts) => {
                    if let Some(rep) = opts.opt_replace {
                        for el in rep.items {
                            self.exprs.push(el.expr);
                        }
                    }
                }
            }
        }
    }

    fn push_order_by_expr(&mut self, obe: ast::OrderByExpr) {
        self.exprs.push(obe.expr);
        if let Some(wf) = obe.with_fill {
            if let Some(e) = wf.from {
                self.exprs.push(e);
            }
            if let Some(e) = wf.to {
                self.exprs.push(e);
            }
            if let Some(e) = wf.step {
                self.exprs.push(e);
            }
        }
    }

    fn push_order_by(&mut self, ob: OrderBy) {
        for obe in ob.exprs {
            self.push_order_by_expr(obe);
        }
        if let Some(interp) = ob.interpolate {
            if let Some(exprs) = interp.exprs {
                for ie in exprs {
                    if let Some(e) = ie.expr {
                        self.exprs.push(e);
                    }
                }
            }
        }
    }

    fn push_fn_arg(&mut self, arg: FunctionArg) {
        match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
            | FunctionArg::Named {
                arg: FunctionArgExpr::Expr(e),
                ..
            } => self.exprs.push(e),
            FunctionArg::ExprNamed { name, arg, .. } => {
                self.exprs.push(name);
                if let FunctionArgExpr::Expr(e) = arg {
                    self.exprs.push(e);
                }
            }
            _ => {}
        }
    }

    fn push_fn_args(&mut self, args: FunctionArguments) {
        match args {
            FunctionArguments::None => {}
            FunctionArguments::Subquery(q) => self.queries.push(*q),
            FunctionArguments::List(list) => {
                for arg in list.args {
                    self.push_fn_arg(arg);
                }
                for clause in list.clauses {
                    match clause {
                        ast::FunctionArgumentClause::OrderBy(obes) => {
                            for obe in obes {
                                self.push_order_by_expr(obe);
                            }
                        }
                        ast::FunctionArgumentClause::Limit(e) => self.exprs.push(e),
                        ast::FunctionArgumentClause::OnOverflow(
                            ast::ListAggOnOverflow::Truncate {
                                filler: Some(e), ..
                            },
                        ) => self.exprs.push(*e),
                        ast::FunctionArgumentClause::Having(ast::HavingBound(_, e)) => {
                            self.exprs.push(e);
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    fn push_window_spec(&mut self, spec: ast::WindowSpec) {
        self.exprs.extend(spec.partition_by);
        for obe in spec.order_by {
            self.push_order_by_expr(obe);
        }
        if let Some(wf) = spec.window_frame {
            match wf.start_bound {
                ast::WindowFrameBound::Preceding(Some(e))
                | ast::WindowFrameBound::Following(Some(e)) => self.exprs.push(*e),
                _ => {}
            }
            if let Some(
                ast::WindowFrameBound::Preceding(Some(e))
                | ast::WindowFrameBound::Following(Some(e)),
            ) = wf.end_bound
            {
                self.exprs.push(*e);
            }
        }
    }

    fn push_function(&mut self, f: ast::Function) {
        self.push_fn_args(f.parameters);
        self.push_fn_args(f.args);
        if let Some(filter) = f.filter {
            self.exprs.push(*filter);
        }
        if let Some(WindowType::WindowSpec(spec)) = f.over {
            self.push_window_spec(spec);
        }
        for obe in f.within_group {
            self.push_order_by_expr(obe);
        }
    }

    fn push_on_insert(&mut self, on: ast::OnInsert) {
        match on {
            ast::OnInsert::DuplicateKeyUpdate(assigns) => {
                for a in assigns {
                    self.exprs.push(a.value);
                }
            }
            ast::OnInsert::OnConflict(oc) => {
                if let ast::OnConflictAction::DoUpdate(du) = oc.action {
                    for a in du.assignments {
                        self.exprs.push(a.value);
                    }
                    if let Some(sel) = du.selection {
                        self.exprs.push(sel);
                    }
                }
            }
            _ => {}
        }
    }

    fn push_col_option(&mut self, opt: ast::ColumnOption) {
        match opt {
            ast::ColumnOption::Default(e)
            | ast::ColumnOption::Materialized(e)
            | ast::ColumnOption::Alias(e)
            | ast::ColumnOption::Check(e)
            | ast::ColumnOption::OnUpdate(e) => self.exprs.push(e),
            ast::ColumnOption::Ephemeral(Some(e))
            | ast::ColumnOption::Generated {
                generation_expr: Some(e),
                ..
            } => self.exprs.push(e),
            _ => {}
        }
    }

    fn push_partition(&mut self, p: ast::Partition) {
        match p {
            ast::Partition::Identifier(_) => {}
            ast::Partition::Expr(e) | ast::Partition::Part(e) => self.exprs.push(e),
            ast::Partition::Partitions(v) => self.exprs.extend(v),
        }
    }

    fn push_seq_option(&mut self, so: ast::SequenceOptions) {
        match so {
            ast::SequenceOptions::IncrementBy(e, _)
            | ast::SequenceOptions::StartWith(e, _)
            | ast::SequenceOptions::Cache(e)
            | ast::SequenceOptions::MinValue(Some(e))
            | ast::SequenceOptions::MaxValue(Some(e)) => self.exprs.push(e),
            ast::SequenceOptions::MinValue(None)
            | ast::SequenceOptions::MaxValue(None)
            | ast::SequenceOptions::Cycle(_) => {}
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
                        for col in ct.columns {
                            for co in col.options {
                                self.push_col_option(co.option);
                            }
                        }
                        for c in ct.constraints {
                            if let ast::TableConstraint::Check { expr, .. } = c {
                                self.exprs.push(*expr);
                            }
                        }
                        if let Some(pk) = ct.primary_key.take() {
                            self.exprs.push(*pk);
                        }
                        if let Some(ob) = ct.order_by.take() {
                            match ob {
                                ast::OneOrManyWithParens::One(e) => self.exprs.push(e),
                                ast::OneOrManyWithParens::Many(v) => self.exprs.extend(v),
                            }
                        }
                        if let Some(pb) = ct.partition_by.take() {
                            self.exprs.push(*pb);
                        }
                        if let Some(cb) = ct.clustered_by.take() {
                            if let Some(sb) = cb.sorted_by {
                                for obe in sb {
                                    self.push_order_by_expr(obe);
                                }
                            }
                        }
                    }
                    Statement::Insert(mut ins) => {
                        if let Some(q) = ins.source.take() {
                            self.queries.push(*q);
                        }
                        if let Some(on) = ins.on.take() {
                            self.push_on_insert(on);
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
                        for obe in del.order_by.drain(..) {
                            self.push_order_by_expr(obe);
                        }
                        if let Some(lim) = del.limit.take() {
                            self.exprs.push(lim);
                        }
                    }
                    Statement::Merge {
                        table,
                        source,
                        on,
                        clauses,
                        ..
                    } => {
                        self.factors.push(table);
                        self.factors.push(source);
                        self.exprs.push(*on);
                        for clause in clauses {
                            if let Some(p) = clause.predicate {
                                self.exprs.push(p);
                            }
                            match clause.action {
                                ast::MergeAction::Insert(ins) => {
                                    if let ast::MergeInsertKind::Values(v) = ins.kind {
                                        for row in v.rows {
                                            self.exprs.extend(row);
                                        }
                                    }
                                }
                                ast::MergeAction::Update { assignments } => {
                                    for a in assignments {
                                        self.exprs.push(a.value);
                                    }
                                }
                                ast::MergeAction::Delete => {}
                            }
                        }
                    }
                    Statement::CreatePolicy {
                        using, with_check, ..
                    } => {
                        if let Some(u) = using {
                            self.exprs.push(u);
                        }
                        if let Some(wc) = with_check {
                            self.exprs.push(wc);
                        }
                    }
                    Statement::AlterPolicy {
                        operation:
                            ast::AlterPolicyOperation::Apply {
                                using, with_check, ..
                            },
                        ..
                    } => {
                        if let Some(u) = using {
                            self.exprs.push(u);
                        }
                        if let Some(wc) = with_check {
                            self.exprs.push(wc);
                        }
                    }
                    Statement::CreateProcedure { body, .. } => self.stmts.extend(body),
                    Statement::CreateTrigger {
                        condition: Some(c), ..
                    } => self.exprs.push(c),
                    Statement::CreateFunction(cf) => {
                        if let Some(args) = cf.args {
                            for a in args {
                                if let Some(d) = a.default_expr {
                                    self.exprs.push(d);
                                }
                            }
                        }
                        if let Some(body) = cf.function_body {
                            match body {
                                ast::CreateFunctionBody::AsBeforeOptions(e)
                                | ast::CreateFunctionBody::AsAfterOptions(e)
                                | ast::CreateFunctionBody::Return(e) => self.exprs.push(e),
                            }
                        }
                    }
                    Statement::CreateMacro {
                        args, definition, ..
                    } => {
                        if let Some(args) = args {
                            for a in args {
                                if let Some(d) = a.default_expr {
                                    self.exprs.push(d);
                                }
                            }
                        }
                        match definition {
                            ast::MacroDefinition::Expr(e) => self.exprs.push(e),
                            ast::MacroDefinition::Table(q) => self.queries.push(*q),
                        }
                    }
                    Statement::CreateIndex(ci) => {
                        for obe in ci.columns {
                            self.push_order_by_expr(obe);
                        }
                        self.exprs.extend(ci.with);
                        if let Some(p) = ci.predicate {
                            self.exprs.push(p);
                        }
                    }
                    Statement::Copy {
                        source: ast::CopySource::Query(q),
                        ..
                    } => self.queries.push(*q),
                    Statement::Declare { stmts } => {
                        for d in stmts {
                            if let Some(q) = d.for_query {
                                self.queries.push(*q);
                            }
                            if let Some(a) = d.assignment {
                                match a {
                                    ast::DeclareAssignment::Expr(e)
                                    | ast::DeclareAssignment::Default(e)
                                    | ast::DeclareAssignment::DuckAssignment(e)
                                    | ast::DeclareAssignment::For(e)
                                    | ast::DeclareAssignment::MsSqlAssignment(e) => {
                                        self.exprs.push(*e)
                                    }
                                }
                            }
                        }
                    }
                    Statement::Call(f) => self.push_function(f),
                    Statement::Assert { condition, message } => {
                        self.exprs.push(condition);
                        if let Some(m) = message {
                            self.exprs.push(m);
                        }
                    }
                    Statement::Execute {
                        parameters, using, ..
                    } => {
                        self.exprs.extend(parameters);
                        self.exprs.extend(using);
                    }
                    Statement::SetVariable { value, .. } => self.exprs.extend(value),
                    Statement::SetTimeZone { value, .. } => self.exprs.push(value),
                    Statement::Analyze {
                        partitions: Some(parts),
                        ..
                    }
                    | Statement::Truncate {
                        partitions: Some(parts),
                        ..
                    }
                    | Statement::LoadData {
                        partitioned: Some(parts),
                        ..
                    } => self.exprs.extend(parts),
                    Statement::AttachDatabase {
                        database_file_name, ..
                    } => self.exprs.push(database_file_name),
                    Statement::CreateRole {
                        connection_limit,
                        valid_until,
                        password,
                        ..
                    } => {
                        if let Some(e) = connection_limit {
                            self.exprs.push(e);
                        }
                        if let Some(e) = valid_until {
                            self.exprs.push(e);
                        }
                        if let Some(ast::Password::Password(e)) = password {
                            self.exprs.push(e);
                        }
                    }
                    Statement::AlterTable { operations, .. } => {
                        for op in operations {
                            match op {
                                ast::AlterTableOperation::AddConstraint(
                                    ast::TableConstraint::Check { expr, .. },
                                ) => self.exprs.push(*expr),
                                ast::AlterTableOperation::AddColumn { column_def, .. } => {
                                    for co in column_def.options {
                                        self.push_col_option(co.option);
                                    }
                                }
                                ast::AlterTableOperation::AddProjection { select, .. } => {
                                    self.push_select_items(select.projection);
                                    if let Some(ob) = select.order_by {
                                        self.push_order_by(ob);
                                    }
                                    if let Some(GroupByExpr::Expressions(exprs, _)) =
                                        select.group_by
                                    {
                                        self.exprs.extend(exprs);
                                    }
                                }
                                ast::AlterTableOperation::AttachPartition { partition }
                                | ast::AlterTableOperation::DetachPartition { partition }
                                | ast::AlterTableOperation::FreezePartition { partition, .. }
                                | ast::AlterTableOperation::UnfreezePartition {
                                    partition, ..
                                } => self.push_partition(partition),
                                ast::AlterTableOperation::RenamePartitions {
                                    old_partitions,
                                    new_partitions,
                                } => {
                                    self.exprs.extend(old_partitions);
                                    self.exprs.extend(new_partitions);
                                }
                                ast::AlterTableOperation::AddPartitions {
                                    new_partitions, ..
                                } => {
                                    for p in new_partitions {
                                        self.push_partition(p);
                                    }
                                }
                                ast::AlterTableOperation::DropPartitions { partitions, .. } => {
                                    self.exprs.extend(partitions);
                                }
                                ast::AlterTableOperation::ChangeColumn { options, .. }
                                | ast::AlterTableOperation::ModifyColumn { options, .. } => {
                                    for opt in options {
                                        self.push_col_option(opt);
                                    }
                                }
                                ast::AlterTableOperation::ClusterBy { exprs } => {
                                    self.exprs.extend(exprs);
                                }
                                ast::AlterTableOperation::AlterColumn { op, .. } => match op {
                                    ast::AlterColumnOperation::SetDefault { value } => {
                                        self.exprs.push(value);
                                    }
                                    ast::AlterColumnOperation::SetDataType {
                                        using: Some(e),
                                        ..
                                    } => {
                                        self.exprs.push(e);
                                    }
                                    ast::AlterColumnOperation::AddGenerated {
                                        sequence_options: Some(opts),
                                        ..
                                    } => {
                                        for so in opts {
                                            self.push_seq_option(so);
                                        }
                                    }
                                    ast::AlterColumnOperation::SetNotNull
                                    | ast::AlterColumnOperation::DropNotNull
                                    | ast::AlterColumnOperation::DropDefault
                                    | ast::AlterColumnOperation::SetDataType { using: None, .. }
                                    | ast::AlterColumnOperation::AddGenerated {
                                        sequence_options: None,
                                        ..
                                    } => {}
                                },
                                _ => {}
                            }
                        }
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
                    self.push_order_by(ob);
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
                        if let Some(ast::Distinct::On(exprs)) = sel.distinct {
                            self.exprs.extend(exprs);
                        }
                        if let Some(top) = sel.top {
                            if let Some(ast::TopQuantity::Expr(e)) = top.quantity {
                                self.exprs.push(e);
                            }
                        }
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
                        for nw in sel.named_window {
                            if let ast::NamedWindowExpr::WindowSpec(spec) = nw.1 {
                                self.push_window_spec(spec);
                            }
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
                        aggregate_functions,
                        value_source,
                        default_on_null,
                        ..
                    } => {
                        self.factors.push(*table);
                        for af in aggregate_functions {
                            self.exprs.push(af.expr);
                        }
                        match value_source {
                            PivotValueSource::List(items) => {
                                for item in items {
                                    self.exprs.push(item.expr);
                                }
                            }
                            PivotValueSource::Any(obes) => {
                                for obe in obes {
                                    self.push_order_by_expr(obe);
                                }
                            }
                            PivotValueSource::Subquery(q) => self.queries.push(*q),
                        }
                        if let Some(e) = default_on_null {
                            self.exprs.push(e);
                        }
                    }
                    TableFactor::Unpivot { table, .. } => {
                        self.factors.push(*table);
                    }
                    TableFactor::MatchRecognize {
                        table,
                        partition_by,
                        order_by,
                        measures,
                        symbols,
                        ..
                    } => {
                        self.factors.push(*table);
                        self.exprs.extend(partition_by);
                        for obe in order_by {
                            self.push_order_by_expr(obe);
                        }
                        for m in measures {
                            self.exprs.push(m.expr);
                        }
                        for s in symbols {
                            self.exprs.push(s.definition);
                        }
                    }
                    TableFactor::Table {
                        args,
                        with_hints,
                        version,
                        json_path,
                        ..
                    } => {
                        if let Some(targs) = args {
                            for arg in targs.args {
                                self.push_fn_arg(arg);
                            }
                        }
                        self.exprs.extend(with_hints);
                        if let Some(ast::TableVersion::ForSystemTimeAsOf(e)) = version {
                            self.exprs.push(e);
                        }
                        if let Some(jp) = json_path {
                            for elem in jp.path {
                                if let ast::JsonPathElem::Bracket { key } = elem {
                                    self.exprs.push(key);
                                }
                            }
                        }
                    }
                    TableFactor::TableFunction { expr, .. } => self.exprs.push(expr),
                    TableFactor::UNNEST { array_exprs, .. } => {
                        self.exprs.extend(array_exprs);
                    }
                    TableFactor::Function { args, .. } => {
                        for arg in args {
                            self.push_fn_arg(arg);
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
                    | Expr::OuterJoin(expr)
                    | Expr::Prior(expr)
                    | Expr::Named { expr, .. } => self.exprs.push(*expr),
                    Expr::JsonAccess { value, path } => {
                        self.exprs.push(*value);
                        for elem in path.path {
                            if let ast::JsonPathElem::Bracket { key } = elem {
                                self.exprs.push(key);
                            }
                        }
                    }
                    Expr::Convert { expr, styles, .. } => {
                        self.exprs.push(*expr);
                        self.exprs.extend(styles);
                    }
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
                    Expr::Function(f) => self.push_function(f),
                    Expr::Method(m) => {
                        self.exprs.push(*m.expr);
                        for f in m.method_chain {
                            self.push_function(f);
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
                    Expr::MapAccess { column, keys } => {
                        self.exprs.push(*column);
                        for k in keys {
                            self.exprs.push(k.key);
                        }
                    }
                    Expr::Dictionary(fields) => {
                        for d in fields {
                            self.exprs.push(*d.value);
                        }
                    }
                    Expr::Map(m) => {
                        for entry in m.entries {
                            self.exprs.push(*entry.key);
                            self.exprs.push(*entry.value);
                        }
                    }
                    Expr::Interval(i) => self.exprs.push(*i.value),
                    Expr::Identifier(_)
                    | Expr::CompoundIdentifier(_)
                    | Expr::Value(_)
                    | Expr::IntroducedString { .. }
                    | Expr::TypedString { .. }
                    | Expr::MatchAgainst { .. }
                    | Expr::Wildcard(_)
                    | Expr::QualifiedWildcard(_, _) => {}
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

struct DepthValidator<'a> {
    stmts: Vec<&'a Statement>,
    queries: Vec<&'a Query>,
    set_exprs: Vec<(&'a SetExpr, usize)>,
    factors: Vec<&'a TableFactor>,
    exprs: Vec<&'a Expr>,
}

impl<'a> DepthValidator<'a> {
    fn new(stmt: &'a Statement) -> Self {
        Self {
            stmts: vec![stmt],
            queries: Vec::new(),
            set_exprs: Vec::new(),
            factors: Vec::new(),
            exprs: Vec::new(),
        }
    }

    fn push_twj(&mut self, twj: &'a TableWithJoins) {
        self.factors.push(&twj.relation);
        for join in &twj.joins {
            self.factors.push(&join.relation);
            match &join.join_operator {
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

    fn push_select_items(&mut self, items: &'a [SelectItem]) {
        for item in items {
            match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                    self.exprs.push(e);
                }
                SelectItem::QualifiedWildcard(_, opts) | SelectItem::Wildcard(opts) => {
                    if let Some(rep) = &opts.opt_replace {
                        for el in &rep.items {
                            self.exprs.push(&el.expr);
                        }
                    }
                }
            }
        }
    }

    fn push_order_by_expr(&mut self, obe: &'a ast::OrderByExpr) {
        self.exprs.push(&obe.expr);
        if let Some(wf) = &obe.with_fill {
            if let Some(e) = &wf.from {
                self.exprs.push(e);
            }
            if let Some(e) = &wf.to {
                self.exprs.push(e);
            }
            if let Some(e) = &wf.step {
                self.exprs.push(e);
            }
        }
    }

    fn push_order_by(&mut self, ob: &'a OrderBy) {
        for obe in &ob.exprs {
            self.push_order_by_expr(obe);
        }
        if let Some(interp) = &ob.interpolate {
            if let Some(exprs) = &interp.exprs {
                for ie in exprs {
                    if let Some(e) = &ie.expr {
                        self.exprs.push(e);
                    }
                }
            }
        }
    }

    fn push_fn_arg(&mut self, arg: &'a FunctionArg) {
        match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
            | FunctionArg::Named {
                arg: FunctionArgExpr::Expr(e),
                ..
            } => self.exprs.push(e),
            FunctionArg::ExprNamed { name, arg, .. } => {
                self.exprs.push(name);
                if let FunctionArgExpr::Expr(e) = arg {
                    self.exprs.push(e);
                }
            }
            _ => {}
        }
    }

    fn push_fn_args(&mut self, args: &'a FunctionArguments) {
        match args {
            FunctionArguments::None => {}
            FunctionArguments::Subquery(q) => self.queries.push(q),
            FunctionArguments::List(list) => {
                for arg in &list.args {
                    self.push_fn_arg(arg);
                }
                for clause in &list.clauses {
                    match clause {
                        ast::FunctionArgumentClause::OrderBy(obes) => {
                            for obe in obes {
                                self.push_order_by_expr(obe);
                            }
                        }
                        ast::FunctionArgumentClause::Limit(e) => self.exprs.push(e),
                        ast::FunctionArgumentClause::OnOverflow(
                            ast::ListAggOnOverflow::Truncate {
                                filler: Some(e), ..
                            },
                        ) => self.exprs.push(e),
                        ast::FunctionArgumentClause::Having(ast::HavingBound(_, e)) => {
                            self.exprs.push(e);
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    fn push_window_spec(&mut self, spec: &'a ast::WindowSpec) {
        for e in &spec.partition_by {
            self.exprs.push(e);
        }
        for obe in &spec.order_by {
            self.push_order_by_expr(obe);
        }
        if let Some(wf) = &spec.window_frame {
            match &wf.start_bound {
                ast::WindowFrameBound::Preceding(Some(e))
                | ast::WindowFrameBound::Following(Some(e)) => self.exprs.push(e),
                _ => {}
            }
            if let Some(
                ast::WindowFrameBound::Preceding(Some(e))
                | ast::WindowFrameBound::Following(Some(e)),
            ) = &wf.end_bound
            {
                self.exprs.push(e);
            }
        }
    }

    fn push_function(&mut self, f: &'a ast::Function) {
        self.push_fn_args(&f.parameters);
        self.push_fn_args(&f.args);
        if let Some(filter) = &f.filter {
            self.exprs.push(filter);
        }
        if let Some(WindowType::WindowSpec(spec)) = &f.over {
            self.push_window_spec(spec);
        }
        for obe in &f.within_group {
            self.push_order_by_expr(obe);
        }
    }

    fn push_on_insert(&mut self, on: &'a ast::OnInsert) {
        match on {
            ast::OnInsert::DuplicateKeyUpdate(assigns) => {
                for a in assigns {
                    self.exprs.push(&a.value);
                }
            }
            ast::OnInsert::OnConflict(oc) => {
                if let ast::OnConflictAction::DoUpdate(du) = &oc.action {
                    for a in &du.assignments {
                        self.exprs.push(&a.value);
                    }
                    if let Some(sel) = &du.selection {
                        self.exprs.push(sel);
                    }
                }
            }
            _ => {}
        }
    }

    fn push_col_option(&mut self, opt: &'a ast::ColumnOption) {
        match opt {
            ast::ColumnOption::Default(e)
            | ast::ColumnOption::Materialized(e)
            | ast::ColumnOption::Alias(e)
            | ast::ColumnOption::Check(e)
            | ast::ColumnOption::OnUpdate(e) => self.exprs.push(e),
            ast::ColumnOption::Ephemeral(Some(e))
            | ast::ColumnOption::Generated {
                generation_expr: Some(e),
                ..
            } => self.exprs.push(e),
            _ => {}
        }
    }

    fn push_partition(&mut self, p: &'a ast::Partition) {
        match p {
            ast::Partition::Identifier(_) => {}
            ast::Partition::Expr(e) | ast::Partition::Part(e) => self.exprs.push(e),
            ast::Partition::Partitions(v) => {
                for e in v {
                    self.exprs.push(e);
                }
            }
        }
    }

    fn push_seq_option(&mut self, so: &'a ast::SequenceOptions) {
        match so {
            ast::SequenceOptions::IncrementBy(e, _)
            | ast::SequenceOptions::StartWith(e, _)
            | ast::SequenceOptions::Cache(e)
            | ast::SequenceOptions::MinValue(Some(e))
            | ast::SequenceOptions::MaxValue(Some(e)) => self.exprs.push(e),
            ast::SequenceOptions::MinValue(None)
            | ast::SequenceOptions::MaxValue(None)
            | ast::SequenceOptions::Cycle(_) => {}
        }
    }

    fn validate(mut self, max_unbalanced: usize) -> Result<()> {
        loop {
            if let Some(st) = self.stmts.pop() {
                match st {
                    Statement::Query(q) => self.queries.push(q),
                    Statement::Explain { statement, .. }
                    | Statement::Prepare { statement, .. } => self.stmts.push(statement),
                    Statement::CreateView { query, .. }
                    | Statement::AlterView { query, .. }
                    | Statement::Unload { query, .. } => self.queries.push(query),
                    Statement::Directory { source, .. } => self.queries.push(source),
                    Statement::Cache { query: Some(q), .. } => self.queries.push(q),
                    Statement::CreateTable(ct) => {
                        if let Some(q) = &ct.query {
                            self.queries.push(q);
                        }
                        for col in &ct.columns {
                            for co in &col.options {
                                self.push_col_option(&co.option);
                            }
                        }
                        for c in &ct.constraints {
                            if let ast::TableConstraint::Check { expr, .. } = c {
                                self.exprs.push(expr);
                            }
                        }
                        if let Some(pk) = &ct.primary_key {
                            self.exprs.push(pk);
                        }
                        if let Some(ob) = &ct.order_by {
                            match ob {
                                ast::OneOrManyWithParens::One(e) => self.exprs.push(e),
                                ast::OneOrManyWithParens::Many(v) => {
                                    for e in v {
                                        self.exprs.push(e);
                                    }
                                }
                            }
                        }
                        if let Some(pb) = &ct.partition_by {
                            self.exprs.push(pb);
                        }
                        if let Some(cb) = &ct.clustered_by {
                            if let Some(sb) = &cb.sorted_by {
                                for obe in sb {
                                    self.push_order_by_expr(obe);
                                }
                            }
                        }
                    }
                    Statement::Insert(ins) => {
                        if let Some(q) = &ins.source {
                            self.queries.push(q);
                        }
                        if let Some(on) = &ins.on {
                            self.push_on_insert(on);
                        }
                        if let Some(ret) = &ins.returning {
                            self.push_select_items(ret);
                        }
                        if let Some(parts) = &ins.partitioned {
                            for e in parts {
                                self.exprs.push(e);
                            }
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
                            self.exprs.push(&a.value);
                        }
                        if let Some(s) = selection {
                            self.exprs.push(s);
                        }
                        if let Some(ret) = returning {
                            self.push_select_items(ret);
                        }
                    }
                    Statement::Delete(del) => {
                        let twjs = match &del.from {
                            ast::FromTable::WithFromKeyword(v)
                            | ast::FromTable::WithoutKeyword(v) => v,
                        };
                        for twj in twjs {
                            self.push_twj(twj);
                        }
                        if let Some(using) = &del.using {
                            for twj in using {
                                self.push_twj(twj);
                            }
                        }
                        if let Some(s) = &del.selection {
                            self.exprs.push(s);
                        }
                        if let Some(ret) = &del.returning {
                            self.push_select_items(ret);
                        }
                        for obe in &del.order_by {
                            self.push_order_by_expr(obe);
                        }
                        if let Some(lim) = &del.limit {
                            self.exprs.push(lim);
                        }
                    }
                    Statement::Merge {
                        table,
                        source,
                        on,
                        clauses,
                        ..
                    } => {
                        self.factors.push(table);
                        self.factors.push(source);
                        self.exprs.push(on);
                        for clause in clauses {
                            if let Some(p) = &clause.predicate {
                                self.exprs.push(p);
                            }
                            match &clause.action {
                                ast::MergeAction::Insert(ins) => {
                                    if let ast::MergeInsertKind::Values(v) = &ins.kind {
                                        for row in &v.rows {
                                            for e in row {
                                                self.exprs.push(e);
                                            }
                                        }
                                    }
                                }
                                ast::MergeAction::Update { assignments } => {
                                    for a in assignments {
                                        self.exprs.push(&a.value);
                                    }
                                }
                                ast::MergeAction::Delete => {}
                            }
                        }
                    }
                    Statement::CreatePolicy {
                        using, with_check, ..
                    } => {
                        if let Some(u) = using {
                            self.exprs.push(u);
                        }
                        if let Some(wc) = with_check {
                            self.exprs.push(wc);
                        }
                    }
                    Statement::AlterPolicy {
                        operation:
                            ast::AlterPolicyOperation::Apply {
                                using, with_check, ..
                            },
                        ..
                    } => {
                        if let Some(u) = using {
                            self.exprs.push(u);
                        }
                        if let Some(wc) = with_check {
                            self.exprs.push(wc);
                        }
                    }
                    Statement::CreateProcedure { body, .. } => {
                        for s in body {
                            self.stmts.push(s);
                        }
                    }
                    Statement::CreateTrigger {
                        condition: Some(c), ..
                    } => self.exprs.push(c),
                    Statement::CreateFunction(cf) => {
                        if let Some(args) = &cf.args {
                            for a in args {
                                if let Some(d) = &a.default_expr {
                                    self.exprs.push(d);
                                }
                            }
                        }
                        if let Some(body) = &cf.function_body {
                            match body {
                                ast::CreateFunctionBody::AsBeforeOptions(e)
                                | ast::CreateFunctionBody::AsAfterOptions(e)
                                | ast::CreateFunctionBody::Return(e) => self.exprs.push(e),
                            }
                        }
                    }
                    Statement::CreateMacro {
                        args, definition, ..
                    } => {
                        if let Some(args) = args {
                            for a in args {
                                if let Some(d) = &a.default_expr {
                                    self.exprs.push(d);
                                }
                            }
                        }
                        match definition {
                            ast::MacroDefinition::Expr(e) => self.exprs.push(e),
                            ast::MacroDefinition::Table(q) => self.queries.push(q),
                        }
                    }
                    Statement::CreateIndex(ci) => {
                        for obe in &ci.columns {
                            self.push_order_by_expr(obe);
                        }
                        for e in &ci.with {
                            self.exprs.push(e);
                        }
                        if let Some(p) = &ci.predicate {
                            self.exprs.push(p);
                        }
                    }
                    Statement::Copy {
                        source: ast::CopySource::Query(q),
                        ..
                    } => self.queries.push(q),
                    Statement::Declare { stmts } => {
                        for d in stmts {
                            if let Some(q) = &d.for_query {
                                self.queries.push(q);
                            }
                            if let Some(a) = &d.assignment {
                                match a {
                                    ast::DeclareAssignment::Expr(e)
                                    | ast::DeclareAssignment::Default(e)
                                    | ast::DeclareAssignment::DuckAssignment(e)
                                    | ast::DeclareAssignment::For(e)
                                    | ast::DeclareAssignment::MsSqlAssignment(e) => {
                                        self.exprs.push(e)
                                    }
                                }
                            }
                        }
                    }
                    Statement::Call(f) => self.push_function(f),
                    Statement::Assert { condition, message } => {
                        self.exprs.push(condition);
                        if let Some(m) = message {
                            self.exprs.push(m);
                        }
                    }
                    Statement::Execute {
                        parameters, using, ..
                    } => {
                        for e in parameters {
                            self.exprs.push(e);
                        }
                        for e in using {
                            self.exprs.push(e);
                        }
                    }
                    Statement::SetVariable { value, .. } => {
                        for e in value {
                            self.exprs.push(e);
                        }
                    }
                    Statement::SetTimeZone { value, .. } => self.exprs.push(value),
                    Statement::Analyze {
                        partitions: Some(parts),
                        ..
                    }
                    | Statement::Truncate {
                        partitions: Some(parts),
                        ..
                    }
                    | Statement::LoadData {
                        partitioned: Some(parts),
                        ..
                    } => {
                        for e in parts {
                            self.exprs.push(e);
                        }
                    }
                    Statement::AttachDatabase {
                        database_file_name, ..
                    } => self.exprs.push(database_file_name),
                    Statement::CreateRole {
                        connection_limit,
                        valid_until,
                        password,
                        ..
                    } => {
                        if let Some(e) = connection_limit {
                            self.exprs.push(e);
                        }
                        if let Some(e) = valid_until {
                            self.exprs.push(e);
                        }
                        if let Some(ast::Password::Password(e)) = password {
                            self.exprs.push(e);
                        }
                    }
                    Statement::AlterTable { operations, .. } => {
                        for op in operations {
                            match op {
                                ast::AlterTableOperation::AddConstraint(
                                    ast::TableConstraint::Check { expr, .. },
                                ) => self.exprs.push(expr),
                                ast::AlterTableOperation::AddColumn { column_def, .. } => {
                                    for co in &column_def.options {
                                        self.push_col_option(&co.option);
                                    }
                                }
                                ast::AlterTableOperation::AddProjection { select, .. } => {
                                    self.push_select_items(&select.projection);
                                    if let Some(ob) = &select.order_by {
                                        self.push_order_by(ob);
                                    }
                                    if let Some(GroupByExpr::Expressions(exprs, _)) =
                                        &select.group_by
                                    {
                                        for e in exprs {
                                            self.exprs.push(e);
                                        }
                                    }
                                }
                                ast::AlterTableOperation::AttachPartition { partition }
                                | ast::AlterTableOperation::DetachPartition { partition }
                                | ast::AlterTableOperation::FreezePartition { partition, .. }
                                | ast::AlterTableOperation::UnfreezePartition {
                                    partition, ..
                                } => self.push_partition(partition),
                                ast::AlterTableOperation::RenamePartitions {
                                    old_partitions,
                                    new_partitions,
                                } => {
                                    for e in old_partitions {
                                        self.exprs.push(e);
                                    }
                                    for e in new_partitions {
                                        self.exprs.push(e);
                                    }
                                }
                                ast::AlterTableOperation::AddPartitions {
                                    new_partitions, ..
                                } => {
                                    for p in new_partitions {
                                        self.push_partition(p);
                                    }
                                }
                                ast::AlterTableOperation::DropPartitions { partitions, .. } => {
                                    for e in partitions {
                                        self.exprs.push(e);
                                    }
                                }
                                ast::AlterTableOperation::ChangeColumn { options, .. }
                                | ast::AlterTableOperation::ModifyColumn { options, .. } => {
                                    for opt in options {
                                        self.push_col_option(opt);
                                    }
                                }
                                ast::AlterTableOperation::ClusterBy { exprs } => {
                                    for e in exprs {
                                        self.exprs.push(e);
                                    }
                                }
                                ast::AlterTableOperation::AlterColumn { op, .. } => match op {
                                    ast::AlterColumnOperation::SetDefault { value } => {
                                        self.exprs.push(value);
                                    }
                                    ast::AlterColumnOperation::SetDataType {
                                        using: Some(e),
                                        ..
                                    } => {
                                        self.exprs.push(e);
                                    }
                                    ast::AlterColumnOperation::AddGenerated {
                                        sequence_options: Some(opts),
                                        ..
                                    } => {
                                        for so in opts {
                                            self.push_seq_option(so);
                                        }
                                    }
                                    ast::AlterColumnOperation::SetNotNull
                                    | ast::AlterColumnOperation::DropNotNull
                                    | ast::AlterColumnOperation::DropDefault
                                    | ast::AlterColumnOperation::SetDataType { using: None, .. }
                                    | ast::AlterColumnOperation::AddGenerated {
                                        sequence_options: None,
                                        ..
                                    } => {}
                                },
                                _ => {}
                            }
                        }
                    }
                    _ => {}
                }
                continue;
            }
            if let Some(q) = self.queries.pop() {
                if let Some(with) = &q.with {
                    for cte in &with.cte_tables {
                        self.queries.push(&cte.query);
                    }
                }
                self.set_exprs.push((&q.body, 0));
                if let Some(ob) = &q.order_by {
                    self.push_order_by(ob);
                }
                if let Some(lim) = &q.limit {
                    self.exprs.push(lim);
                }
                for e in &q.limit_by {
                    self.exprs.push(e);
                }
                if let Some(off) = &q.offset {
                    self.exprs.push(&off.value);
                }
                if let Some(fetch) = &q.fetch {
                    if let Some(qty) = &fetch.quantity {
                        self.exprs.push(qty);
                    }
                }
                continue;
            }
            if let Some((se, depth)) = self.set_exprs.pop() {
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
                                other => self.set_exprs.push((other, depth + 1)),
                            }
                        }
                    }
                    SetExpr::SetOperation { left, right, .. } => {
                        self.set_exprs.push((right, depth + 1));
                        self.set_exprs.push((left, depth + 1));
                    }
                    SetExpr::Query(q) => self.queries.push(q),
                    SetExpr::Select(sel) => {
                        if let Some(ast::Distinct::On(exprs)) = &sel.distinct {
                            for e in exprs {
                                self.exprs.push(e);
                            }
                        }
                        if let Some(top) = &sel.top {
                            if let Some(ast::TopQuantity::Expr(e)) = &top.quantity {
                                self.exprs.push(e);
                            }
                        }
                        self.push_select_items(&sel.projection);
                        for twj in &sel.from {
                            self.push_twj(twj);
                        }
                        for lv in &sel.lateral_views {
                            self.exprs.push(&lv.lateral_view);
                        }
                        if let Some(p) = &sel.prewhere {
                            self.exprs.push(p);
                        }
                        if let Some(s) = &sel.selection {
                            self.exprs.push(s);
                        }
                        if let GroupByExpr::Expressions(exprs, _) = &sel.group_by {
                            for e in exprs {
                                self.exprs.push(e);
                            }
                        }
                        for e in &sel.cluster_by {
                            self.exprs.push(e);
                        }
                        for e in &sel.distribute_by {
                            self.exprs.push(e);
                        }
                        for e in &sel.sort_by {
                            self.exprs.push(e);
                        }
                        if let Some(h) = &sel.having {
                            self.exprs.push(h);
                        }
                        for nw in &sel.named_window {
                            if let ast::NamedWindowExpr::WindowSpec(spec) = &nw.1 {
                                self.push_window_spec(spec);
                            }
                        }
                        if let Some(q) = &sel.qualify {
                            self.exprs.push(q);
                        }
                        if let Some(cb) = &sel.connect_by {
                            self.exprs.push(&cb.condition);
                            for r in &cb.relationships {
                                self.exprs.push(r);
                            }
                        }
                    }
                    SetExpr::Insert(st) | SetExpr::Update(st) => self.stmts.push(st),
                    SetExpr::Values(v) => {
                        for row in &v.rows {
                            for e in row {
                                self.exprs.push(e);
                            }
                        }
                    }
                    SetExpr::Table(_) => {}
                }
                continue;
            }
            if let Some(tf) = self.factors.pop() {
                match tf {
                    TableFactor::Derived { subquery, .. } => self.queries.push(subquery),
                    TableFactor::NestedJoin {
                        table_with_joins, ..
                    } => self.push_twj(table_with_joins),
                    TableFactor::Pivot {
                        table,
                        aggregate_functions,
                        value_source,
                        default_on_null,
                        ..
                    } => {
                        self.factors.push(table);
                        for af in aggregate_functions {
                            self.exprs.push(&af.expr);
                        }
                        match value_source {
                            PivotValueSource::List(items) => {
                                for item in items {
                                    self.exprs.push(&item.expr);
                                }
                            }
                            PivotValueSource::Any(obes) => {
                                for obe in obes {
                                    self.push_order_by_expr(obe);
                                }
                            }
                            PivotValueSource::Subquery(q) => self.queries.push(q),
                        }
                        if let Some(e) = default_on_null {
                            self.exprs.push(e);
                        }
                    }
                    TableFactor::Unpivot { table, .. } => {
                        self.factors.push(table);
                    }
                    TableFactor::MatchRecognize {
                        table,
                        partition_by,
                        order_by,
                        measures,
                        symbols,
                        ..
                    } => {
                        self.factors.push(table);
                        for e in partition_by {
                            self.exprs.push(e);
                        }
                        for obe in order_by {
                            self.push_order_by_expr(obe);
                        }
                        for m in measures {
                            self.exprs.push(&m.expr);
                        }
                        for s in symbols {
                            self.exprs.push(&s.definition);
                        }
                    }
                    TableFactor::Table {
                        args,
                        with_hints,
                        version,
                        json_path,
                        ..
                    } => {
                        if let Some(targs) = args {
                            for arg in &targs.args {
                                self.push_fn_arg(arg);
                            }
                        }
                        for h in with_hints {
                            self.exprs.push(h);
                        }
                        if let Some(ast::TableVersion::ForSystemTimeAsOf(e)) = version {
                            self.exprs.push(e);
                        }
                        if let Some(jp) = json_path {
                            for elem in &jp.path {
                                if let ast::JsonPathElem::Bracket { key } = elem {
                                    self.exprs.push(key);
                                }
                            }
                        }
                    }
                    TableFactor::TableFunction { expr, .. } => self.exprs.push(expr),
                    TableFactor::UNNEST { array_exprs, .. } => {
                        for e in array_exprs {
                            self.exprs.push(e);
                        }
                    }
                    TableFactor::Function { args, .. } => {
                        for arg in args {
                            self.push_fn_arg(arg);
                        }
                    }
                    TableFactor::JsonTable { json_expr, .. }
                    | TableFactor::OpenJsonTable { json_expr, .. } => {
                        self.exprs.push(json_expr);
                    }
                }
                continue;
            }
            if let Some(e) = self.exprs.pop() {
                match e {
                    Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
                        self.queries.push(q);
                    }
                    Expr::InSubquery { expr, subquery, .. } => {
                        self.exprs.push(expr);
                        self.queries.push(subquery);
                    }
                    Expr::BinaryOp { left, right, .. }
                    | Expr::IsDistinctFrom(left, right)
                    | Expr::IsNotDistinctFrom(left, right)
                    | Expr::AnyOp { left, right, .. }
                    | Expr::AllOp { left, right, .. } => {
                        self.exprs.push(right);
                        self.exprs.push(left);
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
                    | Expr::OuterJoin(expr)
                    | Expr::Prior(expr)
                    | Expr::Named { expr, .. } => self.exprs.push(expr),
                    Expr::JsonAccess { value, path } => {
                        self.exprs.push(value);
                        for elem in &path.path {
                            if let ast::JsonPathElem::Bracket { key } = elem {
                                self.exprs.push(key);
                            }
                        }
                    }
                    Expr::Convert { expr, styles, .. } => {
                        self.exprs.push(expr);
                        for s in styles {
                            self.exprs.push(s);
                        }
                    }
                    Expr::InList { expr, list, .. } => {
                        self.exprs.push(expr);
                        for item in list {
                            self.exprs.push(item);
                        }
                    }
                    Expr::InUnnest {
                        expr, array_expr, ..
                    } => {
                        self.exprs.push(expr);
                        self.exprs.push(array_expr);
                    }
                    Expr::Between {
                        expr, low, high, ..
                    } => {
                        self.exprs.push(expr);
                        self.exprs.push(low);
                        self.exprs.push(high);
                    }
                    Expr::Like { expr, pattern, .. }
                    | Expr::ILike { expr, pattern, .. }
                    | Expr::SimilarTo { expr, pattern, .. }
                    | Expr::RLike { expr, pattern, .. }
                    | Expr::Position {
                        expr,
                        r#in: pattern,
                    } => {
                        self.exprs.push(expr);
                        self.exprs.push(pattern);
                    }
                    Expr::AtTimeZone {
                        timestamp,
                        time_zone,
                    } => {
                        self.exprs.push(timestamp);
                        self.exprs.push(time_zone);
                    }
                    Expr::Substring {
                        expr,
                        substring_from,
                        substring_for,
                        ..
                    } => {
                        self.exprs.push(expr);
                        if let Some(sub) = substring_from {
                            self.exprs.push(sub);
                        }
                        if let Some(sub) = substring_for {
                            self.exprs.push(sub);
                        }
                    }
                    Expr::Trim {
                        expr,
                        trim_what,
                        trim_characters,
                        ..
                    } => {
                        self.exprs.push(expr);
                        if let Some(w) = trim_what {
                            self.exprs.push(w);
                        }
                        if let Some(chars) = trim_characters {
                            for c in chars {
                                self.exprs.push(c);
                            }
                        }
                    }
                    Expr::Overlay {
                        expr,
                        overlay_what,
                        overlay_from,
                        overlay_for,
                    } => {
                        self.exprs.push(expr);
                        self.exprs.push(overlay_what);
                        self.exprs.push(overlay_from);
                        if let Some(o) = overlay_for {
                            self.exprs.push(o);
                        }
                    }
                    Expr::Case {
                        operand,
                        conditions,
                        results,
                        else_result,
                    } => {
                        if let Some(op) = operand {
                            self.exprs.push(op);
                        }
                        for c in conditions {
                            self.exprs.push(c);
                        }
                        for r in results {
                            self.exprs.push(r);
                        }
                        if let Some(el) = else_result {
                            self.exprs.push(el);
                        }
                    }
                    Expr::Tuple(items) | Expr::Struct { values: items, .. } => {
                        for item in items {
                            self.exprs.push(item);
                        }
                    }
                    Expr::Array(a) => {
                        for item in &a.elem {
                            self.exprs.push(item);
                        }
                    }
                    Expr::GroupingSets(v) | Expr::Cube(v) | Expr::Rollup(v) => {
                        for group in v {
                            for item in group {
                                self.exprs.push(item);
                            }
                        }
                    }
                    Expr::Function(f) => self.push_function(f),
                    Expr::Method(m) => {
                        self.exprs.push(&m.expr);
                        for f in &m.method_chain {
                            self.push_function(f);
                        }
                    }
                    Expr::Lambda(l) => self.exprs.push(&l.body),
                    Expr::Subscript { expr, subscript } => {
                        self.exprs.push(expr);
                        match subscript.as_ref() {
                            Subscript::Index { index } => self.exprs.push(index),
                            Subscript::Slice {
                                lower_bound,
                                upper_bound,
                                stride,
                            } => {
                                if let Some(b) = lower_bound {
                                    self.exprs.push(b);
                                }
                                if let Some(b) = upper_bound {
                                    self.exprs.push(b);
                                }
                                if let Some(b) = stride {
                                    self.exprs.push(b);
                                }
                            }
                        }
                    }
                    Expr::MapAccess { column, keys } => {
                        self.exprs.push(column);
                        for k in keys {
                            self.exprs.push(&k.key);
                        }
                    }
                    Expr::Dictionary(fields) => {
                        for d in fields {
                            self.exprs.push(&d.value);
                        }
                    }
                    Expr::Map(m) => {
                        for entry in &m.entries {
                            self.exprs.push(&entry.key);
                            self.exprs.push(&entry.value);
                        }
                    }
                    Expr::Interval(i) => self.exprs.push(&i.value),
                    Expr::Identifier(_)
                    | Expr::CompoundIdentifier(_)
                    | Expr::Value(_)
                    | Expr::IntroducedString { .. }
                    | Expr::TypedString { .. }
                    | Expr::MatchAgainst { .. }
                    | Expr::Wildcard(_)
                    | Expr::QualifiedWildcard(_, _) => {}
                }
                continue;
            }
            break;
        }
        Ok(())
    }
}

/// Iteratively enforce `max_unbalanced` across every `Query` / `SetExpr` in
/// `statement`, matching `Planner::set_expr_to_plan`'s flattening of contiguous
/// same-`all` `UNION`s. Returns SQLSTATE `54001` on exceed.
pub(crate) fn validate_set_op_depth(stmt: &Statement, max_unbalanced: usize) -> Result<()> {
    DepthValidator::new(stmt).validate(max_unbalanced)
}

struct CloneEngine<'a> {
    tasks: Vec<CloneTask<'a>>,
    stmts: Vec<Statement>,
    queries: Vec<Query>,
    set_exprs: Vec<SetExpr>,
    factors: Vec<TableFactor>,
    exprs: Vec<Expr>,
}

enum CloneTask<'a> {
    Stmt(&'a Statement),
    BuildStmt(&'a Statement),
    Query(&'a Query),
    BuildQuery(&'a Query),
    SetExpr(&'a SetExpr),
    BuildSetOp {
        op: SetOperator,
        set_quantifier: SetQuantifier,
    },
    BuildSetQuery,
    BuildSetInsert,
    BuildSetUpdate,
    BuildValues(&'a ast::Values),
    BuildSelect(&'a Select),
    Factor(&'a TableFactor),
    BuildFactor(&'a TableFactor),
    Expr(&'a Expr),
    BuildExpr(&'a Expr),
}

impl<'a> CloneEngine<'a> {
    const fn new() -> Self {
        Self {
            tasks: Vec::new(),
            stmts: Vec::new(),
            queries: Vec::new(),
            set_exprs: Vec::new(),
            factors: Vec::new(),
            exprs: Vec::new(),
        }
    }

    fn pop_stmt(&mut self) -> Statement {
        let Some(s) = self.stmts.pop() else {
            unreachable!("clone engine missing statement")
        };
        s
    }

    fn pop_query(&mut self) -> Query {
        let Some(q) = self.queries.pop() else {
            unreachable!("clone engine missing query")
        };
        q
    }

    fn pop_set_expr(&mut self) -> SetExpr {
        let Some(se) = self.set_exprs.pop() else {
            unreachable!("clone engine missing set_expr")
        };
        se
    }

    fn pop_factor(&mut self) -> TableFactor {
        let Some(tf) = self.factors.pop() else {
            unreachable!("clone engine missing table_factor")
        };
        tf
    }

    fn pop_expr(&mut self) -> Expr {
        let Some(e) = self.exprs.pop() else {
            unreachable!("clone engine missing expr")
        };
        e
    }

    fn push_twj(&mut self, twj: &'a TableWithJoins) {
        self.tasks.push(CloneTask::Factor(&twj.relation));
        for j in &twj.joins {
            self.tasks.push(CloneTask::Factor(&j.relation));
            match &j.join_operator {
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
                        self.tasks.push(CloneTask::Expr(e));
                    }
                }
                JoinOperator::AsOf {
                    match_condition,
                    constraint,
                } => {
                    self.tasks.push(CloneTask::Expr(match_condition));
                    if let JoinConstraint::On(e) = constraint {
                        self.tasks.push(CloneTask::Expr(e));
                    }
                }
                JoinOperator::CrossJoin | JoinOperator::CrossApply | JoinOperator::OuterApply => {}
            }
        }
    }

    fn pop_join_constraint(&mut self, c: &JoinConstraint) -> JoinConstraint {
        match c {
            JoinConstraint::On(_) => JoinConstraint::On(self.pop_expr()),
            other => other.clone(),
        }
    }

    fn pop_join_operator(&mut self, op: &JoinOperator) -> JoinOperator {
        match op {
            JoinOperator::Inner(c) => JoinOperator::Inner(self.pop_join_constraint(c)),
            JoinOperator::LeftOuter(c) => JoinOperator::LeftOuter(self.pop_join_constraint(c)),
            JoinOperator::RightOuter(c) => JoinOperator::RightOuter(self.pop_join_constraint(c)),
            JoinOperator::FullOuter(c) => JoinOperator::FullOuter(self.pop_join_constraint(c)),
            JoinOperator::Semi(c) => JoinOperator::Semi(self.pop_join_constraint(c)),
            JoinOperator::LeftSemi(c) => JoinOperator::LeftSemi(self.pop_join_constraint(c)),
            JoinOperator::RightSemi(c) => JoinOperator::RightSemi(self.pop_join_constraint(c)),
            JoinOperator::Anti(c) => JoinOperator::Anti(self.pop_join_constraint(c)),
            JoinOperator::LeftAnti(c) => JoinOperator::LeftAnti(self.pop_join_constraint(c)),
            JoinOperator::RightAnti(c) => JoinOperator::RightAnti(self.pop_join_constraint(c)),
            JoinOperator::AsOf { constraint, .. } => JoinOperator::AsOf {
                match_condition: self.pop_expr(),
                constraint: self.pop_join_constraint(constraint),
            },
            other => other.clone(),
        }
    }

    fn pop_twj(&mut self, twj: &TableWithJoins) -> TableWithJoins {
        let relation = self.pop_factor();
        let joins = twj
            .joins
            .iter()
            .map(|j| ast::Join {
                relation: self.pop_factor(),
                global: j.global,
                join_operator: self.pop_join_operator(&j.join_operator),
            })
            .collect();
        TableWithJoins { relation, joins }
    }

    fn push_select_items(&mut self, items: &'a [SelectItem]) {
        for item in items {
            match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                    self.tasks.push(CloneTask::Expr(e));
                }
                SelectItem::QualifiedWildcard(_, opts) | SelectItem::Wildcard(opts) => {
                    if let Some(rep) = &opts.opt_replace {
                        for el in &rep.items {
                            self.tasks.push(CloneTask::Expr(&el.expr));
                        }
                    }
                }
            }
        }
    }

    fn pop_wildcard_opts(&mut self, opts: &ast::WildcardAdditionalOptions) -> ast::WildcardAdditionalOptions {
        ast::WildcardAdditionalOptions {
            wildcard_token: opts.wildcard_token.clone(),
            opt_ilike: opts.opt_ilike.clone(),
            opt_exclude: opts.opt_exclude.clone(),
            opt_except: opts.opt_except.clone(),
            opt_replace: opts.opt_replace.as_ref().map(|rep| ast::ReplaceSelectItem {
                items: rep
                    .items
                    .iter()
                    .map(|el| {
                        Box::new(ast::ReplaceSelectElement {
                            expr: self.pop_expr(),
                            column_name: el.column_name.clone(),
                            as_keyword: el.as_keyword,
                        })
                    })
                    .collect(),
            }),
            opt_rename: opts.opt_rename.clone(),
        }
    }

    fn pop_select_items(&mut self, items: &[SelectItem]) -> Vec<SelectItem> {
        items
            .iter()
            .map(|item| match item {
                SelectItem::UnnamedExpr(_) => SelectItem::UnnamedExpr(self.pop_expr()),
                SelectItem::ExprWithAlias { alias, .. } => SelectItem::ExprWithAlias {
                    expr: self.pop_expr(),
                    alias: alias.clone(),
                },
                SelectItem::QualifiedWildcard(n, opts) => {
                    SelectItem::QualifiedWildcard(n.clone(), self.pop_wildcard_opts(opts))
                }
                SelectItem::Wildcard(opts) => SelectItem::Wildcard(self.pop_wildcard_opts(opts)),
            })
            .collect()
    }

    fn push_order_by_expr(&mut self, obe: &'a ast::OrderByExpr) {
        self.tasks.push(CloneTask::Expr(&obe.expr));
        if let Some(wf) = &obe.with_fill {
            if let Some(e) = &wf.from {
                self.tasks.push(CloneTask::Expr(e));
            }
            if let Some(e) = &wf.to {
                self.tasks.push(CloneTask::Expr(e));
            }
            if let Some(e) = &wf.step {
                self.tasks.push(CloneTask::Expr(e));
            }
        }
    }

    fn pop_order_by_expr(&mut self, obe: &ast::OrderByExpr) -> ast::OrderByExpr {
        let expr = self.pop_expr();
        let with_fill = obe.with_fill.as_ref().map(|wf| ast::WithFill {
            from: wf.from.as_ref().map(|_| self.pop_expr()),
            to: wf.to.as_ref().map(|_| self.pop_expr()),
            step: wf.step.as_ref().map(|_| self.pop_expr()),
        });
        ast::OrderByExpr {
            expr,
            asc: obe.asc,
            nulls_first: obe.nulls_first,
            with_fill,
        }
    }

    fn push_order_by(&mut self, ob: &'a OrderBy) {
        for obe in &ob.exprs {
            self.push_order_by_expr(obe);
        }
        if let Some(interp) = &ob.interpolate {
            if let Some(exprs) = &interp.exprs {
                for ie in exprs {
                    if let Some(e) = &ie.expr {
                        self.tasks.push(CloneTask::Expr(e));
                    }
                }
            }
        }
    }

    fn pop_order_by(&mut self, ob: &OrderBy) -> OrderBy {
        let exprs = ob.exprs.iter().map(|obe| self.pop_order_by_expr(obe)).collect();
        let interpolate = ob.interpolate.as_ref().map(|interp| ast::Interpolate {
            exprs: interp.exprs.as_ref().map(|ies| {
                ies.iter()
                    .map(|ie| ast::InterpolateExpr {
                        column: ie.column.clone(),
                        expr: ie.expr.as_ref().map(|_| self.pop_expr()),
                    })
                    .collect()
            }),
        });
        OrderBy { exprs, interpolate }
    }

    fn push_fn_arg(&mut self, arg: &'a FunctionArg) {
        match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
            | FunctionArg::Named {
                arg: FunctionArgExpr::Expr(e),
                ..
            } => self.tasks.push(CloneTask::Expr(e)),
            FunctionArg::ExprNamed { name, arg, .. } => {
                self.tasks.push(CloneTask::Expr(name));
                if let FunctionArgExpr::Expr(e) = arg {
                    self.tasks.push(CloneTask::Expr(e));
                }
            }
            _ => {}
        }
    }

    fn pop_fn_arg(&mut self, arg: &FunctionArg) -> FunctionArg {
        match arg {
            FunctionArg::Unnamed(ae) => FunctionArg::Unnamed(match ae {
                FunctionArgExpr::Expr(_) => FunctionArgExpr::Expr(self.pop_expr()),
                other => other.clone(),
            }),
            FunctionArg::Named {
                name,
                arg: ae,
                operator,
            } => FunctionArg::Named {
                name: name.clone(),
                arg: match ae {
                    FunctionArgExpr::Expr(_) => FunctionArgExpr::Expr(self.pop_expr()),
                    other => other.clone(),
                },
                operator: operator.clone(),
            },
            FunctionArg::ExprNamed {
                arg: ae, operator, ..
            } => FunctionArg::ExprNamed {
                name: self.pop_expr(),
                arg: match ae {
                    FunctionArgExpr::Expr(_) => FunctionArgExpr::Expr(self.pop_expr()),
                    other => other.clone(),
                },
                operator: operator.clone(),
            },
        }
    }

    fn push_fn_args(&mut self, args: &'a FunctionArguments) {
        match args {
            FunctionArguments::None => {}
            FunctionArguments::Subquery(q) => self.tasks.push(CloneTask::Query(q)),
            FunctionArguments::List(list) => {
                for arg in &list.args {
                    self.push_fn_arg(arg);
                }
                for clause in &list.clauses {
                    match clause {
                        ast::FunctionArgumentClause::OrderBy(obes) => {
                            for obe in obes {
                                self.push_order_by_expr(obe);
                            }
                        }
                        ast::FunctionArgumentClause::Limit(e) => {
                            self.tasks.push(CloneTask::Expr(e));
                        }
                        ast::FunctionArgumentClause::OnOverflow(
                            ast::ListAggOnOverflow::Truncate {
                                filler: Some(e), ..
                            },
                        ) => self.tasks.push(CloneTask::Expr(e)),
                        ast::FunctionArgumentClause::Having(ast::HavingBound(_, e)) => {
                            self.tasks.push(CloneTask::Expr(e));
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    fn pop_fn_args(&mut self, args: &FunctionArguments) -> FunctionArguments {
        match args {
            FunctionArguments::None => FunctionArguments::None,
            FunctionArguments::Subquery(_) => {
                FunctionArguments::Subquery(Box::new(self.pop_query()))
            }
            FunctionArguments::List(list) => {
                let cloned_args = list.args.iter().map(|a| self.pop_fn_arg(a)).collect();
                let cloned_clauses = list
                    .clauses
                    .iter()
                    .map(|c| match c {
                        ast::FunctionArgumentClause::OrderBy(obes) => {
                            ast::FunctionArgumentClause::OrderBy(
                                obes.iter().map(|o| self.pop_order_by_expr(o)).collect(),
                            )
                        }
                        ast::FunctionArgumentClause::Limit(_) => {
                            ast::FunctionArgumentClause::Limit(self.pop_expr())
                        }
                        ast::FunctionArgumentClause::OnOverflow(
                            ast::ListAggOnOverflow::Truncate {
                                filler: Some(_),
                                with_count,
                            },
                        ) => ast::FunctionArgumentClause::OnOverflow(
                            ast::ListAggOnOverflow::Truncate {
                                filler: Some(Box::new(self.pop_expr())),
                                with_count: *with_count,
                            },
                        ),
                        ast::FunctionArgumentClause::Having(ast::HavingBound(kind, _)) => {
                            ast::FunctionArgumentClause::Having(ast::HavingBound(
                                *kind,
                                self.pop_expr(),
                            ))
                        }
                        other => other.clone(),
                    })
                    .collect();
                FunctionArguments::List(ast::FunctionArgumentList {
                    duplicate_treatment: list.duplicate_treatment,
                    args: cloned_args,
                    clauses: cloned_clauses,
                })
            }
        }
    }

    fn push_window_spec(&mut self, spec: &'a ast::WindowSpec) {
        for e in &spec.partition_by {
            self.tasks.push(CloneTask::Expr(e));
        }
        for obe in &spec.order_by {
            self.push_order_by_expr(obe);
        }
        if let Some(wf) = &spec.window_frame {
            match &wf.start_bound {
                ast::WindowFrameBound::Preceding(Some(e))
                | ast::WindowFrameBound::Following(Some(e)) => {
                    self.tasks.push(CloneTask::Expr(e));
                }
                _ => {}
            }
            if let Some(
                ast::WindowFrameBound::Preceding(Some(e))
                | ast::WindowFrameBound::Following(Some(e)),
            ) = &wf.end_bound
            {
                self.tasks.push(CloneTask::Expr(e));
            }
        }
    }

    fn pop_window_frame_bound(&mut self, b: &ast::WindowFrameBound) -> ast::WindowFrameBound {
        match b {
            ast::WindowFrameBound::CurrentRow => ast::WindowFrameBound::CurrentRow,
            ast::WindowFrameBound::Preceding(opt) => ast::WindowFrameBound::Preceding(
                opt.as_ref().map(|_| Box::new(self.pop_expr())),
            ),
            ast::WindowFrameBound::Following(opt) => ast::WindowFrameBound::Following(
                opt.as_ref().map(|_| Box::new(self.pop_expr())),
            ),
        }
    }

    fn pop_window_spec(&mut self, spec: &ast::WindowSpec) -> ast::WindowSpec {
        let partition_by = (0..spec.partition_by.len())
            .map(|_| self.pop_expr())
            .collect();
        let order_by = spec
            .order_by
            .iter()
            .map(|o| self.pop_order_by_expr(o))
            .collect();
        let window_frame = spec.window_frame.as_ref().map(|wf| ast::WindowFrame {
            units: wf.units,
            start_bound: self.pop_window_frame_bound(&wf.start_bound),
            end_bound: wf
                .end_bound
                .as_ref()
                .map(|b| self.pop_window_frame_bound(b)),
        });
        ast::WindowSpec {
            window_name: spec.window_name.clone(),
            partition_by,
            order_by,
            window_frame,
        }
    }

    fn push_function(&mut self, f: &'a ast::Function) {
        self.push_fn_args(&f.parameters);
        self.push_fn_args(&f.args);
        if let Some(filter) = &f.filter {
            self.tasks.push(CloneTask::Expr(filter));
        }
        if let Some(WindowType::WindowSpec(spec)) = &f.over {
            self.push_window_spec(spec);
        }
        for obe in &f.within_group {
            self.push_order_by_expr(obe);
        }
    }

    fn pop_function(&mut self, f: &ast::Function) -> ast::Function {
        let parameters = self.pop_fn_args(&f.parameters);
        let args = self.pop_fn_args(&f.args);
        let filter = f.filter.as_ref().map(|_| Box::new(self.pop_expr()));
        let over = f.over.as_ref().map(|wt| match wt {
            WindowType::NamedWindow(id) => WindowType::NamedWindow(id.clone()),
            WindowType::WindowSpec(spec) => WindowType::WindowSpec(self.pop_window_spec(spec)),
        });
        let within_group = f
            .within_group
            .iter()
            .map(|o| self.pop_order_by_expr(o))
            .collect();
        ast::Function {
            name: f.name.clone(),
            uses_odbc_syntax: f.uses_odbc_syntax,
            parameters,
            args,
            filter,
            null_treatment: f.null_treatment,
            over,
            within_group,
        }
    }

    fn push_on_insert(&mut self, on: &'a ast::OnInsert) {
        match on {
            ast::OnInsert::DuplicateKeyUpdate(assigns) => {
                for a in assigns {
                    self.tasks.push(CloneTask::Expr(&a.value));
                }
            }
            ast::OnInsert::OnConflict(oc) => {
                if let ast::OnConflictAction::DoUpdate(du) = &oc.action {
                    for a in &du.assignments {
                        self.tasks.push(CloneTask::Expr(&a.value));
                    }
                    if let Some(sel) = &du.selection {
                        self.tasks.push(CloneTask::Expr(sel));
                    }
                }
            }
            _ => {}
        }
    }

    fn pop_on_insert(&mut self, on: &ast::OnInsert) -> ast::OnInsert {
        match on {
            ast::OnInsert::DuplicateKeyUpdate(assigns) => ast::OnInsert::DuplicateKeyUpdate(
                assigns
                    .iter()
                    .map(|a| ast::Assignment {
                        target: a.target.clone(),
                        value: self.pop_expr(),
                    })
                    .collect(),
            ),
            ast::OnInsert::OnConflict(oc) => ast::OnInsert::OnConflict(ast::OnConflict {
                conflict_target: oc.conflict_target.clone(),
                action: match &oc.action {
                    ast::OnConflictAction::DoNothing => ast::OnConflictAction::DoNothing,
                    ast::OnConflictAction::DoUpdate(du) => {
                        ast::OnConflictAction::DoUpdate(ast::DoUpdate {
                            assignments: du
                                .assignments
                                .iter()
                                .map(|a| ast::Assignment {
                                    target: a.target.clone(),
                                    value: self.pop_expr(),
                                })
                                .collect(),
                            selection: du.selection.as_ref().map(|_| self.pop_expr()),
                        })
                    }
                },
            }),
            other => other.clone(),
        }
    }

    fn push_col_option(&mut self, opt: &'a ast::ColumnOption) {
        match opt {
            ast::ColumnOption::Default(e)
            | ast::ColumnOption::Materialized(e)
            | ast::ColumnOption::Alias(e)
            | ast::ColumnOption::Check(e)
            | ast::ColumnOption::OnUpdate(e) => self.tasks.push(CloneTask::Expr(e)),
            ast::ColumnOption::Ephemeral(Some(e))
            | ast::ColumnOption::Generated {
                generation_expr: Some(e),
                ..
            } => self.tasks.push(CloneTask::Expr(e)),
            _ => {}
        }
    }

    fn pop_col_option(&mut self, opt: &ast::ColumnOption) -> ast::ColumnOption {
        match opt {
            ast::ColumnOption::Default(_) => ast::ColumnOption::Default(self.pop_expr()),
            ast::ColumnOption::Materialized(_) => ast::ColumnOption::Materialized(self.pop_expr()),
            ast::ColumnOption::Alias(_) => ast::ColumnOption::Alias(self.pop_expr()),
            ast::ColumnOption::Check(_) => ast::ColumnOption::Check(self.pop_expr()),
            ast::ColumnOption::OnUpdate(_) => ast::ColumnOption::OnUpdate(self.pop_expr()),
            ast::ColumnOption::Ephemeral(Some(_)) => {
                ast::ColumnOption::Ephemeral(Some(self.pop_expr()))
            }
            ast::ColumnOption::Generated {
                generated_as,
                sequence_options,
                generation_expr: Some(_),
                generation_expr_mode,
                generated_keyword,
            } => ast::ColumnOption::Generated {
                generated_as: generated_as.clone(),
                sequence_options: sequence_options.clone(),
                generation_expr: Some(self.pop_expr()),
                generation_expr_mode: generation_expr_mode.clone(),
                generated_keyword: *generated_keyword,
            },
            other => other.clone(),
        }
    }

    fn push_partition(&mut self, p: &'a ast::Partition) {
        match p {
            ast::Partition::Identifier(_) => {}
            ast::Partition::Expr(e) | ast::Partition::Part(e) => {
                self.tasks.push(CloneTask::Expr(e));
            }
            ast::Partition::Partitions(v) => {
                for e in v {
                    self.tasks.push(CloneTask::Expr(e));
                }
            }
        }
    }

    fn push_seq_option(&mut self, so: &'a ast::SequenceOptions) {
        match so {
            ast::SequenceOptions::IncrementBy(e, _)
            | ast::SequenceOptions::StartWith(e, _)
            | ast::SequenceOptions::Cache(e)
            | ast::SequenceOptions::MinValue(Some(e))
            | ast::SequenceOptions::MaxValue(Some(e)) => {
                self.tasks.push(CloneTask::Expr(e));
            }
            ast::SequenceOptions::MinValue(None)
            | ast::SequenceOptions::MaxValue(None)
            | ast::SequenceOptions::Cycle(_) => {}
        }
    }

    fn pop_seq_option(&mut self, so: &ast::SequenceOptions) -> ast::SequenceOptions {
        match so {
            ast::SequenceOptions::IncrementBy(_, by) => {
                ast::SequenceOptions::IncrementBy(self.pop_expr(), *by)
            }
            ast::SequenceOptions::MinValue(Some(_)) => {
                ast::SequenceOptions::MinValue(Some(self.pop_expr()))
            }
            ast::SequenceOptions::MinValue(None) => ast::SequenceOptions::MinValue(None),
            ast::SequenceOptions::MaxValue(Some(_)) => {
                ast::SequenceOptions::MaxValue(Some(self.pop_expr()))
            }
            ast::SequenceOptions::MaxValue(None) => ast::SequenceOptions::MaxValue(None),
            ast::SequenceOptions::StartWith(_, with) => {
                ast::SequenceOptions::StartWith(self.pop_expr(), *with)
            }
            ast::SequenceOptions::Cache(_) => ast::SequenceOptions::Cache(self.pop_expr()),
            ast::SequenceOptions::Cycle(c) => ast::SequenceOptions::Cycle(*c),
        }
    }

    fn pop_partition(&mut self, p: &ast::Partition) -> ast::Partition {
        match p {
            ast::Partition::Identifier(id) => ast::Partition::Identifier(id.clone()),
            ast::Partition::Expr(_) => ast::Partition::Expr(self.pop_expr()),
            ast::Partition::Part(_) => ast::Partition::Part(self.pop_expr()),
            ast::Partition::Partitions(v) => {
                ast::Partition::Partitions((0..v.len()).map(|_| self.pop_expr()).collect())
            }
        }
    }

    fn visit_select(&mut self, sel: &'a Select) {
        self.tasks.push(CloneTask::BuildSelect(sel));
        if let Some(ast::Distinct::On(exprs)) = &sel.distinct {
            for e in exprs {
                self.tasks.push(CloneTask::Expr(e));
            }
        }
        if let Some(top) = &sel.top {
            if let Some(ast::TopQuantity::Expr(e)) = &top.quantity {
                self.tasks.push(CloneTask::Expr(e));
            }
        }
        self.push_select_items(&sel.projection);
        for twj in &sel.from {
            self.push_twj(twj);
        }
        for lv in &sel.lateral_views {
            self.tasks.push(CloneTask::Expr(&lv.lateral_view));
        }
        if let Some(p) = &sel.prewhere {
            self.tasks.push(CloneTask::Expr(p));
        }
        if let Some(s) = &sel.selection {
            self.tasks.push(CloneTask::Expr(s));
        }
        if let GroupByExpr::Expressions(exprs, _) = &sel.group_by {
            for e in exprs {
                self.tasks.push(CloneTask::Expr(e));
            }
        }
        for e in &sel.cluster_by {
            self.tasks.push(CloneTask::Expr(e));
        }
        for e in &sel.distribute_by {
            self.tasks.push(CloneTask::Expr(e));
        }
        for e in &sel.sort_by {
            self.tasks.push(CloneTask::Expr(e));
        }
        if let Some(h) = &sel.having {
            self.tasks.push(CloneTask::Expr(h));
        }
        for nw in &sel.named_window {
            if let ast::NamedWindowExpr::WindowSpec(spec) = &nw.1 {
                self.push_window_spec(spec);
            }
        }
        if let Some(q) = &sel.qualify {
            self.tasks.push(CloneTask::Expr(q));
        }
        if let Some(cb) = &sel.connect_by {
            self.tasks.push(CloneTask::Expr(&cb.condition));
            for r in &cb.relationships {
                self.tasks.push(CloneTask::Expr(r));
            }
        }
    }

    fn build_select(&mut self, sel: &Select) -> Select {
        let distinct = sel.distinct.as_ref().map(|d| match d {
            ast::Distinct::Distinct => ast::Distinct::Distinct,
            ast::Distinct::On(exprs) => {
                ast::Distinct::On((0..exprs.len()).map(|_| self.pop_expr()).collect())
            }
        });
        let top = sel.top.as_ref().map(|t| ast::Top {
            with_ties: t.with_ties,
            percent: t.percent,
            quantity: t.quantity.as_ref().map(|q| match q {
                ast::TopQuantity::Expr(_) => ast::TopQuantity::Expr(self.pop_expr()),
                ast::TopQuantity::Constant(c) => ast::TopQuantity::Constant(*c),
            }),
        });
        let projection = self.pop_select_items(&sel.projection);
        let from = sel.from.iter().map(|twj| self.pop_twj(twj)).collect();
        let lateral_views = sel
            .lateral_views
            .iter()
            .map(|lv| ast::LateralView {
                lateral_view: self.pop_expr(),
                lateral_view_name: lv.lateral_view_name.clone(),
                lateral_col_alias: lv.lateral_col_alias.clone(),
                outer: lv.outer,
            })
            .collect();
        let prewhere = sel.prewhere.as_ref().map(|_| self.pop_expr());
        let selection = sel.selection.as_ref().map(|_| self.pop_expr());
        let group_by = match &sel.group_by {
            GroupByExpr::All(m) => GroupByExpr::All(m.clone()),
            GroupByExpr::Expressions(exprs, m) => GroupByExpr::Expressions(
                (0..exprs.len()).map(|_| self.pop_expr()).collect(),
                m.clone(),
            ),
        };
        let cluster_by = (0..sel.cluster_by.len()).map(|_| self.pop_expr()).collect();
        let distribute_by = (0..sel.distribute_by.len())
            .map(|_| self.pop_expr())
            .collect();
        let sort_by = (0..sel.sort_by.len()).map(|_| self.pop_expr()).collect();
        let having = sel.having.as_ref().map(|_| self.pop_expr());
        let named_window = sel
            .named_window
            .iter()
            .map(|nw| {
                let expr = match &nw.1 {
                    ast::NamedWindowExpr::NamedWindow(id) => {
                        ast::NamedWindowExpr::NamedWindow(id.clone())
                    }
                    ast::NamedWindowExpr::WindowSpec(spec) => {
                        ast::NamedWindowExpr::WindowSpec(self.pop_window_spec(spec))
                    }
                };
                ast::NamedWindowDefinition(nw.0.clone(), expr)
            })
            .collect();
        let qualify = sel.qualify.as_ref().map(|_| self.pop_expr());
        let connect_by = sel.connect_by.as_ref().map(|cb| ast::ConnectBy {
            condition: self.pop_expr(),
            relationships: (0..cb.relationships.len())
                .map(|_| self.pop_expr())
                .collect(),
        });
        Select {
            select_token: sel.select_token.clone(),
            distinct,
            top,
            top_before_distinct: sel.top_before_distinct,
            projection,
            into: sel.into.clone(),
            from,
            lateral_views,
            prewhere,
            selection,
            group_by,
            cluster_by,
            distribute_by,
            sort_by,
            having,
            named_window,
            qualify,
            window_before_qualify: sel.window_before_qualify,
            value_table_mode: sel.value_table_mode,
            connect_by,
        }
    }

    fn visit_factor(&mut self, tf: &'a TableFactor) {
        self.tasks.push(CloneTask::BuildFactor(tf));
        match tf {
            TableFactor::Table {
                args,
                with_hints,
                version,
                json_path,
                ..
            } => {
                if let Some(targs) = args {
                    for arg in &targs.args {
                        self.push_fn_arg(arg);
                    }
                }
                for h in with_hints {
                    self.tasks.push(CloneTask::Expr(h));
                }
                if let Some(ast::TableVersion::ForSystemTimeAsOf(e)) = version {
                    self.tasks.push(CloneTask::Expr(e));
                }
                if let Some(jp) = json_path {
                    for elem in &jp.path {
                        if let ast::JsonPathElem::Bracket { key } = elem {
                            self.tasks.push(CloneTask::Expr(key));
                        }
                    }
                }
            }
            TableFactor::Derived { subquery, .. } => {
                self.tasks.push(CloneTask::Query(subquery));
            }
            TableFactor::TableFunction { expr, .. } => {
                self.tasks.push(CloneTask::Expr(expr));
            }
            TableFactor::Function { args, .. } => {
                for arg in args {
                    self.push_fn_arg(arg);
                }
            }
            TableFactor::UNNEST { array_exprs, .. } => {
                for e in array_exprs {
                    self.tasks.push(CloneTask::Expr(e));
                }
            }
            TableFactor::JsonTable { json_expr, .. }
            | TableFactor::OpenJsonTable { json_expr, .. } => {
                self.tasks.push(CloneTask::Expr(json_expr));
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.push_twj(table_with_joins),
            TableFactor::Pivot {
                table,
                aggregate_functions,
                value_source,
                default_on_null,
                ..
            } => {
                self.tasks.push(CloneTask::Factor(table));
                for af in aggregate_functions {
                    self.tasks.push(CloneTask::Expr(&af.expr));
                }
                match value_source {
                    PivotValueSource::List(items) => {
                        for item in items {
                            self.tasks.push(CloneTask::Expr(&item.expr));
                        }
                    }
                    PivotValueSource::Any(obes) => {
                        for obe in obes {
                            self.push_order_by_expr(obe);
                        }
                    }
                    PivotValueSource::Subquery(q) => {
                        self.tasks.push(CloneTask::Query(q));
                    }
                }
                if let Some(e) = default_on_null {
                    self.tasks.push(CloneTask::Expr(e));
                }
            }
            TableFactor::Unpivot { table, .. } => {
                self.tasks.push(CloneTask::Factor(table));
            }
            TableFactor::MatchRecognize {
                table,
                partition_by,
                order_by,
                measures,
                symbols,
                ..
            } => {
                self.tasks.push(CloneTask::Factor(table));
                for e in partition_by {
                    self.tasks.push(CloneTask::Expr(e));
                }
                for obe in order_by {
                    self.push_order_by_expr(obe);
                }
                for m in measures {
                    self.tasks.push(CloneTask::Expr(&m.expr));
                }
                for s in symbols {
                    self.tasks.push(CloneTask::Expr(&s.definition));
                }
            }
        }
    }

    fn build_factor(&mut self, tf: &TableFactor) -> TableFactor {
        match tf {
            TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                version,
                with_ordinality,
                partitions,
                json_path,
            } => TableFactor::Table {
                name: name.clone(),
                alias: alias.clone(),
                args: args.as_ref().map(|targs| ast::TableFunctionArgs {
                    args: targs.args.iter().map(|a| self.pop_fn_arg(a)).collect(),
                    settings: targs.settings.clone(),
                }),
                with_hints: (0..with_hints.len()).map(|_| self.pop_expr()).collect(),
                version: version.as_ref().map(|v| match v {
                    ast::TableVersion::ForSystemTimeAsOf(_) => {
                        ast::TableVersion::ForSystemTimeAsOf(self.pop_expr())
                    }
                }),
                with_ordinality: *with_ordinality,
                partitions: partitions.clone(),
                json_path: json_path.as_ref().map(|jp| ast::JsonPath {
                    path: jp
                        .path
                        .iter()
                        .map(|elem| match elem {
                            ast::JsonPathElem::Dot { key, quoted } => ast::JsonPathElem::Dot {
                                key: key.clone(),
                                quoted: *quoted,
                            },
                            ast::JsonPathElem::Bracket { .. } => ast::JsonPathElem::Bracket {
                                key: self.pop_expr(),
                            },
                        })
                        .collect(),
                }),
            },
            TableFactor::Derived { lateral, alias, .. } => TableFactor::Derived {
                lateral: *lateral,
                subquery: Box::new(self.pop_query()),
                alias: alias.clone(),
            },
            TableFactor::TableFunction { alias, .. } => TableFactor::TableFunction {
                expr: self.pop_expr(),
                alias: alias.clone(),
            },
            TableFactor::Function {
                lateral,
                name,
                args,
                alias,
            } => TableFactor::Function {
                lateral: *lateral,
                name: name.clone(),
                args: args.iter().map(|a| self.pop_fn_arg(a)).collect(),
                alias: alias.clone(),
            },
            TableFactor::UNNEST {
                alias,
                array_exprs,
                with_offset,
                with_offset_alias,
                with_ordinality,
            } => TableFactor::UNNEST {
                alias: alias.clone(),
                array_exprs: (0..array_exprs.len()).map(|_| self.pop_expr()).collect(),
                with_offset: *with_offset,
                with_offset_alias: with_offset_alias.clone(),
                with_ordinality: *with_ordinality,
            },
            TableFactor::JsonTable {
                json_path,
                columns,
                alias,
                ..
            } => TableFactor::JsonTable {
                json_expr: self.pop_expr(),
                json_path: json_path.clone(),
                columns: columns.clone(),
                alias: alias.clone(),
            },
            TableFactor::OpenJsonTable {
                json_path,
                columns,
                alias,
                ..
            } => TableFactor::OpenJsonTable {
                json_expr: self.pop_expr(),
                json_path: json_path.clone(),
                columns: columns.clone(),
                alias: alias.clone(),
            },
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => TableFactor::NestedJoin {
                table_with_joins: Box::new(self.pop_twj(table_with_joins)),
                alias: alias.clone(),
            },
            TableFactor::Pivot {
                aggregate_functions,
                value_column,
                value_source,
                default_on_null,
                alias,
                ..
            } => TableFactor::Pivot {
                table: Box::new(self.pop_factor()),
                aggregate_functions: aggregate_functions
                    .iter()
                    .map(|af| ast::ExprWithAlias {
                        expr: self.pop_expr(),
                        alias: af.alias.clone(),
                    })
                    .collect(),
                value_column: value_column.clone(),
                value_source: match value_source {
                    PivotValueSource::List(items) => PivotValueSource::List(
                        items
                            .iter()
                            .map(|item| ast::ExprWithAlias {
                                expr: self.pop_expr(),
                                alias: item.alias.clone(),
                            })
                            .collect(),
                    ),
                    PivotValueSource::Any(obes) => PivotValueSource::Any(
                        obes.iter().map(|o| self.pop_order_by_expr(o)).collect(),
                    ),
                    PivotValueSource::Subquery(_) => {
                        PivotValueSource::Subquery(Box::new(self.pop_query()))
                    }
                },
                default_on_null: default_on_null.as_ref().map(|_| self.pop_expr()),
                alias: alias.clone(),
            },
            TableFactor::Unpivot {
                value,
                name,
                columns,
                alias,
                ..
            } => TableFactor::Unpivot {
                table: Box::new(self.pop_factor()),
                value: value.clone(),
                name: name.clone(),
                columns: columns.clone(),
                alias: alias.clone(),
            },
            TableFactor::MatchRecognize {
                partition_by,
                order_by,
                measures,
                rows_per_match,
                after_match_skip,
                pattern,
                symbols,
                alias,
                ..
            } => TableFactor::MatchRecognize {
                table: Box::new(self.pop_factor()),
                partition_by: (0..partition_by.len()).map(|_| self.pop_expr()).collect(),
                order_by: order_by
                    .iter()
                    .map(|o| self.pop_order_by_expr(o))
                    .collect(),
                measures: measures
                    .iter()
                    .map(|m| ast::Measure {
                        expr: self.pop_expr(),
                        alias: m.alias.clone(),
                    })
                    .collect(),
                rows_per_match: rows_per_match.clone(),
                after_match_skip: after_match_skip.clone(),
                pattern: pattern.clone(),
                symbols: symbols
                    .iter()
                    .map(|s| ast::SymbolDefinition {
                        symbol: s.symbol.clone(),
                        definition: self.pop_expr(),
                    })
                    .collect(),
                alias: alias.clone(),
            },
        }
    }

    fn visit_expr(&mut self, expr: &'a Expr) {
        match expr {
            Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Value(_)
            | Expr::IntroducedString { .. }
            | Expr::TypedString { .. }
            | Expr::MatchAgainst { .. }
            | Expr::Wildcard(_)
            | Expr::QualifiedWildcard(_, _) => {
                self.exprs.push(expr.clone());
            }
            Expr::JsonAccess { value, path } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(value));
                for elem in &path.path {
                    if let ast::JsonPathElem::Bracket { key } = elem {
                        self.tasks.push(CloneTask::Expr(key));
                    }
                }
            }
            Expr::CompositeAccess { expr: inner, .. }
            | Expr::IsFalse(inner)
            | Expr::IsNotFalse(inner)
            | Expr::IsTrue(inner)
            | Expr::IsNotTrue(inner)
            | Expr::IsNull(inner)
            | Expr::IsNotNull(inner)
            | Expr::IsUnknown(inner)
            | Expr::IsNotUnknown(inner)
            | Expr::UnaryOp { expr: inner, .. }
            | Expr::Cast { expr: inner, .. }
            | Expr::Extract { expr: inner, .. }
            | Expr::Ceil { expr: inner, .. }
            | Expr::Floor { expr: inner, .. }
            | Expr::Collate { expr: inner, .. }
            | Expr::Nested(inner)
            | Expr::Named { expr: inner, .. }
            | Expr::OuterJoin(inner)
            | Expr::Prior(inner) => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(inner));
            }
            Expr::Convert {
                expr: inner,
                styles,
                ..
            } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(inner));
                for s in styles {
                    self.tasks.push(CloneTask::Expr(s));
                }
            }
            Expr::IsDistinctFrom(left, right)
            | Expr::IsNotDistinctFrom(left, right)
            | Expr::BinaryOp { left, right, .. }
            | Expr::AnyOp { left, right, .. }
            | Expr::AllOp { left, right, .. }
            | Expr::InUnnest {
                expr: left,
                array_expr: right,
                ..
            }
            | Expr::Like {
                expr: left,
                pattern: right,
                ..
            }
            | Expr::ILike {
                expr: left,
                pattern: right,
                ..
            }
            | Expr::SimilarTo {
                expr: left,
                pattern: right,
                ..
            }
            | Expr::RLike {
                expr: left,
                pattern: right,
                ..
            }
            | Expr::AtTimeZone {
                timestamp: left,
                time_zone: right,
            }
            | Expr::Position {
                expr: left,
                r#in: right,
            } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(left));
                self.tasks.push(CloneTask::Expr(right));
            }
            Expr::InList {
                expr: inner, list, ..
            } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(inner));
                for item in list {
                    self.tasks.push(CloneTask::Expr(item));
                }
            }
            Expr::InSubquery {
                expr: inner,
                subquery,
                ..
            } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(inner));
                self.tasks.push(CloneTask::Query(subquery));
            }
            Expr::Between {
                expr: inner,
                low,
                high,
                ..
            } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(inner));
                self.tasks.push(CloneTask::Expr(low));
                self.tasks.push(CloneTask::Expr(high));
            }
            Expr::Substring {
                expr: inner,
                substring_from,
                substring_for,
                ..
            } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(inner));
                if let Some(sub) = substring_from {
                    self.tasks.push(CloneTask::Expr(sub));
                }
                if let Some(sub) = substring_for {
                    self.tasks.push(CloneTask::Expr(sub));
                }
            }
            Expr::Trim {
                expr: inner,
                trim_what,
                trim_characters,
                ..
            } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(inner));
                if let Some(w) = trim_what {
                    self.tasks.push(CloneTask::Expr(w));
                }
                if let Some(chars) = trim_characters {
                    for c in chars {
                        self.tasks.push(CloneTask::Expr(c));
                    }
                }
            }
            Expr::Overlay {
                expr: inner,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(inner));
                self.tasks.push(CloneTask::Expr(overlay_what));
                self.tasks.push(CloneTask::Expr(overlay_from));
                if let Some(o) = overlay_for {
                    self.tasks.push(CloneTask::Expr(o));
                }
            }
            Expr::MapAccess { column, keys } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(column));
                for k in keys {
                    self.tasks.push(CloneTask::Expr(&k.key));
                }
            }
            Expr::Function(f) => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.push_function(f);
            }
            Expr::Method(m) => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(&m.expr));
                for f in &m.method_chain {
                    self.push_function(f);
                }
            }
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                if let Some(op) = operand {
                    self.tasks.push(CloneTask::Expr(op));
                }
                for c in conditions {
                    self.tasks.push(CloneTask::Expr(c));
                }
                for r in results {
                    self.tasks.push(CloneTask::Expr(r));
                }
                if let Some(el) = else_result {
                    self.tasks.push(CloneTask::Expr(el));
                }
            }
            Expr::Exists { subquery, .. } | Expr::Subquery(subquery) => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Query(subquery));
            }
            Expr::GroupingSets(groups) | Expr::Cube(groups) | Expr::Rollup(groups) => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                for group in groups {
                    for item in group {
                        self.tasks.push(CloneTask::Expr(item));
                    }
                }
            }
            Expr::Tuple(items) | Expr::Struct { values: items, .. } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                for item in items {
                    self.tasks.push(CloneTask::Expr(item));
                }
            }
            Expr::Dictionary(fields) => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                for d in fields {
                    self.tasks.push(CloneTask::Expr(&d.value));
                }
            }
            Expr::Map(m) => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                for entry in &m.entries {
                    self.tasks.push(CloneTask::Expr(&entry.key));
                    self.tasks.push(CloneTask::Expr(&entry.value));
                }
            }
            Expr::Subscript {
                expr: inner,
                subscript,
            } => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(inner));
                match subscript.as_ref() {
                    Subscript::Index { index } => self.tasks.push(CloneTask::Expr(index)),
                    Subscript::Slice {
                        lower_bound,
                        upper_bound,
                        stride,
                    } => {
                        if let Some(b) = lower_bound {
                            self.tasks.push(CloneTask::Expr(b));
                        }
                        if let Some(b) = upper_bound {
                            self.tasks.push(CloneTask::Expr(b));
                        }
                        if let Some(b) = stride {
                            self.tasks.push(CloneTask::Expr(b));
                        }
                    }
                }
            }
            Expr::Array(a) => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                for item in &a.elem {
                    self.tasks.push(CloneTask::Expr(item));
                }
            }
            Expr::Interval(i) => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(&i.value));
            }
            Expr::Lambda(l) => {
                self.tasks.push(CloneTask::BuildExpr(expr));
                self.tasks.push(CloneTask::Expr(&l.body));
            }
        }
    }

    fn build_expr(&mut self, expr: &Expr) -> Expr {
        match expr {
            Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Value(_)
            | Expr::IntroducedString { .. }
            | Expr::TypedString { .. }
            | Expr::MatchAgainst { .. }
            | Expr::Wildcard(_)
            | Expr::QualifiedWildcard(_, _) => expr.clone(),
            Expr::JsonAccess { path, .. } => Expr::JsonAccess {
                value: Box::new(self.pop_expr()),
                path: ast::JsonPath {
                    path: path
                        .path
                        .iter()
                        .map(|elem| match elem {
                            ast::JsonPathElem::Dot { key, quoted } => ast::JsonPathElem::Dot {
                                key: key.clone(),
                                quoted: *quoted,
                            },
                            ast::JsonPathElem::Bracket { .. } => ast::JsonPathElem::Bracket {
                                key: self.pop_expr(),
                            },
                        })
                        .collect(),
                },
            },
            Expr::CompositeAccess { key, .. } => Expr::CompositeAccess {
                expr: Box::new(self.pop_expr()),
                key: key.clone(),
            },
            Expr::IsFalse(_) => Expr::IsFalse(Box::new(self.pop_expr())),
            Expr::IsNotFalse(_) => Expr::IsNotFalse(Box::new(self.pop_expr())),
            Expr::IsTrue(_) => Expr::IsTrue(Box::new(self.pop_expr())),
            Expr::IsNotTrue(_) => Expr::IsNotTrue(Box::new(self.pop_expr())),
            Expr::IsNull(_) => Expr::IsNull(Box::new(self.pop_expr())),
            Expr::IsNotNull(_) => Expr::IsNotNull(Box::new(self.pop_expr())),
            Expr::IsUnknown(_) => Expr::IsUnknown(Box::new(self.pop_expr())),
            Expr::IsNotUnknown(_) => Expr::IsNotUnknown(Box::new(self.pop_expr())),
            Expr::IsDistinctFrom(_, _) => {
                Expr::IsDistinctFrom(Box::new(self.pop_expr()), Box::new(self.pop_expr()))
            }
            Expr::IsNotDistinctFrom(_, _) => {
                Expr::IsNotDistinctFrom(Box::new(self.pop_expr()), Box::new(self.pop_expr()))
            }
            Expr::InList { list, negated, .. } => Expr::InList {
                expr: Box::new(self.pop_expr()),
                list: (0..list.len()).map(|_| self.pop_expr()).collect(),
                negated: *negated,
            },
            Expr::InSubquery { negated, .. } => Expr::InSubquery {
                expr: Box::new(self.pop_expr()),
                subquery: Box::new(self.pop_query()),
                negated: *negated,
            },
            Expr::InUnnest { negated, .. } => Expr::InUnnest {
                expr: Box::new(self.pop_expr()),
                array_expr: Box::new(self.pop_expr()),
                negated: *negated,
            },
            Expr::Between { negated, .. } => Expr::Between {
                expr: Box::new(self.pop_expr()),
                negated: *negated,
                low: Box::new(self.pop_expr()),
                high: Box::new(self.pop_expr()),
            },
            Expr::BinaryOp { op, .. } => Expr::BinaryOp {
                left: Box::new(self.pop_expr()),
                op: op.clone(),
                right: Box::new(self.pop_expr()),
            },
            Expr::Like {
                negated,
                any,
                escape_char,
                ..
            } => Expr::Like {
                negated: *negated,
                any: *any,
                expr: Box::new(self.pop_expr()),
                pattern: Box::new(self.pop_expr()),
                escape_char: escape_char.clone(),
            },
            Expr::ILike {
                negated,
                any,
                escape_char,
                ..
            } => Expr::ILike {
                negated: *negated,
                any: *any,
                expr: Box::new(self.pop_expr()),
                pattern: Box::new(self.pop_expr()),
                escape_char: escape_char.clone(),
            },
            Expr::SimilarTo {
                negated,
                escape_char,
                ..
            } => Expr::SimilarTo {
                negated: *negated,
                expr: Box::new(self.pop_expr()),
                pattern: Box::new(self.pop_expr()),
                escape_char: escape_char.clone(),
            },
            Expr::RLike {
                negated, regexp, ..
            } => Expr::RLike {
                negated: *negated,
                expr: Box::new(self.pop_expr()),
                pattern: Box::new(self.pop_expr()),
                regexp: *regexp,
            },
            Expr::AnyOp {
                compare_op,
                is_some,
                ..
            } => Expr::AnyOp {
                left: Box::new(self.pop_expr()),
                compare_op: compare_op.clone(),
                right: Box::new(self.pop_expr()),
                is_some: *is_some,
            },
            Expr::AllOp { compare_op, .. } => Expr::AllOp {
                left: Box::new(self.pop_expr()),
                compare_op: compare_op.clone(),
                right: Box::new(self.pop_expr()),
            },
            Expr::UnaryOp { op, .. } => Expr::UnaryOp {
                op: *op,
                expr: Box::new(self.pop_expr()),
            },
            Expr::Convert {
                is_try,
                data_type,
                charset,
                target_before_value,
                styles,
                ..
            } => Expr::Convert {
                is_try: *is_try,
                expr: Box::new(self.pop_expr()),
                data_type: data_type.clone(),
                charset: charset.clone(),
                target_before_value: *target_before_value,
                styles: (0..styles.len()).map(|_| self.pop_expr()).collect(),
            },
            Expr::Cast {
                kind,
                data_type,
                format,
                ..
            } => Expr::Cast {
                kind: kind.clone(),
                expr: Box::new(self.pop_expr()),
                data_type: data_type.clone(),
                format: format.clone(),
            },
            Expr::AtTimeZone { .. } => Expr::AtTimeZone {
                timestamp: Box::new(self.pop_expr()),
                time_zone: Box::new(self.pop_expr()),
            },
            Expr::Extract { field, syntax, .. } => Expr::Extract {
                field: field.clone(),
                syntax: syntax.clone(),
                expr: Box::new(self.pop_expr()),
            },
            Expr::Ceil { field, .. } => Expr::Ceil {
                expr: Box::new(self.pop_expr()),
                field: field.clone(),
            },
            Expr::Floor { field, .. } => Expr::Floor {
                expr: Box::new(self.pop_expr()),
                field: field.clone(),
            },
            Expr::Position { .. } => Expr::Position {
                expr: Box::new(self.pop_expr()),
                r#in: Box::new(self.pop_expr()),
            },
            Expr::Substring {
                substring_from,
                substring_for,
                special,
                ..
            } => Expr::Substring {
                expr: Box::new(self.pop_expr()),
                substring_from: substring_from.as_ref().map(|_| Box::new(self.pop_expr())),
                substring_for: substring_for.as_ref().map(|_| Box::new(self.pop_expr())),
                special: *special,
            },
            Expr::Trim {
                trim_where,
                trim_what,
                trim_characters,
                ..
            } => Expr::Trim {
                expr: Box::new(self.pop_expr()),
                trim_where: *trim_where,
                trim_what: trim_what.as_ref().map(|_| Box::new(self.pop_expr())),
                trim_characters: trim_characters
                    .as_ref()
                    .map(|chars| (0..chars.len()).map(|_| self.pop_expr()).collect()),
            },
            Expr::Overlay { overlay_for, .. } => Expr::Overlay {
                expr: Box::new(self.pop_expr()),
                overlay_what: Box::new(self.pop_expr()),
                overlay_from: Box::new(self.pop_expr()),
                overlay_for: overlay_for.as_ref().map(|_| Box::new(self.pop_expr())),
            },
            Expr::Collate { collation, .. } => Expr::Collate {
                expr: Box::new(self.pop_expr()),
                collation: collation.clone(),
            },
            Expr::Nested(_) => Expr::Nested(Box::new(self.pop_expr())),
            Expr::MapAccess { keys, .. } => Expr::MapAccess {
                column: Box::new(self.pop_expr()),
                keys: keys
                    .iter()
                    .map(|k| ast::MapAccessKey {
                        key: self.pop_expr(),
                        syntax: k.syntax.clone(),
                    })
                    .collect(),
            },
            Expr::Function(f) => Expr::Function(self.pop_function(f)),
            Expr::Method(m) => Expr::Method(ast::Method {
                expr: Box::new(self.pop_expr()),
                method_chain: m
                    .method_chain
                    .iter()
                    .map(|f| self.pop_function(f))
                    .collect(),
            }),
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => Expr::Case {
                operand: operand.as_ref().map(|_| Box::new(self.pop_expr())),
                conditions: (0..conditions.len()).map(|_| self.pop_expr()).collect(),
                results: (0..results.len()).map(|_| self.pop_expr()).collect(),
                else_result: else_result.as_ref().map(|_| Box::new(self.pop_expr())),
            },
            Expr::Exists { negated, .. } => Expr::Exists {
                subquery: Box::new(self.pop_query()),
                negated: *negated,
            },
            Expr::Subquery(_) => Expr::Subquery(Box::new(self.pop_query())),
            Expr::GroupingSets(groups) => Expr::GroupingSets(
                groups
                    .iter()
                    .map(|g| (0..g.len()).map(|_| self.pop_expr()).collect())
                    .collect(),
            ),
            Expr::Cube(groups) => Expr::Cube(
                groups
                    .iter()
                    .map(|g| (0..g.len()).map(|_| self.pop_expr()).collect())
                    .collect(),
            ),
            Expr::Rollup(groups) => Expr::Rollup(
                groups
                    .iter()
                    .map(|g| (0..g.len()).map(|_| self.pop_expr()).collect())
                    .collect(),
            ),
            Expr::Tuple(items) => {
                Expr::Tuple((0..items.len()).map(|_| self.pop_expr()).collect())
            }
            Expr::Struct { values, fields } => Expr::Struct {
                values: (0..values.len()).map(|_| self.pop_expr()).collect(),
                fields: fields.clone(),
            },
            Expr::Named { name, .. } => Expr::Named {
                expr: Box::new(self.pop_expr()),
                name: name.clone(),
            },
            Expr::Dictionary(fields) => Expr::Dictionary(
                fields
                    .iter()
                    .map(|d| ast::DictionaryField {
                        key: d.key.clone(),
                        value: Box::new(self.pop_expr()),
                    })
                    .collect(),
            ),
            Expr::Map(m) => Expr::Map(ast::Map {
                entries: m
                    .entries
                    .iter()
                    .map(|_| ast::MapEntry {
                        key: Box::new(self.pop_expr()),
                        value: Box::new(self.pop_expr()),
                    })
                    .collect(),
            }),
            Expr::Subscript { subscript, .. } => Expr::Subscript {
                expr: Box::new(self.pop_expr()),
                subscript: Box::new(match subscript.as_ref() {
                    Subscript::Index { .. } => Subscript::Index {
                        index: self.pop_expr(),
                    },
                    Subscript::Slice {
                        lower_bound,
                        upper_bound,
                        stride,
                    } => Subscript::Slice {
                        lower_bound: lower_bound.as_ref().map(|_| self.pop_expr()),
                        upper_bound: upper_bound.as_ref().map(|_| self.pop_expr()),
                        stride: stride.as_ref().map(|_| self.pop_expr()),
                    },
                }),
            },
            Expr::Array(a) => Expr::Array(ast::Array {
                elem: (0..a.elem.len()).map(|_| self.pop_expr()).collect(),
                named: a.named,
            }),
            Expr::Interval(i) => Expr::Interval(ast::Interval {
                value: Box::new(self.pop_expr()),
                leading_field: i.leading_field.clone(),
                leading_precision: i.leading_precision,
                last_field: i.last_field.clone(),
                fractional_seconds_precision: i.fractional_seconds_precision,
            }),
            Expr::OuterJoin(_) => Expr::OuterJoin(Box::new(self.pop_expr())),
            Expr::Prior(_) => Expr::Prior(Box::new(self.pop_expr())),
            Expr::Lambda(l) => Expr::Lambda(ast::LambdaFunction {
                params: l.params.clone(),
                body: Box::new(self.pop_expr()),
            }),
        }
    }

    fn visit_stmt(&mut self, stmt: &'a Statement) {
        match stmt {
            Statement::Query(q) => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.tasks.push(CloneTask::Query(q));
            }
            Statement::Explain { statement, .. } | Statement::Prepare { statement, .. } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.tasks.push(CloneTask::Stmt(statement));
            }
            Statement::CreateView { query, .. }
            | Statement::AlterView { query, .. }
            | Statement::Unload { query, .. } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.tasks.push(CloneTask::Query(query));
            }
            Statement::Directory { source, .. } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.tasks.push(CloneTask::Query(source));
            }
            Statement::Cache { query: Some(q), .. } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.tasks.push(CloneTask::Query(q));
            }
            Statement::CreateTable(ct) => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                for col in &ct.columns {
                    for co in &col.options {
                        self.push_col_option(&co.option);
                    }
                }
                for c in &ct.constraints {
                    if let ast::TableConstraint::Check { expr, .. } = c {
                        self.tasks.push(CloneTask::Expr(expr));
                    }
                }
                if let Some(q) = &ct.query {
                    self.tasks.push(CloneTask::Query(q));
                }
                if let Some(pk) = &ct.primary_key {
                    self.tasks.push(CloneTask::Expr(pk));
                }
                if let Some(ob) = &ct.order_by {
                    match ob {
                        ast::OneOrManyWithParens::One(e) => self.tasks.push(CloneTask::Expr(e)),
                        ast::OneOrManyWithParens::Many(v) => {
                            for e in v {
                                self.tasks.push(CloneTask::Expr(e));
                            }
                        }
                    }
                }
                if let Some(pb) = &ct.partition_by {
                    self.tasks.push(CloneTask::Expr(pb));
                }
                if let Some(cb) = &ct.clustered_by {
                    if let Some(sb) = &cb.sorted_by {
                        for obe in sb {
                            self.push_order_by_expr(obe);
                        }
                    }
                }
            }
            Statement::Insert(ins) => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                if let Some(src) = &ins.source {
                    self.tasks.push(CloneTask::Query(src));
                }
                if let Some(parts) = &ins.partitioned {
                    for e in parts {
                        self.tasks.push(CloneTask::Expr(e));
                    }
                }
                if let Some(on) = &ins.on {
                    self.push_on_insert(on);
                }
                if let Some(ret) = &ins.returning {
                    self.push_select_items(ret);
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
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.push_twj(table);
                for a in assignments {
                    self.tasks.push(CloneTask::Expr(&a.value));
                }
                if let Some(f) = from {
                    self.push_twj(f);
                }
                if let Some(s) = selection {
                    self.tasks.push(CloneTask::Expr(s));
                }
                if let Some(ret) = returning {
                    self.push_select_items(ret);
                }
            }
            Statement::Delete(del) => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                let twjs = match &del.from {
                    ast::FromTable::WithFromKeyword(v) | ast::FromTable::WithoutKeyword(v) => v,
                };
                for twj in twjs {
                    self.push_twj(twj);
                }
                if let Some(using) = &del.using {
                    for twj in using {
                        self.push_twj(twj);
                    }
                }
                if let Some(s) = &del.selection {
                    self.tasks.push(CloneTask::Expr(s));
                }
                if let Some(ret) = &del.returning {
                    self.push_select_items(ret);
                }
                for obe in &del.order_by {
                    self.push_order_by_expr(obe);
                }
                if let Some(lim) = &del.limit {
                    self.tasks.push(CloneTask::Expr(lim));
                }
            }
            Statement::Merge {
                table,
                source,
                on,
                clauses,
                ..
            } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.tasks.push(CloneTask::Factor(table));
                self.tasks.push(CloneTask::Factor(source));
                self.tasks.push(CloneTask::Expr(on));
                for clause in clauses {
                    if let Some(p) = &clause.predicate {
                        self.tasks.push(CloneTask::Expr(p));
                    }
                    match &clause.action {
                        ast::MergeAction::Insert(ins) => {
                            if let ast::MergeInsertKind::Values(v) = &ins.kind {
                                for row in &v.rows {
                                    for e in row {
                                        self.tasks.push(CloneTask::Expr(e));
                                    }
                                }
                            }
                        }
                        ast::MergeAction::Update { assignments } => {
                            for a in assignments {
                                self.tasks.push(CloneTask::Expr(&a.value));
                            }
                        }
                        ast::MergeAction::Delete => {}
                    }
                }
            }
            Statement::CreatePolicy {
                using, with_check, ..
            } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                if let Some(u) = using {
                    self.tasks.push(CloneTask::Expr(u));
                }
                if let Some(wc) = with_check {
                    self.tasks.push(CloneTask::Expr(wc));
                }
            }
            Statement::AlterPolicy {
                operation:
                    ast::AlterPolicyOperation::Apply {
                        using, with_check, ..
                    },
                ..
            } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                if let Some(u) = using {
                    self.tasks.push(CloneTask::Expr(u));
                }
                if let Some(wc) = with_check {
                    self.tasks.push(CloneTask::Expr(wc));
                }
            }
            Statement::CreateProcedure { body, .. } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                for s in body {
                    self.tasks.push(CloneTask::Stmt(s));
                }
            }
            Statement::CreateTrigger {
                condition: Some(c), ..
            } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.tasks.push(CloneTask::Expr(c));
            }
            Statement::CreateFunction(cf) => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                if let Some(args) = &cf.args {
                    for a in args {
                        if let Some(d) = &a.default_expr {
                            self.tasks.push(CloneTask::Expr(d));
                        }
                    }
                }
                if let Some(body) = &cf.function_body {
                    match body {
                        ast::CreateFunctionBody::AsBeforeOptions(e)
                        | ast::CreateFunctionBody::AsAfterOptions(e)
                        | ast::CreateFunctionBody::Return(e) => {
                            self.tasks.push(CloneTask::Expr(e));
                        }
                    }
                }
            }
            Statement::CreateMacro {
                args, definition, ..
            } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                if let Some(args) = args {
                    for a in args {
                        if let Some(d) = &a.default_expr {
                            self.tasks.push(CloneTask::Expr(d));
                        }
                    }
                }
                match definition {
                    ast::MacroDefinition::Expr(e) => self.tasks.push(CloneTask::Expr(e)),
                    ast::MacroDefinition::Table(q) => self.tasks.push(CloneTask::Query(q)),
                }
            }
            Statement::CreateIndex(ci) => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                for obe in &ci.columns {
                    self.push_order_by_expr(obe);
                }
                for e in &ci.with {
                    self.tasks.push(CloneTask::Expr(e));
                }
                if let Some(p) = &ci.predicate {
                    self.tasks.push(CloneTask::Expr(p));
                }
            }
            Statement::Copy {
                source: ast::CopySource::Query(q),
                ..
            } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.tasks.push(CloneTask::Query(q));
            }
            Statement::Declare { stmts } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                for d in stmts {
                    if let Some(a) = &d.assignment {
                        match a {
                            ast::DeclareAssignment::Expr(e)
                            | ast::DeclareAssignment::Default(e)
                            | ast::DeclareAssignment::DuckAssignment(e)
                            | ast::DeclareAssignment::For(e)
                            | ast::DeclareAssignment::MsSqlAssignment(e) => {
                                self.tasks.push(CloneTask::Expr(e));
                            }
                        }
                    }
                    if let Some(q) = &d.for_query {
                        self.tasks.push(CloneTask::Query(q));
                    }
                }
            }
            Statement::Call(f) => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.push_function(f);
            }
            Statement::Assert { condition, message } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.tasks.push(CloneTask::Expr(condition));
                if let Some(m) = message {
                    self.tasks.push(CloneTask::Expr(m));
                }
            }
            Statement::Execute {
                parameters, using, ..
            } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                for e in parameters {
                    self.tasks.push(CloneTask::Expr(e));
                }
                for e in using {
                    self.tasks.push(CloneTask::Expr(e));
                }
            }
            Statement::SetVariable { value, .. } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                for e in value {
                    self.tasks.push(CloneTask::Expr(e));
                }
            }
            Statement::SetTimeZone { value, .. } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.tasks.push(CloneTask::Expr(value));
            }
            Statement::Analyze {
                partitions: Some(parts),
                ..
            }
            | Statement::Truncate {
                partitions: Some(parts),
                ..
            }
            | Statement::LoadData {
                partitioned: Some(parts),
                ..
            } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                for e in parts {
                    self.tasks.push(CloneTask::Expr(e));
                }
            }
            Statement::AttachDatabase {
                database_file_name, ..
            } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                self.tasks.push(CloneTask::Expr(database_file_name));
            }
            Statement::CreateRole {
                connection_limit,
                valid_until,
                password,
                ..
            } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                if let Some(e) = connection_limit {
                    self.tasks.push(CloneTask::Expr(e));
                }
                if let Some(e) = valid_until {
                    self.tasks.push(CloneTask::Expr(e));
                }
                if let Some(ast::Password::Password(e)) = password {
                    self.tasks.push(CloneTask::Expr(e));
                }
            }
            Statement::AlterTable { operations, .. } => {
                self.tasks.push(CloneTask::BuildStmt(stmt));
                for op in operations {
                    match op {
                        ast::AlterTableOperation::AddConstraint(ast::TableConstraint::Check {
                            expr,
                            ..
                        }) => self.tasks.push(CloneTask::Expr(expr)),
                        ast::AlterTableOperation::AddColumn { column_def, .. } => {
                            for co in &column_def.options {
                                self.push_col_option(&co.option);
                            }
                        }
                        ast::AlterTableOperation::AddProjection { select, .. } => {
                            self.push_select_items(&select.projection);
                            if let Some(ob) = &select.order_by {
                                self.push_order_by(ob);
                            }
                            if let Some(GroupByExpr::Expressions(exprs, _)) = &select.group_by {
                                for e in exprs {
                                    self.tasks.push(CloneTask::Expr(e));
                                }
                            }
                        }
                        ast::AlterTableOperation::AttachPartition { partition }
                        | ast::AlterTableOperation::DetachPartition { partition }
                        | ast::AlterTableOperation::FreezePartition { partition, .. }
                        | ast::AlterTableOperation::UnfreezePartition { partition, .. } => {
                            self.push_partition(partition);
                        }
                        ast::AlterTableOperation::RenamePartitions {
                            old_partitions,
                            new_partitions,
                        } => {
                            for e in old_partitions {
                                self.tasks.push(CloneTask::Expr(e));
                            }
                            for e in new_partitions {
                                self.tasks.push(CloneTask::Expr(e));
                            }
                        }
                        ast::AlterTableOperation::AddPartitions {
                            new_partitions, ..
                        } => {
                            for p in new_partitions {
                                self.push_partition(p);
                            }
                        }
                        ast::AlterTableOperation::DropPartitions { partitions, .. } => {
                            for e in partitions {
                                self.tasks.push(CloneTask::Expr(e));
                            }
                        }
                        ast::AlterTableOperation::ChangeColumn { options, .. }
                        | ast::AlterTableOperation::ModifyColumn { options, .. } => {
                            for opt in options {
                                self.push_col_option(opt);
                            }
                        }
                        ast::AlterTableOperation::ClusterBy { exprs } => {
                            for e in exprs {
                                self.tasks.push(CloneTask::Expr(e));
                            }
                        }
                        ast::AlterTableOperation::AlterColumn { op, .. } => match op {
                            ast::AlterColumnOperation::SetDefault { value } => {
                                self.tasks.push(CloneTask::Expr(value));
                            }
                            ast::AlterColumnOperation::SetDataType {
                                using: Some(e), ..
                            } => {
                                self.tasks.push(CloneTask::Expr(e));
                            }
                            ast::AlterColumnOperation::AddGenerated {
                                sequence_options: Some(opts),
                                ..
                            } => {
                                for so in opts {
                                    self.push_seq_option(so);
                                }
                            }
                            ast::AlterColumnOperation::SetNotNull
                            | ast::AlterColumnOperation::DropNotNull
                            | ast::AlterColumnOperation::DropDefault
                            | ast::AlterColumnOperation::SetDataType { using: None, .. }
                            | ast::AlterColumnOperation::AddGenerated {
                                sequence_options: None,
                                ..
                            } => {}
                        },
                        _ => {}
                    }
                }
            }
            other => self.stmts.push(other.clone()),
        }
    }

    fn build_stmt(&mut self, stmt: &Statement) -> Statement {
        match stmt {
            Statement::Query(_) => Statement::Query(Box::new(self.pop_query())),
            Statement::Explain {
                describe_alias,
                analyze,
                verbose,
                query_plan,
                format,
                options,
                ..
            } => Statement::Explain {
                describe_alias: *describe_alias,
                analyze: *analyze,
                verbose: *verbose,
                query_plan: *query_plan,
                statement: Box::new(self.pop_stmt()),
                format: format.clone(),
                options: options.clone(),
            },
            Statement::Prepare {
                name, data_types, ..
            } => Statement::Prepare {
                name: name.clone(),
                data_types: data_types.clone(),
                statement: Box::new(self.pop_stmt()),
            },
            Statement::CreateView {
                or_replace,
                materialized,
                name,
                columns,
                options,
                cluster_by,
                comment,
                with_no_schema_binding,
                if_not_exists,
                temporary,
                to,
                ..
            } => Statement::CreateView {
                or_replace: *or_replace,
                materialized: *materialized,
                name: name.clone(),
                columns: columns.clone(),
                query: Box::new(self.pop_query()),
                options: options.clone(),
                cluster_by: cluster_by.clone(),
                comment: comment.clone(),
                with_no_schema_binding: *with_no_schema_binding,
                if_not_exists: *if_not_exists,
                temporary: *temporary,
                to: to.clone(),
            },
            Statement::AlterView {
                name,
                columns,
                with_options,
                ..
            } => Statement::AlterView {
                name: name.clone(),
                columns: columns.clone(),
                query: Box::new(self.pop_query()),
                with_options: with_options.clone(),
            },
            Statement::Unload { to, with, .. } => Statement::Unload {
                query: Box::new(self.pop_query()),
                to: to.clone(),
                with: with.clone(),
            },
            Statement::Directory {
                overwrite,
                local,
                path,
                file_format,
                ..
            } => Statement::Directory {
                overwrite: *overwrite,
                local: *local,
                path: path.clone(),
                file_format: file_format.clone(),
                source: Box::new(self.pop_query()),
            },
            Statement::Cache {
                table_flag,
                table_name,
                has_as,
                options,
                query: Some(_),
            } => Statement::Cache {
                table_flag: table_flag.clone(),
                table_name: table_name.clone(),
                has_as: *has_as,
                options: options.clone(),
                query: Some(Box::new(self.pop_query())),
            },
            Statement::CreateTable(ct) => {
                let columns = ct
                    .columns
                    .iter()
                    .map(|col| ast::ColumnDef {
                        name: col.name.clone(),
                        data_type: col.data_type.clone(),
                        collation: col.collation.clone(),
                        options: col
                            .options
                            .iter()
                            .map(|co| ast::ColumnOptionDef {
                                name: co.name.clone(),
                                option: self.pop_col_option(&co.option),
                            })
                            .collect(),
                    })
                    .collect();
                let constraints = ct
                    .constraints
                    .iter()
                    .map(|c| match c {
                        ast::TableConstraint::Check { name, .. } => {
                            ast::TableConstraint::Check {
                                name: name.clone(),
                                expr: Box::new(self.pop_expr()),
                            }
                        }
                        other => other.clone(),
                    })
                    .collect();
                let query = ct.query.as_ref().map(|_| Box::new(self.pop_query()));
                let primary_key = ct.primary_key.as_ref().map(|_| Box::new(self.pop_expr()));
                let order_by = ct.order_by.as_ref().map(|ob| match ob {
                    ast::OneOrManyWithParens::One(_) => {
                        ast::OneOrManyWithParens::One(self.pop_expr())
                    }
                    ast::OneOrManyWithParens::Many(v) => ast::OneOrManyWithParens::Many(
                        (0..v.len()).map(|_| self.pop_expr()).collect(),
                    ),
                });
                let partition_by = ct.partition_by.as_ref().map(|_| Box::new(self.pop_expr()));
                let clustered_by = ct.clustered_by.as_ref().map(|cb| ast::ClusteredBy {
                    columns: cb.columns.clone(),
                    sorted_by: cb
                        .sorted_by
                        .as_ref()
                        .map(|sb| sb.iter().map(|o| self.pop_order_by_expr(o)).collect()),
                    num_buckets: cb.num_buckets.clone(),
                });
                let mut cloned = clone_create_table_shell(ct, query);
                cloned.columns = columns;
                cloned.constraints = constraints;
                cloned.primary_key = primary_key;
                cloned.order_by = order_by;
                cloned.partition_by = partition_by;
                cloned.clustered_by = clustered_by;
                Statement::CreateTable(cloned)
            }
            Statement::Insert(ins) => Statement::Insert(ast::Insert {
                or: ins.or,
                ignore: ins.ignore,
                into: ins.into,
                table_name: ins.table_name.clone(),
                table_alias: ins.table_alias.clone(),
                columns: ins.columns.clone(),
                overwrite: ins.overwrite,
                source: ins.source.as_ref().map(|_| Box::new(self.pop_query())),
                partitioned: ins
                    .partitioned
                    .as_ref()
                    .map(|parts| (0..parts.len()).map(|_| self.pop_expr()).collect()),
                after_columns: ins.after_columns.clone(),
                table: ins.table,
                on: ins.on.as_ref().map(|on| self.pop_on_insert(on)),
                returning: ins
                    .returning
                    .as_ref()
                    .map(|ret| self.pop_select_items(ret)),
                replace_into: ins.replace_into,
                priority: ins.priority,
                insert_alias: ins.insert_alias.clone(),
            }),
            Statement::Update {
                table,
                assignments,
                from,
                selection,
                returning,
                or,
            } => Statement::Update {
                table: self.pop_twj(table),
                assignments: assignments
                    .iter()
                    .map(|a| ast::Assignment {
                        target: a.target.clone(),
                        value: self.pop_expr(),
                    })
                    .collect(),
                from: from.as_ref().map(|f| self.pop_twj(f)),
                selection: selection.as_ref().map(|_| self.pop_expr()),
                returning: returning.as_ref().map(|ret| self.pop_select_items(ret)),
                or: *or,
            },
            Statement::Delete(del) => {
                let from = match &del.from {
                    ast::FromTable::WithFromKeyword(twjs) => ast::FromTable::WithFromKeyword(
                        twjs.iter().map(|t| self.pop_twj(t)).collect(),
                    ),
                    ast::FromTable::WithoutKeyword(twjs) => ast::FromTable::WithoutKeyword(
                        twjs.iter().map(|t| self.pop_twj(t)).collect(),
                    ),
                };
                let using = del
                    .using
                    .as_ref()
                    .map(|u| u.iter().map(|t| self.pop_twj(t)).collect());
                let selection = del.selection.as_ref().map(|_| self.pop_expr());
                let returning = del
                    .returning
                    .as_ref()
                    .map(|ret| self.pop_select_items(ret));
                let order_by = del
                    .order_by
                    .iter()
                    .map(|o| self.pop_order_by_expr(o))
                    .collect();
                let limit = del.limit.as_ref().map(|_| self.pop_expr());
                Statement::Delete(ast::Delete {
                    tables: del.tables.clone(),
                    from,
                    using,
                    selection,
                    returning,
                    order_by,
                    limit,
                })
            }
            Statement::Merge { into, clauses, .. } => Statement::Merge {
                into: *into,
                table: self.pop_factor(),
                source: self.pop_factor(),
                on: Box::new(self.pop_expr()),
                clauses: clauses
                    .iter()
                    .map(|clause| ast::MergeClause {
                        clause_kind: clause.clause_kind.clone(),
                        predicate: clause.predicate.as_ref().map(|_| self.pop_expr()),
                        action: match &clause.action {
                            ast::MergeAction::Insert(ins) => {
                                ast::MergeAction::Insert(ast::MergeInsertExpr {
                                    columns: ins.columns.clone(),
                                    kind: match &ins.kind {
                                        ast::MergeInsertKind::Values(v) => {
                                            ast::MergeInsertKind::Values(ast::Values {
                                                explicit_row: v.explicit_row,
                                                rows: v
                                                    .rows
                                                    .iter()
                                                    .map(|row| {
                                                        (0..row.len())
                                                            .map(|_| self.pop_expr())
                                                            .collect()
                                                    })
                                                    .collect(),
                                            })
                                        }
                                        ast::MergeInsertKind::Row => ast::MergeInsertKind::Row,
                                    },
                                })
                            }
                            ast::MergeAction::Update { assignments } => {
                                ast::MergeAction::Update {
                                    assignments: assignments
                                        .iter()
                                        .map(|a| ast::Assignment {
                                            target: a.target.clone(),
                                            value: self.pop_expr(),
                                        })
                                        .collect(),
                                }
                            }
                            ast::MergeAction::Delete => ast::MergeAction::Delete,
                        },
                    })
                    .collect(),
            },
            Statement::CreatePolicy {
                name,
                table_name,
                policy_type,
                command,
                to,
                using,
                with_check,
            } => Statement::CreatePolicy {
                name: name.clone(),
                table_name: table_name.clone(),
                policy_type: policy_type.clone(),
                command: command.clone(),
                to: to.clone(),
                using: using.as_ref().map(|_| self.pop_expr()),
                with_check: with_check.as_ref().map(|_| self.pop_expr()),
            },
            Statement::AlterPolicy {
                name,
                table_name,
                operation:
                    ast::AlterPolicyOperation::Apply {
                        to,
                        using,
                        with_check,
                    },
            } => Statement::AlterPolicy {
                name: name.clone(),
                table_name: table_name.clone(),
                operation: ast::AlterPolicyOperation::Apply {
                    to: to.clone(),
                    using: using.as_ref().map(|_| self.pop_expr()),
                    with_check: with_check.as_ref().map(|_| self.pop_expr()),
                },
            },
            Statement::CreateProcedure {
                or_alter,
                name,
                params,
                body,
            } => Statement::CreateProcedure {
                or_alter: *or_alter,
                name: name.clone(),
                params: params.clone(),
                body: (0..body.len()).map(|_| self.pop_stmt()).collect(),
            },
            Statement::CreateTrigger {
                or_replace,
                is_constraint,
                name,
                period,
                events,
                table_name,
                referenced_table_name,
                referencing,
                trigger_object,
                include_each,
                condition: Some(_),
                exec_body,
                characteristics,
            } => Statement::CreateTrigger {
                or_replace: *or_replace,
                is_constraint: *is_constraint,
                name: name.clone(),
                period: *period,
                events: events.clone(),
                table_name: table_name.clone(),
                referenced_table_name: referenced_table_name.clone(),
                referencing: referencing.clone(),
                trigger_object: *trigger_object,
                include_each: *include_each,
                condition: Some(self.pop_expr()),
                exec_body: exec_body.clone(),
                characteristics: characteristics.clone(),
            },
            Statement::CreateFunction(cf) => Statement::CreateFunction(ast::CreateFunction {
                or_replace: cf.or_replace,
                temporary: cf.temporary,
                if_not_exists: cf.if_not_exists,
                name: cf.name.clone(),
                args: cf.args.as_ref().map(|args| {
                    args.iter()
                        .map(|a| ast::OperateFunctionArg {
                            mode: a.mode.clone(),
                            name: a.name.clone(),
                            data_type: a.data_type.clone(),
                            default_expr: a.default_expr.as_ref().map(|_| self.pop_expr()),
                        })
                        .collect()
                }),
                return_type: cf.return_type.clone(),
                function_body: cf.function_body.as_ref().map(|body| match body {
                    ast::CreateFunctionBody::AsBeforeOptions(_) => {
                        ast::CreateFunctionBody::AsBeforeOptions(self.pop_expr())
                    }
                    ast::CreateFunctionBody::AsAfterOptions(_) => {
                        ast::CreateFunctionBody::AsAfterOptions(self.pop_expr())
                    }
                    ast::CreateFunctionBody::Return(_) => {
                        ast::CreateFunctionBody::Return(self.pop_expr())
                    }
                }),
                behavior: cf.behavior.clone(),
                called_on_null: cf.called_on_null.clone(),
                parallel: cf.parallel.clone(),
                using: cf.using.clone(),
                language: cf.language.clone(),
                determinism_specifier: cf.determinism_specifier.clone(),
                options: cf.options.clone(),
                remote_connection: cf.remote_connection.clone(),
            }),
            Statement::CreateMacro {
                or_replace,
                temporary,
                name,
                args,
                definition,
            } => Statement::CreateMacro {
                or_replace: *or_replace,
                temporary: *temporary,
                name: name.clone(),
                args: args.as_ref().map(|args| {
                    args.iter()
                        .map(|a| ast::MacroArg {
                            name: a.name.clone(),
                            default_expr: a.default_expr.as_ref().map(|_| self.pop_expr()),
                        })
                        .collect()
                }),
                definition: match definition {
                    ast::MacroDefinition::Expr(_) => ast::MacroDefinition::Expr(self.pop_expr()),
                    ast::MacroDefinition::Table(_) => {
                        ast::MacroDefinition::Table(Box::new(self.pop_query()))
                    }
                },
            },
            Statement::CreateIndex(ci) => Statement::CreateIndex(ast::CreateIndex {
                name: ci.name.clone(),
                table_name: ci.table_name.clone(),
                using: ci.using.clone(),
                columns: ci
                    .columns
                    .iter()
                    .map(|o| self.pop_order_by_expr(o))
                    .collect(),
                unique: ci.unique,
                concurrently: ci.concurrently,
                if_not_exists: ci.if_not_exists,
                include: ci.include.clone(),
                nulls_distinct: ci.nulls_distinct,
                with: (0..ci.with.len()).map(|_| self.pop_expr()).collect(),
                predicate: ci.predicate.as_ref().map(|_| self.pop_expr()),
            }),
            Statement::Copy {
                source: ast::CopySource::Query(_),
                to,
                target,
                options,
                legacy_options,
                values,
            } => Statement::Copy {
                source: ast::CopySource::Query(Box::new(self.pop_query())),
                to: *to,
                target: target.clone(),
                options: options.clone(),
                legacy_options: legacy_options.clone(),
                values: values.clone(),
            },
            Statement::Declare { stmts } => Statement::Declare {
                stmts: stmts
                    .iter()
                    .map(|d| ast::Declare {
                        names: d.names.clone(),
                        data_type: d.data_type.clone(),
                        assignment: d.assignment.as_ref().map(|a| match a {
                            ast::DeclareAssignment::Expr(_) => {
                                ast::DeclareAssignment::Expr(Box::new(self.pop_expr()))
                            }
                            ast::DeclareAssignment::Default(_) => {
                                ast::DeclareAssignment::Default(Box::new(self.pop_expr()))
                            }
                            ast::DeclareAssignment::DuckAssignment(_) => {
                                ast::DeclareAssignment::DuckAssignment(Box::new(self.pop_expr()))
                            }
                            ast::DeclareAssignment::For(_) => {
                                ast::DeclareAssignment::For(Box::new(self.pop_expr()))
                            }
                            ast::DeclareAssignment::MsSqlAssignment(_) => {
                                ast::DeclareAssignment::MsSqlAssignment(Box::new(self.pop_expr()))
                            }
                        }),
                        declare_type: d.declare_type.clone(),
                        binary: d.binary,
                        sensitive: d.sensitive,
                        scroll: d.scroll,
                        hold: d.hold,
                        for_query: d.for_query.as_ref().map(|_| Box::new(self.pop_query())),
                    })
                    .collect(),
            },
            Statement::Call(f) => Statement::Call(self.pop_function(f)),
            Statement::Assert { message, .. } => Statement::Assert {
                condition: self.pop_expr(),
                message: message.as_ref().map(|_| self.pop_expr()),
            },
            Statement::Execute {
                name,
                parameters,
                has_parentheses,
                using,
            } => Statement::Execute {
                name: name.clone(),
                parameters: (0..parameters.len()).map(|_| self.pop_expr()).collect(),
                has_parentheses: *has_parentheses,
                using: (0..using.len()).map(|_| self.pop_expr()).collect(),
            },
            Statement::SetVariable {
                local,
                hivevar,
                variables,
                value,
            } => Statement::SetVariable {
                local: *local,
                hivevar: *hivevar,
                variables: variables.clone(),
                value: (0..value.len()).map(|_| self.pop_expr()).collect(),
            },
            Statement::SetTimeZone { local, .. } => Statement::SetTimeZone {
                local: *local,
                value: self.pop_expr(),
            },
            Statement::Analyze {
                table_name,
                partitions: Some(parts),
                for_columns,
                columns,
                cache_metadata,
                noscan,
                compute_statistics,
            } => Statement::Analyze {
                table_name: table_name.clone(),
                partitions: Some((0..parts.len()).map(|_| self.pop_expr()).collect()),
                for_columns: *for_columns,
                columns: columns.clone(),
                cache_metadata: *cache_metadata,
                noscan: *noscan,
                compute_statistics: *compute_statistics,
            },
            Statement::Truncate {
                table_names,
                partitions: Some(parts),
                table,
                only,
                identity,
                cascade,
                on_cluster,
            } => Statement::Truncate {
                table_names: table_names.clone(),
                partitions: Some((0..parts.len()).map(|_| self.pop_expr()).collect()),
                table: *table,
                only: *only,
                identity: identity.clone(),
                cascade: cascade.clone(),
                on_cluster: on_cluster.clone(),
            },
            Statement::LoadData {
                local,
                inpath,
                overwrite,
                table_name,
                partitioned: Some(parts),
                table_format,
            } => Statement::LoadData {
                local: *local,
                inpath: inpath.clone(),
                overwrite: *overwrite,
                table_name: table_name.clone(),
                partitioned: Some((0..parts.len()).map(|_| self.pop_expr()).collect()),
                table_format: table_format.clone(),
            },
            Statement::AttachDatabase {
                schema_name,
                database,
                ..
            } => Statement::AttachDatabase {
                schema_name: schema_name.clone(),
                database_file_name: self.pop_expr(),
                database: *database,
            },
            Statement::CreateRole {
                names,
                if_not_exists,
                login,
                inherit,
                bypassrls,
                password,
                superuser,
                create_db,
                create_role,
                replication,
                connection_limit,
                valid_until,
                in_role,
                in_group,
                role,
                user,
                admin,
                authorization_owner,
            } => Statement::CreateRole {
                names: names.clone(),
                if_not_exists: *if_not_exists,
                login: *login,
                inherit: *inherit,
                bypassrls: *bypassrls,
                superuser: *superuser,
                create_db: *create_db,
                create_role: *create_role,
                replication: *replication,
                connection_limit: connection_limit.as_ref().map(|_| self.pop_expr()),
                valid_until: valid_until.as_ref().map(|_| self.pop_expr()),
                password: password.as_ref().map(|p| match p {
                    ast::Password::Password(_) => ast::Password::Password(self.pop_expr()),
                    ast::Password::NullPassword => ast::Password::NullPassword,
                }),
                in_role: in_role.clone(),
                in_group: in_group.clone(),
                role: role.clone(),
                user: user.clone(),
                admin: admin.clone(),
                authorization_owner: authorization_owner.clone(),
            },
            Statement::AlterTable {
                name,
                if_exists,
                only,
                operations,
                location,
                on_cluster,
            } => Statement::AlterTable {
                name: name.clone(),
                if_exists: *if_exists,
                only: *only,
                operations: operations
                    .iter()
                    .map(|op| match op {
                        ast::AlterTableOperation::AddConstraint(ast::TableConstraint::Check {
                            name,
                            ..
                        }) => ast::AlterTableOperation::AddConstraint(
                            ast::TableConstraint::Check {
                                name: name.clone(),
                                expr: Box::new(self.pop_expr()),
                            },
                        ),
                        ast::AlterTableOperation::AddColumn {
                            column_keyword,
                            if_not_exists,
                            column_def,
                            column_position,
                        } => ast::AlterTableOperation::AddColumn {
                            column_keyword: *column_keyword,
                            if_not_exists: *if_not_exists,
                            column_def: ast::ColumnDef {
                                name: column_def.name.clone(),
                                data_type: column_def.data_type.clone(),
                                collation: column_def.collation.clone(),
                                options: column_def
                                    .options
                                    .iter()
                                    .map(|co| ast::ColumnOptionDef {
                                        name: co.name.clone(),
                                        option: self.pop_col_option(&co.option),
                                    })
                                    .collect(),
                            },
                            column_position: column_position.clone(),
                        },
                        ast::AlterTableOperation::AddProjection {
                            if_not_exists,
                            name,
                            select,
                        } => ast::AlterTableOperation::AddProjection {
                            if_not_exists: *if_not_exists,
                            name: name.clone(),
                            select: ast::ProjectionSelect {
                                projection: self.pop_select_items(&select.projection),
                                order_by: select.order_by.as_ref().map(|o| self.pop_order_by(o)),
                                group_by: select.group_by.as_ref().map(|gb| match gb {
                                    GroupByExpr::All(m) => GroupByExpr::All(m.clone()),
                                    GroupByExpr::Expressions(exprs, m) => GroupByExpr::Expressions(
                                        (0..exprs.len()).map(|_| self.pop_expr()).collect(),
                                        m.clone(),
                                    ),
                                }),
                            },
                        },
                        ast::AlterTableOperation::AttachPartition { partition } => {
                            ast::AlterTableOperation::AttachPartition {
                                partition: self.pop_partition(partition),
                            }
                        }
                        ast::AlterTableOperation::DetachPartition { partition } => {
                            ast::AlterTableOperation::DetachPartition {
                                partition: self.pop_partition(partition),
                            }
                        }
                        ast::AlterTableOperation::FreezePartition {
                            partition,
                            with_name,
                        } => ast::AlterTableOperation::FreezePartition {
                            partition: self.pop_partition(partition),
                            with_name: with_name.clone(),
                        },
                        ast::AlterTableOperation::UnfreezePartition {
                            partition,
                            with_name,
                        } => ast::AlterTableOperation::UnfreezePartition {
                            partition: self.pop_partition(partition),
                            with_name: with_name.clone(),
                        },
                        ast::AlterTableOperation::RenamePartitions {
                            old_partitions,
                            new_partitions,
                        } => ast::AlterTableOperation::RenamePartitions {
                            old_partitions: (0..old_partitions.len())
                                .map(|_| self.pop_expr())
                                .collect(),
                            new_partitions: (0..new_partitions.len())
                                .map(|_| self.pop_expr())
                                .collect(),
                        },
                        ast::AlterTableOperation::AddPartitions {
                            if_not_exists,
                            new_partitions,
                        } => ast::AlterTableOperation::AddPartitions {
                            if_not_exists: *if_not_exists,
                            new_partitions: new_partitions
                                .iter()
                                .map(|p| self.pop_partition(p))
                                .collect(),
                        },
                        ast::AlterTableOperation::DropPartitions {
                            partitions,
                            if_exists,
                        } => ast::AlterTableOperation::DropPartitions {
                            partitions: (0..partitions.len()).map(|_| self.pop_expr()).collect(),
                            if_exists: *if_exists,
                        },
                        ast::AlterTableOperation::ChangeColumn {
                            old_name,
                            new_name,
                            data_type,
                            options,
                            column_position,
                        } => ast::AlterTableOperation::ChangeColumn {
                            old_name: old_name.clone(),
                            new_name: new_name.clone(),
                            data_type: data_type.clone(),
                            options: options.iter().map(|o| self.pop_col_option(o)).collect(),
                            column_position: column_position.clone(),
                        },
                        ast::AlterTableOperation::ModifyColumn {
                            col_name,
                            data_type,
                            options,
                            column_position,
                        } => ast::AlterTableOperation::ModifyColumn {
                            col_name: col_name.clone(),
                            data_type: data_type.clone(),
                            options: options.iter().map(|o| self.pop_col_option(o)).collect(),
                            column_position: column_position.clone(),
                        },
                        ast::AlterTableOperation::ClusterBy { exprs } => {
                            ast::AlterTableOperation::ClusterBy {
                                exprs: (0..exprs.len()).map(|_| self.pop_expr()).collect(),
                            }
                        }
                        ast::AlterTableOperation::AlterColumn { column_name, op } => {
                            ast::AlterTableOperation::AlterColumn {
                                column_name: column_name.clone(),
                                op: match op {
                                    ast::AlterColumnOperation::SetNotNull => {
                                        ast::AlterColumnOperation::SetNotNull
                                    }
                                    ast::AlterColumnOperation::DropNotNull => {
                                        ast::AlterColumnOperation::DropNotNull
                                    }
                                    ast::AlterColumnOperation::SetDefault { .. } => {
                                        ast::AlterColumnOperation::SetDefault {
                                            value: self.pop_expr(),
                                        }
                                    }
                                    ast::AlterColumnOperation::DropDefault => {
                                        ast::AlterColumnOperation::DropDefault
                                    }
                                    ast::AlterColumnOperation::SetDataType { data_type, using } => {
                                        ast::AlterColumnOperation::SetDataType {
                                            data_type: data_type.clone(),
                                            using: using.as_ref().map(|_| self.pop_expr()),
                                        }
                                    }
                                    ast::AlterColumnOperation::AddGenerated {
                                        generated_as,
                                        sequence_options,
                                    } => ast::AlterColumnOperation::AddGenerated {
                                        generated_as: generated_as.clone(),
                                        sequence_options: sequence_options.as_ref().map(|opts| {
                                            opts.iter().map(|so| self.pop_seq_option(so)).collect()
                                        }),
                                    },
                                },
                            }
                        }
                        other => other.clone(),
                    })
                    .collect(),
                location: location.clone(),
                on_cluster: on_cluster.clone(),
            },
            other => other.clone(),
        }
    }

    fn run(&mut self) {
        while let Some(task) = self.tasks.pop() {
            match task {
                CloneTask::Stmt(st) => self.visit_stmt(st),
                CloneTask::BuildStmt(st) => {
                    let built = self.build_stmt(st);
                    self.stmts.push(built);
                }
                CloneTask::Query(q) => {
                    self.tasks.push(CloneTask::BuildQuery(q));
                    if let Some(with) = &q.with {
                        for cte in &with.cte_tables {
                            self.tasks.push(CloneTask::Query(&cte.query));
                        }
                    }
                    self.tasks.push(CloneTask::SetExpr(&q.body));
                    if let Some(ob) = &q.order_by {
                        self.push_order_by(ob);
                    }
                    if let Some(lim) = &q.limit {
                        self.tasks.push(CloneTask::Expr(lim));
                    }
                    for e in &q.limit_by {
                        self.tasks.push(CloneTask::Expr(e));
                    }
                    if let Some(off) = &q.offset {
                        self.tasks.push(CloneTask::Expr(&off.value));
                    }
                    if let Some(fetch) = &q.fetch {
                        if let Some(qty) = &fetch.quantity {
                            self.tasks.push(CloneTask::Expr(qty));
                        }
                    }
                }
                CloneTask::BuildQuery(q) => {
                    let with = q.with.as_ref().map(|w| With {
                        with_token: w.with_token.clone(),
                        recursive: w.recursive,
                        cte_tables: w
                            .cte_tables
                            .iter()
                            .map(|cte| Cte {
                                alias: cte.alias.clone(),
                                query: Box::new(self.pop_query()),
                                from: cte.from.clone(),
                                materialized: cte.materialized.clone(),
                                closing_paren_token: cte.closing_paren_token.clone(),
                            })
                            .collect(),
                    });
                    let body = Box::new(self.pop_set_expr());
                    let order_by = q.order_by.as_ref().map(|ob| self.pop_order_by(ob));
                    let limit = q.limit.as_ref().map(|_| self.pop_expr());
                    let limit_by = (0..q.limit_by.len()).map(|_| self.pop_expr()).collect();
                    let offset = q.offset.as_ref().map(|o| ast::Offset {
                        value: self.pop_expr(),
                        rows: o.rows,
                    });
                    let fetch = q.fetch.as_ref().map(|f| ast::Fetch {
                        with_ties: f.with_ties,
                        percent: f.percent,
                        quantity: f.quantity.as_ref().map(|_| self.pop_expr()),
                    });
                    self.queries.push(Query {
                        with,
                        body,
                        order_by,
                        limit,
                        limit_by,
                        offset,
                        fetch,
                        locks: q.locks.clone(),
                        for_clause: q.for_clause.clone(),
                        settings: q.settings.clone(),
                        format_clause: q.format_clause.clone(),
                    });
                }
                CloneTask::SetExpr(se) => match se {
                    SetExpr::SetOperation {
                        op,
                        set_quantifier,
                        left,
                        right,
                    } => {
                        self.tasks.push(CloneTask::BuildSetOp {
                            op: *op,
                            set_quantifier: *set_quantifier,
                        });
                        self.tasks.push(CloneTask::SetExpr(left));
                        self.tasks.push(CloneTask::SetExpr(right));
                    }
                    SetExpr::Query(q) => {
                        self.tasks.push(CloneTask::BuildSetQuery);
                        self.tasks.push(CloneTask::Query(q));
                    }
                    SetExpr::Select(sel) => self.visit_select(sel),
                    SetExpr::Values(v) => {
                        self.tasks.push(CloneTask::BuildValues(v));
                        for row in &v.rows {
                            for e in row {
                                self.tasks.push(CloneTask::Expr(e));
                            }
                        }
                    }
                    SetExpr::Insert(st) => {
                        self.tasks.push(CloneTask::BuildSetInsert);
                        self.tasks.push(CloneTask::Stmt(st));
                    }
                    SetExpr::Update(st) => {
                        self.tasks.push(CloneTask::BuildSetUpdate);
                        self.tasks.push(CloneTask::Stmt(st));
                    }
                    SetExpr::Table(t) => self.set_exprs.push(SetExpr::Table(t.clone())),
                },
                CloneTask::BuildSetOp { op, set_quantifier } => {
                    let left = self.pop_set_expr();
                    let right = self.pop_set_expr();
                    self.set_exprs.push(SetExpr::SetOperation {
                        op,
                        set_quantifier,
                        left: Box::new(left),
                        right: Box::new(right),
                    });
                }
                CloneTask::BuildSetQuery => {
                    let q = self.pop_query();
                    self.set_exprs.push(SetExpr::Query(Box::new(q)));
                }
                CloneTask::BuildSetInsert => {
                    let st = self.pop_stmt();
                    self.set_exprs.push(SetExpr::Insert(st));
                }
                CloneTask::BuildSetUpdate => {
                    let st = self.pop_stmt();
                    self.set_exprs.push(SetExpr::Update(st));
                }
                CloneTask::BuildValues(v) => {
                    let rows = v
                        .rows
                        .iter()
                        .map(|row| (0..row.len()).map(|_| self.pop_expr()).collect())
                        .collect();
                    self.set_exprs.push(SetExpr::Values(ast::Values {
                        explicit_row: v.explicit_row,
                        rows,
                    }));
                }
                CloneTask::BuildSelect(sel) => {
                    let built = self.build_select(sel);
                    self.set_exprs.push(SetExpr::Select(Box::new(built)));
                }
                CloneTask::Factor(tf) => self.visit_factor(tf),
                CloneTask::BuildFactor(tf) => {
                    let built = self.build_factor(tf);
                    self.factors.push(built);
                }
                CloneTask::Expr(e) => self.visit_expr(e),
                CloneTask::BuildExpr(e) => {
                    let built = self.build_expr(e);
                    self.exprs.push(built);
                }
            }
        }
    }
}

fn clone_create_table_shell(ct: &ast::CreateTable, query: Option<Box<Query>>) -> ast::CreateTable {
    ast::CreateTable {
        or_replace: ct.or_replace,
        temporary: ct.temporary,
        external: ct.external,
        global: ct.global,
        if_not_exists: ct.if_not_exists,
        transient: ct.transient,
        volatile: ct.volatile,
        name: ct.name.clone(),
        columns: Vec::new(),
        constraints: Vec::new(),
        hive_distribution: ct.hive_distribution.clone(),
        hive_formats: ct.hive_formats.clone(),
        table_properties: ct.table_properties.clone(),
        with_options: ct.with_options.clone(),
        file_format: ct.file_format.clone(),
        location: ct.location.clone(),
        query,
        without_rowid: ct.without_rowid,
        like: ct.like.clone(),
        clone: ct.clone.clone(),
        engine: ct.engine.clone(),
        comment: ct.comment.clone(),
        auto_increment_offset: ct.auto_increment_offset,
        default_charset: ct.default_charset.clone(),
        collation: ct.collation.clone(),
        on_commit: ct.on_commit.clone(),
        on_cluster: ct.on_cluster.clone(),
        primary_key: None,
        order_by: None,
        partition_by: None,
        cluster_by: ct.cluster_by.clone(),
        clustered_by: None,
        options: ct.options.clone(),
        strict: ct.strict,
        copy_grants: ct.copy_grants,
        enable_schema_evolution: ct.enable_schema_evolution,
        change_tracking: ct.change_tracking,
        data_retention_time_in_days: ct.data_retention_time_in_days,
        max_data_extension_time_in_days: ct.max_data_extension_time_in_days,
        default_ddl_collation: ct.default_ddl_collation.clone(),
        with_aggregation_policy: ct.with_aggregation_policy.clone(),
        with_row_access_policy: ct.with_row_access_policy.clone(),
        with_tags: ct.with_tags.clone(),
    }
}

/// Iteratively clone a `SetExpr` without stack recursion.
pub(crate) fn clone_set_expr_iterative(expr: &SetExpr) -> SetExpr {
    let mut eng = CloneEngine::new();
    eng.tasks.push(CloneTask::SetExpr(expr));
    eng.run();
    eng.pop_set_expr()
}

/// Iteratively clone a `Query` without stack recursion.
pub(crate) fn clone_query_iterative(query: &Query) -> Query {
    let mut eng = CloneEngine::new();
    eng.tasks.push(CloneTask::Query(query));
    eng.run();
    eng.pop_query()
}

pub(crate) fn clone_expr_iterative(expr: &Expr) -> Expr {
    let mut eng = CloneEngine::new();
    eng.tasks.push(CloneTask::Expr(expr));
    eng.run();
    eng.pop_expr()
}

/// Iteratively clone a `Statement` without overflowing the stack on deep set-ops.
pub(crate) fn clone_statement_iterative(stmt: &Statement) -> Statement {
    let mut eng = CloneEngine::new();
    eng.tasks.push(CloneTask::Stmt(stmt));
    eng.run();
    eng.pop_stmt()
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

fn dummy_table_query() -> Query {
    Query {
        with: None,
        body: Box::new(SetExpr::Table(Box::new(ast::Table {
            table_name: Some("__hdb_stub__".to_string()),
            schema_name: None,
        }))),
        order_by: None,
        limit: None,
        limit_by: Vec::new(),
        offset: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
    }
}

/// Format a `Statement` to SQL iteratively over deep `Query`/`SetExpr` spines.
pub(crate) fn format_statement_iterative(stmt: &Statement) -> String {
    let mut out = String::new();
    let mut cur = stmt;
    loop {
        match cur {
            Statement::Explain {
                describe_alias,
                analyze,
                verbose,
                query_plan,
                statement,
                format,
                options,
            } => {
                let _ = write!(out, "{describe_alias} ");
                if *query_plan {
                    out.push_str("QUERY PLAN ");
                }
                if *analyze {
                    out.push_str("ANALYZE ");
                }
                if *verbose {
                    out.push_str("VERBOSE ");
                }
                if let Some(fmt) = format {
                    let _ = write!(out, "FORMAT {fmt} ");
                }
                if let Some(opts) = options {
                    let _ = write!(out, "({}) ", ast::display_comma_separated(opts));
                }
                cur = statement;
            }
            Statement::Prepare {
                name,
                data_types,
                statement,
            } => {
                let _ = write!(out, "PREPARE {name} ");
                if !data_types.is_empty() {
                    let _ = write!(out, "({}) ", ast::display_comma_separated(data_types));
                }
                out.push_str("AS ");
                cur = statement;
            }
            Statement::Query(q) => {
                out.push_str(&format_query_iterative(q));
                return out;
            }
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
            } => {
                let stub = Statement::CreateView {
                    or_replace: *or_replace,
                    materialized: *materialized,
                    name: name.clone(),
                    columns: columns.clone(),
                    query: Box::new(dummy_table_query()),
                    options: options.clone(),
                    cluster_by: cluster_by.clone(),
                    comment: comment.clone(),
                    with_no_schema_binding: *with_no_schema_binding,
                    if_not_exists: *if_not_exists,
                    temporary: *temporary,
                    to: to.clone(),
                };
                let rendered = stub.to_string();
                let marker = if *with_no_schema_binding {
                    "TABLE __hdb_stub__ WITH NO SCHEMA BINDING"
                } else {
                    "TABLE __hdb_stub__"
                };
                if let Some(prefix) = rendered.strip_suffix(marker) {
                    out.push_str(prefix);
                    out.push_str(&format_query_iterative(query));
                    if *with_no_schema_binding {
                        out.push_str(" WITH NO SCHEMA BINDING");
                    }
                } else {
                    out.push_str(&rendered);
                }
                return out;
            }
            Statement::AlterView {
                name,
                columns,
                query,
                with_options,
            } => {
                let stub = Statement::AlterView {
                    name: name.clone(),
                    columns: columns.clone(),
                    query: Box::new(dummy_table_query()),
                    with_options: with_options.clone(),
                };
                let rendered = stub.to_string();
                if let Some(prefix) = rendered.strip_suffix("TABLE __hdb_stub__") {
                    out.push_str(prefix);
                    out.push_str(&format_query_iterative(query));
                } else {
                    out.push_str(&rendered);
                }
                return out;
            }
            Statement::CreateTable(ct) if ct.query.is_some() => {
                if let Some(ref q) = ct.query {
                    let mut stub_ct = clone_create_table_shell(ct, Some(Box::new(dummy_table_query())));
                    stub_ct.columns = ct.columns.clone();
                    stub_ct.constraints = ct.constraints.clone();
                    stub_ct.primary_key = ct
                        .primary_key
                        .as_ref()
                        .map(|e| Box::new(clone_expr_iterative(e)));
                    stub_ct.order_by = ct.order_by.as_ref().map(|ob| match ob {
                        ast::OneOrManyWithParens::One(e) => {
                            ast::OneOrManyWithParens::One(clone_expr_iterative(e))
                        }
                        ast::OneOrManyWithParens::Many(v) => ast::OneOrManyWithParens::Many(
                            v.iter().map(clone_expr_iterative).collect(),
                        ),
                    });
                    stub_ct.partition_by = ct
                        .partition_by
                        .as_ref()
                        .map(|e| Box::new(clone_expr_iterative(e)));
                    stub_ct.clustered_by = ct.clustered_by.clone();
                    let rendered = Statement::CreateTable(stub_ct).to_string();
                    if let Some(prefix) = rendered.strip_suffix("TABLE __hdb_stub__") {
                        out.push_str(prefix);
                        out.push_str(&format_query_iterative(q));
                    } else {
                        out.push_str(&rendered);
                    }
                }
                return out;
            }
            Statement::Directory {
                overwrite,
                local,
                path,
                file_format,
                source,
            } => {
                let stub = Statement::Directory {
                    overwrite: *overwrite,
                    local: *local,
                    path: path.clone(),
                    file_format: file_format.clone(),
                    source: Box::new(dummy_table_query()),
                };
                let rendered = stub.to_string();
                if let Some(prefix) = rendered.strip_suffix("TABLE __hdb_stub__") {
                    out.push_str(prefix);
                    out.push_str(&format_query_iterative(source));
                } else {
                    out.push_str(&rendered);
                }
                return out;
            }
            Statement::Unload { query, to, with } => {
                let _ = write!(out, "UNLOAD({}) TO {to}", format_query_iterative(query));
                if !with.is_empty() {
                    let _ = write!(out, " WITH ({})", ast::display_comma_separated(with));
                }
                return out;
            }
            Statement::Cache {
                table_flag,
                table_name,
                has_as,
                options,
                query: Some(q),
            } => {
                let stub = Statement::Cache {
                    table_flag: table_flag.clone(),
                    table_name: table_name.clone(),
                    has_as: *has_as,
                    options: options.clone(),
                    query: Some(Box::new(dummy_table_query())),
                };
                let rendered = stub.to_string();
                if let Some(prefix) = rendered.strip_suffix("TABLE __hdb_stub__") {
                    out.push_str(prefix);
                    out.push_str(&format_query_iterative(q));
                } else {
                    out.push_str(&rendered);
                }
                return out;
            }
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
                    out.push_str(&prefix);
                } else {
                    let _ = write!(out, "{ins}");
                }
                return out;
            }
            other => {
                let _ = write!(out, "{other}");
                return out;
            }
        }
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
