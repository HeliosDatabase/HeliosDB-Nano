//! Applying the policies: the plan rewrite for reads and the row checks for
//! writes.
//!
//! Reads. A read policy on table T becomes part of T's scan leaf, as the scan's
//! own predicate, which the executor evaluates against the full base row
//! before any projection. [`Rewriter`] walks the whole plan (an exhaustive
//! match, so a new plan node cannot be forgotten) and every query embedded in
//! an expression. A view is expanded by the planner before this runs, so the
//! tables under it are filtered as the reader. A materialized view's stored
//! rows are filtered by its base tables' policies when [`super::derived`] can
//! prove that equivalent, and refused otherwise.
//!
//! Writes. [`RlsWriteGuard`] is built once per statement: `USING` filters the
//! rows an UPDATE or DELETE can see, `WITH CHECK` (or `USING` when there is
//! none) must hold for every row an INSERT or UPDATE writes.
//!
//! A policy that cannot be parsed or applied fails the statement. Nothing here
//! falls back to "no policy".

use std::cell::RefCell;
use std::sync::Arc;

use super::decide::{Decision, RlsIdentity, INFINITE_RECURSION};
use super::derived;
use super::record::{PolicyCommand, PolicyRecord};
use crate::sql::{self, BinaryOperator, LogicalExpr, LogicalPlan};
use crate::storage::StorageEngine;
use crate::{EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

/// Active RLS override when DML entered through a partitioned parent table.
/// Evaluates the parent's policies (suppressing child policies) with optional
/// command override and phase masks for cross-partition UPDATE moves.
#[derive(Clone)]
pub(crate) struct RlsPartitionScope {
    pub(crate) policy_table: String,
    pub(crate) command_override: Option<&'static str>,
    pub(crate) skip_using: bool,
    pub(crate) skip_with_check: bool,
}

thread_local! {
    static RLS_PARTITION_SCOPE: RefCell<Option<RlsPartitionScope>> = const { RefCell::new(None) };
}

pub(crate) struct RlsPartitionScopeGuard(Option<RlsPartitionScope>);

impl RlsPartitionScopeGuard {
    pub(crate) fn enter(scope: RlsPartitionScope) -> Self {
        let prev = RLS_PARTITION_SCOPE.with(|s| s.replace(Some(scope)));
        Self(prev)
    }
}

impl Drop for RlsPartitionScopeGuard {
    fn drop(&mut self) {
        let prev = self.0.take();
        RLS_PARTITION_SCOPE.with(|s| *s.borrow_mut() = prev);
    }
}

pub(crate) type SetAsideForUserCode = crate::user_code::SetAside<Option<RlsPartitionScope>>;

/// The policies of the tables a routine names hold for its statements
/// ([`crate::user_code`]).
pub(crate) fn set_aside_for_user_code() -> SetAsideForUserCode {
    crate::user_code::SetAside::of(&RLS_PARTITION_SCOPE)
}

pub(crate) fn active_rls_partition_scope() -> Option<RlsPartitionScope> {
    RLS_PARTITION_SCOPE.with(|s| s.borrow().clone())
}

/// Which clause of a policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    /// `USING`: the rows that exist and may be seen.
    Using,
    /// `WITH CHECK`: the rows that may be written; `USING` when absent.
    Check,
}

/// The predicate the policies of one table come to, for one command.
pub(crate) struct TablePredicate {
    pub expr: LogicalExpr,
    /// The policies it was built from, for a message.
    pub policies: Vec<String>,
    /// The table's own switch applies them (not only a tenant binding).
    pub by_table_switch: bool,
}

fn and(left: LogicalExpr, right: LogicalExpr) -> LogicalExpr {
    LogicalExpr::BinaryExpr {
        left: Box::new(left),
        op: BinaryOperator::And,
        right: Box::new(right),
    }
}

fn or(left: LogicalExpr, right: LogicalExpr) -> LogicalExpr {
    LogicalExpr::BinaryExpr {
        left: Box::new(left),
        op: BinaryOperator::Or,
        right: Box::new(right),
    }
}

fn quoted(table: &str) -> String {
    let quote = |part: &str| format!("\"{}\"", part.replace('"', "\"\""));
    let (schema, name) = sql::Planner::split_schema_key(table);
    if schema == "public" {
        quote(&name)
    } else {
        format!("{}.{}", quote(&schema), quote(&name))
    }
}

/// The predicate of `SELECT … FROM table WHERE <predicate>`, as planned.
fn planned_predicate(plan: &LogicalPlan) -> Option<LogicalExpr> {
    match plan {
        LogicalPlan::Filter { input, predicate } => Some(match planned_predicate(input) {
            Some(below) => and(below, predicate.clone()),
            None => predicate.clone(),
        }),
        LogicalPlan::FilteredScan { predicate, .. } => predicate.clone(),
        LogicalPlan::Project { input, .. } => planned_predicate(input),
        _ => None,
    }
}

/// Drop the table's own name from the columns of a policy expression
/// (`docs.owner` -> `owner`): the predicate runs on the table's scan, where
/// the table may be known by an alias.
fn unqualify(expr: LogicalExpr, table: &str) -> LogicalExpr {
    let (_, bare) = sql::Planner::split_schema_key(table);
    map_terms(expr, &|term| match term {
        LogicalExpr::Column { table: qualifier, name } => LogicalExpr::Column {
            table: qualifier.filter(|q| q != table && *q != bare),
            name,
        },
        other => other,
    })
}

/// Is this the function `current_user`, by any of its names?
fn is_current_user(fun: &str) -> bool {
    ["current_user", "current_role", "user"]
        .iter()
        .any(|name| fun.eq_ignore_ascii_case(name))
}

/// `expr` with `current_user`, outside its subqueries, replaced by `user`.
fn bind_current_user(expr: LogicalExpr, user: &Value) -> LogicalExpr {
    map_terms(expr, &|term| match term {
        LogicalExpr::ScalarFunction { fun, .. } if is_current_user(&fun) => LogicalExpr::Literal(user.clone()),
        other => other,
    })
}

/// Rebuild `expr` with every column reference and every call without arguments
/// that is outside a subquery replaced by `term` of it.
fn map_terms(expr: LogicalExpr, term: &dyn Fn(LogicalExpr) -> LogicalExpr) -> LogicalExpr {
    use LogicalExpr as E;
    let boxed = |e: Box<LogicalExpr>| Box::new(map_terms(*e, term));
    let each = |es: Vec<LogicalExpr>| es.into_iter().map(|e| map_terms(e, term)).collect::<Vec<_>>();
    match expr {
        E::Column { .. } => term(expr),
        E::ScalarFunction { ref args, .. } if args.is_empty() => term(expr),
        E::InSubquery {
            expr,
            subquery,
            negated,
        } => E::InSubquery {
            expr: boxed(expr),
            subquery,
            negated,
        },
        E::BinaryExpr { left, op, right } => E::BinaryExpr {
            left: boxed(left),
            op,
            right: boxed(right),
        },
        E::UnaryExpr { op, expr } => E::UnaryExpr { op, expr: boxed(expr) },
        E::AggregateFunction { fun, args, distinct } => E::AggregateFunction {
            fun,
            args: each(args),
            distinct,
        },
        E::ScalarFunction { fun, args } => E::ScalarFunction { fun, args: each(args) },
        E::Case {
            expr,
            when_then,
            else_result,
        } => E::Case {
            expr: expr.map(boxed),
            when_then: when_then
                .into_iter()
                .map(|(w, t)| (map_terms(w, term), map_terms(t, term)))
                .collect(),
            else_result: else_result.map(boxed),
        },
        E::Cast { expr, data_type } => E::Cast {
            expr: boxed(expr),
            data_type,
        },
        E::IsNull { expr, is_null } => E::IsNull {
            expr: boxed(expr),
            is_null,
        },
        E::Between {
            expr,
            low,
            high,
            negated,
        } => E::Between {
            expr: boxed(expr),
            low: boxed(low),
            high: boxed(high),
            negated,
        },
        E::InList { expr, list, negated } => E::InList {
            expr: boxed(expr),
            list: each(list),
            negated,
        },
        E::InSet { expr, values, negated } => E::InSet {
            expr: boxed(expr),
            values,
            negated,
        },
        E::ArraySubscript { array, index } => E::ArraySubscript {
            array: boxed(array),
            index: boxed(index),
        },
        E::Tuple { items } => E::Tuple { items: each(items) },
        E::WindowFunction {
            fun,
            args,
            partition_by,
            order_by,
            frame,
        } => E::WindowFunction {
            fun,
            args: each(args),
            partition_by: each(partition_by),
            order_by: order_by.into_iter().map(|(e, asc)| (map_terms(e, term), asc)).collect(),
            frame,
        },
        other @ (E::ScalarSubquery { .. }
        | E::Exists { .. }
        | E::Literal(_)
        | E::DefaultValue
        | E::Wildcard
        | E::Parameter { .. }
        | E::NewRow { .. }
        | E::OldRow { .. }
        | E::BoundColumn { .. }) => other,
    }
}

/// A policy expression (`USING` / `WITH CHECK` text) as a plan expression over
/// the rows of `table`.
///
/// The expressions the tenant API has always taken (comparisons, AND / OR /
/// NOT, IS NULL, function calls) are lowered as before. Anything else
/// (parentheses, IN lists, casts, subqueries, …) is planned as the WHERE
/// clause of a query on the table, so it means what it means in a query.
pub(crate) fn compile_policy_expr(storage: &StorageEngine, table: &str, text: &str) -> Result<LogicalExpr> {
    let simple = crate::tenant::RLSExpressionEvaluator::new(Arc::new(Schema { columns: vec![] }), None).parse(text);
    let expr = match simple {
        Ok(expr) => expr,
        Err(simple_error) => match plan_policy_expr(storage, table, text) {
            Ok(expr) => expr,
            // Text that is not SQL at all keeps the error it always had.
            Err(_) if simple_error.to_string().contains("Failed to parse RLS expression") => return Err(simple_error),
            Err(e) => return Err(e),
        },
    };
    Ok(unqualify(expr, table))
}

/// [`compile_policy_expr`] through the planner only: what `CREATE POLICY`
/// checks an expression with, so a column that does not exist is refused when
/// the policy is written.
pub(crate) fn plan_policy_expr(storage: &StorageEngine, table: &str, text: &str) -> Result<LogicalExpr> {
    let sql_text = format!("SELECT 1 FROM {} WHERE {}", quoted(table), text);
    let statement = sql::Parser::new().parse_one(&sql_text)?;
    let catalog = storage.catalog();
    let plan = sql::Planner::with_catalog(&catalog).statement_to_plan(statement)?;
    planned_predicate(&plan)
        .map(|expr| unqualify(expr, table))
        .ok_or_else(|| Error::query_execution(format!("policy expression \"{text}\" is not a row condition")))
}

/// Per-statement, pre-compiled row-level security for one (table, command)
/// pair. Built ONCE before a DML row loop and reused for every row; never
/// build one inside a row loop.
///
/// Which clause applies to which command is PostgreSQL's asymmetry:
///
/// | command | `USING` (the row as it is) | `WITH CHECK` (the row written) |
/// |---|---|---|
/// | INSERT | n/a: there is no existing row | error on violation |
/// | UPDATE | filters: an invisible row is silently not updated | error on violation |
/// | DELETE | filters: an invisible row is silently not deleted | n/a: no new row |
pub(crate) struct RlsWriteGuard<'a> {
    db: &'a EmbeddedDatabase,
    txn: Option<&'a crate::storage::Transaction>,
    /// The table, for the error message and for binding a row into a subquery.
    table_name: String,
    schema: Schema,
    /// `None` for INSERT.
    using: Option<GuardExpr>,
    /// `None` for DELETE.
    with_check: Option<GuardExpr>,
    /// `USING` comes from the table's own switch (PostgreSQL's rules), not
    /// only from a tenant binding: the DO UPDATE leg of an upsert that lands
    /// on a row the role cannot see is then an error, not a skipped row.
    using_by_table_switch: bool,
    evaluator: sql::Evaluator,
}

/// One side of a write guard, ready for the row loop.
enum GuardExpr {
    /// Evaluated against the row as it is: any subquery it had was run once,
    /// when the guard was built.
    Ready(LogicalExpr),
    /// Holds a subquery that refers to the row being checked: its subqueries
    /// are run for each row, with the row's values in place.
    PerRow(LogicalExpr),
}

impl RlsWriteGuard<'_> {
    /// Does `tuple` pass `expr`? Anything but TRUE (FALSE, NULL) does not.
    fn passes(&self, expr: &GuardExpr, tuple: &Tuple) -> Result<bool> {
        let value = match expr {
            GuardExpr::Ready(expr) => self.evaluator.evaluate(expr, tuple)?,
            GuardExpr::PerRow(expr) => {
                let bound = self.db.materialize_scalar_subqueries_for_row(
                    expr,
                    tuple,
                    &self.schema,
                    &self.table_name,
                    &[],
                    self.txn,
                )?;
                self.evaluator.evaluate(&bound, tuple)?
            }
        };
        Ok(matches!(value, Value::Boolean(true)))
    }
}

impl EmbeddedDatabase {
    /// Who the statement running on this thread is, for row-level security.
    pub(crate) fn rls_identity(&self) -> RlsIdentity {
        self.tenant_manager.rls_identity()
    }

    /// R1.2: the ONE place a read plan is filtered for row-level security
    /// before execution. `Cow::Borrowed` when nothing can apply, so the common
    /// case pays no clone.
    ///
    /// FAIL-CLOSED: the `?` propagates a policy error to the caller, so a read
    /// that cannot be filtered returns `Err` and never rows. Do NOT add a
    /// fallback here or at any call site. Pinned by
    /// `rls_parse_error_on_read_fails_closed` in `tests/rls_read_parity_tests.rs`.
    pub(crate) fn rls_filtered_plan<'p>(&self, plan: &'p LogicalPlan) -> Result<std::borrow::Cow<'p, LogicalPlan>> {
        if !self.has_effective_tenant_context() {
            return Ok(std::borrow::Cow::Borrowed(plan));
        }
        Ok(std::borrow::Cow::Owned(self.apply_rls_to_plan_recursive(plan.clone())?))
    }

    /// Apply the read policies to a query plan.
    pub(crate) fn apply_rls_to_plan(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        // Nothing can apply (the common case): skip the walk.
        if !self.has_effective_tenant_context() {
            return Ok(plan);
        }
        self.apply_rls_to_plan_recursive(plan)
    }

    /// [`Self::apply_rls_to_plan`] without the early exit.
    pub(crate) fn apply_rls_to_plan_recursive(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        Rewriter::new(self).apply_rls_to_plan_recursive(plan)
    }

    /// Apply the read policies to every query embedded in `expr` (scalar, IN
    /// and EXISTS subqueries, at any depth). Used for expressions evaluated
    /// outside a plan rewrite, such as UPDATE … SET.
    pub(crate) fn apply_rls_to_expr(&self, expr: LogicalExpr) -> Result<LogicalExpr> {
        Rewriter::new(self).apply_rls_to_expr(expr)
    }

    /// The policy predicate `expr` of `table` with the read policies applied to
    /// the tables its subqueries read.
    pub(crate) fn rls_expanded_policy(&self, table: &str, expr: LogicalExpr) -> Result<LogicalExpr> {
        Rewriter::new(self).expanded(table, expr)
    }

    /// v05.6: an UPDATE / DELETE predicate with a subquery, with the read
    /// policies applied to every subquery's plan, as a SELECT gets them.
    /// `None` when there is nothing to change, so the common path keeps the
    /// planned predicate.
    pub(crate) fn rls_dml_where(&self, selection: Option<&LogicalExpr>) -> Result<Option<LogicalExpr>> {
        match selection {
            Some(expr) if self.has_effective_tenant_context() && sql::Executor::expr_contains_subquery(expr) => {
                Ok(Some(self.apply_rls_to_expr(expr.clone())?))
            }
            _ => Ok(None),
        }
    }

    /// `row_security` (PostgreSQL's setting; `SET row_security = off` is the
    /// first line of every pg_dump script). Called only once a policy is known
    /// to apply to `table_name` for this statement:
    ///
    /// * on (the default): `Ok(true)`, the policy filters / checks as always;
    /// * off, for an identity that bypasses row-level security (no login
    ///   identity, a bootstrap role, SUPERUSER or BYPASSRLS): `Ok(false)`, the
    ///   policy is not applied;
    /// * off, for any other role: PostgreSQL's 42501 "query would be affected
    ///   by row-level security policy". Never silently filtered rows, and
    ///   never silently unfiltered ones.
    fn row_security_applies(table_name: &str, identity: &RlsIdentity) -> Result<bool> {
        if sql::params::row_security_enabled() {
            return Ok(true);
        }
        // The role the statement (or the view it reads through) runs as
        // bypasses row-level security.
        if identity.exempt {
            return Ok(false);
        }
        // `ConstraintViolation` with "row-level security" in the text is what
        // the wire reports as 42501, like the WITH CHECK refusal.
        Err(Error::ConstraintViolation(format!(
            "query would be affected by row-level security policy for table \"{table_name}\""
        )))
    }

    /// The predicate the policies of `table` come to for `command`, or `None`
    /// when none applies to this identity.
    ///
    /// Permissive policies are OR'd (none: nothing passes), restrictive ones
    /// are AND'd with that. A policy without the clause asked for passes
    /// every row, as in PostgreSQL.
    pub(crate) fn rls_table_predicate(
        &self,
        table: &str,
        command: PolicyCommand,
        side: Side,
        identity: &RlsIdentity,
    ) -> Result<Option<TablePredicate>> {
        let Decision::Apply(applicable) = self.tenant_manager.policy_store().decide(table, command, identity)? else {
            return Ok(None);
        };
        if !Self::row_security_applies(table, identity)? {
            return Ok(None);
        }
        let compile = |policy: &PolicyRecord| -> Result<LogicalExpr> {
            let text = match side {
                Side::Using => policy.using.as_deref(),
                Side::Check => policy.with_check.as_deref().or(policy.using.as_deref()),
            };
            match text {
                Some(text) => applicable
                    .entry
                    .compiled(text, || compile_policy_expr(&self.storage, table, text)),
                None => Ok(LogicalExpr::Literal(Value::Boolean(true))),
            }
        };
        let mut passes: Option<LogicalExpr> = None;
        for policy in &applicable.permissive {
            let expr = compile(policy)?;
            passes = Some(match passes {
                Some(so_far) => or(so_far, expr),
                None => expr,
            });
        }
        let mut expr = passes.unwrap_or(LogicalExpr::Literal(Value::Boolean(false)));
        for policy in &applicable.restrictive {
            expr = and(expr, compile(policy)?);
        }
        if let Some(user) = self.tenant_manager.policy_current_user() {
            expr = bind_current_user(expr, &user);
        }
        Ok(Some(TablePredicate {
            expr,
            policies: applicable.policy_names(),
            by_table_switch: applicable.by_table_switch,
        }))
    }

    /// Resolve the active RLS `SELECT` `USING` predicate for `table` directly from `StorageEngine`.
    /// When `explicit_identity` is `None`, resolves the current thread/session RLS identity via
    /// the attached `TenantManager`.
    pub(crate) fn storage_rls_select_predicate(
        storage: &StorageEngine,
        table: &str,
        explicit_identity: Option<&RlsIdentity>,
    ) -> Result<Option<LogicalExpr>> {
        let Some(tm) = storage.tenant_manager() else {
            return Ok(None);
        };
        let owned_id;
        let identity = match explicit_identity {
            Some(id) => id,
            None => {
                owned_id = tm.rls_identity();
                &owned_id
            }
        };
        let Decision::Apply(applicable) = tm.policy_store().decide(table, PolicyCommand::Select, identity)? else {
            return Ok(None);
        };
        if !Self::row_security_applies(table, identity)? {
            return Ok(None);
        }
        let compile = |policy: &PolicyRecord| -> Result<LogicalExpr> {
            match policy.using.as_deref() {
                Some(text) => applicable
                    .entry
                    .compiled(text, || compile_policy_expr(storage, table, text)),
                None => Ok(LogicalExpr::Literal(Value::Boolean(true))),
            }
        };
        let mut passes: Option<LogicalExpr> = None;
        for policy in &applicable.permissive {
            let expr = compile(policy)?;
            passes = Some(match passes {
                Some(so_far) => or(so_far, expr),
                None => expr,
            });
        }
        let mut expr = passes.unwrap_or(LogicalExpr::Literal(Value::Boolean(false)));
        for policy in &applicable.restrictive {
            expr = and(expr, compile(policy)?);
        }
        if let Some(user) = tm.policy_current_user() {
            expr = bind_current_user(expr, &user);
        }
        Ok(Some(expr))
    }

    /// Resolve and compile the policies applying to `table_name` / `cmd`
    /// (`"INSERT"` | `"UPDATE"` | `"DELETE"`), once per statement. Shared by
    /// both DML executor families. `Ok(None)` when nothing applies.
    ///
    /// On a table with row security enabled, the rows an UPDATE or DELETE can
    /// see are also limited by the SELECT policies, and the row an UPDATE
    /// writes must pass them too (PostgreSQL applies them whenever the
    /// statement reads the row, which a WHERE clause, a SET expression or
    /// RETURNING does; here they always apply).
    ///
    /// A subquery in a policy reads committed data. One that does not refer
    /// to the row being checked is run once, when the guard is built; one
    /// that does is run for each row.
    pub(crate) fn build_rls_write_guard<'a>(
        &'a self,
        table_name: &str,
        cmd: &str,
        schema: &Schema,
        txn: Option<&'a crate::storage::Transaction>,
    ) -> Result<Option<RlsWriteGuard<'a>>> {
        self.rls_write_guard(table_name, cmd, schema, false, txn)
    }

    /// [`Self::build_rls_write_guard`] for an INSERT. With `returning`, the
    /// statement reads back the rows it wrote, so on a table with row security
    /// enabled each must pass the SELECT policies too: a row the role could
    /// not read is refused, as PostgreSQL does, never returned.
    pub(crate) fn build_rls_insert_guard<'a>(
        &'a self,
        table_name: &str,
        schema: &Schema,
        returning: bool,
        txn: Option<&'a crate::storage::Transaction>,
    ) -> Result<Option<RlsWriteGuard<'a>>> {
        self.rls_write_guard(table_name, "INSERT", schema, returning, txn)
    }

    fn rls_write_guard<'a>(
        &'a self,
        table_name: &str,
        cmd: &str,
        schema: &Schema,
        reads_back: bool,
        txn: Option<&'a crate::storage::Transaction>,
    ) -> Result<Option<RlsWriteGuard<'a>>> {
        if !self.has_effective_tenant_context() {
            return Ok(None);
        }
        let partition_scope = active_rls_partition_scope();
        let (effective_table, effective_cmd, skip_using, skip_with_check) = match &partition_scope {
            Some(scope) => (
                scope.policy_table.as_str(),
                scope.command_override.unwrap_or(cmd),
                scope.skip_using,
                scope.skip_with_check,
            ),
            None => (table_name, cmd, false, false),
        };
        let Some(command) = PolicyCommand::from_keyword(effective_cmd) else {
            return Ok(None);
        };
        let identity = self.rls_identity();
        let rewriter = Rewriter::with_identity(self, identity);
        let identity = &rewriter.identity;
        let mut using_by_table_switch = false;
        let using = if skip_using {
            None
        } else {
            match command {
                PolicyCommand::Insert => None,
                _ => match self.rls_table_predicate(effective_table, command, Side::Using, identity)? {
                    Some(found) if found.by_table_switch => {
                        using_by_table_switch = true;
                        let select =
                            self.rls_table_predicate(effective_table, PolicyCommand::Select, Side::Using, identity)?;
                        Some(match select {
                            Some(select) => and(found.expr, select.expr),
                            None => found.expr,
                        })
                    }
                    found => found.map(|found| found.expr),
                },
            }
        };
        let with_check = if skip_with_check {
            None
        } else {
            match command {
                PolicyCommand::Delete => None,
                _ => match self.rls_table_predicate(effective_table, command, Side::Check, identity)? {
                    // The row an UPDATE writes must be one the role may read as
                    // well (PostgreSQL adds the SELECT policies to the check of an
                    // UPDATE that reads the table): a row is never updated out of
                    // its writer's sight, it is refused. Likewise the row an
                    // INSERT … RETURNING hands back.
                    Some(found) if found.by_table_switch && (command == PolicyCommand::Update || reads_back) => {
                        let select =
                            self.rls_table_predicate(effective_table, PolicyCommand::Select, Side::Using, identity)?;
                        Some(match select {
                            Some(select) => and(found.expr, select.expr),
                            None => found.expr,
                        })
                    }
                    found => found.map(|found| found.expr),
                },
            }
        };
        if using.is_none() && with_check.is_none() {
            return Ok(None);
        }
        let prepare = |expr: LogicalExpr| -> Result<GuardExpr> {
            if !sql::Executor::expr_contains_subquery(&expr) {
                return Ok(GuardExpr::Ready(expr));
            }
            let expr = rewriter.expanded(effective_table, expr)?;
            if Self::dml_predicate_is_correlated(&expr, schema, effective_table) {
                return Ok(GuardExpr::PerRow(expr));
            }
            let probe = Tuple::new(vec![Value::Null; schema.columns.len()]);
            self.materialize_scalar_subqueries_for_row(&expr, &probe, schema, effective_table, &[], txn)
                .map(GuardExpr::Ready)
        };
        Ok(Some(RlsWriteGuard {
            db: self,
            txn,
            table_name: effective_table.to_string(),
            schema: schema.clone(),
            using: using.map(&prepare).transpose()?,
            with_check: with_check.map(&prepare).transpose()?,
            using_by_table_switch,
            evaluator: sql::Evaluator::new(Arc::new(schema.clone())),
        }))
    }

    /// UPDATE / DELETE: does this existing row pass `USING`?
    ///
    /// A `false` answer is a **filter**, never an error: PostgreSQL silently
    /// leaves rows failing `USING` untouched. Anything but TRUE (FALSE, NULL)
    /// hides the row. `Ok(true)` when `guard` is `None`.
    pub(crate) fn rls_row_visible(guard: Option<&RlsWriteGuard<'_>>, tuple: &Tuple) -> Result<bool> {
        let Some(guard) = guard else { return Ok(true) };
        let Some(using) = &guard.using else {
            return Ok(true);
        };
        guard.passes(using, tuple)
    }

    /// The DO UPDATE leg of `INSERT … ON CONFLICT`: may the statement update
    /// the conflicting row `tuple` (its UPDATE guard is `guard`)?
    ///
    /// On a table with row security enabled, a conflicting row the role cannot
    /// see is an error, as in PostgreSQL: the statement neither inserts nor
    /// silently skips it. Under a tenant binding alone the row is left
    /// untouched (`Ok(false)`), the rule that predates the SQL statements.
    pub(crate) fn rls_upsert_target(guard: Option<&RlsWriteGuard<'_>>, tuple: &Tuple) -> Result<bool> {
        if Self::rls_row_visible(guard, tuple)? {
            return Ok(true);
        }
        match guard {
            Some(guard) if guard.using_by_table_switch => Err(Error::constraint_violation(format!(
                "new row violates row-level security policy (USING expression) for table \"{}\"",
                guard.table_name
            ))),
            _ => Ok(false),
        }
    }

    /// INSERT (the new row), UPDATE (the row after assignment) and the DO
    /// UPDATE leg of `ON CONFLICT`: does this row pass `WITH CHECK`?
    ///
    /// **Errors** on violation, never filters. The message is PostgreSQL's;
    /// its "row-level security" is also what the wire keys SQLSTATE 42501 on.
    pub(crate) fn enforce_rls_with_check(guard: Option<&RlsWriteGuard<'_>>, tuple: &Tuple) -> Result<()> {
        let Some(guard) = guard else { return Ok(()) };
        let Some(with_check) = &guard.with_check else {
            return Ok(());
        };
        if guard.passes(with_check, tuple)? {
            Ok(())
        } else {
            Err(Error::constraint_violation(format!(
                "new row violates row-level security policy for table \"{}\"",
                guard.table_name
            )))
        }
    }
}

/// One rewrite, for one identity.
pub(crate) struct Rewriter<'a> {
    db: &'a EmbeddedDatabase,
    identity: RlsIdentity,
    /// `current_user` in the policies, when the request's token says it.
    current_user: Option<Value>,
    /// The tables whose policies are being expanded, outermost first: a
    /// policy whose subquery reads its own table would never end.
    expanding: RefCell<Vec<String>>,
}

impl<'a> Rewriter<'a> {
    pub(crate) fn new(db: &'a EmbeddedDatabase) -> Self {
        Self::with_identity(db, db.rls_identity())
    }

    fn with_identity(db: &'a EmbeddedDatabase, identity: RlsIdentity) -> Self {
        Self {
            db,
            identity,
            current_user: db.tenant_manager.policy_current_user(),
            expanding: RefCell::new(Vec::new()),
        }
    }

    /// The rewrite of a view body that is read with its owner's rights: the
    /// owner's role and exemptions, the reader's tenant (a tenant binding is
    /// never widened by a view), and the policies already being expanded.
    fn as_view_owner(&self, owner: Option<&str>) -> Rewriter<'a> {
        let exempt = match owner {
            None => true,
            Some(role) => self.db.tenant_manager.policy_store().role_is_exempt(role),
        };
        let operator_login = match owner {
            None => false,
            Some(role) => {
                !crate::rls::store::is_bootstrap_superuser(role)
                    && !crate::storage::is_reserved_role_name(role)
                    && !crate::privileges::catalog::snapshot(&self.db.storage)
                        .map(|s| s.role_exists(role))
                        .unwrap_or(true)
            }
        };
        Rewriter {
            db: self.db,
            identity: RlsIdentity {
                role: owner.map(Arc::from),
                exempt,
                operator_login,
                tenant: self.identity.tenant.clone(),
                tenant_rls: self.identity.tenant_rls,
            },
            current_user: self.current_user.clone(),
            expanding: RefCell::new(self.expanding.borrow().clone()),
        }
    }

    /// `expr` (a predicate of `table`'s policies) with the read policies
    /// applied to the tables its subqueries read.
    fn expanded(&self, table: &str, expr: LogicalExpr) -> Result<LogicalExpr> {
        if !sql::Executor::expr_contains_subquery(&expr) {
            return Ok(expr);
        }
        if self.expanding.borrow().iter().any(|t| t == table) {
            return Err(Error::query_execution(format!("{INFINITE_RECURSION} \"{table}\"")));
        }
        self.expanding.borrow_mut().push(table.to_string());
        let result = self.apply_rls_to_expr(expr);
        self.expanding.borrow_mut().pop();
        result
    }

    /// THE one place a SELECT policy becomes a plan predicate: `Some` iff
    /// row-level security applies to a read of `table_name`. Both scan-leaf
    /// arms route through this, so a read policy has one meaning:
    ///
    /// > A read policy on table T attaches to T's scan leaf as a scan-level
    /// > predicate (`FilteredScan.predicate`), which the executor evaluates
    /// > against the full base-table row BEFORE any projection is applied.
    ///
    /// FAIL-CLOSED: a policy that will not compile propagates `Err`.
    fn rls_read_predicate(&self, table_name: &str) -> Result<Option<LogicalExpr>> {
        if self.identity.exempt_everywhere() {
            return Ok(None);
        }
        match self
            .db
            .rls_table_predicate(table_name, PolicyCommand::Select, Side::Using, &self.identity)?
        {
            Some(found) => Ok(Some(self.expanded(table_name, found.expr)?)),
            None => self.materialized_view_predicate(table_name),
        }
    }

    /// What reading the materialized view `name` needs: the policies of its
    /// base tables, applied to its stored rows. `None` when `name` is no
    /// materialized view or no policy of a base table applies. An error when
    /// one applies and cannot be applied to the stored rows.
    fn materialized_view_predicate(&self, name: &str) -> Result<Option<LogicalExpr>> {
        let store = self.db.tenant_manager.policy_store();
        if !store.active() {
            return Ok(None);
        }
        let Some(view) = store.materialized_view_behind(name) else {
            return Ok(None);
        };
        let mut chain = Vec::new();
        let requirements = self.materialized_view_requirements(&view, &mut chain)?;
        Ok(requirements.into_iter().map(|r| r.expr).reduce(and))
    }

    fn materialized_view_requirements(&self, view: &str, chain: &mut Vec<String>) -> Result<Vec<Requirement>> {
        if chain.iter().any(|v| v == view) {
            return Err(Error::query_execution(format!(
                "materialized view \"{view}\" is defined over itself"
            )));
        }
        let store = self.db.tenant_manager.policy_store();
        let metadata = self.db.storage.mv_catalog().get_view(view)?;
        let plan: LogicalPlan = bincode::deserialize(&metadata.query_plan_bytes).map_err(|e| {
            Error::storage(format!(
                "the definition of materialized view \"{view}\" cannot be read: {e}"
            ))
        })?;
        let mut kept = Vec::new();
        for relation in derived::scanned_tables(&plan) {
            let inner = if let Some(inner_view) = store.materialized_view_behind(&relation) {
                chain.push(view.to_string());
                let inner = self.materialized_view_requirements(&inner_view, chain);
                chain.pop();
                inner?
            } else {
                match self
                    .db
                    .rls_table_predicate(&relation, PolicyCommand::Select, Side::Using, &self.identity)?
                {
                    Some(found) => vec![Requirement {
                        table: relation.clone(),
                        policies: found.policies,
                        expr: self.expanded(&relation, found.expr)?,
                    }],
                    None => Vec::new(),
                }
            };
            for requirement in inner {
                let proof = if self.requirement_is_correlated(&requirement) {
                    Err(derived::Refusal::CorrelatedPolicy)
                } else {
                    derived::prove(&plan, &relation, &derived::policy_columns(&requirement.expr))
                };
                if let Err(refusal) = proof {
                    return Err(self.materialized_view_refusal(view, &requirement, &refusal));
                }
                kept.push(requirement);
            }
        }
        Ok(kept)
    }

    fn requirement_is_correlated(&self, requirement: &Requirement) -> bool {
        if !sql::Executor::expr_contains_subquery(&requirement.expr) {
            return false;
        }
        match self.db.storage.catalog().get_table_schema(&requirement.table) {
            Ok(schema) => EmbeddedDatabase::dml_predicate_is_correlated(&requirement.expr, &schema, &requirement.table),
            // Cannot tell: refuse.
            Err(_) => true,
        }
    }

    /// SQLSTATE 42501 ("row-level security" in a constraint violation),
    /// naming the view, the table, the policy and the column.
    fn materialized_view_refusal(&self, view: &str, requirement: &Requirement, refusal: &derived::Refusal) -> Error {
        let policies = if requirement.policies.is_empty() {
            "the default-deny row-level security".to_string()
        } else {
            let names: Vec<String> = requirement.policies.iter().map(|p| format!("\"{p}\"")).collect();
            format!("row-level security policy {}", names.join(", "))
        };
        let role = self.identity.role.as_deref().unwrap_or("the current session");
        Error::ConstraintViolation(format!(
            "cannot read materialized view \"{view}\" as {role}: {policies} of table \"{}\" cannot be applied to its stored rows: {refusal}",
            requirement.table
        ))
    }

    /// Iteratively rewrite set-operation trees (`Union`/`Intersect`/`Except`)
    /// without overflowing the call stack, delegating non-set-op nodes to
    /// `apply_rls_to_plan_recursive`.
    #[inline(never)]
    fn apply_rls_set_op_iterative(&self, root: sql::LogicalPlan) -> Result<sql::LogicalPlan> {
        enum RlsTask {
            Visit(sql::LogicalPlan),
            BuildUnion(bool),
            BuildIntersect(bool),
            BuildExcept(bool),
        }

        let mut stack = vec![RlsTask::Visit(root)];
        let mut out: Vec<sql::LogicalPlan> = Vec::new();

        while let Some(task) = stack.pop() {
            match task {
                RlsTask::Visit(mut node) => match &mut node {
                    sql::LogicalPlan::Union { left, right, all } => {
                        stack.push(RlsTask::BuildUnion(*all));
                        stack.push(RlsTask::Visit(right.take()));
                        stack.push(RlsTask::Visit(left.take()));
                    }
                    sql::LogicalPlan::Intersect { left, right, all } => {
                        stack.push(RlsTask::BuildIntersect(*all));
                        stack.push(RlsTask::Visit(right.take()));
                        stack.push(RlsTask::Visit(left.take()));
                    }
                    sql::LogicalPlan::Except { left, right, all } => {
                        stack.push(RlsTask::BuildExcept(*all));
                        stack.push(RlsTask::Visit(right.take()));
                        stack.push(RlsTask::Visit(left.take()));
                    }
                    _ => out.push(self.apply_rls_to_non_set_op(node)?),
                },
                RlsTask::BuildUnion(all) => {
                    let right = Box::new(out.pop().unwrap_or(sql::LogicalPlan::DualScan));
                    let left = Box::new(out.pop().unwrap_or(sql::LogicalPlan::DualScan));
                    out.push(sql::LogicalPlan::Union { left, right, all });
                }
                RlsTask::BuildIntersect(all) => {
                    let right = Box::new(out.pop().unwrap_or(sql::LogicalPlan::DualScan));
                    let left = Box::new(out.pop().unwrap_or(sql::LogicalPlan::DualScan));
                    out.push(sql::LogicalPlan::Intersect { left, right, all });
                }
                RlsTask::BuildExcept(all) => {
                    let right = Box::new(out.pop().unwrap_or(sql::LogicalPlan::DualScan));
                    let left = Box::new(out.pop().unwrap_or(sql::LogicalPlan::DualScan));
                    out.push(sql::LogicalPlan::Except { left, right, all });
                }
            }
        }

        out.pop()
            .ok_or_else(|| crate::Error::query_execution("empty RLS set-op output"))
    }

    /// Recursively apply RLS to all Scan operators in a plan
    pub(crate) fn apply_rls_to_plan_recursive(&self, plan: sql::LogicalPlan) -> Result<sql::LogicalPlan> {
        crate::stack_guard::check()?;
        if matches!(
            plan,
            sql::LogicalPlan::Union { .. } | sql::LogicalPlan::Intersect { .. } | sql::LogicalPlan::Except { .. }
        ) {
            return self.apply_rls_set_op_iterative(plan);
        }
        self.apply_rls_to_non_set_op(plan)
    }

    #[inline(never)]
    fn apply_rls_to_non_set_op(&self, mut plan: sql::LogicalPlan) -> Result<sql::LogicalPlan> {
        match &mut plan {
            sql::LogicalPlan::Scan {
                table_name,
                alias,
                schema,
                projection,
                as_of,
            } => {
                let policy_table = crate::sql::partition_plan::policy_table_of_scan(table_name, alias.as_deref());
                if let Some(rls_predicate) = self.rls_read_predicate(policy_table)? {
                    return Ok(sql::LogicalPlan::FilteredScan {
                        table_name: std::mem::take(table_name),
                        alias: alias.take(),
                        schema: std::sync::Arc::clone(schema),
                        projection: projection.take(),
                        predicate: Some(rls_predicate),
                        as_of: as_of.take(),
                    });
                }

                // No RLS, return as-is
                Ok(sql::LogicalPlan::Scan {
                    table_name: std::mem::take(table_name),
                    alias: alias.take(),
                    schema: std::sync::Arc::clone(schema),
                    projection: projection.take(),
                    as_of: as_of.take(),
                })
            }

            sql::LogicalPlan::Filter { input, predicate } => Ok(sql::LogicalPlan::Filter {
                input: Box::new(self.apply_rls_to_plan_recursive(input.take())?),
                predicate: self.apply_rls_to_expr(
                    std::mem::replace(predicate, sql::LogicalExpr::DefaultValue),
                )?,
            }),

            sql::LogicalPlan::Project {
                input,
                exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias,
            } => Ok(sql::LogicalPlan::Project {
                input: Box::new(self.apply_rls_to_plan_recursive(input.take())?),
                exprs: self.apply_rls_to_exprs(std::mem::take(exprs))?,
                aliases: std::mem::take(aliases),
                distinct: *distinct,
                distinct_on: distinct_on.take().map(|d| self.apply_rls_to_exprs(d)).transpose()?,
                source_alias: source_alias.take(),
            }),

            sql::LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => Ok(sql::LogicalPlan::Aggregate {
                input: Box::new(self.apply_rls_to_plan_recursive(input.take())?),
                group_by: self.apply_rls_to_exprs(std::mem::take(group_by))?,
                aggr_exprs: self.apply_rls_to_exprs(std::mem::take(aggr_exprs))?,
                having: self.apply_rls_to_opt_expr(having.take())?,
            }),

            sql::LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                lateral,
            } => Ok(sql::LogicalPlan::Join {
                left: Box::new(self.apply_rls_to_plan_recursive(left.take())?),
                right: Box::new(self.apply_rls_to_plan_recursive(right.take())?),
                join_type: *join_type,
                on: self.apply_rls_to_opt_expr(on.take())?,
                lateral: *lateral,
            }),

            sql::LogicalPlan::Sort { input, exprs, asc } => Ok(sql::LogicalPlan::Sort {
                input: Box::new(self.apply_rls_to_plan_recursive(input.take())?),
                exprs: self.apply_rls_to_exprs(std::mem::take(exprs))?,
                asc: std::mem::take(asc),
            }),

            sql::LogicalPlan::Limit {
                input,
                limit,
                offset,
                limit_param,
                offset_param,
            } => Ok(sql::LogicalPlan::Limit {
                input: Box::new(self.apply_rls_to_plan_recursive(input.take())?),
                limit: *limit,
                offset: *offset,
                limit_param: *limit_param,
                offset_param: *offset_param,
            }),

            sql::LogicalPlan::LockRows {
                input,
                tables,
                mode,
                wait_policy,
            } => Ok(sql::LogicalPlan::LockRows {
                input: Box::new(self.apply_rls_to_plan_recursive(input.take())?),
                tables: std::mem::take(tables),
                mode: *mode,
                wait_policy: *wait_policy,
            }),

            // Handle FilteredScan - inject RLS filter into the existing predicate
            sql::LogicalPlan::FilteredScan {
                table_name,
                alias,
                schema,
                projection,
                predicate,
                as_of,
            } => {
                // A pushed-down predicate may itself hold a subquery over a
                // protected table (`WHERE id IN (SELECT … FROM docs)`).
                let predicate = self.apply_rls_to_opt_expr(predicate.take())?;
                let policy_table = crate::sql::partition_plan::policy_table_of_scan(table_name, alias.as_deref());
                if let Some(rls_predicate) = self.rls_read_predicate(policy_table)? {
                    let combined_predicate = if let Some(existing) = predicate {
                        Some(sql::LogicalExpr::BinaryExpr {
                            left: Box::new(existing),
                            op: sql::BinaryOperator::And,
                            right: Box::new(rls_predicate),
                        })
                    } else {
                        Some(rls_predicate)
                    };

                    return Ok(sql::LogicalPlan::FilteredScan {
                        table_name: std::mem::take(table_name),
                        alias: alias.take(),
                        schema: std::sync::Arc::clone(schema),
                        projection: projection.take(),
                        predicate: combined_predicate,
                        as_of: as_of.take(),
                    });
                }

                // No RLS, return as-is
                Ok(sql::LogicalPlan::FilteredScan {
                    table_name: std::mem::take(table_name),
                    alias: alias.take(),
                    schema: std::sync::Arc::clone(schema),
                    projection: projection.take(),
                    predicate,
                    as_of: as_of.take(),
                })
            }

            // Set operations: a policy applies to the relation on either side
            // (v05.6; before, both inputs were returned unfiltered).
            sql::LogicalPlan::Union { left, right, all } => Ok(sql::LogicalPlan::Union {
                left: Box::new(self.apply_rls_to_plan_recursive(left.take())?),
                right: Box::new(self.apply_rls_to_plan_recursive(right.take())?),
                all: *all,
            }),
            sql::LogicalPlan::Intersect { left, right, all } => Ok(sql::LogicalPlan::Intersect {
                left: Box::new(self.apply_rls_to_plan_recursive(left.take())?),
                right: Box::new(self.apply_rls_to_plan_recursive(right.take())?),
                all: *all,
            }),
            sql::LogicalPlan::Except { left, right, all } => Ok(sql::LogicalPlan::Except {
                left: Box::new(self.apply_rls_to_plan_recursive(left.take())?),
                right: Box::new(self.apply_rls_to_plan_recursive(right.take())?),
                all: *all,
            }),

            // Every CTE body and the main query.
            sql::LogicalPlan::With {
                ctes,
                query,
                recursive,
            } => Ok(sql::LogicalPlan::With {
                ctes: std::mem::take(ctes)
                    .into_iter()
                    .map(|(name, mut plan, columns)| {
                        Ok((
                            name,
                            Box::new(self.apply_rls_to_plan_recursive(plan.take())?),
                            columns,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?,
                query: Box::new(self.apply_rls_to_plan_recursive(query.take())?),
                recursive: *recursive,
            }),

            // EXPLAIN ANALYZE runs its input; plain EXPLAIN shows the plan that
            // would run, which is the filtered one.
            sql::LogicalPlan::Explain { input, options } => Ok(sql::LogicalPlan::Explain {
                input: Box::new(self.apply_rls_to_plan_recursive(input.take())?),
                options: options.clone(),
            }),

            sql::LogicalPlan::TableFunction {
                function_name,
                args,
                alias,
                column_alias,
            } => Ok(sql::LogicalPlan::TableFunction {
                function_name: std::mem::take(function_name),
                args: self.apply_rls_to_exprs(std::mem::take(args))?,
                alias: alias.take(),
                column_alias: column_alias.take(),
            }),

            // The body of a view created `WITH (security_invoker = false)`:
            // which policies apply under it is decided for the view's owner.
            // The node is replaced by its body.
            sql::LogicalPlan::ViewAsOwner { input, owner, .. } => {
                let owner_ref = owner.take();
                self.as_view_owner(owner_ref.as_deref())
                    .apply_rls_to_plan_recursive(input.take())
            }

            // Not reached nested (their sources are rewritten at the call sites),
            // given arms so the match stays exhaustive and a direct call is
            // still correct.
            sql::LogicalPlan::InsertSelect {
                table_name,
                columns,
                source,
                returning,
                on_conflict,
            } => Ok(sql::LogicalPlan::InsertSelect {
                table_name: std::mem::take(table_name),
                columns: columns.take(),
                source: Box::new(self.apply_rls_to_plan_recursive(source.take())?),
                returning: returning.take(),
                on_conflict: on_conflict.take(),
            }),
            sql::LogicalPlan::CreateTableAs {
                name,
                column_names,
                if_not_exists,
                query,
                with_data,
            } => Ok(sql::LogicalPlan::CreateTableAs {
                name: std::mem::take(name),
                column_names: std::mem::take(column_names),
                if_not_exists: *if_not_exists,
                query: Box::new(self.apply_rls_to_plan_recursive(query.take())?),
                with_data: *with_data,
            }),

            sql::LogicalPlan::Insert { .. }
            | sql::LogicalPlan::CreateTable { .. }
            | sql::LogicalPlan::DropTable { .. }
            | sql::LogicalPlan::DropMulti { .. }
            | sql::LogicalPlan::Truncate { .. }
            | sql::LogicalPlan::TruncateTables { .. }
            | sql::LogicalPlan::CopyFile { .. }
            | sql::LogicalPlan::Update { .. }
            | sql::LogicalPlan::Delete { .. }
            | sql::LogicalPlan::CreateIndex { .. }
            | sql::LogicalPlan::CreateSequence { .. }
            | sql::LogicalPlan::DropSequence { .. }
            | sql::LogicalPlan::AlterSequence(_)
            | sql::LogicalPlan::CreateEnumType { .. }
            | sql::LogicalPlan::DropEnumType { .. }
            | sql::LogicalPlan::PgUtilityDdl(_)
            | sql::LogicalPlan::CreateSchema { .. }
            | sql::LogicalPlan::DropSchema { .. }
            | sql::LogicalPlan::CreateExtension { .. }
            | sql::LogicalPlan::CreateDatabase { .. }
            | sql::LogicalPlan::DropDatabase { .. }
            | sql::LogicalPlan::DropExtension { .. }
            | sql::LogicalPlan::AlterColumnStorage { .. }
            | sql::LogicalPlan::AlterTableAddColumn { .. }
            | sql::LogicalPlan::AlterTableDropColumn { .. }
            | sql::LogicalPlan::AlterTableRenameColumn { .. }
            | sql::LogicalPlan::AlterTableAlterColumnNullability { .. }
            | sql::LogicalPlan::AlterTableAlterColumn { .. }
            | sql::LogicalPlan::AlterTableRename { .. }
            | sql::LogicalPlan::AlterTableSetSchema { .. }
            | sql::LogicalPlan::AlterTableAddForeignKey { .. }
            | sql::LogicalPlan::AlterTableAlterConstraintEnforcement { .. }
            | sql::LogicalPlan::AlterTableDropConstraint { .. }
            | sql::LogicalPlan::AlterTableMulti { .. }
            | sql::LogicalPlan::CreateBranch { .. }
            | sql::LogicalPlan::DropBranch { .. }
            | sql::LogicalPlan::AlterBranch { .. }
            | sql::LogicalPlan::ResetBranch { .. }
            | sql::LogicalPlan::MergeBranch { .. }
            | sql::LogicalPlan::UseBranch { .. }
            | sql::LogicalPlan::ShowBranches
            | sql::LogicalPlan::CreateMaterializedView { .. }
            | sql::LogicalPlan::RefreshMaterializedView { .. }
            | sql::LogicalPlan::DropMaterializedView { .. }
            | sql::LogicalPlan::AlterMaterializedView { .. }
            | sql::LogicalPlan::CreateView { .. }
            | sql::LogicalPlan::DropView { .. }
            | sql::LogicalPlan::SystemView { .. }
            | sql::LogicalPlan::CreateTrigger { .. }
            | sql::LogicalPlan::DropTrigger { .. }
            | sql::LogicalPlan::StartTransaction
            | sql::LogicalPlan::Commit
            | sql::LogicalPlan::Rollback
            | sql::LogicalPlan::Savepoint { .. }
            | sql::LogicalPlan::ReleaseSavepoint { .. }
            | sql::LogicalPlan::RollbackToSavepoint { .. }
            | sql::LogicalPlan::Prepare { .. }
            | sql::LogicalPlan::Execute { .. }
            | sql::LogicalPlan::Deallocate { .. }
            | sql::LogicalPlan::SetConstraints { .. }
            | sql::LogicalPlan::CreateFunction { .. }
            | sql::LogicalPlan::CreateProcedure { .. }
            | sql::LogicalPlan::DropFunction { .. }
            | sql::LogicalPlan::DropProcedure { .. }
            | sql::LogicalPlan::Call { .. }
            | sql::LogicalPlan::Do { .. }
            | sql::LogicalPlan::DualScan
            | sql::LogicalPlan::Noop
            | sql::LogicalPlan::DropRole { .. }
            | sql::LogicalPlan::CreateRole { .. }
            | sql::LogicalPlan::AlterRole { .. }
            | sql::LogicalPlan::GrantPrivileges { .. }
            | sql::LogicalPlan::RevokePrivileges { .. }
            | sql::LogicalPlan::AccessControl(_)
            | sql::LogicalPlan::DropIndex { .. }
            | sql::LogicalPlan::AlterTableAddUnique { .. }
            | sql::LogicalPlan::AlterTableAddPrimaryKey { .. }
            | sql::LogicalPlan::AlterTableAddCheck { .. }
            | sql::LogicalPlan::DropTableCascade { .. }
            | sql::LogicalPlan::Notification(_)
            | sql::LogicalPlan::RowSecurity(_)
            | sql::LogicalPlan::MergeInto { .. } => Ok(plan),

            #[cfg(feature = "ha-tier1")]
            sql::LogicalPlan::Switchover { .. }
            | sql::LogicalPlan::SwitchoverCheck { .. }
            | sql::LogicalPlan::ClusterStatus
            | sql::LogicalPlan::SetNodeAlias { .. }
            | sql::LogicalPlan::ShowTopology => Ok(plan),
        }
    }

    /// Apply read policies to every plan embedded in `expr` (scalar, IN and
    /// EXISTS subqueries, at any depth). The owning counterpart of the
    /// executor's read-only `walk_expr_subplans`: the expression tree is rebuilt
    /// unchanged except that each embedded plan goes through
    /// [`apply_rls_to_plan_recursive`](Self::apply_rls_to_plan_recursive), so a
    /// policy still becomes a predicate only in
    /// [`rls_read_predicate`](Self::rls_read_predicate) and a parse error still
    /// fails the statement.
    ///
    /// The subquery executors run the plan held in the expression, they do not
    /// plan again from text, so rewriting the embedded plan is enough.
    ///
    /// Callers check `has_effective_tenant_context()` first (this walk is
    /// skipped entirely without one). Used by the plan rewrite for every
    /// expression-bearing node and by UPDATE … SET, whose assignment
    /// expressions are evaluated outside the plan rewrite.
    pub(crate) fn apply_rls_to_expr(&self, expr: sql::LogicalExpr) -> Result<sql::LogicalExpr> {
        use sql::LogicalExpr as E;
        crate::stack_guard::check()?;
        Ok(match expr {
            E::ScalarSubquery { subquery } => E::ScalarSubquery {
                subquery: Box::new(self.apply_rls_to_plan_recursive(*subquery)?),
            },
            E::InSubquery {
                expr,
                subquery,
                negated,
            } => E::InSubquery {
                expr: self.apply_rls_to_boxed_expr(expr)?,
                subquery: Box::new(self.apply_rls_to_plan_recursive(*subquery)?),
                negated,
            },
            E::Exists { subquery, negated } => E::Exists {
                subquery: Box::new(self.apply_rls_to_plan_recursive(*subquery)?),
                negated,
            },
            E::BinaryExpr { left, op, right } => E::BinaryExpr {
                left: self.apply_rls_to_boxed_expr(left)?,
                op,
                right: self.apply_rls_to_boxed_expr(right)?,
            },
            E::UnaryExpr { op, expr } => E::UnaryExpr {
                op,
                expr: self.apply_rls_to_boxed_expr(expr)?,
            },
            E::AggregateFunction { fun, args, distinct } => E::AggregateFunction {
                fun,
                args: self.apply_rls_to_exprs(args)?,
                distinct,
            },
            // In a subquery of a policy, not in the statement itself.
            E::ScalarFunction { fun, args }
                if args.is_empty() && is_current_user(&fun) && !self.expanding.borrow().is_empty() =>
            {
                match &self.current_user {
                    Some(user) => E::Literal(user.clone()),
                    None => E::ScalarFunction { fun, args },
                }
            }
            E::ScalarFunction { fun, args } => E::ScalarFunction {
                fun,
                args: self.apply_rls_to_exprs(args)?,
            },
            E::Case {
                expr,
                when_then,
                else_result,
            } => E::Case {
                expr: match expr {
                    Some(e) => Some(self.apply_rls_to_boxed_expr(e)?),
                    None => None,
                },
                when_then: when_then
                    .into_iter()
                    .map(|(w, t)| Ok((self.apply_rls_to_expr(w)?, self.apply_rls_to_expr(t)?)))
                    .collect::<Result<Vec<_>>>()?,
                else_result: match else_result {
                    Some(e) => Some(self.apply_rls_to_boxed_expr(e)?),
                    None => None,
                },
            },
            E::Cast { expr, data_type } => E::Cast {
                expr: self.apply_rls_to_boxed_expr(expr)?,
                data_type,
            },
            E::IsNull { expr, is_null } => E::IsNull {
                expr: self.apply_rls_to_boxed_expr(expr)?,
                is_null,
            },
            E::Between {
                expr,
                low,
                high,
                negated,
            } => E::Between {
                expr: self.apply_rls_to_boxed_expr(expr)?,
                low: self.apply_rls_to_boxed_expr(low)?,
                high: self.apply_rls_to_boxed_expr(high)?,
                negated,
            },
            E::InList { expr, list, negated } => E::InList {
                expr: self.apply_rls_to_boxed_expr(expr)?,
                list: self.apply_rls_to_exprs(list)?,
                negated,
            },
            E::InSet { expr, values, negated } => E::InSet {
                expr: self.apply_rls_to_boxed_expr(expr)?,
                values,
                negated,
            },
            E::ArraySubscript { array, index } => E::ArraySubscript {
                array: self.apply_rls_to_boxed_expr(array)?,
                index: self.apply_rls_to_boxed_expr(index)?,
            },
            E::Tuple { items } => E::Tuple {
                items: self.apply_rls_to_exprs(items)?,
            },
            E::WindowFunction {
                fun,
                args,
                partition_by,
                order_by,
                frame,
            } => E::WindowFunction {
                fun,
                args: self.apply_rls_to_exprs(args)?,
                partition_by: self.apply_rls_to_exprs(partition_by)?,
                order_by: order_by
                    .into_iter()
                    .map(|(e, asc)| Ok((self.apply_rls_to_expr(e)?, asc)))
                    .collect::<Result<Vec<_>>>()?,
                frame,
            },
            // Leaves: no child expression, no embedded plan. Listed by name (no
            // wildcard) so a new expression variant must be classified here.
            leaf @ (E::Column { .. }
            | E::Literal(_)
            | E::DefaultValue
            | E::Wildcard
            | E::Parameter { .. }
            | E::NewRow { .. }
            | E::OldRow { .. }
            | E::BoundColumn { .. }) => leaf,
        })
    }

    fn apply_rls_to_boxed_expr(&self, expr: Box<sql::LogicalExpr>) -> Result<Box<sql::LogicalExpr>> {
        Ok(Box::new(self.apply_rls_to_expr(*expr)?))
    }

    fn apply_rls_to_exprs(&self, exprs: Vec<sql::LogicalExpr>) -> Result<Vec<sql::LogicalExpr>> {
        exprs.into_iter().map(|e| self.apply_rls_to_expr(e)).collect()
    }

    fn apply_rls_to_opt_expr(&self, expr: Option<sql::LogicalExpr>) -> Result<Option<sql::LogicalExpr>> {
        expr.map(|e| self.apply_rls_to_expr(e)).transpose()
    }
}

/// A base table's policies, as something a materialized view over it must
/// satisfy.
struct Requirement {
    /// The base table.
    table: String,
    /// The policies, for a message.
    policies: Vec<String>,
    /// Their predicate, over the base table's columns.
    expr: LogicalExpr,
}
