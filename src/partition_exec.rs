//! Statements on partitioned tables: the DDL that declares them, and the DML
//! that goes through them.
//!
//! * `CREATE TABLE … PARTITION BY`, `CREATE TABLE … PARTITION OF`,
//!   `ALTER TABLE … ATTACH | DETACH PARTITION` write the partition catalog
//!   (`storage::partition_catalog`) in the statement's own DDL batch.
//! * `INSERT`, `UPDATE`, `DELETE` and `TRUNCATE` whose target is a partitioned
//!   table are turned into statements on its partitions
//!   ([`EmbeddedDatabase::partition_dml`]): an inserted row goes to the
//!   partition its key routes to, an update or delete runs on every partition
//!   its WHERE clause does not exclude, an update of the partition key moves
//!   the row. The statements on the partitions run in the caller's
//!   transaction, so the whole statement commits or fails as one.
//! * `ALTER TABLE t PARTITION BY …` turns an existing table into a partitioned
//!   one whose rows stay where they are until `ALTER TABLE t REDISTRIBUTE`
//!   moves them into partitions.
//!
//! A write straight to a partition is checked by the partition's implicit
//! bound constraint (`sql::partition::eval_partition_check`).

use std::cell::{Cell, RefCell};
use std::sync::Arc;

use crate::sql::logical_plan::{IndexOption, LogicalExpr, LogicalPlan, ReturningItem, TableConstraint};
use crate::sql::partition::{
    self, extract_partition_by, parse_bound, prune, validate_new_bound, KeyDatum, PartitionBound, PartitionKey,
    RelationNames, BOUND_CONSTRAINT_NAME, PARENT_CONSTRAINT_NAME,
};
use crate::storage::partition_catalog::{self as catalog, PartitionKeyRecord, PartitionedTable};
use crate::{sql, storage, EmbeddedDatabase, Error, Result, Schema, SessionNotice, Tuple, Value};

thread_local! {
    /// Tables whose own storage the running statement addresses: a statement
    /// on one of them is not turned into statements on its partitions.
    static OWN_STORAGE: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    /// The next statement on a partitioned table is `ALTER TABLE … REDISTRIBUTE`.
    static REDISTRIBUTE: Cell<bool> = const { Cell::new(false) };
    /// Schema changes are being applied to the partitions of a table.
    static PROPAGATING: Cell<bool> = const { Cell::new(false) };
}

struct OwnStorage;

impl OwnStorage {
    fn enter(table: &str) -> Self {
        OWN_STORAGE.with(|t| t.borrow_mut().push(table.to_string()));
        OwnStorage
    }

    fn is(table: &str) -> bool {
        OWN_STORAGE.with(|t| t.borrow().iter().any(|n| n == table))
    }
}

impl Drop for OwnStorage {
    fn drop(&mut self) {
        OWN_STORAGE.with(|t| {
            t.borrow_mut().pop();
        });
    }
}

struct Propagating(bool);

impl Propagating {
    fn enter() -> Self {
        Propagating(PROPAGATING.with(|p| p.replace(true)))
    }
}

impl Drop for Propagating {
    fn drop(&mut self) {
        PROPAGATING.with(|p| p.set(self.0));
    }
}

/// What a `CREATE TABLE` adds to the partition catalog.
pub struct PartitionCreate<'a> {
    /// The statement's plan with the partition's inherited definitions and
    /// the implicit constraint.
    pub(crate) plan: LogicalPlan,
    key: Option<PartitionKeyRecord>,
    partition_of: Option<(String, String)>,
    /// `… PARTITION OF parent`: the parent's catalog lock, taken before the
    /// bound is checked against the other partitions and held until this
    /// value drops, after the statement's records are written. Concurrent
    /// statements that add or remove partitions of the parent wait for it.
    _parent_lock: Option<ParentLock<'a>>,
}

impl PartitionCreate<'_> {
    pub(crate) fn is_partition_child(&self) -> bool {
        self.partition_of.is_some()
    }

    pub(crate) fn parent_table(&self) -> Option<&str> {
        self.partition_of.as_ref().map(|(p, _)| p.as_str())
    }
}

/// A table's catalog lock, held by a statement that changes its partitions.
struct ParentLock<'a> {
    // In this order: the lock is let go before the scope that owns it ends.
    _guard: storage::branch_catalog::MainDdlGuard,
    _scope: storage::table_locks::StatementLockScope<'a>,
}

fn quote_ident(name: &str) -> String {
    name.split('.')
        .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(".")
}

fn display_name(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

/// Name of the index a partition gets for index `index` of its partitioned table.
fn partition_index_name(partition: &str, index: &str) -> String {
    format!("{}_{}", display_name(partition), index)
}

/// The whole key of a `CREATE UNIQUE INDEX`, `None` for an index that is not unique.
fn unique_index_key(options: &[IndexOption], column_name: &str) -> Option<Vec<String>> {
    if !options.iter().any(|o| matches!(o, IndexOption::Unique(true))) {
        return None;
    }
    options
        .iter()
        .find_map(|o| match o {
            IndexOption::UniqueColumns(columns) if !columns.is_empty() => Some(columns.clone()),
            _ => None,
        })
        .or_else(|| Some(vec![column_name.to_string()]))
}

fn same_columns(a: &[String], b: &[String]) -> bool {
    a.len() == b.len() && a.iter().all(|x| b.iter().any(|y| y.eq_ignore_ascii_case(x)))
}

/// The keys a table enforces, as `(columns, is the primary key)`. A key is
/// recorded with the table's constraints, or only on its columns (a key added
/// by `ALTER TABLE … ADD PRIMARY KEY` is): both are read.
fn table_keys(schema: &Schema, constraints: &sql::TableConstraints) -> Vec<(Vec<String>, bool)> {
    let mut keys: Vec<(Vec<String>, bool)> = Vec::new();
    match constraints.unique_constraints.iter().find(|u| u.is_primary_key) {
        Some(primary) => keys.push((primary.columns.clone(), true)),
        None => {
            let flagged: Vec<String> = schema
                .columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
            if !flagged.is_empty() {
                keys.push((flagged, true));
            }
        }
    }
    let others = constraints
        .unique_constraints
        .iter()
        .filter(|u| !u.is_primary_key)
        .map(|u| u.columns.clone())
        .chain(
            schema
                .columns
                .iter()
                .filter(|c| c.unique && !c.primary_key)
                .map(|c| vec![c.name.clone()]),
        );
    for columns in others {
        if !keys.iter().any(|(known, _)| same_columns(known, &columns)) {
            keys.push((columns, false));
        }
    }
    keys
}

fn plan_table_name(plan: &LogicalPlan) -> Option<String> {
    match plan {
        LogicalPlan::Scan { table_name, .. }
        | LogicalPlan::FilteredScan { table_name, .. }
        | LogicalPlan::Insert { table_name, .. }
        | LogicalPlan::InsertSelect { table_name, .. }
        | LogicalPlan::Truncate { table_name }
        | LogicalPlan::Update { table_name, .. }
        | LogicalPlan::Delete { table_name, .. }
        | LogicalPlan::CreateIndex { table_name, .. }
        | LogicalPlan::AlterColumnStorage { table_name, .. }
        | LogicalPlan::AlterTableAddColumn { table_name, .. }
        | LogicalPlan::AlterTableDropColumn { table_name, .. }
        | LogicalPlan::AlterTableRenameColumn { table_name, .. }
        | LogicalPlan::AlterTableAlterColumnNullability { table_name, .. }
        | LogicalPlan::AlterTableRename { table_name, .. }
        | LogicalPlan::AlterTableSetSchema { table_name, .. }
        | LogicalPlan::AlterTableAddForeignKey { table_name, .. }
        | LogicalPlan::AlterTableAlterConstraintEnforcement { table_name, .. }
        | LogicalPlan::AlterTableDropConstraint { table_name, .. }
        | LogicalPlan::CreateTrigger { table_name, .. }
        | LogicalPlan::AlterTableAddUnique { table_name, .. }
        | LogicalPlan::AlterTableAddPrimaryKey { table_name, .. }
        | LogicalPlan::AlterTableAddCheck { table_name, .. }
        | LogicalPlan::AlterTableAlterColumn { table_name, .. } => Some(table_name.clone()),
        LogicalPlan::DropTrigger { table_name, .. } | LogicalPlan::CopyFile { table_name, .. } => table_name.clone(),
        LogicalPlan::Filter { .. }
        | LogicalPlan::Project { .. }
        | LogicalPlan::Aggregate { .. }
        | LogicalPlan::Join { .. }
        | LogicalPlan::Sort { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::Union { .. }
        | LogicalPlan::Intersect { .. }
        | LogicalPlan::Except { .. }
        | LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::DropMulti { .. }
        | LogicalPlan::CreateSequence { .. }
        | LogicalPlan::AlterSequence(_)
        | LogicalPlan::DropSequence { .. }
        | LogicalPlan::CreateEnumType { .. }
        | LogicalPlan::DropEnumType { .. }
        | LogicalPlan::PgUtilityDdl(_)
        | LogicalPlan::CreateSchema { .. }
        | LogicalPlan::DropSchema { .. }
        | LogicalPlan::CreateExtension { .. }
        | LogicalPlan::CreateDatabase { .. }
        | LogicalPlan::DropDatabase { .. }
        | LogicalPlan::DropExtension { .. }
        | LogicalPlan::AlterTableMulti { .. }
        | LogicalPlan::CreateBranch { .. }
        | LogicalPlan::DropBranch { .. }
        | LogicalPlan::AlterBranch { .. }
        | LogicalPlan::ResetBranch { .. }
        | LogicalPlan::MergeBranch { .. }
        | LogicalPlan::UseBranch { .. }
        | LogicalPlan::ShowBranches
        | LogicalPlan::CreateMaterializedView { .. }
        | LogicalPlan::RefreshMaterializedView { .. }
        | LogicalPlan::DropMaterializedView { .. }
        | LogicalPlan::AlterMaterializedView { .. }
        | LogicalPlan::CreateView { .. }
        | LogicalPlan::DropView { .. }
        | LogicalPlan::SystemView { .. }
        | LogicalPlan::TableFunction { .. }
        | LogicalPlan::With { .. }
        | LogicalPlan::Explain { .. }
        | LogicalPlan::StartTransaction
        | LogicalPlan::Commit
        | LogicalPlan::Rollback
        | LogicalPlan::Savepoint { .. }
        | LogicalPlan::ReleaseSavepoint { .. }
        | LogicalPlan::RollbackToSavepoint { .. }
        | LogicalPlan::Prepare { .. }
        | LogicalPlan::Execute { .. }
        | LogicalPlan::Deallocate { .. }
        | LogicalPlan::SetConstraints { .. }
        | LogicalPlan::CreateFunction { .. }
        | LogicalPlan::CreateProcedure { .. }
        | LogicalPlan::DropFunction { .. }
        | LogicalPlan::DropProcedure { .. }
        | LogicalPlan::Call { .. }
        | LogicalPlan::DualScan
        | LogicalPlan::Noop
        | LogicalPlan::CreateTableAs { .. }
        | LogicalPlan::DropRole { .. }
        | LogicalPlan::CreateRole { .. }
        | LogicalPlan::AlterRole { .. }
        | LogicalPlan::GrantPrivileges { .. }
        | LogicalPlan::RevokePrivileges { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::DropTableCascade { .. }
        | LogicalPlan::Notification(_)
        | LogicalPlan::RowSecurity(_)
        | LogicalPlan::ViewAsOwner { .. }
        | LogicalPlan::AccessControl(_)
        | LogicalPlan::MergeInto { .. }
        | LogicalPlan::Do { .. }
        | LogicalPlan::TruncateTables { .. }
        | LogicalPlan::LockRows { .. } => None,
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::Switchover { .. }
        | LogicalPlan::SwitchoverCheck { .. }
        | LogicalPlan::ClusterStatus
        | LogicalPlan::SetNodeAlias { .. }
        | LogicalPlan::ShowTopology => None,
    }
}

fn plan_with_table_name(plan: &LogicalPlan, table: &str) -> LogicalPlan {
    let mut out = plan.clone();
    match &mut out {
        LogicalPlan::Scan { table_name, .. }
        | LogicalPlan::FilteredScan { table_name, .. }
        | LogicalPlan::Insert { table_name, .. }
        | LogicalPlan::InsertSelect { table_name, .. }
        | LogicalPlan::Truncate { table_name }
        | LogicalPlan::Update { table_name, .. }
        | LogicalPlan::Delete { table_name, .. }
        | LogicalPlan::CreateIndex { table_name, .. }
        | LogicalPlan::AlterColumnStorage { table_name, .. }
        | LogicalPlan::AlterTableAddColumn { table_name, .. }
        | LogicalPlan::AlterTableDropColumn { table_name, .. }
        | LogicalPlan::AlterTableRenameColumn { table_name, .. }
        | LogicalPlan::AlterTableAlterColumnNullability { table_name, .. }
        | LogicalPlan::AlterTableRename { table_name, .. }
        | LogicalPlan::AlterTableSetSchema { table_name, .. }
        | LogicalPlan::AlterTableAddForeignKey { table_name, .. }
        | LogicalPlan::AlterTableAlterConstraintEnforcement { table_name, .. }
        | LogicalPlan::AlterTableDropConstraint { table_name, .. }
        | LogicalPlan::CreateTrigger { table_name, .. }
        | LogicalPlan::AlterTableAddUnique { table_name, .. }
        | LogicalPlan::AlterTableAddPrimaryKey { table_name, .. }
        | LogicalPlan::AlterTableAddCheck { table_name, .. }
        | LogicalPlan::AlterTableAlterColumn { table_name, .. } => {
            *table_name = table.to_string();
        }
        LogicalPlan::DropTrigger { table_name, .. } | LogicalPlan::CopyFile { table_name, .. } => {
            *table_name = Some(table.to_string());
        }
        LogicalPlan::Filter { .. }
        | LogicalPlan::Project { .. }
        | LogicalPlan::Aggregate { .. }
        | LogicalPlan::Join { .. }
        | LogicalPlan::Sort { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::Union { .. }
        | LogicalPlan::Intersect { .. }
        | LogicalPlan::Except { .. }
        | LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::DropMulti { .. }
        | LogicalPlan::CreateSequence { .. }
        | LogicalPlan::AlterSequence(_)
        | LogicalPlan::DropSequence { .. }
        | LogicalPlan::CreateEnumType { .. }
        | LogicalPlan::DropEnumType { .. }
        | LogicalPlan::PgUtilityDdl(_)
        | LogicalPlan::CreateSchema { .. }
        | LogicalPlan::DropSchema { .. }
        | LogicalPlan::CreateExtension { .. }
        | LogicalPlan::CreateDatabase { .. }
        | LogicalPlan::DropDatabase { .. }
        | LogicalPlan::DropExtension { .. }
        | LogicalPlan::AlterTableMulti { .. }
        | LogicalPlan::CreateBranch { .. }
        | LogicalPlan::DropBranch { .. }
        | LogicalPlan::AlterBranch { .. }
        | LogicalPlan::ResetBranch { .. }
        | LogicalPlan::MergeBranch { .. }
        | LogicalPlan::UseBranch { .. }
        | LogicalPlan::ShowBranches
        | LogicalPlan::CreateMaterializedView { .. }
        | LogicalPlan::RefreshMaterializedView { .. }
        | LogicalPlan::DropMaterializedView { .. }
        | LogicalPlan::AlterMaterializedView { .. }
        | LogicalPlan::CreateView { .. }
        | LogicalPlan::DropView { .. }
        | LogicalPlan::SystemView { .. }
        | LogicalPlan::TableFunction { .. }
        | LogicalPlan::With { .. }
        | LogicalPlan::Explain { .. }
        | LogicalPlan::StartTransaction
        | LogicalPlan::Commit
        | LogicalPlan::Rollback
        | LogicalPlan::Savepoint { .. }
        | LogicalPlan::ReleaseSavepoint { .. }
        | LogicalPlan::RollbackToSavepoint { .. }
        | LogicalPlan::Prepare { .. }
        | LogicalPlan::Execute { .. }
        | LogicalPlan::Deallocate { .. }
        | LogicalPlan::SetConstraints { .. }
        | LogicalPlan::CreateFunction { .. }
        | LogicalPlan::CreateProcedure { .. }
        | LogicalPlan::DropFunction { .. }
        | LogicalPlan::DropProcedure { .. }
        | LogicalPlan::Call { .. }
        | LogicalPlan::DualScan
        | LogicalPlan::Noop
        | LogicalPlan::CreateTableAs { .. }
        | LogicalPlan::DropRole { .. }
        | LogicalPlan::CreateRole { .. }
        | LogicalPlan::AlterRole { .. }
        | LogicalPlan::GrantPrivileges { .. }
        | LogicalPlan::RevokePrivileges { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::DropTableCascade { .. }
        | LogicalPlan::Notification(_)
        | LogicalPlan::RowSecurity(_)
        | LogicalPlan::ViewAsOwner { .. }
        | LogicalPlan::AccessControl(_)
        | LogicalPlan::MergeInto { .. }
        | LogicalPlan::Do { .. }
        | LogicalPlan::TruncateTables { .. }
        | LogicalPlan::LockRows { .. } => {}
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::Switchover { .. }
        | LogicalPlan::SwitchoverCheck { .. }
        | LogicalPlan::ClusterStatus
        | LogicalPlan::SetNodeAlias { .. }
        | LogicalPlan::ShowTopology => {}
    }
    out
}

/// Does `expr` hold a subquery? Uses the exhaustive structural expression walk.
fn has_subquery(expr: &LogicalExpr) -> bool {
    sql::Executor::expr_contains_subquery(expr)
}

fn table_names_in_as_of(as_of: &sql::logical_plan::AsOfClause, out: &mut Vec<String>) {
    use sql::logical_plan::AsOfClause;
    match as_of {
        AsOfClause::VersionsBetween { start, end } => {
            table_names_in_as_of(start, out);
            table_names_in_as_of(end, out);
        }
        AsOfClause::TimestampExpr(expr) => table_names_in_expr(expr, out),
        AsOfClause::Now
        | AsOfClause::Timestamp(_)
        | AsOfClause::Transaction(_)
        | AsOfClause::Scn(_)
        | AsOfClause::Commit(_) => {}
    }
}

fn table_names_in_returning(returning: &[ReturningItem], out: &mut Vec<String>) {
    for item in returning {
        match item {
            ReturningItem::Expression { expr, .. } => table_names_in_expr(expr, out),
            ReturningItem::Wildcard | ReturningItem::Column(_) => {}
        }
    }
}

fn table_names_in_on_conflict(on_conflict: &sql::logical_plan::OnConflictAction, out: &mut Vec<String>) {
    match on_conflict {
        sql::logical_plan::OnConflictAction::DoNothing { .. } => {}
        sql::logical_plan::OnConflictAction::DoUpdate {
            assignments, selection, ..
        } => {
            for (_, expr) in assignments {
                table_names_in_expr(expr, out);
            }
            if let Some(expr) = selection {
                table_names_in_expr(expr, out);
            }
        }
    }
}

fn table_names_in_expr(expr: &LogicalExpr, out: &mut Vec<String>) {
    match expr {
        LogicalExpr::Column { .. }
        | LogicalExpr::Literal(_)
        | LogicalExpr::DefaultValue
        | LogicalExpr::Wildcard
        | LogicalExpr::Parameter { .. }
        | LogicalExpr::NewRow { .. }
        | LogicalExpr::OldRow { .. }
        | LogicalExpr::BoundColumn { .. } => {}
        LogicalExpr::BinaryExpr { left, right, .. } => {
            table_names_in_expr(left, out);
            table_names_in_expr(right, out);
        }
        LogicalExpr::UnaryExpr { expr, .. }
        | LogicalExpr::Cast { expr, .. }
        | LogicalExpr::IsNull { expr, .. }
        | LogicalExpr::InSet { expr, .. } => {
            table_names_in_expr(expr, out);
        }
        LogicalExpr::Between { expr, low, high, .. } => {
            table_names_in_expr(expr, out);
            table_names_in_expr(low, out);
            table_names_in_expr(high, out);
        }
        LogicalExpr::InList { expr, list, .. } => {
            table_names_in_expr(expr, out);
            for item in list {
                table_names_in_expr(item, out);
            }
        }
        LogicalExpr::AggregateFunction { args, .. } | LogicalExpr::ScalarFunction { args, .. } => {
            for arg in args {
                table_names_in_expr(arg, out);
            }
        }
        LogicalExpr::Tuple { items } => {
            for item in items {
                table_names_in_expr(item, out);
            }
        }
        LogicalExpr::ArraySubscript { array, index } => {
            table_names_in_expr(array, out);
            table_names_in_expr(index, out);
        }
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => {
            if let Some(e) = expr {
                table_names_in_expr(e, out);
            }
            for (w, t) in when_then {
                table_names_in_expr(w, out);
                table_names_in_expr(t, out);
            }
            if let Some(e) = else_result {
                table_names_in_expr(e, out);
            }
        }
        LogicalExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args {
                table_names_in_expr(arg, out);
            }
            for p in partition_by {
                table_names_in_expr(p, out);
            }
            for (o, _) in order_by {
                table_names_in_expr(o, out);
            }
        }
        LogicalExpr::ScalarSubquery { subquery } | LogicalExpr::Exists { subquery, .. } => {
            table_names_in_plan(subquery, out);
        }
        LogicalExpr::InSubquery { expr, subquery, .. } => {
            table_names_in_expr(expr, out);
            table_names_in_plan(subquery, out);
        }
    }
}

fn table_names_in_plan(plan: &LogicalPlan, out: &mut Vec<String>) {
    match plan {
        LogicalPlan::Scan { table_name, as_of, .. } => {
            out.push(table_name.clone());
            if let Some(a) = as_of {
                table_names_in_as_of(a, out);
            }
        }
        LogicalPlan::FilteredScan {
            table_name,
            predicate,
            as_of,
            ..
        } => {
            out.push(table_name.clone());
            if let Some(p) = predicate {
                table_names_in_expr(p, out);
            }
            if let Some(a) = as_of {
                table_names_in_as_of(a, out);
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            table_names_in_plan(input, out);
            table_names_in_expr(predicate, out);
        }
        LogicalPlan::Project {
            input,
            exprs,
            distinct_on,
            ..
        } => {
            table_names_in_plan(input, out);
            for e in exprs {
                table_names_in_expr(e, out);
            }
            if let Some(es) = distinct_on {
                for e in es {
                    table_names_in_expr(e, out);
                }
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => {
            table_names_in_plan(input, out);
            for e in group_by.iter().chain(aggr_exprs.iter()).chain(having.iter()) {
                table_names_in_expr(e, out);
            }
        }
        LogicalPlan::Join { left, right, on, .. } => {
            table_names_in_plan(left, out);
            table_names_in_plan(right, out);
            if let Some(e) = on {
                table_names_in_expr(e, out);
            }
        }
        LogicalPlan::Sort { input, exprs, .. } => {
            table_names_in_plan(input, out);
            for e in exprs {
                table_names_in_expr(e, out);
            }
        }
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::LockRows { input, .. }
        | LogicalPlan::ViewAsOwner { input, .. }
        | LogicalPlan::Explain { input, .. } => {
            table_names_in_plan(input, out);
        }
        LogicalPlan::Union { left, right, .. }
        | LogicalPlan::Intersect { left, right, .. }
        | LogicalPlan::Except { left, right, .. } => {
            table_names_in_plan(left, out);
            table_names_in_plan(right, out);
        }
        LogicalPlan::With { ctes, query, .. } => {
            for (_, cte, _) in ctes {
                table_names_in_plan(cte, out);
            }
            table_names_in_plan(query, out);
        }
        LogicalPlan::TableFunction { args, .. } | LogicalPlan::SystemView { args, .. } => {
            for arg in args {
                table_names_in_expr(arg, out);
            }
        }
        LogicalPlan::Insert {
            table_name,
            values,
            returning,
            on_conflict,
            ..
        } => {
            out.push(table_name.clone());
            for row in values {
                for e in row {
                    table_names_in_expr(e, out);
                }
            }
            if let Some(ret) = returning {
                table_names_in_returning(ret, out);
            }
            if let Some(oc) = on_conflict {
                table_names_in_on_conflict(oc, out);
            }
        }
        LogicalPlan::InsertSelect {
            table_name,
            source,
            returning,
            on_conflict,
            ..
        } => {
            out.push(table_name.clone());
            table_names_in_plan(source, out);
            if let Some(ret) = returning {
                table_names_in_returning(ret, out);
            }
            if let Some(oc) = on_conflict {
                table_names_in_on_conflict(oc, out);
            }
        }
        LogicalPlan::Update {
            table_name,
            assignments,
            selection,
            returning,
            ..
        } => {
            out.push(table_name.clone());
            for (_, e) in assignments {
                table_names_in_expr(e, out);
            }
            if let Some(e) = selection {
                table_names_in_expr(e, out);
            }
            if let Some(ret) = returning {
                table_names_in_returning(ret, out);
            }
        }
        LogicalPlan::Delete {
            table_name,
            selection,
            returning,
            ..
        } => {
            out.push(table_name.clone());
            if let Some(e) = selection {
                table_names_in_expr(e, out);
            }
            if let Some(ret) = returning {
                table_names_in_returning(ret, out);
            }
        }
        LogicalPlan::CreateTable {
            columns, constraints, ..
        } => {
            for col in columns {
                if let Some(d) = &col.default {
                    table_names_in_expr(d, out);
                }
            }
            for c in constraints {
                if let TableConstraint::Check { expression, .. } = c {
                    table_names_in_expr(expression, out);
                }
            }
        }
        LogicalPlan::AlterTableAddColumn {
            table_name, column_def, ..
        } => {
            out.push(table_name.clone());
            if let Some(d) = &column_def.default {
                table_names_in_expr(d, out);
            }
        }
        LogicalPlan::AlterTableAddCheck {
            table_name, expression, ..
        } => {
            out.push(table_name.clone());
            table_names_in_expr(expression, out);
        }
        LogicalPlan::AlterTableAlterColumn { table_name, action, .. } => {
            out.push(table_name.clone());
            match action {
                sql::logical_plan::AlterColumnAction::SetDefault(e) => table_names_in_expr(e, out),
                sql::logical_plan::AlterColumnAction::SetDataType { using: Some(e), .. } => table_names_in_expr(e, out),
                sql::logical_plan::AlterColumnAction::DropDefault
                | sql::logical_plan::AlterColumnAction::SetDataType { using: None, .. }
                | sql::logical_plan::AlterColumnAction::AddIdentity
                | sql::logical_plan::AlterColumnAction::DropIdentity { .. }
                | sql::logical_plan::AlterColumnAction::SetStatistics(_) => {}
            }
        }
        LogicalPlan::CreateTrigger {
            table_name,
            when_condition,
            body,
            ..
        } => {
            out.push(table_name.clone());
            if let Some(w) = when_condition {
                table_names_in_expr(w, out);
            }
            for stmt in body {
                table_names_in_plan(stmt, out);
            }
        }
        LogicalPlan::Truncate { table_name }
        | LogicalPlan::CreateIndex { table_name, .. }
        | LogicalPlan::AlterColumnStorage { table_name, .. }
        | LogicalPlan::AlterTableDropColumn { table_name, .. }
        | LogicalPlan::AlterTableRenameColumn { table_name, .. }
        | LogicalPlan::AlterTableAlterColumnNullability { table_name, .. }
        | LogicalPlan::AlterTableRename { table_name, .. }
        | LogicalPlan::AlterTableSetSchema { table_name, .. }
        | LogicalPlan::AlterTableAddForeignKey { table_name, .. }
        | LogicalPlan::AlterTableAlterConstraintEnforcement { table_name, .. }
        | LogicalPlan::AlterTableDropConstraint { table_name, .. }
        | LogicalPlan::AlterTableAddUnique { table_name, .. }
        | LogicalPlan::AlterTableAddPrimaryKey { table_name, .. } => {
            out.push(table_name.clone());
        }
        LogicalPlan::DropTrigger { table_name, .. } => {
            if let Some(t) = table_name {
                out.push(t.clone());
            }
        }
        LogicalPlan::CopyFile { table_name, query, .. } => {
            if let Some(t) = table_name {
                out.push(t.clone());
            }
            if let Some(q) = query {
                table_names_in_plan(q, out);
            }
        }
        LogicalPlan::TruncateTables { table_names, .. } => {
            out.extend(table_names.iter().cloned());
        }
        LogicalPlan::DropMulti { drops } => {
            for d in drops {
                table_names_in_plan(d, out);
            }
        }
        LogicalPlan::AlterTableMulti { operations } => {
            for op in operations {
                table_names_in_plan(op, out);
            }
        }
        LogicalPlan::CreateMaterializedView { query, .. } | LogicalPlan::CreateTableAs { query, .. } => {
            table_names_in_plan(query, out);
        }
        LogicalPlan::Prepare { statement, .. } => {
            table_names_in_plan(statement, out);
        }
        LogicalPlan::Execute { parameters, .. } => {
            for p in parameters {
                table_names_in_expr(p, out);
            }
        }
        LogicalPlan::Call { args, .. } => {
            for a in args {
                table_names_in_expr(a, out);
            }
        }
        LogicalPlan::CreateFunction { params, .. } | LogicalPlan::CreateProcedure { params, .. } => {
            for p in params {
                if let Some(d) = &p.default {
                    table_names_in_expr(d, out);
                }
            }
        }
        LogicalPlan::DropTable { .. }
        | LogicalPlan::CreateSequence { .. }
        | LogicalPlan::AlterSequence(_)
        | LogicalPlan::DropSequence { .. }
        | LogicalPlan::CreateEnumType { .. }
        | LogicalPlan::DropEnumType { .. }
        | LogicalPlan::PgUtilityDdl(_)
        | LogicalPlan::CreateSchema { .. }
        | LogicalPlan::DropSchema { .. }
        | LogicalPlan::CreateExtension { .. }
        | LogicalPlan::CreateDatabase { .. }
        | LogicalPlan::DropDatabase { .. }
        | LogicalPlan::DropExtension { .. }
        | LogicalPlan::CreateBranch { .. }
        | LogicalPlan::DropBranch { .. }
        | LogicalPlan::AlterBranch { .. }
        | LogicalPlan::ResetBranch { .. }
        | LogicalPlan::MergeBranch { .. }
        | LogicalPlan::UseBranch { .. }
        | LogicalPlan::ShowBranches
        | LogicalPlan::RefreshMaterializedView { .. }
        | LogicalPlan::DropMaterializedView { .. }
        | LogicalPlan::AlterMaterializedView { .. }
        | LogicalPlan::CreateView { .. }
        | LogicalPlan::DropView { .. }
        | LogicalPlan::StartTransaction
        | LogicalPlan::Commit
        | LogicalPlan::Rollback
        | LogicalPlan::Savepoint { .. }
        | LogicalPlan::ReleaseSavepoint { .. }
        | LogicalPlan::RollbackToSavepoint { .. }
        | LogicalPlan::Deallocate { .. }
        | LogicalPlan::SetConstraints { .. }
        | LogicalPlan::DropFunction { .. }
        | LogicalPlan::DropProcedure { .. }
        | LogicalPlan::DualScan
        | LogicalPlan::Noop
        | LogicalPlan::DropRole { .. }
        | LogicalPlan::CreateRole { .. }
        | LogicalPlan::AlterRole { .. }
        | LogicalPlan::GrantPrivileges { .. }
        | LogicalPlan::RevokePrivileges { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::DropTableCascade { .. }
        | LogicalPlan::Notification(_)
        | LogicalPlan::RowSecurity(_)
        | LogicalPlan::AccessControl(_)
        | LogicalPlan::MergeInto { .. }
        | LogicalPlan::Do { .. } => {}
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::Switchover { .. }
        | LogicalPlan::SwitchoverCheck { .. }
        | LogicalPlan::ClusterStatus
        | LogicalPlan::SetNodeAlias { .. }
        | LogicalPlan::ShowTopology => {}
    }
}

fn relation_matches(exposed: &str, target: &str) -> bool {
    exposed.eq_ignore_ascii_case(target)
        || exposed
            .rsplit_once('.')
            .is_some_and(|(_, bare)| bare.eq_ignore_ascii_case(target))
}

fn requalify_returning(items: Vec<ReturningItem>, from: &str, to: &str) -> Vec<ReturningItem> {
    items
        .into_iter()
        .map(|item| match item {
            ReturningItem::Expression { expr, alias } => ReturningItem::Expression {
                expr: requalify_expr(expr, from, to),
                alias,
            },
            other => other,
        })
        .collect()
}

fn requalify_on_conflict(
    oc: sql::logical_plan::OnConflictAction,
    from: &str,
    to: &str,
) -> sql::logical_plan::OnConflictAction {
    match oc {
        sql::logical_plan::OnConflictAction::DoNothing { conflict_target } => {
            sql::logical_plan::OnConflictAction::DoNothing { conflict_target }
        }
        sql::logical_plan::OnConflictAction::DoUpdate {
            assignments,
            selection,
            conflict_target,
        } => sql::logical_plan::OnConflictAction::DoUpdate {
            assignments: assignments
                .into_iter()
                .map(|(col, expr)| (col, requalify_expr(expr, from, to)))
                .collect(),
            selection: selection.map(|expr| requalify_expr(expr, from, to)),
            conflict_target,
        },
    }
}

fn requalify_expr(expr: LogicalExpr, from: &str, to: &str) -> LogicalExpr {
    match expr {
        LogicalExpr::Column { table: Some(t), name } if t == from => LogicalExpr::Column {
            table: Some(to.to_string()),
            name,
        },
        LogicalExpr::BoundColumn {
            index,
            table: Some(t),
            name,
        } if t == from => LogicalExpr::BoundColumn {
            index,
            table: Some(to.to_string()),
            name,
        },
        LogicalExpr::Column { table: None, .. }
        | LogicalExpr::Column { table: Some(_), .. }
        | LogicalExpr::BoundColumn { table: None, .. }
        | LogicalExpr::BoundColumn { table: Some(_), .. }
        | LogicalExpr::Literal(_)
        | LogicalExpr::DefaultValue
        | LogicalExpr::Wildcard
        | LogicalExpr::Parameter { .. }
        | LogicalExpr::NewRow { .. }
        | LogicalExpr::OldRow { .. } => expr,
        LogicalExpr::BinaryExpr { left, op, right } => LogicalExpr::BinaryExpr {
            left: Box::new(requalify_expr(*left, from, to)),
            op,
            right: Box::new(requalify_expr(*right, from, to)),
        },
        LogicalExpr::UnaryExpr { op, expr } => LogicalExpr::UnaryExpr {
            op,
            expr: Box::new(requalify_expr(*expr, from, to)),
        },
        LogicalExpr::Cast { expr, data_type } => LogicalExpr::Cast {
            expr: Box::new(requalify_expr(*expr, from, to)),
            data_type,
        },
        LogicalExpr::IsNull { expr, is_null } => LogicalExpr::IsNull {
            expr: Box::new(requalify_expr(*expr, from, to)),
            is_null,
        },
        LogicalExpr::InSet { expr, values, negated } => LogicalExpr::InSet {
            expr: Box::new(requalify_expr(*expr, from, to)),
            values,
            negated,
        },
        LogicalExpr::Between {
            expr,
            low,
            high,
            negated,
        } => LogicalExpr::Between {
            expr: Box::new(requalify_expr(*expr, from, to)),
            low: Box::new(requalify_expr(*low, from, to)),
            high: Box::new(requalify_expr(*high, from, to)),
            negated,
        },
        LogicalExpr::InList { expr, list, negated } => LogicalExpr::InList {
            expr: Box::new(requalify_expr(*expr, from, to)),
            list: list.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
            negated,
        },
        LogicalExpr::AggregateFunction { fun, args, distinct } => LogicalExpr::AggregateFunction {
            fun,
            args: args.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
            distinct,
        },
        LogicalExpr::ScalarFunction { fun, args } => LogicalExpr::ScalarFunction {
            fun,
            args: args.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
        },
        LogicalExpr::Tuple { items } => LogicalExpr::Tuple {
            items: items.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
        },
        LogicalExpr::ArraySubscript { array, index } => LogicalExpr::ArraySubscript {
            array: Box::new(requalify_expr(*array, from, to)),
            index: Box::new(requalify_expr(*index, from, to)),
        },
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => LogicalExpr::Case {
            expr: expr.map(|e| Box::new(requalify_expr(*e, from, to))),
            when_then: when_then
                .into_iter()
                .map(|(w, t)| (requalify_expr(w, from, to), requalify_expr(t, from, to)))
                .collect(),
            else_result: else_result.map(|e| Box::new(requalify_expr(*e, from, to))),
        },
        LogicalExpr::WindowFunction {
            fun,
            args,
            partition_by,
            order_by,
            frame,
        } => LogicalExpr::WindowFunction {
            fun,
            args: args.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
            partition_by: partition_by.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
            order_by: order_by
                .into_iter()
                .map(|(e, asc)| (requalify_expr(e, from, to), asc))
                .collect(),
            frame,
        },
        LogicalExpr::ScalarSubquery { subquery } => LogicalExpr::ScalarSubquery {
            subquery: Box::new(requalify_subquery(*subquery, from, to)),
        },
        LogicalExpr::Exists { subquery, negated } => LogicalExpr::Exists {
            subquery: Box::new(requalify_subquery(*subquery, from, to)),
            negated,
        },
        LogicalExpr::InSubquery {
            expr,
            subquery,
            negated,
        } => LogicalExpr::InSubquery {
            expr: Box::new(requalify_expr(*expr, from, to)),
            subquery: Box::new(requalify_subquery(*subquery, from, to)),
            negated,
        },
    }
}

fn requalify_subquery(plan: LogicalPlan, from: &str, to: &str) -> LogicalPlan {
    match plan {
        LogicalPlan::Union { left, right, all } => LogicalPlan::Union {
            left: Box::new(requalify_subquery(*left, from, to)),
            right: Box::new(requalify_subquery(*right, from, to)),
            all,
        },
        LogicalPlan::Intersect { left, right, all } => LogicalPlan::Intersect {
            left: Box::new(requalify_subquery(*left, from, to)),
            right: Box::new(requalify_subquery(*right, from, to)),
            all,
        },
        LogicalPlan::Except { left, right, all } => LogicalPlan::Except {
            left: Box::new(requalify_subquery(*left, from, to)),
            right: Box::new(requalify_subquery(*right, from, to)),
            all,
        },
        LogicalPlan::With { ctes, query, recursive } => {
            let query_shadowed = ctes.iter().any(|(n, _, _)| relation_matches(n, from));
            let ctes = ctes
                .into_iter()
                .map(|(cte_name, cte_plan, cols)| {
                    let cte_plan = if recursive && relation_matches(&cte_name, from) {
                        cte_plan
                    } else {
                        Box::new(requalify_subquery(*cte_plan, from, to))
                    };
                    (cte_name, cte_plan, cols)
                })
                .collect();
            let query = if query_shadowed {
                query
            } else {
                Box::new(requalify_subquery(*query, from, to))
            };
            LogicalPlan::With { ctes, query, recursive }
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            lateral,
        } => {
            let left_shadows = EmbeddedDatabase::subquery_has_relation_named(&left, from);
            let right_shadows = EmbeddedDatabase::subquery_has_relation_named(&right, from);
            let on = if left_shadows || right_shadows {
                on
            } else {
                on.map(|e| requalify_expr(e, from, to))
            };
            let left = if left_shadows {
                left
            } else {
                Box::new(requalify_subquery(*left, from, to))
            };
            let right = if right_shadows || (lateral && left_shadows) {
                right
            } else {
                Box::new(requalify_subquery(*right, from, to))
            };
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                lateral,
            }
        }
        LogicalPlan::FilteredScan {
            table_name,
            alias,
            schema,
            projection,
            predicate,
            as_of,
        } => {
            let shadowed = relation_matches(alias.as_deref().unwrap_or(&table_name), from);
            let predicate = if shadowed {
                predicate
            } else {
                predicate.map(|p| requalify_expr(p, from, to))
            };
            LogicalPlan::FilteredScan {
                table_name,
                alias,
                schema,
                projection,
                predicate,
                as_of,
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            let predicate = if EmbeddedDatabase::subquery_has_relation_named(&input, from) {
                predicate
            } else {
                requalify_expr(predicate, from, to)
            };
            LogicalPlan::Filter {
                input: Box::new(requalify_subquery(*input, from, to)),
                predicate,
            }
        }
        LogicalPlan::Project {
            input,
            exprs,
            aliases,
            distinct,
            distinct_on,
            source_alias,
        } => {
            let shadowed = EmbeddedDatabase::subquery_has_relation_named(&input, from);
            let exprs = if shadowed {
                exprs
            } else {
                exprs.into_iter().map(|e| requalify_expr(e, from, to)).collect()
            };
            let distinct_on = if shadowed {
                distinct_on
            } else {
                distinct_on.map(|es| es.into_iter().map(|e| requalify_expr(e, from, to)).collect())
            };
            LogicalPlan::Project {
                input: Box::new(requalify_subquery(*input, from, to)),
                exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias,
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => {
            let shadowed = EmbeddedDatabase::subquery_has_relation_named(&input, from);
            let (group_by, aggr_exprs, having) = if shadowed {
                (group_by, aggr_exprs, having)
            } else {
                (
                    group_by.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
                    aggr_exprs.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
                    having.map(|e| requalify_expr(e, from, to)),
                )
            };
            LogicalPlan::Aggregate {
                input: Box::new(requalify_subquery(*input, from, to)),
                group_by,
                aggr_exprs,
                having,
            }
        }
        LogicalPlan::Sort { input, exprs, asc } => {
            let exprs = if EmbeddedDatabase::subquery_has_relation_named(&input, from) {
                exprs
            } else {
                exprs.into_iter().map(|e| requalify_expr(e, from, to)).collect()
            };
            LogicalPlan::Sort {
                input: Box::new(requalify_subquery(*input, from, to)),
                exprs,
                asc,
            }
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
            limit_param,
            offset_param,
        } => LogicalPlan::Limit {
            input: Box::new(requalify_subquery(*input, from, to)),
            limit,
            offset,
            limit_param,
            offset_param,
        },
        LogicalPlan::LockRows {
            input,
            tables,
            mode,
            wait_policy,
        } => LogicalPlan::LockRows {
            input: Box::new(requalify_subquery(*input, from, to)),
            tables,
            mode,
            wait_policy,
        },
        LogicalPlan::ViewAsOwner { input, view, owner } => LogicalPlan::ViewAsOwner {
            input: Box::new(requalify_subquery(*input, from, to)),
            view,
            owner,
        },
        LogicalPlan::Explain { input, options } => LogicalPlan::Explain {
            input: Box::new(requalify_subquery(*input, from, to)),
            options,
        },
        LogicalPlan::TableFunction {
            function_name,
            args,
            alias,
            column_alias,
        } => LogicalPlan::TableFunction {
            function_name,
            args: args.into_iter().map(|e| requalify_expr(e, from, to)).collect(),
            alias,
            column_alias,
        },
        other @ (LogicalPlan::Scan { .. }
        | LogicalPlan::DualScan
        | LogicalPlan::Insert { .. }
        | LogicalPlan::InsertSelect { .. }
        | LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::DropMulti { .. }
        | LogicalPlan::Truncate { .. }
        | LogicalPlan::Update { .. }
        | LogicalPlan::Delete { .. }
        | LogicalPlan::CreateIndex { .. }
        | LogicalPlan::CreateSequence { .. }
        | LogicalPlan::AlterSequence(_)
        | LogicalPlan::DropSequence { .. }
        | LogicalPlan::CreateEnumType { .. }
        | LogicalPlan::DropEnumType { .. }
        | LogicalPlan::PgUtilityDdl(_)
        | LogicalPlan::CreateSchema { .. }
        | LogicalPlan::DropSchema { .. }
        | LogicalPlan::CreateExtension { .. }
        | LogicalPlan::CreateDatabase { .. }
        | LogicalPlan::DropDatabase { .. }
        | LogicalPlan::DropExtension { .. }
        | LogicalPlan::AlterColumnStorage { .. }
        | LogicalPlan::AlterTableAddColumn { .. }
        | LogicalPlan::AlterTableDropColumn { .. }
        | LogicalPlan::AlterTableRenameColumn { .. }
        | LogicalPlan::AlterTableAlterColumnNullability { .. }
        | LogicalPlan::AlterTableRename { .. }
        | LogicalPlan::AlterTableSetSchema { .. }
        | LogicalPlan::AlterTableAddForeignKey { .. }
        | LogicalPlan::AlterTableAlterConstraintEnforcement { .. }
        | LogicalPlan::AlterTableDropConstraint { .. }
        | LogicalPlan::AlterTableAddUnique { .. }
        | LogicalPlan::AlterTableAddPrimaryKey { .. }
        | LogicalPlan::AlterTableAddCheck { .. }
        | LogicalPlan::AlterTableAlterColumn { .. }
        | LogicalPlan::AlterTableMulti { .. }
        | LogicalPlan::CreateBranch { .. }
        | LogicalPlan::DropBranch { .. }
        | LogicalPlan::AlterBranch { .. }
        | LogicalPlan::ResetBranch { .. }
        | LogicalPlan::MergeBranch { .. }
        | LogicalPlan::UseBranch { .. }
        | LogicalPlan::ShowBranches
        | LogicalPlan::CreateMaterializedView { .. }
        | LogicalPlan::RefreshMaterializedView { .. }
        | LogicalPlan::DropMaterializedView { .. }
        | LogicalPlan::AlterMaterializedView { .. }
        | LogicalPlan::CreateView { .. }
        | LogicalPlan::DropView { .. }
        | LogicalPlan::SystemView { .. }
        | LogicalPlan::CreateTrigger { .. }
        | LogicalPlan::DropTrigger { .. }
        | LogicalPlan::StartTransaction
        | LogicalPlan::Commit
        | LogicalPlan::Rollback
        | LogicalPlan::Savepoint { .. }
        | LogicalPlan::ReleaseSavepoint { .. }
        | LogicalPlan::RollbackToSavepoint { .. }
        | LogicalPlan::Prepare { .. }
        | LogicalPlan::Execute { .. }
        | LogicalPlan::Deallocate { .. }
        | LogicalPlan::SetConstraints { .. }
        | LogicalPlan::CreateFunction { .. }
        | LogicalPlan::CreateProcedure { .. }
        | LogicalPlan::DropFunction { .. }
        | LogicalPlan::DropProcedure { .. }
        | LogicalPlan::Call { .. }
        | LogicalPlan::Noop
        | LogicalPlan::CreateTableAs { .. }
        | LogicalPlan::DropRole { .. }
        | LogicalPlan::CreateRole { .. }
        | LogicalPlan::AlterRole { .. }
        | LogicalPlan::GrantPrivileges { .. }
        | LogicalPlan::RevokePrivileges { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::DropTableCascade { .. }
        | LogicalPlan::Notification(_)
        | LogicalPlan::RowSecurity(_)
        | LogicalPlan::AccessControl(_)
        | LogicalPlan::MergeInto { .. }
        | LogicalPlan::Do { .. }
        | LogicalPlan::TruncateTables { .. }
        | LogicalPlan::CopyFile { .. }) => other,
        #[cfg(feature = "ha-tier1")]
        other @ (LogicalPlan::Switchover { .. }
        | LogicalPlan::SwitchoverCheck { .. }
        | LogicalPlan::ClusterStatus
        | LogicalPlan::SetNodeAlias { .. }
        | LogicalPlan::ShowTopology) => other,
    }
}

/// Replace the qualifier `from` of column references by `to`, in every
/// expression of `plan` that refers to the statement's own table: a subquery
/// with a relation of its own named `from` keeps its references.
fn requalify(plan: LogicalPlan, from: &str, to: &str) -> LogicalPlan {
    if from == to {
        return plan;
    }
    match plan {
        LogicalPlan::Update {
            table_name,
            assignments,
            selection,
            returning,
            only,
        } => LogicalPlan::Update {
            table_name,
            assignments: assignments
                .into_iter()
                .map(|(col, expr)| (col, requalify_expr(expr, from, to)))
                .collect(),
            selection: selection.map(|e| requalify_expr(e, from, to)),
            returning: returning.map(|items| requalify_returning(items, from, to)),
            only,
        },
        LogicalPlan::Delete {
            table_name,
            selection,
            returning,
            only,
        } => LogicalPlan::Delete {
            table_name,
            selection: selection.map(|e| requalify_expr(e, from, to)),
            returning: returning.map(|items| requalify_returning(items, from, to)),
            only,
        },
        LogicalPlan::Insert {
            table_name,
            columns,
            values,
            returning,
            on_conflict,
        } => LogicalPlan::Insert {
            table_name,
            columns,
            values: values
                .into_iter()
                .map(|row| row.into_iter().map(|e| requalify_expr(e, from, to)).collect())
                .collect(),
            returning: returning.map(|items| requalify_returning(items, from, to)),
            on_conflict: on_conflict.map(|oc| requalify_on_conflict(oc, from, to)),
        },
        LogicalPlan::InsertSelect {
            table_name,
            columns,
            source,
            returning,
            on_conflict,
        } => LogicalPlan::InsertSelect {
            table_name,
            columns,
            source: Box::new(requalify_subquery(*source, from, to)),
            returning: returning.map(|items| requalify_returning(items, from, to)),
            on_conflict: on_conflict.map(|oc| requalify_on_conflict(oc, from, to)),
        },
        other => requalify_subquery(other, from, to),
    }
}

/// What follows the partition's name in `ALTER TABLE … ATTACH | DETACH
/// PARTITION name …`.
fn text_after_partition_name(statement: &str) -> &str {
    let lower = statement.to_ascii_lowercase();
    let Some(verb) = lower.find("attach").or_else(|| lower.find("detach")) else {
        return "";
    };
    let Some(keyword) = lower.get(verb..).and_then(|rest| rest.find("partition")) else {
        return "";
    };
    let after = statement.get(verb + keyword + "partition".len()..).unwrap_or_default();
    let after = after.trim_start();
    // The name: one word, a quoted span kept whole.
    let mut quoted = false;
    let mut end = after.len();
    for (index, ch) in after.char_indices() {
        if ch == '"' {
            quoted = !quoted;
        } else if ch.is_whitespace() && !quoted {
            end = index;
            break;
        }
    }
    after.get(end..).unwrap_or_default().trim().trim_end_matches(';').trim()
}

fn expr_mentions_default(expr: &LogicalExpr) -> bool {
    format!("{expr:?}").contains("DefaultValue")
}

/// At open: name the tables an operator has to look at. Reads only.
pub fn warn_at_open(storage: &storage::StorageEngine) {
    if let Ok(tables) = catalog::schema_only_parents(storage) {
        if !tables.is_empty() {
            tracing::warn!(
                "tables with partitions declared by an older, schema-only release: {}. They are ordinary tables \
                     holding their own rows; nothing is routed to or read from their partitions. To partition one: \
                     ALTER TABLE t PARTITION BY …, ALTER TABLE t ATTACH PARTITION p FOR VALUES … for each \
                     partition, then ALTER TABLE t REDISTRIBUTE",
                tables.join(", ")
            );
        }
    }
    if let Ok(tables) = catalog::tables_with_unrouted_rows(storage) {
        if !tables.is_empty() {
            tracing::warn!(
                "partitioned tables that still hold rows of their own: {}. Reads include them; ALTER TABLE t \
                     REDISTRIBUTE moves them into partitions",
                tables.join(", ")
            );
        }
    }
}

impl EmbeddedDatabase {
    /// Is `table` a partitioned table or a partition of one? Two cached lookups.
    pub(crate) fn partition_involved(&self, table: &str) -> bool {
        catalog::partitioned_table(&self.storage, table)
            .map(|t| t.is_some())
            .unwrap_or(true)
            || catalog::parent_of(&self.storage, table)
                .map(|p| p.is_some())
                .unwrap_or(true)
    }

    /// Is `table` a partitioned table? Its own storage holds no rows, so a
    /// read path that looks only there must step aside.
    pub(crate) fn partition_is_parent(&self, table: &str) -> bool {
        catalog::partitioned_table(&self.storage, table)
            .map(|t| t.is_some())
            .unwrap_or(true)
    }

    /// The partitioned table at the top of `table`'s hierarchy, else `table`
    /// itself.
    fn partition_root(&self, table: &str) -> String {
        let mut current = table.to_string();
        for _ in 0..64 {
            match catalog::parent_of(&self.storage, &current) {
                Ok(Some(parent)) => current = parent,
                _ => break,
            }
        }
        current
    }

    fn partition_planner_name(&self, raw: &str) -> String {
        let meta = self.storage.catalog();
        sql::Planner::with_catalog(&meta)
            .with_current_schema(self.current_schema())
            .with_search_path(self.current_search_path())
            .resolve_partition_name(raw)
    }

    fn partition_notice(&self, severity: &str, message: String) {
        if let Some(state) = crate::session_scoped_state_tls() {
            state.push_notice(SessionNotice {
                severity: severity.to_string(),
                code: if severity == "WARNING" { "01000" } else { "00000" }.to_string(),
                message,
            });
        }
    }

    /// Every row of `table`'s own storage, as the running statement sees it.
    fn partition_table_rows(&self, table: &str, txn: Option<&storage::Transaction>) -> Result<(Vec<Tuple>, Schema)> {
        let schema = self.storage.catalog().get_table_schema(table)?;
        let plan = LogicalPlan::Scan {
            table_name: table.to_string(),
            alias: None,
            schema: Arc::new(schema.clone()),
            projection: None,
            as_of: None,
        };
        let mut executor = sql::Executor::with_storage(&self.storage);
        if let Some(t) = txn {
            executor = executor.with_transaction(t);
        }
        Ok((executor.execute(&plan)?, schema))
    }

    /// The key of `row` (a row of a table with `schema`) for partitioned table `table`.
    fn partition_key_of_row(table: &PartitionedTable, schema: &Schema, row: &Tuple) -> Result<Vec<KeyDatum>> {
        let mut key = Vec::with_capacity(table.key.columns.len());
        for (column, data_type) in table.key.columns.iter().zip(table.key_types.iter()) {
            let index = schema
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(column))
                .ok_or_else(|| Error::query_execution(format!("column \"{column}\" does not exist")))?;
            let value = row.values.get(index).unwrap_or(&Value::Null);
            key.push(KeyDatum::from_value(value, data_type)?);
        }
        Ok(key)
    }

    /// Every table that holds rows of `name`: `name` itself when it is not
    /// partitioned, else the leaves below it.
    fn partition_row_holders(&self, name: &str) -> Result<Vec<String>> {
        let mut holders = catalog::leaves(&self.storage, name)?;
        if let Some(table) = catalog::partitioned_table(&self.storage, name)? {
            if table.unrouted_rows {
                holders.push(table.name.clone());
            }
        }
        Ok(holders)
    }

    /// Refuse when the DEFAULT partition of `table` holds a row that the new
    /// bound claims.
    fn partition_default_has_no_row_for(&self, table: &PartitionedTable, bound: &PartitionBound) -> Result<()> {
        if bound.is_default() {
            return Ok(());
        }
        let Some(default) = table.partitions.iter().find(|p| p.bound.is_default()) else {
            return Ok(());
        };
        for holder in self.partition_row_holders(&default.name)? {
            let (rows, schema) = self.partition_table_rows(&holder, None)?;
            for row in &rows {
                let key = Self::partition_key_of_row(table, &schema, row)?;
                if bound.contains(&key) {
                    return Err(Error::constraint_violation(format!(
                        "updated partition constraint for default partition \"{}\" {}",
                        display_name(&default.name),
                        partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                    )));
                }
            }
        }
        Ok(())
    }

    fn partition_refuse_unique_without_key(
        key_columns: &[String],
        unique_columns: &[String],
        what: &str,
    ) -> Result<()> {
        let missing = key_columns
            .iter()
            .find(|k| !unique_columns.iter().any(|u| u.eq_ignore_ascii_case(k)));
        match missing {
            Some(column) => Err(partition::unsupported(format!(
                "{what} constraint on a partitioned table must include all partitioning columns (column \"{column}\" \
                 is part of the partition key and missing from the constraint)"
            ))),
            None => Ok(()),
        }
    }

    /// What a `CREATE TABLE` statement means for the partition catalog.
    /// `None` for a statement that neither creates a partitioned table nor a
    /// partition. Everything the statement can be refused for is refused
    /// here, before anything is staged.
    pub(crate) fn partition_prepare_create(
        &self,
        plan: &LogicalPlan,
        original_sql: Option<&str>,
    ) -> Result<Option<PartitionCreate<'_>>> {
        let LogicalPlan::CreateTable {
            name,
            columns,
            if_not_exists,
            constraints,
        } = plan
        else {
            return Ok(None);
        };
        for constraint in constraints {
            if let TableConstraint::ForeignKey { references_table, .. } = constraint {
                if references_table != name && catalog::partitioned_table(&self.storage, references_table)?.is_some() {
                    return Err(partition::unsupported(format!(
                        "a foreign key that references partitioned table \"{}\"",
                        display_name(references_table)
                    )));
                }
            }
        }
        let Some(sql_text) = original_sql else {
            return Ok(None);
        };
        let spec = sql::Parser::extract_partition_of(sql_text);
        let by_clause = extract_partition_by(sql_text).transpose()?;
        if spec.is_none() && by_clause.is_none() {
            return Ok(None);
        }
        let meta = self.storage.catalog();
        if *if_not_exists && meta.table_exists(name).unwrap_or(false) {
            return Ok(None);
        }
        if self.storage.is_branch_active() {
            return Err(partition::unsupported(
                "creating a partitioned table or a partition on a branch",
            ));
        }
        let mut new_columns = columns.clone();
        let mut new_constraints = constraints.clone();
        let mut parent_lock = None;
        let partition_of = if let Some(spec) = &spec {
            let parent = self.partition_planner_name(&spec.parent);
            if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
                gate.require_relation_owner(&parent)?;
            }
            // The bound is checked against the partitions the parent has while
            // no other statement can add one.
            parent_lock = Some(self.partition_lock(&[parent.as_str()], "CREATE TABLE … PARTITION OF")?);
            let Some(table) = catalog::partitioned_table(&self.storage, &parent)? else {
                return Err(partition::wrong_object(format!(
                    "\"{}\" is not partitioned. A table that was given partitions by an older release has no \
                     partition key: declare it with ALTER TABLE {} PARTITION BY …, then attach the partitions",
                    display_name(&parent),
                    display_name(&parent)
                )));
            };
            let bound = parse_bound(&spec.bound, &table.key, &table.key_types)?;
            validate_new_bound(
                display_name(name),
                &bound,
                table.partitions.iter().map(|p| (display_name(&p.name), &p.bound)),
            )?;
            self.partition_default_has_no_row_for(&table, &bound)?;
            // The names the partition's copies of the parent's indexes need.
            for (index, _) in self.partition_indexes_to_inherit(&parent, name)? {
                if meta.get_index_definition(&index)?.is_some() {
                    return Err(Error::query_execution(format!(
                        "relation \"{index}\" already exists: partition \"{}\" needs that name for its copy of an index \
                         of \"{}\"",
                        display_name(name),
                        display_name(&parent)
                    )));
                }
            }

            // The partition takes the parent's keys, defaults and checks.
            let parent_schema = meta.get_table_schema(&parent)?;
            let parent_constraints = meta.load_table_constraints(&parent)?;
            let parent_keys = table_keys(&parent_schema, &parent_constraints);
            let in_key = |column: &str, primary: bool, single: bool| {
                parent_keys.iter().any(|(columns, is_primary)| {
                    *is_primary == primary
                        && (!single || columns.len() == 1)
                        && columns.iter().any(|c| c.eq_ignore_ascii_case(column))
                })
            };
            for column in new_columns.iter_mut() {
                let Some(source) = parent_schema.columns.iter().find(|c| c.name == column.name) else {
                    continue;
                };
                // As a CREATE TABLE that declares the same keys marks them:
                // every primary key column, and a column that is a key alone.
                column.primary_key = in_key(&column.name, true, false);
                column.unique = !column.primary_key && in_key(&column.name, false, true);
                if column.default.is_none() {
                    if let Some(json) = &source.default_expr {
                        column.default = Some(serde_json::from_str::<LogicalExpr>(json).map_err(|e| {
                            Error::query_execution(format!(
                                "default of column \"{}\" of \"{}\" cannot be copied to the partition: {e}",
                                source.name,
                                display_name(&parent)
                            ))
                        })?);
                    }
                }
            }
            for (columns, primary) in &parent_keys {
                if columns.len() == 1 {
                    // Declared on the column above.
                    continue;
                }
                let constraint_name = format!(
                    "{}_{}_{}",
                    display_name(name),
                    columns.join("_"),
                    if *primary { "pkey" } else { "key" }
                );
                new_constraints.push(if *primary {
                    TableConstraint::PrimaryKey {
                        name: Some(constraint_name),
                        columns: columns.clone(),
                    }
                } else {
                    TableConstraint::Unique {
                        name: Some(constraint_name),
                        columns: columns.clone(),
                    }
                });
            }
            for check in &parent_constraints.check_constraints {
                if partition::is_internal_constraint(&check.name) {
                    continue;
                }
                let expression = serde_json::from_str::<LogicalExpr>(&check.expression).map_err(|_| {
                    partition::unsupported(format!(
                        "copying CHECK constraint \"{}\" of \"{}\" to a new partition",
                        check.name,
                        display_name(&parent)
                    ))
                })?;
                new_constraints.push(TableConstraint::Check {
                    name: Some(check.name.clone()),
                    expression,
                });
            }
            let key_columns = catalog::ancestor_key_columns(&self.storage, &parent, &table.key)?;
            new_constraints.push(TableConstraint::Check {
                name: Some(BOUND_CONSTRAINT_NAME.to_string()),
                expression: partition::bound_check_expr(name, &key_columns),
            });
            Some((parent, bound.to_sql()))
        } else {
            None
        };

        let key_record = if let Some(clause) = by_clause {
            if clause.mysql_style {
                return Err(partition::unsupported(
                    "a partition list inside CREATE TABLE (PARTITION p VALUES LESS THAN …, PARTITIONS n). Create the \
                     table with PARTITION BY alone, then each partition with CREATE TABLE … PARTITION OF … FOR VALUES …",
                ));
            }
            let mut key_columns = Vec::with_capacity(clause.columns.len());
            for wanted in &clause.columns {
                let column = new_columns
                    .iter()
                    .find(|c| c.name == *wanted)
                    .or_else(|| new_columns.iter().find(|c| c.name.eq_ignore_ascii_case(wanted)))
                    .ok_or_else(|| {
                        Error::query_execution(format!("column \"{wanted}\" named in partition key does not exist"))
                    })?;
                if !partition::key_type_supported(&column.data_type) {
                    return Err(partition::unsupported(format!(
                        "a partition key column of type {} (column \"{}\")",
                        column.data_type, column.name
                    )));
                }
                if key_columns.contains(&column.name) {
                    return Err(Error::query_execution(format!(
                        "column \"{}\" appears more than once in partition key",
                        column.name
                    )));
                }
                key_columns.push(column.name.clone());
            }
            // The columns marked as the primary key are one key together.
            let primary: Vec<String> = new_columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
            if !primary.is_empty() {
                Self::partition_refuse_unique_without_key(&key_columns, &primary, "PRIMARY KEY")?;
            }
            for column in &new_columns {
                if column.unique && !column.primary_key {
                    Self::partition_refuse_unique_without_key(
                        &key_columns,
                        std::slice::from_ref(&column.name),
                        "UNIQUE",
                    )?;
                }
            }
            for constraint in &new_constraints {
                match constraint {
                    TableConstraint::PrimaryKey { columns, .. } => {
                        Self::partition_refuse_unique_without_key(&key_columns, columns, "PRIMARY KEY")?;
                    }
                    TableConstraint::Unique { columns, .. } => {
                        Self::partition_refuse_unique_without_key(&key_columns, columns, "UNIQUE")?;
                    }
                    TableConstraint::ForeignKey { .. } => {
                        return Err(partition::unsupported("a foreign key declared on a partitioned table"));
                    }
                    TableConstraint::Check { .. } => {}
                }
            }
            new_constraints.push(TableConstraint::Check {
                name: Some(PARENT_CONSTRAINT_NAME.to_string()),
                expression: LogicalExpr::Literal(Value::Boolean(true)),
            });
            Some(PartitionKeyRecord {
                key: PartitionKey {
                    strategy: clause.strategy,
                    columns: key_columns,
                },
                unrouted_rows: false,
            })
        } else {
            None
        };

        Ok(Some(PartitionCreate {
            plan: LogicalPlan::CreateTable {
                name: name.clone(),
                columns: new_columns,
                if_not_exists: *if_not_exists,
                constraints: new_constraints,
            },
            key: key_record,
            partition_of,
            _parent_lock: parent_lock,
        }))
    }

    /// The catalog locks of `tables`, for a statement that changes the
    /// partitions of one of them: taken before it reads the partitions it
    /// checks against, held until the value drops.
    fn partition_lock(&self, tables: &[&str], statement: &str) -> Result<ParentLock<'_>> {
        let scope = self.storage.table_locks().statement_scope();
        let guard = self.storage.main_catalog_write(tables, statement)?;
        Ok(ParentLock {
            _guard: guard,
            _scope: scope,
        })
    }

    /// Stage the partition records of a `CREATE TABLE` into its DDL batch.
    pub(crate) fn partition_stage_create(
        &self,
        create: &PartitionCreate<'_>,
        name: &str,
        ddl: &mut storage::DdlBatch<'_>,
    ) -> Result<()> {
        if let Some(record) = &create.key {
            catalog::stage_key_record(name, record, ddl)?;
        }
        if let Some((parent, bound_sql)) = &create.partition_of {
            catalog::stage_partition(parent, name, bound_sql, ddl)?;
        }
        Ok(())
    }

    fn partition_after_ddl(&self) {
        catalog::forget(&self.storage);
        self.invalidate_plan_cache();
        self.invalidate_result_cache();
    }

    /// `ALTER TABLE parent ATTACH PARTITION child { FOR VALUES … | DEFAULT }`.
    pub(crate) fn partition_attach(&self, parent: &str, child: &str, statement: &str) -> Result<u64> {
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(parent)?;
            gate.require_relation_owner(child)?;
        }
        let bound_text = text_after_partition_name(statement);
        let meta = self.storage.catalog();
        if self.storage.is_branch_active() {
            return Err(partition::unsupported("ATTACH PARTITION on a branch"));
        }
        // Both tables are locked before the partitions and rows are checked, so
        // no other statement adds a partition or a row in between.
        let _lock = self.partition_lock(&[parent, child], "ALTER TABLE … ATTACH PARTITION")?;
        let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
            return Err(partition::wrong_object(format!(
                "\"{}\" is not partitioned. Declare its partition key first: ALTER TABLE {} PARTITION BY …",
                display_name(parent),
                display_name(parent)
            )));
        };
        if catalog::parent_of(&self.storage, child)?.is_some() {
            return Err(partition::wrong_object(format!(
                "\"{}\" is already a partition",
                display_name(child)
            )));
        }
        if crate::storage::shard_catalog::key_record(&self.storage, child)?.is_some() {
            return Err(Error::sql_state(
                "42809",
                format!(
                    "cannot attach \"{}\" because it declares its own SHARD KEY; drop its SHARD KEY first",
                    display_name(child)
                ),
            ));
        }
        if let Some(root_sk) = crate::storage::shard_catalog::shard_key_info(&self.storage, parent)? {
            crate::shard::ddl::check_no_active_move_for_ddl(&self.storage, "ATTACH PARTITION on a sharded table")?;
            crate::shard::ddl::validate_existing_rows_served(&self.storage, child, &root_sk.columns)?;
        }
        // A table cannot become a partition of itself, at any distance.
        let mut above = parent.to_string();
        for _ in 0..64 {
            if above == child {
                return Err(partition::wrong_object(format!(
                    "\"{}\" cannot become a partition of \"{}\": that would make it a partition of itself",
                    display_name(child),
                    display_name(parent)
                )));
            }
            match catalog::parent_of(&self.storage, &above)? {
                Some(next) => above = next,
                None => break,
            }
        }
        let parent_schema = meta.get_table_schema(parent)?;
        let child_schema = meta.get_table_schema(child)?;
        let same_shape = parent_schema.columns.len() == child_schema.columns.len()
            && parent_schema
                .columns
                .iter()
                .zip(child_schema.columns.iter())
                .all(|(p, c)| p.name == c.name && p.data_type == c.data_type);
        if !same_shape {
            return Err(partition::unsupported(format!(
                "attaching \"{}\": its columns must have the names, types and order of the columns of \"{}\"",
                display_name(child),
                display_name(parent)
            )));
        }
        let mut constraints = meta.load_table_constraints(child)?;
        if !constraints.foreign_keys.is_empty() {
            return Err(partition::unsupported(format!(
                "attaching \"{}\", which has foreign keys",
                display_name(child)
            )));
        }
        let parent_constraints = meta.load_table_constraints(parent)?;
        let child_keys = table_keys(&child_schema, &constraints);
        for (columns, primary) in table_keys(&parent_schema, &parent_constraints) {
            if !child_keys.iter().any(|(known, _)| same_columns(known, &columns)) {
                return Err(partition::unsupported(format!(
                    "attaching \"{}\": it needs a {} constraint on ({}) like the one of \"{}\"",
                    display_name(child),
                    if primary { "PRIMARY KEY" } else { "UNIQUE" },
                    columns.join(", "),
                    display_name(parent)
                )));
            }
        }
        let bound = parse_bound(bound_text, &table.key, &table.key_types)?;
        validate_new_bound(
            display_name(child),
            &bound,
            table.partitions.iter().map(|p| (display_name(&p.name), &p.bound)),
        )?;
        // The rows the table already holds (in its partitions, when it is
        // itself partitioned) must fit the bound.
        let others: Vec<&PartitionBound> = table.partitions.iter().map(|p| &p.bound).collect();
        for holder in self.partition_row_holders(child)? {
            let (rows, schema) = self.partition_table_rows(&holder, None)?;
            for row in &rows {
                let key = Self::partition_key_of_row(&table, &schema, row)?;
                let fits = if bound.is_default() {
                    !others.iter().any(|b| b.contains(&key))
                } else {
                    bound.contains(&key)
                };
                if !fits {
                    return Err(Error::constraint_violation(format!(
                        "partition constraint of relation \"{}\" {}",
                        display_name(child),
                        partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                    )));
                }
            }
        }
        self.partition_default_has_no_row_for(&table, &bound)?;
        // The parent's indexes, before the table becomes a partition: a unique
        // index its rows break refuses the statement here.
        self.partition_inherit_indexes(parent, child, None)?;

        let key_columns = catalog::ancestor_key_columns(&self.storage, parent, &table.key)?;
        constraints
            .check_constraints
            .retain(|c| c.name != BOUND_CONSTRAINT_NAME);
        constraints.add_check(sql::CheckConstraint::new(
            BOUND_CONSTRAINT_NAME.to_string(),
            child.to_string(),
            serde_json::to_string(&partition::bound_check_expr(child, &key_columns)).unwrap_or_default(),
        ));
        // The partitions below the attached table, at every level: their bound
        // constraints now also have to see the key columns of the tables above it.
        let mut below: Vec<(String, sql::TableConstraints)> = Vec::new();
        let mut frontier = vec![child.to_string()];
        while let Some(name) = frontier.pop() {
            let Some(level) = catalog::partitioned_table(&self.storage, &name)? else {
                continue;
            };
            let mut columns = catalog::ancestor_key_columns(&self.storage, &name, &level.key)?;
            for column in &key_columns {
                if !columns.iter().any(|c| c.eq_ignore_ascii_case(column)) {
                    columns.push(column.clone());
                }
            }
            for partition in &level.partitions {
                let mut theirs = meta.load_table_constraints(&partition.name)?;
                theirs.check_constraints.retain(|c| c.name != BOUND_CONSTRAINT_NAME);
                theirs.add_check(sql::CheckConstraint::new(
                    BOUND_CONSTRAINT_NAME.to_string(),
                    partition.name.clone(),
                    serde_json::to_string(&partition::bound_check_expr(&partition.name, &columns)).unwrap_or_default(),
                ));
                below.push((partition.name.clone(), theirs));
                frontier.push(partition.name.clone());
            }
        }
        let mut ddl = storage::DdlBatch::new(&self.storage);
        // Every table whose records this statement writes, locked together: a
        // constraint record is only written under its table's lock.
        let scope = self.storage.table_locks().statement_scope();
        ddl.hold_until_published(scope);
        let mut written: Vec<&str> = vec![parent, child];
        written.extend(below.iter().map(|(name, _)| name.as_str()));
        let guard = self
            .storage
            .main_catalog_write(&written, "ALTER TABLE … ATTACH PARTITION")?;
        ddl.hold_until_published(guard);
        catalog::stage_partition(parent, child, &bound.to_sql(), &mut ddl)?;
        meta.stage_table_constraints(child, &constraints, &mut ddl)?;
        for (name, theirs) in &below {
            meta.stage_table_constraints(name, theirs, &mut ddl)?;
        }
        ddl.commit()?.wait_replicated();
        self.partition_after_ddl();
        Ok(0)
    }

    /// `ALTER TABLE parent DETACH PARTITION child`: the partition becomes an
    /// ordinary table again and keeps its rows.
    pub(crate) fn partition_detach(&self, parent: &str, child: &str, statement: &str) -> Result<u64> {
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(parent)?;
        }
        let tail = text_after_partition_name(statement);
        if tail.eq_ignore_ascii_case("CONCURRENTLY") || tail.eq_ignore_ascii_case("FINALIZE") {
            self.partition_notice(
                "NOTICE",
                format!(
                    "DETACH PARTITION … {} is run as a plain DETACH PARTITION",
                    tail.to_uppercase()
                ),
            );
        } else if !tail.is_empty() {
            return Err(Error::sql_parse(format!(
                "unexpected text after DETACH PARTITION: {tail}"
            )));
        }
        let meta = self.storage.catalog();
        if self.storage.is_branch_active() {
            return Err(partition::unsupported("DETACH PARTITION on a branch"));
        }
        let mut ddl = storage::DdlBatch::new(&self.storage);
        // The parent's list of partitions is read and written back under its lock.
        let scope = self.storage.table_locks().statement_scope();
        ddl.hold_until_published(scope);
        let guard = self
            .storage
            .main_catalog_write(&[parent, child], "ALTER TABLE … DETACH PARTITION")?;
        ddl.hold_until_published(guard);
        if !catalog::stage_detach(parent, child, &mut ddl)? {
            return Err(Error::query_execution(format!(
                "relation \"{}\" is not a partition of relation \"{}\"",
                display_name(child),
                display_name(parent)
            )));
        }
        let mut constraints = meta.load_table_constraints(child)?;
        let before = constraints.check_constraints.len();
        constraints
            .check_constraints
            .retain(|c| c.name != BOUND_CONSTRAINT_NAME);
        if constraints.check_constraints.len() != before {
            meta.stage_table_constraints(child, &constraints, &mut ddl)?;
        }
        ddl.commit()?.wait_replicated();
        self.partition_after_ddl();
        Ok(0)
    }

    /// `ALTER TABLE t PARTITION BY …` and `ALTER TABLE t REDISTRIBUTE`: `None`
    /// for any other statement.
    pub(crate) fn partition_alter_statement(&self, sql_text: &str) -> Result<Option<u64>> {
        let trimmed = sql_text.trim().trim_end_matches(';').trim_end();
        if !crate::starts_with_icase(trimmed, "ALTER TABLE") {
            return Ok(None);
        }
        let mut words = trimmed.split_whitespace().skip(2).peekable();
        if words.peek().is_some_and(|w| w.eq_ignore_ascii_case("IF")) {
            words.next();
            words.next();
        }
        if words.peek().is_some_and(|w| w.eq_ignore_ascii_case("ONLY")) {
            words.next();
        }
        let (Some(raw_name), Some(verb)) = (words.next(), words.next()) else {
            return Ok(None);
        };
        let redistribute = verb.eq_ignore_ascii_case("REDISTRIBUTE") && words.peek().is_none();
        let partition_by =
            verb.eq_ignore_ascii_case("PARTITION") && words.peek().is_some_and(|w| w.eq_ignore_ascii_case("BY"));
        if !redistribute && !partition_by {
            return Ok(None);
        }
        let name = self.partition_planner_name(raw_name);
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(&name)?;
        }
        let meta = self.storage.catalog();
        if !meta.table_exists(&name)? {
            return Err(Error::query_execution(format!(
                "relation \"{}\" does not exist",
                raw_name.trim_matches('"')
            )));
        }
        if self.storage.is_branch_active() {
            return Err(partition::unsupported(
                "changing the partitioning of a table on a branch",
            ));
        }
        if redistribute {
            return self.partition_redistribute(&name).map(Some);
        }

        // ALTER TABLE t PARTITION BY …
        if catalog::partitioned_table(&self.storage, &name)?.is_some() {
            return Err(partition::wrong_object(format!(
                "\"{}\" is already partitioned",
                display_name(&name)
            )));
        }
        if catalog::parent_of(&self.storage, &name)?.is_some() {
            return Err(partition::unsupported(format!(
                "partitioning \"{}\", which is a partition",
                display_name(&name)
            )));
        }
        let Some(clause) = extract_partition_by(trimmed).transpose()? else {
            return Ok(None);
        };
        if clause.mysql_style {
            return Err(partition::unsupported(
                "a partition list inside ALTER TABLE … PARTITION BY. Declare the key alone, then attach or create \
                 each partition",
            ));
        }
        let schema = meta.get_table_schema(&name)?;
        let mut key_columns = Vec::with_capacity(clause.columns.len());
        for wanted in &clause.columns {
            let column = schema
                .columns
                .iter()
                .find(|c| c.name == *wanted)
                .or_else(|| schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case(wanted)))
                .ok_or_else(|| {
                    Error::query_execution(format!("column \"{wanted}\" named in partition key does not exist"))
                })?;
            if !partition::key_type_supported(&column.data_type) {
                return Err(partition::unsupported(format!(
                    "a partition key column of type {} (column \"{}\")",
                    column.data_type, column.name
                )));
            }
            key_columns.push(column.name.clone());
        }
        let mut constraints = meta.load_table_constraints(&name)?;
        for (columns, primary) in table_keys(&schema, &constraints) {
            Self::partition_refuse_unique_without_key(
                &key_columns,
                &columns,
                if primary { "PRIMARY KEY" } else { "UNIQUE" },
            )?;
        }
        for (_, definition) in meta.list_index_definitions()? {
            if definition.table_name != name {
                continue;
            }
            if let Some(columns) = unique_index_key(&definition.options, &definition.column_name) {
                Self::partition_refuse_unique_without_key(&key_columns, &columns, "UNIQUE")?;
            }
        }
        if !constraints.foreign_keys.is_empty() {
            return Err(partition::unsupported(format!(
                "partitioning \"{}\", which has foreign keys",
                display_name(&name)
            )));
        }
        for other in meta.list_tables()? {
            if other == name {
                continue;
            }
            if meta
                .load_table_constraints(&other)?
                .foreign_keys
                .iter()
                .any(|fk| fk.references_table == name)
            {
                return Err(partition::unsupported(format!(
                    "partitioning \"{}\", which a foreign key of \"{}\" references",
                    display_name(&name),
                    display_name(&other)
                )));
            }
        }
        if self.trigger_registry.has_triggers_for_table(&name) {
            return Err(partition::unsupported(format!(
                "partitioning \"{}\", which has triggers",
                display_name(&name)
            )));
        }
        constraints
            .check_constraints
            .retain(|c| c.name != PARENT_CONSTRAINT_NAME);
        constraints.add_check(sql::CheckConstraint::new(
            PARENT_CONSTRAINT_NAME.to_string(),
            name.clone(),
            serde_json::to_string(&LogicalExpr::Literal(Value::Boolean(true))).unwrap_or_default(),
        ));
        let record = PartitionKeyRecord {
            key: PartitionKey {
                strategy: clause.strategy,
                columns: key_columns,
            },
            // The rows the table holds stay in it until REDISTRIBUTE moves them.
            unrouted_rows: true,
        };
        let mut ddl = storage::DdlBatch::new(&self.storage);
        catalog::stage_key_record(&name, &record, &mut ddl)?;
        meta.stage_table_constraints(&name, &constraints, &mut ddl)?;
        ddl.commit()?.wait_replicated();
        self.partition_after_ddl();
        self.partition_notice(
            "NOTICE",
            format!(
                "table \"{}\" is now partitioned; the rows it holds stay readable through it and are moved into \
                 partitions by ALTER TABLE {} REDISTRIBUTE",
                display_name(&name),
                display_name(&name)
            ),
        );
        Ok(Some(0))
    }

    /// `ALTER TABLE t REDISTRIBUTE`: move the rows the table itself still
    /// holds into its partitions, all or none.
    fn partition_redistribute(&self, name: &str) -> Result<u64> {
        let Some(table) = catalog::partitioned_table(&self.storage, name)? else {
            return Err(partition::wrong_object(format!(
                "\"{}\" is not partitioned",
                display_name(name)
            )));
        };
        if !table.unrouted_rows {
            return Ok(0);
        }
        let plan = LogicalPlan::Delete {
            table_name: name.to_string(),
            selection: None,
            returning: None,
            only: false,
        };
        REDISTRIBUTE.with(|r| r.set(true));
        let moved = self.execute_plan_with_params_checked(&plan, &[], None, None, None);
        REDISTRIBUTE.with(|r| r.set(false));
        let (count, _) = moved?;
        let record = PartitionKeyRecord {
            key: table.key.clone(),
            unrouted_rows: false,
        };
        let mut ddl = storage::DdlBatch::new(&self.storage);
        catalog::stage_key_record(name, &record, &mut ddl)?;
        ddl.commit()?.wait_replicated();
        self.partition_after_ddl();
        Ok(count)
    }

    // -----------------------------------------------------------------
    // DML through a partitioned table
    // -----------------------------------------------------------------

    /// Does `expr` read a table of the hierarchy whose top is `root`?
    fn partition_expr_reads(&self, expr: &LogicalExpr, root: &str) -> bool {
        let mut names = Vec::new();
        table_names_in_expr(expr, &mut names);
        names.iter().any(|name| self.partition_root(name) == root)
    }

    /// The statement on a partitioned table runs once per partition, in one
    /// transaction, so a subquery left in it would be answered again for
    /// each partition, after the earlier partitions were written. Each
    /// subquery is answered here once instead, before anything is written,
    /// and stands in the statement as its value. `None`: `expr` stays as it
    /// is (no subquery, or a correlated one that reads no table of this
    /// hierarchy). A correlated subquery that reads one is refused (0A000):
    /// it cannot be answered once and would see the statement's own writes.
    fn partition_freeze_expr(
        &self,
        table: &PartitionedTable,
        schema: &Schema,
        expr: &LogicalExpr,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<LogicalExpr>> {
        if !has_subquery(expr) {
            return Ok(None);
        }
        let root = self.partition_root(&table.name);
        let refused = || {
            partition::unsupported(format!(
                "a subquery that reads partitioned table \"{}\" and refers to the row being changed, in a statement \
                 that changes that table",
                display_name(&root)
            ))
        };
        let correlated = Self::dml_predicate_is_correlated(expr, schema, &table.name)
            || Self::dml_predicate_is_correlated(expr, schema, display_name(&table.name));
        if correlated {
            if self.partition_expr_reads(expr, &root) {
                return Err(refused());
            }
            return Ok(None);
        }
        let filtered = if self.has_effective_tenant_context() {
            Some(self.apply_rls_to_expr(expr.clone())?)
        } else {
            None
        };
        let probe = Tuple::new(vec![Value::Null; schema.columns.len()]);
        let frozen = self.materialize_scalar_subqueries_for_row(
            filtered.as_ref().unwrap_or(expr),
            &probe,
            schema,
            &table.name,
            params,
            txn,
        )?;
        if has_subquery(&frozen) && self.partition_expr_reads(&frozen, &root) {
            return Err(refused());
        }
        Ok(Some(frozen))
    }

    /// `plan` (an UPDATE or DELETE on `table`) with its subqueries answered
    /// once ([`Self::partition_freeze_expr`]); `None` when nothing changes.
    fn partition_freeze_plan(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<LogicalPlan>> {
        let (assignments, selection, returning) = match plan {
            LogicalPlan::Update {
                assignments,
                selection,
                returning,
                ..
            } => (assignments.as_slice(), selection, returning),
            LogicalPlan::Delete {
                selection, returning, ..
            } => (&[][..], selection, returning),
            _ => return Ok(None),
        };
        let returned = returning.iter().flatten().filter_map(|item| match item {
            ReturningItem::Expression { expr, .. } => Some(expr),
            _ => None,
        });
        let mut all = assignments
            .iter()
            .map(|(_, expr)| expr)
            .chain(selection)
            .chain(returned);
        if !all.any(has_subquery) {
            return Ok(None);
        }
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let freeze = |expr: &LogicalExpr| -> Result<LogicalExpr> {
            Ok(self
                .partition_freeze_expr(table, &schema, expr, params, txn)?
                .unwrap_or_else(|| expr.clone()))
        };
        let selection = selection.as_ref().map(&freeze).transpose()?;
        let returning = returning
            .as_ref()
            .map(|items| {
                items
                    .iter()
                    .map(|item| match item {
                        ReturningItem::Expression { expr, alias } => Ok(ReturningItem::Expression {
                            expr: freeze(expr)?,
                            alias: alias.clone(),
                        }),
                        other => Ok(other.clone()),
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        Ok(Some(match plan {
            LogicalPlan::Update { table_name, only, .. } => LogicalPlan::Update {
                table_name: table_name.clone(),
                assignments: assignments
                    .iter()
                    .map(|(column, expr)| Ok((column.clone(), freeze(expr)?)))
                    .collect::<Result<Vec<_>>>()?,
                selection,
                returning,
                only: *only,
            },
            LogicalPlan::Delete { table_name, only, .. } => LogicalPlan::Delete {
                table_name: table_name.clone(),
                selection,
                returning,
                only: *only,
            },
            _ => return Ok(None),
        }))
    }

    /// The rows of an INSERT through `table`, with every subquery in them
    /// answered once, before the first partition is written.
    fn partition_freeze_rows(
        &self,
        table: &PartitionedTable,
        rows: &mut [Vec<LogicalExpr>],
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let empty = Schema { columns: vec![] };
        for cell in rows.iter_mut().flatten() {
            if !has_subquery(cell) {
                continue;
            }
            if let Some(frozen) = self.partition_freeze_expr(table, &empty, cell, params, txn)? {
                *cell = frozen;
            }
        }
        Ok(())
    }

    fn partition_run(
        &self,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        self.execute_plan_with_params_inner(plan, params, txn, None, None)
    }

    /// Run the statements of one partitioned statement; when one fails inside
    /// a transaction, what the earlier ones staged is taken back.
    fn partition_atomic<T>(&self, txn: Option<&storage::Transaction>, body: impl FnOnce() -> Result<T>) -> Result<T> {
        let Some(txn) = txn else {
            return body();
        };
        let snapshot = txn.savepoint_snapshot();
        let undo_len = self.art_undo_len_for(txn);
        match body() {
            Ok(out) => Ok(out),
            Err(e) => {
                txn.rollback_to_savepoint_with_index_undo(&snapshot, || {
                    self.rollback_art_undo_to(txn, undo_len);
                });
                txn.release_row_locks_after_savepoint(&snapshot);
                Err(e)
            }
        }
    }

    /// The text family's entry: a statement on a partitioned table runs
    /// through [`Self::partition_dml`] on the statement's transaction.
    #[inline(never)]
    pub(crate) fn partition_text_statement(
        &self,
        plan: &LogicalPlan,
        txn: &storage::Transaction,
        autocommit: bool,
    ) -> Result<Option<u64>> {
        if !matches!(
            plan,
            LogicalPlan::Insert { .. }
                | LogicalPlan::InsertSelect { .. }
                | LogicalPlan::Update { .. }
                | LogicalPlan::Delete { .. }
                | LogicalPlan::Truncate { .. }
        ) {
            return self
                .partition_dml(plan, &[], Some(txn))
                .map(|done| done.map(|(n, _)| n));
        }
        let Some(target) = plan_table_name(plan) else {
            return Ok(None);
        };
        if OwnStorage::is(&target) || catalog::partitioned_table(&self.storage, &target)?.is_none() {
            return Ok(None);
        }
        if autocommit && !matches!(plan, LogicalPlan::Truncate { .. }) {
            // The statements on the partitions stage their rows; the commit logs
            // them. (TRUNCATE logs its own entry with the commit.)
            txn.log_staged_writes_at_commit(self.storage.logical_wal_per_statement());
        }
        self.partition_dml(plan, &[], Some(txn))
            .map(|done| done.map(|(n, _)| n))
    }

    /// A statement whose target is a partitioned table, run as statements on
    /// its partitions. `None`: not such a statement, the caller runs it.
    #[inline(never)]
    pub(crate) fn partition_dml(
        &self,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<(u64, Vec<Tuple>)>> {
        match plan {
            LogicalPlan::Insert { table_name, .. }
            | LogicalPlan::InsertSelect { table_name, .. }
            | LogicalPlan::Update { table_name, .. }
            | LogicalPlan::Delete { table_name, .. }
            | LogicalPlan::Truncate { table_name } => {
                if OwnStorage::is(table_name) {
                    return Ok(None);
                }
                let Some(table) = catalog::partitioned_table(&self.storage, table_name)? else {
                    return Ok(None);
                };
                if txn.is_none() && !self.global_txn_visible() {
                    // More than one table is written: the statement needs a
                    // transaction of its own.
                    return self
                        .execute_plan_with_params_in_implicit_transaction(plan, params, None, None)
                        .map(Some);
                }
                let can_read_global_txn =
                    self.global_txn_visible() && !crate::GLOBAL_TXN_LOCK_HELD.with(std::cell::Cell::get);
                let mut _txn_guard = None;
                let active_txn: Option<&storage::Transaction> = match txn {
                    Some(t) => Some(t),
                    None if can_read_global_txn => {
                        _txn_guard = self.lock_owned_global_txn();
                        _txn_guard.as_ref().and_then(|g| g.as_ref())
                    }
                    None => None,
                };
                let _global_held = active_txn
                    .filter(|_| txn.is_none())
                    .map(|_| crate::GlobalTxnLockMarker::set());
                let operation = match plan {
                    LogicalPlan::Insert { .. } | LogicalPlan::InsertSelect { .. } => "INSERT",
                    LogicalPlan::Update { .. } => "UPDATE",
                    _ => "DELETE",
                };
                if self.tenant_manager.should_apply_rls(table_name, operation) {
                    return Err(partition::unsupported(format!(
                        "{operation} through partitioned table \"{}\" while a row-level security policy applies to it",
                        display_name(table_name)
                    )));
                }
                if REDISTRIBUTE.with(|r| r.replace(false)) {
                    return self.partition_move_own_rows(&table, params, active_txn).map(Some);
                }
                if matches!(
                    plan,
                    LogicalPlan::Update { only: true, .. } | LogicalPlan::Delete { only: true, .. }
                ) {
                    return Err(partition::unsupported(format!(
                        "{operation} ONLY on partitioned table \"{}\"",
                        display_name(table_name)
                    )));
                }
                match plan {
                    LogicalPlan::Insert {
                        columns,
                        values,
                        returning,
                        on_conflict,
                        ..
                    } => self
                        .partition_insert(&table, columns.as_deref(), values, returning, on_conflict, params, active_txn)
                        .map(Some),
                    LogicalPlan::InsertSelect {
                        columns,
                        source,
                        returning,
                        on_conflict,
                        ..
                    } => {
                        let filtered = if self.has_effective_tenant_context() {
                            Some(self.apply_rls_to_plan((**source).clone())?)
                        } else {
                            None
                        };
                        let source_plan: &LogicalPlan = filtered.as_ref().unwrap_or(source);
                        let mut executor = sql::Executor::with_storage(&self.storage)
                            .with_timeout(self.effective_statement_timeout_ms())
                            .with_parameters(params.to_vec());
                        if let Some(t) = active_txn {
                            executor = executor.with_transaction(t);
                        }
                        let values: Vec<Vec<LogicalExpr>> = executor
                            .execute(source_plan)?
                            .into_iter()
                            .map(|row| row.values.into_iter().map(LogicalExpr::Literal).collect())
                            .collect();
                        self.partition_insert(
                            &table,
                            columns.as_deref(),
                            &values,
                            returning,
                            on_conflict,
                            params,
                            active_txn,
                        )
                        .map(Some)
                    }
                    LogicalPlan::Update { .. } | LogicalPlan::Delete { .. } => {
                        self.partition_update_or_delete(&table, plan, params, active_txn).map(Some)
                    }
                    _ => self.partition_each_source(&table, plan, None, params, active_txn).map(Some),
                }
            }
            LogicalPlan::CreateIndex { table_name, .. } => {
                // The copy a partition already has of an index of its table.
                if self.partition_index_copy_exists(plan)? {
                    return Ok(Some((0, Vec::new())));
                }
                if let Some(table) = catalog::partitioned_table(&self.storage, table_name)? {
                    if self.storage.is_branch_active() {
                        return Err(partition::unsupported(
                            "CREATE INDEX on a partitioned table on a branch",
                        ));
                    }
                    // The partitions first; the caller then creates the index
                    // on the table itself.
                    self.partition_create_index(&table, plan, params, txn)?;
                }
                Ok(None)
            }
            LogicalPlan::DropIndex { name, .. } => {
                self.partition_drop_index(name, params, txn)?;
                Ok(None)
            }
            LogicalPlan::AlterTableAddForeignKey { .. }
            | LogicalPlan::AlterTableAddColumn { .. }
            | LogicalPlan::AlterTableDropColumn { .. }
            | LogicalPlan::AlterTableRenameColumn { .. }
            | LogicalPlan::AlterTableAlterColumnNullability { .. }
            | LogicalPlan::AlterTableAddUnique { .. }
            | LogicalPlan::AlterTableAddPrimaryKey { .. }
            | LogicalPlan::AlterTableAddCheck { .. }
            | LogicalPlan::AlterTableDropConstraint { .. }
            | LogicalPlan::AlterTableMulti { .. }
            | LogicalPlan::CreateTrigger { .. } => {
                self.partition_schema_change(plan, params, txn)?;
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    /// The tables a statement on `table` runs on: the partitions `selection`
    /// does not exclude, and the table's own storage while it holds rows.
    fn partition_sources(
        &self,
        table: &PartitionedTable,
        selection: Option<&LogicalExpr>,
        params: &[Value],
    ) -> Vec<(String, bool)> {
        let bounds: Vec<&PartitionBound> = table.partitions.iter().map(|p| &p.bound).collect();
        let keep = match selection {
            Some(predicate) => prune(
                &table.key,
                &table.key_types,
                &bounds,
                &[predicate],
                &RelationNames::new([table.name.clone(), display_name(&table.name).to_string()]),
                params,
            ),
            None => vec![true; bounds.len()],
        };
        let mut sources: Vec<(String, bool)> = Vec::new();
        if table.unrouted_rows {
            sources.push((table.name.clone(), true));
        }
        for (partition, kept) in table.partitions.iter().zip(keep.iter()) {
            if *kept {
                sources.push((partition.name.clone(), false));
            }
        }
        sources
    }

    fn partition_run_on(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        source: &str,
        own_storage: bool,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        if own_storage {
            let _own = OwnStorage::enter(source);
            return self.partition_run(plan, params, txn);
        }
        let on_partition = plan_with_table_name(plan, source);
        let on_partition = requalify(on_partition, &table.name, source);
        let on_partition = requalify(on_partition, display_name(&table.name), source);
        self.partition_run(&on_partition, params, txn)
    }

    /// UPDATE or DELETE through `table`: its subqueries answered once, then
    /// the statement on the partitions.
    fn partition_update_or_delete(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let _stmt_view = txn.map(storage::Transaction::begin_statement_view);
        let frozen = self.partition_freeze_plan(table, plan, params, txn)?;
        let plan = frozen.as_ref().unwrap_or(plan);
        match plan {
            LogicalPlan::Update {
                assignments,
                selection,
                returning,
                ..
            } => self.partition_update(table, plan, assignments, selection, returning, params, txn),
            LogicalPlan::Delete { selection, .. } => {
                self.partition_each_source(table, plan, selection.as_ref(), params, txn)
            }
            _ => Err(Error::internal("partition_update_or_delete: not an UPDATE or DELETE")),
        }
    }

    /// UPDATE without a key change, DELETE, TRUNCATE: the same statement on
    /// every source.
    fn partition_each_source(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        selection: Option<&LogicalExpr>,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let sources = self.partition_sources(table, selection, params);
        let run = || {
            let _stmt_view = txn.map(storage::Transaction::begin_statement_view);
            let mut count = 0u64;
            let mut rows = Vec::new();
            for (source, own_storage) in &sources {
                let (n, mut returned) = self.partition_run_on(table, plan, source, *own_storage, params, txn)?;
                count += n;
                rows.append(&mut returned);
            }
            Ok((count, rows))
        };
        if sources.len() > 1 {
            self.partition_atomic(txn, run)
        } else {
            run()
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn partition_update(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        assignments: &[(String, LogicalExpr)],
        selection: &Option<LogicalExpr>,
        returning: &Option<Vec<ReturningItem>>,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let changes_key = assignments
            .iter()
            .any(|(column, _)| table.key.columns.iter().any(|k| k.eq_ignore_ascii_case(column)));
        if !changes_key {
            return self.partition_each_source(table, plan, selection.as_ref(), params, txn);
        }
        // The partition key changes: each row leaves its partition and is
        // stored again where its new key routes to.
        if assignments.iter().any(|(_, expr)| expr_mentions_default(expr)) {
            return Err(partition::unsupported(
                "SET … = DEFAULT in an UPDATE that changes the partition key",
            ));
        }
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let new_row: Vec<ReturningItem> = schema
            .columns
            .iter()
            .map(|column| {
                let expr = assignments
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case(&column.name))
                    .map(|(_, expr)| expr.clone())
                    .unwrap_or_else(|| LogicalExpr::Column {
                        table: None,
                        name: column.name.clone(),
                    });
                ReturningItem::Expression {
                    expr,
                    alias: column.name.clone(),
                }
            })
            .collect();
        let take = LogicalPlan::Delete {
            table_name: table.name.clone(),
            selection: selection.clone(),
            returning: Some(new_row),
            only: false,
        };
        let sources = self.partition_sources(table, selection.as_ref(), params);
        let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
        self.partition_atomic(txn, || {
            let mut moved: Vec<Vec<LogicalExpr>> = Vec::new();
            for (source, own_storage) in &sources {
                let (_, rows) = self.partition_run_on(table, &take, source, *own_storage, params, txn)?;
                moved.extend(
                    rows.into_iter()
                        .map(|row| row.values.into_iter().map(LogicalExpr::Literal).collect()),
                );
            }
            if moved.is_empty() {
                return Ok((0, Vec::new()));
            }
            self.partition_insert(table, Some(columns.as_slice()), &moved, returning, &None, &[], txn)
        })
    }

    /// `ALTER TABLE … REDISTRIBUTE`: the table's own rows, stored again
    /// through the table.
    fn partition_move_own_rows(
        &self,
        table: &PartitionedTable,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
        let take = LogicalPlan::Delete {
            table_name: table.name.clone(),
            selection: None,
            returning: Some(vec![ReturningItem::Wildcard]),
            only: false,
        };
        self.partition_atomic(txn, || {
            let (_, rows) = self.partition_run_on(table, &take, &table.name, true, params, txn)?;
            if rows.is_empty() {
                return Ok((0, Vec::new()));
            }
            let moved: Vec<Vec<LogicalExpr>> = rows
                .into_iter()
                .map(|row| row.values.into_iter().map(LogicalExpr::Literal).collect())
                .collect();
            self.partition_insert(table, Some(columns.as_slice()), &moved, &None, &None, &[], txn)
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn partition_insert(
        &self,
        table: &PartitionedTable,
        columns: Option<&[String]>,
        values: &[Vec<LogicalExpr>],
        returning: &Option<Vec<ReturningItem>>,
        on_conflict: &Option<sql::logical_plan::OnConflictAction>,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let width = values.first().map(Vec::len).unwrap_or(0);
        let mut column_list: Vec<String> = match columns {
            Some(list) => list.to_vec(),
            None => {
                if width > schema.columns.len() {
                    return Err(Error::query_execution(format!(
                        "INSERT has more expressions than target columns ({width} for {})",
                        schema.columns.len()
                    )));
                }
                schema.columns.iter().take(width).map(|c| c.name.clone()).collect()
            }
        };
        let mut rows: Vec<Vec<LogicalExpr>> = values.to_vec();
        self.partition_freeze_rows(table, &mut rows, params, txn)?;
        if rows.iter().any(|row| row.len() != column_list.len()) {
            return Err(Error::query_execution(format!(
                "INSERT has {} target columns but a row with a different number of expressions",
                column_list.len()
            )));
        }
        let evaluator = sql::Evaluator::with_parameters(Arc::new(Schema { columns: vec![] }), params.to_vec());
        let empty = Tuple::new(vec![]);

        // Evaluate each row's key once; the row carries the values from here on.
        let mut targets: Vec<usize> = Vec::with_capacity(rows.len());
        let mut key_slots: Vec<(usize, Option<LogicalExpr>)> = Vec::with_capacity(table.key.columns.len());
        for key_column in &table.key.columns {
            let default = schema
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(key_column))
                .and_then(|c| c.default_expr.as_ref())
                .map(|json| {
                    serde_json::from_str::<LogicalExpr>(json).map_err(|e| {
                        Error::query_execution(format!(
                            "default of partition key column \"{key_column}\" cannot be read: {e}"
                        ))
                    })
                })
                .transpose()?;
            let slot = match column_list.iter().position(|c| c.eq_ignore_ascii_case(key_column)) {
                Some(slot) => slot,
                None => {
                    column_list.push(key_column.clone());
                    for row in rows.iter_mut() {
                        row.push(LogicalExpr::DefaultValue);
                    }
                    column_list.len() - 1
                }
            };
            key_slots.push((slot, default));
        }
        for row in rows.iter_mut() {
            let mut key = Vec::with_capacity(key_slots.len());
            for ((slot, default), data_type) in key_slots.iter().zip(table.key_types.iter()) {
                let Some(cell) = row.get_mut(*slot) else {
                    return Err(Error::internal("partition key slot outside the row"));
                };
                let value = match (&*cell, default) {
                    (LogicalExpr::DefaultValue, Some(expr)) => evaluator.evaluate(expr, &empty)?,
                    (LogicalExpr::DefaultValue, None) => Value::Null,
                    (LogicalExpr::Literal(v), _) => v.clone(),
                    (expr, _) => evaluator.evaluate(expr, &empty)?,
                };
                key.push(KeyDatum::from_value(&value, data_type)?);
                *cell = LogicalExpr::Literal(value);
            }
            match partition::route(table.partitions.iter().map(|p| &p.bound), &key) {
                Some(index) => targets.push(index),
                None => {
                    return Err(partition::no_partition_error(
                        display_name(&table.name),
                        &table.key.columns,
                        &key,
                    ))
                }
            }
        }

        // Group the rows by partition. With RETURNING the rows keep the order
        // they were written in, so only neighbours are grouped.
        let mut groups: Vec<(usize, Vec<Vec<LogicalExpr>>)> = Vec::new();
        for (row, target) in rows.into_iter().zip(targets) {
            let slot = if returning.is_some() {
                match groups.last_mut() {
                    Some(last) if last.0 == target => Some(last),
                    _ => None,
                }
            } else {
                groups.iter_mut().find(|g| g.0 == target)
            };
            match slot {
                Some(group) => group.1.push(row),
                None => groups.push((target, vec![row])),
            }
        }
        let several = groups.len() > 1;
        let run = || {
            let mut count = 0u64;
            let mut returned = Vec::new();
            for (target, group) in groups {
                let Some(target) = table.partitions.get(target) else {
                    return Err(Error::internal("routed to a partition that is not there"));
                };
                let insert = LogicalPlan::Insert {
                    table_name: target.name.clone(),
                    columns: Some(column_list.clone()),
                    values: group,
                    returning: returning.clone(),
                    on_conflict: on_conflict.clone(),
                };
                let insert = requalify(insert, &table.name, &target.name);
                let insert = requalify(insert, display_name(&table.name), &target.name);
                let (n, mut tuples) = self.partition_run(&insert, params, txn)?;
                count += n;
                returned.append(&mut tuples);
            }
            Ok((count, returned))
        };
        if several {
            self.partition_atomic(txn, run)
        } else {
            run()
        }
    }

    /// `CREATE INDEX` on a partitioned table: the same index on every
    /// partition, under the partition's name for it. The caller then creates
    /// the index on the table itself, where it is the definition partitions
    /// created later take ([`Self::partition_inherit_indexes`]). A unique
    /// index must include the partition key: each partition enforces it alone.
    fn partition_create_index(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let LogicalPlan::CreateIndex {
            name,
            column_name,
            index_type,
            options,
            ..
        } = plan
        else {
            return Ok(());
        };
        if let Some(columns) = unique_index_key(options, column_name) {
            Self::partition_refuse_unique_without_key(&table.key.columns, &columns, "UNIQUE")?;
        }
        let meta = self.storage.catalog();
        // The index is there already: the caller answers (IF NOT EXISTS, or the error).
        if meta.get_index_definition(name)?.is_some() {
            return Ok(());
        }
        for partition in &table.partitions {
            let index = partition_index_name(&partition.name, name);
            if meta
                .get_index_definition(&index)?
                .is_some_and(|d| d.table_name == partition.name)
            {
                continue;
            }
            let on_partition = LogicalPlan::CreateIndex {
                name: index,
                table_name: partition.name.clone(),
                column_name: column_name.clone(),
                index_type: index_type.clone(),
                options: options.clone(),
                if_not_exists: false,
            };
            self.partition_run(&on_partition, params, txn)?;
        }
        Ok(())
    }

    /// Is this `CREATE INDEX` on a partition the copy the partition already
    /// has of an index of its partitioned table (same name, same column)? A
    /// dump lists the copies next to the index they copy, so a restore creates
    /// both, in either order: the second one is then already there.
    fn partition_index_copy_exists(&self, plan: &LogicalPlan) -> Result<bool> {
        let LogicalPlan::CreateIndex {
            name,
            table_name,
            column_name,
            ..
        } = plan
        else {
            return Ok(false);
        };
        let Some(parent) = catalog::parent_of(&self.storage, table_name)? else {
            return Ok(false);
        };
        let meta = self.storage.catalog();
        let Some(existing) = meta.get_index_definition(name)? else {
            return Ok(false);
        };
        if existing.table_name != *table_name || existing.column_name != *column_name {
            return Ok(false);
        }
        let Some(copied) = name.strip_prefix(&format!("{}_", display_name(table_name))) else {
            return Ok(false);
        };
        Ok(meta
            .get_index_definition(copied)?
            .is_some_and(|d| d.table_name == parent && d.column_name == *column_name))
    }

    /// `DROP INDEX` of an index of a partitioned table: the partitions' copies
    /// go first.
    fn partition_drop_index(&self, name: &str, params: &[Value], txn: Option<&storage::Transaction>) -> Result<()> {
        let meta = self.storage.catalog();
        let Some(definition) = meta.get_index_definition(name)? else {
            return Ok(());
        };
        let Some(table) = catalog::partitioned_table(&self.storage, &definition.table_name)? else {
            return Ok(());
        };
        for partition in &table.partitions {
            let index = partition_index_name(&partition.name, name);
            if meta
                .get_index_definition(&index)?
                .is_some_and(|d| d.table_name == partition.name)
            {
                let drop = LogicalPlan::DropIndex {
                    name: index,
                    if_exists: true,
                };
                self.partition_run(&drop, params, txn)?;
            }
        }
        Ok(())
    }

    /// The names the indexes of `parent` get on its partition `child`, with
    /// the index each one copies.
    fn partition_indexes_to_inherit(
        &self,
        parent: &str,
        child: &str,
    ) -> Result<Vec<(String, storage::PersistedIndexDefinition)>> {
        Ok(self
            .storage
            .catalog()
            .list_index_definitions()?
            .into_iter()
            .filter(|(_, definition)| definition.table_name == parent)
            .map(|(index, definition)| (partition_index_name(child, &index), definition))
            .collect())
    }

    /// Give `child`, a new partition of `parent`, the indexes declared on
    /// `parent`. An index `child` has under the same name is kept. `txn` is
    /// the transaction of the statement this runs inside, `None` when it is a
    /// statement of its own.
    fn partition_inherit_indexes(&self, parent: &str, child: &str, txn: Option<&storage::Transaction>) -> Result<()> {
        let meta = self.storage.catalog();
        for (index, definition) in self.partition_indexes_to_inherit(parent, child)? {
            if meta
                .get_index_definition(&index)?
                .is_some_and(|d| d.table_name == child)
            {
                continue;
            }
            let plan = LogicalPlan::CreateIndex {
                name: index,
                table_name: child.to_string(),
                column_name: definition.column_name,
                index_type: definition.index_type,
                options: definition.options,
                if_not_exists: false,
            };
            match txn {
                Some(_) => self.partition_run(&plan, &[], txn)?,
                None => self.execute_plan_with_params_checked(&plan, &[], None, None, None)?,
            };
        }
        Ok(())
    }

    /// Rows given as values in the order of `schema`'s columns, inserted into
    /// `table` (a partitioned table or a partition) through one `INSERT`
    /// statement, so each row is routed to its partition, or checked against
    /// the partition's bound, all or nothing. For the REST insert route, which
    /// otherwise writes rows straight to a table's storage.
    pub(crate) fn partition_insert_values(&self, table: &str, schema: &Schema, rows: Vec<Vec<Value>>) -> Result<u64> {
        if rows.is_empty() {
            return Ok(0);
        }
        let columns: Vec<String> = schema.columns.iter().map(|c| quote_ident(&c.name)).collect();
        let mut params: Vec<Value> = Vec::with_capacity(rows.len() * columns.len());
        let mut tuples: Vec<String> = Vec::with_capacity(rows.len());
        for row in rows {
            if row.len() != columns.len() {
                return Err(Error::query_execution(format!(
                    "a row of {} values for the {} columns of \"{}\"",
                    row.len(),
                    columns.len(),
                    display_name(table)
                )));
            }
            let first = params.len();
            let placeholders: Vec<String> = (1..=row.len()).map(|i| format!("${}", first + i)).collect();
            tuples.push(format!("({})", placeholders.join(", ")));
            params.extend(row);
        }
        let sql = format!(
            "INSERT INTO {} ({}) VALUES {}",
            crate::storage::dump::sql_text::quote_table_name(table),
            columns.join(", "),
            tuples.join(", ")
        );
        self.execute_params(&sql, &params)
    }

    /// Before `MERGE BRANCH source`: every row `source` holds in a partition
    /// must still belong there under the partitions the tables have now (a
    /// partition added, detached or dropped since the branch was made can
    /// claim a row the branch put in another one). The merge copies rows
    /// table by table and routes none, so a row that no longer belongs is
    /// refused here (23514) and nothing is merged.
    pub(crate) fn partition_check_merge(&self, source: &str) -> Result<()> {
        if source.eq_ignore_ascii_case("main") {
            // Main's rows are checked against the partitions as they are written.
            return Ok(());
        }
        let tables = catalog::partitioned_tables(&self.storage)?;
        let mut leaves: Vec<String> = Vec::new();
        for table in &tables {
            for partition in &table.partitions {
                if catalog::partitioned_table(&self.storage, &partition.name)?.is_none() {
                    leaves.push(partition.name.clone());
                }
            }
        }
        if leaves.is_empty() {
            return Ok(());
        }
        // Read as a statement on the source branch: this thread's statement
        // snapshot is the MERGE's own (on the target), which a session-level
        // binding would not override. Holding the branch's drain, like any
        // statement on it, until the reads are done.
        let Ok(binding) = self.storage.resolve_active_branch(source).map(Arc::new) else {
            // Not an active branch: a merge that stopped part way and is being
            // finished (its rows were checked when it started), or a name the
            // merge itself refuses.
            return Ok(());
        };
        let hold = self.storage.enter_branch(&binding)?;
        self.storage.validate_branch_binding(&binding)?;
        let _on_source = crate::BranchStatementScope::install(
            crate::StatementBranch {
                engine_instance: self.storage.instance_id(),
                binding: Some(binding),
            },
            hold,
        );
        let meta = self.storage.catalog();
        for leaf in &leaves {
            if !meta.table_exists(leaf)? {
                continue;
            }
            let schema = meta.get_table_schema(leaf)?;
            for row in self.storage.scan_table_branch_aware_with_schema(leaf, &schema)? {
                let value_of = |column: &str| {
                    schema
                        .columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(column))
                        .map(|i| row.values.get(i).cloned().unwrap_or(Value::Null))
                };
                if !partition::row_belongs_in(&self.storage, leaf, value_of)? {
                    return Err(Error::constraint_violation(format!(
                        "MERGE BRANCH {source}: a row of partition \"{}\" on the branch no longer belongs in it \
                         (the partitions changed since the branch was made); {}. Move or delete the row on the \
                         branch, then merge again",
                        display_name(leaf),
                        partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                    )));
                }
            }
        }
        Ok(())
    }

    /// Before `MERGE BRANCH`: validate that every row on the `source` branch targeting
    /// a sharded or reference table passes `ShardGuard::check_insert` against the current
    /// shard map (Section 8.2 & 15.1), so any refusal stops the merge before writing a byte.
    pub(crate) fn shard_check_merge(&self, source: &str) -> Result<()> {
        if !self.storage.shard_state().is_sharded_node() {
            return Ok(());
        }
        if source.eq_ignore_ascii_case("main") {
            return Ok(());
        }
        let Ok(binding) = self.storage.resolve_active_branch(source).map(Arc::new) else {
            return Ok(());
        };
        let hold = self.storage.enter_branch(&binding)?;
        self.storage.validate_branch_binding(&binding)?;
        let _on_source = crate::BranchStatementScope::install(
            crate::StatementBranch {
                engine_instance: self.storage.instance_id(),
                binding: Some(binding),
            },
            hold,
        );
        let meta = self.storage.catalog();
        for table in meta.list_tables()? {
            if storage::internal_relations::is_internal_relation(&table).is_some()
                || sql::temp_tables::is_temp_key(&table)
            {
                continue;
            }
            if let Some(pt) = catalog::partitioned_table(&self.storage, &table)? {
                if !pt.unrouted_rows {
                    continue;
                }
            }
            let Some(guard) = crate::shard::guard::ShardGuard::for_write(&self.storage, &table)? else {
                continue;
            };
            let schema = meta.get_table_schema(&table)?;
            for row in self.storage.scan_table_branch_aware_with_schema(&table, &schema)? {
                guard.check_insert(&row, None)?;
            }
        }
        Ok(())
    }

    /// After a `CREATE TABLE`: a new partition gets the indexes of its
    /// partitioned table.
    pub(crate) fn partition_after_create(&self, plan: &LogicalPlan, txn: Option<&storage::Transaction>) -> Result<()> {
        let LogicalPlan::CreateTable { name, .. } = plan else {
            return Ok(());
        };
        match catalog::parent_of(&self.storage, name)? {
            Some(parent) => self.partition_inherit_indexes(&parent, name, txn),
            None => Ok(()),
        }
    }

    /// A schema change aimed at a partitioned table or at a partition:
    /// refuse what would break the partitioning, and apply to the partitions
    /// what the parent's definition gives them.
    fn partition_schema_change(
        &self,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        if PROPAGATING.with(Cell::get) {
            return Ok(());
        }
        if let LogicalPlan::AlterTableAddForeignKey { references_table, .. } = plan {
            if catalog::partitioned_table(&self.storage, references_table)?.is_some() {
                return Err(partition::unsupported(format!(
                    "a foreign key that references partitioned table \"{}\"",
                    display_name(references_table)
                )));
            }
        }
        let Some(target) = plan_table_name(plan) else {
            if let LogicalPlan::AlterTableMulti { operations } = plan {
                // Every clause names the same table.
                if let Some(first) = operations.first().and_then(plan_table_name) {
                    return self.partition_schema_change_on(&first, plan, operations, params, txn);
                }
            }
            return Ok(());
        };
        self.partition_schema_change_on(&target, plan, std::slice::from_ref(plan), params, txn)
    }

    fn partition_schema_change_on(
        &self,
        target: &str,
        statement: &LogicalPlan,
        clauses: &[LogicalPlan],
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let is_partition = catalog::parent_of(&self.storage, target)?.is_some();
        let table = catalog::partitioned_table(&self.storage, target)?;
        if !is_partition && table.is_none() {
            return Ok(());
        }
        for clause in clauses {
            match clause {
                LogicalPlan::CreateTrigger { .. } if table.is_some() => {
                    return Err(partition::unsupported(format!(
                        "a trigger on partitioned table \"{}\". Create the trigger on each partition",
                        display_name(target)
                    )));
                }
                LogicalPlan::AlterTableAddForeignKey { .. } if table.is_some() => {
                    return Err(partition::unsupported("a foreign key declared on a partitioned table"));
                }
                LogicalPlan::AlterTableAddColumn { .. }
                | LogicalPlan::AlterTableDropColumn { .. }
                | LogicalPlan::AlterTableRenameColumn { .. }
                    if is_partition =>
                {
                    return Err(partition::wrong_object(format!(
                        "cannot add, drop or rename a column of partition \"{}\"; change the partitioned table",
                        display_name(target)
                    )));
                }
                LogicalPlan::AlterTableDropConstraint { constraint_name, .. }
                    if partition::is_internal_constraint(constraint_name) =>
                {
                    return Err(partition::wrong_object(
                        "the partition constraint is dropped by DETACH PARTITION, not by DROP CONSTRAINT",
                    ));
                }
                _ => {}
            }
            let Some(table) = &table else {
                continue;
            };
            match clause {
                LogicalPlan::AlterTableDropColumn { column_name, .. }
                | LogicalPlan::AlterTableRenameColumn {
                    old_column_name: column_name,
                    ..
                } => {
                    if table.key.columns.iter().any(|k| k.eq_ignore_ascii_case(column_name)) {
                        return Err(partition::unsupported(format!(
                            "dropping or renaming partition key column \"{column_name}\" of \"{}\"",
                            display_name(target)
                        )));
                    }
                }
                LogicalPlan::AlterTableAddUnique { columns, .. } => {
                    Self::partition_refuse_unique_without_key(&table.key.columns, columns, "UNIQUE")?;
                }
                LogicalPlan::AlterTableAddPrimaryKey { columns, .. } => {
                    Self::partition_refuse_unique_without_key(&table.key.columns, columns, "PRIMARY KEY")?;
                }
                _ => {}
            }
        }
        let Some(table) = table else {
            return Ok(());
        };
        // The partitions first, then (by the caller) the table itself.
        let _propagating = Propagating::enter();
        let mut below: Vec<String> = Vec::new();
        let mut frontier: Vec<String> = table.partitions.iter().map(|p| p.name.clone()).collect();
        while let Some(name) = frontier.pop() {
            if let Some(sub) = catalog::partitioned_table(&self.storage, &name)? {
                frontier.extend(sub.partitions.iter().map(|p| p.name.clone()));
            }
            below.push(name);
        }
        for partition_name in below {
            let on_partition = match statement {
                LogicalPlan::AlterTableMulti { operations } => LogicalPlan::AlterTableMulti {
                    operations: operations
                        .iter()
                        .map(|op| plan_with_table_name(op, &partition_name))
                        .collect::<Result<Vec<_>>>()?,
                },
                other => plan_with_table_name(other, &partition_name)?,
            };
            self.partition_run(&on_partition, params, txn)?;
        }
        Ok(())
    }
}
