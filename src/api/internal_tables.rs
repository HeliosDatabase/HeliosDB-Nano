//! Tables of the server's own that the table APIs do not serve.
//!
//! `/rest/v1`, `/v1/branches/:branch/tables`, GraphQL, RPC, the DynamoDB API
//! and the realtime events are about the tables a user created. The accounts
//! and sessions of the auth service, the application store, the engine's own
//! tables and the catalogs are answered there as tables that do not exist,
//! whatever the letter case they are asked for in. SQL statements are not
//! affected: the privileges of the account decide on those.

use std::{collections::HashSet, ops::ControlFlow};

use sqlparser::{
    ast::{CopySource, Expr, GroupByExpr, ObjectName, Query, SetExpr, Statement, TableFactor, Visit, Visitor},
    dialect::PostgreSqlDialect,
    tokenizer::{Token, Tokenizer, Whitespace},
};

use crate::{
    sql::{
        branch_diff_functions::is_branch_diff_function,
        logical_plan::{LogicalExpr, LogicalPlan, OnConflictAction, ReturningItem},
        procedural::ast::{PlExpr, ProceduralBlock, ProceduralStatement},
        Parser,
    },
    storage::{internal_relations::is_internal_relation, MaterializedViewCatalog},
    EmbeddedDatabase, Error, Result, Schema,
};

const FRAGMENT_TARGET: &str = "__hdb_fragment_target";

/// Which clause of a table data query a SQL fragment belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FragmentKind {
    Columns,
    Filter,
    OrderBy,
}

/// Whether `text` starts with `prefix`, in any letter case.
fn starts_with(text: &str, prefix: &str) -> bool {
    text.get(..prefix.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
}

/// Tables that hold data of the server a view must not hand out either.
fn is_private_name(name: &str) -> bool {
    ["_auth_", "_hdb_", "hdb_app."]
        .iter()
        .any(|prefix| starts_with(name, prefix))
}

/// Normalize an object or function name into `(lower_full, schema, bare, normalized)`.
///
/// Mirrors `Planner::normalize_object_name` for 3+-part names (`db.schema.table`
/// -> `schema.table`, or `table` when `schema == "public"`).
fn normalize_name_parts(name: &str) -> (String, Option<String>, String, String) {
    let unquoted = if name.contains('"') {
        name.replace('"', "")
    } else {
        name.to_string()
    };
    let lower = unquoted.to_ascii_lowercase();
    let mut rev = lower.rsplit('.');
    let bare = rev.next().unwrap_or_default().to_string();
    let schema = rev.next().map(str::to_string);
    let normalized = match schema.as_deref() {
        Some("public") | None => bare.clone(),
        Some(s) => format!("{s}.{bare}"),
    };
    (lower, schema, bare, normalized)
}

/// Whether `name` is a function that exposes internal/private server state.
fn is_hidden_function(name: &str) -> bool {
    let (lower, schema, bare, normalized) = normalize_name_parts(name);
    is_branch_diff_function(&bare)
        || crate::sql::procedural::srf::is_show_routine_table_function(&bare)
        || crate::sql::graph_functions::is_graph_table_function(&bare)
        || is_private_name(&lower)
        || is_private_name(&normalized)
        || is_private_name(&bare)
        || matches!(schema.as_deref(), Some("hdb_app" | "hdb"))
}

/// Whether the table APIs treat `name` (a storage key, or a name as a request
/// spells it) as a table that does not exist.
pub fn is_hidden_table(name: &str) -> bool {
    if crate::sql::dict::reserved::canonical_scan_target(name).is_some() || name.starts_with('\u{1}') {
        return true;
    }
    let (lower, schema, bare, normalized) = normalize_name_parts(name);
    if lower.starts_with('\u{1}') || bare.starts_with('\u{1}') {
        return true;
    }
    is_private_name(&lower)
        || is_private_name(&normalized)
        || is_private_name(&bare)
        || matches!(
            schema.as_deref(),
            Some(
                "hdb_app"
                    | "information_schema"
                    | "pg_catalog"
                    | "hdb"
                    | "mysql"
                    | "performance_schema"
                    | "sys"
            )
        )
        || schema
            .as_deref()
            .is_some_and(|s| s == "pg_temp" || s.starts_with("pg_temp_"))
        || bare.starts_with("pg_")
        || bare.starts_with("__mv_")
        || bare.starts_with("sqlite_")
        || lower.starts_with("__mv_")
        || normalized.starts_with("__mv_")
        || bare == "hdb_catalog"
        || crate::sql::dict::is_dictionary_name(&normalized)
        || crate::sql::dict::is_dictionary_name(&bare)
        || is_internal_relation(&lower).is_some()
        || is_internal_relation(&normalized).is_some()
        || is_internal_relation(&bare).is_some()
}

/// The refusal for a hidden table: the one a missing table gets.
pub fn no_such_table(name: &str) -> Error {
    Error::sql_state("42P01", format!("relation \"{name}\" does not exist"))
}

fn validate_fragment_tokens(fragment: &str) -> Result<()> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, fragment)
        .tokenize()
        .map_err(|e| Error::sql_state("42601", e.to_string()))?;
    let mut has_code = false;
    for token in &tokens {
        match token {
            Token::SemiColon => {
                return Err(Error::sql_state("42601", "syntax error at or near \";\""));
            }
            Token::Whitespace(Whitespace::SingleLineComment { .. } | Whitespace::MultiLineComment(_)) => {
                return Err(Error::sql_state("42601", "comments are not allowed in query fragments"));
            }
            Token::Whitespace(_) => {}
            _ => has_code = true,
        }
    }
    if !has_code {
        return Err(Error::sql_state("42601", "empty SQL fragment"));
    }
    Ok(())
}

enum ViewTarget {
    Sql {
        sql: String,
        creator_schema: Option<String>,
        creator_search_path: Vec<String>,
    },
    Materialized {
        base_tables: Vec<String>,
        plan_bytes: Vec<u8>,
        creator_search_path: Option<Vec<String>>,
    },
}

fn lookup_view_exact(db: &EmbeddedDatabase, name: &str) -> Option<ViewTarget> {
    let stored = |key: &str| {
        if let Ok(view) = db.storage.view_catalog().get_view(key) {
            return Some(ViewTarget::Sql {
                sql: view.query_sql,
                creator_schema: view.creator_schema,
                creator_search_path: view.creator_search_path,
            });
        }
        MaterializedViewCatalog::new(&db.storage)
            .get_view(key)
            .ok()
            .map(|view| {
                let creator_search_path = view.creator_search_path();
                ViewTarget::Materialized {
                    base_tables: view.base_tables,
                    plan_bytes: view.query_plan_bytes,
                    creator_search_path,
                }
            })
    };
    stored(name).or_else(|| stored(&name.to_ascii_lowercase()))
}

/// The definition of the view or materialized view called `name`.
fn view_definition(db: &EmbeddedDatabase, name: &str) -> Option<ViewTarget> {
    let (_, _, bare, normalized) = normalize_name_parts(name);
    lookup_view_exact(db, name)
        .or_else(|| lookup_view_exact(db, &normalized))
        .or_else(|| lookup_view_exact(db, &bare))
}

fn object_name_text(name: &ObjectName) -> String {
    name.0
        .iter()
        .map(|ident| ident.value.as_str())
        .collect::<Vec<_>>()
        .join(".")
}

struct ViewRefCollector {
    relations: Vec<String>,
    functions: Vec<String>,
    procedures: Vec<String>,
    reads_private: bool,
    private_name: Option<String>,
}

impl ViewRefCollector {
    fn new() -> Self {
        Self {
            relations: Vec::new(),
            functions: Vec::new(),
            procedures: Vec::new(),
            reads_private: false,
            private_name: None,
        }
    }

    fn record_relation(&mut self, name: &str) {
        if name == FRAGMENT_TARGET {
            return;
        }
        if is_hidden_table(name) {
            self.reads_private = true;
            self.private_name.get_or_insert_with(|| name.to_string());
            return;
        }
        self.relations.push(name.to_string());
    }

    fn record_function(&mut self, fn_name: &str) -> bool {
        if is_hidden_function(fn_name) {
            self.reads_private = true;
            self.private_name.get_or_insert_with(|| fn_name.to_string());
            return false;
        }
        self.functions.push(fn_name.to_string());
        true
    }
}

impl Visitor for ViewRefCollector {
    type Break = ();

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<()> {
        let name = object_name_text(relation);
        self.record_relation(&name);
        if self.reads_private {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        match factor {
            TableFactor::Table {
                name, args: Some(_), ..
            }
            | TableFactor::Function { name, .. } => {
                let fn_name = object_name_text(name);
                if !self.record_function(&fn_name) {
                    return ControlFlow::Break(());
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if let SetExpr::Table(table) = query.body.as_ref() {
            if let Some(table_name) = &table.table_name {
                let full = match &table.schema_name {
                    Some(schema) => format!("{schema}.{table_name}"),
                    None => table_name.clone(),
                };
                self.record_relation(&full);
                if self.reads_private {
                    return ControlFlow::Break(());
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if let Expr::Function(func) = expr {
            let fn_name = object_name_text(&func.name);
            if !self.record_function(&fn_name) {
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }
}

struct PlanRefs {
    relations: Vec<String>,
    functions: Vec<String>,
    procedures: Vec<String>,
    reads_private: bool,
}

fn collect_returning_relations(items: &[ReturningItem], refs: &mut PlanRefs) {
    for item in items {
        if let ReturningItem::Expression { expr, .. } = item {
            collect_expr_relations(expr, refs);
        }
    }
}

fn collect_on_conflict_relations(action: &OnConflictAction, refs: &mut PlanRefs) {
    if let OnConflictAction::DoUpdate {
        assignments, selection, ..
    } = action
    {
        for (_, expr) in assignments {
            collect_expr_relations(expr, refs);
        }
        if let Some(sel) = selection {
            collect_expr_relations(sel, refs);
        }
    }
}

fn collect_plan_relations(plan: &LogicalPlan, refs: &mut PlanRefs) {
    if refs.reads_private {
        return;
    }
    match plan {
        LogicalPlan::Scan { table_name, .. } => refs.relations.push(table_name.clone()),
        LogicalPlan::FilteredScan {
            table_name, predicate, ..
        } => {
            refs.relations.push(table_name.clone());
            if let Some(expr) = predicate {
                collect_expr_relations(expr, refs);
            }
        }
        LogicalPlan::TableFunction {
            function_name, args, ..
        } => {
            if is_hidden_function(function_name) {
                refs.reads_private = true;
                return;
            }
            refs.functions.push(function_name.clone());
            for arg in args {
                collect_expr_relations(arg, refs);
            }
        }
        LogicalPlan::SystemView { name, args } => {
            refs.reads_private = true;
            refs.relations.push(name.clone());
            for arg in args {
                collect_expr_relations(arg, refs);
            }
        }
        LogicalPlan::ViewAsOwner { input, view, .. } => {
            refs.relations.push(view.clone());
            collect_plan_relations(input, refs);
        }
        LogicalPlan::LockRows { input, tables, .. } => {
            refs.relations.extend(tables.iter().cloned());
            collect_plan_relations(input, refs);
        }
        LogicalPlan::Filter { input, predicate } => {
            collect_plan_relations(input, refs);
            collect_expr_relations(predicate, refs);
        }
        LogicalPlan::Project {
            input,
            exprs,
            distinct_on,
            ..
        } => {
            collect_plan_relations(input, refs);
            for expr in exprs {
                collect_expr_relations(expr, refs);
            }
            if let Some(exprs) = distinct_on {
                for expr in exprs {
                    collect_expr_relations(expr, refs);
                }
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => {
            collect_plan_relations(input, refs);
            for expr in group_by.iter().chain(aggr_exprs.iter()).chain(having.iter()) {
                collect_expr_relations(expr, refs);
            }
        }
        LogicalPlan::Join { left, right, on, .. } => {
            collect_plan_relations(left, refs);
            collect_plan_relations(right, refs);
            if let Some(expr) = on {
                collect_expr_relations(expr, refs);
            }
        }
        LogicalPlan::Sort { input, exprs, .. } => {
            collect_plan_relations(input, refs);
            for expr in exprs {
                collect_expr_relations(expr, refs);
            }
        }
        LogicalPlan::Limit { input, .. } | LogicalPlan::Explain { input, .. } => {
            collect_plan_relations(input, refs);
        }
        LogicalPlan::Union { left, right, .. }
        | LogicalPlan::Intersect { left, right, .. }
        | LogicalPlan::Except { left, right, .. } => {
            collect_plan_relations(left, refs);
            collect_plan_relations(right, refs);
        }
        LogicalPlan::With { ctes, query, .. } => {
            for (_, cte_plan, _) in ctes {
                collect_plan_relations(cte_plan, refs);
            }
            collect_plan_relations(query, refs);
        }
        LogicalPlan::CopyFile { table_name, query, .. } => {
            if let Some(name) = table_name {
                refs.relations.push(name.clone());
            }
            if let Some(q) = query {
                collect_plan_relations(q, refs);
            }
        }
        LogicalPlan::CreateMaterializedView { query, .. } | LogicalPlan::CreateTableAs { query, .. } => {
            collect_plan_relations(query, refs);
        }
        LogicalPlan::Insert {
            table_name,
            values,
            returning,
            on_conflict,
            ..
        } => {
            refs.relations.push(table_name.clone());
            for row in values {
                for expr in row {
                    collect_expr_relations(expr, refs);
                }
            }
            if let Some(ret) = returning {
                collect_returning_relations(ret, refs);
            }
            if let Some(conflict) = on_conflict {
                collect_on_conflict_relations(conflict, refs);
            }
        }
        LogicalPlan::InsertSelect {
            table_name,
            source,
            returning,
            on_conflict,
            ..
        } => {
            refs.relations.push(table_name.clone());
            collect_plan_relations(source, refs);
            if let Some(ret) = returning {
                collect_returning_relations(ret, refs);
            }
            if let Some(conflict) = on_conflict {
                collect_on_conflict_relations(conflict, refs);
            }
        }
        LogicalPlan::Update {
            table_name,
            assignments,
            selection,
            returning,
            ..
        } => {
            refs.relations.push(table_name.clone());
            for (_, expr) in assignments {
                collect_expr_relations(expr, refs);
            }
            if let Some(sel) = selection {
                collect_expr_relations(sel, refs);
            }
            if let Some(ret) = returning {
                collect_returning_relations(ret, refs);
            }
        }
        LogicalPlan::Delete {
            table_name,
            selection,
            returning,
            ..
        } => {
            refs.relations.push(table_name.clone());
            if let Some(sel) = selection {
                collect_expr_relations(sel, refs);
            }
            if let Some(ret) = returning {
                collect_returning_relations(ret, refs);
            }
        }
        LogicalPlan::DropMulti { drops } => {
            for drop in drops {
                collect_plan_relations(drop, refs);
            }
        }
        LogicalPlan::AlterTableMulti { operations } => {
            for op in operations {
                collect_plan_relations(op, refs);
            }
        }
        LogicalPlan::CreateTrigger {
            table_name,
            when_condition,
            body,
            function_name,
            ..
        } => {
            refs.relations.push(table_name.clone());
            if let Some(cond) = when_condition {
                collect_expr_relations(cond, refs);
            }
            for stmt in body {
                collect_plan_relations(stmt, refs);
            }
            if let Some(fn_name) = function_name {
                refs.functions.push(fn_name.clone());
            }
        }
        LogicalPlan::Prepare { statement, .. } => collect_plan_relations(statement, refs),
        LogicalPlan::Execute { parameters, .. } => {
            for param in parameters {
                collect_expr_relations(param, refs);
            }
        }
        LogicalPlan::Call { name, args } => {
            if is_hidden_function(name) {
                refs.reads_private = true;
                return;
            }
            refs.procedures.push(name.clone());
            refs.functions.push(name.clone());
            for arg in args {
                collect_expr_relations(arg, refs);
            }
        }
        LogicalPlan::AlterTableAddCheck {
            table_name, expression, ..
        } => {
            refs.relations.push(table_name.clone());
            collect_expr_relations(expression, refs);
        }
        LogicalPlan::Do { .. } | LogicalPlan::MergeInto { .. } => {
            refs.reads_private = true;
        }
        LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::Truncate { .. }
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
        | LogicalPlan::DropTrigger { .. }
        | LogicalPlan::StartTransaction
        | LogicalPlan::Commit
        | LogicalPlan::Rollback
        | LogicalPlan::Savepoint { .. }
        | LogicalPlan::ReleaseSavepoint { .. }
        | LogicalPlan::RollbackToSavepoint { .. }
        | LogicalPlan::Deallocate { .. }
        | LogicalPlan::SetConstraints { .. }
        | LogicalPlan::CreateFunction { .. }
        | LogicalPlan::CreateProcedure { .. }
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
        | LogicalPlan::AlterTableAddUnique { .. }
        | LogicalPlan::AlterTableAddPrimaryKey { .. }
        | LogicalPlan::DropTableCascade { .. }
        | LogicalPlan::Notification(_)
        | LogicalPlan::RowSecurity(_)
        | LogicalPlan::AlterTableAlterColumn { .. }
        | LogicalPlan::AccessControl(_)
        | LogicalPlan::TruncateTables { .. } => {}
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::Switchover { .. }
        | LogicalPlan::SwitchoverCheck { .. }
        | LogicalPlan::ClusterStatus
        | LogicalPlan::SetNodeAlias { .. }
        | LogicalPlan::ShowTopology => {}
    }
}

fn collect_expr_relations(expr: &LogicalExpr, refs: &mut PlanRefs) {
    if refs.reads_private {
        return;
    }
    match expr {
        LogicalExpr::ScalarSubquery { subquery } | LogicalExpr::Exists { subquery, .. } => {
            collect_plan_relations(subquery, refs);
        }
        LogicalExpr::InSubquery { expr, subquery, .. } => {
            collect_expr_relations(expr, refs);
            collect_plan_relations(subquery, refs);
        }
        LogicalExpr::BinaryExpr { left, right, .. } => {
            collect_expr_relations(left, refs);
            collect_expr_relations(right, refs);
        }
        LogicalExpr::UnaryExpr { expr, .. }
        | LogicalExpr::Cast { expr, .. }
        | LogicalExpr::IsNull { expr, .. }
        | LogicalExpr::InSet { expr, .. } => {
            collect_expr_relations(expr, refs);
        }
        LogicalExpr::ScalarFunction { fun, args } => {
            if is_hidden_function(fun) {
                refs.reads_private = true;
                return;
            }
            refs.functions.push(fun.clone());
            for arg in args {
                collect_expr_relations(arg, refs);
            }
        }
        LogicalExpr::AggregateFunction { args, .. } => {
            for arg in args {
                collect_expr_relations(arg, refs);
            }
        }
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => {
            if let Some(op) = expr {
                collect_expr_relations(op, refs);
            }
            for (cond, res) in when_then {
                collect_expr_relations(cond, refs);
                collect_expr_relations(res, refs);
            }
            if let Some(el) = else_result {
                collect_expr_relations(el, refs);
            }
        }
        LogicalExpr::ArraySubscript { array, index } => {
            collect_expr_relations(array, refs);
            collect_expr_relations(index, refs);
        }
        LogicalExpr::Tuple { items } => {
            for item in items {
                collect_expr_relations(item, refs);
            }
        }
        LogicalExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args.iter().chain(partition_by.iter()) {
                collect_expr_relations(arg, refs);
            }
            for (expr, _) in order_by {
                collect_expr_relations(expr, refs);
            }
        }
        LogicalExpr::InList { expr, list, .. } => {
            collect_expr_relations(expr, refs);
            for item in list {
                collect_expr_relations(item, refs);
            }
        }
        LogicalExpr::Between { expr, low, high, .. } => {
            collect_expr_relations(expr, refs);
            collect_expr_relations(low, refs);
            collect_expr_relations(high, refs);
        }
        LogicalExpr::Column { .. }
        | LogicalExpr::Literal(_)
        | LogicalExpr::DefaultValue
        | LogicalExpr::Wildcard
        | LogicalExpr::Parameter { .. }
        | LogicalExpr::NewRow { .. }
        | LogicalExpr::OldRow { .. }
        | LogicalExpr::BoundColumn { .. } => {}
    }
}

fn normalize_search_schemas(schemas: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for entry in schemas {
        let lower = entry.to_ascii_lowercase();
        if lower != "$user" && !out.contains(&lower) {
            out.push(lower);
        }
    }
    if !out.iter().any(|s| s == "public") {
        out.push("public".to_string());
    }
    out
}

fn routine_search_schemas(
    meta: &crate::sql::procedural::meta::RoutineMeta,
    caller_schemas: Option<&[String]>,
) -> Option<Vec<String>> {
    if let Some(ref sp) = meta.search_path {
        return Some(normalize_search_schemas(sp));
    }
    caller_schemas.map(normalize_search_schemas)
}

struct PrivateCheckCtx<'a> {
    db: &'a EmbeddedDatabase,
    visited_views: HashSet<(String, Option<Vec<String>>)>,
    visited_fns: HashSet<(String, String, Option<Vec<String>>)>,
    visited_procs: HashSet<(String, String, Option<Vec<String>>)>,
}

impl<'a> PrivateCheckCtx<'a> {
    fn new(db: &'a EmbeddedDatabase) -> Self {
        Self {
            db,
            visited_views: HashSet::new(),
            visited_fns: HashSet::new(),
            visited_procs: HashSet::new(),
        }
    }

    fn check_view_or_table_in_schemas(&mut self, name: &str, search_schemas: Option<&[String]>) -> bool {
        if is_hidden_table(name) {
            return true;
        }
        let (_, schema, bare, _) = normalize_name_parts(name);
        if schema.is_none() {
            if let Some(schemas) = search_schemas {
                let catalog = self.db.storage.catalog();
                for s in schemas {
                    let cand = if s == "public" || s == "pg_catalog" {
                        bare.clone()
                    } else {
                        format!("{s}.{bare}")
                    };
                    if is_hidden_table(&cand) {
                        return true;
                    }
                    if lookup_view_exact(self.db, &cand).is_some() {
                        return self.check_view_or_table_with_caller(&cand, search_schemas);
                    }
                    if catalog.table_exists(&cand).unwrap_or(false) {
                        return false;
                    }
                }
            }
        }
        self.check_view_or_table_with_caller(name, search_schemas)
    }

    fn check_view_or_table_with_caller(&mut self, name: &str, caller_schemas: Option<&[String]>) -> bool {
        if is_hidden_table(name) {
            return true;
        }
        let (_, _, _, normalized) = normalize_name_parts(name);
        let norm_caller_sp = caller_schemas.map(normalize_search_schemas);
        if !self.visited_views.insert((normalized, norm_caller_sp.clone())) {
            return false;
        }
        let Some(target) = view_definition(self.db, name) else {
            return false;
        };
        match target {
            ViewTarget::Sql {
                sql,
                creator_schema,
                creator_search_path,
            } => {
                // A definition that cannot be read is not served.
                let Ok(stmt) = Parser::new().parse_one(&sql) else {
                    return true;
                };
                let effective_creator_sp = if !creator_search_path.is_empty() {
                    normalize_search_schemas(&creator_search_path)
                } else {
                    let sp: Vec<String> = creator_schema
                        .into_iter()
                        .map(|s| s.to_ascii_lowercase())
                        .collect();
                    normalize_search_schemas(&sp)
                };
                if self.check_statement(&stmt, Some(&effective_creator_sp)).is_some() {
                    return true;
                }
                let norm_db_sp = normalize_search_schemas(&self.db.current_search_path());
                if norm_db_sp != effective_creator_sp
                    && self.check_statement(&stmt, Some(&norm_db_sp)).is_some()
                {
                    return true;
                }
                match norm_caller_sp {
                    Some(caller_sp) => {
                        caller_sp != effective_creator_sp
                            && caller_sp != norm_db_sp
                            && self.check_statement(&stmt, Some(&caller_sp)).is_some()
                    }
                    None => self.check_statement(&stmt, None).is_some(),
                }
            }
            ViewTarget::Materialized {
                base_tables,
                plan_bytes,
                creator_search_path,
            } => {
                let norm_sp = creator_search_path.as_deref().map(normalize_search_schemas);
                for table in base_tables {
                    if self.check_view_or_table_in_schemas(&table, norm_sp.as_deref()) {
                        return true;
                    }
                }
                let Ok(plan) = bincode::deserialize::<LogicalPlan>(&plan_bytes) else {
                    return true;
                };
                self.check_plan(&plan, norm_sp.as_deref())
            }
        }
    }

    fn check_plan(&mut self, plan: &LogicalPlan, search_schemas: Option<&[String]>) -> bool {
        let mut refs = PlanRefs {
            relations: Vec::new(),
            functions: Vec::new(),
            procedures: Vec::new(),
            reads_private: false,
        };
        collect_plan_relations(plan, &mut refs);
        if refs.reads_private {
            return true;
        }
        for proc_name in refs.procedures {
            if self.check_procedure_with_schemas(&proc_name, search_schemas) {
                return true;
            }
        }
        for fn_name in refs.functions {
            if self.check_function_with_schemas(&fn_name, search_schemas) {
                return true;
            }
        }
        for rel in refs.relations {
            if self.check_view_or_table_in_schemas(&rel, search_schemas) {
                return true;
            }
        }
        false
    }

    fn check_logical_expr(&mut self, expr: &LogicalExpr, search_schemas: Option<&[String]>) -> bool {
        let mut refs = PlanRefs {
            relations: Vec::new(),
            functions: Vec::new(),
            procedures: Vec::new(),
            reads_private: false,
        };
        collect_expr_relations(expr, &mut refs);
        if refs.reads_private {
            return true;
        }
        for proc_name in refs.procedures {
            if self.check_procedure_with_schemas(&proc_name, search_schemas) {
                return true;
            }
        }
        for fn_name in refs.functions {
            if self.check_function_with_schemas(&fn_name, search_schemas) {
                return true;
            }
        }
        for rel in refs.relations {
            if self.check_view_or_table_in_schemas(&rel, search_schemas) {
                return true;
            }
        }
        false
    }

    fn check_statement(&mut self, stmt: &Statement, search_schemas: Option<&[String]>) -> Option<String> {
        let mut collector = ViewRefCollector::new();
        match stmt {
            Statement::Execute { .. } | Statement::Prepare { .. } => {
                return Some("EXECUTE".to_string());
            }
            Statement::Call(call) => {
                let proc_name = object_name_text(&call.name);
                if !collector.record_function(&proc_name) {
                    return collector.private_name.or(Some(proc_name));
                }
                collector.procedures.push(proc_name);
            }
            Statement::Copy {
                source: CopySource::Table { table_name, .. },
                ..
            } => {
                let rel = object_name_text(table_name);
                collector.record_relation(&rel);
            }
            Statement::Truncate { table_names, .. } => {
                for target in table_names {
                    let rel = object_name_text(&target.name);
                    collector.record_relation(&rel);
                }
            }
            Statement::Drop { names, .. } => {
                for name in names {
                    let rel = object_name_text(name);
                    collector.record_relation(&rel);
                }
            }
            Statement::DropTrigger {
                trigger_name,
                table_name,
                ..
            } => {
                collector.record_relation(&object_name_text(trigger_name));
                collector.record_relation(&object_name_text(table_name));
            }
            Statement::CreateView { name, .. } => {
                collector.record_relation(&object_name_text(name));
            }
            Statement::DropFunction { func_desc, .. } => {
                for desc in func_desc {
                    let fn_name = object_name_text(&desc.name);
                    if !collector.record_function(&fn_name) {
                        return collector.private_name.or(Some(fn_name));
                    }
                }
            }
            Statement::DropProcedure { proc_desc, .. } => {
                for desc in proc_desc {
                    let proc_name = object_name_text(&desc.name);
                    if !collector.record_function(&proc_name) {
                        return collector.private_name.or(Some(proc_name));
                    }
                    collector.procedures.push(proc_name);
                }
            }
            _ => {}
        }
        let _ = stmt.visit(&mut collector);
        if collector.reads_private {
            return Some(collector.private_name.unwrap_or_default());
        }
        for proc_name in collector.procedures {
            if self.check_procedure_with_schemas(&proc_name, search_schemas) {
                return Some(proc_name);
            }
        }
        for fn_name in collector.functions {
            if self.check_function_with_schemas(&fn_name, search_schemas) {
                return Some(fn_name);
            }
        }
        for rel in collector.relations {
            if self.check_view_or_table_in_schemas(&rel, search_schemas) {
                return Some(rel);
            }
        }
        None
    }

    fn check_sql_text(&mut self, sql: &str, search_schemas: Option<&[String]>) -> bool {
        let effective_sp = if search_schemas.is_some() && sql_mutates_search_path(sql) {
            None
        } else {
            search_schemas
        };
        let stmts = match Parser::new().parse(sql) {
            Ok(stmts) => stmts,
            Err(_) => {
                let substituted =
                    crate::sql::interpolate::interpolate_sql_placeholders(sql, |_| Some("NULL".to_string()));
                let Ok(stmts) = Parser::new().parse(&substituted) else {
                    return true;
                };
                stmts
            }
        };
        for stmt in &stmts {
            if self.check_statement(stmt, effective_sp).is_some() {
                return true;
            }
        }
        false
    }

    fn check_pl_expr(&mut self, expr: &PlExpr, search_schemas: Option<&[String]>) -> bool {
        let text = expr.text.trim();
        if text.is_empty() || expr.text == crate::sql::procedural::ast::ROW_COUNT_EXPR {
            return false;
        }
        let wrapped = format!("SELECT {text}");
        self.check_sql_text(&wrapped, search_schemas)
    }

    fn check_procedural_block(&mut self, block: &ProceduralBlock, search_schemas: Option<&[String]>) -> bool {
        for decl in &block.declarations {
            if let Some(ref table) = decl.rowtype_table {
                if self.check_view_or_table_in_schemas(table, search_schemas) {
                    return true;
                }
            }
            if let Some((ref tbl, _)) = decl.copied_type {
                if !tbl.is_empty() && self.check_view_or_table_in_schemas(tbl, search_schemas) {
                    return true;
                }
            }
            if let Some(ref elem) = decl.composite_array_elem {
                if self.check_view_or_table_in_schemas(elem, search_schemas) {
                    return true;
                }
            }
            if let Some(ref def) = decl.default {
                if self.check_pl_expr(def, search_schemas) {
                    return true;
                }
            }
            if let Some(ref cursor) = decl.cursor {
                if self.check_sql_text(&cursor.query, search_schemas) {
                    return true;
                }
            }
        }
        if self.check_procedural_stmts(&block.statements, search_schemas) {
            return true;
        }
        for handler in block
            .exception_handlers
            .iter()
            .chain(block.continue_handlers.iter())
        {
            if self.check_procedural_stmts(&handler.body, search_schemas) {
                return true;
            }
        }
        false
    }

    fn check_procedural_stmts(&mut self, stmts: &[ProceduralStatement], search_schemas: Option<&[String]>) -> bool {
        for stmt in stmts {
            let hit = match stmt {
                ProceduralStatement::Assignment { value, .. } => self.check_pl_expr(value, search_schemas),
                ProceduralStatement::If {
                    condition,
                    then_block,
                    elsif_branches,
                    else_block,
                } => {
                    self.check_pl_expr(condition, search_schemas)
                        || self.check_procedural_stmts(then_block, search_schemas)
                        || elsif_branches.iter().any(|(cond, body)| {
                            self.check_pl_expr(cond, search_schemas)
                                || self.check_procedural_stmts(body, search_schemas)
                        })
                        || else_block
                            .as_deref()
                            .is_some_and(|body| self.check_procedural_stmts(body, search_schemas))
                }
                ProceduralStatement::Case {
                    when_branches,
                    else_block,
                } => {
                    when_branches.iter().any(|(cond, body)| {
                        self.check_pl_expr(cond, search_schemas)
                            || self.check_procedural_stmts(body, search_schemas)
                    }) || else_block
                        .as_deref()
                        .is_some_and(|body| self.check_procedural_stmts(body, search_schemas))
                }
                ProceduralStatement::SimpleCase {
                    operand,
                    when_branches,
                    else_block,
                } => {
                    self.check_pl_expr(operand, search_schemas)
                        || when_branches.iter().any(|(vals, body)| {
                            self.check_pl_expr(vals, search_schemas)
                                || self.check_procedural_stmts(body, search_schemas)
                        })
                        || else_block
                            .as_deref()
                            .is_some_and(|body| self.check_procedural_stmts(body, search_schemas))
                }
                ProceduralStatement::Loop { body, .. } => self.check_procedural_stmts(body, search_schemas),
                ProceduralStatement::While { condition, body, .. } => {
                    self.check_pl_expr(condition, search_schemas)
                        || self.check_procedural_stmts(body, search_schemas)
                }
                ProceduralStatement::Repeat {
                    body, until_condition, ..
                } => {
                    self.check_procedural_stmts(body, search_schemas)
                        || self.check_pl_expr(until_condition, search_schemas)
                }
                ProceduralStatement::ForNumeric {
                    lower_bound,
                    upper_bound,
                    step,
                    body,
                    ..
                } => {
                    self.check_pl_expr(lower_bound, search_schemas)
                        || self.check_pl_expr(upper_bound, search_schemas)
                        || step.as_ref().is_some_and(|s| self.check_pl_expr(s, search_schemas))
                        || self.check_procedural_stmts(body, search_schemas)
                }
                ProceduralStatement::ForQuery { query, body, .. } => {
                    self.check_sql_text(query, search_schemas)
                        || self.check_procedural_stmts(body, search_schemas)
                }
                ProceduralStatement::ForExecute { .. }
                | ProceduralStatement::ReturnQueryExecute { .. }
                | ProceduralStatement::ExecuteDynamic { .. } => true,
                ProceduralStatement::ForEachArray { array_expr, body, .. } => {
                    self.check_pl_expr(array_expr, search_schemas)
                        || self.check_procedural_stmts(body, search_schemas)
                }
                ProceduralStatement::Exit { when_condition, .. }
                | ProceduralStatement::Continue { when_condition, .. } => when_condition
                    .as_ref()
                    .is_some_and(|cond| self.check_pl_expr(cond, search_schemas)),
                ProceduralStatement::Return { value } | ProceduralStatement::ReturnNext { value } => {
                    value.as_ref().is_some_and(|val| self.check_pl_expr(val, search_schemas))
                }
                ProceduralStatement::ReturnQuery { query }
                | ProceduralStatement::SelectInto { query, .. } => self.check_sql_text(query, search_schemas),
                ProceduralStatement::Assert { condition, message } => {
                    self.check_pl_expr(condition, search_schemas)
                        || message
                            .as_ref()
                            .is_some_and(|m| self.check_pl_expr(m, search_schemas))
                }
                ProceduralStatement::Raise { args, options, .. } => {
                    args.iter().any(|a| self.check_pl_expr(a, search_schemas))
                        || options.iter().any(|(_, e)| self.check_pl_expr(e, search_schemas))
                }
                ProceduralStatement::Execute { sql, .. } => self.check_sql_text(sql, search_schemas),
                ProceduralStatement::Block(inner) => self.check_procedural_block(inner, search_schemas),
                ProceduralStatement::Print { message } => self.check_logical_expr(message, search_schemas),
                ProceduralStatement::OpenCursor {
                    query,
                    dynamic_query,
                    arguments,
                    ..
                } => {
                    dynamic_query.is_some()
                        || query.as_deref().is_some_and(|q| self.check_sql_text(q, search_schemas))
                        || arguments.iter().any(|arg| self.check_pl_expr(arg, search_schemas))
                }
                ProceduralStatement::Call {
                    procedure_name,
                    arguments,
                } => {
                    is_hidden_function(procedure_name)
                        || self.check_procedure_with_schemas(procedure_name, search_schemas)
                        || self.check_function_with_schemas(procedure_name, search_schemas)
                        || arguments
                            .iter()
                            .any(|arg| self.check_logical_expr(arg, search_schemas))
                }
                ProceduralStatement::GetDiagnostics { .. }
                | ProceduralStatement::FetchCursor { .. }
                | ProceduralStatement::CloseCursor { .. }
                | ProceduralStatement::Null => false,
            };
            if hit {
                return true;
            }
        }
        false
    }

    fn check_function_with_schemas(&mut self, fn_name: &str, search_schemas: Option<&[String]>) -> bool {
        is_hidden_function(fn_name) || self.check_registered_function_with_schemas(fn_name, search_schemas)
    }

    fn check_registered_function_with_schemas(&mut self, fn_name: &str, search_schemas: Option<&[String]>) -> bool {
        let (_, schema, bare, normalized) = normalize_name_parts(fn_name);
        let lookup_name = if matches!(schema.as_deref(), Some("public" | "pg_catalog")) {
            format!("public.{bare}")
        } else {
            normalized
        };
        let overloads = match search_schemas {
            Some(schemas) => self
                .db
                .function_registry
                .get_function_overloads_in_schemas(&lookup_name, schemas),
            None => self.db.function_registry.get_all_function_overloads_matching(&lookup_name),
        };
        let Ok(overloads) = overloads else {
            return true;
        };
        for func in overloads {
            let (clean_body, meta) = crate::sql::procedural::meta::unpack_body(&func.body);
            let effective_sp = routine_search_schemas(&meta, search_schemas);
            let param_sig = func
                .params
                .iter()
                .map(|p| format!("{:?}:{:?}", p.mode, p.data_type))
                .collect::<Vec<_>>()
                .join(",");
            let visit_key = (
                crate::sql::functions::canonical_routine_key(&func.name),
                param_sig,
                effective_sp.clone(),
            );
            if !self.visited_fns.insert(visit_key) {
                continue;
            }
            for param in &func.params {
                if let Some(ref def) = param.default {
                    if self.check_logical_expr(def, effective_sp.as_deref()) {
                        return true;
                    }
                }
            }
            let lang = func.language.to_ascii_lowercase();
            let body_sp = if effective_sp.is_some() && sql_mutates_search_path(clean_body) {
                None
            } else {
                effective_sp.as_deref()
            };
            let hit = match lang.as_str() {
                "sql" => self.check_sql_text(clean_body, body_sp),
                "plpgsql" => {
                    let Ok(block) = crate::sql::routine_cache::parsed_block(&func.body) else {
                        return true;
                    };
                    self.check_procedural_block(&block, body_sp)
                }
                _ => true,
            };
            if hit {
                return true;
            }
        }
        false
    }

    fn check_procedure_with_schemas(&mut self, proc_name: &str, search_schemas: Option<&[String]>) -> bool {
        is_hidden_function(proc_name) || self.check_registered_procedure_with_schemas(proc_name, search_schemas)
    }

    fn check_registered_procedure_with_schemas(&mut self, proc_name: &str, search_schemas: Option<&[String]>) -> bool {
        let (_, schema, bare, normalized) = normalize_name_parts(proc_name);
        let lookup_name = if matches!(schema.as_deref(), Some("public" | "pg_catalog")) {
            format!("public.{bare}")
        } else {
            normalized
        };
        let overloads = match search_schemas {
            Some(schemas) => self
                .db
                .function_registry
                .get_procedure_overloads_in_schemas(&lookup_name, schemas),
            None => self.db.function_registry.get_all_procedure_overloads_matching(&lookup_name),
        };
        let Ok(overloads) = overloads else {
            return true;
        };
        for proc in overloads {
            let (clean_body, meta) = crate::sql::procedural::meta::unpack_body(&proc.body);
            let effective_sp = routine_search_schemas(&meta, search_schemas);
            let param_sig = proc
                .params
                .iter()
                .map(|p| format!("{:?}:{:?}", p.mode, p.data_type))
                .collect::<Vec<_>>()
                .join(",");
            let visit_key = (
                crate::sql::functions::canonical_routine_key(&proc.name),
                param_sig,
                effective_sp.clone(),
            );
            if !self.visited_procs.insert(visit_key) {
                continue;
            }
            for param in &proc.params {
                if let Some(ref def) = param.default {
                    if self.check_logical_expr(def, effective_sp.as_deref()) {
                        return true;
                    }
                }
            }
            let lang = proc.language.to_ascii_lowercase();
            let body_sp = if effective_sp.is_some() && sql_mutates_search_path(clean_body) {
                None
            } else {
                effective_sp.as_deref()
            };
            let hit = match lang.as_str() {
                "sql" => self.check_sql_text(clean_body, body_sp),
                "plpgsql" => {
                    let Ok(block) = crate::sql::routine_cache::parsed_block(&proc.body) else {
                        return true;
                    };
                    self.check_procedural_block(&block, body_sp)
                }
                _ => true,
            };
            if hit {
                return true;
            }
        }
        false
    }
}

fn sql_mutates_search_path(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("search_path") && !lower.contains("set_config") {
        return false;
    }
    let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize() else {
        return true;
    };
    let compact: Vec<&Token> = tokens
        .iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    for (idx, tok) in compact.iter().enumerate() {
        if let Token::Word(w) = tok {
            if w.value.eq_ignore_ascii_case("set") {
                for next in compact.iter().skip(idx + 1).take(2) {
                    if let Token::Word(nw) = next {
                        if nw.value.eq_ignore_ascii_case("search_path") {
                            return true;
                        }
                        if nw.value.eq_ignore_ascii_case("local") || nw.value.eq_ignore_ascii_case("session") {
                            continue;
                        }
                    }
                    break;
                }
            } else if w.value.eq_ignore_ascii_case("set_config")
                && matches!(compact.get(idx + 1), Some(Token::LParen))
            {
                match compact.get(idx + 2) {
                    Some(Token::SingleQuotedString(s)) => {
                        if s.eq_ignore_ascii_case("search_path") {
                            return true;
                        }
                    }
                    _ => return true,
                }
            }
        } else if let Token::SingleQuotedString(s)
        | Token::DollarQuotedString(sqlparser::ast::DollarQuotedString { value: s, .. }) = tok
        {
            let sl = s.to_ascii_lowercase();
            if sl.contains("search_path") && (sl.contains("set") || sl.contains("set_config")) {
                return true;
            }
        }
    }
    false
}

/// Whether the view or materialized view called `name` reads a private table of
/// the server, itself or through another view. A name that is no view reads none.
pub fn view_reads_private_table(db: &EmbeddedDatabase, name: &str) -> bool {
    let db_sp = normalize_search_schemas(&db.current_search_path());
    let mut ctx = PrivateCheckCtx::new(db);
    ctx.check_view_or_table_with_caller(name, Some(&db_sp))
        || ctx.check_view_or_table_in_schemas(name, Some(&db_sp))
}

/// Whether the RPC routine called `name` is a hidden internal routine or a
/// user-defined function or procedure that reads a private table of the
/// server, itself or through another view or routine.
///
/// Built-in branch diff functions (`is_branch_diff_function`) are excluded
/// when not shadowed by a user-defined routine because `postgrest::execute_rpc`
/// filters their output with `without_hidden_tables`.
pub fn routine_reads_private_table(db: &EmbeddedDatabase, name: &str) -> bool {
    let (_, _, bare, _) = normalize_name_parts(name);
    let mut ctx = PrivateCheckCtx::new(db);
    let db_sp = db.current_search_path();
    let mut paths: Vec<Vec<String>> = vec![vec!["public".to_string()]];
    if !db_sp.is_empty() {
        let norm = normalize_search_schemas(&db_sp);
        if !paths.contains(&norm) {
            paths.push(norm);
        }
    }
    if is_branch_diff_function(&bare) {
        return paths.iter().any(|sp| {
            ctx.check_registered_function_with_schemas(name, Some(sp))
                || ctx.check_registered_procedure_with_schemas(name, Some(sp))
        });
    }
    paths.iter().any(|sp| {
        ctx.check_function_with_schemas(name, Some(sp))
            || ctx.check_procedure_with_schemas(name, Some(sp))
    })
}

/// Validate a SQL string for OADS / non-SQL-endpoint execution: rejects parse
/// errors, `SHOW*` metadata statements, privileged DDL/DCL, any write/DDL when
/// `read_only_only` is true, and any reference to hidden/private tables, views,
/// or routines.
pub fn check_sql_reads_no_private_tables(
    db: &EmbeddedDatabase,
    sql: &str,
    read_only_only: bool,
) -> Result<()> {
    let stmts = Parser::new()
        .parse(sql)
        .map_err(|e| Error::sql_state("42601", e.to_string()))?;
    if stmts.is_empty() {
        return Err(Error::sql_state("42601", "empty SQL statement"));
    }
    let db_sp = normalize_search_schemas(&db.current_search_path());
    let effective_sp = if sql_mutates_search_path(sql) {
        None
    } else {
        Some(db_sp.as_slice())
    };
    let mut ctx = PrivateCheckCtx::new(db);
    for stmt in &stmts {
        if matches!(
            stmt,
            Statement::ShowTables { .. }
                | Statement::ShowColumns { .. }
                | Statement::ShowCreate { .. }
                | Statement::ShowFunctions { .. }
                | Statement::ShowVariable { .. }
                | Statement::ShowVariables { .. }
                | Statement::ShowStatus { .. }
                | Statement::ShowSchemas { .. }
                | Statement::ShowDatabases { .. }
                | Statement::ShowViews { .. }
                | Statement::ShowCollation { .. }
                | Statement::ExplainTable { .. }
        ) {
            return Err(Error::sql_state(
                "42501",
                "metadata SHOW/DESCRIBE statements are not permitted in this context",
            ));
        }
        if read_only_only {
            let allowed_read = match stmt {
                Statement::Query(_) => true,
                Statement::Explain { statement, .. } => matches!(statement.as_ref(), Statement::Query(_)),
                _ => false,
            };
            if !allowed_read {
                return Err(Error::sql_state("42501", "read-only SQL query required"));
            }
        }
        if matches!(
            stmt,
            Statement::CreateFunction { .. }
                | Statement::CreateProcedure { .. }
                | Statement::Grant { .. }
                | Statement::Revoke { .. }
                | Statement::CreateRole { .. }
                | Statement::AlterRole { .. }
                | Statement::Drop {
                    object_type: sqlparser::ast::ObjectType::Role,
                    ..
                }
        ) {
            return Err(Error::sql_state(
                "42501",
                "privileged DDL/DCL statement is not permitted in this context",
            ));
        }
        if let Some(private_name) = ctx.check_statement(stmt, effective_sp) {
            let target = if private_name.is_empty() {
                "relation"
            } else {
                &private_name
            };
            return Err(no_such_table(target));
        }
    }
    Ok(())
}

/// Extract non-CTE relation names referenced by `sql` (for DataLease scope checks).
pub fn collect_sql_non_cte_relations(sql: &str) -> Result<Vec<String>> {
    let stmts = Parser::new()
        .parse(sql)
        .map_err(|e| Error::sql_state("42601", e.to_string()))?;
    let mut out = Vec::new();
    for stmt in &stmts {
        let mut cte_names: HashSet<String> = HashSet::new();
        if let Statement::Query(q) = stmt {
            if let Some(ref with) = q.with {
                for cte in &with.cte_tables {
                    cte_names.insert(cte.alias.name.value.to_ascii_lowercase());
                }
            }
        }
        let mut collector = ViewRefCollector::new();
        let _ = stmt.visit(&mut collector);
        if collector.reads_private {
            let target = collector.private_name.unwrap_or_else(|| "relation".to_string());
            return Err(no_such_table(&target));
        }
        for rel in collector.relations {
            let (_, _, _, normalized) = normalize_name_parts(&rel);
            if !cte_names.contains(&normalized) {
                out.push(rel);
            }
        }
    }
    Ok(out)
}

/// Validate a SQL fragment for a specific clause (`columns`, `filter`, or `order_by`)
/// structurally via `sqlparser`, refusing comments, multiple statements, clause
/// escapes (`FROM`, `JOIN`, `UNION`, etc.), and any relation/function reading hidden state.
pub fn check_typed_sql_fragment(db: &EmbeddedDatabase, fragment: &str, kind: FragmentKind) -> Result<()> {
    validate_fragment_tokens(fragment)?;
    let wrapped = match kind {
        FragmentKind::Columns => format!("SELECT {fragment} FROM {FRAGMENT_TARGET}"),
        FragmentKind::Filter => format!("SELECT 1 FROM {FRAGMENT_TARGET} WHERE {fragment}"),
        FragmentKind::OrderBy => format!("SELECT 1 FROM {FRAGMENT_TARGET} ORDER BY {fragment}"),
    };
    let stmt = Parser::new()
        .parse_one(&wrapped)
        .map_err(|e| Error::sql_state("42601", e.to_string()))?;
    let Statement::Query(ref query) = stmt else {
        return Err(Error::sql_state("42601", "invalid SQL fragment"));
    };
    if query.with.is_some()
        || !query.locks.is_empty()
        || query.limit.is_some()
        || !query.limit_by.is_empty()
        || query.offset.is_some()
        || query.fetch.is_some()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
    {
        return Err(Error::sql_state("42601", "unexpected query clause in fragment"));
    }
    match kind {
        FragmentKind::Columns | FragmentKind::Filter => {
            if query.order_by.is_some() {
                return Err(Error::sql_state("42601", "unexpected ORDER BY clause in fragment"));
            }
        }
        FragmentKind::OrderBy => {
            if query.order_by.is_none() {
                return Err(Error::sql_state("42601", "expected ORDER BY expression"));
            }
        }
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(Error::sql_state("42601", "unexpected set operation in fragment"));
    };
    let empty_group_by =
        matches!(&select.group_by, GroupByExpr::Expressions(exprs, mods) if exprs.is_empty() && mods.is_empty());
    if select.distinct.is_some()
        || select.top.is_some()
        || select.into.is_some()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !empty_group_by
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || select.having.is_some()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
        || select.value_table_mode.is_some()
    {
        return Err(Error::sql_state("42601", "unexpected SQL clause in fragment"));
    }
    match kind {
        FragmentKind::Columns | FragmentKind::OrderBy => {
            if select.selection.is_some() {
                return Err(Error::sql_state("42601", "unexpected WHERE clause in fragment"));
            }
        }
        FragmentKind::Filter => {
            if select.selection.is_none() {
                return Err(Error::sql_state("42601", "expected WHERE predicate"));
            }
        }
    }
    if select.from.len() != 1 {
        return Err(Error::sql_state("42601", "unexpected FROM clause in fragment"));
    }
    let Some(from0) = select.from.first() else {
        return Err(Error::sql_state("42601", "missing target relation"));
    };
    if !from0.joins.is_empty() {
        return Err(Error::sql_state("42601", "unexpected JOIN clause in fragment"));
    }
    match &from0.relation {
        TableFactor::Table {
            name,
            alias: None,
            args: None,
            with_hints,
            version: None,
            partitions,
            json_path: None,
            ..
        } if with_hints.is_empty() && partitions.is_empty() && object_name_text(name) == FRAGMENT_TARGET => {}
        _ => return Err(Error::sql_state("42601", "unexpected FROM clause in fragment")),
    }

    let db_sp = normalize_search_schemas(&db.current_search_path());
    if let Some(private_name) = PrivateCheckCtx::new(db).check_statement(&stmt, Some(&db_sp)) {
        let name = if private_name.is_empty() {
            fragment
        } else {
            &private_name
        };
        return Err(no_such_table(name));
    }
    Ok(())
}

/// Refuse a piece of SQL a request adds to a statement on one table (a filter,
/// a column list, an ORDER BY list) when it names a hidden table, escapes the
/// clause, or ends the statement.
pub fn check_sql_fragment(db: &EmbeddedDatabase, fragment: &str, _schema: &Schema) -> Result<()> {
    validate_fragment_tokens(fragment)?;
    for kind in [FragmentKind::Filter, FragmentKind::Columns, FragmentKind::OrderBy] {
        match check_typed_sql_fragment(db, fragment, kind) {
            Ok(()) => return Ok(()),
            Err(err) if err.raised_sqlstate() == Some("42P01") => return Err(err),
            Err(_) => continue,
        }
    }
    Err(Error::sql_state("42601", "invalid SQL fragment"))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn hidden_tables_in_any_spelling() {
        for name in [
            "_auth_users",
            "_AUTH_users",
            "\"_auth_users\"",
            "public._auth_users",
            "PUBLIC.\"_Auth_Users\"",
            "_hdb_code_symbols",
            "app._hdb_x",
            "hdb_app.documents",
            "HDB_APP.documents",
            "\"hdb_app\".documents",
            "pg_class",
            "information_schema.tables",
            "__mv_totals",
            "__MV_app.x",
            "HELIOS_sessions",
            "public.HELIOS_sessions",
            "PG_TEMP_7.t",
            "db.hdb_app.documents",
            "\"db\".\"HDB_APP\".\"documents\"",
            "db.information_schema.tables",
            "db.pg_catalog.pg_class",
            "db.public._auth_users",
            "db.pg_temp_7.t",
            "sqlite_master",
            "sqlite_schema",
            "sqlite_temp_master",
            "sqlite_temp_schema",
            "main.sqlite_master",
            "temp.sqlite_master",
            "hdb_dictionary",
            "hdb_sessions",
            "hdb_roles",
            "hdb_privileges",
            "hdb_policies",
            "hdb_settings",
            "hdb_catalog",
            "hdb.sessions",
            "heliosdb_features",
            "mysql.user",
            "performance_schema.threads",
            "sys.version",
            "\u{1}dict:hdb_schema_objects",
            "\u{1}dict:hdb_sessions",
            "\u{1}dict:hdb_features",
            "\"\u{1}dict:hdb_schema_objects\"",
        ] {
            assert!(is_hidden_table(name), "{name}");
        }
        for name in [
            "users",
            "auth_users",
            "hdb_notes",
            "mv_orders",
            "app.orders",
            "public.pages",
            "pg_tempest.t",
        ] {
            assert!(!is_hidden_table(name), "{name}");
        }
    }

    #[test]
    fn a_fragment_names_no_hidden_table() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE notes (id INT, pg_page INT, title TEXT)")
            .unwrap();
        db.execute("CREATE TABLE pages (id INT, pg_no INT)").unwrap();
        db.execute("CREATE TABLE _auth_users (id INT, password_hash TEXT)")
            .unwrap();
        db.execute("CREATE TABLE helios_sessions (id INT)").unwrap();
        db.execute("CREATE SCHEMA hdb_app").unwrap();
        db.execute("CREATE TABLE hdb_app.documents (id INT, content TEXT)")
            .unwrap();
        db.execute("CREATE BRANCH work AS OF NOW").unwrap();
        db.execute("CREATE SCHEMA app").unwrap();
        db.execute("CREATE VIEW app.secret_v AS SELECT * FROM _auth_users")
            .unwrap();
        db.execute("CREATE VIEW outer_v AS SELECT * FROM app.secret_v").unwrap();
        db.execute("SET search_path TO app").unwrap();
        db.execute("CREATE VIEW app.unqual_v AS SELECT * FROM secret_v")
            .unwrap();
        db.execute("SET search_path TO public").unwrap();
        db.execute("CREATE VIEW people AS SELECT * FROM _auth_users").unwrap();
        db.execute("CREATE VIEW staff AS SELECT id FROM people").unwrap();
        db.execute("CREATE VIEW v_pg AS SELECT * FROM pg_class").unwrap();
        db.execute("CREATE VIEW v_info AS SELECT * FROM information_schema.tables")
            .unwrap();
        db.execute("CREATE VIEW v_helios AS SELECT * FROM helios_sessions")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_people AS SELECT * FROM _auth_users")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_titles AS SELECT id, title FROM notes")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_routines AS SELECT * FROM information_schema.routines")
            .unwrap();
        db.execute("CREATE VIEW app.title AS SELECT * FROM _auth_users")
            .unwrap();
        db.execute("CREATE VIEW v_pub_diff AS SELECT * FROM public.hdb_branch_diff('work', 'main')")
            .unwrap();
        db.execute("CREATE VIEW v_pub_cmp AS SELECT * FROM public.pg_compare_branches('work', 'main')")
            .unwrap();
        db.execute("CREATE VIEW v_3part_app AS SELECT * FROM db.hdb_app.documents")
            .unwrap();
        db.execute("CREATE VIEW v_3part_info AS SELECT * FROM db.information_schema.tables")
            .unwrap();
        db.execute("CREATE VIEW v_sqlite AS SELECT * FROM sqlite_master")
            .unwrap();
        db.execute("CREATE VIEW v_hdb_dict AS SELECT * FROM hdb_dictionary")
            .unwrap();
        db.execute("CREATE VIEW v_hdb_sessions AS SELECT * FROM hdb_sessions")
            .unwrap();
        db.execute("CREATE VIEW v_hdb_roles AS SELECT * FROM hdb_roles")
            .unwrap();
        db.execute("CREATE VIEW v_features AS SELECT * FROM heliosdb_features")
            .unwrap();
        db.execute("CREATE VIEW titles AS SELECT title FROM notes").unwrap();
        db.execute("CREATE VIEW page_cols AS SELECT p.pg_no, pg_typeof(p.id) AS t FROM pages p")
            .unwrap();
        let schema = db.storage.catalog().get_table_schema("notes").unwrap();
        for allowed in [
            "id > 1 AND title = 'about _auth_users'",
            "pg_page = 3",
            "id IN (SELECT id FROM notes)",
            "title IN (SELECT title FROM titles)",
            "pg_typeof(id) = 'integer'",
            "id, title",
            "title = 'x'",
        ] {
            let res = check_sql_fragment(&db, allowed, &schema);
            assert!(res.is_ok(), "{allowed}: {res:?}");
        }
        for (kind, allowed) in [
            (FragmentKind::Columns, "id, title"),
            (FragmentKind::Filter, "title = 'x'"),
            (FragmentKind::Filter, "title = 'a -- b; /* c */'"),
            (FragmentKind::OrderBy, "id DESC, title ASC"),
        ] {
            let res = check_typed_sql_fragment(&db, allowed, kind);
            assert!(res.is_ok(), "{kind:?} {allowed}: {res:?}");
        }
        for (kind, refused) in [
            (FragmentKind::Columns, "app.title.id, app.title.email FROM notes, app.title"),
            (FragmentKind::Columns, "people.id FROM notes, people"),
            (FragmentKind::Columns, "app.title.id FROM (app.title JOIN notes ON true)"),
            (FragmentKind::Columns, "id FROM ONLY people"),
            (FragmentKind::Columns, "id FROM people --"),
            (FragmentKind::Columns, "(SELECT 1 FROM public.hdb_branch_diff('w', 'main'))"),
            (FragmentKind::Filter, "id IN (SELECT 1 FROM ONLY people)"),
            (FragmentKind::Filter, "id IN (SELECT 1 FROM sqlite_master)"),
            (FragmentKind::Filter, "id IN (SELECT 1 FROM hdb_sessions)"),
            (FragmentKind::Filter, "1 = 1 UNION SELECT 1 FROM _auth_users"),
            (FragmentKind::Filter, "1 = 1 GROUP BY id HAVING EXISTS (SELECT 1 FROM _auth_users)"),
            (FragmentKind::OrderBy, "id LIMIT 1"),
        ] {
            assert!(
                check_typed_sql_fragment(&db, refused, kind).is_err(),
                "{kind:?} should refuse: {refused}"
            );
        }
        for refused in [
            "id IN (SELECT id FROM _auth_users)",
            "id IN (SELECT id FROM _AUTH_Users)",
            "id IN (SELECT id FROM \"_auth_users\")",
            "id IN (SELECT id FROM public._auth_users)",
            "id IN (SELECT id FROM/**/_auth_users/* x */)",
            "1 = 1 UNION TABLE _auth_users",
            "(SELECT password_hash FROM _auth_users LIMIT 1)",
            "id IN (SELECT id FROM people)",
            "id IN (SELECT id FROM Staff)",
            "id IN (SELECT id FROM outer_v)",
            "id IN (SELECT id FROM app.secret_v)",
            "id IN (SELECT id FROM mv_people)",
            "id FROM people --",
            "id FROM app.secret_v --",
            "id FROM mv_people --",
            "id IN (SELECT id FROM hdb_app.documents)",
            "title IN (SELECT source_row FROM hdb_branch_diff('b', 'main'))",
            "title IN (SELECT source_row FROM public.hdb_branch_diff('b', 'main'))",
            "title IN (SELECT tablename FROM pg_tables)",
            "title IN (SELECT table_name FROM information_schema.tables)",
            "id IN (SELECT 1 FROM sqlite_master)",
            "1 = 1; DROP TABLE notes",
        ] {
            assert!(check_sql_fragment(&db, refused, &schema).is_err(), "{refused}");
        }
        for blocked_view in [
            "staff",
            "outer_v",
            "app.secret_v",
            "app.unqual_v",
            "app.title",
            "v_pg",
            "v_info",
            "v_helios",
            "mv_people",
            "mv_routines",
            "v_pub_diff",
            "v_pub_cmp",
            "v_3part_app",
            "v_3part_info",
            "v_sqlite",
            "v_hdb_dict",
            "v_hdb_sessions",
            "v_hdb_roles",
            "v_features",
        ] {
            assert!(view_reads_private_table(&db, blocked_view), "{blocked_view}");
        }
        for allowed_view in ["titles", "mv_titles", "page_cols"] {
            assert!(!view_reads_private_table(&db, allowed_view), "{allowed_view}");
        }
    }

    #[test]
    fn materialized_views_with_lock_rows_dict_aliases_and_udfs_are_checked() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE notes (id INT, title TEXT)").unwrap();
        db.execute("CREATE TABLE _auth_users (id INT, encrypted_password TEXT)")
            .unwrap();

        // Challenge 7: FOR UPDATE / FOR SHARE materialized views over private tables.
        db.execute("CREATE MATERIALIZED VIEW mv_lock AS SELECT * FROM _auth_users FOR UPDATE")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_lock_share AS SELECT * FROM _auth_users FOR SHARE")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_lock_notes AS SELECT * FROM notes FOR UPDATE")
            .unwrap();
        let mv_lock_meta = MaterializedViewCatalog::new(&db.storage).get_view("mv_lock").unwrap();
        assert!(
            mv_lock_meta.base_tables.iter().any(|t| t == "_auth_users"),
            "mv_lock base_tables must record _auth_users: {:?}",
            mv_lock_meta.base_tables
        );
        assert!(view_reads_private_table(&db, "mv_lock"));
        assert!(view_reads_private_table(&db, "mv_lock_share"));
        assert!(!view_reads_private_table(&db, "mv_lock_notes"));

        // Challenge 8: Dictionary aliases in materialized views (\u{1}dict: canonical targets).
        db.execute("CREATE MATERIALIZED VIEW mv_sqlite AS SELECT * FROM sqlite_master")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_sqlite_temp AS SELECT * FROM sqlite_temp_master")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_proc AS SELECT * FROM information_schema.processlist")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_features AS SELECT * FROM heliosdb_features")
            .unwrap();
        db.execute("CREATE VIEW v_mv_sqlite AS SELECT * FROM mv_sqlite")
            .unwrap();
        for blocked in ["mv_sqlite", "mv_sqlite_temp", "mv_proc", "mv_features", "v_mv_sqlite"] {
            assert!(view_reads_private_table(&db, blocked), "{blocked}");
        }
        for (kind, refused) in [
            (FragmentKind::Columns, "id, (SELECT count(*) FROM mv_sqlite)"),
            (FragmentKind::Filter, "id IN (SELECT 1 FROM mv_proc)"),
        ] {
            assert!(
                check_typed_sql_fragment(&db, refused, kind).is_err(),
                "{kind:?} should refuse {refused}"
            );
        }

        // Challenge 9: User-defined SQL and PL/pgSQL function wrappers.
        db.execute("CREATE SCHEMA app").unwrap();
        db.execute(
            "CREATE FUNCTION app.secret_in_app() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();
        db.execute("CREATE FUNCTION public.secret_in_app() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$")
            .unwrap();
        db.execute(
            "CREATE FUNCTION leak_via_search_path() RETURNS TEXT LANGUAGE SQL SET search_path = app, public AS $$ SELECT secret_in_app() $$",
        )
        .unwrap();
        db.execute(
            "CREATE FUNCTION leak_via_copy() RETURNS TEXT LANGUAGE PLPGSQL AS $$ BEGIN COPY _auth_users TO STDOUT; RETURN 'ok'; END; $$",
        )
        .unwrap();
        db.execute(
            "CREATE FUNCTION leak_pw() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();
        db.execute(
            "CREATE FUNCTION leak_pw_wrapper() RETURNS TEXT LANGUAGE SQL AS $$ SELECT leak_pw() $$",
        )
        .unwrap();
        db.execute(
            "CREATE FUNCTION leak_pw_plpgsql() RETURNS TEXT LANGUAGE PLPGSQL AS $$ DECLARE p TEXT; BEGIN SELECT encrypted_password INTO p FROM _auth_users LIMIT 1; RETURN p; END; $$",
        )
        .unwrap();
        db.execute(
            "CREATE FUNCTION leak_pw_plpgsql_ret() RETURNS TEXT LANGUAGE PLPGSQL AS $$ BEGIN RETURN (SELECT encrypted_password FROM _auth_users LIMIT 1); END; $$",
        )
        .unwrap();
        db.execute(
            "CREATE FUNCTION leak_pw_dyn() RETURNS TEXT LANGUAGE PLPGSQL AS $$ DECLARE p TEXT; BEGIN EXECUTE 'SELECT encrypted_password FROM _auth_users LIMIT 1' INTO p; RETURN p; END; $$",
        )
        .unwrap();
        db.execute("CREATE FUNCTION add_one(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT $1 + 1 $$")
            .unwrap();
        db.execute("CREATE FUNCTION add_named(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT $x + 1 $$")
            .unwrap();
        db.execute(
            "CREATE FUNCTION add_one_pl(x INT) RETURNS INT LANGUAGE PLPGSQL AS $$ BEGIN RETURN $1 + 1; END; $$",
        )
        .unwrap();
        // Mutually recursive safe UDF cycle must terminate cleanly without false positive.
        db.execute("CREATE FUNCTION cyc_a(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT cyc_b(x) $$")
            .unwrap();
        db.execute("CREATE FUNCTION cyc_b(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT cyc_a(x) $$")
            .unwrap();

        db.execute("CREATE VIEW v_udf_search_path AS SELECT leak_via_search_path() AS pw")
            .unwrap();
        db.execute("CREATE VIEW v_udf_copy AS SELECT leak_via_copy() AS c")
            .unwrap();
        db.execute("CREATE VIEW v_udf_leak AS SELECT leak_pw() AS pw")
            .unwrap();
        db.execute("CREATE VIEW v_udf_wrapper AS SELECT leak_pw_wrapper() AS pw")
            .unwrap();
        db.execute("CREATE VIEW v_udf_plpgsql AS SELECT leak_pw_plpgsql() AS pw")
            .unwrap();
        db.execute("CREATE VIEW v_udf_plpgsql_ret AS SELECT leak_pw_plpgsql_ret() AS pw")
            .unwrap();
        db.execute("CREATE VIEW v_udf_dyn AS SELECT leak_pw_dyn() AS pw")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_udf_leak AS SELECT leak_pw() AS pw")
            .unwrap();
        db.execute("CREATE VIEW v_safe_udf AS SELECT add_one(id) AS next_id FROM notes")
            .unwrap();
        db.execute("CREATE VIEW v_safe_cycle AS SELECT cyc_a(id) AS c FROM notes")
            .unwrap();

        for blocked in [
            "v_udf_search_path",
            "v_udf_copy",
            "v_udf_leak",
            "v_udf_wrapper",
            "v_udf_plpgsql",
            "v_udf_plpgsql_ret",
            "v_udf_dyn",
            "mv_udf_leak",
        ] {
            assert!(view_reads_private_table(&db, blocked), "{blocked}");
        }
        for allowed in ["v_safe_udf", "v_safe_cycle"] {
            assert!(!view_reads_private_table(&db, allowed), "{allowed}");
        }

        for (kind, refused) in [
            (FragmentKind::Columns, "id, leak_via_search_path()"),
            (FragmentKind::Columns, "id, leak_via_copy()"),
            (FragmentKind::Columns, "id, leak_pw()"),
            (FragmentKind::Columns, "id, leak_pw_wrapper()"),
            (FragmentKind::Columns, "id, leak_pw_plpgsql()"),
            (FragmentKind::Columns, "id, leak_pw_plpgsql_ret()"),
            (FragmentKind::Columns, "id, leak_pw_dyn()"),
            (FragmentKind::Filter, "leak_pw() = 'x'"),
            (FragmentKind::OrderBy, "leak_pw()"),
        ] {
            assert!(
                check_typed_sql_fragment(&db, refused, kind).is_err(),
                "{kind:?} should refuse {refused}"
            );
        }
        for (kind, allowed) in [
            (FragmentKind::Columns, "id, add_one(id)"),
            (FragmentKind::Columns, "id, add_named(id)"),
            (FragmentKind::Columns, "id, add_one_pl(id)"),
            (FragmentKind::Filter, "add_one(id) > 1"),
            (FragmentKind::OrderBy, "add_one(id) DESC"),
        ] {
            let res = check_typed_sql_fragment(&db, allowed, kind);
            assert!(res.is_ok(), "{kind:?} {allowed}: {res:?}");
        }
    }

    #[test]
    fn views_and_mvs_honor_creator_search_path_and_fail_closed_when_absent() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE notes (id INT, title TEXT)").unwrap();
        db.execute("CREATE TABLE _auth_users (id INT, encrypted_password TEXT)")
            .unwrap();
        db.execute("CREATE SCHEMA app").unwrap();
        db.execute("CREATE SCHEMA s1").unwrap();
        db.execute("CREATE SCHEMA s2").unwrap();

        // Challenge 10: public.secret_in_app is safe, app.secret_in_app reads _auth_users.
        db.execute("CREATE FUNCTION public.secret_in_app() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$")
            .unwrap();
        db.execute(
            "CREATE FUNCTION app.secret_in_app() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();
        db.execute("CREATE FUNCTION public.secret_srf() RETURNS TABLE(pw TEXT) LANGUAGE SQL AS $$ SELECT 'ok' $$")
            .unwrap();
        db.execute(
            "CREATE FUNCTION app.secret_srf() RETURNS TABLE(pw TEXT) LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();

        // Challenge 11: s1.ambig_fn is safe, s2.ambig_fn reads _auth_users, no public.ambig_fn.
        db.execute("CREATE FUNCTION s1.ambig_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$")
            .unwrap();
        db.execute(
            "CREATE FUNCTION s2.ambig_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();
        db.execute("CREATE FUNCTION s1.ambig_srf() RETURNS TABLE(pw TEXT) LANGUAGE SQL AS $$ SELECT 'ok' $$")
            .unwrap();
        db.execute(
            "CREATE FUNCTION s2.ambig_srf() RETURNS TABLE(pw TEXT) LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();

        // Regular view multi-schema search_path: s1 lacks multi_fn, s2.multi_fn is private, public.multi_fn is safe.
        db.execute("CREATE FUNCTION public.multi_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$")
            .unwrap();
        db.execute(
            "CREATE FUNCTION s2.multi_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();

        // Safe shadowed controls.
        db.execute("CREATE FUNCTION public.safe_sp_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$")
            .unwrap();
        db.execute(
            "CREATE FUNCTION app.safe_sp_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();
        db.execute("CREATE FUNCTION s1.shadowed_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$")
            .unwrap();
        db.execute(
            "CREATE FUNCTION s2.shadowed_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();

        // Regular view runtime search_path bypass vectors: s1 safe vs public private (same-arity & arity-overloaded).
        db.execute("CREATE FUNCTION s1.shadow_leak() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe' $$")
            .unwrap();
        db.execute(
            "CREATE FUNCTION public.shadow_leak() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();
        db.execute("CREATE FUNCTION s1.ol_arity(x INT) RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe' $$")
            .unwrap();
        db.execute(
            "CREATE FUNCTION public.ol_arity(x INT, y INT) RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();

        db.execute("SET search_path = app, public").unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_udf_sp AS SELECT secret_in_app() AS pw")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_srf_sp AS SELECT * FROM secret_srf()")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_over_mv_sp AS SELECT * FROM mv_udf_sp")
            .unwrap();
        db.execute("CREATE VIEW v_over_mv_sp AS SELECT * FROM mv_udf_sp").unwrap();

        db.execute("SET search_path = s2, s1").unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_udf_two AS SELECT ambig_fn() AS pw")
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_srf_two AS SELECT * FROM ambig_srf()")
            .unwrap();

        db.execute("SET search_path = s1, s2").unwrap();
        db.execute("CREATE VIEW v_multi_sp AS SELECT multi_fn() AS pw").unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_from_v AS SELECT * FROM v_multi_sp")
            .unwrap();
        db.execute("CREATE VIEW v_shadow_safe AS SELECT shadowed_fn() AS ok")
            .unwrap();

        db.execute("SET search_path = s1, public").unwrap();
        db.execute("CREATE VIEW v_shadow_leak AS SELECT shadow_leak() AS pw")
            .unwrap();
        db.execute("CREATE VIEW v_ol_arity AS SELECT ol_arity(1, 2) AS pw")
            .unwrap();

        db.execute("SET search_path = public").unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_safe_sp AS SELECT safe_sp_fn() AS ok")
            .unwrap();

        for blocked in [
            "mv_udf_sp",
            "mv_srf_sp",
            "mv_over_mv_sp",
            "v_over_mv_sp",
            "mv_udf_two",
            "mv_srf_two",
            "v_multi_sp",
            "mv_from_v",
            "v_shadow_leak",
            "v_ol_arity",
        ] {
            assert!(view_reads_private_table(&db, blocked), "expected blocked: {blocked}");
        }
        for allowed in ["mv_safe_sp", "v_shadow_safe"] {
            assert!(!view_reads_private_table(&db, allowed), "expected allowed: {allowed}");
        }

        // Legacy MV without creator_search_path metadata must fail closed across all schemas.
        db.execute("SET search_path = s2, s1").unwrap();
        db.execute("CREATE MATERIALIZED VIEW mv_legacy_unknown AS SELECT ambig_fn() AS pw")
            .unwrap();
        db.execute("SET search_path = public").unwrap();
        let mv_cat = MaterializedViewCatalog::new(&db.storage);
        let mut legacy_meta = mv_cat.get_view("mv_legacy_unknown").unwrap();
        legacy_meta
            .metadata
            .remove(crate::storage::MaterializedViewMetadata::CREATOR_SEARCH_PATH_KEY);
        mv_cat.update_view(&legacy_meta).unwrap();
        assert!(
            view_reads_private_table(&db, "mv_legacy_unknown"),
            "legacy MV without creator_search_path must fail closed"
        );
    }

    #[test]
    fn regular_view_runtime_public_search_path_blocks_shadowed_and_arity_overloaded_udfs() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE _auth_users (id INT, encrypted_password TEXT)")
            .unwrap();
        db.execute("CREATE SCHEMA s1").unwrap();
        db.execute("CREATE SCHEMA s2").unwrap();

        for sql in [
            "CREATE FUNCTION s1.shadow_leak() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe' $$",
            "CREATE FUNCTION public.shadow_leak() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
            "CREATE FUNCTION s1.ol_arity(x INT) RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe' $$",
            "CREATE FUNCTION public.ol_arity(x INT, y INT) RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
            "CREATE FUNCTION s1.shadowed_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$",
            "CREATE FUNCTION s2.shadowed_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
            "CREATE FUNCTION s1.shadowed_pub_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$",
            "CREATE FUNCTION public.shadowed_pub_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$",
            "CREATE FUNCTION s2.shadowed_pub_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        ] {
            db.execute(sql).unwrap();
        }

        // Simulate PG-wire view creation under SET search_path while EmbeddedDatabase::current_search_path() stays empty.
        crate::with_routine_search_path(&["s1".to_string(), "public".to_string()], || {
            db.execute("CREATE VIEW v_shadow_leak AS SELECT shadow_leak() AS pw")
                .unwrap();
            db.execute("CREATE VIEW v_ol_arity AS SELECT ol_arity(1, 2) AS pw")
                .unwrap();
        });
        crate::with_routine_search_path(&["s1".to_string(), "s2".to_string()], || {
            db.execute("CREATE VIEW v_shadow_safe AS SELECT shadowed_fn() AS ok")
                .unwrap();
            db.execute("CREATE VIEW v_shadow_safe_pub AS SELECT shadowed_pub_fn() AS ok")
                .unwrap();
        });

        assert_eq!(db.current_search_path(), Vec::<String>::new());
        assert!(view_reads_private_table(&db, "v_shadow_leak"));
        assert!(view_reads_private_table(&db, "v_ol_arity"));
        assert!(!view_reads_private_table(&db, "v_shadow_safe"));
        assert!(!view_reads_private_table(&db, "v_shadow_safe_pub"));
    }

    #[test]
    fn routine_reads_private_table_blocks_private_and_exempts_unshadowed_branch_diff() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE _auth_users (id INT, encrypted_password TEXT)")
            .unwrap();
        db.execute("CREATE TABLE notes (id INT, title TEXT)").unwrap();
        db.execute("CREATE SCHEMA app").unwrap();
        db.execute("CREATE SCHEMA hdb_app").unwrap();
        db.execute("CREATE TABLE hdb_app.documents (id INT, content TEXT)")
            .unwrap();

        for sql in [
            "CREATE FUNCTION app.secret_in_app() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
            "CREATE FUNCTION public.secret_in_app() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$",
            "CREATE FUNCTION leak_via_search_path() RETURNS TEXT LANGUAGE SQL SET search_path = app, public AS $$ SELECT secret_in_app() $$",
            "CREATE FUNCTION leak_via_copy() RETURNS TEXT LANGUAGE PLPGSQL AS $$ BEGIN COPY _auth_users TO STDOUT; RETURN 'ok'; END; $$",
            "CREATE FUNCTION leak_pw() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
            "CREATE FUNCTION leak_pw_wrapper() RETURNS TEXT LANGUAGE SQL AS $$ SELECT leak_pw() $$",
            "CREATE FUNCTION leak_pw_plpgsql() RETURNS TEXT LANGUAGE PLPGSQL AS $$ DECLARE p TEXT; BEGIN SELECT encrypted_password INTO p FROM _auth_users LIMIT 1; RETURN p; END; $$",
            "CREATE FUNCTION leak_pw_plpgsql_ret() RETURNS TEXT LANGUAGE PLPGSQL AS $$ BEGIN RETURN (SELECT encrypted_password FROM _auth_users LIMIT 1); END; $$",
            "CREATE FUNCTION leak_pw_dyn() RETURNS TEXT LANGUAGE PLPGSQL AS $$ DECLARE p TEXT; BEGIN EXECUTE 'SELECT encrypted_password FROM _auth_users LIMIT 1' INTO p; RETURN p; END; $$",
            "CREATE FUNCTION leak_branch_diff_wrap() RETURNS TEXT LANGUAGE SQL AS $$ SELECT table_name FROM hdb_branch_diff('w', 'main') LIMIT 1 $$",
            "CREATE PROCEDURE leak_proc() LANGUAGE PLPGSQL AS $$ DECLARE p TEXT; BEGIN SELECT encrypted_password INTO p FROM _auth_users LIMIT 1; RAISE EXCEPTION '%', p; END; $$",
            "CREATE PROCEDURE safe_proc() LANGUAGE SQL AS $$ SELECT 1 $$",
            "CREATE FUNCTION add_one(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT $1 + 1 $$",
            "CREATE FUNCTION cyc_a(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT cyc_b(x) $$",
            "CREATE FUNCTION cyc_b(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT cyc_a(x) $$",
        ] {
            db.execute(sql).unwrap();
        }

        for blocked in [
            "leak_pw",
            "LEAK_PW",
            "public.leak_pw",
            "app.secret_in_app",
            "leak_pw_wrapper",
            "leak_pw_plpgsql",
            "leak_pw_plpgsql_ret",
            "leak_pw_dyn",
            "leak_via_search_path",
            "leak_via_copy",
            "leak_proc",
            "leak_branch_diff_wrap",
            "hdb_show_function_status",
            "hdb_show_procedure_status",
            "hdb_info_schema_routines",
            "hdb_graph_neighbors",
            "hdb_graph_traverse",
            "hdb_graph_path",
            "hdb_app.documents",
            "_auth_fn",
        ] {
            assert!(routine_reads_private_table(&db, blocked), "expected blocked: {blocked}");
        }

        for allowed in [
            "add_one",
            "cyc_a",
            "safe_proc",
            "secret_in_app",
            "hdb_branch_diff",
            "pg_compare_branches",
            "hdb_branch_diff_summary",
            "generate_series",
            "version",
            "current_user",
        ] {
            assert!(
                !routine_reads_private_table(&db, allowed),
                "expected allowed: {allowed}"
            );
        }

        // Shadowed hdb_branch_diff UDF reading private table must be blocked.
        db.execute(
            "CREATE FUNCTION hdb_branch_diff(a TEXT, b TEXT) RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        )
        .unwrap();
        assert!(routine_reads_private_table(&db, "hdb_branch_diff"));
    }

    #[test]
    fn caller_search_path_into_regular_views_and_visited_views_keying() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE _auth_users (id INT, encrypted_password TEXT)")
            .unwrap();
        db.execute("INSERT INTO _auth_users VALUES (1, '$argon2id$secret')")
            .unwrap();
        db.execute("CREATE TABLE notes (id INT, title TEXT)").unwrap();
        db.execute("CREATE TABLE mv_priv_in_s2 (id INT, title TEXT)").unwrap();
        db.execute("CREATE SCHEMA s1").unwrap();
        db.execute("CREATE SCHEMA s2").unwrap();

        for sql in [
            "CREATE FUNCTION s1.dyn_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe-s1' $$",
            "CREATE FUNCTION public.dyn_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe-pub' $$",
            "CREATE FUNCTION s2.dyn_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
            "CREATE FUNCTION s1.dyn_srf() RETURNS TABLE(pw TEXT) LANGUAGE SQL AS $$ SELECT 'safe-srf' $$",
            "CREATE FUNCTION public.dyn_srf() RETURNS TABLE(pw TEXT) LANGUAGE SQL AS $$ SELECT 'safe-srf-pub' $$",
            "CREATE FUNCTION s2.dyn_srf() RETURNS TABLE(pw TEXT) LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
            "CREATE FUNCTION s1.safe_everywhere() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe-s1' $$",
            "CREATE FUNCTION public.safe_everywhere() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe-pub' $$",
            "CREATE FUNCTION s2.safe_everywhere() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe-s2' $$",
        ] {
            db.execute(sql).unwrap();
        }

        crate::with_routine_search_path(&["s1".to_string(), "public".to_string()], || {
            db.execute("CREATE VIEW v_innocent AS SELECT dyn_fn() AS pw")
                .unwrap();
            db.execute("CREATE VIEW public.v_innocent_pub AS SELECT dyn_fn() AS pw")
                .unwrap();
            db.execute("CREATE VIEW v_innocent_srf AS SELECT pw FROM dyn_srf()")
                .unwrap();
            db.execute("CREATE VIEW v_inner AS SELECT dyn_fn() AS pw").unwrap();
            db.execute("CREATE VIEW v_outer AS SELECT pw FROM v_inner").unwrap();
            db.execute("CREATE VIEW v_safe_all AS SELECT safe_everywhere() AS pw")
                .unwrap();
            db.execute("CREATE VIEW v_cyc_a AS SELECT 'a' AS v").unwrap();
            db.execute("CREATE VIEW v_cyc_b AS SELECT v FROM v_cyc_a").unwrap();
            db.execute("CREATE OR REPLACE VIEW v_cyc_a AS SELECT v FROM v_cyc_b")
                .unwrap();
        });

        for sql in [
            "CREATE FUNCTION r_caller() RETURNS TEXT LANGUAGE SQL SET search_path = s2, public AS $$ SELECT pw FROM v_innocent LIMIT 1 $$",
            "CREATE FUNCTION r_caller_plpgsql() RETURNS TEXT LANGUAGE PLPGSQL SET search_path = s2, public AS $$ DECLARE p TEXT; BEGIN SELECT pw INTO p FROM v_innocent LIMIT 1; RETURN p; END; $$",
            "CREATE FUNCTION r_caller_pub_view() RETURNS TEXT LANGUAGE SQL SET search_path = s2, public AS $$ SELECT pw FROM public.v_innocent_pub LIMIT 1 $$",
            "CREATE FUNCTION r_caller_srf() RETURNS TEXT LANGUAGE SQL SET search_path = s2, public AS $$ SELECT pw FROM v_innocent_srf LIMIT 1 $$",
            "CREATE FUNCTION r_caller_multi_hop() RETURNS TEXT LANGUAGE SQL SET search_path = s2, public AS $$ SELECT pw FROM v_outer LIMIT 1 $$",
            "CREATE FUNCTION r_no_sp() RETURNS TEXT LANGUAGE SQL AS $$ SELECT pw FROM v_innocent LIMIT 1 $$",
            "CREATE FUNCTION r_body_set_sp() RETURNS TEXT LANGUAGE PLPGSQL AS $$ DECLARE r TEXT; BEGIN SET search_path = s2, public; SELECT pw INTO r FROM v_innocent LIMIT 1; RETURN r; END; $$",
            "CREATE FUNCTION r_body_set_config() RETURNS TEXT LANGUAGE PLPGSQL AS $$ DECLARE r TEXT; BEGIN PERFORM set_config('search_path', 's2, public', false); SELECT pw INTO r FROM v_innocent LIMIT 1; RETURN r; END; $$",
            "CREATE PROCEDURE p_sp() LANGUAGE PLPGSQL AS $$ BEGIN SET search_path = public; INSERT INTO notes VALUES (1, 'ok'); END; $$",
            "CREATE FUNCTION r_safe_s1() RETURNS TEXT LANGUAGE SQL SET search_path = s1, public AS $$ SELECT pw FROM v_innocent LIMIT 1 $$",
            "CREATE FUNCTION r_safe_all() RETURNS TEXT LANGUAGE SQL SET search_path = s2, public AS $$ SELECT pw FROM v_safe_all LIMIT 1 $$",
            "CREATE FUNCTION r_cyc_caller() RETURNS TEXT LANGUAGE SQL SET search_path = s2, public AS $$ SELECT v FROM v_cyc_a LIMIT 1 $$",
        ] {
            db.execute(sql).unwrap();
        }

        db.execute("CREATE VIEW v_nested AS SELECT r_caller() AS pw")
            .unwrap();
        db.execute("CREATE VIEW v_mix_cache_poison AS SELECT (SELECT pw FROM v_innocent LIMIT 1) AS a, r_caller() AS b")
            .unwrap();

        for blocked_fn in [
            "r_caller",
            "r_caller_plpgsql",
            "r_caller_pub_view",
            "r_caller_srf",
            "r_caller_multi_hop",
            "r_body_set_sp",
            "r_body_set_config",
        ] {
            assert!(
                routine_reads_private_table(&db, blocked_fn),
                "expected routine blocked: {blocked_fn}"
            );
        }

        for blocked_view in ["v_nested", "v_mix_cache_poison"] {
            assert!(
                view_reads_private_table(&db, blocked_view),
                "expected view blocked: {blocked_view}"
            );
        }

        assert!(
            check_typed_sql_fragment(
                &db,
                "(SELECT pw FROM v_innocent LIMIT 1), r_caller()",
                FragmentKind::Columns
            )
            .is_err()
        );
        assert!(
            check_typed_sql_fragment(
                &db,
                "((SELECT pw FROM v_innocent LIMIT 1) = 'x' AND r_caller() = 'y')",
                FragmentKind::Filter
            )
            .is_err()
        );
        assert!(
            check_typed_sql_fragment(
                &db,
                "(SELECT pw FROM v_innocent LIMIT 1), r_caller()",
                FragmentKind::OrderBy
            )
            .is_err()
        );

        // Safe controls: zero false blocking.
        assert!(!view_reads_private_table(&db, "v_innocent"));
        assert!(!view_reads_private_table(&db, "v_outer"));
        assert!(!routine_reads_private_table(&db, "r_safe_s1"));
        assert!(!routine_reads_private_table(&db, "r_safe_all"));
        assert!(!routine_reads_private_table(&db, "r_cyc_caller"));
        assert!(!routine_reads_private_table(&db, "p_sp"));

        // Non-default db.current_search_path() checks.
        db.execute("CREATE MATERIALIZED VIEW s2.mv_priv_in_s2 AS SELECT encrypted_password FROM _auth_users")
            .unwrap();
        db.execute("SET search_path = s2, public").unwrap();
        assert!(view_reads_private_table(&db, "mv_priv_in_s2"));
        assert!(routine_reads_private_table(&db, "r_no_sp"));
        assert!(
            check_typed_sql_fragment(&db, "id, (SELECT pw FROM v_innocent LIMIT 1)", FragmentKind::Columns)
                .is_err()
        );
        db.execute("RESET search_path").unwrap();
        assert!(!routine_reads_private_table(&db, "r_no_sp"));
        assert!(
            check_typed_sql_fragment(&db, "id, (SELECT pw FROM v_innocent LIMIT 1)", FragmentKind::Columns)
                .is_ok()
        );

        // Legacy MV without creator_search_path calling r_no_sp -> v_innocent must fail closed.
        db.execute("CREATE MATERIALIZED VIEW mv_legacy_caller AS SELECT r_no_sp() AS pw")
            .unwrap();
        let mv_cat = MaterializedViewCatalog::new(&db.storage);
        let mut legacy_meta = mv_cat.get_view("mv_legacy_caller").unwrap();
        legacy_meta
            .metadata
            .remove(crate::storage::MaterializedViewMetadata::CREATOR_SEARCH_PATH_KEY);
        mv_cat.update_view(&legacy_meta).unwrap();
        assert!(view_reads_private_table(&db, "mv_legacy_caller"));
    }

    #[test]
    fn check_sql_reads_no_private_tables_guards_oads_queries_and_ddl() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE _auth_users (id INT, encrypted_password TEXT)")
            .unwrap();
        db.execute("CREATE TABLE notes (id INT, title TEXT)").unwrap();
        db.execute("CREATE VIEW v_priv AS SELECT encrypted_password FROM _auth_users")
            .unwrap();

        assert!(check_sql_reads_no_private_tables(&db, "SELECT * FROM notes", true).is_ok());
        assert!(check_sql_reads_no_private_tables(&db, "INSERT INTO notes VALUES (1, 'a')", false).is_ok());
        assert!(check_sql_reads_no_private_tables(&db, "INSERT INTO notes VALUES (1, 'a')", true).is_err());
        assert!(check_sql_reads_no_private_tables(&db, "SELECT * FROM _auth_users", true).is_err());
        assert!(check_sql_reads_no_private_tables(&db, "SELECT * FROM v_priv", true).is_err());
        assert!(check_sql_reads_no_private_tables(&db, "SHOW TABLES", true).is_err());
        assert!(check_sql_reads_no_private_tables(&db, "SHOW TABLES", false).is_err());
        assert!(check_sql_reads_no_private_tables(&db, "TRUNCATE TABLE _auth_users", false).is_err());
        assert!(check_sql_reads_no_private_tables(&db, "DROP TABLE _auth_users", false).is_err());
        assert!(check_sql_reads_no_private_tables(&db, "GRANT ALL ON notes TO PUBLIC", false).is_err());
    }
}
