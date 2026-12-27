//! The columns a subquery takes from the query around it.
//!
//! A subquery that names a column of the query around it (a correlated one) is
//! run for each row of that query, with those names replaced by the row's
//! values. A name belongs to the nearest query level that has it: a column of
//! the subquery's own FROM clause comes before one of the outer row, whatever
//! that clause reads (a table, a join, a derived table, the partitions of a
//! table, a set operation).

use super::{walk_expr_children, walk_expr_subplans};
use crate::sql::{LogicalExpr, LogicalPlan};
use crate::{Schema, Tuple};
use std::cell::OnceCell;
use std::sync::Arc;

/// The row that a subquery is evaluated for.
#[derive(Clone, Copy)]
pub struct Outer<'a> {
    columns: &'a Schema,
    /// The table all columns are of, where the schema does not say so.
    target: Option<&'a str>,
}

impl<'a> Outer<'a> {
    /// A row of a query, whose columns name the relation they are of.
    pub(super) fn row_of(columns: &'a Schema) -> Self {
        Self { columns, target: None }
    }

    /// A row of `table`, which an UPDATE or DELETE is about to change.
    pub(crate) fn target(table: &'a str, columns: &'a Schema) -> Self {
        Self {
            columns,
            target: Some(table),
        }
    }

    /// The column that `table.name` stands for when no nearer query level has it.
    fn column(&self, table: Option<&str>, name: &str) -> Option<usize> {
        match (self.target, table) {
            (Some(target), Some(qualifier)) if goes_by(target, qualifier) => self.columns.get_column_index(name),
            (Some(_), Some(_)) => None,
            _ => self.columns.get_qualified_column_index(table, name),
        }
    }

    /// Is `qualifier` what the query around the subquery calls the relation of the column
    /// `name`?
    fn answers_to(&self, qualifier: &str, name: &str) -> bool {
        match self.target {
            Some(target) => goes_by(target, qualifier),
            None => self
                .columns
                .columns
                .iter()
                .any(|c| c.name == name && c.source_table.as_deref() == Some(qualifier)),
        }
    }
}

/// Does `qualifier` name the relation `known_as`, with or without its schema?
fn goes_by(known_as: &str, qualifier: &str) -> bool {
    !known_as.is_empty() && (known_as == qualifier || known_as.rsplit('.').next() == Some(qualifier))
}

/// Does a subquery in `expr` take a column from the row `expr` is evaluated for?
pub fn has_correlated_subquery(expr: &LogicalExpr, outer: Outer<'_>) -> bool {
    let mut found = false;
    walk_expr_subplans(expr, &mut |subquery| {
        found = found || plan_names_outer(subquery, None, outer);
    });
    found
}

/// Does a subquery in `expr` take a column from a row of `from`, an input of the
/// query around it? For the optimizer, whose plans do not say in their schemas
/// which relation a column is of.
pub fn subquery_names_row_of(expr: &LogicalExpr, from: &LogicalPlan) -> bool {
    let mut relations = Vec::new();
    relations_of(from, &mut relations);
    let mut columns = Vec::new();
    for relation in &relations {
        for column in &relation.columns.columns {
            let mut column = column.clone();
            if !relation.known_as.is_empty() {
                // A qualifier can leave the schema of the relation out.
                let bare = relation.known_as.rsplit('.').next().unwrap_or(&relation.known_as);
                column.source_table = Some(bare.to_string());
                column.source_table_name = Some(relation.known_as.clone());
            }
            columns.push(column);
        }
    }
    has_correlated_subquery(expr, Outer::row_of(&Schema { columns }))
}

/// `subquery` with the columns it takes from the outer row replaced by `row`'s
/// values.
pub fn bound_to_row(subquery: &LogicalPlan, outer: Outer<'_>, row: &Tuple) -> LogicalPlan {
    let mut plan = subquery.clone();
    bind_plan(&mut plan, None, &OuterRow { outer, row });
    plan
}

/// A relation of a FROM clause: the name it goes by there and its columns.
/// Columns that go by no relation's name (what a set operation, an aggregate
/// or a select list puts out) stand under the empty name.
struct Relation {
    known_as: String,
    columns: Arc<Schema>,
}

/// Where an expression of a subquery stands: the inputs whose columns it can
/// name, and the query levels around it, up to the subquery.
struct Level<'p> {
    from: [Option<&'p LogicalPlan>; 2],
    around: Option<&'p Level<'p>>,
    /// Filled for the first name that the outer row has too.
    relations: OnceCell<Vec<Relation>>,
}

impl<'p> Level<'p> {
    fn above(from: &'p LogicalPlan, around: Option<&'p Level<'p>>) -> Self {
        Self {
            from: [Some(from), None],
            around,
            relations: OnceCell::new(),
        }
    }

    /// The level of a join condition.
    fn between(left: &'p LogicalPlan, right: &'p LogicalPlan, around: Option<&'p Level<'p>>) -> Self {
        Self {
            from: [Some(left), Some(right)],
            around,
            relations: OnceCell::new(),
        }
    }

    /// Is `table.name` a column of this level or of one around it?
    fn provides(&self, table: Option<&str>, name: &str, outer: Outer<'_>) -> bool {
        self.has(table, name, outer) || self.around.is_some_and(|level| level.provides(table, name, outer))
    }

    fn has(&self, table: Option<&str>, name: &str, outer: Outer<'_>) -> bool {
        let relations = self.relations.get_or_init(|| {
            let mut found = Vec::new();
            for from in self.from.into_iter().flatten() {
                relations_of(from, &mut found);
            }
            found
        });
        let Some(qualifier) = table else {
            return relations.iter().any(|r| r.columns.get_column_index(name).is_some());
        };
        let mut named = relations.iter().filter(|r| goes_by(&r.known_as, qualifier)).peekable();
        if named.peek().is_some() {
            return named.any(|r| r.columns.get_column_index(name).is_some());
        }
        // `FROM acct AS a` hides the name `acct`: there, `acct.id` is the outer
        // row's if that row goes by this name.
        !outer.answers_to(qualifier, name)
            && relations
                .iter()
                .any(|r| r.columns.get_qualified_column_index(table, name).is_some())
    }
}

/// The relations an expression above `from` can name.
fn relations_of(from: &LogicalPlan, out: &mut Vec<Relation>) {
    let mut add = |known_as: &str, columns: Arc<Schema>| {
        out.push(Relation {
            known_as: known_as.to_string(),
            columns,
        });
    };
    match from {
        LogicalPlan::Scan {
            schema,
            alias,
            table_name,
            ..
        }
        | LogicalPlan::FilteredScan {
            schema,
            alias,
            table_name,
            ..
        } => add(
            crate::sql::partition_plan::name_of_scan(table_name, alias.as_deref()),
            schema.clone(),
        ),
        LogicalPlan::Project {
            source_alias: Some(name),
            ..
        } => add(name, from.schema()),
        LogicalPlan::TableFunction {
            alias, function_name, ..
        } => add(alias.as_deref().unwrap_or(function_name), from.schema()),
        // Above a select list or a GROUP BY, both its output and what it reads
        // can be named.
        LogicalPlan::Project { input, .. } | LogicalPlan::Aggregate { input, .. } => {
            add("", from.schema());
            relations_of(input, out);
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::LockRows { input, .. }
        | LogicalPlan::ViewAsOwner { input, .. } => relations_of(input, out),
        LogicalPlan::Join { left, right, .. } => {
            relations_of(left, out);
            relations_of(right, out);
        }
        _ => add("", from.schema()),
    }
}

/// Which names of an expression can be the outer row's.
#[derive(Clone, Copy, PartialEq)]
enum Names {
    All,
    /// Those with a qualifier. `ORDER BY`, `GROUP BY` and `HAVING` can name an
    /// output column of their own SELECT, which the level does not show.
    Qualified,
}

/// The column of the outer row that `table.name` stands for at `level`.
fn outer_column(
    table: Option<&str>,
    name: &str,
    names: Names,
    level: Option<&Level<'_>>,
    outer: Outer<'_>,
) -> Option<usize> {
    if table.is_none() && names == Names::Qualified {
        return None;
    }
    let index = outer.column(table, name)?;
    let is_nearer = level.is_some_and(|level| level.provides(table, name, outer));
    (!is_nearer).then_some(index)
}

fn expr_names_outer(expr: &LogicalExpr, names: Names, level: Option<&Level<'_>>, outer: Outer<'_>) -> bool {
    match expr {
        LogicalExpr::Column { table, name } => outer_column(table.as_deref(), name, names, level, outer).is_some(),
        LogicalExpr::ScalarSubquery { subquery } | LogicalExpr::Exists { subquery, .. } => {
            plan_names_outer(subquery, level, outer)
        }
        LogicalExpr::InSubquery { expr, subquery, .. } => {
            expr_names_outer(expr, names, level, outer) || plan_names_outer(subquery, level, outer)
        }
        _ => {
            let mut found = false;
            walk_expr_children(expr, &mut |child| {
                found = found || expr_names_outer(child, names, level, outer);
            });
            found
        }
    }
}

/// Does `plan`, a query with the levels `around` it, name a column of the outer
/// row? [`bind_plan`] replaces exactly the names found here.
fn plan_names_outer(plan: &LogicalPlan, around: Option<&Level<'_>>, outer: Outer<'_>) -> bool {
    let above = |input: &LogicalPlan, exprs: &mut dyn Iterator<Item = (&LogicalExpr, Names)>| {
        let level = Level::above(input, around);
        for (expr, names) in exprs {
            if expr_names_outer(expr, names, Some(&level), outer) {
                return true;
            }
        }
        false
    };
    let mut stack = vec![plan];
    while let Some(cur) = stack.pop() {
        match cur {
            LogicalPlan::FilteredScan {
                predicate: Some(predicate),
                ..
            } => {
                if above(cur, &mut std::iter::once((predicate, Names::All))) {
                    return true;
                }
            }
            LogicalPlan::Filter { input, predicate } => {
                if above(input, &mut std::iter::once((predicate, Names::All))) {
                    return true;
                }
                stack.push(input);
            }
            LogicalPlan::Project {
                input,
                exprs,
                distinct_on,
                ..
            } => {
                let distinct_on = distinct_on.iter().flatten().map(|e| (e, Names::Qualified));
                if above(input, &mut exprs.iter().map(|e| (e, Names::All)).chain(distinct_on)) {
                    return true;
                }
                stack.push(input);
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => {
                let grouping = group_by.iter().chain(having).map(|e| (e, Names::Qualified));
                if above(input, &mut aggr_exprs.iter().map(|e| (e, Names::All)).chain(grouping)) {
                    return true;
                }
                stack.push(input);
            }
            LogicalPlan::Sort { input, exprs, .. } => {
                if above(input, &mut exprs.iter().map(|e| (e, Names::Qualified))) {
                    return true;
                }
                stack.push(input);
            }
            LogicalPlan::Limit { input, .. } | LogicalPlan::LockRows { input, .. } => {
                stack.push(input);
            }
            LogicalPlan::Join {
                left,
                right,
                on,
                lateral,
                ..
            } => {
                let both = Level::between(left, right, around);
                if on
                    .as_ref()
                    .is_some_and(|on| expr_names_outer(on, Names::All, Some(&both), outer))
                {
                    return true;
                }
                if *lateral {
                    let left_row = Level::above(left, around);
                    if plan_names_outer(right, Some(&left_row), outer) {
                        return true;
                    }
                    stack.push(left);
                } else {
                    stack.push(right);
                    stack.push(left);
                }
            }
            LogicalPlan::Union { left, right, .. }
            | LogicalPlan::Intersect { left, right, .. }
            | LogicalPlan::Except { left, right, .. } => {
                stack.push(right);
                stack.push(left);
            }
            LogicalPlan::With { ctes, query, .. } => {
                stack.push(query);
                for (_, cte, _) in ctes {
                    stack.push(cte);
                }
            }
            LogicalPlan::TableFunction { args, .. } => {
                if args.iter().any(|arg| expr_names_outer(arg, Names::All, around, outer)) {
                    return true;
                }
            }
            _ => {}
        }
    }
    false
}

struct OuterRow<'a> {
    outer: Outer<'a>,
    row: &'a Tuple,
}

fn bind_expr(expr: &mut LogicalExpr, names: Names, level: Option<&Level<'_>>, outer: &OuterRow<'_>) {
    match expr {
        LogicalExpr::Column { table, name } => {
            let index = outer_column(table.as_deref(), name, names, level, outer.outer);
            if let Some(value) = index.and_then(|index| outer.row.values.get(index)) {
                *expr = LogicalExpr::Literal(value.clone());
            }
        }
        LogicalExpr::ScalarSubquery { subquery } | LogicalExpr::Exists { subquery, .. } => {
            bind_plan(subquery, level, outer);
        }
        LogicalExpr::InSubquery { expr, subquery, .. } => {
            bind_expr(expr, names, level, outer);
            bind_plan(subquery, level, outer);
        }
        _ => for_each_child_mut(expr, &mut |child| bind_expr(child, names, level, outer)),
    }
}

/// Replace the names [`plan_names_outer`] finds in `plan` by the row's values.
fn bind_plan(plan: &mut LogicalPlan, around: Option<&Level<'_>>, outer: &OuterRow<'_>) {
    let mut stack = vec![plan];
    while let Some(cur) = stack.pop() {
        match cur {
            LogicalPlan::FilteredScan { predicate, .. } => {
                if let Some(mut bound) = predicate.take() {
                    bind_expr(&mut bound, Names::All, Some(&Level::above(cur, around)), outer);
                    if let LogicalPlan::FilteredScan { predicate, .. } = cur {
                        *predicate = Some(bound);
                    }
                }
            }
            LogicalPlan::Filter { input, predicate } => {
                bind_expr(predicate, Names::All, Some(&Level::above(input, around)), outer);
                stack.push(input);
            }
            LogicalPlan::Project {
                input,
                exprs,
                distinct_on,
                ..
            } => {
                let level = Level::above(input, around);
                for expr in exprs {
                    bind_expr(expr, Names::All, Some(&level), outer);
                }
                for expr in distinct_on.iter_mut().flatten() {
                    bind_expr(expr, Names::Qualified, Some(&level), outer);
                }
                drop(level);
                stack.push(input);
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => {
                let level = Level::above(input, around);
                for expr in aggr_exprs {
                    bind_expr(expr, Names::All, Some(&level), outer);
                }
                for expr in group_by.iter_mut().chain(having) {
                    bind_expr(expr, Names::Qualified, Some(&level), outer);
                }
                drop(level);
                stack.push(input);
            }
            LogicalPlan::Sort { input, exprs, .. } => {
                let level = Level::above(input, around);
                for expr in exprs {
                    bind_expr(expr, Names::Qualified, Some(&level), outer);
                }
                drop(level);
                stack.push(input);
            }
            LogicalPlan::Limit { input, .. } | LogicalPlan::LockRows { input, .. } => {
                stack.push(input);
            }
            LogicalPlan::Join {
                left,
                right,
                on,
                lateral,
                ..
            } => {
                if let Some(on) = on {
                    bind_expr(on, Names::All, Some(&Level::between(left, right, around)), outer);
                }
                if *lateral {
                    bind_plan(right, Some(&Level::above(left, around)), outer);
                    stack.push(left);
                } else {
                    stack.push(right);
                    stack.push(left);
                }
            }
            LogicalPlan::Union { left, right, .. }
            | LogicalPlan::Intersect { left, right, .. }
            | LogicalPlan::Except { left, right, .. } => {
                stack.push(right);
                stack.push(left);
            }
            LogicalPlan::With { ctes, query, .. } => {
                stack.push(query);
                for (_, cte, _) in ctes {
                    stack.push(cte);
                }
            }
            LogicalPlan::TableFunction { args, .. } => {
                for arg in args {
                    bind_expr(arg, Names::All, around, outer);
                }
            }
            _ => {}
        }
    }
}

/// Apply `visit` to every directly nested expression of `expr`: the mutable
/// form of [`walk_expr_children`].
fn for_each_child_mut(expr: &mut LogicalExpr, visit: &mut dyn FnMut(&mut LogicalExpr)) {
    match expr {
        LogicalExpr::BinaryExpr { left, right, .. } => {
            visit(left);
            visit(right);
        }
        LogicalExpr::UnaryExpr { expr, .. }
        | LogicalExpr::IsNull { expr, .. }
        | LogicalExpr::Cast { expr, .. }
        | LogicalExpr::InSet { expr, .. }
        | LogicalExpr::InSubquery { expr, .. } => visit(expr),
        LogicalExpr::Between { expr, low, high, .. } => {
            visit(expr);
            visit(low);
            visit(high);
        }
        LogicalExpr::InList { expr, list, .. } => {
            visit(expr);
            list.iter_mut().for_each(visit);
        }
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => {
            if let Some(expr) = expr {
                visit(expr);
            }
            for (when, then) in when_then {
                visit(when);
                visit(then);
            }
            if let Some(expr) = else_result {
                visit(expr);
            }
        }
        LogicalExpr::ScalarFunction { args, .. }
        | LogicalExpr::AggregateFunction { args, .. }
        | LogicalExpr::Tuple { items: args } => args.iter_mut().for_each(visit),
        LogicalExpr::ArraySubscript { array, index } => {
            visit(array);
            visit(index);
        }
        LogicalExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            args.iter_mut().chain(partition_by).for_each(&mut *visit);
            for (expr, _) in order_by.iter_mut() {
                visit(expr);
            }
        }
        LogicalExpr::Column { .. }
        | LogicalExpr::BoundColumn { .. }
        | LogicalExpr::Literal(_)
        | LogicalExpr::Parameter { .. }
        | LogicalExpr::Wildcard
        | LogicalExpr::DefaultValue
        | LogicalExpr::NewRow { .. }
        | LogicalExpr::OldRow { .. }
        | LogicalExpr::ScalarSubquery { .. }
        | LogicalExpr::Exists { .. } => {}
    }
}
