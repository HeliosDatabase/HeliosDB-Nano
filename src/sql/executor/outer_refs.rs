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
use crate::Schema;
use std::cell::OnceCell;
use std::sync::Arc;

/// The row that a subquery is evaluated for.
#[derive(Clone, Copy)]
struct Outer<'a> {
    columns: &'a Schema,
}

impl<'a> Outer<'a> {
    /// A row of a query, whose columns name the relation they are of.
    fn row_of(columns: &'a Schema) -> Self {
        Self { columns }
    }

    /// The column that `table.name` stands for when no nearer query level has it.
    fn column(&self, table: Option<&str>, name: &str) -> Option<usize> {
        self.columns.get_qualified_column_index(table, name)
    }

    /// Is `qualifier` what the query around the subquery calls the relation of the column
    /// `name`?
    fn answers_to(&self, qualifier: &str, name: &str) -> bool {
        self.columns
            .columns
            .iter()
            .any(|c| c.name == name && c.source_table.as_deref() == Some(qualifier))
    }
}

/// Does `qualifier` name the relation `known_as`, with or without its schema?
fn goes_by(known_as: &str, qualifier: &str) -> bool {
    !known_as.is_empty() && (known_as == qualifier || known_as.rsplit('.').next() == Some(qualifier))
}

/// Does a subquery in `expr` take a column from the row `expr` is evaluated for?
fn has_correlated_subquery(expr: &LogicalExpr, outer: Outer<'_>) -> bool {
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
/// row?
fn plan_names_outer(plan: &LogicalPlan, around: Option<&Level<'_>>, outer: Outer<'_>) -> bool {
    let below = |input: &LogicalPlan| plan_names_outer(input, around, outer);
    let above = |input: &LogicalPlan, exprs: &mut dyn Iterator<Item = (&LogicalExpr, Names)>| {
        let level = Level::above(input, around);
        for (expr, names) in exprs {
            if expr_names_outer(expr, names, Some(&level), outer) {
                return true;
            }
        }
        false
    };
    match plan {
        LogicalPlan::FilteredScan {
            predicate: Some(predicate),
            ..
        } => above(plan, &mut std::iter::once((predicate, Names::All))),
        LogicalPlan::Filter { input, predicate } => {
            above(input, &mut std::iter::once((predicate, Names::All))) || below(input)
        }
        LogicalPlan::Project {
            input,
            exprs,
            distinct_on,
            ..
        } => {
            let distinct_on = distinct_on.iter().flatten().map(|e| (e, Names::Qualified));
            above(input, &mut exprs.iter().map(|e| (e, Names::All)).chain(distinct_on)) || below(input)
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => {
            let grouping = group_by.iter().chain(having).map(|e| (e, Names::Qualified));
            above(input, &mut aggr_exprs.iter().map(|e| (e, Names::All)).chain(grouping)) || below(input)
        }
        LogicalPlan::Sort { input, exprs, .. } => {
            above(input, &mut exprs.iter().map(|e| (e, Names::Qualified))) || below(input)
        }
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::LockRows { input, .. }
        | LogicalPlan::ViewAsOwner { input, .. } => below(input),
        LogicalPlan::Join {
            left,
            right,
            on,
            lateral,
            ..
        } => {
            let both = Level::between(left, right, around);
            let left_row = Level::above(left, around);
            on.as_ref()
                .is_some_and(|on| expr_names_outer(on, Names::All, Some(&both), outer))
                || below(left)
                || plan_names_outer(right, if *lateral { Some(&left_row) } else { around }, outer)
        }
        LogicalPlan::Union { left, right, .. }
        | LogicalPlan::Intersect { left, right, .. }
        | LogicalPlan::Except { left, right, .. } => below(left) || below(right),
        LogicalPlan::With { ctes, query, .. } => ctes.iter().any(|(_, cte, _)| below(cte)) || below(query),
        LogicalPlan::TableFunction { args, .. } => {
            args.iter().any(|arg| expr_names_outer(arg, Names::All, around, outer))
        }
        _ => false,
    }
}
