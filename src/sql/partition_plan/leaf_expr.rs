//! Expressions over the scan of a partitioned table, restated in the columns
//! of its partitions.
//!
//! A predicate or a sort key above such a scan names columns the way the query
//! does: by an alias, through a projection. Run on one partition it has to name
//! that partition's columns, and must mean the same there as above the append.
//! Whatever could mean something else is refused (`None`), and the caller
//! leaves the expression where it is.

use std::borrow::Cow;

use crate::sql::logical_plan::{BinaryOperator, LogicalExpr, LogicalPlan};
use crate::Schema;

/// `expr` with every column replaced by what `column` answers for its qualifier
/// and name. `None` when `column` refuses one, and for an expression that is
/// not a function of one row: a subquery, an aggregate, a window function.
pub(super) fn map_columns(
    expr: &LogicalExpr,
    column: &mut dyn FnMut(Option<&str>, &str) -> Option<LogicalExpr>,
) -> Option<LogicalExpr> {
    fn boxed(
        expr: &LogicalExpr,
        column: &mut dyn FnMut(Option<&str>, &str) -> Option<LogicalExpr>,
    ) -> Option<Box<LogicalExpr>> {
        map_columns(expr, column).map(Box::new)
    }
    fn all(
        exprs: &[LogicalExpr],
        column: &mut dyn FnMut(Option<&str>, &str) -> Option<LogicalExpr>,
    ) -> Option<Vec<LogicalExpr>> {
        exprs.iter().map(|expr| map_columns(expr, column)).collect()
    }
    Some(match expr {
        LogicalExpr::Column { table, name } => column(table.as_deref(), name)?,
        LogicalExpr::Literal(_) | LogicalExpr::Parameter { .. } => expr.clone(),
        LogicalExpr::BinaryExpr { left, op, right } => LogicalExpr::BinaryExpr {
            left: boxed(left, column)?,
            op: *op,
            right: boxed(right, column)?,
        },
        LogicalExpr::UnaryExpr { op, expr } => LogicalExpr::UnaryExpr {
            op: *op,
            expr: boxed(expr, column)?,
        },
        LogicalExpr::Cast { expr, data_type } => LogicalExpr::Cast {
            expr: boxed(expr, column)?,
            data_type: data_type.clone(),
        },
        LogicalExpr::IsNull { expr, is_null } => LogicalExpr::IsNull {
            expr: boxed(expr, column)?,
            is_null: *is_null,
        },
        LogicalExpr::Between {
            expr,
            low,
            high,
            negated,
        } => LogicalExpr::Between {
            expr: boxed(expr, column)?,
            low: boxed(low, column)?,
            high: boxed(high, column)?,
            negated: *negated,
        },
        LogicalExpr::InList { expr, list, negated } => LogicalExpr::InList {
            expr: boxed(expr, column)?,
            list: all(list, column)?,
            negated: *negated,
        },
        LogicalExpr::InSet { expr, values, negated } => LogicalExpr::InSet {
            expr: boxed(expr, column)?,
            values: values.clone(),
            negated: *negated,
        },
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => LogicalExpr::Case {
            expr: match expr {
                Some(expr) => Some(boxed(expr, column)?),
                None => None,
            },
            when_then: when_then
                .iter()
                .map(|(when, then)| Some((map_columns(when, column)?, map_columns(then, column)?)))
                .collect::<Option<Vec<_>>>()?,
            else_result: match else_result {
                Some(expr) => Some(boxed(expr, column)?),
                None => None,
            },
        },
        LogicalExpr::Tuple { items } => LogicalExpr::Tuple {
            items: all(items, column)?,
        },
        LogicalExpr::ArraySubscript { array, index } => LogicalExpr::ArraySubscript {
            array: boxed(array, column)?,
            index: boxed(index, column)?,
        },
        LogicalExpr::ScalarFunction { fun, args } => LogicalExpr::ScalarFunction {
            fun: fun.clone(),
            args: all(args, column)?,
        },
        _ => return None,
    })
}

/// Does `expr` give the same value each time it is evaluated on one row? A
/// function not known to is taken not to. (`embed('…')` is folded to a literal
/// before anything runs.)
pub(super) fn is_repeatable(expr: &LogicalExpr) -> bool {
    !any_nested(expr, &|e| match e {
        LogicalExpr::ScalarFunction { fun, .. } => {
            !crate::sql::default_volatility::function_is_stable(fun) && !crate::sql::ai_fold::is_const_embed(e)
        }
        _ => false,
    })
}

/// The conjuncts of `predicate`, in order.
pub(super) fn conjuncts(predicate: &LogicalExpr) -> Vec<&LogicalExpr> {
    let mut out = Vec::new();
    let mut rest = vec![predicate];
    while let Some(expr) = rest.pop() {
        match expr {
            LogicalExpr::BinaryExpr {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                rest.push(right);
                rest.push(left);
            }
            _ => out.push(expr),
        }
    }
    out
}

/// Is `expr` an equality with columns on both sides?
pub(super) fn compares_columns(expr: &LogicalExpr) -> bool {
    let has_column = |e: &LogicalExpr| any_nested(e, &|e| matches!(e, LogicalExpr::Column { .. }));
    matches!(
        expr,
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::Eq,
            right,
        } if has_column(left) && has_column(right)
    )
}

/// `conjuncts` joined by `AND`, evaluated in their order.
pub(super) fn all_of(conjuncts: impl IntoIterator<Item = LogicalExpr>) -> Option<LogicalExpr> {
    conjuncts.into_iter().reduce(|left, right| LogicalExpr::BinaryExpr {
        left: Box::new(left),
        op: BinaryOperator::And,
        right: Box::new(right),
    })
}

/// The one of `names` that `name` means: the same spelling, or else the only one
/// that differs in case. `None` when there is none, or more than one.
pub(super) fn position_of<'n>(names: impl Iterator<Item = &'n str> + Clone, name: &str) -> Option<usize> {
    let mut same = names.clone().enumerate().filter(|(_, n)| *n == name);
    if let Some((at, _)) = same.next() {
        return same.next().is_none().then_some(at);
    }
    let mut similar = names.enumerate().filter(|(_, n)| n.eq_ignore_ascii_case(name));
    let (at, _) = similar.next()?;
    similar.next().is_none().then_some(at)
}

/// Does the qualifier `qualifier` name the relation known as `name`? A schema
/// before either is not compared: a scan has one relation below it.
pub(super) fn names_relation(qualifier: &str, name: &str) -> bool {
    fn bare(name: &str) -> &str {
        name.rsplit('.').next().unwrap_or(name)
    }
    bare(qualifier).eq_ignore_ascii_case(bare(name))
}

/// `expr`, written over the output of the projection `(exprs, aliases)` that is
/// known by the name `known_as`, restated over the projection's input.
pub(super) fn through_projection(
    expr: &LogicalExpr,
    exprs: &[LogicalExpr],
    aliases: &[String],
    known_as: Option<&str>,
) -> Option<LogicalExpr> {
    if exprs.len() != aliases.len() {
        return None;
    }
    map_columns(expr, &mut |qualifier, name| {
        let below = exprs.get(position_of(aliases.iter().map(String::as_str), name)?)?;
        // What a window function shows on a row depends on the rows that share its
        // PARTITION BY: a condition on something else would leave some of them out.
        let of_more_rows = |e: &LogicalExpr| matches!(e, LogicalExpr::WindowFunction { partition_by, .. } if !partition_by.contains(below));
        if exprs.iter().any(|e| any_nested(e, &of_more_rows)) {
            return None;
        }
        match (qualifier, known_as) {
            (None, _) => {}
            (Some(q), Some(known_as)) => {
                if !names_relation(q, known_as) {
                    return None;
                }
            }
            // `t.x` above a projection without a name of its own: the column
            // `x` it hands on, not something computed that happens to be
            // called `x`.
            (Some(_), None) => {
                if !matches!(below, LogicalExpr::Column { name: n, .. } if n == name) {
                    return None;
                }
            }
        }
        Some(below.clone())
    })
}

/// `expr`, written over the scan of partitioned table `root`, in the columns
/// `columns` that the scan of one partition gives.
pub(super) fn over_columns(expr: &LogicalExpr, root: &str, columns: &Schema) -> Option<LogicalExpr> {
    map_columns(expr, &mut |qualifier, name| {
        if qualifier.is_some_and(|q| !names_relation(q, root)) {
            return None;
        }
        let at = position_of(columns.columns.iter().map(|c| c.name.as_str()), name)?;
        Some(LogicalExpr::Column {
            table: None,
            name: columns.columns.get(at)?.name.clone(),
        })
    })
}

/// `expr`, written over the output of the first node of `below`, in the columns
/// of the partitions of `root`. `below` holds the nodes between the two, top
/// first; only its projections matter.
pub(super) fn onto_leaf(
    expr: &LogicalExpr,
    below: &[&LogicalPlan],
    root: &str,
    columns: &Schema,
) -> Option<LogicalExpr> {
    let mut expr = Cow::Borrowed(expr);
    for node in below {
        if let LogicalPlan::Project {
            exprs,
            aliases,
            source_alias,
            ..
        } = node
        {
            expr = Cow::Owned(through_projection(&expr, exprs, aliases, source_alias.as_deref())?);
        }
    }
    over_columns(&expr, root, columns)
}

/// Is `expr`, or anything nested in it (subqueries aside), something `found`
/// picks?
pub(super) fn any_nested(expr: &LogicalExpr, found: &dyn Fn(&LogicalExpr) -> bool) -> bool {
    if found(expr) {
        return true;
    }
    let mut any = false;
    crate::sql::executor::walk_expr_children(expr, &mut |child| any = any || any_nested(child, found));
    any
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn col(table: Option<&str>, name: &str) -> LogicalExpr {
        LogicalExpr::Column {
            table: table.map(str::to_string),
            name: name.to_string(),
        }
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| (*n).to_string()).collect()
    }

    #[test]
    fn a_name_is_found_exactly_or_as_the_only_other_spelling() {
        let columns = ["id", "Name", "name", "Total"];
        let at = |name| position_of(columns.iter().copied(), name);
        assert_eq!(at("name"), Some(2));
        assert_eq!(at("Name"), Some(1));
        assert_eq!(at("NAME"), None, "two columns differ from it only in case");
        assert_eq!(at("total"), Some(3));
        assert_eq!(at("other"), None);
        assert_eq!(position_of(["a", "a"].into_iter(), "a"), None);
    }

    #[test]
    fn columns_are_followed_through_projections() {
        let sum = LogicalExpr::BinaryExpr {
            left: Box::new(col(None, "a")),
            op: BinaryOperator::Plus,
            right: Box::new(col(None, "b")),
        };
        let exprs = [col(None, "k"), sum.clone()];
        let aliases = names(&["kk", "total"]);
        let through = |expr: &LogicalExpr, known_as| through_projection(expr, &exprs, &aliases, known_as);
        assert_eq!(through(&col(Some("s"), "kk"), Some("s")), Some(col(None, "k")));
        assert_eq!(through(&col(Some("app.s"), "total"), Some("s")), Some(sum));
        assert_eq!(through(&col(Some("other"), "kk"), Some("s")), None);
        assert_eq!(through(&col(None, "k"), Some("s")), None, "hidden by the projection");
        // Without a name of its own, a projection hands on only plain columns
        // under a qualified name.
        assert_eq!(through(&col(Some("t"), "kk"), None), None);
        let plain = [col(None, "k")];
        assert_eq!(
            through_projection(&col(Some("t"), "k"), &plain, &names(&["k"]), None),
            Some(col(None, "k"))
        );
    }

    #[test]
    fn conjuncts_keep_their_order() {
        let (a, b, c) = (col(None, "a"), col(None, "b"), col(None, "c"));
        let all = all_of([a.clone(), b.clone(), c.clone()]).unwrap();
        assert_eq!(conjuncts(&all), vec![&a, &b, &c]);
        assert_eq!(all_of([]), None);
    }

    #[test]
    fn only_known_functions_are_repeatable() {
        let call = |fun: &str| LogicalExpr::ScalarFunction {
            fun: fun.to_string(),
            args: vec![col(None, "a")],
        };
        assert!(is_repeatable(&call("lower")));
        assert!(!is_repeatable(&call("random")));
        assert!(!is_repeatable(&LogicalExpr::UnaryExpr {
            op: crate::sql::logical_plan::UnaryOperator::Not,
            expr: Box::new(call("nextval")),
        }));
    }
}
