//! Clauses the SQL parser reads and the planner does not carry out.
//!
//! The parser accepts clauses of several databases. One that is read and then
//! left out changes the answer without a word, so each of them is refused here
//! by its name. The patterns below name every field of the syntax tree: a
//! field that a later parser version adds does not compile until it is either
//! planned or refused.

use crate::{Error, Result};
use sqlparser::ast::{GroupByExpr, Query, Select, SqliteOnConflict, TableWithJoins};

/// `what` is not supported (SQLSTATE `0A000`).
fn unsupported(what: &str) -> Error {
    Error::sql_state("0A000", format!("{what} is not supported"))
}

/// Refuse the clauses of a query (outside its `SELECT` itself) that the
/// planner does not carry out.
pub fn query(query: &Query) -> Result<()> {
    let Query {
        // Planned by `Planner::query_to_plan`.
        with: _,
        body: _,
        order_by: _,
        limit,
        offset: _,
        fetch,
        locks: _,
        // Not carried out.
        limit_by,
        for_clause,
        settings,
        format_clause,
    } = query;
    if let Some(fetch) = fetch {
        // PostgreSQL reads both as the same clause and takes it once only.
        if limit.is_some() {
            return Err(Error::sql_state("42601", "syntax error at or near \"fetch\""));
        }
        if fetch.percent {
            return Err(unsupported("FETCH FIRST with PERCENT"));
        }
        if fetch.with_ties {
            return Err(unsupported("FETCH FIRST ... WITH TIES"));
        }
    }
    if !limit_by.is_empty() {
        return Err(unsupported("LIMIT ... BY"));
    }
    if for_clause.is_some() {
        return Err(unsupported("FOR BROWSE, FOR JSON or FOR XML"));
    }
    if settings.is_some() {
        return Err(unsupported("SETTINGS"));
    }
    if format_clause.is_some() {
        return Err(unsupported("FORMAT"));
    }
    Ok(())
}

/// Refuse the clauses of a `SELECT` that the planner does not carry out.
pub fn select(select: &Select) -> Result<()> {
    let Select {
        // Planned by `Planner::select_to_plan`.
        distinct: _,
        projection: _,
        from: _,
        selection: _,
        group_by,
        having: _,
        named_window: _,
        // Where a word stood, not what it asks for.
        select_token: _,
        top_before_distinct: _,
        window_before_qualify: _,
        // `SELECT ... INTO` at the top of a statement was taken out before.
        into,
        // Not carried out.
        top,
        lateral_views,
        prewhere,
        cluster_by,
        distribute_by,
        sort_by,
        qualify,
        value_table_mode,
        connect_by,
    } = select;
    match group_by {
        GroupByExpr::Expressions(_, modifiers) if modifiers.is_empty() => {}
        GroupByExpr::Expressions(..) => return Err(unsupported("GROUP BY ... WITH")),
        GroupByExpr::All(_) => return Err(unsupported("GROUP BY ALL")),
    }
    if into.is_some() {
        return Err(unsupported(
            "SELECT ... INTO inside another query or with UNION, INTERSECT or EXCEPT",
        ));
    }
    if top.is_some() {
        return Err(unsupported("SELECT TOP"));
    }
    if !lateral_views.is_empty() {
        return Err(unsupported("LATERAL VIEW"));
    }
    if prewhere.is_some() {
        return Err(unsupported("PREWHERE"));
    }
    if !cluster_by.is_empty() {
        return Err(unsupported("CLUSTER BY"));
    }
    if !distribute_by.is_empty() {
        return Err(unsupported("DISTRIBUTE BY"));
    }
    if !sort_by.is_empty() {
        return Err(unsupported("SORT BY"));
    }
    if qualify.is_some() {
        return Err(unsupported("QUALIFY"));
    }
    if value_table_mode.is_some() {
        return Err(unsupported("SELECT AS VALUE or AS STRUCT"));
    }
    if connect_by.is_some() {
        return Err(unsupported("CONNECT BY"));
    }
    Ok(())
}

/// Refuse the parts of an `UPDATE` that the engine has no join for:
/// `UPDATE a JOIN b ... SET` and `UPDATE ... SET ... FROM b`; and what to do
/// about a conflict (`UPDATE OR IGNORE`), except `OR ABORT`, which is what an
/// `UPDATE` does anyway.
pub fn update(table: &TableWithJoins, from: Option<&TableWithJoins>, or: Option<SqliteOnConflict>) -> Result<()> {
    if from.is_some() {
        return Err(unsupported("UPDATE ... FROM"));
    }
    if !table.joins.is_empty() {
        return Err(unsupported("UPDATE with JOIN"));
    }
    match or {
        None | Some(SqliteOnConflict::Abort) => Ok(()),
        Some(
            SqliteOnConflict::Rollback | SqliteOnConflict::Fail | SqliteOnConflict::Ignore | SqliteOnConflict::Replace,
        ) => Err(unsupported("UPDATE OR ROLLBACK, FAIL, IGNORE or REPLACE")),
    }
}

/// Refuse the parts of a `DELETE` that the engine has no join for
/// (`DELETE FROM a USING b`, `DELETE FROM a JOIN b`), and `ORDER BY` and
/// `LIMIT` where nothing carried them out before the statement was planned
/// (`crate::limited_dml`): PostgreSQL has no such clauses.
pub fn delete(delete: &sqlparser::ast::Delete, table: &TableWithJoins) -> Result<()> {
    let sqlparser::ast::Delete {
        // Planned by the `DELETE` arm of `Planner::statement_to_plan`.
        tables: _,
        from: _,
        selection: _,
        returning: _,
        // Not carried out.
        using,
        order_by,
        limit,
    } = delete;
    if using.is_some() {
        return Err(unsupported("DELETE ... USING"));
    }
    if !table.joins.is_empty() {
        return Err(unsupported("DELETE with JOIN"));
    }
    let word = if !order_by.is_empty() {
        "ORDER"
    } else if limit.is_some() {
        "LIMIT"
    } else {
        return Ok(());
    };
    if crate::sql::params::sql_dialect_is_postgres() {
        return Err(Error::sql_state("42601", format!("syntax error at or near \"{word}\"")));
    }
    Err(unsupported("DELETE with ORDER BY or LIMIT here"))
}
