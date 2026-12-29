//! `UPDATE` and `DELETE` with `ORDER BY` and `LIMIT`, as MySQL and SQLite have
//! them: the clauses choose which of the rows the `WHERE` names are changed.
//!
//! The SQL parser has no grammar for the clauses on an `UPDATE`, and PostgreSQL
//! has none on either statement. So the statement is carried as text to where
//! it runs (`LogicalPlan::MergeInto`, as `MERGE` is) and is split there into the
//! statement without the clauses and a query that picks its rows:
//!
//! ```text
//! UPDATE t SET a = 1 WHERE b = 2 ORDER BY c LIMIT 3
//!   UPDATE t SET a = 1 WHERE b = 2
//!   SELECT * FROM t WHERE b = 2 ORDER BY c LIMIT 3 FOR UPDATE
//! ```
//!
//! The query locks the rows it picks; the statement then changes those rows and
//! no other, in the order they were picked in (`merge_into::RowGate`): row
//! triggers fire and `RETURNING` answers in that order. The clauses mean what
//! they mean in a `SELECT` of the same session, so a `SELECT` shows the rows
//! beforehand. In the PostgreSQL dialect a `LIMIT` is the syntax error it is
//! there.
//!
//! A `DELETE` with an `ORDER BY` alone is for every row of its `WHERE`. Where
//! its rows cannot be picked in order (a view, a partitioned table) it runs
//! without the order.

use crate::merge_into::{GatedRows, RowGate};
use crate::sql::logical_plan::ReturningItem;
use crate::sql::sql_scan::{self, Tok, TokKind};
use crate::sql::LogicalPlan;
use crate::{storage, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};
use sqlparser::ast::{self, Expr, FromTable, SetExpr, Statement, Value as SqlValue};
use std::collections::HashMap;
use std::sync::Arc;

/// The savepoint the statement works under.
const STATEMENT_SAVEPOINT: &str = "\u{1}limited_dml";

/// Is `sql` an `UPDATE` or a `DELETE` with an `ORDER BY` or a `LIMIT` of its
/// own, in a dialect that has them?
pub fn is_limited(sql: &str) -> bool {
    let text = crate::protocol::postgres::handler::pg_skip_leading_comments(sql).trim_start();
    if !(crate::starts_with_icase(text, "UPDATE") || crate::starts_with_icase(text, "DELETE")) {
        return false;
    }
    let mentioned = text
        .as_bytes()
        .windows(5)
        .any(|word| word.eq_ignore_ascii_case(b"LIMIT") || word.eq_ignore_ascii_case(b"ORDER"));
    mentioned && !crate::sql::params::sql_dialect_is_postgres() && tail_start(text).is_some()
}

/// An `UPDATE` of a routine's body with an `ORDER BY` or a `LIMIT`, in two: the
/// statement without the clauses, and the clauses. The count may be a variable
/// of the routine (`LIMIT n`). Only for a text the SQL parser cannot read:
/// `limit` may be a column's name in one it can.
pub fn update_and_clauses(sql: &str) -> Option<(&str, &str)> {
    let text = crate::protocol::postgres::handler::pg_skip_leading_comments(sql).trim_start();
    if !crate::starts_with_icase(text, "UPDATE") || crate::sql::params::sql_dialect_is_postgres() {
        return None;
    }
    let at = clauses_start(text, |tok| {
        starts_count(tok, text) || matches!(tok.kind, TokKind::Word | TokKind::Quoted)
    })?;
    Some((text.get(..at)?, text.get(at..)?.trim_end().trim_end_matches(';')))
}

/// Where the `ORDER BY` or `LIMIT` of an `UPDATE` or `DELETE` starts.
fn tail_start(sql: &str) -> Option<usize> {
    clauses_start(sql, |tok| starts_count(tok, sql))
}

/// Where a trailing top-level `RETURNING` clause starts inside `tail`, if any.
fn returning_start(tail: &str) -> Option<usize> {
    sql_scan::top_level_returning_start(tail)
}

/// Split a limited `UPDATE`/`DELETE` into `(dml_sql_with_returning, tail_clauses)`
/// for `PgDialect` parsing, returning `Ok(None)` when `sql` has no top-level
/// `ORDER BY`/`LIMIT` tail.
pub fn split_dml_and_tail_for_parse(sql: &str) -> Result<Option<(String, String)>> {
    let text = crate::sql::Parser::strip_sql_comments(sql);
    // Numbered over the whole statement, so that both halves name their parameters.
    let text = crate::sql::sqlite_compat::rewrite_question_placeholders(text.trim())?;
    let Some((body, tail)) = tail_start(&text).and_then(|at| Some((text.get(..at)?, text.get(at..)?))) else {
        return Ok(None);
    };
    let body = body.trim_end();
    let tail = tail.trim_end().trim_end_matches(';').trim_end();
    if let Some(ret_at) = returning_start(tail) {
        let tail_clauses = tail[..ret_at].trim_end().to_string();
        let returning_suffix = tail[ret_at..].trim();
        let dml_sql = format!("{body} {returning_suffix}");
        Ok(Some((dml_sql, tail_clauses)))
    } else {
        Ok(Some((body.to_string(), tail.to_string())))
    }
}

/// [`tail_start`], with `is_count` to say what can follow `LIMIT`.
fn clauses_start(sql: &str, is_count: impl Fn(&Tok) -> bool) -> Option<usize> {
    let toks = sql_scan::tokens(sql);
    for (at, tok) in toks.iter().enumerate() {
        if tok.depth != 0 {
            continue;
        }
        if tok.is_punct(sql, ';') {
            return None;
        }
        let next = toks.get(at + 1);
        let is_clause = if tok.is_word(sql, "ORDER") {
            next.is_some_and(|next| next.is_word(sql, "BY"))
        } else {
            tok.is_word(sql, "LIMIT") && next.is_some_and(&is_count)
        };
        if is_clause
            && at
                .checked_sub(1)
                .and_then(|before| toks.get(before).map(|previous| (before, previous)))
                .is_some_and(|(before, previous)| ends_operand(&toks, before, previous, sql))
        {
            return Some(tok.start);
        }
    }
    None
}

/// Can `tok` start the count of a `LIMIT`? `limit` is a column's name otherwise.
fn starts_count(tok: &Tok, sql: &str) -> bool {
    match tok.kind {
        TokKind::Number | TokKind::Str => true,
        TokKind::Punct => tok.text(sql).starts_with(['$', '?', '(', ':', '+', '-']),
        TokKind::Word => tok.is_word(sql, "ALL") || tok.is_word(sql, "NULL"),
        TokKind::Quoted => false,
    }
}

/// Can the statement be complete at `tok`? A clause does not follow a word
/// that wants something after it.
///
/// `RETURNING` is treated as a normal identifier (column, expression operand, or
/// table alias) when preceded by an operator/delimiter, a clause keyword that
/// expects an expression/alias, or a table reference after `FROM`/`ONLY`/`.`.
fn ends_operand(toks: &[Tok], tok_idx: usize, tok: &Tok, sql: &str) -> bool {
    const WANTS_MORE: &[&str] = &[
        "UPDATE", "DELETE", "FROM", "SET", "WHERE", "AND", "OR", "NOT", "IS", "IN", "AS", "LIKE", "BETWEEN", "CASE",
        "WHEN", "THEN", "ELSE",
    ];
    const BEFORE_RETURNING_IDENT: &[&str] = &[
        "UPDATE",
        "DELETE",
        "FROM",
        "SET",
        "WHERE",
        "AND",
        "OR",
        "NOT",
        "IS",
        "IN",
        "AS",
        "LIKE",
        "BETWEEN",
        "CASE",
        "WHEN",
        "THEN",
        "ELSE",
        "BY",
        "ON",
        "USING",
        "JOIN",
        "ONLY",
        "RETURNING",
    ];
    match tok.kind {
        TokKind::Quoted | TokKind::Str | TokKind::Number => true,
        TokKind::Punct => tok.text(sql).starts_with([')', ']', '?', '*']),
        TokKind::Word => {
            if tok.is_word(sql, "RETURNING") {
                let Some(prev2) = tok_idx.checked_sub(1).and_then(|i| toks.get(i)) else {
                    return false;
                };
                return match prev2.kind {
                    TokKind::Punct => !prev2.text(sql).starts_with([')', ']']),
                    TokKind::Word if BEFORE_RETURNING_IDENT.iter().any(|w| prev2.is_word(sql, w)) => true,
                    TokKind::Word | TokKind::Quoted => {
                        tok_idx.checked_sub(2).and_then(|i| toks.get(i)).is_some_and(|prev3| {
                            prev3.is_word(sql, "FROM") || prev3.is_word(sql, "ONLY") || prev3.is_punct(sql, '.')
                        })
                    }
                    _ => false,
                };
            }
            !WANTS_MORE.iter().any(|word| tok.is_word(sql, word))
        }
    }
}

/// The two halves of the statement, planned.
struct Limited {
    /// The `UPDATE` or `DELETE` without the clauses.
    dml: LogicalPlan,
    /// Its table.
    table: String,
    /// Its `RETURNING` list.
    returning: Option<Vec<ReturningItem>>,
    /// The query that locks the rows of the `WHERE`, in the order asked for.
    /// `None` when there is no such query and the statement is `whole`.
    rows: Option<LogicalPlan>,
    /// A `DELETE` without `LIMIT`: its `ORDER BY` chooses no rows.
    whole: bool,
    /// A query of what the `ORDER BY` reads, to check privileges with.
    order_reads: Option<LogicalPlan>,
    limit: Option<Expr>,
    offset: Option<Expr>,
}

fn unsupported(what: &str) -> Error {
    Error::sql_state(
        "0A000",
        format!("UPDATE or DELETE with ORDER BY or LIMIT on {what} is not supported"),
    )
}

fn compile(
    storage: &storage::StorageEngine,
    current_schema: Option<String>,
    search_path: Vec<String>,
    sql: &str,
) -> Result<Limited> {
    let Some((dml_sql, tail_clauses)) = split_dml_and_tail_for_parse(sql)? else {
        return Err(Error::internal("an UPDATE or DELETE without ORDER BY and LIMIT"));
    };

    let parser = crate::sql::Parser::new();
    let statement = parser.parse_one(&dml_sql)?;
    let (from, selection) = match &statement {
        Statement::Update { table, selection, .. } => (vec![table.clone()], selection.clone()),
        Statement::Delete(delete) => match &delete.from {
            FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from) => {
                (from.clone(), delete.selection.clone())
            }
        },
        _ => return Err(Error::internal("an UPDATE or DELETE expected")),
    };
    let Statement::Query(mut query) = parser.parse_one(&format!("SELECT * FROM t {tail_clauses} FOR UPDATE"))? else {
        return Err(Error::internal("a query expected"));
    };
    if query.locks.len() != 1 || query.fetch.is_some() {
        return Err(Error::sql_state(
            "42601",
            "syntax error in the ORDER BY or LIMIT of an UPDATE or DELETE",
        ));
    }
    let limit = query.limit.take();
    let offset = query.offset.take().map(|offset| offset.value);
    let whole = matches!(statement, Statement::Delete(_)) && limit.is_none() && offset.is_none();
    // A caller may have asked `is_limited` before the session's dialect was known.
    if crate::sql::params::sql_dialect_is_postgres() && !whole {
        return Err(Error::sql_state(
            "42601",
            "syntax error: UPDATE and DELETE have no ORDER BY or LIMIT in PostgreSQL",
        ));
    }
    if offset.is_some() && crate::sql::params::sql_dialect_name() == "mysql" {
        return Err(Error::sql_state(
            "42601",
            "syntax error: the LIMIT of an UPDATE or DELETE takes a row count only",
        ));
    }
    let order: Vec<Expr> = query
        .order_by
        .iter()
        .flat_map(|order| order.exprs.iter().map(|item| item.expr.clone()))
        .collect();
    let by_constant = order.iter().any(|expr| matches!(expr, Expr::Value(_)));
    if by_constant && !whole {
        return Err(Error::sql_state(
            "42P10",
            "ORDER BY of an UPDATE or DELETE must name columns, not a constant",
        ));
    }
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Err(Error::internal("a SELECT expected"));
    };
    select.from = from;
    select.selection = selection;

    let catalog = storage.catalog();
    let planner = crate::sql::Planner::with_catalog(&catalog)
        .with_current_schema(current_schema)
        .with_search_path(search_path)
        .with_sql(dml_sql);
    let dml = planner.statement_to_plan(statement)?;
    let (table, returning) = match &dml {
        LogicalPlan::Update {
            table_name, returning, ..
        }
        | LogicalPlan::Delete {
            table_name, returning, ..
        } => (table_name.clone(), returning.clone()),
        _ => return Err(unsupported("this relation")),
    };
    let is_view = storage.view_catalog().view_exists(&table)? || storage.mv_catalog().view_exists(&table)?;
    if is_view && !whole {
        return Err(unsupported("a view"));
    }
    let elsewhere = if storage::partition_catalog::partitioned_table(storage, &table)?.is_some() {
        Some("a partitioned table")
    } else if storage.has_any_inherits() && !catalog.get_inherits_descendants(&table)?.is_empty() {
        Some("a table with inheriting tables")
    } else if storage.has_any_rules() && !catalog.list_rules_for_table(&table)?.is_empty() {
        Some("a table with rules")
    } else {
        None
    };
    if let Some(what) = elsewhere {
        if !whole {
            return Err(unsupported(what));
        }
    }

    let order_reads = if order.is_empty() {
        None
    } else {
        let mut reads = query.clone();
        reads.order_by = None;
        reads.locks.clear();
        if let SetExpr::Select(select) = reads.body.as_mut() {
            select.projection = order.into_iter().map(ast::SelectItem::UnnamedExpr).collect();
        }
        Some(planner.statement_to_plan_unchecked(Statement::Query(reads))?)
    };
    // Every column is read to pick the rows, but none is shown: what the
    // statement needs to read is checked with `dml` and `order_reads`.
    let rows = if is_view || elsewhere.is_some() || by_constant {
        None
    } else {
        Some(planner.statement_to_plan_unchecked(Statement::Query(query))?)
    };
    Ok(Limited {
        dml,
        table,
        returning,
        rows,
        whole,
        order_reads,
        limit,
        offset,
    })
}

/// The row count `expr` gives; `None` for no bound, which a negative number is
/// in SQLite. A `NULL` is refused: it must not turn into every row.
fn count(clause: &str, expr: Option<&Expr>, params: &[Value]) -> Result<Option<usize>> {
    let number = |text: &str| text.trim().parse::<i128>().ok();
    let value = match expr {
        None => return Ok(None),
        Some(Expr::Value(SqlValue::Number(text, _) | SqlValue::SingleQuotedString(text))) => number(text),
        Some(Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        }) => match expr.as_ref() {
            Expr::Value(SqlValue::Number(text, _)) => number(text).map(|n| -n),
            _ => None,
        },
        Some(Expr::Value(SqlValue::Placeholder(name))) => {
            let bound = name
                .strip_prefix('$')
                .and_then(|n| n.parse::<usize>().ok())
                .and_then(|n| n.checked_sub(1))
                .and_then(|at| params.get(at))
                .ok_or_else(|| Error::query_execution(format!("no value was given for {clause} {name}")))?;
            match bound {
                Value::Int2(n) => Some(i128::from(*n)),
                Value::Int4(n) => Some(i128::from(*n)),
                Value::Int8(n) => Some(i128::from(*n)),
                Value::String(text) => number(text),
                _ => None,
            }
        }
        Some(_) => None,
    };
    let refused = || Error::sql_state("22023", format!("{clause} of an UPDATE or DELETE must be a row count"));
    let value = value.ok_or_else(refused)?;
    if value < 0 {
        return if crate::sql::params::sql_dialect_name() == "mysql" {
            Err(refused())
        } else {
            Ok(None)
        };
    }
    usize::try_from(value).map(Some).map_err(|_| refused())
}

/// Check the privileges of the statement from its text, for `Gate::statement`.
pub fn check_sql_privileges(
    gate: &crate::privileges::gate::Gate<'_>,
    current_schema: Option<String>,
    search_path: Vec<String>,
    sql: &str,
) -> Result<()> {
    check_privileges(gate, &compile(gate.storage(), current_schema, search_path, sql)?)
}

fn check_privileges(gate: &crate::privileges::gate::Gate<'_>, limited: &Limited) -> Result<()> {
    gate.statement(&limited.dml)?;
    match &limited.order_reads {
        Some(reads) => gate.statement(reads),
        None => Ok(()),
    }
}

impl EmbeddedDatabase {
    fn compile_limited_dml(&self, sql: &str) -> Result<Limited> {
        compile(&self.storage, self.current_schema(), self.current_search_path(), sql)
    }

    /// The columns the statement's `RETURNING` answers with, if it has one.
    pub(crate) fn limited_dml_returning_schema(&self, sql: &str) -> Result<Option<Schema>> {
        let limited = self.compile_limited_dml(sql)?;
        match &limited.returning {
            Some(items) => {
                let (_, table, _) = self.resolve_table_or_view_schema(&limited.table)?;
                Self::returning_schema(&table, items).map(Some)
            }
            None => Ok(None),
        }
    }

    /// The rows of the statement's `RETURNING` and their columns, for a session
    /// that sent it as a query.
    pub(crate) fn limited_dml_rows_for_session(
        &self,
        session_id: crate::session::SessionId,
        sql: &str,
        params: &[Value],
    ) -> Result<(Vec<Tuple>, Arc<Schema>)> {
        let schema = {
            let _identity = self.session_statement_guard(session_id, sql)?;
            let in_transaction = self.session_has_open_transaction(session_id);
            let (_, _branch_scope) = self.branch_statement_gate(sql, in_transaction)?;
            let _schema_override = self.session_schema_override_guard(session_id);
            self.limited_dml_returning_schema(sql)?
        };
        let (_, rows) = self.execute_params_returning_for_session_expecting(session_id, sql, params, None)?;
        Ok((rows, Arc::new(schema.unwrap_or_else(|| Schema::new(Vec::new())))))
    }

    /// Run the statement inside `txn`: the number of rows it changed and its
    /// `RETURNING` rows.
    pub(crate) fn execute_limited_dml(
        &self,
        sql: &str,
        params: &[Value],
        txn: &storage::Transaction,
    ) -> Result<(u64, Vec<Tuple>)> {
        let limited = self.compile_limited_dml(sql)?;
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            check_privileges(&gate, &limited)?;
        }
        let table = &limited.table;
        // Here the statement runs on other tables than the one it names.
        let elsewhere = if self.partition_is_parent(table) {
            Some("a partitioned table")
        } else if self.storage.has_any_inherits() && !self.storage.catalog().get_inherits_descendants(table)?.is_empty()
        {
            Some("a table with inheriting tables")
        } else if self.storage.has_any_rules() && !self.storage.catalog().list_rules_for_table(table)?.is_empty() {
            Some("a table with rules")
        } else {
            None
        };
        let rows = match elsewhere {
            Some(what) if !limited.whole => return Err(unsupported(what)),
            Some(_) => None,
            None => limited.rows.as_ref(),
        };
        let limit = count("LIMIT", limited.limit.as_ref(), params)?;
        let offset = count("OFFSET", limited.offset.as_ref(), params)?.unwrap_or(0);

        // One statement, one unit: see `execute_merge_into`.
        self.savepoint_establish(txn, STATEMENT_SAVEPOINT);
        let outcome = self.run_limited_dml(&limited, rows, limit, offset, params, txn);
        if outcome.is_err() {
            // The statement's own error is the one to report.
            let _ = self.savepoint_rollback_to(txn, STATEMENT_SAVEPOINT);
        }
        let _ = Self::savepoint_release(txn, STATEMENT_SAVEPOINT);
        outcome
    }

    fn run_limited_dml(
        &self,
        limited: &Limited,
        rows: Option<&LogicalPlan>,
        limit: Option<usize>,
        offset: usize,
        params: &[Value],
        txn: &storage::Transaction,
    ) -> Result<(u64, Vec<Tuple>)> {
        // Every row of the WHERE, in no order.
        let in_no_order = || self.execute_plan_with_params(&limited.dml, params, Some(txn));
        let Some(rows) = rows else {
            return in_no_order();
        };
        if limit.is_none() && offset == 0 && limited.order_reads.is_none() {
            return in_no_order();
        }
        let pick = LogicalPlan::Limit {
            input: Box::new(rows.clone()),
            limit: limit.unwrap_or(usize::MAX),
            offset,
            limit_param: None,
            offset_param: None,
        };
        let picked = self
            .query_plan_with_params(&pick, params, Some(txn))?
            .iter()
            .enumerate()
            .map(|(place, row)| row.row_id.map(|row_id| (row_id, place)))
            .collect::<Option<HashMap<u64, usize>>>()
            .ok_or_else(|| Error::internal("a row to change was picked without its identity"))?;
        if picked.is_empty() {
            if limited.whole {
                // For the triggers that fire once per statement.
                return in_no_order();
            }
            return Ok((0, Vec::new()));
        }
        let most = picked.len() as u64;
        let gate = RowGate::on(&limited.table, GatedRows::Ordered(picked));
        let (changed, rows) = self.execute_plan_with_params(&limited.dml, params, Some(txn))?;
        // Nothing may have gone past the gate: that would be the statement
        // without its LIMIT. The savepoint takes it back.
        if !gate.was_taken() || changed > most {
            return Err(Error::internal("an UPDATE or DELETE did not keep to its LIMIT"));
        }
        Ok((changed, rows))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn the_clauses_are_found_where_they_are_clauses() {
        for (sql, tail) in [
            ("DELETE FROM t LIMIT 1", Some("LIMIT 1")),
            ("DELETE FROM t WHERE a = ? LIMIT ?", Some("LIMIT ?")),
            (
                "UPDATE t SET a = 'x' ORDER BY b, c DESC LIMIT 1",
                Some("ORDER BY b, c DESC LIMIT 1"),
            ),
            ("UPDATE t SET a = f(1) LIMIT $1", Some("LIMIT $1")),
            ("DELETE FROM t WHERE a IS NULL ORDER BY a", Some("ORDER BY a")),
            ("DELETE FROM t RETURNING * LIMIT -1", Some("LIMIT -1")),
            ("UPDATE t SET v = returning LIMIT 1", Some("LIMIT 1")),
            (
                "UPDATE t SET v = returning ORDER BY id LIMIT 1",
                Some("ORDER BY id LIMIT 1"),
            ),
            ("DELETE FROM t AS returning LIMIT 1", Some("LIMIT 1")),
            ("DELETE FROM t returning LIMIT 1", Some("LIMIT 1")),
            ("DELETE FROM t WHERE id = returning LIMIT 1", Some("LIMIT 1")),
            ("UPDATE t SET v = 1 RETURNING order", None),
            ("UPDATE t SET v = 1 RETURNING limit", None),
            ("UPDATE t SET v = 1 RETURNING order by", None),
            // `limit` and `order` as names, and the clauses of a query inside.
            ("UPDATE t SET limit = 1 WHERE limit > 2", None),
            ("UPDATE t SET a = limit, b = 2 WHERE \"order\" = 1", None),
            ("DELETE FROM t WHERE a IN (SELECT a FROM u ORDER BY a LIMIT 1)", None),
            ("DELETE FROM t WHERE a = 'x LIMIT 1' -- LIMIT 1", None),
            ("DELETE FROM t; SELECT 1 LIMIT 1", None),
        ] {
            assert_eq!(tail_start(sql).and_then(|at| sql.get(at..)), tail, "{sql}");
        }
        assert!(!is_limited("SELECT * FROM t ORDER BY a LIMIT 1"));
        assert!(!is_limited("INSERT INTO t SELECT * FROM u LIMIT 1"));
    }

    #[test]
    fn a_count_is_a_number_or_refused() {
        let number = |text: &str| Expr::Value(SqlValue::Number(text.to_string(), false));
        let parameter = Expr::Value(SqlValue::Placeholder("$2".to_string()));
        assert_eq!(count("LIMIT", None, &[]).unwrap(), None);
        assert_eq!(count("LIMIT", Some(&number("0")), &[]).unwrap(), Some(0));
        assert_eq!(count("LIMIT", Some(&number("12")), &[]).unwrap(), Some(12));
        assert!(count("LIMIT", Some(&number("1.5")), &[]).is_err());
        let params = |value: Value| [Value::Null, value];
        assert_eq!(
            count("LIMIT", Some(&parameter), &params(Value::Int8(7))).unwrap(),
            Some(7)
        );
        assert_eq!(
            count("LIMIT", Some(&parameter), &params(Value::String("7".to_string()))).unwrap(),
            Some(7)
        );
        assert_eq!(
            count("LIMIT", Some(&parameter), &params(Value::Int4(-1))).unwrap(),
            None
        );
        assert!(count("LIMIT", Some(&parameter), &params(Value::Null)).is_err());
        assert!(count("LIMIT", Some(&parameter), &[]).is_err());
    }

    #[test]
    fn split_dml_and_tail_for_parse_handles_returning_and_columns() {
        assert_eq!(
            split_dml_and_tail_for_parse("UPDATE t SET v = 1 WHERE k = 2 ORDER BY id LIMIT 1 RETURNING id, v").unwrap(),
            Some((
                "UPDATE t SET v = 1 WHERE k = 2 RETURNING id, v".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("DELETE FROM t ORDER BY id DESC LIMIT $1 RETURNING *").unwrap(),
            Some((
                "DELETE FROM t RETURNING *".to_string(),
                "ORDER BY id DESC LIMIT $1".to_string()
            ))
        );
        // Column named `returning` in ORDER BY must stay in `tail_clauses`, while
        // the real trailing RETURNING clause moves onto `dml_sql`.
        let guard = crate::sql::sqlite_compat::enter_embedded_positional_params(true);
        assert_eq!(
            split_dml_and_tail_for_parse("UPDATE t SET v = ? ORDER BY returning LIMIT ? RETURNING returning").unwrap(),
            Some((
                "UPDATE t SET v = $1 RETURNING returning".to_string(),
                "ORDER BY returning LIMIT $2".to_string()
            ))
        );
        drop(guard);
        assert_eq!(
            split_dml_and_tail_for_parse("UPDATE t SET v = 1 ORDER BY t.returning LIMIT 1").unwrap(),
            Some((
                "UPDATE t SET v = 1".to_string(),
                "ORDER BY t.returning LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("DELETE FROM t WHERE id = 1").unwrap(),
            None
        );
        assert_eq!(
            split_dml_and_tail_for_parse("UPDATE t SET name = 'hello' ORDER BY id LIMIT 1 RETURNING left(name, 2)")
                .unwrap(),
            Some((
                "UPDATE t SET name = 'hello' RETURNING left(name, 2)".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("UPDATE t SET name = 'world' ORDER BY id LIMIT 1 RETURNING right(name, 2)")
                .unwrap(),
            Some((
                "UPDATE t SET name = 'world' RETURNING right(name, 2)".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("UPDATE t SET v = 1 ORDER BY id LIMIT 1 RETURNING .5").unwrap(),
            Some((
                "UPDATE t SET v = 1 RETURNING .5".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("UPDATE t SET v = 1 ORDER BY id LIMIT 1 RETURNING ||/ 27").unwrap(),
            Some((
                "UPDATE t SET v = 1 RETURNING ||/ 27".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("DELETE FROM t ORDER BY 5 BETWEEN SYMMETRIC returning + 1 AND 10 LIMIT 1")
                .unwrap(),
            Some((
                "DELETE FROM t".to_string(),
                "ORDER BY 5 BETWEEN SYMMETRIC returning + 1 AND 10 LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse(
                "UPDATE ret_kw_t SET sort = sort + 1 ORDER BY id LIMIT 1 RETURNING qualify IS NOT NULL"
            )
            .unwrap(),
            Some((
                "UPDATE ret_kw_t SET sort = sort + 1 RETURNING qualify IS NOT NULL".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("DELETE FROM ret_kw_t ORDER BY id LIMIT 1 RETURNING prewhere NOT IN (0, 2)")
                .unwrap(),
            Some((
                "DELETE FROM ret_kw_t RETURNING prewhere NOT IN (0, 2)".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse(
                "UPDATE ret_kw_t SET sort = sort + 1 ORDER BY id LIMIT 1 RETURNING qualify::text"
            )
            .unwrap(),
            Some((
                "UPDATE ret_kw_t SET sort = sort + 1 RETURNING qualify::text".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("UPDATE t SET v = 1 ORDER BY id LIMIT 1 RETURNING left, right").unwrap(),
            Some((
                "UPDATE t SET v = 1 RETURNING left, right".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("DELETE FROM t ORDER BY id LIMIT 1 RETURNING returning + 1").unwrap(),
            Some((
                "DELETE FROM t RETURNING returning + 1".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("UPDATE t SET v = returning ORDER BY id LIMIT 1 RETURNING returning").unwrap(),
            Some((
                "UPDATE t SET v = returning RETURNING returning".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("DELETE FROM t AS returning LIMIT 1 RETURNING -1").unwrap(),
            Some((
                "DELETE FROM t AS returning RETURNING -1".to_string(),
                "LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("DELETE FROM t AS returning ORDER BY id LIMIT 1 RETURNING -1").unwrap(),
            Some((
                "DELETE FROM t AS returning RETURNING -1".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("DELETE FROM t LIMIT 1 RETURNING returning - 1").unwrap(),
            Some((
                "DELETE FROM t RETURNING returning - 1".to_string(),
                "LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("DELETE FROM t returning ORDER BY id LIMIT 1 RETURNING returning - 1")
                .unwrap(),
            Some((
                "DELETE FROM t returning RETURNING returning - 1".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
        assert_eq!(
            split_dml_and_tail_for_parse("DELETE FROM t RETURNING returning ORDER BY id LIMIT 1").unwrap(),
            Some((
                "DELETE FROM t RETURNING returning".to_string(),
                "ORDER BY id LIMIT 1".to_string()
            ))
        );
    }
}
