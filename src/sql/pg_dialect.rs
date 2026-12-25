//! The dialect every statement is parsed with: the parser library's PostgreSQL
//! dialect, with the constructs it reads differently from PostgreSQL corrected.

use sqlparser::ast::{Expr, Statement};
use sqlparser::dialect::{Dialect, PostgreSqlDialect, Precedence};
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use std::any::TypeId;

/// PostgreSQL's SQL. Everything not listed as corrected is the library's own
/// [`PostgreSqlDialect`]:
///
/// * `a IS [NOT] DISTINCT FROM b`: the library reads `b` as a whole expression,
///   so an `AND` or `OR` that follows ends up inside the comparison. `b` ends
///   where an operator binds less than `IS`. PostgreSQL has no `IS` after it; the
///   library takes one as part of `b`, and so does this dialect.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgDialect;

const PG: PostgreSqlDialect = PostgreSqlDialect {};

impl Dialect for PgDialect {
    /// The parser asks "is this PostgreSQL?" by type.
    fn dialect(&self) -> TypeId {
        TypeId::of::<PostgreSqlDialect>()
    }

    fn parse_infix(&self, parser: &mut Parser<'_>, expr: &Expr, _precedence: u8) -> Option<Result<Expr, ParserError>> {
        let negated = if parser.parse_keywords(&[Keyword::IS, Keyword::DISTINCT, Keyword::FROM]) {
            false
        } else if parser.parse_keywords(&[Keyword::IS, Keyword::NOT, Keyword::DISTINCT, Keyword::FROM]) {
            true
        } else {
            return None;
        };
        // Just below `IS`, so that `b IS NULL` is read as the operand.
        let right = match parser.parse_subexpr(self.prec_value(Precedence::Is).saturating_sub(1)) {
            Ok(right) => Box::new(right),
            Err(e) => return Some(Err(e)),
        };
        let left = Box::new(expr.clone());
        Some(Ok(if negated {
            Expr::IsNotDistinctFrom(left, right)
        } else {
            Expr::IsDistinctFrom(left, right)
        }))
    }

    fn identifier_quote_style(&self, identifier: &str) -> Option<char> {
        PG.identifier_quote_style(identifier)
    }

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        PG.is_delimited_identifier_start(ch)
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        PG.is_identifier_start(ch)
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        PG.is_identifier_part(ch)
    }

    fn supports_unicode_string_literal(&self) -> bool {
        PG.supports_unicode_string_literal()
    }

    fn is_custom_operator_part(&self, ch: char) -> bool {
        PG.is_custom_operator_part(ch)
    }

    fn get_next_precedence(&self, parser: &Parser<'_>) -> Option<Result<u8, ParserError>> {
        PG.get_next_precedence(parser)
    }

    fn parse_statement(&self, parser: &mut Parser<'_>) -> Option<Result<Statement, ParserError>> {
        PG.parse_statement(parser)
    }

    fn supports_filter_during_aggregation(&self) -> bool {
        PG.supports_filter_during_aggregation()
    }

    fn supports_group_by_expr(&self) -> bool {
        PG.supports_group_by_expr()
    }

    fn prec_value(&self, prec: Precedence) -> u8 {
        PG.prec_value(prec)
    }

    fn allow_extract_custom(&self) -> bool {
        PG.allow_extract_custom()
    }

    fn allow_extract_single_quotes(&self) -> bool {
        PG.allow_extract_single_quotes()
    }

    fn supports_create_index_with_clause(&self) -> bool {
        PG.supports_create_index_with_clause()
    }

    fn supports_explain_with_utility_options(&self) -> bool {
        PG.supports_explain_with_utility_options()
    }

    fn supports_listen_notify(&self) -> bool {
        PG.supports_listen_notify()
    }

    fn supports_factorial_operator(&self) -> bool {
        PG.supports_factorial_operator()
    }

    fn supports_comment_on(&self) -> bool {
        PG.supports_comment_on()
    }

    fn supports_load_extension(&self) -> bool {
        PG.supports_load_extension()
    }

    fn supports_named_fn_args_with_colon_operator(&self) -> bool {
        PG.supports_named_fn_args_with_colon_operator()
    }

    fn supports_named_fn_args_with_expr_name(&self) -> bool {
        PG.supports_named_fn_args_with_expr_name()
    }
}

/// Does `sql`, one expression or a list of them, mean something else to
/// [`PgDialect`] than to the library's dialect? A text that an earlier version
/// stored was read with the latter, and so was everything made from it.
pub(crate) fn reads_anew(sql: &str) -> bool {
    let mentioned = sql
        .as_bytes()
        .windows(8)
        .any(|word| word.eq_ignore_ascii_case(b"DISTINCT"));
    mentioned && expressions(&PG, sql) != expressions(&PgDialect, sql)
}

fn expressions(dialect: &dyn Dialect, sql: &str) -> Option<Vec<Expr>> {
    let mut parser = super::stmt_depth::parser(dialect, sql).ok()?;
    parser.parse_comma_separated(|parser| parser.parse_expr()).ok()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn condition(sql: &str) -> Result<Expr, ParserError> {
        Parser::new(&PgDialect)
            .try_with_sql(sql)
            .and_then(|mut p| p.parse_expr())
    }

    /// Each condition reads as the same condition with the first part in
    /// parentheses does.
    #[test]
    fn distinct_from_ends_before_and_or() {
        for (written, meant) in [
            (
                "a IS DISTINCT FROM true AND b = 1",
                "(a IS DISTINCT FROM true) AND b = 1",
            ),
            (
                "a IS NOT DISTINCT FROM true OR b = 1",
                "(a IS NOT DISTINCT FROM true) OR b = 1",
            ),
            ("NOT a IS DISTINCT FROM b AND c", "(NOT a IS DISTINCT FROM b) AND c"),
            (
                "a IS DISTINCT FROM b + 1 AND c OR d",
                "((a IS DISTINCT FROM (b + 1)) AND c) OR d",
            ),
            // A comparison binds more than IS.
            ("a IS DISTINCT FROM b = c", "a IS DISTINCT FROM (b = c)"),
            // Not PostgreSQL's: an `IS` that follows belongs to the operand.
            ("a IS DISTINCT FROM b IS NULL", "a IS DISTINCT FROM (b IS NULL)"),
            (
                "a IS NOT DISTINCT FROM b IS NOT TRUE AND c",
                "(a IS NOT DISTINCT FROM (b IS NOT TRUE)) AND c",
            ),
            (
                "a IS DISTINCT FROM b IS DISTINCT FROM c OR d",
                "(a IS DISTINCT FROM (b IS DISTINCT FROM c)) OR d",
            ),
        ] {
            assert_eq!(
                unnested(condition(written).unwrap()),
                unnested(condition(meant).unwrap()),
                "{written}"
            );
        }
        assert!(condition("a IS NULL AND b IS NOT NULL").is_ok());
    }

    #[test]
    fn a_text_that_changed_its_meaning_is_told_apart() {
        assert!(reads_anew("OLD.a IS DISTINCT FROM NEW.a AND NEW.b = 1"));
        assert!(reads_anew("lower(c), (a IS NOT DISTINCT FROM b OR c = '')"));
        for same in [
            "a IS DISTINCT FROM b",
            "b = 1 AND a IS DISTINCT FROM b",
            "a IS DISTINCT FROM (b AND c)",
            "a IS DISTINCT FROM b IS NULL",
            "(a IS DISTINCT FROM b) AND c",
            "deleted_at IS NULL",
        ] {
            assert!(!reads_anew(same), "{same}");
        }
    }

    /// The operators of the test conditions, without the parentheses.
    fn unnested(expr: Expr) -> Expr {
        let inner = |e: Box<Expr>| Box::new(unnested(*e));
        match expr {
            Expr::Nested(e) => unnested(*e),
            Expr::BinaryOp { left, op, right } => Expr::BinaryOp {
                left: inner(left),
                op,
                right: inner(right),
            },
            Expr::UnaryOp { op, expr } => Expr::UnaryOp { op, expr: inner(expr) },
            Expr::IsDistinctFrom(a, b) => Expr::IsDistinctFrom(inner(a), inner(b)),
            Expr::IsNotDistinctFrom(a, b) => Expr::IsNotDistinctFrom(inner(a), inner(b)),
            other => other,
        }
    }

    /// The parser recognises the dialect as PostgreSQL's.
    #[test]
    fn is_postgresql_to_the_parser() {
        let dialect: &dyn Dialect = &PgDialect;
        assert!(dialect.is::<PostgreSqlDialect>());
    }
}
