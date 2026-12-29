//! Creation-time validation of routine bodies (`CREATE FUNCTION` / `CREATE PROCEDURE`).
//!
//! A body that can never run is reported when the routine is created, not at
//! the first call. Only what can be decided from the text alone is checked:
//! the language, the syntax of every statement, and (for functions) PL/pgSQL
//! constructs the interpreter refuses inside a function. The session setting
//! `check_function_bodies` turns the body check off.

use super::functions::FunctionRegistry;
use super::interpolate::interpolate_sql_placeholders;
use super::parser::Parser;
use super::procedural::ProceduralStatement;
use super::routine_cache::parsed_block_checked;
use crate::{Error, Result};

/// Languages the engine runs.
pub const SUPPORTED_LANGUAGES: &[&str] = &["sql", "plpgsql"];

/// Validate a routine body. `is_function` selects the stricter function gate.
///
/// With `check_function_bodies = off` (as `pg_dump` scripts set it) only the
/// language is checked, as in PostgreSQL; the body is then checked by its
/// first call.
pub fn validate_routine_body(kind: &str, name: &str, language: &str, body: &str, is_function: bool) -> Result<()> {
    let lang = language.to_lowercase();
    if SUPPORTED_LANGUAGES.contains(&lang.as_str()) && !super::params::check_function_bodies_enabled() {
        return Ok(());
    }
    match lang.as_str() {
        "sql" if body.trim().is_empty() => Ok(()),
        "sql" if starts_with_return(body) => Err(Error::query_execution(format!(
            "{kind} '{name}': the SQL-standard body `RETURN <expression>` is not supported; \
             write it as AS $$ SELECT <expression> $$ [0A000]"
        ))),
        "sql" => {
            // `$1` / `$name` are placeholders at call time; parse with a literal in their place.
            let text = interpolate_sql_placeholders(body, |_| Some("NULL".to_string()));
            match Parser::new().parse(&text) {
                Ok(_) => Ok(()),
                Err(e) if e.raised_sqlstate() == Some("54001") => Err(e),
                // A statement the engine reads itself, before the SQL parser
                // (`REFRESH MATERIALIZED VIEW`, `ALTER SEQUENCE`, branch and
                // session commands …): the parser's refusal says nothing
                // about it. Left to the first call, as before this check.
                Err(_) if names_an_engine_statement(&text) => Ok(()),
                Err(e) => Err(Error::query_execution(format!(
                    "{kind} '{name}': syntax error in its SQL body: {e}"
                ))),
            }
        }
        "plpgsql" => {
            // Parsed through the body cache: the first call finds it there.
            let block = parsed_block_checked(body).map_err(|e| {
                if e.raised_sqlstate().is_some() {
                    e
                } else {
                    Error::query_execution(format!("{kind} '{name}': syntax error in its PL/pgSQL body: {e}"))
                }
            })?;
            if is_function {
                FunctionRegistry::reject_unevaluable_constructs(name, &block)?;
            } else if returns_a_value(&block.statements)
                || block.exception_handlers.iter().any(|h| returns_a_value(&h.body))
            {
                return Err(Error::query_execution(format!(
                    "{kind} '{name}': RETURN cannot have a parameter in a procedure [42804]"
                )));
            }
            Ok(())
        }
        other => Err(Error::query_execution(format!(
            "language \"{other}\" does not exist (supported: {}) [42704]",
            SUPPORTED_LANGUAGES.join(", ")
        ))),
    }
}

/// First words of the statements that are not (only) the SQL parser's: the
/// engine has readers of its own for forms of them, so a body holding one is
/// not judged by the parser alone. Queries and row changes (`SELECT`, `WITH`,
/// `VALUES`, `INSERT`, `UPDATE`, `DELETE`) are deliberately not here.
const ENGINE_STATEMENT_HEADS: &[&str] = &[
    "ALTER",
    "ANALYZE",
    "BEGIN",
    "CALL",
    "CLOSE",
    "COMMENT",
    "COMMIT",
    "COPY",
    "CREATE",
    "DEALLOCATE",
    "DECLARE",
    "DISCARD",
    "DO",
    "DROP",
    "EXECUTE",
    "EXPLAIN",
    "FETCH",
    "GRANT",
    "LISTEN",
    "LOCK",
    "MERGE",
    "MOVE",
    "NOTIFY",
    "PREPARE",
    "REFRESH",
    "REINDEX",
    "RESET",
    "REVOKE",
    "ROLLBACK",
    "SAVEPOINT",
    "SET",
    "SHOW",
    "SWITCHOVER",
    "TRUNCATE",
    "UNLISTEN",
    "USE",
    "VACUUM",
];

/// Does any statement of `text` start with one of [`ENGINE_STATEMENT_HEADS`]?
/// The split on `;` is deliberately crude: a `;` inside a literal can only
/// make this say yes more often, which leaves the body to its first call.
fn names_an_engine_statement(text: &str) -> bool {
    let stripped = Parser::strip_sql_comments(text);
    stripped.split(';').any(|statement| {
        let statement = statement.trim_start();
        let end = statement
            .find(|c: char| !c.is_ascii_alphabetic())
            .unwrap_or(statement.len());
        let word = statement.get(..end).unwrap_or("");
        ENGINE_STATEMENT_HEADS
            .iter()
            .any(|head| word.eq_ignore_ascii_case(head))
    })
}

/// Does the body start with the keyword `RETURN` (the SQL-standard
/// `RETURNS t RETURN expr` form, stored as that text)?
fn starts_with_return(body: &str) -> bool {
    let head = body.trim_start();
    head.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("RETURN"))
        && head
            .get(6..7)
            .is_some_and(|c| c.starts_with(|c: char| c.is_whitespace() || c == '('))
}

/// Does any statement, at any depth, `RETURN` a value?
fn returns_a_value(statements: &[ProceduralStatement]) -> bool {
    statements.iter().any(|statement| match statement {
        ProceduralStatement::Return { value } => value.is_some(),
        ProceduralStatement::If {
            then_block,
            elsif_branches,
            else_block,
            ..
        } => {
            returns_a_value(then_block)
                || elsif_branches.iter().any(|(_, body)| returns_a_value(body))
                || else_block.as_deref().is_some_and(returns_a_value)
        }
        ProceduralStatement::Case {
            when_branches,
            else_block,
        }
        | ProceduralStatement::SimpleCase {
            when_branches,
            else_block,
            ..
        } => {
            when_branches.iter().any(|(_, body)| returns_a_value(body))
                || else_block.as_deref().is_some_and(returns_a_value)
        }
        ProceduralStatement::Loop { body, .. }
        | ProceduralStatement::While { body, .. }
        | ProceduralStatement::ForNumeric { body, .. }
        | ProceduralStatement::ForQuery { body, .. } => returns_a_value(body),
        ProceduralStatement::Block(block) => {
            returns_a_value(&block.statements) || block.exception_handlers.iter().any(|h| returns_a_value(&h.body))
        }
        _ => false,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn the_return_form_is_recognised() {
        assert!(starts_with_return("RETURN x * 2"));
        assert!(starts_with_return("  return(1)"));
        assert!(!starts_with_return("RETURNING"));
        assert!(!starts_with_return("SELECT 1"));
    }

    #[test]
    fn a_statement_the_engine_reads_itself_is_left_to_the_first_call() {
        assert!(names_an_engine_statement("REFRESH MATERIALIZED VIEW mv"));
        assert!(names_an_engine_statement("select 1; alter sequence s restart"));
        assert!(!names_an_engine_statement("INSERTT INTO t VALUES (9)"));
        assert!(!names_an_engine_statement("SELECT settings FROM t"));
        validate_routine_body("Procedure", "p", "sql", "REFRESH MATERIALIZED VIEW mv", false).unwrap();
        assert!(validate_routine_body("Procedure", "p", "sql", "INSERTT INTO t VALUES (9)", false).is_err());
    }

    #[test]
    fn a_procedure_that_returns_a_value_is_refused() {
        let e = validate_routine_body(
            "Procedure",
            "p",
            "plpgsql",
            "BEGIN IF 1 = 1 THEN RETURN 1; END IF; END",
            false,
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("RETURN cannot have a parameter in a procedure"), "{e}");
        validate_routine_body("Procedure", "p", "plpgsql", "BEGIN RETURN; END", false).unwrap();
    }

    #[test]
    fn deep_engine_statement_sql_body_propagates_54001() {
        let body = format!("CREATE TABLE t_deep (a INT DEFAULT 1{})", " + 1".repeat(2000));
        let err = validate_routine_body("Function", "f", "sql", &body, true)
            .expect_err("deep CREATE TABLE SQL body must propagate 54001");
        assert_eq!(err.raised_sqlstate(), Some("54001"), "unexpected error: {err}");
    }
}
