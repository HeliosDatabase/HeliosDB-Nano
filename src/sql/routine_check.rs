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
use super::procedural::ProceduralParser;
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
        "sql" => {
            // `$1` / `$name` are placeholders at call time; parse with a literal in their place.
            let text = interpolate_sql_placeholders(body, |_| Some("NULL".to_string()));
            Parser::new()
                .parse(&text)
                .map(|_| ())
                .map_err(|e| Error::query_execution(format!("{kind} '{name}': syntax error in its SQL body: {e}")))
        }
        "plpgsql" => {
            let block = ProceduralParser::new(body).parse_block().map_err(|e| {
                Error::query_execution(format!("{kind} '{name}': syntax error in its PL/pgSQL body: {e}"))
            })?;
            if is_function {
                FunctionRegistry::reject_unevaluable_constructs(name, &block)?;
            }
            Ok(())
        }
        other => Err(Error::query_execution(format!(
            "language \"{other}\" does not exist (supported: {}) [42704]",
            SUPPORTED_LANGUAGES.join(", ")
        ))),
    }
}
