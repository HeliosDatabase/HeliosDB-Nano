//! Statements that never become a plan.
//!
//! A few statements are answered before the planner sees them: `SET` and
//! `RESET` of a setting, and `COMMENT ON`. The gate checks plans, so these are
//! checked here, from the same precheck every statement entry point runs
//! (`EmbeddedDatabase::privilege_precheck`), and only for a role that is not
//! a superuser.
//!
//! * A setting whose value every connection shares (the foreign-key
//!   validation switches, the server-level parameters) is for superusers: one
//!   role must not switch off a check for everybody else. A setting of the
//!   session itself stays the session's own business.
//! * `COMMENT ON` needs the owner of what it describes, as in PostgreSQL.

use crate::{EmbeddedDatabase, Result};

use super::catalog::{FUNCTION, PUBLIC, SCHEMA, SEQUENCE};
use super::gate::{self, Gate};
use super::statement::Resolver;

/// Settings stored once for the whole database, beside the server-level
/// parameters (`sql::is_server_level`).
const SHARED_SETTINGS: [&str; 3] = ["fk_validation_source", "fk_validation", "foreign_key_checks"];

/// Check a statement's text (comments already stripped) for `gate`'s role.
pub(super) fn check(db: &EmbeddedDatabase, gate: &Gate<'_>, stripped: &str) -> Result<()> {
    let text = stripped.trim().trim_end_matches(';').trim_end();
    if let Some(parameter) = shared_setting(text) {
        return Err(gate::denied_to(&format!("set parameter \"{parameter}\"")));
    }
    comment(db, gate, text)
}

/// `text` without its first word, when that word is `word`.
fn strip_word<'t>(text: &'t str, word: &str) -> Option<&'t str> {
    let head = text.get(..word.len())?;
    let rest = text.get(word.len()..)?;
    let boundary = rest.chars().next().is_none_or(char::is_whitespace);
    (head.eq_ignore_ascii_case(word) && boundary).then(|| rest.trim_start())
}

/// The shared setting a `SET` / `RESET` statement names, if it names one.
fn shared_setting(text: &str) -> Option<String> {
    let rest = strip_word(text, "SET").or_else(|| strip_word(text, "RESET"))?;
    let rest = ["LOCAL", "SESSION", "GLOBAL"]
        .iter()
        .find_map(|scope| strip_word(rest, scope))
        .unwrap_or(rest);
    let name: String = rest
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '@'))
        .collect::<String>()
        .to_ascii_lowercase();
    // `helios.fk_validation`, `@@session.foreign_key_checks`: the last part names it.
    let bare = name.rsplit('.').next().unwrap_or("").trim_start_matches('@');
    if SHARED_SETTINGS.contains(&bare) || crate::sql::is_server_level(bare) {
        return Some(bare.to_string());
    }
    // The listeners recognise the foreign-key switches by the name appearing
    // anywhere before the value: whatever spelling reaches them is refused.
    let lower = rest.to_ascii_lowercase();
    let end = [lower.find('='), lower.find(" to ")].into_iter().flatten().min();
    let target = end.and_then(|end| lower.get(..end)).unwrap_or(&lower);
    SHARED_SETTINGS
        .iter()
        .find(|shared| target.contains(*shared))
        .map(|shared| (*shared).to_string())
}

/// The parts of a possibly qualified name: unquoted parts fold to lower case.
fn name_parts(raw: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut part = String::new();
    let mut quoted = false;
    let mut was_quoted = false;
    let mut chars = raw.chars().peekable();
    let finish = |part: &mut String, was_quoted: &mut bool, parts: &mut Vec<String>| {
        let text = std::mem::take(part);
        parts.push(if *was_quoted { text } else { text.to_lowercase() });
        *was_quoted = false;
    };
    while let Some(c) = chars.next() {
        match c {
            '"' if quoted && chars.peek() == Some(&'"') => {
                chars.next();
                part.push('"');
            }
            '"' => {
                quoted = !quoted;
                was_quoted = true;
            }
            '.' if !quoted => finish(&mut part, &mut was_quoted, &mut parts),
            other => part.push(other),
        }
    }
    finish(&mut part, &mut was_quoted, &mut parts);
    parts
}

/// The object name a `COMMENT ON <kind>` is followed by, as written, and the
/// position of the last `.` outside quotes in it.
fn written_name(rest: &str) -> (&str, Option<usize>) {
    let mut quoted = false;
    let mut last_dot = None;
    let mut end = rest.len();
    for (index, c) in rest.char_indices() {
        match c {
            '"' => quoted = !quoted,
            '.' if !quoted => last_dot = Some(index),
            c if !quoted && (c.is_whitespace() || c == '(') => {
                end = index;
                break;
            }
            _ => {}
        }
    }
    (rest.get(..end).unwrap_or(rest), last_dot.filter(|dot| *dot < end))
}

/// `COMMENT ON <object>`: the owner of the object, when it is one whose owner
/// is recorded. An object that does not exist is left for the statement to
/// report.
fn comment(db: &EmbeddedDatabase, gate: &Gate<'_>, text: &str) -> Result<()> {
    let Some(rest) = strip_word(text, "COMMENT").and_then(|rest| strip_word(rest, "ON")) else {
        return Ok(());
    };
    let kinds: [(&[&str], &str); 10] = [
        (&["MATERIALIZED", "VIEW"], "relation"),
        (&["FOREIGN", "TABLE"], "relation"),
        (&["TABLE"], "relation"),
        (&["VIEW"], "relation"),
        (&["COLUMN"], "column"),
        (&["INDEX"], "index"),
        (&["SEQUENCE"], "sequence"),
        (&["SCHEMA"], "schema"),
        (&["FUNCTION"], "function"),
        (&["PROCEDURE"], "procedure"),
    ];
    let found = kinds.iter().find_map(|(words, kind)| {
        words
            .iter()
            .try_fold(rest, |rest, word| strip_word(rest, word))
            .map(|rest| (*kind, rest))
    });
    let Some((kind, rest)) = found else {
        return Ok(());
    };
    let rest = strip_word(rest, "IF")
        .and_then(|rest| strip_word(rest, "EXISTS"))
        .unwrap_or(rest);
    let (written, last_dot) = written_name(rest);
    if written.is_empty() {
        return Ok(());
    }
    let resolver = super::SessionResolver { db };
    let last_part = || name_parts(written).pop().unwrap_or_default();
    match kind {
        "relation" => gate.require_relation_owner(&resolver.relation(written)),
        "column" => match last_dot.and_then(|dot| written.get(..dot)) {
            Some(table) => gate.require_relation_owner(&resolver.relation(table)),
            None => Ok(()),
        },
        "index" => match db.storage.catalog().get_index_definition(&last_part()) {
            Ok(Some(definition)) => gate.require_relation_owner(&definition.table_name),
            _ => Ok(()),
        },
        "sequence" => gate.require_existing_owner(SEQUENCE, &last_part(), "sequence"),
        "schema" => {
            let schema = last_part();
            if schema == PUBLIC || db.storage.catalog().schema_exists(&schema).unwrap_or(true) {
                gate.require_owner(SCHEMA, &schema, "schema")
            } else {
                Ok(())
            }
        }
        _ => gate.require_existing_owner(FUNCTION, &gate::routine_key(&last_part()), kind),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_settings_every_connection_shares_are_recognised_in_every_spelling() {
        for (sql, parameter) in [
            ("SET fk_validation = off", "fk_validation"),
            ("set helios.fk_validation=off", "fk_validation"),
            ("SET LOCAL fk_validation = off", "fk_validation"),
            ("SET SESSION fk_validation TO off", "fk_validation"),
            ("SET foreign_key_checks = 0", "foreign_key_checks"),
            ("SET @@foreign_key_checks = 0", "foreign_key_checks"),
            ("SET @@session.foreign_key_checks = 0", "foreign_key_checks"),
            ("SET GLOBAL foreign_key_checks = 0", "foreign_key_checks"),
            ("SET fk_validation_source = proxy", "fk_validation_source"),
            ("RESET fk_validation", "fk_validation"),
            ("RESET helios.fk_validation_source", "fk_validation_source"),
            ("RESET foreign_key_checks", "foreign_key_checks"),
            ("SET \"fk_validation\" = off", "fk_validation"),
            ("SET time_travel_enabled = off", "time_travel_enabled"),
            ("SET default_compression TO 'zstd'", "default_compression"),
        ] {
            assert_eq!(shared_setting(sql).as_deref(), Some(parameter), "{sql}");
        }
    }

    #[test]
    fn a_setting_of_the_session_itself_is_not_a_shared_one() {
        for sql in [
            "SET statement_timeout = 0",
            "SET search_path TO public",
            "SET application_name = 'fk_validation'",
            "SET search_path TO fk_validation",
            "SET NAMES utf8mb4",
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            "SET CONSTRAINTS ALL DEFERRED",
            "SET bulk_load_mode = on",
            "RESET ALL",
            "RESET statement_timeout",
            "SETTLE fk_validation = off",
            "SELECT 'SET fk_validation = off'",
            "SHOW fk_validation",
        ] {
            assert_eq!(shared_setting(sql), None, "{sql}");
        }
    }

    #[test]
    fn names_fold_unless_quoted_and_split_outside_quotes() {
        assert_eq!(name_parts("Orders"), vec!["orders"]);
        assert_eq!(name_parts("Sales.Orders"), vec!["sales", "orders"]);
        assert_eq!(name_parts("\"Sales\".\"My.Orders\""), vec!["Sales", "My.Orders"]);
        assert_eq!(name_parts("\"a\"\"b\""), vec!["a\"b"]);
        assert_eq!(written_name("t.v IS 'x.y'"), ("t.v", Some(1)));
        assert_eq!(written_name("\"a.b\" IS 'x'"), ("\"a.b\"", None));
        assert_eq!(written_name("f(int) IS 'x'"), ("f", None));
    }
}
