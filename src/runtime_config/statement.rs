//! The configuration statements: `ALTER SYSTEM SET|RESET`, `RELOAD CONFIG` and
//! `SELECT pg_reload_conf()`. sqlparser has no grammar for them, so the engine
//! recognises them before parsing.

/// One configuration statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigStatement {
    /// `ALTER SYSTEM SET key = value` (`Some`), or `= DEFAULT` / `RESET key` (`None`).
    AlterSystem { key: String, value: Option<String> },
    /// `ALTER SYSTEM RESET ALL`.
    AlterSystemResetAll,
    /// `RELOAD CONFIG` / `RELOAD CONFIGURATION`.
    Reload,
}

/// Split off the first whitespace-delimited word of `text`.
fn word(text: &str) -> Option<(&str, &str)> {
    let text = text.trim_start();
    if text.is_empty() {
        return None;
    }
    let end = text.find(char::is_whitespace).unwrap_or(text.len());
    Some((text.get(..end)?, text.get(end..)?))
}

fn strip_terminator(sql: &str) -> &str {
    let trimmed = sql.trim();
    trimmed.strip_suffix(';').map_or(trimmed, str::trim_end)
}

/// A parameter name: `section.key`, optionally double-quoted, lower-cased.
fn parameter_name(text: &str) -> Option<String> {
    let name = text.trim();
    let name = name.strip_prefix('"').and_then(|n| n.strip_suffix('"')).unwrap_or(name);
    let valid = !name.is_empty()
        && name
            .split('.')
            .all(|segment| !segment.is_empty() && segment.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'));
    valid.then(|| name.to_ascii_lowercase())
}

/// The configuration statement `sql` is, if it is one. `Err` for an
/// `ALTER SYSTEM` that is malformed (the caller reports a syntax error).
pub fn parse(sql: &str) -> Option<std::result::Result<ConfigStatement, String>> {
    let text = strip_terminator(crate::protocol::postgres::handler::pg_skip_leading_comments(sql));
    let (first, rest) = word(text)?;
    if first.eq_ignore_ascii_case("RELOAD") {
        let (second, tail) = word(rest)?;
        let is_config = second.eq_ignore_ascii_case("CONFIG") || second.eq_ignore_ascii_case("CONFIGURATION");
        return (is_config && tail.trim().is_empty()).then_some(Ok(ConfigStatement::Reload));
    }
    if !first.eq_ignore_ascii_case("ALTER") {
        return None;
    }
    let (second, rest) = word(rest)?;
    if !second.eq_ignore_ascii_case("SYSTEM") {
        return None;
    }
    Some(parse_alter_system(rest))
}

fn parse_alter_system(rest: &str) -> std::result::Result<ConfigStatement, String> {
    const USAGE: &str = "syntax: ALTER SYSTEM SET name = value | DEFAULT, or ALTER SYSTEM RESET name | ALL";
    let (verb, rest) = word(rest).ok_or(USAGE)?;
    if verb.eq_ignore_ascii_case("RESET") {
        let target = rest.trim();
        if target.eq_ignore_ascii_case("ALL") {
            return Ok(ConfigStatement::AlterSystemResetAll);
        }
        let key = parameter_name(target).ok_or(USAGE)?;
        return Ok(ConfigStatement::AlterSystem { key, value: None });
    }
    if !verb.eq_ignore_ascii_case("SET") {
        return Err(USAGE.to_string());
    }
    // `name = value` or `name TO value`; the name may touch the `=`, and the
    // value may hold one (`TO 'a=b'`), so the name ends at the first `=` or
    // blank.
    let rest = rest.trim_start();
    let name_end = rest.find(|c: char| c == '=' || c.is_whitespace()).unwrap_or(rest.len());
    let name = rest.get(..name_end).ok_or(USAGE)?;
    let tail = rest.get(name_end..).ok_or(USAGE)?.trim_start();
    let value = if let Some(value) = tail.strip_prefix('=') {
        value
    } else {
        let (to, value) = word(tail).ok_or(USAGE)?;
        if !to.eq_ignore_ascii_case("TO") {
            return Err(USAGE.to_string());
        }
        value
    };
    let key = parameter_name(name).ok_or(USAGE)?;
    let value = value.trim();
    if value.is_empty() {
        return Err(USAGE.to_string());
    }
    if value.eq_ignore_ascii_case("DEFAULT") {
        return Ok(ConfigStatement::AlterSystem { key, value: None });
    }
    Ok(ConfigStatement::AlterSystem {
        key,
        value: Some(value.to_string()),
    })
}

/// Whether `sql` is `SELECT pg_reload_conf()` (any case, optional
/// `pg_catalog.` and terminator). Only the bare call is recognised; the
/// function inside a larger query is not.
pub fn is_select_pg_reload_conf(sql: &str) -> bool {
    let text = strip_terminator(crate::protocol::postgres::handler::pg_skip_leading_comments(sql));
    let Some((first, rest)) = word(text) else {
        return false;
    };
    if !first.eq_ignore_ascii_case("SELECT") {
        return false;
    }
    // Asked of every statement: a longer SELECT is never the bare call, and
    // is turned away before anything is allocated.
    if rest.len() > 64 {
        return false;
    }
    if !rest
        .as_bytes()
        .windows(14)
        .any(|w| w.eq_ignore_ascii_case(b"pg_reload_conf"))
    {
        return false;
    }
    let call: String = rest
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect::<String>()
        .to_ascii_lowercase();
    call == "pg_reload_conf()" || call == "pg_catalog.pg_reload_conf()"
}
