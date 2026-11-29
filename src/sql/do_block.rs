//! `DO [LANGUAGE name] <code> [LANGUAGE name]`: an anonymous code block.
//!
//! The SQL parser has no grammar for `DO`; both executor families pre-parse it
//! here into [`super::LogicalPlan::Do`], which the engine runs through the
//! procedural interpreter in the statement's transaction (as `CALL` runs a
//! procedure body).
//!
//! The code is a dollar-quoted string (`$$ … $$`, `$tag$ … $tag$`) or a
//! standard string literal (`'…'`, with `''` for a quote). The language
//! defaults to `plpgsql`, and `plpgsql` is the only one run; another is
//! refused (`language … does not exist`, 42704).

use crate::{Error, Result};

/// True when `sql` starts with the keyword `DO` followed by a space, a quote,
/// a `$` or the end of the text: a cheap gate, the parse decides the rest.
pub fn looks_like_do(sql: &str) -> bool {
    let head = sql.trim_start();
    let bytes = head.as_bytes();
    if !bytes.get(..2).is_some_and(|w| w.eq_ignore_ascii_case(b"DO")) {
        return false;
    }
    match bytes.get(2) {
        None => true,
        Some(c) => c.is_ascii_whitespace() || *c == b'$' || *c == b'\'',
    }
}

/// `(language, body)` of a `DO` statement; `None` when `sql` is not one.
pub fn parse_do(sql: &str) -> Result<Option<(String, String)>> {
    if !looks_like_do(sql) {
        return Ok(None);
    }
    let text = sql.trim().trim_end_matches(';').trim_end();
    // Past the `DO` keyword (two ASCII bytes).
    let mut rest = text.get(2..).unwrap_or("").trim_start();
    let mut language: Option<String> = None;
    if let Some((lang, after)) = take_language(rest)? {
        language = Some(lang);
        rest = after;
    }
    if language.is_none() && !rest.starts_with(['$', '\'']) {
        // Not PostgreSQL's DO (MySQL has a `DO expr` statement of its own):
        // left to the parser, as before.
        return Ok(None);
    }
    let (body, after) = take_code(rest)?;
    let after = after.trim_start();
    if !after.is_empty() {
        match take_language(after)? {
            Some((lang, tail)) if language.is_none() && tail.trim().is_empty() => language = Some(lang),
            _ => {
                return Err(Error::sql_parse(format!(
                    "syntax error at or near \"{}\" in DO",
                    first_word(after)
                )))
            }
        }
    }
    let language = language.unwrap_or_else(|| "plpgsql".to_string());
    Ok(Some((language, body)))
}

/// The refusal of a `DO` whose language is not run here.
pub fn check_language(language: &str) -> Result<()> {
    if language.eq_ignore_ascii_case("plpgsql") {
        Ok(())
    } else {
        Err(Error::query_execution(format!(
            "language \"{language}\" does not exist (DO runs plpgsql) [42704]"
        )))
    }
}

fn first_word(s: &str) -> &str {
    let end = s.find(char::is_whitespace).unwrap_or(s.len());
    s.get(..end).unwrap_or(s)
}

/// `LANGUAGE <name>` at the start of `s`: the name (lowercased, quotes
/// removed) and the text after it.
fn take_language(s: &str) -> Result<Option<(String, &str)>> {
    let bytes = s.as_bytes();
    let kw = b"LANGUAGE";
    if !bytes.get(..kw.len()).is_some_and(|w| w.eq_ignore_ascii_case(kw)) {
        return Ok(None);
    }
    match bytes.get(kw.len()) {
        Some(c) if c.is_ascii_whitespace() => {}
        _ => return Ok(None),
    }
    let after = s.get(kw.len()..).unwrap_or("").trim_start();
    let (name, tail) = if let Some(quoted) = after.strip_prefix('"') {
        let end = quoted
            .find('"')
            .ok_or_else(|| Error::sql_parse("unterminated quoted language name in DO"))?;
        (
            quoted.get(..end).unwrap_or("").to_string(),
            quoted.get(end + 1..).unwrap_or(""),
        )
    } else if let Some(quoted) = after.strip_prefix('\'') {
        let end = quoted
            .find('\'')
            .ok_or_else(|| Error::sql_parse("unterminated quoted language name in DO"))?;
        (
            quoted.get(..end).unwrap_or("").to_lowercase(),
            quoted.get(end + 1..).unwrap_or(""),
        )
    } else {
        let end = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(after.len());
        if end == 0 {
            return Err(Error::sql_parse("DO: LANGUAGE must be followed by a name"));
        }
        (
            after.get(..end).unwrap_or("").to_lowercase(),
            after.get(end..).unwrap_or(""),
        )
    };
    Ok(Some((name, tail.trim_start())))
}

/// The code string at the start of `s` and the text after it.
fn take_code(s: &str) -> Result<(String, &str)> {
    if let Some(rest) = s.strip_prefix('$') {
        let tag_end = rest
            .find('$')
            .ok_or_else(|| Error::sql_parse("DO: unterminated dollar-quoted string"))?;
        let tag = rest.get(..tag_end).unwrap_or("");
        if !tag.chars().all(|c| c.is_alphanumeric() || c == '_') || tag.starts_with(|c: char| c.is_ascii_digit()) {
            return Err(Error::sql_parse("DO: malformed dollar-quote tag"));
        }
        let closer = format!("${tag}$");
        let body_and_rest = rest.get(tag_end + 1..).unwrap_or("");
        let close = body_and_rest
            .find(&closer)
            .ok_or_else(|| Error::sql_parse("DO: unterminated dollar-quoted string"))?;
        let body = body_and_rest.get(..close).unwrap_or("").to_string();
        let after = body_and_rest.get(close + closer.len()..).unwrap_or("");
        return Ok((body, after));
    }
    if let Some(rest) = s.strip_prefix('\'') {
        let mut body = String::new();
        let mut chars = rest.char_indices().peekable();
        while let Some((i, c)) = chars.next() {
            if c == '\'' {
                if matches!(chars.peek(), Some((_, '\''))) {
                    body.push('\'');
                    chars.next();
                    continue;
                }
                return Ok((body, rest.get(i + 1..).unwrap_or("")));
            }
            body.push(c);
        }
        return Err(Error::sql_parse("DO: unterminated quoted string"));
    }
    Err(Error::sql_parse(
        "DO expects its code as a string: DO $$ … $$ or DO '…'",
    ))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn ok(sql: &str) -> (String, String) {
        parse_do(sql).unwrap().unwrap()
    }

    #[test]
    fn the_forms_of_do() {
        assert_eq!(
            ok("DO $$ BEGIN NULL; END $$"),
            ("plpgsql".into(), " BEGIN NULL; END ".into())
        );
        assert_eq!(ok("do $x$ BEGIN END $x$;").1, " BEGIN END ");
        assert_eq!(ok("DO LANGUAGE plpgsql $$BEGIN END$$").0, "plpgsql");
        assert_eq!(ok("DO $$BEGIN END$$ LANGUAGE PLPGSQL;").0, "plpgsql");
        assert_eq!(
            ok("DO 'BEGIN RAISE NOTICE ''hi''; END'").1,
            "BEGIN RAISE NOTICE 'hi'; END"
        );
        assert_eq!(ok("DO LANGUAGE plperl $$x$$").0, "plperl");
        // A `$$` inside a tagged body is body text.
        assert_eq!(ok("DO $b$ SELECT $$a$$ $b$").1, " SELECT $$a$$ ");
    }

    #[test]
    fn not_a_do_statement() {
        assert!(parse_do("DOUBLE").unwrap().is_none());
        assert!(parse_do("SELECT 1").unwrap().is_none());
        assert!(!looks_like_do("domain"));
        // MySQL's `DO expr` is not ours.
        assert!(parse_do("DO SLEEP(0)").unwrap().is_none());
    }

    #[test]
    fn malformed_do_is_a_syntax_error() {
        assert!(parse_do("DO $$ BEGIN END").is_err());
        assert!(parse_do("DO LANGUAGE plpgsql 42").is_err());
        assert!(parse_do("DO $$ BEGIN END $$ garbage").is_err());
    }

    #[test]
    fn only_plpgsql_runs() {
        assert!(check_language("plpgsql").is_ok());
        assert!(check_language("PLPGSQL").is_ok());
        assert!(check_language("sql").is_err());
    }
}
