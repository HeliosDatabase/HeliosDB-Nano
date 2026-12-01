//! The option list of `COPY … FROM STDIN | TO STDOUT`, read as PostgreSQL 18 reads it: the
//! parenthesised form (`WITH (FORMAT csv, HEADER true)`) and the older keyword form
//! (`WITH CSV HEADER`, `DELIMITER AS ','`).
//!
//! An option Nano does not implement is an error naming it, never ignored: `HEADER` is honoured,
//! `FREEZE` is accepted with a notice, and `DELIMITER`, `NULL`, `QUOTE`, `ESCAPE`, `ENCODING` and
//! `ON_ERROR` are accepted only with their default value.

use super::copy::CopyFormat;

/// The options of one COPY statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CopyOptions {
    pub format: CopyFormat,
    /// `HEADER`: the first line holds column names (skipped on input, written on output).
    pub header: bool,
    /// `FREEZE`: accepted, has no effect (the handler says so with a notice).
    pub freeze: bool,
}

/// A refused option list: the SQLSTATE and the message for the client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CopyOptionError {
    pub code: &'static str,
    pub message: String,
}

fn err(code: &'static str, message: impl Into<String>) -> CopyOptionError {
    CopyOptionError {
        code,
        message: message.into(),
    }
}

/// SQLSTATE 42601: syntax error (unknown or repeated option).
const SYNTAX: &str = "42601";
/// SQLSTATE 22023: invalid parameter value.
const BAD_VALUE: &str = "22023";
/// SQLSTATE 0A000: feature not supported.
const UNSUPPORTED: &str = "0A000";

#[derive(Debug, Clone, PartialEq, Eq)]
enum Tok {
    Word(String),
    Str(String),
    Open,
    Close,
    Comma,
    Star,
}

fn tokenize(s: &str) -> Result<Vec<Tok>, CopyOptionError> {
    let chars: Vec<char> = s.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while let Some(&c) = chars.get(i) {
        match c {
            c if c.is_whitespace() => i += 1,
            '(' => {
                out.push(Tok::Open);
                i += 1;
            }
            ')' => {
                out.push(Tok::Close);
                i += 1;
            }
            ',' => {
                out.push(Tok::Comma);
                i += 1;
            }
            '*' => {
                out.push(Tok::Star);
                i += 1;
            }
            ';' => i += 1,
            '\'' => {
                let (text, next) = quoted(&chars, i + 1, false)?;
                out.push(Tok::Str(text));
                i = next;
            }
            'E' | 'e' if chars.get(i + 1) == Some(&'\'') => {
                let (text, next) = quoted(&chars, i + 2, true)?;
                out.push(Tok::Str(text));
                i = next;
            }
            '"' => {
                let mut j = i + 1;
                let mut word = String::new();
                loop {
                    match chars.get(j) {
                        None => return Err(err(SYNTAX, "unterminated quoted identifier in COPY options")),
                        Some('"') if chars.get(j + 1) == Some(&'"') => {
                            word.push('"');
                            j += 2;
                        }
                        Some('"') => break,
                        Some(c) => {
                            word.push(*c);
                            j += 1;
                        }
                    }
                }
                out.push(Tok::Word(word));
                i = j + 1;
            }
            _ => {
                let mut j = i;
                let mut word = String::new();
                while let Some(&c) = chars.get(j) {
                    if c.is_whitespace() || matches!(c, '(' | ')' | ',' | '\'' | ';') {
                        break;
                    }
                    word.push(c);
                    j += 1;
                }
                out.push(Tok::Word(word.to_ascii_lowercase()));
                i = j;
            }
        }
    }
    Ok(out)
}

/// A single-quoted literal starting after its opening quote; `escapes` for `E'…'`.
fn quoted(chars: &[char], mut i: usize, escapes: bool) -> Result<(String, usize), CopyOptionError> {
    let mut text = String::new();
    loop {
        match chars.get(i) {
            None => return Err(err(SYNTAX, "unterminated quoted string in COPY options")),
            Some('\'') if chars.get(i + 1) == Some(&'\'') => {
                text.push('\'');
                i += 2;
            }
            Some('\'') => return Ok((text, i + 1)),
            Some('\\') if escapes => {
                let decoded = match chars.get(i + 1) {
                    Some('t') => '\t',
                    Some('n') => '\n',
                    Some('r') => '\r',
                    Some('b') => '\u{08}',
                    Some('f') => '\u{0C}',
                    Some(other) => *other,
                    None => return Err(err(SYNTAX, "unterminated quoted string in COPY options")),
                };
                text.push(decoded);
                i += 2;
            }
            Some(c) => {
                text.push(*c);
                i += 1;
            }
        }
    }
}

/// One option as written: its name and its value, if any.
#[derive(Debug)]
enum OptValue {
    None,
    Text(String),
    List,
}

/// Parse the text after `FROM STDIN` / `TO STDOUT`.
pub(super) fn parse(rest: &str, to_stdout: bool) -> Result<CopyOptions, CopyOptionError> {
    let mut toks = tokenize(rest)?;
    if matches!(toks.first(), Some(Tok::Word(w)) if w == "with") {
        toks.remove(0);
    }
    let opts = if matches!(toks.first(), Some(Tok::Open)) {
        parse_modern(&toks)?
    } else {
        parse_legacy(&toks)?
    };
    validate(opts, to_stdout)
}

fn parse_modern(toks: &[Tok]) -> Result<Vec<(String, OptValue)>, CopyOptionError> {
    let mut out = Vec::new();
    let mut i = 1; // past `(`
    loop {
        let name = match toks.get(i) {
            Some(Tok::Word(w)) => w.clone(),
            Some(Tok::Close) if out.is_empty() => break,
            _ => return Err(err(SYNTAX, "syntax error in COPY option list")),
        };
        i += 1;
        let value = match toks.get(i) {
            Some(Tok::Word(w)) => {
                i += 1;
                OptValue::Text(w.clone())
            }
            Some(Tok::Str(s)) => {
                i += 1;
                OptValue::Text(s.clone())
            }
            Some(Tok::Star) => {
                i += 1;
                OptValue::List
            }
            Some(Tok::Open) => {
                while !matches!(toks.get(i), Some(Tok::Close) | None) {
                    i += 1;
                }
                i += 1;
                OptValue::List
            }
            _ => OptValue::None,
        };
        out.push((name, value));
        match toks.get(i) {
            Some(Tok::Comma) => i += 1,
            Some(Tok::Close) => break,
            _ => return Err(err(SYNTAX, "syntax error in COPY option list")),
        }
    }
    if toks.len() > i + 1 {
        return Err(err(SYNTAX, "syntax error after COPY option list"));
    }
    Ok(out)
}

fn parse_legacy(toks: &[Tok]) -> Result<Vec<(String, OptValue)>, CopyOptionError> {
    let mut out = Vec::new();
    let mut i = 0;
    while let Some(tok) = toks.get(i) {
        let Tok::Word(word) = tok else {
            return Err(err(SYNTAX, "syntax error in COPY options"));
        };
        i += 1;
        match word.as_str() {
            "binary" => out.push(("format".to_string(), OptValue::Text("binary".into()))),
            "csv" => out.push(("format".to_string(), OptValue::Text("csv".into()))),
            "header" => out.push(("header".to_string(), OptValue::None)),
            "freeze" => out.push(("freeze".to_string(), OptValue::None)),
            "delimiter" | "null" | "quote" | "escape" | "encoding" => {
                if matches!(toks.get(i), Some(Tok::Word(w)) if w == "as") {
                    i += 1;
                }
                let Some(Tok::Str(value)) = toks.get(i) else {
                    return Err(err(
                        SYNTAX,
                        format!("COPY option {} needs a quoted value", word.to_uppercase()),
                    ));
                };
                i += 1;
                out.push((word.clone(), OptValue::Text(value.clone())));
            }
            "force" => {
                // FORCE QUOTE cols | FORCE NOT NULL cols | FORCE NULL cols
                let mut name = String::from("force");
                while let Some(Tok::Word(w)) = toks.get(i) {
                    if !matches!(w.as_str(), "quote" | "not" | "null") {
                        break;
                    }
                    name.push('_');
                    name.push_str(w);
                    i += 1;
                }
                while matches!(toks.get(i), Some(Tok::Word(_) | Tok::Comma | Tok::Star)) {
                    i += 1;
                }
                out.push((name, OptValue::List));
            }
            other => out.push((other.to_string(), OptValue::None)),
        }
    }
    Ok(out)
}

fn as_bool(name: &str, value: &OptValue) -> Result<bool, CopyOptionError> {
    match value {
        OptValue::None => Ok(true),
        OptValue::Text(v) => match v.to_ascii_lowercase().as_str() {
            "true" | "on" | "1" => Ok(true),
            "false" | "off" | "0" => Ok(false),
            _ => Err(err(SYNTAX, format!("{name} requires a Boolean value"))),
        },
        OptValue::List => Err(err(SYNTAX, format!("{name} requires a Boolean value"))),
    }
}

fn as_text(name: &str, value: &OptValue) -> Result<String, CopyOptionError> {
    match value {
        OptValue::Text(v) => Ok(v.clone()),
        _ => Err(err(SYNTAX, format!("{name} requires a parameter"))),
    }
}

fn validate(opts: Vec<(String, OptValue)>, to_stdout: bool) -> Result<CopyOptions, CopyOptionError> {
    let mut seen: Vec<String> = Vec::new();
    let mut format = CopyFormat::Text;
    let mut header = false;
    let mut freeze = false;
    let mut delimiter = None;
    let mut null = None;
    let mut quote = None;
    let mut escape = None;
    for (name, value) in &opts {
        if seen.contains(name) {
            return Err(err(SYNTAX, "conflicting or redundant options"));
        }
        seen.push(name.clone());
        match name.as_str() {
            "format" => {
                format = match as_text("format", value)?.to_ascii_lowercase().as_str() {
                    "text" => CopyFormat::Text,
                    "csv" => CopyFormat::Csv,
                    "binary" => CopyFormat::Binary,
                    other => return Err(err(BAD_VALUE, format!("COPY format \"{other}\" not recognized"))),
                }
            }
            "header" => {
                if matches!(value, OptValue::Text(v) if v.eq_ignore_ascii_case("match")) {
                    return Err(err(UNSUPPORTED, "COPY HEADER MATCH is not supported"));
                }
                header = as_bool("header", value)?;
            }
            "freeze" => freeze = as_bool("freeze", value)?,
            "delimiter" => delimiter = Some(as_text("delimiter", value)?),
            "null" => null = Some(as_text("null", value)?),
            "quote" => quote = Some(as_text("quote", value)?),
            "escape" => escape = Some(as_text("escape", value)?),
            "encoding" => {
                let enc = as_text("encoding", value)?;
                if !matches!(enc.to_ascii_uppercase().as_str(), "UTF8" | "UTF-8" | "UNICODE") {
                    return Err(err(
                        UNSUPPORTED,
                        format!("COPY ENCODING '{enc}' is not supported: only UTF8"),
                    ));
                }
            }
            "on_error" => {
                let v = as_text("on_error", value)?;
                if !v.eq_ignore_ascii_case("stop") {
                    return Err(err(
                        UNSUPPORTED,
                        format!("COPY ON_ERROR {v} is not supported: only STOP"),
                    ));
                }
            }
            "force_quote" | "force_not_null" | "force_null" | "default" | "log_verbosity" | "reject_limit" => {
                return Err(err(
                    UNSUPPORTED,
                    format!("COPY option {} is not supported", name.to_ascii_uppercase()),
                ));
            }
            other => return Err(err(SYNTAX, format!("option \"{other}\" not recognized"))),
        }
    }

    if format == CopyFormat::Binary {
        for (name, given) in [
            ("DELIMITER", delimiter.is_some()),
            ("NULL", null.is_some()),
            ("HEADER", header),
            ("QUOTE", quote.is_some()),
            ("ESCAPE", escape.is_some()),
        ] {
            if given {
                return Err(err(SYNTAX, format!("cannot specify {name} in BINARY mode")));
            }
        }
    }
    if format != CopyFormat::Csv {
        if quote.is_some() {
            return Err(err(UNSUPPORTED, "COPY QUOTE requires CSV mode"));
        }
        if escape.is_some() {
            return Err(err(UNSUPPORTED, "COPY ESCAPE requires CSV mode"));
        }
    }
    let (default_delimiter, default_null) = match format {
        CopyFormat::Csv => (",", ""),
        _ => ("\t", "\\N"),
    };
    let not_default = |name: &str| {
        err(
            UNSUPPORTED,
            format!("COPY {name} other than its default is not supported"),
        )
    };
    if delimiter.as_deref().is_some_and(|d| d != default_delimiter) {
        return Err(not_default("DELIMITER"));
    }
    if null.as_deref().is_some_and(|n| n != default_null) {
        return Err(not_default("NULL"));
    }
    if quote.as_deref().is_some_and(|q| q != "\"") {
        return Err(not_default("QUOTE"));
    }
    if escape.as_deref().is_some_and(|e| e != quote.as_deref().unwrap_or("\"")) {
        return Err(not_default("ESCAPE"));
    }
    if freeze && to_stdout {
        return Err(err(UNSUPPORTED, "COPY FREEZE cannot be used with COPY TO"));
    }
    Ok(CopyOptions { format, header, freeze })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn ok(s: &str) -> CopyOptions {
        parse(s, false).unwrap()
    }

    fn code(s: &str, to_stdout: bool) -> &'static str {
        parse(s, to_stdout).unwrap_err().code
    }

    #[test]
    fn formats_and_header() {
        assert_eq!(ok("").format, CopyFormat::Text);
        assert_eq!(ok("WITH (FORMAT csv)").format, CopyFormat::Csv);
        assert_eq!(ok("(FORMAT binary)").format, CopyFormat::Binary);
        assert_eq!(ok("WITH BINARY").format, CopyFormat::Binary);
        let c = ok("WITH CSV HEADER");
        assert_eq!((c.format, c.header), (CopyFormat::Csv, true));
        let c = ok("(FORMAT csv, HEADER true)");
        assert!(c.header);
        let c = ok("(FORMAT csv, HEADER off)");
        assert!(!c.header);
        assert!(ok("(FREEZE)").freeze);
    }

    #[test]
    fn defaults_are_accepted() {
        ok("(FORMAT csv, DELIMITER ',', NULL '', QUOTE '\"', ESCAPE '\"', ENCODING 'UTF8', ON_ERROR stop)");
        ok("(DELIMITER E'\\t', NULL '\\N')");
        ok("DELIMITER AS E'\\t'");
        ok("CSV DELIMITER ','");
    }

    #[test]
    fn unsupported_and_unknown_are_errors() {
        assert_eq!(code("(FORMAT csv, DELIMITER ';')", false), "0A000");
        assert_eq!(code("(NULL 'x')", false), "0A000");
        assert_eq!(code("(FORMAT csv, FORCE_QUOTE *)", false), "0A000");
        assert_eq!(code("CSV FORCE QUOTE a, b", false), "0A000");
        assert_eq!(code("(ON_ERROR ignore)", false), "0A000");
        assert_eq!(code("(HEADER match)", false), "0A000");
        assert_eq!(code("(ENCODING 'LATIN1')", false), "0A000");
        assert_eq!(code("(QUOTE '\"')", false), "0A000");
        assert_eq!(code("(FREEZE)", true), "0A000");
        assert_eq!(code("(BOGUS 1)", false), "42601");
        assert_eq!(code("(FORMAT csv, FORMAT text)", false), "42601");
        assert_eq!(code("(FORMAT binary, HEADER)", false), "42601");
        assert_eq!(code("(FORMAT xml)", false), "22023");
        assert_eq!(code("(HEADER maybe)", false), "42601");
        assert_eq!(code("(FORMAT)", false), "42601");
    }
}
