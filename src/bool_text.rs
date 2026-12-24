//! The text form of a boolean: one reader for every place a client can write
//! one (parameters, literals, casts, array elements, COPY, HTTP).

use crate::{Error, Result};

/// What PostgreSQL reads from `text`: any unique prefix of `true`, `false`,
/// `yes`, `no`, `on` and `off`, in any case, or `1` and `0`; blanks around it
/// do not count. `None` for anything else (`o` alone could be either word).
pub(crate) fn read(text: &str) -> Option<bool> {
    let word = text
        .trim_matches(|c: char| matches!(c, ' ' | '\t'..='\r'))
        .to_ascii_lowercase();
    match word.as_str() {
        "" | "o" => None,
        "1" | "on" => Some(true),
        "0" | "of" | "off" => Some(false),
        prefix if "true".starts_with(prefix) || "yes".starts_with(prefix) => Some(true),
        prefix if "false".starts_with(prefix) || "no".starts_with(prefix) => Some(false),
        _ => None,
    }
}

/// [`read`], with PostgreSQL's error for a text that is no boolean (22P02).
pub(crate) fn parse(text: &str) -> Result<bool> {
    read(text).ok_or_else(|| Error::sql_state("22P02", format!("invalid input syntax for type boolean: \"{text}\"")))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::{parse, read};

    /// The answers of PostgreSQL 18.4 to `SELECT '<text>'::boolean`.
    #[test]
    fn reads_what_postgresql_reads() {
        for text in [
            "t", "tr", "tru", "true", "TRUE", "True", "y", "ye", "yes", "YES", "on", "ON", "1", " true ", "\t t \n",
        ] {
            assert_eq!(read(text), Some(true), "{text:?}");
        }
        for text in [
            "f", "fa", "FAL", "false", "False", "n", "no", "NO", "of", "off", "OFF", "0", " 0 ",
        ] {
            assert_eq!(read(text), Some(false), "{text:?}");
        }
        for text in [
            "", " ", "o", "2", "01", "10", "truee", "yess", "offf", "t t", "maybe", "wahr",
        ] {
            assert_eq!(read(text), None, "{text:?}");
        }
    }

    #[test]
    fn refuses_with_the_code_and_the_text_as_given() {
        let refused = parse(" maybe ").unwrap_err();
        assert_eq!(refused.raised_sqlstate(), Some("22P02"));
        assert_eq!(
            refused.to_string(),
            "invalid input syntax for type boolean: \" maybe \""
        );
    }
}
