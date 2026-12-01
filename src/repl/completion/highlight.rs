//! ANSI SQL + Pipe-SQL syntax highlighting and dimmed inline ghost hints.

use std::borrow::Cow;
use std::io::IsTerminal;

use rustyline::Context;

use super::catalog::CompletionCatalog;
use super::context::complete_in_context;

fn colors_enabled() -> bool {
    std::env::var_os("NO_COLOR").is_none() && std::io::stdout().is_terminal()
}

/// Highlight a SQL / Pipe-SQL / meta-command input line with ANSI escapes when
/// stdout is a color-capable terminal.
pub fn highlight_sql_line(line: &str) -> Cow<'_, str> {
    if line.is_empty() || !colors_enabled() {
        return Cow::Borrowed(line);
    }

    // Meta-command line (`\d`, `\pipe on`, …).
    if line.trim_start().starts_with('\\') {
        let lead_len = line.len() - line.trim_start().len();
        let lead = line.get(..lead_len).unwrap_or("");
        let rest = line.get(lead_len..).unwrap_or("");
        let cmd_end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        let cmd = rest.get(..cmd_end).unwrap_or("");
        let tail = rest.get(cmd_end..).unwrap_or("");
        return Cow::Owned(format!("{lead}\x1b[1;36m{cmd}\x1b[0m{tail}"));
    }

    let mut out = String::with_capacity(line.len() + 32);
    let bytes = line.as_bytes();
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        // Line comment `-- ...`
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            let comment = line.get(i..).unwrap_or("");
            out.push_str("\x1b[2m");
            out.push_str(comment);
            out.push_str("\x1b[0m");
            break;
        }
        // Single-quoted literal `'...'`
        if b == b'\'' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes.get(i) == Some(&b'\\') {
                    i = (i + 2).min(bytes.len());
                    continue;
                }
                if bytes.get(i) == Some(&b'\'') {
                    i += 1;
                    if bytes.get(i) == Some(&b'\'') {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            out.push_str("\x1b[32m");
            out.push_str(line.get(start..i).unwrap_or(""));
            out.push_str("\x1b[0m");
            continue;
        }
        // Pipe operator `|>`
        if b == b'|' && bytes.get(i + 1) == Some(&b'>') {
            out.push_str("\x1b[1;35m|>\x1b[0m");
            i += 2;
            continue;
        }
        // Identifier or SQL keyword
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() {
                let c = bytes.get(i).copied().unwrap_or(0);
                if c.is_ascii_alphanumeric() || c == b'_' {
                    i += 1;
                } else {
                    break;
                }
            }
            let word = line.get(start..i).unwrap_or("");
            if is_highlight_keyword(word) {
                out.push_str("\x1b[1;34m");
                out.push_str(word);
                out.push_str("\x1b[0m");
            } else {
                out.push_str(word);
            }
            continue;
        }
        // Numeric literal
        if b.is_ascii_digit() {
            let start = i;
            while i < bytes.len() {
                let c = bytes.get(i).copied().unwrap_or(0);
                if c.is_ascii_digit() || c == b'.' {
                    i += 1;
                } else {
                    break;
                }
            }
            out.push_str("\x1b[33m");
            out.push_str(line.get(start..i).unwrap_or(""));
            out.push_str("\x1b[0m");
            continue;
        }
        // Copy one UTF-8 character verbatim
        if let Some(ch) = line.get(i..).and_then(|s| s.chars().next()) {
            out.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }

    Cow::Owned(out)
}

/// Dimmed ghost hint when the cursor is at the end of `line`.
pub fn compute_ghost_hint(
    catalog: &CompletionCatalog,
    open_prefix: &str,
    line: &str,
    pos: usize,
    ctx: &Context<'_>,
    pipe_mode: bool,
) -> Option<String> {
    if pos < line.len() || line.trim().is_empty() {
        return None;
    }

    // 1. Recent history prefix match (fish-style).
    for idx in (0..ctx.history().len()).rev() {
        if let Ok(Some(res)) = ctx.history().get(idx, rustyline::history::SearchDirection::Reverse) {
            let entry = res.entry.as_ref();
            if entry.len() > line.len() && entry.starts_with(line) && !entry.get(line.len()..)?.contains('\n') {
                return Some(entry.get(line.len()..)?.to_string());
            }
        }
    }

    // 2. Pipe mode contextual nudge right after `FROM <table> `.
    if pipe_mode && open_prefix.trim().is_empty() && line.ends_with(' ') && !line.contains("|>") {
        let words: Vec<&str> = line.split_whitespace().collect();
        if words.len() == 2 && words.first().is_some_and(|w| w.eq_ignore_ascii_case("FROM")) {
            return Some("|> WHERE …".to_string());
        }
    }

    // 3. Single unambiguous or top identifier/keyword suffix when typing >= 2 chars.
    let (word_start, pairs) = complete_in_context(catalog, open_prefix, line, pos, pipe_mode);
    let typed_len = pos.saturating_sub(word_start);
    if typed_len >= 2 {
        let first = pairs.first()?;
        if first.replacement.len() > typed_len {
            let typed = line.get(word_start..pos)?;
            if first
                .replacement
                .get(..typed_len)
                .is_some_and(|head| head.eq_ignore_ascii_case(typed))
            {
                return Some(first.replacement.get(typed_len..)?.to_string());
            }
        }
    }

    None
}

/// Render the hint dimmed in color terminals.
pub fn highlight_ghost_hint(hint: &str) -> Cow<'_, str> {
    if colors_enabled() {
        Cow::Owned(format!("\x1b[2m{hint}\x1b[0m"))
    } else {
        Cow::Borrowed(hint)
    }
}

fn is_highlight_keyword(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "SELECT"
            | "FROM"
            | "WHERE"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "OUTER"
            | "ON"
            | "USING"
            | "GROUP"
            | "BY"
            | "HAVING"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "EXTEND"
            | "AGGREGATE"
            | "WINDOW"
            | "RENAME"
            | "UNION"
            | "INTERSECT"
            | "EXCEPT"
            | "SEARCH"
            | "INSERT"
            | "INTO"
            | "VALUES"
            | "UPDATE"
            | "SET"
            | "DELETE"
            | "MERGE"
            | "RETURNING"
            | "CREATE"
            | "ALTER"
            | "DROP"
            | "TABLE"
            | "INDEX"
            | "VIEW"
            | "MATERIALIZED"
            | "BRANCH"
            | "USE"
            | "SHOW"
            | "BEGIN"
            | "COMMIT"
            | "ROLLBACK"
            | "SAVEPOINT"
            | "EXPLAIN"
            | "ANALYZE"
            | "WITH"
            | "AS"
            | "DISTINCT"
            | "AND"
            | "OR"
            | "NOT"
            | "IN"
            | "EXISTS"
            | "BETWEEN"
            | "LIKE"
            | "ILIKE"
            | "IS"
            | "NULL"
            | "TRUE"
            | "FALSE"
            | "CASE"
            | "WHEN"
            | "THEN"
            | "ELSE"
            | "END"
            | "ASC"
            | "DESC"
    )
}
