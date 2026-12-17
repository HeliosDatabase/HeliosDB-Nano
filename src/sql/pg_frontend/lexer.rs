//! Pure-Rust PostgreSQL 18 lexical scanner (`scan.l` specification).
//!
//! Produces byte-spanned tokens covering dollar-quoted strings, `E'...'`
//! escape strings, `U&'...'`, `B'...'`, `X'...'`, quoted identifiers, `$N`
//! positional parameters, nested `/* /* ... */ */` block comments, and
//! arbitrary PostgreSQL symbolic operators (`^@`, `#-`, `?-`, `@?`, `@@`, etc.).

use crate::{Error, Result};

/// Token classification for the pure-Rust PG 18 lexer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenKind {
    /// Bare identifier or unquoted keyword (raw slice preserves case).
    Word,
    /// Double-quoted identifier `"foo""bar"` (decoded name).
    QuotedIdent(String),
    /// Positional parameter `$1`, `$2`, ...
    Param(u32),
    /// Standard `'...'` string literal (decoded, including `''` and SQL multiline juxtaposition).
    StringLit(String),
    /// `E'...'` escape string literal (decoded backslash escapes).
    EscapedString(String),
    /// `U&'...'` unicode literal.
    UnicodeString(String),
    /// `B'...'` bit string literal.
    BitString(String),
    /// `X'...'` hex string literal.
    HexString(String),
    /// `$tag$...$tag$` dollar-quoted string literal (decoded inner body).
    DollarString(String),
    /// Numeric literal (`123`, `1.23`, `1e-5`, `0xff`).
    Number,
    /// Single punctuation char: `(`, `)`, `[`, `]`, `{`, `}`, `,`, `;`, `.`, `:`.
    Punct(char),
    /// Type-cast `::`.
    ColonColon,
    /// Assignment `:=`.
    ColonEq,
    /// Named argument `=>`.
    FatArrow,
    /// Slice range `..`.
    DotDot,
    /// PostgreSQL symbolic operator (`+`, `-`, `*`, `/`, `=`, `^@`, `#-`, `?-`, `@?`, ...).
    Operator(String),
}

/// One scanned PG 18 token with exact UTF-8 byte offsets into the source string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token<'a> {
    /// Discriminant and decoded payload where applicable.
    pub kind: TokenKind,
    /// Original source slice.
    pub raw: &'a str,
    /// Start byte offset (inclusive).
    pub start: usize,
    /// End byte offset (exclusive).
    pub end: usize,
}

impl Token<'_> {
    /// Case-insensitive match on an unquoted keyword token.
    pub fn is_keyword(&self, kw: &str) -> bool {
        matches!(self.kind, TokenKind::Word) && self.raw.eq_ignore_ascii_case(kw)
    }

    /// Identifier text for either `Word` or `QuotedIdent`.
    pub fn ident_value(&self) -> Option<String> {
        match &self.kind {
            TokenKind::Word => Some(self.raw.to_ascii_lowercase()),
            TokenKind::QuotedIdent(s) => Some(s.clone()),
            _ => None,
        }
    }

    /// Preserve exact case if quoted, else lowercase (PG normalization).
    pub fn pg_normalized_ident(&self) -> Option<String> {
        match &self.kind {
            TokenKind::Word => Some(self.raw.to_ascii_lowercase()),
            TokenKind::QuotedIdent(s) => Some(s.clone()),
            _ => None,
        }
    }
}

/// Tokenize SQL input into PG 18 tokens, skipping whitespace and comments.
pub fn tokenize(sql: &str) -> Result<Vec<Token<'_>>> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut tokens = Vec::with_capacity((len / 4).max(8));
    let mut idx = 0usize;

    while let Some(&b0) = bytes.get(idx) {
        if b0.is_ascii_whitespace() {
            idx += 1;
            continue;
        }
        // `--` line comment
        if b0 == b'-' && bytes.get(idx + 1) == Some(&b'-') {
            idx += 2;
            while let Some(&ch) = bytes.get(idx) {
                idx += 1;
                if ch == b'\n' {
                    break;
                }
            }
            continue;
        }
        // Nested `/* ... */` block comment (PostgreSQL supports nesting)
        if b0 == b'/' && bytes.get(idx + 1) == Some(&b'*') {
            let start = idx;
            idx += 2;
            let mut depth = 1usize;
            while depth > 0 {
                let Some(&c0) = bytes.get(idx) else {
                    return Err(Error::sql_parse(format!(
                        "unterminated /* comment at byte offset {start}"
                    )));
                };
                if c0 == b'/' && bytes.get(idx + 1) == Some(&b'*') {
                    depth += 1;
                    idx += 2;
                } else if c0 == b'*' && bytes.get(idx + 1) == Some(&b'/') {
                    depth -= 1;
                    idx += 2;
                } else {
                    idx += 1;
                }
            }
            continue;
        }

        // Prefixed string literals: E'...', e'...', U&'...', B'...', X'...'
        if (b0 == b'e' || b0 == b'E' || b0 == b'b' || b0 == b'B' || b0 == b'x' || b0 == b'X')
            && bytes.get(idx + 1) == Some(&b'\'')
        {
            let start = idx;
            idx += 1;
            let (decoded, end_pos) = scan_single_quoted(sql, idx, b0 == b'e' || b0 == b'E')?;
            idx = end_pos;
            let kind = match b0.to_ascii_lowercase() {
                b'e' => TokenKind::EscapedString(decoded),
                b'b' => TokenKind::BitString(decoded),
                _ => TokenKind::HexString(decoded),
            };
            tokens.push(Token {
                kind,
                raw: sql.get(start..idx).unwrap_or_default(),
                start,
                end: idx,
            });
            continue;
        }
        if (b0 == b'u' || b0 == b'U')
            && bytes.get(idx + 1) == Some(&b'&')
            && bytes.get(idx + 2) == Some(&b'\'')
        {
            let start = idx;
            idx += 2;
            let (decoded, end_pos) = scan_single_quoted(sql, idx, false)?;
            idx = end_pos;
            tokens.push(Token {
                kind: TokenKind::UnicodeString(decoded),
                raw: sql.get(start..idx).unwrap_or_default(),
                start,
                end: idx,
            });
            continue;
        }

        // Plain single-quoted string literal `'...'`
        if b0 == b'\'' {
            let start = idx;
            let (decoded, end_pos) = scan_single_quoted(sql, idx, false)?;
            idx = end_pos;
            tokens.push(Token {
                kind: TokenKind::StringLit(decoded),
                raw: sql.get(start..idx).unwrap_or_default(),
                start,
                end: idx,
            });
            continue;
        }

        // Double-quoted identifier `"..."`
        if b0 == b'"' {
            let start = idx;
            let (ident, end_pos) = scan_double_quoted(sql, idx)?;
            idx = end_pos;
            tokens.push(Token {
                kind: TokenKind::QuotedIdent(ident),
                raw: sql.get(start..idx).unwrap_or_default(),
                start,
                end: idx,
            });
            continue;
        }

        // Dollar-quoted `$tag$...$tag$` OR positional param `$N`
        if b0 == b'$' {
            if bytes.get(idx + 1).is_some_and(u8::is_ascii_digit) {
                let start = idx;
                idx += 1;
                while bytes.get(idx).is_some_and(u8::is_ascii_digit) {
                    idx += 1;
                }
                let raw_num = sql.get(start + 1..idx).unwrap_or("0");
                let num = raw_num
                    .parse::<u32>()
                    .map_err(|_| Error::sql_parse(format!("invalid parameter placeholder ${raw_num}")))?;
                tokens.push(Token {
                    kind: TokenKind::Param(num),
                    raw: sql.get(start..idx).unwrap_or_default(),
                    start,
                    end: idx,
                });
                continue;
            }
            if let Some((tag_end, body, end_pos)) = try_scan_dollar_quoted(sql, idx)? {
                let _ = tag_end;
                let start = idx;
                idx = end_pos;
                tokens.push(Token {
                    kind: TokenKind::DollarString(body),
                    raw: sql.get(start..idx).unwrap_or_default(),
                    start,
                    end: idx,
                });
                continue;
            }
        }

        // Multi-char punctuation: `::`, `:=`, `..`, `=>`
        if b0 == b':' && bytes.get(idx + 1) == Some(&b':') {
            tokens.push(Token {
                kind: TokenKind::ColonColon,
                raw: sql.get(idx..idx + 2).unwrap_or("::"),
                start: idx,
                end: idx + 2,
            });
            idx += 2;
            continue;
        }
        if b0 == b':' && bytes.get(idx + 1) == Some(&b'=') {
            tokens.push(Token {
                kind: TokenKind::ColonEq,
                raw: sql.get(idx..idx + 2).unwrap_or(":="),
                start: idx,
                end: idx + 2,
            });
            idx += 2;
            continue;
        }
        if b0 == b'=' && bytes.get(idx + 1) == Some(&b'>') {
            tokens.push(Token {
                kind: TokenKind::FatArrow,
                raw: sql.get(idx..idx + 2).unwrap_or("=>"),
                start: idx,
                end: idx + 2,
            });
            idx += 2;
            continue;
        }
        if b0 == b'.' && bytes.get(idx + 1) == Some(&b'.') {
            tokens.push(Token {
                kind: TokenKind::DotDot,
                raw: sql.get(idx..idx + 2).unwrap_or(".."),
                start: idx,
                end: idx + 2,
            });
            idx += 2;
            continue;
        }

        // Number literal (including `.5` when `.` followed by digit)
        if b0.is_ascii_digit() || (b0 == b'.' && bytes.get(idx + 1).is_some_and(u8::is_ascii_digit)) {
            let start = idx;
            idx = scan_number(bytes, idx);
            tokens.push(Token {
                kind: TokenKind::Number,
                raw: sql.get(start..idx).unwrap_or_default(),
                start,
                end: idx,
            });
            continue;
        }

        // Single-char structural punctuation
        if matches!(
            b0,
            b'(' | b')' | b'[' | b']' | b'{' | b'}' | b',' | b';' | b'.' | b':'
        ) {
            tokens.push(Token {
                kind: TokenKind::Punct(b0 as char),
                raw: sql.get(idx..idx + 1).unwrap_or_default(),
                start: idx,
                end: idx + 1,
            });
            idx += 1;
            continue;
        }

        // Identifier / keyword (ASCII or UTF-8 non-ASCII letter / `_`)
        if is_ident_start(sql, idx) {
            let start = idx;
            while let Some(ch) = sql.get(idx..).and_then(|s| s.chars().next()) {
                if ch.is_alphanumeric() || ch == '_' || ch == '$' {
                    idx += ch.len_utf8();
                } else {
                    break;
                }
            }
            tokens.push(Token {
                kind: TokenKind::Word,
                raw: sql.get(start..idx).unwrap_or_default(),
                start,
                end: idx,
            });
            continue;
        }

        // PostgreSQL symbolic operator (`scan.l` operator rules)
        if is_pg_op_char(b0) {
            let start = idx;
            let op_end = scan_pg_operator(bytes, idx);
            idx = op_end;
            let op = sql.get(start..idx).unwrap_or_default().to_string();
            tokens.push(Token {
                kind: TokenKind::Operator(op),
                raw: sql.get(start..idx).unwrap_or_default(),
                start,
                end: idx,
            });
            continue;
        }

        let bad_ch = sql.get(idx..).and_then(|s| s.chars().next()).unwrap_or('?');
        return Err(Error::sql_parse(format!(
            "unexpected character '{bad_ch}' at byte offset {idx}"
        )));
    }

    Ok(tokens)
}

/// Split top-level `;`-separated statements cleanly outside strings, comments,
/// and dollar-quoted blocks. Empty trailing fragments are omitted.
pub fn split_statements(sql: &str) -> Result<Vec<&str>> {
    let tokens = tokenize(sql)?;
    let mut out = Vec::new();
    let mut stmt_start = 0usize;
    let mut saw_token = false;
    for tok in &tokens {
        if matches!(tok.kind, TokenKind::Punct(';')) {
            if saw_token {
                if let Some(frag) = sql.get(stmt_start..tok.start) {
                    let trimmed = frag.trim();
                    if !trimmed.is_empty() {
                        out.push(trimmed);
                    }
                }
            }
            stmt_start = tok.end;
            saw_token = false;
        } else {
            if !saw_token {
                stmt_start = tok.start;
            }
            saw_token = true;
        }
    }
    if saw_token {
        if let Some(frag) = sql.get(stmt_start..) {
            let trimmed = frag.trim();
            if !trimmed.is_empty() {
                out.push(trimmed);
            }
        }
    }
    Ok(out)
}

fn is_ident_start(sql: &str, idx: usize) -> bool {
    let Some(ch) = sql.get(idx..).and_then(|s| s.chars().next()) else {
        return false;
    };
    ch.is_alphabetic() || ch == '_'
}

fn is_pg_op_char(byte: u8) -> bool {
    matches!(
        byte,
        b'~' | b'!'
            | b'@'
            | b'#'
            | b'%'
            | b'^'
            | b'&'
            | b'|'
            | b'`'
            | b'?'
            | b'+'
            | b'-'
            | b'*'
            | b'/'
            | b'<'
            | b'>'
            | b'='
    )
}

fn scan_pg_operator(bytes: &[u8], start: usize) -> usize {
    let mut end = start;
    while let Some(&byte) = bytes.get(end) {
        if !is_pg_op_char(byte) {
            break;
        }
        // Stop before `--` or `/*` comment start inside an operator sequence.
        if (byte == b'-' && bytes.get(end + 1) == Some(&b'-'))
            || (byte == b'/' && bytes.get(end + 1) == Some(&b'*'))
        {
            break;
        }
        // Preserve `=>` when inside operator sequence starting cleanly or stop before `=>`.
        if byte == b'=' && bytes.get(end + 1) == Some(&b'>') && end > start {
            break;
        }
        end += 1;
    }
    // PostgreSQL `scan.l` rule: multi-char operators cannot end with `+` or `-`
    // unless the operator contains at least one of `~ ! @ # % ^ & | ` ?`.
    if end - start > 1 {
        let mut slice_end = end;
        let has_special = bytes
            .get(start..slice_end)
            .unwrap_or_default()
            .iter()
            .any(|b| matches!(b, b'~' | b'!' | b'@' | b'#' | b'%' | b'^' | b'&' | b'|' | b'`' | b'?'));
        if !has_special {
            while slice_end > start + 1 {
                let tail = bytes.get(slice_end - 1).copied();
                if matches!(tail, Some(b'+') | Some(b'-')) {
                    slice_end -= 1;
                } else {
                    break;
                }
            }
            end = slice_end;
        }
    }
    end
}

fn scan_single_quoted(sql: &str, open_quote: usize, is_escaped: bool) -> Result<(String, usize)> {
    let bytes = sql.as_bytes();
    let mut idx = open_quote + 1;
    let mut out = String::new();
    while idx < bytes.len() {
        let ch = sql
            .get(idx..)
            .and_then(|s| s.chars().next())
            .ok_or_else(|| Error::sql_parse("invalid UTF-8 in string literal"))?;
        if ch == '\'' {
            idx += 1;
            if bytes.get(idx) == Some(&b'\'') {
                out.push('\'');
                idx += 1;
                continue;
            }
            // Check SQL standard string continuation across newline: `'foo'\n'bar'`
            let mut look = idx;
            let mut saw_newline = false;
            while let Some(&ws) = bytes.get(look) {
                if ws == b'\n' || ws == b'\r' {
                    saw_newline = true;
                    look += 1;
                } else if ws.is_ascii_whitespace() {
                    look += 1;
                } else {
                    break;
                }
            }
            if saw_newline && bytes.get(look) == Some(&b'\'') {
                idx = look + 1;
                continue;
            }
            return Ok((out, idx));
        }
        if is_escaped && ch == '\\' {
            idx += 1;
            let esc = sql
                .get(idx..)
                .and_then(|s| s.chars().next())
                .ok_or_else(|| Error::sql_parse("unterminated escape string literal"))?;
            idx += esc.len_utf8();
            match esc {
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                'b' => out.push('\x08'),
                'f' => out.push('\x0c'),
                '\\' | '\'' | '"' => out.push(esc),
                other => out.push(other),
            }
            continue;
        }
        out.push(ch);
        idx += ch.len_utf8();
    }
    Err(Error::sql_parse("unterminated quoted string literal"))
}

fn scan_double_quoted(sql: &str, open_quote: usize) -> Result<(String, usize)> {
    let bytes = sql.as_bytes();
    let mut idx = open_quote + 1;
    let mut out = String::new();
    while idx < bytes.len() {
        let ch = sql
            .get(idx..)
            .and_then(|s| s.chars().next())
            .ok_or_else(|| Error::sql_parse("invalid UTF-8 in quoted identifier"))?;
        if ch == '"' {
            idx += 1;
            if bytes.get(idx) == Some(&b'"') {
                out.push('"');
                idx += 1;
                continue;
            }
            return Ok((out, idx));
        }
        out.push(ch);
        idx += ch.len_utf8();
    }
    Err(Error::sql_parse("unterminated delimited identifier"))
}

fn try_scan_dollar_quoted(sql: &str, dollar_pos: usize) -> Result<Option<(usize, String, usize)>> {
    let bytes = sql.as_bytes();
    let mut pos = dollar_pos + 1;
    if let Some(&b1) = bytes.get(pos) {
        if b1 != b'$' && !(b1.is_ascii_alphabetic() || b1 == b'_') {
            return Ok(None);
        }
    } else {
        return Ok(None);
    }
    while let Some(&b) = bytes.get(pos) {
        if b == b'$' {
            let tag = sql.get(dollar_pos..=pos).unwrap_or("$$");
            let body_start = pos + 1;
            let rest = sql.get(body_start..).unwrap_or_default();
            let rel_end = rest
                .find(tag)
                .ok_or_else(|| Error::sql_parse(format!("unterminated dollar-quoted string {tag}")))?;
            let body_end = body_start + rel_end;
            let full_end = body_end + tag.len();
            let body = sql.get(body_start..body_end).unwrap_or_default().to_string();
            return Ok(Some((pos + 1, body, full_end)));
        }
        if b.is_ascii_alphanumeric() || b == b'_' {
            pos += 1;
        } else {
            return Ok(None);
        }
    }
    Ok(None)
}

fn scan_number(bytes: &[u8], start: usize) -> usize {
    let mut idx = start;
    if bytes.get(idx) == Some(&b'0') {
        if let Some(&prefix) = bytes.get(idx + 1) {
            match prefix.to_ascii_lowercase() {
                b'x' => {
                    idx += 2;
                    while bytes.get(idx).is_some_and(|b| b.is_ascii_hexdigit() || *b == b'_') {
                        idx += 1;
                    }
                    return idx;
                }
                b'b' => {
                    idx += 2;
                    while bytes
                        .get(idx)
                        .is_some_and(|b| *b == b'0' || *b == b'1' || *b == b'_')
                    {
                        idx += 1;
                    }
                    return idx;
                }
                b'o' => {
                    idx += 2;
                    while bytes.get(idx).is_some_and(|b| (b'0'..=b'7').contains(b) || *b == b'_') {
                        idx += 1;
                    }
                    return idx;
                }
                _ => {}
            }
        }
    }
    while bytes.get(idx).is_some_and(|b| b.is_ascii_digit() || *b == b'_') {
        idx += 1;
    }
    // Decimal dot (avoid swallowing `1..5` range slice `..`)
    if bytes.get(idx) == Some(&b'.') && bytes.get(idx + 1) != Some(&b'.') {
        idx += 1;
        while bytes.get(idx).is_some_and(|b| b.is_ascii_digit() || *b == b'_') {
            idx += 1;
        }
    }
    if bytes.get(idx).is_some_and(|b| *b == b'e' || *b == b'E') {
        let mut exp_idx = idx + 1;
        if bytes.get(exp_idx).is_some_and(|b| *b == b'+' || *b == b'-') {
            exp_idx += 1;
        }
        if bytes.get(exp_idx).is_some_and(u8::is_ascii_digit) {
            idx = exp_idx + 1;
            while bytes.get(idx).is_some_and(|b| b.is_ascii_digit() || *b == b'_') {
                idx += 1;
            }
        }
    }
    idx
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_pg_operators_comments_and_dollar_quotes() {
        let sql = "SELECT 'abc' ^@ 'a' /* outer /* nested */ still comment */, $tag$hi; $x$ $tag$, $1::int";
        let tokens = tokenize(sql).unwrap();
        assert!(tokens.iter().any(|t| matches!(&t.kind, TokenKind::Operator(op) if op == "^@")));
        assert!(tokens.iter().any(|t| matches!(&t.kind, TokenKind::DollarString(s) if s == "hi; $x$ ")));
        assert!(tokens.iter().any(|t| matches!(t.kind, TokenKind::Param(1))));
    }
}
