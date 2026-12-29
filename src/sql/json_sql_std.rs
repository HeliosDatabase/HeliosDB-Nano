//! SQL:2023 / PostgreSQL 18 SQL/JSON standard syntax and functions.
//!
//! Provides:
//! - [`preprocess_sql_json_std`]: quote- and comment-aware rewriter that lowers
//!   SQL:2023 `JSON_OBJECT`, `JSON_ARRAY`, `JSON_SCALAR`, `JSON_SERIALIZE`,
//!   `JSON_EXISTS`, `JSON_VALUE`, `JSON_QUERY`, and `JSON_TABLE` syntax into
//!   `sqlparser` 0.53-safe function calls.
//! - [`infer_json_std_return_type`] and [`is_json_std_function`]: metadata for
//!   the rewritten `__hdb_json_*` scalar functions.
//! - [`eval_json_std_function`]: SQL/JSON path and function evaluator.
//! - [`json_table_schema_from_args`] and [`eval_json_table_rows`]: schema and
//!   row expansion for `JSON_TABLE`.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Map as JsonMap, Value as JsonValue};
use sqlparser::ast::{Expr as SqlExpr, Value as SqlValue};

use crate::sql::jsonpath::{JsonPathArithOp, JsonPathUnaryOp};
use crate::{Column, ColumnStorageMode, DataType, Error, Result, Schema, Tuple, Value};

// ============================================================================
// Lexical Scanner & Preprocessor
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokKind {
    Word,
    Quoted,
    Str,
    Number,
    Punct,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SqlTok {
    kind: TokKind,
    start: usize,
    end: usize,
    depth: usize,
}

impl SqlTok {
    fn text(self, sql: &str) -> &str {
        sql.get(self.start..self.end).unwrap_or("")
    }

    fn is_word(self, sql: &str, word: &str) -> bool {
        self.kind == TokKind::Word && self.text(sql).eq_ignore_ascii_case(word)
    }

    fn is_punct(self, sql: &str, sym: &str) -> bool {
        self.kind == TokKind::Punct && self.text(sql) == sym
    }
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

fn is_ident_part(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

fn dollar_tag_end(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start).copied() != Some(b'$') {
        return None;
    }
    let mut i = start + 1;
    while let Some(&b) = bytes.get(i) {
        if b == b'$' {
            return Some(i + 1);
        }
        if i == start + 1 && b.is_ascii_digit() {
            return None;
        }
        if !(b.is_ascii_alphanumeric() || b == b'_') {
            return None;
        }
        i += 1;
    }
    None
}

/// If `bytes[pos..]` starts a SQL string literal, quoted identifier, dollar-quoted
/// literal, or comment, return the byte offset immediately after it.
fn skip_literal_or_comment(bytes: &[u8], pos: usize) -> Option<usize> {
    let cur = bytes.get(pos).copied()?;

    // Line comment `-- ... \n`
    if cur == b'-' && bytes.get(pos + 1).copied() == Some(b'-') {
        let mut i = pos + 2;
        while let Some(&b) = bytes.get(i) {
            i += 1;
            if b == b'\n' {
                break;
            }
        }
        return Some(i);
    }

    // Nested block comment `/* ... */`
    if cur == b'/' && bytes.get(pos + 1).copied() == Some(b'*') {
        let mut i = pos + 2;
        let mut depth = 1usize;
        while i < bytes.len() && depth > 0 {
            if bytes.get(i).copied() == Some(b'/') && bytes.get(i + 1).copied() == Some(b'*') {
                depth += 1;
                i += 2;
            } else if bytes.get(i).copied() == Some(b'*') && bytes.get(i + 1).copied() == Some(b'/') {
                depth -= 1;
                i += 2;
            } else {
                i += 1;
            }
        }
        return Some(i);
    }

    // Escaped string literal `E'...'` / `e'...'`
    if (cur == b'e' || cur == b'E') && bytes.get(pos + 1).copied() == Some(b'\'') {
        let mut i = pos + 2;
        while let Some(&b) = bytes.get(i) {
            if b == b'\\' {
                i = (i + 2).min(bytes.len());
                continue;
            }
            if b == b'\'' {
                if bytes.get(i + 1).copied() == Some(b'\'') {
                    i += 2;
                    continue;
                }
                return Some(i + 1);
            }
            i += 1;
        }
        return Some(bytes.len());
    }

    // Single-quoted literal `'...'`
    if cur == b'\'' {
        let mut i = pos + 1;
        while let Some(&b) = bytes.get(i) {
            if b == b'\'' {
                if bytes.get(i + 1).copied() == Some(b'\'') {
                    i += 2;
                    continue;
                }
                return Some(i + 1);
            }
            i += 1;
        }
        return Some(bytes.len());
    }

    // Double-quoted identifier `"..."`
    if cur == b'"' {
        let mut i = pos + 1;
        while let Some(&b) = bytes.get(i) {
            if b == b'"' {
                if bytes.get(i + 1).copied() == Some(b'"') {
                    i += 2;
                    continue;
                }
                return Some(i + 1);
            }
            i += 1;
        }
        return Some(bytes.len());
    }

    // Dollar-quoted literal `$tag$...$tag$`
    if cur == b'$' {
        if let Some(tag_end) = dollar_tag_end(bytes, pos) {
            let tag = bytes.get(pos..tag_end)?;
            let mut i = tag_end;
            while i + tag.len() <= bytes.len() {
                if bytes.get(i..i + tag.len()) == Some(tag) {
                    return Some(i + tag.len());
                }
                i += 1;
            }
            return Some(bytes.len());
        }
    }

    None
}

fn skip_ws_and_comments(bytes: &[u8], mut pos: usize) -> usize {
    while let Some(&b) = bytes.get(pos) {
        if b.is_ascii_whitespace() {
            pos += 1;
            continue;
        }
        if (b == b'-' && bytes.get(pos + 1).copied() == Some(b'-'))
            || (b == b'/' && bytes.get(pos + 1).copied() == Some(b'*'))
        {
            if let Some(next) = skip_literal_or_comment(bytes, pos) {
                pos = next;
                continue;
            }
        }
        break;
    }
    pos
}

fn find_matching_paren(bytes: &[u8], open_paren: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut i = open_paren;
    while i < bytes.len() {
        if let Some(next) = skip_literal_or_comment(bytes, i) {
            i = next;
            continue;
        }
        match bytes.get(i).copied()? {
            b'(' => depth += 1,
            b')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn tokenize_sql(sql: &str) -> Vec<SqlTok> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0usize;
    let mut depth = 0usize;

    while let Some(&b) = bytes.get(i) {
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if (b == b'-' && bytes.get(i + 1).copied() == Some(b'-'))
            || (b == b'/' && bytes.get(i + 1).copied() == Some(b'*'))
        {
            if let Some(next) = skip_literal_or_comment(bytes, i) {
                i = next;
                continue;
            }
        }
        if b == b'\'' || b == b'$' && dollar_tag_end(bytes, i).is_some() {
            if let Some(next) = skip_literal_or_comment(bytes, i) {
                tokens.push(SqlTok {
                    kind: TokKind::Str,
                    start: i,
                    end: next,
                    depth,
                });
                i = next;
                continue;
            }
        }
        if (b == b'e' || b == b'E') && bytes.get(i + 1).copied() == Some(b'\'') {
            if let Some(next) = skip_literal_or_comment(bytes, i) {
                tokens.push(SqlTok {
                    kind: TokKind::Str,
                    start: i,
                    end: next,
                    depth,
                });
                i = next;
                continue;
            }
        }
        if b == b'"' {
            if let Some(next) = skip_literal_or_comment(bytes, i) {
                tokens.push(SqlTok {
                    kind: TokKind::Quoted,
                    start: i,
                    end: next,
                    depth,
                });
                i = next;
                continue;
            }
        }
        if b == b'(' || b == b'[' {
            tokens.push(SqlTok {
                kind: TokKind::Punct,
                start: i,
                end: i + 1,
                depth,
            });
            depth += 1;
            i += 1;
            continue;
        }
        if b == b')' || b == b']' {
            depth = depth.saturating_sub(1);
            tokens.push(SqlTok {
                kind: TokKind::Punct,
                start: i,
                end: i + 1,
                depth,
            });
            i += 1;
            continue;
        }
        if b == b':' && bytes.get(i + 1).copied() == Some(b':') {
            tokens.push(SqlTok {
                kind: TokKind::Punct,
                start: i,
                end: i + 2,
                depth,
            });
            i += 2;
            continue;
        }
        if b.is_ascii_digit() {
            let start = i;
            i += 1;
            while let Some(&nb) = bytes.get(i) {
                if nb.is_ascii_alphanumeric() || nb == b'.' || nb == b'_' {
                    i += 1;
                } else {
                    break;
                }
            }
            tokens.push(SqlTok {
                kind: TokKind::Number,
                start,
                end: i,
                depth,
            });
            continue;
        }
        if is_ident_start(b) {
            let start = i;
            i += 1;
            while let Some(&wb) = bytes.get(i) {
                if is_ident_part(wb) {
                    i += 1;
                } else {
                    break;
                }
            }
            tokens.push(SqlTok {
                kind: TokKind::Word,
                start,
                end: i,
                depth,
            });
            continue;
        }

        // Single punctuation byte (or multi-byte UTF-8 symbol if any)
        let char_len = sql.get(i..).and_then(|s| s.chars().next()).map_or(1, char::len_utf8);
        tokens.push(SqlTok {
            kind: TokKind::Punct,
            start: i,
            end: i + char_len,
            depth,
        });
        i += char_len;
    }

    tokens
}

fn contains_json_std_prefix_ci(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    if bytes.len() < 5 {
        return false;
    }
    bytes.windows(5).any(|w| w.eq_ignore_ascii_case(b"json_"))
}

fn slice_tokens<'a>(sql: &'a str, tokens: &[SqlTok]) -> &'a str {
    match (tokens.first(), tokens.last()) {
        (Some(first), Some(last)) if first.start <= last.end => sql.get(first.start..last.end).unwrap_or(""),
        _ => "",
    }
}

fn sql_quote_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        if ch == '\'' {
            out.push_str("''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

fn unquote_sql_identifier(tok: SqlTok, sql: &str) -> String {
    let raw = tok.text(sql);
    if tok.kind == TokKind::Quoted {
        if let Some(inner) = raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            return inner.replace("\"\"", "\"");
        }
    }
    raw.to_ascii_lowercase()
}

fn unquote_sql_string_literal(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
        return Some(rest.replace("''", "'"));
    }
    if (trimmed.starts_with("E'") || trimmed.starts_with("e'")) && trimmed.ends_with('\'') {
        let rest = trimmed.get(2..trimmed.len().saturating_sub(1))?;
        let mut out = String::with_capacity(rest.len());
        let mut chars = rest.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next() {
                    Some('n') => out.push('\n'),
                    Some('r') => out.push('\r'),
                    Some('t') => out.push('\t'),
                    Some(other) => out.push(other),
                    None => {}
                }
            } else if c == '\'' {
                if chars.as_str().starts_with('\'') {
                    let _ = chars.next();
                }
                out.push('\'');
            } else {
                out.push(c);
            }
        }
        return Some(out);
    }
    if trimmed.starts_with('$') {
        if let Some(tag_end) = dollar_tag_end(trimmed.as_bytes(), 0) {
            if trimmed.len() >= tag_end * 2 {
                return trimmed.get(tag_end..trimmed.len() - tag_end).map(str::to_string);
            }
        }
    }
    None
}

fn unquote_sql_path_literal(raw: &str) -> Option<String> {
    if let Some(s) = unquote_sql_string_literal(raw) {
        return Some(s);
    }
    let trimmed = raw.trim();
    let rest = trimmed.strip_prefix('"').and_then(|s| s.strip_suffix('"'))?;
    Some(rest.replace("\\\"", "\"").replace("\"\"", "\""))
}

fn strip_trailing_format_json<'a>(sql: &str, tokens: &'a [SqlTok]) -> &'a [SqlTok] {
    if tokens.len() >= 4 {
        let n = tokens.len();
        if let (Some(t0), Some(t1), Some(t2), Some(t3)) = (
            tokens.get(n - 4),
            tokens.get(n - 3),
            tokens.get(n - 2),
            tokens.get(n - 1),
        ) {
            if t0.depth == 0
                && t1.depth == 0
                && t2.depth == 0
                && t3.depth == 0
                && t0.is_word(sql, "FORMAT")
                && t1.is_word(sql, "JSON")
                && t2.is_word(sql, "ENCODING")
                && t3.is_word(sql, "UTF8")
            {
                return tokens.get(..n - 4).unwrap_or(tokens);
            }
        }
    }
    if tokens.len() >= 2 {
        let n = tokens.len();
        if let (Some(t0), Some(t1)) = (tokens.get(n - 2), tokens.get(n - 1)) {
            if t0.depth == 0 && t1.depth == 0 && t0.is_word(sql, "FORMAT") && t1.is_word(sql, "JSON") {
                return tokens.get(..n - 2).unwrap_or(tokens);
            }
        }
    }
    tokens
}

fn skip_format_json_at(sql: &str, tokens: &[SqlTok], pos: usize) -> usize {
    if let (Some(t0), Some(t1)) = (tokens.get(pos), tokens.get(pos + 1)) {
        if t0.depth == 0 && t1.depth == 0 && t0.is_word(sql, "FORMAT") && t1.is_word(sql, "JSON") {
            if let (Some(t2), Some(t3)) = (tokens.get(pos + 2), tokens.get(pos + 3)) {
                if t2.depth == 0 && t3.depth == 0 && t2.is_word(sql, "ENCODING") && t3.is_word(sql, "UTF8") {
                    return pos + 4;
                }
            }
            return pos + 2;
        }
    }
    pos
}

fn is_type_stop_keyword(sql: &str, tokens: &[SqlTok], pos: usize) -> bool {
    let Some(t0) = tokens.get(pos) else {
        return true;
    };
    if t0.depth != 0 {
        return false;
    }
    if t0.is_punct(sql, ",") {
        return true;
    }
    if t0.is_word(sql, "FORMAT")
        || t0.is_word(sql, "PATH")
        || t0.is_word(sql, "EXISTS")
        || t0.is_word(sql, "PASSING")
        || t0.is_word(sql, "RETURNING")
        || t0.is_word(sql, "DEFAULT")
        || t0.is_word(sql, "COLUMNS")
    {
        return true;
    }
    if t0.is_word(sql, "WITH") || t0.is_word(sql, "WITHOUT") {
        // Distinguish `timestamp with time zone` from `WITH [ARRAY] WRAPPER` / `WITH UNIQUE`
        if tokens.get(pos + 1).is_some_and(|t1| !t1.is_word(sql, "TIME")) {
            return true;
        }
    }
    (t0.is_word(sql, "NULL") || t0.is_word(sql, "ABSENT") || t0.is_word(sql, "ERROR") || t0.is_word(sql, "EMPTY"))
        && tokens
            .get(pos + 1)
            .is_some_and(|t1| t1.is_word(sql, "ON") || t1.is_word(sql, "ARRAY") || t1.is_word(sql, "OBJECT"))
}

fn collect_type_string(sql: &str, tokens: &[SqlTok], mut pos: usize) -> (String, usize) {
    let start = pos;
    while pos < tokens.len() && !is_type_stop_keyword(sql, tokens, pos) {
        pos += 1;
    }
    let slice = tokens.get(start..pos).unwrap_or(&[]);
    let mut out = String::new();
    for (idx, tok) in slice.iter().enumerate() {
        let txt = tok.text(sql);
        if idx > 0 {
            let prev = slice.get(idx - 1).map(|t| t.text(sql)).unwrap_or("");
            let no_space =
                txt == "(" || txt == ")" || txt == "[" || txt == "]" || txt == "," || prev == "(" || prev == "[";
            if !no_space {
                out.push(' ');
            }
        }
        out.push_str(&txt.to_ascii_lowercase());
    }
    pos = skip_format_json_at(sql, tokens, pos);
    (out, pos)
}

fn match_on_null_at(sql: &str, tokens: &[SqlTok], pos: usize) -> Option<(bool, usize)> {
    let (t0, t1, t2) = (tokens.get(pos)?, tokens.get(pos + 1)?, tokens.get(pos + 2)?);
    if t0.depth != 0 || t1.depth != 0 || t2.depth != 0 {
        return None;
    }
    if t1.is_word(sql, "ON") && t2.is_word(sql, "NULL") {
        if t0.is_word(sql, "NULL") {
            return Some((true, pos + 3));
        }
        if t0.is_word(sql, "ABSENT") {
            return Some((false, pos + 3));
        }
    }
    None
}

fn match_unique_keys_at(sql: &str, tokens: &[SqlTok], pos: usize) -> Option<(bool, usize)> {
    let (t0, t1) = (tokens.get(pos)?, tokens.get(pos + 1)?);
    if t0.depth != 0 || t1.depth != 0 {
        return None;
    }
    if t1.is_word(sql, "UNIQUE") && (t0.is_word(sql, "WITH") || t0.is_word(sql, "WITHOUT")) {
        let unique = t0.is_word(sql, "WITH");
        let next = if tokens
            .get(pos + 2)
            .is_some_and(|t2| t2.depth == 0 && (t2.is_word(sql, "KEYS") || t2.is_word(sql, "KEY")))
        {
            pos + 3
        } else {
            pos + 2
        };
        return Some((unique, next));
    }
    None
}

fn match_returning_at(sql: &str, tokens: &[SqlTok], pos: usize) -> Option<(String, usize)> {
    let t0 = tokens.get(pos)?;
    if t0.depth != 0 || !t0.is_word(sql, "RETURNING") {
        return None;
    }
    let (ty, next) = collect_type_string(sql, tokens, pos + 1);
    Some((ty, next))
}

fn match_wrapper_at(sql: &str, tokens: &[SqlTok], pos: usize) -> Option<(&'static str, usize)> {
    let t0 = tokens.get(pos)?;
    if t0.depth != 0 {
        return None;
    }
    if t0.is_word(sql, "WITHOUT") {
        let mut p = pos + 1;
        if tokens.get(p).is_some_and(|t| t.depth == 0 && t.is_word(sql, "ARRAY")) {
            p += 1;
        }
        if tokens.get(p).is_some_and(|t| t.depth == 0 && t.is_word(sql, "WRAPPER")) {
            return Some(("without", p + 1));
        }
    } else if t0.is_word(sql, "WITH") {
        let mut p = pos + 1;
        let mut mode = "with_unconditional";
        if tokens
            .get(p)
            .is_some_and(|t| t.depth == 0 && t.is_word(sql, "CONDITIONAL"))
        {
            mode = "with_conditional";
            p += 1;
        } else if tokens
            .get(p)
            .is_some_and(|t| t.depth == 0 && t.is_word(sql, "UNCONDITIONAL"))
        {
            p += 1;
        }
        if tokens.get(p).is_some_and(|t| t.depth == 0 && t.is_word(sql, "ARRAY")) {
            p += 1;
        }
        if tokens.get(p).is_some_and(|t| t.depth == 0 && t.is_word(sql, "WRAPPER")) {
            return Some((mode, p + 1));
        }
    }
    None
}

/// Parses `{NULL | ERROR | EMPTY [ARRAY | OBJECT] | DEFAULT <expr>} ON {EMPTY | ERROR}` at `pos`.
/// Returns `(target: "empty"|"error", mode, optional_default_slice, next_pos)`.
fn match_on_empty_or_error_at<'a>(
    sql: &'a str,
    tokens: &[SqlTok],
    pos: usize,
) -> Option<(&'static str, &'static str, Option<&'a str>, usize)> {
    let t0 = tokens.get(pos)?;
    if t0.depth != 0 {
        return None;
    }

    if (t0.is_word(sql, "NULL") || t0.is_word(sql, "ERROR"))
        && tokens
            .get(pos + 1)
            .is_some_and(|t1| t1.depth == 0 && t1.is_word(sql, "ON"))
    {
        let t2 = tokens.get(pos + 2)?;
        if t2.depth == 0 {
            let mode = if t0.is_word(sql, "NULL") { "null" } else { "error" };
            if t2.is_word(sql, "EMPTY") {
                return Some(("empty", mode, None, pos + 3));
            }
            if t2.is_word(sql, "ERROR") {
                return Some(("error", mode, None, pos + 3));
            }
        }
    }

    if t0.is_word(sql, "EMPTY") {
        let mut p = pos + 1;
        let mut mode = "empty_array";
        if tokens.get(p).is_some_and(|t| t.depth == 0 && t.is_word(sql, "ARRAY")) {
            p += 1;
        } else if tokens.get(p).is_some_and(|t| t.depth == 0 && t.is_word(sql, "OBJECT")) {
            mode = "empty_object";
            p += 1;
        }
        if tokens.get(p).is_some_and(|t| t.depth == 0 && t.is_word(sql, "ON")) {
            if let Some(t_target) = tokens.get(p + 1) {
                if t_target.depth == 0 {
                    if t_target.is_word(sql, "EMPTY") {
                        return Some(("empty", mode, None, p + 2));
                    }
                    if t_target.is_word(sql, "ERROR") {
                        return Some(("error", mode, None, p + 2));
                    }
                }
            }
        }
    }

    if t0.is_word(sql, "DEFAULT") {
        let expr_start = pos + 1;
        let mut p = expr_start;
        while p + 1 < tokens.len() {
            if let (Some(on_tok), Some(kind_tok)) = (tokens.get(p), tokens.get(p + 1)) {
                if on_tok.depth == 0
                    && kind_tok.depth == 0
                    && on_tok.is_word(sql, "ON")
                    && (kind_tok.is_word(sql, "EMPTY") || kind_tok.is_word(sql, "ERROR"))
                {
                    let target = if kind_tok.is_word(sql, "EMPTY") {
                        "empty"
                    } else {
                        "error"
                    };
                    let expr_slice = slice_tokens(sql, tokens.get(expr_start..p).unwrap_or(&[]));
                    return Some((target, "default", Some(expr_slice), p + 2));
                }
            }
            p += 1;
        }
    }

    None
}

fn parse_passing_clause<'a>(
    sql: &'a str,
    tokens: &[SqlTok],
    mut pos: usize,
    stop_fn: impl Fn(&str, &[SqlTok], usize) -> bool,
) -> (Vec<(String, &'a str)>, usize) {
    let mut params = Vec::new();
    let Some(first) = tokens.get(pos) else {
        return (params, pos);
    };
    if first.depth != 0 || !first.is_word(sql, "PASSING") {
        return (params, pos);
    }
    pos += 1;
    while pos < tokens.len() && !stop_fn(sql, tokens, pos) {
        let val_start = pos;
        let mut as_pos = None;
        while pos < tokens.len() && !stop_fn(sql, tokens, pos) {
            if let Some(tok) = tokens.get(pos) {
                if tok.depth == 0 && tok.is_word(sql, "AS") {
                    as_pos = Some(pos);
                    break;
                }
                if tok.depth == 0 && tok.is_punct(sql, ",") {
                    break;
                }
            }
            pos += 1;
        }
        let Some(ap) = as_pos else {
            break;
        };
        let val_slice = slice_tokens(sql, tokens.get(val_start..ap).unwrap_or(&[]));
        let Some(name_tok) = tokens.get(ap + 1) else {
            break;
        };
        let alias = unquote_sql_identifier(*name_tok, sql);
        params.push((alias, val_slice));
        pos = ap + 2;
        if tokens.get(pos).is_some_and(|t| t.depth == 0 && t.is_punct(sql, ",")) {
            pos += 1;
        } else {
            break;
        }
    }
    (params, pos)
}

fn find_first_top_comma(sql: &str, tokens: &[SqlTok], start: usize) -> Option<usize> {
    let mut p = start;
    while let Some(tok) = tokens.get(p) {
        if tok.depth == 0 && tok.is_punct(sql, ",") {
            return Some(p);
        }
        p += 1;
    }
    None
}

fn rewrite_json_object(inner: &str) -> String {
    let tokens = tokenize_sql(inner);
    if tokens.is_empty() {
        return "__hdb_json_object(false, false, 'jsonb')".to_string();
    }

    let is_trailing_clause = |pos: usize| -> bool {
        match_on_null_at(inner, &tokens, pos).is_some()
            || match_unique_keys_at(inner, &tokens, pos).is_some()
            || match_returning_at(inner, &tokens, pos).is_some()
    };

    let mut pairs: Vec<(&str, &str)> = Vec::new();
    let mut pos = 0usize;
    while pos < tokens.len() && !is_trailing_clause(pos) {
        if tokens.get(pos).is_some_and(|t| t.depth == 0 && t.is_word(inner, "KEY")) {
            pos += 1;
        }

        let key_start = pos;
        let mut sep_pos = None;
        while pos < tokens.len() {
            if let Some(t) = tokens.get(pos) {
                if t.depth == 0 && (t.is_punct(inner, ":") || t.is_word(inner, "VALUE")) {
                    sep_pos = Some(pos);
                    break;
                }
                if t.depth == 0 && t.is_punct(inner, ",") {
                    break;
                }
            }
            pos += 1;
        }
        let Some(sp) = sep_pos else {
            break;
        };
        let key_slice = slice_tokens(inner, tokens.get(key_start..sp).unwrap_or(&[]));
        pos = sp + 1;
        let val_start = pos;
        while pos < tokens.len() {
            if let Some(t) = tokens.get(pos) {
                if t.depth == 0 && t.is_punct(inner, ",") {
                    break;
                }
            }
            if is_trailing_clause(pos) {
                break;
            }
            pos += 1;
        }
        let val_slice = slice_tokens(inner, tokens.get(val_start..pos).unwrap_or(&[]));
        pairs.push((key_slice, val_slice));
        if tokens.get(pos).is_some_and(|t| t.depth == 0 && t.is_punct(inner, ",")) {
            pos += 1;
        }
    }

    // Standard SQL/PG default for JSON_OBJECT is NULL ON NULL
    let mut null_on_null = true;
    let mut unique_keys = false;
    let mut ret_type = "jsonb".to_string();
    while pos < tokens.len() {
        if let Some((v, next)) = match_on_null_at(inner, &tokens, pos) {
            null_on_null = v;
            pos = next;
        } else if let Some((u, next)) = match_unique_keys_at(inner, &tokens, pos) {
            unique_keys = u;
            pos = next;
        } else if let Some((rt, next)) = match_returning_at(inner, &tokens, pos) {
            if !rt.is_empty() {
                ret_type = rt;
            }
            pos = next;
        } else {
            pos += 1;
        }
    }

    if pairs.is_empty() && !null_on_null {
        return format!(
            "__hdb_json_object(false, {}, {})",
            unique_keys,
            sql_quote_literal(&ret_type)
        );
    }

    let mut out = format!(
        "__hdb_json_object({}, {}, {}",
        null_on_null,
        unique_keys,
        sql_quote_literal(&ret_type)
    );
    for (k, v) in pairs {
        out.push_str(", ");
        out.push_str(&preprocess_sql_json_std(k));
        out.push_str(", ");
        out.push_str(&preprocess_sql_json_std(v));
    }
    out.push(')');
    out
}

fn rewrite_json_array(inner: &str) -> Option<String> {
    let tokens = tokenize_sql(inner);
    if let Some(first) = tokens.first() {
        if first.is_word(inner, "SELECT") || first.is_word(inner, "WITH") {
            return None;
        }
    }

    let is_trailing = |pos: usize| -> bool {
        match_on_null_at(inner, &tokens, pos).is_some() || match_returning_at(inner, &tokens, pos).is_some()
    };

    let mut elems: Vec<&str> = Vec::new();
    let mut pos = 0usize;
    while pos < tokens.len() && !is_trailing(pos) {
        let start = pos;
        while pos < tokens.len() {
            if tokens.get(pos).is_some_and(|t| t.depth == 0 && t.is_punct(inner, ",")) {
                break;
            }
            if is_trailing(pos) {
                break;
            }
            pos += 1;
        }
        let elem = slice_tokens(inner, tokens.get(start..pos).unwrap_or(&[]));
        if !elem.is_empty() {
            elems.push(elem);
        }
        if tokens.get(pos).is_some_and(|t| t.depth == 0 && t.is_punct(inner, ",")) {
            pos += 1;
        }
    }

    // Standard SQL/PG default for JSON_ARRAY is ABSENT ON NULL
    let mut absent_on_null = true;
    let mut ret_type = "jsonb".to_string();
    while pos < tokens.len() {
        if let Some((null_on_null, next)) = match_on_null_at(inner, &tokens, pos) {
            absent_on_null = !null_on_null;
            pos = next;
        } else if let Some((rt, next)) = match_returning_at(inner, &tokens, pos) {
            if !rt.is_empty() {
                ret_type = rt;
            }
            pos = next;
        } else {
            pos += 1;
        }
    }

    let mut out = format!("__hdb_json_array({}, {}", absent_on_null, sql_quote_literal(&ret_type));
    for elem in elems {
        out.push_str(", ");
        out.push_str(&preprocess_sql_json_std(elem));
    }
    out.push(')');
    Some(out)
}

fn rewrite_json_scalar(inner: &str) -> String {
    let preprocessed = preprocess_sql_json_std(inner.trim());
    format!("__hdb_json_scalar({preprocessed})")
}

fn rewrite_json_serialize(inner: &str) -> String {
    let tokens = tokenize_sql(inner);
    let mut ret_pos = None;
    for (idx, tok) in tokens.iter().enumerate() {
        if tok.depth == 0 && tok.is_word(inner, "RETURNING") {
            ret_pos = Some(idx);
            break;
        }
    }
    let (expr_tokens, ret_type) = match ret_pos {
        Some(rp) => {
            let (rt, _) = collect_type_string(inner, &tokens, rp + 1);
            let r = if rt.is_empty() { "text".to_string() } else { rt };
            (tokens.get(..rp).unwrap_or(&tokens), r)
        }
        None => (tokens.as_slice(), "text".to_string()),
    };
    let expr_tokens = strip_trailing_format_json(inner, expr_tokens);
    let expr_sql = slice_tokens(inner, expr_tokens);
    format!(
        "__hdb_json_serialize({}, {})",
        preprocess_sql_json_std(expr_sql),
        sql_quote_literal(&ret_type)
    )
}

fn match_exists_on_error_at(sql: &str, tokens: &[SqlTok], pos: usize) -> Option<(&'static str, usize)> {
    let (t0, t1, t2) = (tokens.get(pos)?, tokens.get(pos + 1)?, tokens.get(pos + 2)?);
    if t0.depth != 0 || t1.depth != 0 || t2.depth != 0 {
        return None;
    }
    if t1.is_word(sql, "ON") && t2.is_word(sql, "ERROR") {
        let mode = if t0.is_word(sql, "TRUE") {
            "true"
        } else if t0.is_word(sql, "FALSE") {
            "false"
        } else if t0.is_word(sql, "UNKNOWN") {
            "unknown"
        } else if t0.is_word(sql, "ERROR") {
            "error"
        } else {
            return None;
        };
        return Some((mode, pos + 3));
    }
    None
}

fn rewrite_json_exists(inner: &str) -> Option<String> {
    let tokens = tokenize_sql(inner);
    let comma = find_first_top_comma(inner, &tokens, 0)?;
    let doc_tokens = strip_trailing_format_json(inner, tokens.get(..comma)?);
    let doc_sql = slice_tokens(inner, doc_tokens);

    let path_start = comma + 1;
    let is_stop = |sql: &str, toks: &[SqlTok], p: usize| -> bool {
        toks.get(p).is_some_and(|t| t.depth == 0 && t.is_word(sql, "PASSING"))
            || match_exists_on_error_at(sql, toks, p).is_some()
    };

    let mut pos = path_start;
    while pos < tokens.len() && !is_stop(inner, &tokens, pos) {
        pos += 1;
    }
    let path_sql = slice_tokens(inner, tokens.get(path_start..pos).unwrap_or(&[]));

    let (passing, mut pos) = parse_passing_clause(inner, &tokens, pos, |sql, toks, p| {
        match_exists_on_error_at(sql, toks, p).is_some()
    });

    let mut on_error = "false";
    if let Some((mode, next)) = match_exists_on_error_at(inner, &tokens, pos) {
        on_error = mode;
        let _ = next;
        pos = next;
    }
    let _ = pos;

    let mut out = format!(
        "__hdb_json_exists({}, {}, {}",
        preprocess_sql_json_std(doc_sql),
        preprocess_sql_json_std(path_sql),
        sql_quote_literal(on_error)
    );
    for (name, val) in passing {
        out.push_str(", ");
        out.push_str(&sql_quote_literal(&name));
        out.push_str(", ");
        out.push_str(&preprocess_sql_json_std(val));
    }
    out.push(')');
    Some(out)
}

fn rewrite_json_value(inner: &str) -> Option<String> {
    let tokens = tokenize_sql(inner);
    let comma = find_first_top_comma(inner, &tokens, 0)?;
    let doc_tokens = strip_trailing_format_json(inner, tokens.get(..comma)?);
    let doc_sql = slice_tokens(inner, doc_tokens);

    let is_after_path = |sql: &str, toks: &[SqlTok], p: usize| -> bool {
        toks.get(p)
            .is_some_and(|t| t.depth == 0 && (t.is_word(sql, "PASSING") || t.is_word(sql, "RETURNING")))
            || match_on_empty_or_error_at(sql, toks, p).is_some()
    };

    let path_start = comma + 1;
    let mut pos = path_start;
    while pos < tokens.len() && !is_after_path(inner, &tokens, pos) {
        pos += 1;
    }
    let path_sql = slice_tokens(inner, tokens.get(path_start..pos).unwrap_or(&[]));

    let (passing, mut pos) = parse_passing_clause(inner, &tokens, pos, |sql, toks, p| {
        toks.get(p).is_some_and(|t| t.depth == 0 && t.is_word(sql, "RETURNING"))
            || match_on_empty_or_error_at(sql, toks, p).is_some()
    });

    let mut ret_type = "text".to_string();
    if let Some((rt, next)) = match_returning_at(inner, &tokens, pos) {
        if !rt.is_empty() {
            ret_type = rt;
        }
        pos = next;
    }

    let mut on_empty_mode = "null";
    let mut on_empty_default: Option<&str> = None;
    let mut on_error_mode = "null";
    let mut on_error_default: Option<&str> = None;

    while pos < tokens.len() {
        if let Some((target, mode, def_expr, next)) = match_on_empty_or_error_at(inner, &tokens, pos) {
            if target == "empty" {
                on_empty_mode = mode;
                on_empty_default = def_expr;
            } else {
                on_error_mode = mode;
                on_error_default = def_expr;
            }
            pos = next;
        } else {
            pos += 1;
        }
    }

    let empty_def_sql: Cow<'_, str> = match on_empty_default {
        Some(e) if !e.is_empty() => preprocess_sql_json_std(e),
        _ => Cow::Borrowed("NULL"),
    };
    let error_def_sql: Cow<'_, str> = match on_error_default {
        Some(e) if !e.is_empty() => preprocess_sql_json_std(e),
        _ => Cow::Borrowed("NULL"),
    };

    let mut out = format!(
        "__hdb_json_value({}, {}, {}, {}, {}, {}, {}",
        preprocess_sql_json_std(doc_sql),
        preprocess_sql_json_std(path_sql),
        sql_quote_literal(&ret_type),
        sql_quote_literal(on_empty_mode),
        empty_def_sql,
        sql_quote_literal(on_error_mode),
        error_def_sql
    );
    for (name, val) in passing {
        out.push_str(", ");
        out.push_str(&sql_quote_literal(&name));
        out.push_str(", ");
        out.push_str(&preprocess_sql_json_std(val));
    }
    out.push(')');
    Some(out)
}

fn rewrite_json_query(inner: &str) -> Option<String> {
    let tokens = tokenize_sql(inner);
    let comma = find_first_top_comma(inner, &tokens, 0)?;
    let doc_tokens = strip_trailing_format_json(inner, tokens.get(..comma)?);
    let doc_sql = slice_tokens(inner, doc_tokens);

    let is_after_path = |sql: &str, toks: &[SqlTok], p: usize| -> bool {
        toks.get(p)
            .is_some_and(|t| t.depth == 0 && (t.is_word(sql, "PASSING") || t.is_word(sql, "RETURNING")))
            || match_wrapper_at(sql, toks, p).is_some()
            || match_on_empty_or_error_at(sql, toks, p).is_some()
    };

    let path_start = comma + 1;
    let mut pos = path_start;
    while pos < tokens.len() && !is_after_path(inner, &tokens, pos) {
        pos += 1;
    }
    let path_sql = slice_tokens(inner, tokens.get(path_start..pos).unwrap_or(&[]));

    let (passing, mut pos) = parse_passing_clause(inner, &tokens, pos, |sql, toks, p| {
        toks.get(p).is_some_and(|t| t.depth == 0 && t.is_word(sql, "RETURNING"))
            || match_wrapper_at(sql, toks, p).is_some()
            || match_on_empty_or_error_at(sql, toks, p).is_some()
    });

    let mut ret_type = "jsonb".to_string();
    let mut wrapper_mode = "without";
    let mut on_empty_mode = "null";
    let mut on_error_mode = "null";

    while pos < tokens.len() {
        if let Some((rt, next)) = match_returning_at(inner, &tokens, pos) {
            if !rt.is_empty() {
                ret_type = rt;
            }
            pos = next;
        } else if let Some((w, next)) = match_wrapper_at(inner, &tokens, pos) {
            wrapper_mode = w;
            pos = next;
        } else if let Some((target, mode, _, next)) = match_on_empty_or_error_at(inner, &tokens, pos) {
            if target == "empty" {
                on_empty_mode = mode;
            } else {
                on_error_mode = mode;
            }
            pos = next;
        } else {
            pos += 1;
        }
    }

    let mut out = format!(
        "__hdb_json_query({}, {}, {}, {}, {}, {}",
        preprocess_sql_json_std(doc_sql),
        preprocess_sql_json_std(path_sql),
        sql_quote_literal(&ret_type),
        sql_quote_literal(wrapper_mode),
        sql_quote_literal(on_empty_mode),
        sql_quote_literal(on_error_mode)
    );
    for (name, val) in passing {
        out.push_str(", ");
        out.push_str(&sql_quote_literal(&name));
        out.push_str(", ");
        out.push_str(&preprocess_sql_json_std(val));
    }
    out.push(')');
    Some(out)
}

// ============================================================================
// JSON_TABLE Spec Serialization & Parsing
// ============================================================================

#[derive(Debug, Clone)]
enum JsonTableColSpec {
    Ordinality {
        name: String,
    },
    Exists {
        name: String,
        data_type: String,
        path: String,
        on_error: String,
    },
    Value {
        name: String,
        data_type: String,
        format_json: bool,
        path: String,
        wrapper: String,
        on_empty: String,
        on_empty_default: Option<String>,
        on_error: String,
        on_error_default: Option<String>,
    },
    Nested {
        path: String,
        columns: Vec<JsonTableColSpec>,
    },
}

#[derive(Debug, Clone)]
struct JsonTableSpec {
    table_on_error: String,
    columns: Vec<JsonTableColSpec>,
}

impl JsonTableColSpec {
    fn to_json(&self) -> JsonValue {
        match self {
            JsonTableColSpec::Ordinality { name } => serde_json::json!({
                "kind": "ordinality",
                "name": name,
            }),
            JsonTableColSpec::Exists {
                name,
                data_type,
                path,
                on_error,
            } => serde_json::json!({
                "kind": "exists",
                "name": name,
                "data_type": data_type,
                "path": path,
                "on_error": on_error,
            }),
            JsonTableColSpec::Value {
                name,
                data_type,
                format_json,
                path,
                wrapper,
                on_empty,
                on_empty_default,
                on_error,
                on_error_default,
            } => serde_json::json!({
                "kind": "value",
                "name": name,
                "data_type": data_type,
                "format_json": format_json,
                "path": path,
                "wrapper": wrapper,
                "on_empty": on_empty,
                "on_empty_default": on_empty_default,
                "on_error": on_error,
                "on_error_default": on_error_default,
            }),
            JsonTableColSpec::Nested { path, columns } => {
                let cols: Vec<JsonValue> = columns.iter().map(JsonTableColSpec::to_json).collect();
                serde_json::json!({
                    "kind": "nested",
                    "path": path,
                    "columns": cols,
                })
            }
        }
    }

    fn from_json(v: &JsonValue) -> Result<Self> {
        let obj = v
            .as_object()
            .ok_or_else(|| Error::query_execution("Invalid JSON_TABLE column spec"))?;
        let kind = obj
            .get("kind")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| Error::query_execution("Missing JSON_TABLE column kind"))?;
        match kind {
            "ordinality" => {
                let name = obj
                    .get("name")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| Error::query_execution("Missing ordinality column name"))?;
                Ok(JsonTableColSpec::Ordinality { name: name.to_string() })
            }
            "exists" => {
                let name = obj
                    .get("name")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| Error::query_execution("Missing exists column name"))?;
                let data_type = obj.get("data_type").and_then(JsonValue::as_str).unwrap_or("boolean");
                let path = obj
                    .get("path")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| Error::query_execution("Missing exists column path"))?;
                let on_error = obj.get("on_error").and_then(JsonValue::as_str).unwrap_or("false");
                Ok(JsonTableColSpec::Exists {
                    name: name.to_string(),
                    data_type: data_type.to_string(),
                    path: path.to_string(),
                    on_error: on_error.to_string(),
                })
            }
            "value" => {
                let name = obj
                    .get("name")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| Error::query_execution("Missing value column name"))?;
                let data_type = obj.get("data_type").and_then(JsonValue::as_str).unwrap_or("text");
                let format_json = obj.get("format_json").and_then(JsonValue::as_bool).unwrap_or(false);
                let path = obj
                    .get("path")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| Error::query_execution("Missing value column path"))?;
                let wrapper = obj.get("wrapper").and_then(JsonValue::as_str).unwrap_or("without");
                let on_empty = obj.get("on_empty").and_then(JsonValue::as_str).unwrap_or("null");
                let on_empty_default = obj
                    .get("on_empty_default")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string);
                let on_error = obj.get("on_error").and_then(JsonValue::as_str).unwrap_or("null");
                let on_error_default = obj
                    .get("on_error_default")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string);
                Ok(JsonTableColSpec::Value {
                    name: name.to_string(),
                    data_type: data_type.to_string(),
                    format_json,
                    path: path.to_string(),
                    wrapper: wrapper.to_string(),
                    on_empty: on_empty.to_string(),
                    on_empty_default,
                    on_error: on_error.to_string(),
                    on_error_default,
                })
            }
            "nested" => {
                let path = obj
                    .get("path")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| Error::query_execution("Missing nested path"))?;
                let arr = obj
                    .get("columns")
                    .and_then(JsonValue::as_array)
                    .ok_or_else(|| Error::query_execution("Missing nested columns"))?;
                let mut columns = Vec::with_capacity(arr.len());
                for item in arr {
                    columns.push(JsonTableColSpec::from_json(item)?);
                }
                Ok(JsonTableColSpec::Nested {
                    path: path.to_string(),
                    columns,
                })
            }
            other => Err(Error::query_execution(format!(
                "Unknown JSON_TABLE column kind: {other}"
            ))),
        }
    }
}

impl JsonTableSpec {
    fn to_json(&self) -> JsonValue {
        let cols: Vec<JsonValue> = self.columns.iter().map(JsonTableColSpec::to_json).collect();
        serde_json::json!({
            "table_on_error": self.table_on_error,
            "columns": cols,
        })
    }

    fn from_json_str(s: &str) -> Result<Self> {
        let v: JsonValue = serde_json::from_str(s)
            .map_err(|e| Error::query_execution(format!("Invalid JSON_TABLE spec JSON: {e}")))?;
        let obj = v
            .as_object()
            .ok_or_else(|| Error::query_execution("Invalid JSON_TABLE spec JSON object"))?;
        let table_on_error = obj
            .get("table_on_error")
            .and_then(JsonValue::as_str)
            .unwrap_or("empty")
            .to_string();
        let arr = obj
            .get("columns")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| Error::query_execution("Missing JSON_TABLE columns"))?;
        let mut columns = Vec::with_capacity(arr.len());
        for item in arr {
            columns.push(JsonTableColSpec::from_json(item)?);
        }
        Ok(Self {
            table_on_error,
            columns,
        })
    }
}

fn parse_json_table_columns(cols_sql: &str) -> Option<Vec<JsonTableColSpec>> {
    let tokens = tokenize_sql(cols_sql);
    let mut specs = Vec::new();
    let mut idx = 0usize;

    while idx < tokens.len() {
        let start = idx;
        while idx < tokens.len() {
            if tokens
                .get(idx)
                .is_some_and(|t| t.depth == 0 && t.is_punct(cols_sql, ","))
            {
                break;
            }
            idx += 1;
        }
        let item_tokens = tokens.get(start..idx).unwrap_or(&[]);
        if tokens
            .get(idx)
            .is_some_and(|t| t.depth == 0 && t.is_punct(cols_sql, ","))
        {
            idx += 1;
        }
        if item_tokens.is_empty() {
            continue;
        }

        let first = item_tokens.first()?;
        if first.is_word(cols_sql, "NESTED") {
            let mut p = 1usize;
            if item_tokens
                .get(p)
                .is_some_and(|t| t.depth == 0 && t.is_word(cols_sql, "PATH"))
            {
                p += 1;
            }
            let path_tok = item_tokens.get(p)?;
            let path = unquote_sql_path_literal(path_tok.text(cols_sql))?;
            p += 1;
            if item_tokens
                .get(p)
                .is_some_and(|t| t.depth == 0 && t.is_word(cols_sql, "AS"))
            {
                p += 2;
            }
            if !item_tokens
                .get(p)
                .is_some_and(|t| t.depth == 0 && t.is_word(cols_sql, "COLUMNS"))
            {
                return None;
            }
            p += 1;
            let open_tok = item_tokens.get(p)?;
            if !open_tok.is_punct(cols_sql, "(") {
                return None;
            }
            let close_pos = find_matching_paren(cols_sql.as_bytes(), open_tok.start)?;
            let nested_inner = cols_sql.get(open_tok.start + 1..close_pos)?;
            let nested_cols = parse_json_table_columns(nested_inner)?;
            specs.push(JsonTableColSpec::Nested {
                path,
                columns: nested_cols,
            });
            continue;
        }

        let col_name = unquote_sql_identifier(*first, cols_sql);
        if item_tokens.get(1).is_some_and(|t| t.is_word(cols_sql, "FOR"))
            && item_tokens.get(2).is_some_and(|t| t.is_word(cols_sql, "ORDINALITY"))
        {
            specs.push(JsonTableColSpec::Ordinality { name: col_name });
            continue;
        }

        // Regular or EXISTS column: colname <type> ...
        // Re-tokenize item_tokens slice relative to cols_sql using `collect_type_string`:
        // Note: `collect_type_string` checks `depth == 0`, which holds here.
        let (data_type, mut p) = collect_type_string(cols_sql, item_tokens, 1);
        let data_type = if data_type.is_empty() {
            "text".to_string()
        } else {
            data_type
        };

        // Did `collect_type_string` consume `FORMAT JSON`? Check item_tokens directly too.
        let mut format_json = item_tokens.windows(2).any(|w| match (w.first(), w.get(1)) {
            (Some(a), Some(b)) => {
                a.depth == 0 && b.depth == 0 && a.is_word(cols_sql, "FORMAT") && b.is_word(cols_sql, "JSON")
            }
            _ => false,
        });

        if item_tokens
            .get(p)
            .is_some_and(|t| t.depth == 0 && t.is_word(cols_sql, "EXISTS"))
        {
            p += 1;
            let mut path = format!("$.{col_name}");
            let mut on_error = "false".to_string();
            while p < item_tokens.len() {
                if item_tokens
                    .get(p)
                    .is_some_and(|t| t.depth == 0 && t.is_word(cols_sql, "PATH"))
                {
                    if let Some(pt) = item_tokens.get(p + 1) {
                        if let Some(unq) = unquote_sql_path_literal(pt.text(cols_sql)) {
                            path = unq;
                        }
                        p += 2;
                        continue;
                    }
                }
                if let Some((mode, next)) = match_exists_on_error_at(cols_sql, item_tokens, p) {
                    on_error = mode.to_string();
                    p = next;
                    continue;
                }
                p += 1;
            }
            specs.push(JsonTableColSpec::Exists {
                name: col_name,
                data_type,
                path,
                on_error,
            });
            continue;
        }

        let mut path = format!("$.{col_name}");
        let mut wrapper = "without".to_string();
        let mut on_empty = "null".to_string();
        let mut on_empty_default = None;
        let mut on_error = "null".to_string();
        let mut on_error_default = None;

        while p < item_tokens.len() {
            if item_tokens
                .get(p)
                .is_some_and(|t| t.depth == 0 && t.is_word(cols_sql, "FORMAT"))
                && item_tokens
                    .get(p + 1)
                    .is_some_and(|t| t.depth == 0 && t.is_word(cols_sql, "JSON"))
            {
                format_json = true;
                p = skip_format_json_at(cols_sql, item_tokens, p);
                continue;
            }
            if item_tokens
                .get(p)
                .is_some_and(|t| t.depth == 0 && t.is_word(cols_sql, "PATH"))
            {
                if let Some(pt) = item_tokens.get(p + 1) {
                    if let Some(unq) = unquote_sql_path_literal(pt.text(cols_sql)) {
                        path = unq;
                    }
                    p += 2;
                    continue;
                }
            }
            if let Some((w, next)) = match_wrapper_at(cols_sql, item_tokens, p) {
                wrapper = w.to_string();
                p = next;
                continue;
            }
            if let Some((target, mode, def_expr, next)) = match_on_empty_or_error_at(cols_sql, item_tokens, p) {
                if target == "empty" {
                    on_empty = mode.to_string();
                    on_empty_default = def_expr.map(str::to_string);
                } else {
                    on_error = mode.to_string();
                    on_error_default = def_expr.map(str::to_string);
                }
                p = next;
                continue;
            }
            p += 1;
        }

        specs.push(JsonTableColSpec::Value {
            name: col_name,
            data_type,
            format_json,
            path,
            wrapper,
            on_empty,
            on_empty_default,
            on_error,
            on_error_default,
        });
    }

    Some(specs)
}

fn rewrite_json_table(inner: &str) -> Option<String> {
    let tokens = tokenize_sql(inner);
    let comma = find_first_top_comma(inner, &tokens, 0)?;
    let doc_tokens = strip_trailing_format_json(inner, tokens.get(..comma)?);
    let doc_sql = slice_tokens(inner, doc_tokens);

    let is_after_path = |sql: &str, toks: &[SqlTok], p: usize| -> bool {
        toks.get(p).is_some_and(|t| {
            t.depth == 0 && (t.is_word(sql, "AS") || t.is_word(sql, "PASSING") || t.is_word(sql, "COLUMNS"))
        })
    };

    let path_start = comma + 1;
    let mut pos = path_start;
    while pos < tokens.len() && !is_after_path(inner, &tokens, pos) {
        pos += 1;
    }
    let path_toks = tokens.get(path_start..pos).unwrap_or(&[]);
    let path_expr_sql: Cow<'_, str> = if let [tok] = path_toks {
        if tok.kind == TokKind::Quoted {
            if let Some(unq) = unquote_sql_path_literal(tok.text(inner)) {
                let u_trim = unq.trim_start();
                let u_lower = u_trim.to_ascii_lowercase();
                if u_trim.starts_with('$') || u_lower.starts_with("lax ") || u_lower.starts_with("strict ") {
                    Cow::Owned(sql_quote_literal(&unq))
                } else {
                    preprocess_sql_json_std(slice_tokens(inner, path_toks))
                }
            } else {
                preprocess_sql_json_std(slice_tokens(inner, path_toks))
            }
        } else {
            preprocess_sql_json_std(slice_tokens(inner, path_toks))
        }
    } else {
        preprocess_sql_json_std(slice_tokens(inner, path_toks))
    };

    // Optional `AS path_name`
    if tokens.get(pos).is_some_and(|t| t.depth == 0 && t.is_word(inner, "AS")) {
        pos += 2;
    }

    let (passing, mut pos) = parse_passing_clause(inner, &tokens, pos, |sql, toks, p| {
        toks.get(p).is_some_and(|t| t.depth == 0 && t.is_word(sql, "COLUMNS"))
    });

    if !tokens
        .get(pos)
        .is_some_and(|t| t.depth == 0 && t.is_word(inner, "COLUMNS"))
    {
        return None;
    }
    pos += 1;
    let open_tok = tokens.get(pos)?;
    if !open_tok.is_punct(inner, "(") {
        return None;
    }
    let close_pos = find_matching_paren(inner.as_bytes(), open_tok.start)?;
    let cols_sql = inner.get(open_tok.start + 1..close_pos)?;
    let columns = parse_json_table_columns(cols_sql)?;

    // Check trailing `{ERROR | EMPTY} ON ERROR` after COLUMNS (...)
    let mut table_on_error = "empty".to_string();
    let after_cols = inner.get(close_pos + 1..).unwrap_or("");
    let tail_tokens = tokenize_sql(after_cols);
    for (ti, tok) in tail_tokens.iter().enumerate() {
        if tok.depth == 0
            && tail_tokens
                .get(ti + 1)
                .is_some_and(|t1| t1.depth == 0 && t1.is_word(after_cols, "ON"))
            && tail_tokens
                .get(ti + 2)
                .is_some_and(|t2| t2.depth == 0 && t2.is_word(after_cols, "ERROR"))
        {
            if tok.is_word(after_cols, "ERROR") {
                table_on_error = "error".to_string();
            } else if tok.is_word(after_cols, "EMPTY") {
                table_on_error = "empty".to_string();
            }
        }
    }

    let spec = JsonTableSpec {
        table_on_error,
        columns,
    };
    let spec_json = spec.to_json().to_string();

    let mut out = format!(
        "__hdb_json_table({}, {}, {}",
        preprocess_sql_json_std(doc_sql),
        path_expr_sql,
        sql_quote_literal(&spec_json)
    );
    for (name, val) in passing {
        out.push_str(", ");
        out.push_str(&sql_quote_literal(&name));
        out.push_str(", ");
        out.push_str(&preprocess_sql_json_std(val));
    }
    out.push(')');
    Some(out)
}

/// Rewrites SQL:2023 JSON syntax (`JSON_OBJECT`, `JSON_ARRAY`, `JSON_SCALAR`,
/// `JSON_SERIALIZE`, `JSON_EXISTS`, `JSON_VALUE`, `JSON_QUERY`, `JSON_TABLE`)
/// into `sqlparser` 0.53-safe function calls while skipping string literals,
/// quoted identifiers, dollar-quoted literals, and comments.
pub fn preprocess_sql_json_std(sql: &str) -> Cow<'_, str> {
    if !contains_json_std_prefix_ci(sql) {
        return Cow::Borrowed(sql);
    }

    let bytes = sql.as_bytes();
    let mut out = String::new();
    let mut last_copied = 0usize;
    let mut i = 0usize;
    let mut prev_sig_byte: Option<u8> = None;

    while let Some(&b) = bytes.get(i) {
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if let Some(next) = skip_literal_or_comment(bytes, i) {
            // Comments do not reset prev_sig_byte; literals do.
            if !(b == b'-' || b == b'/') {
                prev_sig_byte = Some(b);
            }
            i = next;
            continue;
        }

        if is_ident_start(b) {
            let start = i;
            i += 1;
            while let Some(&wb) = bytes.get(i) {
                if is_ident_part(wb) {
                    i += 1;
                } else {
                    break;
                }
            }
            let word = sql.get(start..i).unwrap_or("");
            let is_qualified = prev_sig_byte == Some(b'.');

            if !is_qualified && word.len() >= 9 && word.get(..5).is_some_and(|p| p.eq_ignore_ascii_case("json_")) {
                let open_pos = skip_ws_and_comments(bytes, i);
                if bytes.get(open_pos).copied() == Some(b'(') {
                    if let Some(close_pos) = find_matching_paren(bytes, open_pos) {
                        let inner = sql.get(open_pos + 1..close_pos).unwrap_or("");
                        let rewritten: Option<String> = if word.eq_ignore_ascii_case("json_object") {
                            Some(rewrite_json_object(inner))
                        } else if word.eq_ignore_ascii_case("json_array") {
                            match rewrite_json_array(inner) {
                                Some(s) => Some(s),
                                None => {
                                    // `JSON_ARRAY(SELECT ...)` / `JSON_ARRAY(WITH ...)`:
                                    // preserve outer form, recursively preprocess subquery.
                                    let inner_pre = preprocess_sql_json_std(inner);
                                    if matches!(inner_pre, Cow::Owned(_)) {
                                        Some(format!("{word}({inner_pre})"))
                                    } else {
                                        None
                                    }
                                }
                            }
                        } else if word.eq_ignore_ascii_case("json_scalar") {
                            Some(rewrite_json_scalar(inner))
                        } else if word.eq_ignore_ascii_case("json_serialize") {
                            Some(rewrite_json_serialize(inner))
                        } else if word.eq_ignore_ascii_case("json_exists") {
                            rewrite_json_exists(inner)
                        } else if word.eq_ignore_ascii_case("json_value") {
                            rewrite_json_value(inner)
                        } else if word.eq_ignore_ascii_case("json_query") {
                            rewrite_json_query(inner)
                        } else if word.eq_ignore_ascii_case("json_table") {
                            rewrite_json_table(inner)
                        } else {
                            None
                        };

                        if let Some(rep) = rewritten {
                            if out.is_empty() {
                                out.reserve(sql.len());
                            }
                            out.push_str(sql.get(last_copied..start).unwrap_or(""));
                            out.push_str(&rep);
                            last_copied = close_pos + 1;
                            i = close_pos + 1;
                            prev_sig_byte = Some(b')');
                            continue;
                        }
                    }
                }
            }

            prev_sig_byte = bytes.get(i.saturating_sub(1)).copied();
            continue;
        }

        prev_sig_byte = Some(b);
        i += 1;
    }

    if last_copied == 0 {
        Cow::Borrowed(sql)
    } else {
        out.push_str(sql.get(last_copied..).unwrap_or(""));
        Cow::Owned(out)
    }
}

// ============================================================================
// Return Type Inference & Function Registry
// ============================================================================

/// Returns the inferred SQL return [`DataType`] for rewritten `__hdb_json_*` functions.
pub fn infer_json_std_return_type(name_lower: &str) -> Option<DataType> {
    match name_lower {
        "__hdb_json_object" | "__hdb_json_array" | "__hdb_json_query" => Some(DataType::Jsonb),
        "__hdb_json_exists" => Some(DataType::Boolean),
        "__hdb_json_scalar" | "__hdb_json_serialize" | "__hdb_json_value" => Some(DataType::Text),
        _ => None,
    }
}

/// Returns `true` if `name_lower` is one of the rewritten SQL:2023 JSON functions.
pub fn is_json_std_function(name_lower: &str) -> bool {
    infer_json_std_return_type(name_lower).is_some()
}

/// Validates SQL/JSON path syntax according to SQL:2023 / RFC 9535 rules.
pub fn validate_jsonpath_syntax(path: &str) -> Result<()> {
    crate::sql::jsonpath::validate_jsonpath_syntax(path)
}

// ============================================================================
// SQL/JSON Path Parser & Evaluator
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PathMode {
    Lax,
    Strict,
}

#[derive(Debug, Clone)]
enum SubscriptBound {
    Index(i64),
    LastOffset(i64),
}

#[derive(Debug, Clone)]
enum ArraySubscript {
    Wildcard,
    Single(SubscriptBound),
    Range(SubscriptBound, SubscriptBound),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PathMethod {
    Size,
    Type,
    Double,
    Floor,
    Ceiling,
    Abs,
    Keyvalue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone)]
enum PathStep {
    Member(String),
    WildcardMember,
    RecursiveDescent,
    ArraySubscripts(Vec<ArraySubscript>),
    Filter(FilterExpr),
    Method(PathMethod),
}

#[derive(Debug, Clone)]
enum PathRoot {
    Root,
    Current,
    Var(String),
    Literal(JsonValue),
    SubExpr(Box<JsonPathExpr>),
    Unary(JsonPathUnaryOp, Box<JsonPathExpr>),
    Binary(Box<JsonPathExpr>, JsonPathArithOp, Box<JsonPathExpr>),
}

#[derive(Debug, Clone)]
struct JsonPathExpr {
    root: PathRoot,
    steps: Vec<PathStep>,
}

#[derive(Debug, Clone)]
enum JsonPathBody {
    Path(JsonPathExpr),
    Predicate(FilterExpr),
}

#[derive(Debug, Clone)]
struct JsonPathProgram {
    mode: PathMode,
    body: JsonPathBody,
}

#[derive(Debug, Clone)]
enum FilterExpr {
    Or(Box<FilterExpr>, Box<FilterExpr>),
    And(Box<FilterExpr>, Box<FilterExpr>),
    Not(Box<FilterExpr>),
    Exists(JsonPathExpr),
    Compare {
        left: JsonPathExpr,
        op: CmpOp,
        right: JsonPathExpr,
    },
    StartsWith {
        left: JsonPathExpr,
        right: JsonPathExpr,
    },
    LikeRegex {
        left: JsonPathExpr,
        pattern: String,
        flags: String,
    },
    PathTruth(JsonPathExpr),
}

struct PathParser<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
    /// Brackets of a filter that may still be read. Each is tried as a path and
    /// then as a condition, so with filters inside filters the work can double
    /// at every level.
    brackets_left: usize,
}

impl<'a> PathParser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
            brackets_left: 100_000,
        }
    }

    /// Refuse a path that could make a tree of more levels than the running
    /// thread can go down (54001): no tree has more levels than the path has
    /// operators and brackets, names and strings aside.
    fn check_depth(&self) -> Result<()> {
        let mut quote = None;
        let mut levels = 0usize;
        let mut bytes = self.bytes.iter();
        while let Some(&byte) = bytes.next() {
            match quote {
                Some(_) if byte == b'\\' => {
                    bytes.next();
                }
                Some(open) if byte == open => quote = None,
                Some(_) => {}
                None => match byte {
                    b'"' | b'\'' => quote = Some(byte),
                    b'+' | b'-' | b'*' | b'/' | b'%' | b'!' | b'(' | b'&' | b'|' => levels += 1,
                    _ => {}
                },
            }
        }
        if levels > super::stmt_depth::levels_left() {
            return Err(crate::stack_guard::too_deep());
        }
        Ok(())
    }

    fn skip_ws(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if b.is_ascii_whitespace() {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn starts_with_ci_word(&self, word: &str) -> bool {
        let len = word.len();
        let Some(slice) = self.src.get(self.pos..self.pos + len) else {
            return false;
        };
        if !slice.eq_ignore_ascii_case(word) {
            return false;
        }
        match self.bytes.get(self.pos + len).copied() {
            Some(next) => !(next.is_ascii_alphanumeric() || next == b'_'),
            None => true,
        }
    }

    fn consume_char(&mut self, expected: u8) -> bool {
        self.skip_ws();
        if self.peek() == Some(expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn parse_program(&mut self) -> Result<JsonPathProgram> {
        self.skip_ws();
        let mode = if self.starts_with_ci_word("lax") {
            self.pos += 3;
            PathMode::Lax
        } else if self.starts_with_ci_word("strict") {
            self.pos += 6;
            PathMode::Strict
        } else {
            PathMode::Lax
        };
        self.skip_ws();
        let body_start = self.pos;
        let starts_exists_call = self.starts_with_ci_word("exists") && {
            let saved = self.pos;
            self.pos += 6;
            self.skip_ws();
            let has_paren = self.peek() == Some(b'(');
            self.pos = saved;
            has_paren
        };
        let is_not = self.peek() == Some(b'!') && self.src.get(self.pos..self.pos + 2) != Some("!=");
        let body = if is_not || starts_exists_call {
            let filter = self.parse_filter_or()?;
            self.skip_ws();
            if self.pos < self.bytes.len() {
                return Err(Error::query_execution(format!(
                    "Unexpected trailing characters in JSON path at offset {}: {:?}",
                    self.pos,
                    self.src.get(self.pos..).unwrap_or("")
                )));
            }
            JsonPathBody::Predicate(filter)
        } else {
            match self.parse_path_expr() {
                Ok(expr) => {
                    self.skip_ws();
                    if self.pos == self.bytes.len() {
                        JsonPathBody::Path(expr)
                    } else {
                        let tail = self.src.get(self.pos..).unwrap_or("");
                        let starts_cmp_or_logic = tail.starts_with("==")
                            || tail.starts_with("!=")
                            || tail.starts_with("<>")
                            || tail.starts_with("<=")
                            || tail.starts_with(">=")
                            || tail.starts_with('<')
                            || tail.starts_with('>')
                            || tail.starts_with("&&")
                            || tail.starts_with("||")
                            || self.starts_with_ci_word("starts")
                            || self.starts_with_ci_word("like_regex");
                        if starts_cmp_or_logic {
                            self.pos = body_start;
                            let filter = self.parse_filter_or()?;
                            self.skip_ws();
                            if self.pos < self.bytes.len() {
                                return Err(Error::query_execution(format!(
                                    "Unexpected trailing characters in JSON path at offset {}: {:?}",
                                    self.pos,
                                    self.src.get(self.pos..).unwrap_or("")
                                )));
                            }
                            JsonPathBody::Predicate(filter)
                        } else {
                            return Err(Error::query_execution(format!(
                                "Unexpected trailing characters in JSON path at offset {}: {:?}",
                                self.pos, tail
                            )));
                        }
                    }
                }
                Err(path_err) => {
                    if self.src.as_bytes().get(body_start) == Some(&b'(') {
                        self.pos = body_start;
                        let filter = self.parse_filter_or()?;
                        self.skip_ws();
                        if self.pos < self.bytes.len() {
                            return Err(Error::query_execution(format!(
                                "Unexpected trailing characters in JSON path at offset {}: {:?}",
                                self.pos,
                                self.src.get(self.pos..).unwrap_or("")
                            )));
                        }
                        JsonPathBody::Predicate(filter)
                    } else {
                        return Err(path_err);
                    }
                }
            }
        };
        Ok(JsonPathProgram { mode, body })
    }

    fn parse_ident(&mut self) -> Result<String> {
        self.skip_ws();
        let start = self.pos;
        if let Some(&first) = self.bytes.get(self.pos) {
            if !(first.is_ascii_alphabetic() || first == b'_' || first >= 0x80) {
                return Err(Error::query_execution(format!(
                    "Expected identifier in JSON path at offset {}",
                    self.pos
                )));
            }
            self.pos += 1;
            while let Some(&b) = self.bytes.get(self.pos) {
                if b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80 {
                    self.pos += 1;
                } else {
                    break;
                }
            }
            Ok(self.src.get(start..self.pos).unwrap_or("").to_string())
        } else {
            Err(Error::query_execution("Unexpected end of JSON path"))
        }
    }

    fn parse_quoted_string(&mut self, quote: u8) -> Result<String> {
        self.pos += 1; // skip opening quote
        let mut out = String::new();
        while let Some(&b) = self.bytes.get(self.pos) {
            if b == quote {
                self.pos += 1;
                return Ok(out);
            }
            if b == b'\\' {
                self.pos += 1;
                let esc = self
                    .bytes
                    .get(self.pos)
                    .copied()
                    .ok_or_else(|| Error::query_execution("Unterminated escape in JSON path string"))?;
                self.pos += 1;
                match esc {
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'b' => out.push('\u{0008}'),
                    b'f' => out.push('\u{000C}'),
                    b'\\' => out.push('\\'),
                    b'"' => out.push('"'),
                    b'\'' => out.push('\''),
                    b'/' => out.push('/'),
                    b'u' => {
                        let hex = self
                            .src
                            .get(self.pos..self.pos + 4)
                            .ok_or_else(|| Error::query_execution("Invalid \\u escape in JSON path string"))?;
                        let cp = u32::from_str_radix(hex, 16)
                            .map_err(|_| Error::query_execution("Invalid \\u hex in JSON path string"))?;
                        let ch = char::from_u32(cp)
                            .ok_or_else(|| Error::query_execution("Invalid Unicode code point in JSON path string"))?;
                        out.push(ch);
                        self.pos += 4;
                    }
                    other => out.push(char::from(other)),
                }
                continue;
            }
            let ch = self
                .src
                .get(self.pos..)
                .and_then(|s| s.chars().next())
                .ok_or_else(|| Error::query_execution("Invalid UTF-8 in JSON path"))?;
            out.push(ch);
            self.pos += ch.len_utf8();
        }
        Err(Error::query_execution("Unterminated string literal in JSON path"))
    }

    fn parse_number_literal(&mut self) -> Result<JsonValue> {
        self.skip_ws();
        let start = self.pos;
        if matches!(self.peek(), Some(b'+' | b'-')) {
            self.pos += 1;
        }
        let mut saw_digit = false;
        while let Some(b) = self.peek() {
            if b.is_ascii_digit() {
                saw_digit = true;
                self.pos += 1;
            } else {
                break;
            }
        }
        if !saw_digit {
            return Err(Error::query_execution(format!(
                "Invalid number in JSON path at offset {start}"
            )));
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') && self.bytes.get(self.pos + 1).is_some_and(u8::is_ascii_digit) {
            is_float = true;
            self.pos += 1;
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        let raw = self.src.get(start..self.pos).unwrap_or("");
        if !is_float {
            if let Ok(i) = raw.parse::<i64>() {
                return Ok(serde_json::json!(i));
            }
        }
        let f = raw
            .parse::<f64>()
            .map_err(|e| Error::query_execution(format!("Invalid numeric literal '{raw}': {e}")))?;
        Ok(serde_json::json!(f))
    }

    fn parse_path_expr(&mut self) -> Result<JsonPathExpr> {
        self.parse_path_add()
    }

    fn parse_path_add(&mut self) -> Result<JsonPathExpr> {
        let mut expr = self.parse_path_mul()?;
        loop {
            self.skip_ws();
            let op = match self.peek() {
                Some(b'+') => JsonPathArithOp::Add,
                Some(b'-') => JsonPathArithOp::Sub,
                _ => break,
            };
            self.pos += 1;
            let rhs = self.parse_path_mul()?;
            expr = JsonPathExpr {
                root: PathRoot::Binary(Box::new(expr), op, Box::new(rhs)),
                steps: Vec::new(),
            };
        }
        Ok(expr)
    }

    fn parse_path_mul(&mut self) -> Result<JsonPathExpr> {
        let mut expr = self.parse_path_unary()?;
        loop {
            self.skip_ws();
            let op = match self.peek() {
                Some(b'*') => JsonPathArithOp::Mul,
                Some(b'/') => JsonPathArithOp::Div,
                Some(b'%') => JsonPathArithOp::Mod,
                _ => break,
            };
            self.pos += 1;
            let rhs = self.parse_path_unary()?;
            expr = JsonPathExpr {
                root: PathRoot::Binary(Box::new(expr), op, Box::new(rhs)),
                steps: Vec::new(),
            };
        }
        Ok(expr)
    }

    fn parse_path_unary(&mut self) -> Result<JsonPathExpr> {
        crate::stack_guard::check()?;
        self.skip_ws();
        match self.peek() {
            Some(b'+') => {
                self.pos += 1;
                let inner = self.parse_path_unary()?;
                Ok(JsonPathExpr {
                    root: PathRoot::Unary(JsonPathUnaryOp::Plus, Box::new(inner)),
                    steps: Vec::new(),
                })
            }
            Some(b'-') => {
                self.pos += 1;
                let inner = self.parse_path_unary()?;
                Ok(JsonPathExpr {
                    root: PathRoot::Unary(JsonPathUnaryOp::Minus, Box::new(inner)),
                    steps: Vec::new(),
                })
            }
            _ => self.parse_path_postfix(),
        }
    }

    fn parse_path_postfix(&mut self) -> Result<JsonPathExpr> {
        self.skip_ws();
        let root = match self.peek() {
            Some(b'$') => {
                self.pos += 1;
                if self.peek().is_some_and(|b| b.is_ascii_alphabetic() || b == b'_') {
                    let var = self.parse_ident()?;
                    PathRoot::Var(var)
                } else {
                    PathRoot::Root
                }
            }
            Some(b'@') => {
                self.pos += 1;
                PathRoot::Current
            }
            Some(b'"') => {
                let s = self.parse_quoted_string(b'"')?;
                PathRoot::Literal(JsonValue::String(s))
            }
            Some(b'\'') => {
                let s = self.parse_quoted_string(b'\'')?;
                PathRoot::Literal(JsonValue::String(s))
            }
            Some(b'0'..=b'9') => {
                let n = self.parse_number_literal()?;
                PathRoot::Literal(n)
            }
            Some(b'(') => {
                self.pos += 1;
                let inner = self.parse_path_expr()?;
                if !self.consume_char(b')') {
                    return Err(Error::query_execution("Expected ')' in JSON path expression"));
                }
                PathRoot::SubExpr(Box::new(inner))
            }
            _ => {
                if self.starts_with_ci_word("true") {
                    self.pos += 4;
                    PathRoot::Literal(JsonValue::Bool(true))
                } else if self.starts_with_ci_word("false") {
                    self.pos += 5;
                    PathRoot::Literal(JsonValue::Bool(false))
                } else if self.starts_with_ci_word("null") {
                    self.pos += 4;
                    PathRoot::Literal(JsonValue::Null)
                } else {
                    return Err(Error::query_execution(format!(
                        "Expected JSON path expression at offset {}",
                        self.pos
                    )));
                }
            }
        };

        let mut steps = Vec::new();
        loop {
            self.skip_ws();
            match self.peek() {
                Some(b'.') => {
                    self.pos += 1;
                    if self.peek() == Some(b'*') && self.bytes.get(self.pos + 1).copied() == Some(b'*') {
                        self.pos += 2;
                        steps.push(PathStep::RecursiveDescent);
                        continue;
                    }
                    if self.peek() == Some(b'*') {
                        self.pos += 1;
                        steps.push(PathStep::WildcardMember);
                        continue;
                    }
                    if self.peek() == Some(b'"') {
                        let key = self.parse_quoted_string(b'"')?;
                        steps.push(PathStep::Member(key));
                        continue;
                    }
                    let ident = self.parse_ident()?;
                    // Check for `.method()`
                    let saved = self.pos;
                    self.skip_ws();
                    if self.peek() == Some(b'(') {
                        self.pos += 1;
                        if !self.consume_char(b')') {
                            return Err(Error::query_execution(format!(
                                "JSON path method '.{ident}()' takes no arguments"
                            )));
                        }
                        let method = match ident.to_ascii_lowercase().as_str() {
                            "size" => PathMethod::Size,
                            "type" => PathMethod::Type,
                            "double" => PathMethod::Double,
                            "floor" => PathMethod::Floor,
                            "ceiling" | "ceil" => PathMethod::Ceiling,
                            "abs" => PathMethod::Abs,
                            "keyvalue" => PathMethod::Keyvalue,
                            _ => {
                                return Err(Error::query_execution(format!(
                                    "Unsupported JSON path method: .{ident}()"
                                )));
                            }
                        };
                        steps.push(PathStep::Method(method));
                    } else {
                        self.pos = saved;
                        steps.push(PathStep::Member(ident));
                    }
                }
                Some(b'[') => {
                    steps.push(self.parse_subscripts()?);
                }
                Some(b'?') => {
                    self.pos += 1;
                    if !self.consume_char(b'(') {
                        return Err(Error::query_execution("Expected '(' after '?' in JSON path filter"));
                    }
                    let filter = self.parse_filter_or()?;
                    if !self.consume_char(b')') {
                        return Err(Error::query_execution("Expected closing ')' in JSON path filter"));
                    }
                    steps.push(PathStep::Filter(filter));
                }
                _ => break,
            }
        }

        Ok(JsonPathExpr { root, steps })
    }

    fn parse_subscript_bound(&mut self) -> Result<SubscriptBound> {
        self.skip_ws();
        if self.starts_with_ci_word("last") {
            self.pos += 4;
            self.skip_ws();
            if matches!(self.peek(), Some(b'+' | b'-')) {
                let sign = if self.peek() == Some(b'-') { -1i64 } else { 1i64 };
                self.pos += 1;
                self.skip_ws();
                let start = self.pos;
                while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                    self.pos += 1;
                }
                let raw = self.src.get(start..self.pos).unwrap_or("");
                let mag = raw
                    .parse::<i64>()
                    .map_err(|_| Error::query_execution("Expected integer offset after 'last' in JSON path"))?;
                return Ok(SubscriptBound::LastOffset(sign * mag));
            }
            return Ok(SubscriptBound::LastOffset(0));
        }

        let start = self.pos;
        if matches!(self.peek(), Some(b'+' | b'-')) {
            self.pos += 1;
        }
        while self.peek().is_some_and(|b| b.is_ascii_digit()) {
            self.pos += 1;
        }
        let raw = self.src.get(start..self.pos).unwrap_or("");
        let idx = raw
            .parse::<i64>()
            .map_err(|_| Error::query_execution(format!("Invalid array subscript '{raw}' in JSON path")))?;
        Ok(SubscriptBound::Index(idx))
    }

    fn parse_subscripts(&mut self) -> Result<PathStep> {
        self.pos += 1; // skip '['
        self.skip_ws();
        if self.peek() == Some(b'*') {
            self.pos += 1;
            if !self.consume_char(b']') {
                return Err(Error::query_execution("Expected ']' after '[*' in JSON path"));
            }
            return Ok(PathStep::ArraySubscripts(vec![ArraySubscript::Wildcard]));
        }

        let mut subs = Vec::new();
        loop {
            self.skip_ws();
            let low = self.parse_subscript_bound()?;
            self.skip_ws();
            if self.starts_with_ci_word("to") {
                self.pos += 2;
                let high = self.parse_subscript_bound()?;
                subs.push(ArraySubscript::Range(low, high));
            } else {
                subs.push(ArraySubscript::Single(low));
            }
            self.skip_ws();
            if self.peek() == Some(b',') {
                self.pos += 1;
                continue;
            }
            if self.peek() == Some(b']') {
                self.pos += 1;
                break;
            }
            return Err(Error::query_execution("Expected ',' or ']' in JSON path subscript"));
        }
        Ok(PathStep::ArraySubscripts(subs))
    }

    fn parse_filter_or(&mut self) -> Result<FilterExpr> {
        let mut left = self.parse_filter_and()?;
        loop {
            self.skip_ws();
            if self.src.get(self.pos..self.pos + 2) == Some("||") {
                self.pos += 2;
                let right = self.parse_filter_and()?;
                left = FilterExpr::Or(Box::new(left), Box::new(right));
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_filter_and(&mut self) -> Result<FilterExpr> {
        let mut left = self.parse_filter_not()?;
        loop {
            self.skip_ws();
            if self.src.get(self.pos..self.pos + 2) == Some("&&") {
                self.pos += 2;
                let right = self.parse_filter_not()?;
                left = FilterExpr::And(Box::new(left), Box::new(right));
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_filter_not(&mut self) -> Result<FilterExpr> {
        crate::stack_guard::check()?;
        self.skip_ws();
        if self.peek() == Some(b'!') && self.src.get(self.pos..self.pos + 2) != Some("!=") {
            self.pos += 1;
            let inner = self.parse_filter_not()?;
            return Ok(FilterExpr::Not(Box::new(inner)));
        }
        self.parse_filter_primary()
    }

    fn try_parse_filter_predicate_tail(&mut self, left: &JsonPathExpr) -> Result<Option<FilterExpr>> {
        self.skip_ws();
        let op = match self.src.get(self.pos..self.pos + 2) {
            Some("==") => {
                self.pos += 2;
                Some(CmpOp::Eq)
            }
            Some("!=") | Some("<>") => {
                self.pos += 2;
                Some(CmpOp::Ne)
            }
            Some("<=") => {
                self.pos += 2;
                Some(CmpOp::Le)
            }
            Some(">=") => {
                self.pos += 2;
                Some(CmpOp::Ge)
            }
            _ => match self.peek() {
                Some(b'<') => {
                    self.pos += 1;
                    Some(CmpOp::Lt)
                }
                Some(b'>') => {
                    self.pos += 1;
                    Some(CmpOp::Gt)
                }
                _ => None,
            },
        };

        if let Some(op) = op {
            let right = self.parse_path_expr()?;
            return Ok(Some(FilterExpr::Compare {
                left: left.clone(),
                op,
                right,
            }));
        }

        if self.starts_with_ci_word("starts") {
            let saved = self.pos;
            self.pos += 6;
            self.skip_ws();
            if self.starts_with_ci_word("with") {
                self.pos += 4;
                let right = self.parse_path_expr()?;
                return Ok(Some(FilterExpr::StartsWith {
                    left: left.clone(),
                    right,
                }));
            }
            self.pos = saved;
        }

        if self.starts_with_ci_word("like_regex") {
            self.pos += 10;
            self.skip_ws();
            let quote = match self.peek() {
                Some(q @ (b'"' | b'\'')) => q,
                _ => {
                    return Err(Error::query_execution(
                        "Expected quoted regex pattern after 'like_regex' in JSON path",
                    ));
                }
            };
            let pattern = self.parse_quoted_string(quote)?;
            self.skip_ws();
            let flags = if self.starts_with_ci_word("flag") {
                self.pos += 4;
                self.skip_ws();
                let fq = match self.peek() {
                    Some(q @ (b'"' | b'\'')) => q,
                    _ => {
                        return Err(Error::query_execution(
                            "Expected quoted flag string after 'flag' in JSON path",
                        ));
                    }
                };
                self.parse_quoted_string(fq)?
            } else {
                String::new()
            };
            let _ = crate::sql::jsonpath::compile_like_regex(&pattern, &flags)?;
            return Ok(Some(FilterExpr::LikeRegex {
                left: left.clone(),
                pattern,
                flags,
            }));
        }

        Ok(None)
    }

    fn parse_filter_primary(&mut self) -> Result<FilterExpr> {
        self.skip_ws();
        if self.peek() == Some(b'(') {
            self.brackets_left = self
                .brackets_left
                .checked_sub(1)
                .ok_or_else(crate::stack_guard::too_deep)?;
            let saved = self.pos;
            if let Ok(left) = self.parse_path_expr() {
                if let Some(pred) = self.try_parse_filter_predicate_tail(&left)? {
                    return Ok(pred);
                }
            }
            self.pos = saved + 1;
            let inner = self.parse_filter_or()?;
            if !self.consume_char(b')') {
                return Err(Error::query_execution("Expected ')' in JSON path filter expression"));
            }
            return Ok(inner);
        }

        if self.starts_with_ci_word("exists") {
            self.pos += 6;
            if !self.consume_char(b'(') {
                return Err(Error::query_execution("Expected '(' after 'exists' in JSON path"));
            }
            let path = self.parse_path_expr()?;
            if !self.consume_char(b')') {
                return Err(Error::query_execution("Expected ')' after exists(...) in JSON path"));
            }
            return Ok(FilterExpr::Exists(path));
        }

        let left = self.parse_path_expr()?;
        if let Some(pred) = self.try_parse_filter_predicate_tail(&left)? {
            return Ok(pred);
        }

        Ok(FilterExpr::PathTruth(left))
    }
}

fn parse_json_path(path_str: &str) -> Result<JsonPathProgram> {
    let mut parser = PathParser::new(path_str);
    parser.check_depth()?;
    parser.parse_program()
}

/// Internal syntax check called by `crate::sql::jsonpath::validate_jsonpath_syntax`.
pub(crate) fn check_json_path_syntax(path_str: &str) -> Result<()> {
    parse_json_path(path_str).map(|_| ())
}

fn resolve_bound(bound: &SubscriptBound, len: usize) -> Option<i64> {
    let len_i64 = i64::try_from(len).ok()?;
    match bound {
        SubscriptBound::Index(i) => Some(*i),
        SubscriptBound::LastOffset(off) => len_i64.checked_sub(1).and_then(|last| last.checked_add(*off)),
    }
}

fn collect_descendants(val: &JsonValue, out: &mut Vec<JsonValue>) {
    out.push(val.clone());
    match val {
        JsonValue::Array(arr) => {
            for item in arr {
                collect_descendants(item, out);
            }
        }
        JsonValue::Object(map) => {
            for item in map.values() {
                collect_descendants(item, out);
            }
        }
        _ => {}
    }
}

fn unwrap_lax_array(item: &JsonValue) -> Vec<JsonValue> {
    match item {
        JsonValue::Array(arr) => arr.clone(),
        other => vec![other.clone()],
    }
}

fn apply_member_step(items: &[JsonValue], key: &str, mode: PathMode, allow_lax_unwrap: bool) -> Result<Vec<JsonValue>> {
    let mut out = Vec::new();
    for item in items {
        let candidates: Vec<JsonValue> = if mode == PathMode::Lax && allow_lax_unwrap {
            unwrap_lax_array(item)
        } else {
            vec![item.clone()]
        };
        for cand in candidates {
            match &cand {
                JsonValue::Object(map) => {
                    if let Some(v) = map.get(key) {
                        out.push(v.clone());
                    } else if mode == PathMode::Strict {
                        return Err(Error::query_execution(format!(
                            "JSON object does not contain key \"{key}\""
                        )));
                    }
                }
                _ => {
                    if mode == PathMode::Strict {
                        return Err(Error::query_execution(format!(
                            "JSON path member '.{key}' requires an object"
                        )));
                    }
                }
            }
        }
    }
    Ok(out)
}

fn apply_wildcard_member_step(items: &[JsonValue], mode: PathMode, allow_lax_unwrap: bool) -> Result<Vec<JsonValue>> {
    let mut out = Vec::new();
    for item in items {
        let candidates: Vec<JsonValue> = if mode == PathMode::Lax && allow_lax_unwrap {
            unwrap_lax_array(item)
        } else {
            vec![item.clone()]
        };
        for cand in candidates {
            match &cand {
                JsonValue::Object(map) => {
                    for v in map.values() {
                        out.push(v.clone());
                    }
                }
                _ => {
                    if mode == PathMode::Strict {
                        return Err(Error::query_execution("JSON path wildcard '.*' requires an object"));
                    }
                }
            }
        }
    }
    Ok(out)
}

fn apply_subscript_step(
    items: &[JsonValue],
    subs: &[ArraySubscript],
    mode: PathMode,
    allow_lax_wrap: bool,
) -> Result<Vec<JsonValue>> {
    let mut out = Vec::new();
    for item in items {
        match item {
            JsonValue::Array(arr) => {
                for sub in subs {
                    match sub {
                        ArraySubscript::Wildcard => out.extend(arr.iter().cloned()),
                        ArraySubscript::Single(bound) => {
                            let idx = resolve_bound(bound, arr.len());
                            if let Some(i) = idx.and_then(|v| usize::try_from(v).ok()) {
                                if let Some(elem) = arr.get(i) {
                                    out.push(elem.clone());
                                    continue;
                                }
                            }
                            if mode == PathMode::Strict {
                                return Err(Error::query_execution("JSON path array subscript out of bounds"));
                            }
                        }
                        ArraySubscript::Range(low_b, high_b) => {
                            let Some(lo) = resolve_bound(low_b, arr.len()) else {
                                continue;
                            };
                            let Some(hi) = resolve_bound(high_b, arr.len()) else {
                                continue;
                            };
                            if mode == PathMode::Strict
                                && (lo < 0 || hi >= i64::try_from(arr.len()).unwrap_or(0) || lo > hi)
                            {
                                return Err(Error::query_execution("JSON path array slice out of bounds"));
                            }
                            if lo > hi {
                                continue;
                            }
                            let start = usize::try_from(lo.max(0)).unwrap_or(0);
                            let end = usize::try_from(hi.max(-1) + 1).unwrap_or(0).min(arr.len());
                            if start < end {
                                if let Some(slice) = arr.get(start..end) {
                                    out.extend(slice.iter().cloned());
                                }
                            }
                        }
                    }
                }
            }
            other => {
                if mode == PathMode::Strict {
                    return Err(Error::query_execution("JSON path array subscript requires an array"));
                }
                if !allow_lax_wrap {
                    continue;
                }
                // In lax mode, non-array behaves as a 1-element array [other]
                for sub in subs {
                    match sub {
                        ArraySubscript::Wildcard => out.push(other.clone()),
                        ArraySubscript::Single(bound) => {
                            let idx = resolve_bound(bound, 1);
                            if idx == Some(0) {
                                out.push(other.clone());
                            }
                        }
                        ArraySubscript::Range(low_b, high_b) => {
                            let lo = resolve_bound(low_b, 1).unwrap_or(1);
                            let hi = resolve_bound(high_b, 1).unwrap_or(-1);
                            if lo <= 0 && hi >= 0 {
                                out.push(other.clone());
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(out)
}

fn json_type_name(val: &JsonValue) -> &'static str {
    match val {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(_) => "number",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

fn json_number_as_f64(n: &serde_json::Number) -> Option<f64> {
    n.as_f64()
}

fn apply_method_step(items: &[JsonValue], method: PathMethod, mode: PathMode) -> Result<Vec<JsonValue>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        match method {
            PathMethod::Size => match item {
                JsonValue::Array(arr) => {
                    out.push(serde_json::json!(arr.len()));
                }
                _ => {
                    if mode == PathMode::Strict {
                        return Err(Error::query_execution(
                            "JSON path .size() requires an array in strict mode",
                        ));
                    }
                    out.push(serde_json::json!(1));
                }
            },
            PathMethod::Type => {
                out.push(JsonValue::String(json_type_name(item).to_string()));
            }
            PathMethod::Double => match item {
                JsonValue::Number(n) => {
                    let f = json_number_as_f64(n)
                        .ok_or_else(|| Error::query_execution("Cannot convert JSON number to double"))?;
                    out.push(serde_json::json!(f));
                }
                JsonValue::String(s) => {
                    let f = s
                        .trim()
                        .parse::<f64>()
                        .map_err(|_| Error::query_execution(format!("Cannot convert '{s}' to double")))?;
                    out.push(serde_json::json!(f));
                }
                _ => {
                    return Err(Error::query_execution("JSON path .double() requires number or string"));
                }
            },
            PathMethod::Floor => match item {
                JsonValue::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        out.push(serde_json::json!(i));
                    } else if let Some(f) = n.as_f64() {
                        out.push(serde_json::json!(f.floor()));
                    }
                }
                _ => {
                    return Err(Error::query_execution("JSON path .floor() requires a number"));
                }
            },
            PathMethod::Ceiling => match item {
                JsonValue::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        out.push(serde_json::json!(i));
                    } else if let Some(f) = n.as_f64() {
                        out.push(serde_json::json!(f.ceil()));
                    }
                }
                _ => {
                    return Err(Error::query_execution("JSON path .ceiling() requires a number"));
                }
            },
            PathMethod::Abs => match item {
                JsonValue::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        out.push(serde_json::json!(i.saturating_abs()));
                    } else if let Some(f) = n.as_f64() {
                        out.push(serde_json::json!(f.abs()));
                    }
                }
                _ => {
                    return Err(Error::query_execution("JSON path .abs() requires a number"));
                }
            },
            PathMethod::Keyvalue => {
                let kv_items =
                    crate::sql::jsonpath::apply_keyvalue_step(std::slice::from_ref(item), mode == PathMode::Strict)?;
                out.extend(kv_items);
            }
        }
    }
    Ok(out)
}

fn compare_json_scalars(left: &JsonValue, right: &JsonValue, op: CmpOp) -> Option<bool> {
    match (left, right) {
        (JsonValue::Null, JsonValue::Null) => match op {
            CmpOp::Eq => Some(true),
            CmpOp::Ne => Some(false),
            _ => None,
        },
        (JsonValue::Null, _) | (_, JsonValue::Null) => match op {
            CmpOp::Eq => Some(false),
            CmpOp::Ne => Some(true),
            _ => None,
        },
        (JsonValue::Bool(a), JsonValue::Bool(b)) => Some(match op {
            CmpOp::Eq => a == b,
            CmpOp::Ne => a != b,
            CmpOp::Lt => a < b,
            CmpOp::Le => a <= b,
            CmpOp::Gt => a > b,
            CmpOp::Ge => a >= b,
        }),
        (JsonValue::Number(a), JsonValue::Number(b)) => {
            let ord = if let (Some(ai), Some(bi)) = (a.as_i64(), b.as_i64()) {
                ai.cmp(&bi)
            } else if let (Some(au), Some(bu)) = (a.as_u64(), b.as_u64()) {
                au.cmp(&bu)
            } else {
                let af = a.as_f64()?;
                let bf = b.as_f64()?;
                af.partial_cmp(&bf)?
            };
            Some(match op {
                CmpOp::Eq => ord.is_eq(),
                CmpOp::Ne => ord.is_ne(),
                CmpOp::Lt => ord.is_lt(),
                CmpOp::Le => ord.is_le(),
                CmpOp::Gt => ord.is_gt(),
                CmpOp::Ge => ord.is_ge(),
            })
        }
        (JsonValue::String(a), JsonValue::String(b)) => Some(match op {
            CmpOp::Eq => a == b,
            CmpOp::Ne => a != b,
            CmpOp::Lt => a < b,
            CmpOp::Le => a <= b,
            CmpOp::Gt => a > b,
            CmpOp::Ge => a >= b,
        }),
        _ => match op {
            CmpOp::Eq => Some(false),
            CmpOp::Ne => Some(true),
            _ => None,
        },
    }
}

fn eval_filter(
    filter: &FilterExpr,
    root: &JsonValue,
    current: &JsonValue,
    passing: &HashMap<String, JsonValue>,
    mode: PathMode,
) -> Result<Option<bool>> {
    crate::stack_guard::check()?;
    match filter {
        FilterExpr::Or(l, r) => {
            let lv = eval_filter(l, root, current, passing, mode)?;
            if lv == Some(true) {
                return Ok(Some(true));
            }
            let rv = eval_filter(r, root, current, passing, mode)?;
            if rv == Some(true) {
                Ok(Some(true))
            } else if lv == Some(false) && rv == Some(false) {
                Ok(Some(false))
            } else {
                Ok(None)
            }
        }
        FilterExpr::And(l, r) => {
            let lv = eval_filter(l, root, current, passing, mode)?;
            if lv == Some(false) {
                return Ok(Some(false));
            }
            let rv = eval_filter(r, root, current, passing, mode)?;
            if rv == Some(false) {
                Ok(Some(false))
            } else if lv == Some(true) && rv == Some(true) {
                Ok(Some(true))
            } else {
                Ok(None)
            }
        }
        FilterExpr::Not(inner) => Ok(eval_filter(inner, root, current, passing, mode)?.map(|b| !b)),
        FilterExpr::Exists(path) => {
            let res = eval_path_expr(path, root, current, passing, mode)?;
            Ok(Some(!res.is_empty()))
        }
        FilterExpr::Compare { left, op, right } => {
            let lseq = eval_path_expr(left, root, current, passing, mode)?;
            let rseq = eval_path_expr(right, root, current, passing, mode)?;
            let mut saw_unknown = false;
            for lv in &lseq {
                for rv in &rseq {
                    match compare_json_scalars(lv, rv, *op) {
                        Some(true) => return Ok(Some(true)),
                        Some(false) => {}
                        None => saw_unknown = true,
                    }
                }
            }
            if saw_unknown {
                Ok(None)
            } else {
                Ok(Some(false))
            }
        }
        FilterExpr::StartsWith { left, right } => {
            let lseq = eval_path_expr(left, root, current, passing, mode)?;
            let rseq = eval_path_expr(right, root, current, passing, mode)?;
            for lv in &lseq {
                for rv in &rseq {
                    if let (Some(ls), Some(rs)) = (lv.as_str(), rv.as_str()) {
                        if ls.starts_with(rs) {
                            return Ok(Some(true));
                        }
                    }
                }
            }
            Ok(Some(false))
        }
        FilterExpr::LikeRegex { left, pattern, flags } => {
            let lseq = eval_path_expr(left, root, current, passing, mode)?;
            crate::sql::jsonpath::eval_like_regex(&lseq, pattern, flags)
        }
        FilterExpr::PathTruth(expr) => {
            let seq = eval_path_expr(expr, root, current, passing, mode)?;
            for item in &seq {
                if matches!(item, JsonValue::Bool(true)) {
                    return Ok(Some(true));
                }
            }
            if seq.iter().all(|v| matches!(v, JsonValue::Bool(false))) && !seq.is_empty() {
                Ok(Some(false))
            } else {
                Ok(None)
            }
        }
    }
}

fn eval_path_expr(
    expr: &JsonPathExpr,
    root: &JsonValue,
    current: &JsonValue,
    passing: &HashMap<String, JsonValue>,
    mode: PathMode,
) -> Result<Vec<JsonValue>> {
    crate::stack_guard::check()?;
    let mut items = match &expr.root {
        PathRoot::Root => vec![root.clone()],
        PathRoot::Current => vec![current.clone()],
        PathRoot::Var(name) => {
            let val = passing
                .get(name)
                .or_else(|| {
                    passing
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case(name))
                        .map(|(_, v)| v)
                })
                .ok_or_else(|| {
                    Error::query_execution(format!("JSON path variable \"${name}\" not found in PASSING clause"))
                })?;
            vec![val.clone()]
        }
        PathRoot::Literal(v) => vec![v.clone()],
        PathRoot::SubExpr(inner) => eval_path_expr(inner, root, current, passing, mode)?,
        PathRoot::Unary(op, inner) => {
            let vals = eval_path_expr(inner, root, current, passing, mode)?;
            crate::sql::jsonpath::eval_unary_arith(&vals, *op)?
        }
        PathRoot::Binary(left, op, right) => {
            let lvals = eval_path_expr(left, root, current, passing, mode)?;
            let rvals = eval_path_expr(right, root, current, passing, mode)?;
            crate::sql::jsonpath::eval_binary_arith(&lvals, &rvals, *op)?
        }
    };

    let mut after_recursive_descent = false;
    for step in &expr.steps {
        let allow_unwrap = !after_recursive_descent;
        after_recursive_descent = false;

        items = match step {
            PathStep::Member(key) => apply_member_step(&items, key, mode, allow_unwrap)?,
            PathStep::WildcardMember => apply_wildcard_member_step(&items, mode, allow_unwrap)?,
            PathStep::RecursiveDescent => {
                let mut desc = Vec::new();
                for item in &items {
                    collect_descendants(item, &mut desc);
                }
                after_recursive_descent = true;
                desc
            }
            PathStep::ArraySubscripts(subs) => apply_subscript_step(&items, subs, mode, allow_unwrap)?,
            PathStep::Filter(filter) => {
                let mut kept = Vec::new();
                for item in &items {
                    if eval_filter(filter, root, item, passing, mode)? == Some(true) {
                        kept.push(item.clone());
                    }
                }
                kept
            }
            PathStep::Method(method) => apply_method_step(&items, *method, mode)?,
        };
    }
    Ok(items)
}

fn eval_path_program(
    prog: &JsonPathProgram,
    doc: &JsonValue,
    passing: &HashMap<String, JsonValue>,
) -> Result<Vec<JsonValue>> {
    match &prog.body {
        JsonPathBody::Path(expr) => eval_path_expr(expr, doc, doc, passing, prog.mode),
        JsonPathBody::Predicate(filter) => match eval_filter(filter, doc, doc, passing, prog.mode)? {
            Some(b) => Ok(vec![JsonValue::Bool(b)]),
            None => Ok(vec![JsonValue::Null]),
        },
    }
}

fn evaluate_json_path(doc: &JsonValue, path_str: &str, passing: &HashMap<String, JsonValue>) -> Result<Vec<JsonValue>> {
    let prog = parse_json_path(path_str)?;
    eval_path_program(&prog, doc, passing)
}

fn starts_with_ci_keyword(src: &str, kw: &str) -> bool {
    let Some(prefix) = src.get(..kw.len()) else {
        return false;
    };
    if !prefix.eq_ignore_ascii_case(kw) {
        return false;
    }
    match src.as_bytes().get(kw.len()).copied() {
        Some(next) => !(next.is_ascii_alphanumeric() || next == b'_'),
        None => true,
    }
}

fn strip_dot_before_bracket(s: &str) -> Cow<'_, str> {
    if !s.contains(".[") {
        return Cow::Borrowed(s);
    }
    let mut out = String::with_capacity(s.len());
    let mut chars = s.char_indices().peekable();
    let mut quote: Option<char> = None;
    while let Some((_, ch)) = chars.next() {
        if let Some(q) = quote {
            out.push(ch);
            if ch == '\\' {
                if let Some((_, esc)) = chars.next() {
                    out.push(esc);
                }
            } else if ch == q {
                quote = None;
            }
            continue;
        }
        if ch == '\'' || ch == '"' {
            quote = Some(ch);
            out.push(ch);
            continue;
        }
        if ch == '.' && chars.peek().is_some_and(|&(_, next)| next == '[') {
            continue;
        }
        out.push(ch);
    }
    Cow::Owned(out)
}

fn normalize_pg_jsonpath_input(raw: &str) -> Cow<'_, str> {
    let trimmed = raw.trim();
    let Some(&first) = trimmed.as_bytes().first() else {
        return Cow::Borrowed(trimmed);
    };
    if matches!(
        first,
        b'$' | b'@' | b'!' | b'(' | b'\'' | b'"' | b'+' | b'-' | b'0'..=b'9'
    ) || starts_with_ci_keyword(trimmed, "lax")
        || starts_with_ci_keyword(trimmed, "strict")
        || starts_with_ci_keyword(trimmed, "exists")
        || starts_with_ci_keyword(trimmed, "true")
        || starts_with_ci_keyword(trimmed, "false")
        || starts_with_ci_keyword(trimmed, "null")
    {
        return Cow::Borrowed(trimmed);
    }
    let stripped = strip_dot_before_bracket(trimmed);
    let Some(&lead) = stripped.as_bytes().first() else {
        return Cow::Borrowed(trimmed);
    };
    if lead == b'[' {
        Cow::Owned(format!("${stripped}"))
    } else if is_ident_start(lead) {
        Cow::Owned(format!("$.{stripped}"))
    } else {
        stripped
    }
}

/// Evaluates PostgreSQL `jsonb_path_query` / `jsonb_path_exists` / `jsonb_path_match`
/// `(target, path [, vars [, silent]])` using the full SQL/JSON path engine while
/// preserving legacy dollar-less dot paths (`'user.name'`, `'a.[0].b'`).
/// Returns `Ok(None)` for SQL `NULL` propagation (STRICT or suppressed error with `silent=true`).
pub fn eval_pg_jsonpath_items(args: &[Value], fn_name: &str) -> Result<Option<(Vec<JsonValue>, bool)>> {
    if args.len() < 2 || args.len() > 4 {
        return Err(Error::query_execution(format!("{fn_name} requires 2 to 4 arguments")));
    }
    if args.iter().any(|v| matches!(v, Value::Null)) {
        return Ok(None);
    }
    let Some(doc) = args.first().map(parse_json_doc).transpose()?.flatten() else {
        return Ok(None);
    };
    let path_raw = match args.get(1) {
        Some(Value::String(s) | Value::Json(s)) => s.as_str(),
        Some(Value::PgScalar(sc)) if matches!(sc.0.as_ref(), crate::pg_scalar::PgScalar::Jsonpath(_)) => {
            match sc.0.as_ref() {
                crate::pg_scalar::PgScalar::Jsonpath(s) => s.as_str(),
                _ => return Ok(None),
            }
        }
        Some(other) => {
            return Err(Error::query_execution(format!(
                "{fn_name} second argument must be string (JSON path), got {other:?}"
            )));
        }
        None => return Ok(None),
    };
    let passing = match args.get(2) {
        None => HashMap::new(),
        Some(val) => {
            let Some(jval) = parse_json_doc(val)? else {
                return Ok(None);
            };
            match jval {
                JsonValue::Object(map) => map.into_iter().collect::<HashMap<String, JsonValue>>(),
                _ => {
                    return Err(Error::query_execution(format!(
                        "{fn_name} vars argument must be a JSON object"
                    )));
                }
            }
        }
    };
    let silent = match args.get(3) {
        None => false,
        Some(Value::Boolean(b)) => *b,
        Some(other) => {
            return Err(Error::query_execution(format!(
                "{fn_name} silent argument must be boolean, got {other:?}"
            )));
        }
    };

    let normalized = normalize_pg_jsonpath_input(path_raw);
    let prog = parse_json_path(&normalized)?;
    match eval_path_program(&prog, &doc, &passing) {
        Ok(items) => Ok(Some((items, silent))),
        Err(e) => {
            if silent {
                Ok(None)
            } else {
                Err(e)
            }
        }
    }
}

// ============================================================================
// Value <-> JSON Conversion & Type Casting
// ============================================================================

fn value_to_json_value(val: &Value) -> Result<JsonValue> {
    match val {
        Value::Null => Ok(JsonValue::Null),
        Value::Boolean(b) => Ok(JsonValue::Bool(*b)),
        Value::Int2(i) => Ok(serde_json::json!(*i)),
        Value::Int4(i) => Ok(serde_json::json!(*i)),
        Value::Int8(i) => Ok(serde_json::json!(*i)),
        Value::Float4(f) => {
            if f.is_finite() {
                Ok(serde_json::json!(*f))
            } else {
                Ok(JsonValue::String(f.to_string()))
            }
        }
        Value::Float8(f) => {
            if f.is_finite() {
                Ok(serde_json::json!(*f))
            } else {
                Ok(JsonValue::String(f.to_string()))
            }
        }
        Value::Numeric(s) => {
            let trimmed = s.trim();
            if trimmed.eq_ignore_ascii_case("nan")
                || trimmed.eq_ignore_ascii_case("inf")
                || trimmed.eq_ignore_ascii_case("+inf")
                || trimmed.eq_ignore_ascii_case("-inf")
                || trimmed.eq_ignore_ascii_case("infinity")
                || trimmed.eq_ignore_ascii_case("+infinity")
                || trimmed.eq_ignore_ascii_case("-infinity")
            {
                Ok(JsonValue::String(s.clone()))
            } else if let Ok(num) = trimmed.parse::<serde_json::Number>() {
                Ok(JsonValue::Number(num))
            } else if let Ok(f) = trimmed.parse::<f64>() {
                Ok(serde_json::json!(f))
            } else {
                Ok(JsonValue::String(s.clone()))
            }
        }
        Value::String(s) => Ok(JsonValue::String(s.clone())),
        Value::Json(j) => serde_json::from_str::<JsonValue>(j)
            .map_err(|e| Error::query_execution(format!("invalid input syntax for type json: {e}"))),
        Value::Bytes(b) => {
            use std::fmt::Write;
            let mut hex = String::with_capacity(2 + b.len() * 2);
            hex.push_str("\\x");
            for byte in b {
                let _ = write!(hex, "{byte:02x}");
            }
            Ok(JsonValue::String(hex))
        }
        Value::Uuid(u) => Ok(JsonValue::String(u.to_string())),
        Value::Date(d) => Ok(JsonValue::String(d.format("%Y-%m-%d").to_string())),
        Value::Time(t) => Ok(JsonValue::String(t.format("%H:%M:%S%.f").to_string())),
        Value::Timestamp(ts) => Ok(JsonValue::String(ts.to_rfc3339())),
        Value::Interval(us) => Ok(JsonValue::String(format!("{us} microseconds"))),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(value_to_json_value(item)?);
            }
            Ok(JsonValue::Array(out))
        }
        Value::Vector(vec) => {
            let out: Vec<JsonValue> = vec.iter().map(|f| serde_json::json!(*f)).collect();
            Ok(JsonValue::Array(out))
        }
        Value::DictRef { .. } | Value::CasRef { .. } | Value::ColumnarRef => Err(Error::query_execution(
            "Cannot serialize unresolved storage reference to JSON",
        )),
        Value::PgScalar(s) => Ok(JsonValue::String(s.0.to_pg_text())),
    }
}

fn parse_json_doc(val: &Value) -> Result<Option<JsonValue>> {
    match val {
        Value::Null => Ok(None),
        Value::Json(s) | Value::String(s) => serde_json::from_str::<JsonValue>(s)
            .map(Some)
            .map_err(|e| Error::query_execution(format!("invalid input syntax for type json: {e}"))),
        Value::Bytes(b) => {
            let s = std::str::from_utf8(b)
                .map_err(|e| Error::query_execution(format!("invalid UTF-8 in JSON document: {e}")))?;
            serde_json::from_str::<JsonValue>(s)
                .map(Some)
                .map_err(|e| Error::query_execution(format!("invalid input syntax for type json: {e}")))
        }
        other => Err(Error::query_execution(format!(
            "SQL/JSON context item must be JSON or text, got {other:?}"
        ))),
    }
}

fn parse_passing_args(args: &[Value]) -> Result<HashMap<String, JsonValue>> {
    if args.len() % 2 != 0 {
        return Err(Error::query_execution(
            "Invalid PASSING parameter list in SQL/JSON function",
        ));
    }
    let mut map = HashMap::new();
    for pair in args.chunks(2) {
        let Some(name_val) = pair.first() else {
            continue;
        };
        let Some(val) = pair.get(1) else {
            continue;
        };
        let name = match name_val {
            Value::String(s) => s.clone(),
            other => {
                return Err(Error::query_execution(format!(
                    "PASSING parameter name must be text, got {other:?}"
                )));
            }
        };
        map.insert(name, value_to_json_value(val)?);
    }
    Ok(map)
}

fn value_as_str<'a>(val: &'a Value, arg_name: &str) -> Result<&'a str> {
    match val {
        Value::String(s) => Ok(s.as_str()),
        Value::PgScalar(sc) => match sc.0.as_ref() {
            crate::pg_scalar::PgScalar::Jsonpath(s) => Ok(s.as_str()),
            _ => Err(Error::query_execution(format!(
                "Expected text for {arg_name}, got {val:?}"
            ))),
        },
        other => Err(Error::query_execution(format!(
            "Expected text for {arg_name}, got {other:?}"
        ))),
    }
}

fn parse_sql_type_str(raw: &str) -> DataType {
    let trimmed = raw.trim().to_ascii_lowercase();
    if let Some(inner) = trimmed.strip_suffix("[]") {
        return DataType::Array(Box::new(parse_sql_type_str(inner)));
    }

    // Separate optional `(n)` or `(p, s)` suffix
    let (base, param) = match trimmed.split_once('(') {
        Some((b, rest)) => {
            let p = rest.strip_suffix(')').unwrap_or(rest).trim();
            (b.trim(), Some(p))
        }
        None => (trimmed.as_str(), None),
    };

    match base {
        "bool" | "boolean" => DataType::Boolean,
        "int2" | "smallint" | "smallserial" => DataType::Int2,
        "int" | "int4" | "integer" | "serial" => DataType::Int4,
        "int8" | "bigint" | "bigserial" => DataType::Int8,
        "float4" | "real" => DataType::Float4,
        "float8" | "double precision" | "double" | "float" => DataType::Float8,
        "numeric" | "decimal" | "dec" => DataType::Numeric,
        "varchar" | "character varying" => {
            let len = param.and_then(|p| p.parse::<usize>().ok());
            DataType::Varchar(len)
        }
        "char" | "character" | "bpchar" => {
            let len = param.and_then(|p| p.parse::<usize>().ok()).unwrap_or(1);
            DataType::Char(len)
        }
        "text" | "name" => DataType::Text,
        "bytea" => DataType::Bytea,
        "date" => DataType::Date,
        "time" | "time without time zone" => DataType::Time,
        "timestamp" | "timestamp without time zone" => DataType::Timestamp,
        "timestamptz" | "timestamp with time zone" => DataType::Timestamptz,
        "interval" => DataType::Interval,
        "uuid" => DataType::Uuid,
        "json" => DataType::Json,
        "jsonb" => DataType::Jsonb,
        _ => DataType::Text,
    }
}

fn format_returning_json(json_val: &JsonValue, ret_type: &str) -> Result<Value> {
    let dt = parse_sql_type_str(ret_type);
    match dt {
        DataType::Text | DataType::Varchar(_) | DataType::Char(_) => Ok(Value::String(json_val.to_string())),
        DataType::Bytea => Ok(Value::Bytes(json_val.to_string().into_bytes())),
        DataType::Json | DataType::Jsonb => Ok(Value::Json(json_val.to_string())),
        other => cast_sql_value(Value::String(json_val.to_string()), &other),
    }
}

fn cast_sql_value(val: Value, target: &DataType) -> Result<Value> {
    if matches!(val, Value::Null) {
        return Ok(Value::Null);
    }
    match target {
        DataType::Text | DataType::Varchar(_) => match val {
            Value::String(s) => Ok(Value::String(s)),
            Value::Boolean(b) => Ok(Value::String(b.to_string())),
            Value::Int2(i) => Ok(Value::String(i.to_string())),
            Value::Int4(i) => Ok(Value::String(i.to_string())),
            Value::Int8(i) => Ok(Value::String(i.to_string())),
            Value::Float4(f) => Ok(Value::String(f.to_string())),
            Value::Float8(f) => Ok(Value::String(f.to_string())),
            Value::Numeric(n) => Ok(Value::String(n)),
            Value::Json(j) => Ok(Value::String(j)),
            other => {
                let eval = crate::sql::Evaluator::new(Arc::new(Schema::new(vec![])));
                eval.cast_value(other, target)
            }
        },
        DataType::Json | DataType::Jsonb => match val {
            Value::Json(j) => Ok(Value::Json(j)),
            Value::String(s) => {
                serde_json::from_str::<JsonValue>(&s)
                    .map_err(|e| Error::query_execution(format!("Invalid JSON: {e}")))?;
                Ok(Value::Json(s))
            }
            other => {
                let jv = value_to_json_value(&other)?;
                Ok(Value::Json(jv.to_string()))
            }
        },
        DataType::Boolean => match val {
            Value::Boolean(b) => Ok(Value::Boolean(b)),
            Value::Int2(i) => Ok(Value::Boolean(i != 0)),
            Value::Int4(i) => Ok(Value::Boolean(i != 0)),
            Value::Int8(i) => Ok(Value::Boolean(i != 0)),
            Value::String(s) => crate::bool_text::parse(&s).map(Value::Boolean),
            other => Err(Error::query_execution(format!("Cannot cast {other:?} to BOOLEAN"))),
        },
        DataType::Int2 => {
            let eval = crate::sql::Evaluator::new(Arc::new(Schema::new(vec![])));
            eval.cast_value(val, &DataType::Int2)
        }
        DataType::Int4 => match val {
            Value::Int4(i) => Ok(Value::Int4(i)),
            Value::Int2(i) => Ok(Value::Int4(i32::from(i))),
            Value::Int8(i) => i32::try_from(i)
                .map(Value::Int4)
                .map_err(|_| Error::query_execution(format!("integer out of range: {i}"))),
            Value::Float8(f) => {
                if !f.is_finite() || f < f64::from(i32::MIN) || f > f64::from(i32::MAX) {
                    return Err(Error::query_execution(format!("integer out of range: {f}")));
                }
                Ok(Value::Int4(f.trunc() as i32))
            }
            Value::String(s) => s
                .trim()
                .parse::<i32>()
                .map(Value::Int4)
                .map_err(|e| Error::query_execution(format!("Cannot cast '{s}' to INT4: {e}"))),
            other => {
                let eval = crate::sql::Evaluator::new(Arc::new(Schema::new(vec![])));
                eval.cast_value(other, &DataType::Int4)
            }
        },
        DataType::Int8 => match val {
            Value::Int8(i) => Ok(Value::Int8(i)),
            Value::Int4(i) => Ok(Value::Int8(i64::from(i))),
            Value::Int2(i) => Ok(Value::Int8(i64::from(i))),
            Value::String(s) => s
                .trim()
                .parse::<i64>()
                .map(Value::Int8)
                .map_err(|e| Error::query_execution(format!("Cannot cast '{s}' to INT8: {e}"))),
            other => {
                let eval = crate::sql::Evaluator::new(Arc::new(Schema::new(vec![])));
                eval.cast_value(other, &DataType::Int8)
            }
        },
        DataType::Float4 | DataType::Float8 | DataType::Numeric | DataType::Char(_) => {
            let eval = crate::sql::Evaluator::new(Arc::new(Schema::new(vec![])));
            eval.cast_value(val, target)
        }
        _ => {
            let eval = crate::sql::Evaluator::new(Arc::new(Schema::new(vec![])));
            eval.cast_value(val, target)
        }
    }
}

fn json_scalar_to_sql_value(item: &JsonValue, target: &DataType) -> Result<Value> {
    match item {
        JsonValue::Null => Ok(Value::Null),
        JsonValue::Bool(b) => cast_sql_value(Value::Boolean(*b), target),
        JsonValue::Number(n) => {
            let v = if let Some(i) = n.as_i64() {
                if let Ok(i32_val) = i32::try_from(i) {
                    Value::Int4(i32_val)
                } else {
                    Value::Int8(i)
                }
            } else if let Some(u) = n.as_u64() {
                if let Ok(i64_val) = i64::try_from(u) {
                    Value::Int8(i64_val)
                } else {
                    Value::Numeric(u.to_string())
                }
            } else if let Some(f) = n.as_f64() {
                if matches!(target, DataType::Numeric | DataType::Text | DataType::Varchar(_)) {
                    Value::Numeric(n.to_string())
                } else {
                    Value::Float8(f)
                }
            } else {
                Value::String(n.to_string())
            };
            if matches!(target, DataType::Text | DataType::Varchar(_)) {
                Ok(Value::String(n.to_string()))
            } else if matches!(target, DataType::Numeric) {
                cast_sql_value(Value::Numeric(n.to_string()), target)
            } else {
                cast_sql_value(v, target)
            }
        }
        JsonValue::String(s) => cast_sql_value(Value::String(s.clone()), target),
        JsonValue::Array(_) | JsonValue::Object(_) => Err(Error::query_execution("SQL/JSON scalar required")),
    }
}

// ============================================================================
// Scalar Function Evaluators
// ============================================================================

/// Evaluates a rewritten SQL:2023 JSON scalar function, or returns `None` if
/// `name_lower` is not a SQL:2023 JSON function.
pub fn eval_json_std_function(name_lower: &str, args: &[Value]) -> Option<Result<Value>> {
    match name_lower {
        "__hdb_json_object" => Some(eval_json_object(args)),
        "__hdb_json_array" => Some(eval_json_array(args)),
        "__hdb_json_scalar" => Some(eval_json_scalar(args)),
        "__hdb_json_serialize" => Some(eval_json_serialize(args)),
        "__hdb_json_exists" => Some(eval_json_exists(args)),
        "__hdb_json_value" => Some(eval_json_value(args)),
        "__hdb_json_query" => Some(eval_json_query(args)),
        _ => None,
    }
}

fn eval_json_object(args: &[Value]) -> Result<Value> {
    let Some(Value::Boolean(null_on_null)) = args.first() else {
        return Err(Error::query_execution(
            "__hdb_json_object expects boolean null_on_null as arg 0",
        ));
    };
    let Some(Value::Boolean(unique_keys)) = args.get(1) else {
        return Err(Error::query_execution(
            "__hdb_json_object expects boolean unique_keys as arg 1",
        ));
    };
    let ret_type = value_as_str(
        args.get(2)
            .ok_or_else(|| Error::query_execution("__hdb_json_object missing ret_type"))?,
        "ret_type",
    )?;
    let kv_args = args.get(3..).unwrap_or(&[]);
    if kv_args.len() % 2 != 0 {
        return Err(Error::query_execution("JSON_OBJECT requires key-value pairs"));
    }

    let mut map = JsonMap::new();
    let mut seen_keys = HashSet::new();

    for pair in kv_args.chunks(2) {
        let Some(k_val) = pair.first() else {
            continue;
        };
        let Some(v_val) = pair.get(1) else {
            continue;
        };
        if matches!(k_val, Value::Null) {
            return Err(Error::query_execution("null value not allowed for object key"));
        }
        let key = match k_val {
            Value::String(s) => s.clone(),
            Value::Boolean(b) => b.to_string(),
            Value::Int2(i) => i.to_string(),
            Value::Int4(i) => i.to_string(),
            Value::Int8(i) => i.to_string(),
            Value::Float4(f) => f.to_string(),
            Value::Float8(f) => f.to_string(),
            Value::Numeric(s) | Value::Json(s) => s.clone(),
            other => cast_sql_value(other.clone(), &DataType::Text).map(|v| match v {
                Value::String(s) => s,
                _ => other.to_string(),
            })?,
        };

        if matches!(v_val, Value::Null) && !*null_on_null {
            continue;
        }

        if *unique_keys && !seen_keys.insert(key.clone()) {
            return Err(Error::query_execution(format!("duplicate JSON key: \"{key}\"")));
        }

        let jval = value_to_json_value(v_val)?;
        map.insert(key, jval);
    }

    format_returning_json(&JsonValue::Object(map), ret_type)
}

fn eval_json_array(args: &[Value]) -> Result<Value> {
    let Some(Value::Boolean(absent_on_null)) = args.first() else {
        return Err(Error::query_execution(
            "__hdb_json_array expects boolean absent_on_null as arg 0",
        ));
    };
    let ret_type = value_as_str(
        args.get(1)
            .ok_or_else(|| Error::query_execution("__hdb_json_array missing ret_type"))?,
        "ret_type",
    )?;
    let elems = args.get(2..).unwrap_or(&[]);
    let mut arr = Vec::with_capacity(elems.len());
    for elem in elems {
        if matches!(elem, Value::Null) {
            if *absent_on_null {
                continue;
            }
            arr.push(JsonValue::Null);
        } else {
            arr.push(value_to_json_value(elem)?);
        }
    }
    format_returning_json(&JsonValue::Array(arr), ret_type)
}

fn eval_json_scalar(args: &[Value]) -> Result<Value> {
    let val = args
        .first()
        .ok_or_else(|| Error::query_execution("JSON_SCALAR requires 1 argument"))?;
    if matches!(val, Value::Null) {
        return Ok(Value::Null);
    }
    let jval = value_to_json_value(val)?;
    Ok(Value::String(jval.to_string()))
}

fn eval_json_serialize(args: &[Value]) -> Result<Value> {
    let val = args
        .first()
        .ok_or_else(|| Error::query_execution("JSON_SERIALIZE requires at least 1 argument"))?;
    let ret_type = match args.get(1) {
        Some(v) => value_as_str(v, "ret_type")?,
        None => "text",
    };
    let Some(doc) = parse_json_doc(val)? else {
        return Ok(Value::Null);
    };
    format_returning_json(&doc, ret_type)
}

fn apply_exists_on_error(on_error: &str, err: Error) -> Result<Value> {
    match on_error {
        "true" => Ok(Value::Boolean(true)),
        "false" => Ok(Value::Boolean(false)),
        "unknown" => Ok(Value::Null),
        "error" => Err(err),
        other => Err(Error::query_execution(format!(
            "Invalid JSON_EXISTS ON ERROR mode: {other}"
        ))),
    }
}

fn eval_json_exists(args: &[Value]) -> Result<Value> {
    let doc_arg = args
        .first()
        .ok_or_else(|| Error::query_execution("JSON_EXISTS requires at least 2 arguments"))?;
    let path_arg = args
        .get(1)
        .ok_or_else(|| Error::query_execution("JSON_EXISTS requires at least 2 arguments"))?;
    let on_error = match args.get(2) {
        Some(v) => value_as_str(v, "on_error")?,
        None => "false",
    };
    if matches!(doc_arg, Value::Null) || matches!(path_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let path_str = value_as_str(path_arg, "path")?;
    let passing = parse_passing_args(args.get(3..).unwrap_or(&[]))?;

    let doc = match parse_json_doc(doc_arg) {
        Ok(Some(d)) => d,
        Ok(None) => return Ok(Value::Null),
        Err(e) => return apply_exists_on_error(on_error, e),
    };

    match evaluate_json_path(&doc, path_str, &passing) {
        Ok(matches) => Ok(Value::Boolean(!matches.is_empty())),
        Err(e) => apply_exists_on_error(on_error, e),
    }
}

fn apply_json_value_handler(
    mode: &str,
    default_val: Option<&Value>,
    target_type: &DataType,
    err: Error,
) -> Result<Value> {
    match mode {
        "null" => Ok(Value::Null),
        "error" => Err(err),
        "default" => {
            let def = default_val.cloned().unwrap_or(Value::Null);
            cast_sql_value(def, target_type)
        }
        other => Err(Error::query_execution(format!(
            "Invalid JSON_VALUE handler mode: {other}"
        ))),
    }
}

fn eval_json_value(args: &[Value]) -> Result<Value> {
    let doc_arg = args
        .first()
        .ok_or_else(|| Error::query_execution("JSON_VALUE requires at least 7 arguments"))?;
    let path_arg = args
        .get(1)
        .ok_or_else(|| Error::query_execution("JSON_VALUE requires path argument"))?;
    let ret_type = value_as_str(
        args.get(2)
            .ok_or_else(|| Error::query_execution("JSON_VALUE missing ret_type"))?,
        "ret_type",
    )?;
    let on_empty_mode = value_as_str(
        args.get(3)
            .ok_or_else(|| Error::query_execution("JSON_VALUE missing on_empty_mode"))?,
        "on_empty_mode",
    )?;
    let on_empty_default = args.get(4);
    let on_error_mode = value_as_str(
        args.get(5)
            .ok_or_else(|| Error::query_execution("JSON_VALUE missing on_error_mode"))?,
        "on_error_mode",
    )?;
    let on_error_default = args.get(6);

    if matches!(doc_arg, Value::Null) || matches!(path_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let target_type = parse_sql_type_str(ret_type);
    let path_str = value_as_str(path_arg, "path")?;
    let passing = parse_passing_args(args.get(7..).unwrap_or(&[]))?;

    let doc = match parse_json_doc(doc_arg) {
        Ok(Some(d)) => d,
        Ok(None) => return Ok(Value::Null),
        Err(e) => {
            return apply_json_value_handler(on_error_mode, on_error_default, &target_type, e);
        }
    };

    let matches = match evaluate_json_path(&doc, path_str, &passing) {
        Ok(m) => m,
        Err(e) => {
            return apply_json_value_handler(on_error_mode, on_error_default, &target_type, e);
        }
    };

    if matches.is_empty() {
        return apply_json_value_handler(
            on_empty_mode,
            on_empty_default,
            &target_type,
            Error::query_execution("no SQL/JSON item found in JSON_VALUE"),
        );
    }
    if matches.len() > 1 {
        return apply_json_value_handler(
            on_error_mode,
            on_error_default,
            &target_type,
            Error::query_execution("more than one SQL/JSON item found in JSON_VALUE"),
        );
    }

    let Some(first) = matches.first() else {
        return Ok(Value::Null);
    };
    match json_scalar_to_sql_value(first, &target_type) {
        Ok(v) => Ok(v),
        Err(e) => apply_json_value_handler(on_error_mode, on_error_default, &target_type, e),
    }
}

fn apply_json_query_handler(mode: &str, ret_type: &str, err: Error) -> Result<Value> {
    match mode {
        "null" => Ok(Value::Null),
        "error" => Err(err),
        "empty_array" | "empty" => format_returning_json(&JsonValue::Array(vec![]), ret_type),
        "empty_object" => format_returning_json(&JsonValue::Object(JsonMap::new()), ret_type),
        other => Err(Error::query_execution(format!(
            "Invalid JSON_QUERY handler mode: {other}"
        ))),
    }
}

fn wrap_query_matches(matches: Vec<JsonValue>, wrapper_mode: &str) -> std::result::Result<JsonValue, Error> {
    match wrapper_mode {
        "with_unconditional" => Ok(JsonValue::Array(matches)),
        "with_conditional" => {
            if matches.len() == 1 {
                if let Some(first) = matches.first() {
                    if matches!(first, JsonValue::Array(_) | JsonValue::Object(_)) {
                        return Ok(first.clone());
                    }
                }
            }
            Ok(JsonValue::Array(matches))
        }
        "without" => {
            if matches.len() > 1 {
                return Err(Error::query_execution(
                    "more than one SQL/JSON item found in JSON_QUERY without wrapper",
                ));
            }
            let Some(first) = matches.into_iter().next() else {
                return Err(Error::query_execution("no SQL/JSON item"));
            };
            if matches!(first, JsonValue::Array(_) | JsonValue::Object(_)) {
                Ok(first)
            } else {
                Err(Error::query_execution(
                    "JSON_QUERY without wrapper requires array or object result",
                ))
            }
        }
        other => Err(Error::query_execution(format!(
            "Invalid JSON_QUERY wrapper mode: {other}"
        ))),
    }
}

fn eval_json_query(args: &[Value]) -> Result<Value> {
    let doc_arg = args
        .first()
        .ok_or_else(|| Error::query_execution("JSON_QUERY requires at least 6 arguments"))?;
    let path_arg = args
        .get(1)
        .ok_or_else(|| Error::query_execution("JSON_QUERY requires path argument"))?;
    let ret_type = value_as_str(
        args.get(2)
            .ok_or_else(|| Error::query_execution("JSON_QUERY missing ret_type"))?,
        "ret_type",
    )?;
    let wrapper_mode = value_as_str(
        args.get(3)
            .ok_or_else(|| Error::query_execution("JSON_QUERY missing wrapper_mode"))?,
        "wrapper_mode",
    )?;
    let on_empty_mode = value_as_str(
        args.get(4)
            .ok_or_else(|| Error::query_execution("JSON_QUERY missing on_empty_mode"))?,
        "on_empty_mode",
    )?;
    let on_error_mode = value_as_str(
        args.get(5)
            .ok_or_else(|| Error::query_execution("JSON_QUERY missing on_error_mode"))?,
        "on_error_mode",
    )?;

    if matches!(doc_arg, Value::Null) || matches!(path_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let path_str = value_as_str(path_arg, "path")?;
    let passing = parse_passing_args(args.get(6..).unwrap_or(&[]))?;

    let doc = match parse_json_doc(doc_arg) {
        Ok(Some(d)) => d,
        Ok(None) => return Ok(Value::Null),
        Err(e) => return apply_json_query_handler(on_error_mode, ret_type, e),
    };

    let matches = match evaluate_json_path(&doc, path_str, &passing) {
        Ok(m) => m,
        Err(e) => return apply_json_query_handler(on_error_mode, ret_type, e),
    };

    if matches.is_empty() {
        return apply_json_query_handler(
            on_empty_mode,
            ret_type,
            Error::query_execution("no SQL/JSON item found in JSON_QUERY"),
        );
    }

    match wrap_query_matches(matches, wrapper_mode) {
        Ok(wrapped) => format_returning_json(&wrapped, ret_type),
        Err(e) => apply_json_query_handler(on_error_mode, ret_type, e),
    }
}

// ============================================================================
// JSON_TABLE Schema & Row Expansion
// ============================================================================

fn extract_expr_string(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Value(SqlValue::SingleQuotedString(s)) => Some(s.clone()),
        SqlExpr::Value(SqlValue::DollarQuotedString(dqs)) => Some(dqs.value.clone()),
        SqlExpr::Nested(inner) => extract_expr_string(inner),
        SqlExpr::Cast { expr: inner, .. } => extract_expr_string(inner),
        _ => None,
    }
}

fn collect_schema_columns(cols: &[JsonTableColSpec], out: &mut Vec<Column>) {
    for col in cols {
        match col {
            JsonTableColSpec::Ordinality { name } => {
                out.push(Column {
                    name: name.clone(),
                    data_type: DataType::Int4,
                    nullable: true,
                    primary_key: false,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: ColumnStorageMode::Default,
                });
            }
            JsonTableColSpec::Exists { name, data_type, .. } => {
                out.push(Column::new(name.clone(), parse_sql_type_str(data_type)));
            }
            JsonTableColSpec::Value { name, data_type, .. } => {
                out.push(Column::new(name.clone(), parse_sql_type_str(data_type)));
            }
            JsonTableColSpec::Nested { columns, .. } => {
                collect_schema_columns(columns, out);
            }
        }
    }
}

fn count_output_columns(cols: &[JsonTableColSpec]) -> usize {
    cols.iter()
        .map(|c| match c {
            JsonTableColSpec::Nested { columns, .. } => count_output_columns(columns),
            _ => 1,
        })
        .sum()
}

/// Extracts the output [`Schema`] for `json_table(doc, path, '<spec_json>', ...)`
/// from its AST arguments.
pub fn json_table_schema_from_args(args: &[SqlExpr]) -> Result<Schema> {
    let spec_expr = args
        .get(2)
        .ok_or_else(|| Error::query_execution("json_table requires spec_json as argument 3"))?;
    let spec_str = extract_expr_string(spec_expr)
        .ok_or_else(|| Error::query_execution("json_table spec_json argument must be a string literal"))?;
    let spec = JsonTableSpec::from_json_str(&spec_str)?;
    let mut columns = Vec::new();
    collect_schema_columns(&spec.columns, &mut columns);
    Ok(Schema::new(columns))
}

/// Extracts the output [`Schema`] for `json_table(doc, path, '<spec_json>', ...)`
/// from planned [`crate::sql::LogicalExpr`] arguments, stamping `source_table`.
pub fn json_table_schema_from_logical_args(args: &[crate::sql::LogicalExpr], alias: Option<&str>) -> Result<Schema> {
    let spec_expr = args
        .get(2)
        .ok_or_else(|| Error::query_execution("json_table requires spec_json as argument 3"))?;
    let spec_str = match spec_expr {
        crate::sql::LogicalExpr::Literal(Value::String(s) | Value::Json(s)) => s.as_str(),
        _ => {
            return Err(Error::query_execution(
                "json_table spec_json argument must be a string literal",
            ))
        }
    };
    let spec = JsonTableSpec::from_json_str(spec_str)?;
    let src = alias.unwrap_or("json_table");
    let mut columns = Vec::new();
    collect_schema_columns(&spec.columns, &mut columns);
    for col in &mut columns {
        col.source_table = Some(src.to_string());
    }
    Ok(Schema::new(columns))
}

fn parse_default_literal_to_value(raw: &str, target: &DataType) -> Result<Value> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("null") {
        return Ok(Value::Null);
    }
    if trimmed.eq_ignore_ascii_case("true") {
        return cast_sql_value(Value::Boolean(true), target);
    }
    if trimmed.eq_ignore_ascii_case("false") {
        return cast_sql_value(Value::Boolean(false), target);
    }
    if let Some(unq) = unquote_sql_string_literal(trimmed) {
        return cast_sql_value(Value::String(unq), target);
    }
    if let Ok(i) = trimmed.parse::<i64>() {
        let v = if let Ok(i32_v) = i32::try_from(i) {
            Value::Int4(i32_v)
        } else {
            Value::Int8(i)
        };
        return cast_sql_value(v, target);
    }
    if let Ok(f) = trimmed.parse::<f64>() {
        return cast_sql_value(Value::Float8(f), target);
    }
    cast_sql_value(Value::String(trimmed.to_string()), target)
}

fn eval_table_value_column(
    col: &JsonTableColSpec,
    context_item: &JsonValue,
    ordinality: usize,
    passing: &HashMap<String, JsonValue>,
) -> Result<Value> {
    match col {
        JsonTableColSpec::Ordinality { .. } => {
            let ord_i32 =
                i32::try_from(ordinality).map_err(|_| Error::query_execution("JSON_TABLE ordinality overflow"))?;
            Ok(Value::Int4(ord_i32))
        }
        JsonTableColSpec::Exists {
            data_type,
            path,
            on_error,
            ..
        } => {
            let target = parse_sql_type_str(data_type);
            let res = match evaluate_json_path(context_item, path, passing) {
                Ok(matches) => Value::Boolean(!matches.is_empty()),
                Err(e) => apply_exists_on_error(on_error, e)?,
            };
            cast_sql_value(res, &target)
        }
        JsonTableColSpec::Value {
            data_type,
            format_json,
            path,
            wrapper,
            on_empty,
            on_empty_default,
            on_error,
            on_error_default,
            ..
        } => {
            let target = parse_sql_type_str(data_type);
            let is_json_mode = *format_json || matches!(target, DataType::Json | DataType::Jsonb);

            let matches = match evaluate_json_path(context_item, path, passing) {
                Ok(m) => m,
                Err(e) => {
                    return eval_table_col_handler(on_error, on_error_default.as_deref(), &target, is_json_mode, e);
                }
            };

            if matches.is_empty() {
                return eval_table_col_handler(
                    on_empty,
                    on_empty_default.as_deref(),
                    &target,
                    is_json_mode,
                    Error::query_execution("no SQL/JSON item found in JSON_TABLE column"),
                );
            }

            if is_json_mode {
                match wrap_query_matches(matches, wrapper) {
                    Ok(wrapped) => {
                        if matches!(target, DataType::Json | DataType::Jsonb) {
                            Ok(Value::Json(wrapped.to_string()))
                        } else {
                            cast_sql_value(Value::String(wrapped.to_string()), &target)
                        }
                    }
                    Err(e) => eval_table_col_handler(on_error, on_error_default.as_deref(), &target, true, e),
                }
            } else {
                if matches.len() > 1 {
                    return eval_table_col_handler(
                        on_error,
                        on_error_default.as_deref(),
                        &target,
                        false,
                        Error::query_execution("more than one SQL/JSON item found in JSON_TABLE column"),
                    );
                }
                let Some(first) = matches.first() else {
                    return Ok(Value::Null);
                };
                match json_scalar_to_sql_value(first, &target) {
                    Ok(v) => Ok(v),
                    Err(e) => eval_table_col_handler(on_error, on_error_default.as_deref(), &target, false, e),
                }
            }
        }
        JsonTableColSpec::Nested { .. } => Ok(Value::Null),
    }
}

fn eval_table_col_handler(
    mode: &str,
    default_raw: Option<&str>,
    target: &DataType,
    is_json_mode: bool,
    err: Error,
) -> Result<Value> {
    match mode {
        "null" => Ok(Value::Null),
        "error" => Err(err),
        "empty_array" | "empty" => {
            if is_json_mode && matches!(target, DataType::Json | DataType::Jsonb) {
                Ok(Value::Json("[]".to_string()))
            } else {
                cast_sql_value(Value::String("[]".to_string()), target)
            }
        }
        "empty_object" => {
            if is_json_mode && matches!(target, DataType::Json | DataType::Jsonb) {
                Ok(Value::Json("{}".to_string()))
            } else {
                cast_sql_value(Value::String("{}".to_string()), target)
            }
        }
        "default" => match default_raw {
            Some(raw) => parse_default_literal_to_value(raw, target),
            None => Ok(Value::Null),
        },
        other => Err(Error::query_execution(format!(
            "Invalid JSON_TABLE column handler mode: {other}"
        ))),
    }
}

fn expand_json_table_level(
    columns: &[JsonTableColSpec],
    context_item: &JsonValue,
    ordinality: usize,
    passing: &HashMap<String, JsonValue>,
    table_on_error: &str,
) -> Result<Vec<Vec<Value>>> {
    let total_width = count_output_columns(columns);
    let mut base_row = vec![Value::Null; total_width];

    struct NestedGroup {
        offset: usize,
        width: usize,
        rows: Vec<Vec<Value>>,
    }

    let mut nested_groups: Vec<NestedGroup> = Vec::new();
    let mut col_offset = 0usize;

    for col in columns {
        match col {
            JsonTableColSpec::Nested {
                path,
                columns: nested_cols,
            } => {
                let width = count_output_columns(nested_cols);
                let nested_matches = match evaluate_json_path(context_item, path, passing) {
                    Ok(m) => m,
                    Err(e) => {
                        if table_on_error == "error" {
                            return Err(e);
                        }
                        Vec::new()
                    }
                };
                let mut child_rows = Vec::new();
                for (ni, nitem) in nested_matches.iter().enumerate() {
                    let expanded = expand_json_table_level(nested_cols, nitem, ni + 1, passing, table_on_error)?;
                    child_rows.extend(expanded);
                }
                nested_groups.push(NestedGroup {
                    offset: col_offset,
                    width,
                    rows: child_rows,
                });
                col_offset += width;
            }
            other => {
                let val = eval_table_value_column(other, context_item, ordinality, passing)?;
                if let Some(slot) = base_row.get_mut(col_offset) {
                    *slot = val;
                }
                col_offset += 1;
            }
        }
    }

    if nested_groups.is_empty() {
        return Ok(vec![base_row]);
    }

    let mut out_rows = Vec::new();
    for group in &nested_groups {
        for sub_row in &group.rows {
            let mut combined = base_row.clone();
            for (j, val) in sub_row.iter().enumerate() {
                if j < group.width {
                    if let Some(slot) = combined.get_mut(group.offset + j) {
                        *slot = val.clone();
                    }
                }
            }
            out_rows.push(combined);
        }
    }

    // LEFT OUTER lateral join semantics: if no nested child matched, emit 1 row with NULLs
    if out_rows.is_empty() {
        out_rows.push(base_row);
    }

    Ok(out_rows)
}

/// Evaluates `json_table(doc, path, '<spec_json>' [, param_name, param_val, ...])`
/// and returns the resulting `(Schema, Vec<Tuple>)`.
pub fn eval_json_table_rows(args: &[Value]) -> Result<(Schema, Vec<Tuple>)> {
    let doc_arg = args
        .first()
        .ok_or_else(|| Error::query_execution("json_table requires at least 3 arguments"))?;
    let path_arg = args
        .get(1)
        .ok_or_else(|| Error::query_execution("json_table requires path argument"))?;
    let spec_arg = args
        .get(2)
        .ok_or_else(|| Error::query_execution("json_table requires spec_json argument"))?;

    let spec_str = match spec_arg {
        Value::String(s) | Value::Json(s) => s.as_str(),
        other => {
            return Err(Error::query_execution(format!(
                "json_table spec_json must be text, got {other:?}"
            )));
        }
    };
    let spec = JsonTableSpec::from_json_str(spec_str)?;
    let mut schema_cols = Vec::new();
    collect_schema_columns(&spec.columns, &mut schema_cols);
    let schema = Schema::new(schema_cols);

    if matches!(doc_arg, Value::Null) || matches!(path_arg, Value::Null) {
        return Ok((schema, Vec::new()));
    }

    let path_str = value_as_str(path_arg, "path")?;
    let passing = parse_passing_args(args.get(3..).unwrap_or(&[]))?;

    let doc = match parse_json_doc(doc_arg) {
        Ok(Some(d)) => d,
        Ok(None) => return Ok((schema, Vec::new())),
        Err(e) => {
            if spec.table_on_error == "error" {
                return Err(e);
            }
            return Ok((schema, Vec::new()));
        }
    };

    let root_matches = match evaluate_json_path(&doc, path_str, &passing) {
        Ok(m) => m,
        Err(e) => {
            if spec.table_on_error == "error" {
                return Err(e);
            }
            return Ok((schema, Vec::new()));
        }
    };

    let mut tuples = Vec::new();
    for (idx, item) in root_matches.iter().enumerate() {
        let rows = expand_json_table_level(&spec.columns, item, idx + 1, &passing, &spec.table_on_error)?;
        for vals in rows {
            tuples.push(Tuple::new(vals));
        }
    }

    Ok((schema, tuples))
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn test_preprocess_skips_literals_and_comments() {
        let sql = "SELECT 'JSON_OBJECT(1:2)', \"JSON_ARRAY(1)\", $$JSON_SCALAR(1)$$, /* JSON_VALUE(x,'$.a') */ 1 -- JSON_EXISTS(a,'$')\n";
        let out = preprocess_sql_json_std(sql);
        assert!(matches!(out, Cow::Borrowed(_)));
        assert_eq!(out.as_ref(), sql);
    }

    #[test]
    fn test_preprocess_json_object_variants() {
        assert_eq!(
            preprocess_sql_json_std("SELECT JSON_OBJECT()"),
            "SELECT __hdb_json_object(false, false, 'jsonb')"
        );
        assert_eq!(
            preprocess_sql_json_std(
                "SELECT JSON_OBJECT('a': 1, KEY 'b' VALUE 'x' ABSENT ON NULL WITH UNIQUE KEYS RETURNING text)"
            ),
            "SELECT __hdb_json_object(false, true, 'text', 'a', 1, 'b', 'x')"
        );
        assert_eq!(
            preprocess_sql_json_std("SELECT JSON_OBJECT('a'::text : JSON_ARRAY(1, 2))"),
            "SELECT __hdb_json_object(true, false, 'jsonb', 'a'::text, __hdb_json_array(true, 'jsonb', 1, 2))"
        );
    }

    #[test]
    fn test_preprocess_json_array_and_subquery() {
        assert_eq!(
            preprocess_sql_json_std("SELECT JSON_ARRAY(1, NULL, 'a' NULL ON NULL RETURNING json)"),
            "SELECT __hdb_json_array(false, 'json', 1, NULL, 'a')"
        );
        let subq = "SELECT JSON_ARRAY(SELECT id FROM t)";
        assert_eq!(preprocess_sql_json_std(subq), subq);
        let nested_subq = "SELECT JSON_ARRAY(SELECT JSON_SCALAR(id) FROM t)";
        assert_eq!(
            preprocess_sql_json_std(nested_subq),
            "SELECT JSON_ARRAY(SELECT __hdb_json_scalar(id) FROM t)"
        );
    }

    #[test]
    fn test_preprocess_scalar_serialize_exists_value_query() {
        assert_eq!(
            preprocess_sql_json_std("SELECT JSON_SCALAR(123), JSON_SERIALIZE('{\"a\":1}'::jsonb RETURNING text)"),
            "SELECT __hdb_json_scalar(123), __hdb_json_serialize('{\"a\":1}'::jsonb, 'text')"
        );
        assert_eq!(
            preprocess_sql_json_std("SELECT JSON_EXISTS(doc, '$.a' PASSING 1 AS x TRUE ON ERROR)"),
            "SELECT __hdb_json_exists(doc, '$.a', 'true', 'x', 1)"
        );
        assert_eq!(
            preprocess_sql_json_std("SELECT JSON_VALUE(doc, '$.a' RETURNING int4 DEFAULT -1 ON EMPTY ERROR ON ERROR)"),
            "SELECT __hdb_json_value(doc, '$.a', 'int4', 'default', -1, 'error', NULL)"
        );
        assert_eq!(
            preprocess_sql_json_std(
                "SELECT JSON_QUERY(doc, '$.items[*]' WITH CONDITIONAL WRAPPER EMPTY ARRAY ON EMPTY)"
            ),
            "SELECT __hdb_json_query(doc, '$.items[*]', 'jsonb', 'with_conditional', 'empty_array', 'null')"
        );
    }

    #[test]
    fn test_eval_json_scalar_array_object() {
        assert_eq!(
            eval_json_std_function("__hdb_json_scalar", &[Value::Null])
                .unwrap()
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_json_std_function("__hdb_json_scalar", &[Value::Int4(123)])
                .unwrap()
                .unwrap(),
            Value::String("123".to_string())
        );
        assert_eq!(
            eval_json_std_function("__hdb_json_scalar", &[Value::String("hi".to_string())])
                .unwrap()
                .unwrap(),
            Value::String("\"hi\"".to_string())
        );

        let arr_absent = eval_json_std_function(
            "__hdb_json_array",
            &[
                Value::Boolean(true),
                Value::String("jsonb".to_string()),
                Value::Int4(1),
                Value::Null,
                Value::String("a".to_string()),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(arr_absent, Value::Json("[1,\"a\"]".to_string()));

        let arr_null = eval_json_std_function(
            "__hdb_json_array",
            &[
                Value::Boolean(false),
                Value::String("jsonb".to_string()),
                Value::Int4(1),
                Value::Null,
                Value::String("a".to_string()),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(arr_null, Value::Json("[1,null,\"a\"]".to_string()));

        let dup_err = eval_json_std_function(
            "__hdb_json_object",
            &[
                Value::Boolean(true),
                Value::Boolean(true),
                Value::String("jsonb".to_string()),
                Value::String("k".to_string()),
                Value::Int4(1),
                Value::String("k".to_string()),
                Value::Int4(2),
            ],
        )
        .unwrap();
        assert!(dup_err.is_err());
    }

    #[test]
    fn test_eval_json_query_value_exists_and_paths() {
        let doc = Value::Json(r#"{"a":[1,2],"items":[{"x":2,"y":"a"},{"x":0,"y":"b"}]}"#.to_string());

        let q_wrap = eval_json_std_function(
            "__hdb_json_query",
            &[
                doc.clone(),
                Value::String("$.a".to_string()),
                Value::String("jsonb".to_string()),
                Value::String("with_unconditional".to_string()),
                Value::String("null".to_string()),
                Value::String("null".to_string()),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(q_wrap, Value::Json("[[1,2]]".to_string()));

        let q_cond = eval_json_std_function(
            "__hdb_json_query",
            &[
                doc.clone(),
                Value::String("$.a".to_string()),
                Value::String("jsonb".to_string()),
                Value::String("with_conditional".to_string()),
                Value::String("null".to_string()),
                Value::String("null".to_string()),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(q_cond, Value::Json("[1,2]".to_string()));

        let v_filter = eval_json_std_function(
            "__hdb_json_value",
            &[
                doc.clone(),
                Value::String("$.items[*] ? (@.x > $min && @.y == \"a\").x".to_string()),
                Value::String("int4".to_string()),
                Value::String("null".to_string()),
                Value::Null,
                Value::String("null".to_string()),
                Value::Null,
                Value::String("min".to_string()),
                Value::Int4(1),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(v_filter, Value::Int4(2));

        let ex_last = eval_json_std_function(
            "__hdb_json_exists",
            &[
                doc,
                Value::String("$.a[last] ? (@ == 2)".to_string()),
                Value::String("false".to_string()),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(ex_last, Value::Boolean(true));
    }

    #[test]
    fn test_json_table_preprocess_schema_and_nested_rows() {
        let sql = "SELECT * FROM JSON_TABLE('[{\"id\":1,\"tags\":[\"a\",\"b\"]},{\"id\":2}]', '$[*]' COLUMNS (rn FOR ORDINALITY, id int4 PATH '$.id', has_tags bool EXISTS PATH '$.tags', missing text DEFAULT 'none' ON EMPTY, NESTED PATH '$.tags[*]' COLUMNS (tag text PATH '$'))) AS jt";
        let pre = preprocess_sql_json_std(sql);
        assert!(pre
            .starts_with("SELECT * FROM __hdb_json_table('[{\"id\":1,\"tags\":[\"a\",\"b\"]},{\"id\":2}]', '$[*]', '"));
        assert!(pre.ends_with(") AS jt"));

        // Parse rewritten SQL with sqlparser to extract args for json_table_schema_from_args
        let dialect = sqlparser::dialect::PostgreSqlDialect {};
        let stmts = sqlparser::parser::Parser::parse_sql(&dialect, &pre).unwrap();
        let sqlparser::ast::Statement::Query(q) = &stmts[0] else {
            panic!("expected query");
        };
        let sqlparser::ast::SetExpr::Select(sel) = q.body.as_ref() else {
            panic!("expected select");
        };
        let sqlparser::ast::TableFactor::Table {
            args: Some(tf_args), ..
        } = &sel.from[0].relation
        else {
            panic!("expected table function");
        };
        let expr_args: Vec<SqlExpr> = tf_args
            .args
            .iter()
            .map(|fa| match fa {
                sqlparser::ast::FunctionArg::Unnamed(sqlparser::ast::FunctionArgExpr::Expr(e)) => e.clone(),
                _ => panic!("expected unnamed expr arg"),
            })
            .collect();

        let schema = json_table_schema_from_args(&expr_args).unwrap();
        let col_names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(col_names, vec!["rn", "id", "has_tags", "missing", "tag"]);

        let spec_str = extract_expr_string(&expr_args[2]).unwrap();
        let (eval_schema, rows) = eval_json_table_rows(&[
            Value::String(r#"[{"id":1,"tags":["a","b"]},{"id":2}]"#.to_string()),
            Value::String("$[*]".to_string()),
            Value::String(spec_str),
        ])
        .unwrap();
        assert_eq!(eval_schema, schema);
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[0].values,
            vec![
                Value::Int4(1),
                Value::Int4(1),
                Value::Boolean(true),
                Value::String("none".to_string()),
                Value::String("a".to_string()),
            ]
        );
        assert_eq!(
            rows[1].values,
            vec![
                Value::Int4(1),
                Value::Int4(1),
                Value::Boolean(true),
                Value::String("none".to_string()),
                Value::String("b".to_string()),
            ]
        );
        assert_eq!(
            rows[2].values,
            vec![
                Value::Int4(2),
                Value::Int4(2),
                Value::Boolean(false),
                Value::String("none".to_string()),
                Value::Null,
            ]
        );
    }

    #[test]
    fn test_infer_and_is_json_std() {
        assert!(is_json_std_function("__hdb_json_object"));
        assert!(!is_json_std_function("json_object"));
        assert_eq!(infer_json_std_return_type("__hdb_json_object"), Some(DataType::Jsonb));
        assert_eq!(infer_json_std_return_type("__hdb_json_array"), Some(DataType::Jsonb));
        assert_eq!(infer_json_std_return_type("__hdb_json_query"), Some(DataType::Jsonb));
        assert_eq!(infer_json_std_return_type("__hdb_json_exists"), Some(DataType::Boolean));
        assert_eq!(infer_json_std_return_type("__hdb_json_scalar"), Some(DataType::Text));
        assert_eq!(infer_json_std_return_type("__hdb_json_serialize"), Some(DataType::Text));
        assert_eq!(infer_json_std_return_type("__hdb_json_value"), Some(DataType::Text));
        assert_eq!(infer_json_std_return_type("other"), None);
    }
}
