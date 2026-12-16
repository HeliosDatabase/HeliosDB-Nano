//! Pure-Rust PostgreSQL lexical token normalizer.
//!
//! Runs after `sqlite_compat::translate` on SQL statements and scalar PL/pgSQL
//! expressions so PostgreSQL spellings that `sqlparser-0.53` rejects or
//! misclassifies are normalized cleanly into canonical SQL AST inputs without
//! changing semantics or allocating on hot OLTP statements that need no rewrite.

use std::borrow::Cow;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokKind {
    Word,
    QuotedIdent,
    StringLit,
    DollarQuote,
    NumLit,
    Param,
    LParen,
    RParen,
    LBracket,
    RBracket,
    Dot,
    DoubleColon,
    Comma,
    Semicolon,
    ColonEq,
    FatArrow,
    Op,
    Other,
}

#[derive(Debug, Clone, Copy)]
struct Tok {
    kind: TokKind,
    start: usize,
    end: usize,
}

impl Tok {
    #[inline]
    fn text(self, sql: &str) -> &str {
        sql.get(self.start..self.end).unwrap_or_default()
    }
}

#[inline]
fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

#[inline]
fn is_ident_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

#[inline]
fn is_pg_op_char(b: u8) -> bool {
    matches!(
        b,
        b'+' | b'-'
            | b'*'
            | b'/'
            | b'<'
            | b'>'
            | b'='
            | b'~'
            | b'!'
            | b'@'
            | b'#'
            | b'%'
            | b'^'
            | b'&'
            | b'|'
            | b'`'
            | b'?'
    )
}

fn scan_single_quoted(bytes: &[u8], start: usize, backslash_escape: bool) -> usize {
    let mut i = start;
    while let Some(&b) = bytes.get(i) {
        if backslash_escape && b == b'\\' {
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == b'\'' {
            if bytes.get(i + 1) == Some(&b'\'') {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    bytes.len()
}

fn scan_double_quoted(bytes: &[u8], start: usize) -> usize {
    let mut i = start;
    while let Some(&b) = bytes.get(i) {
        if b == b'"' {
            if bytes.get(i + 1) == Some(&b'"') {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    bytes.len()
}

fn scan_block_comment(bytes: &[u8], start: usize) -> usize {
    let mut depth = 1usize;
    let mut i = start + 2;
    while i < bytes.len() && depth > 0 {
        if bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'*') {
            depth += 1;
            i += 2;
        } else if bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/') {
            depth -= 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    i
}

fn parse_dollar_tag(bytes: &[u8], start: usize) -> Option<(&[u8], usize)> {
    let mut i = start + 1;
    if bytes.get(i) == Some(&b'$') {
        return bytes.get(start..=i).map(|tag| (tag, i + 1));
    }
    let first = *bytes.get(i)?;
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return None;
    }
    i += 1;
    while let Some(&b) = bytes.get(i) {
        if b == b'$' {
            return bytes.get(start..=i).map(|tag| (tag, i + 1));
        }
        if !(b.is_ascii_alphanumeric() || b == b'_') {
            return None;
        }
        i += 1;
    }
    None
}

fn scan_tokens(sql: &str) -> Vec<Tok> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut toks = Vec::new();
    let mut i = 0usize;

    while let Some(&b) = bytes.get(i) {
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment `--`
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while bytes.get(i).is_some_and(|&c| c != b'\n') {
                i += 1;
            }
            continue;
        }
        // Nested block comment `/* ... */`
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i = scan_block_comment(bytes, i);
            continue;
        }
        // Single-quoted literal `'...'`
        if b == b'\'' {
            let end = scan_single_quoted(bytes, i + 1, false);
            toks.push(Tok {
                kind: TokKind::StringLit,
                start: i,
                end,
            });
            i = end;
            continue;
        }
        // Prefix single-quoted strings: E'...', B'...', X'...', N'...', U&'...'
        if matches!(b, b'E' | b'e' | b'B' | b'b' | b'X' | b'x' | b'N' | b'n') && bytes.get(i + 1) == Some(&b'\'') {
            let end = scan_single_quoted(bytes, i + 2, matches!(b, b'E' | b'e'));
            toks.push(Tok {
                kind: TokKind::StringLit,
                start: i,
                end,
            });
            i = end;
            continue;
        }
        if matches!(b, b'U' | b'u') && bytes.get(i + 1) == Some(&b'&') && bytes.get(i + 2) == Some(&b'\'') {
            let end = scan_single_quoted(bytes, i + 3, false);
            toks.push(Tok {
                kind: TokKind::StringLit,
                start: i,
                end,
            });
            i = end;
            continue;
        }
        // Double-quoted identifier
        if b == b'"' {
            let end = scan_double_quoted(bytes, i + 1);
            toks.push(Tok {
                kind: TokKind::QuotedIdent,
                start: i,
                end,
            });
            i = end;
            continue;
        }
        // Dollar-quoted string or $1 param
        if b == b'$' {
            if let Some((tag, body_start)) = parse_dollar_tag(bytes, i) {
                let mut j = body_start;
                let mut found_end = None;
                while j + tag.len() <= len {
                    if bytes.get(j..j + tag.len()) == Some(tag) {
                        found_end = Some(j + tag.len());
                        break;
                    }
                    j += 1;
                }
                let end = found_end.unwrap_or(len);
                toks.push(Tok {
                    kind: TokKind::DollarQuote,
                    start: i,
                    end,
                });
                i = end;
                continue;
            }
            if bytes.get(i + 1).is_some_and(u8::is_ascii_digit) {
                let mut j = i + 2;
                while bytes.get(j).is_some_and(u8::is_ascii_digit) {
                    j += 1;
                }
                toks.push(Tok {
                    kind: TokKind::Param,
                    start: i,
                    end: j,
                });
                i = j;
                continue;
            }
        }
        // Numbers
        if b.is_ascii_digit() || (b == b'.' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit)) {
            let start = i;
            if b == b'0' && matches!(bytes.get(i + 1), Some(b'x' | b'X' | b'b' | b'B' | b'o' | b'O')) {
                i += 2;
                while bytes.get(i).is_some_and(|&c| c.is_ascii_hexdigit() || c == b'_') {
                    i += 1;
                }
            } else {
                while bytes.get(i).is_some_and(|&c| c.is_ascii_digit() || c == b'_') {
                    i += 1;
                }
                if bytes.get(i) == Some(&b'.') && bytes.get(i + 1) != Some(&b'.') {
                    i += 1;
                    while bytes.get(i).is_some_and(|&c| c.is_ascii_digit() || c == b'_') {
                        i += 1;
                    }
                }
                if matches!(bytes.get(i), Some(b'e' | b'E')) {
                    let mut j = i + 1;
                    if matches!(bytes.get(j), Some(b'+' | b'-')) {
                        j += 1;
                    }
                    if bytes.get(j).is_some_and(u8::is_ascii_digit) {
                        i = j + 1;
                        while bytes.get(i).is_some_and(|&c| c.is_ascii_digit() || c == b'_') {
                            i += 1;
                        }
                    }
                }
            }
            toks.push(Tok {
                kind: TokKind::NumLit,
                start,
                end: i,
            });
            continue;
        }
        // Identifiers / keywords
        if is_ident_start(b) {
            let start = i;
            i += 1;
            while bytes.get(i).copied().is_some_and(is_ident_cont) {
                i += 1;
            }
            toks.push(Tok {
                kind: TokKind::Word,
                start,
                end: i,
            });
            continue;
        }
        // Punctuation & multi-char delimiters
        match b {
            b'(' => {
                toks.push(Tok {
                    kind: TokKind::LParen,
                    start: i,
                    end: i + 1,
                });
                i += 1;
            }
            b')' => {
                toks.push(Tok {
                    kind: TokKind::RParen,
                    start: i,
                    end: i + 1,
                });
                i += 1;
            }
            b'[' => {
                toks.push(Tok {
                    kind: TokKind::LBracket,
                    start: i,
                    end: i + 1,
                });
                i += 1;
            }
            b']' => {
                toks.push(Tok {
                    kind: TokKind::RBracket,
                    start: i,
                    end: i + 1,
                });
                i += 1;
            }
            b'.' => {
                toks.push(Tok {
                    kind: TokKind::Dot,
                    start: i,
                    end: i + 1,
                });
                i += 1;
            }
            b',' => {
                toks.push(Tok {
                    kind: TokKind::Comma,
                    start: i,
                    end: i + 1,
                });
                i += 1;
            }
            b';' => {
                toks.push(Tok {
                    kind: TokKind::Semicolon,
                    start: i,
                    end: i + 1,
                });
                i += 1;
            }
            b':' if bytes.get(i + 1) == Some(&b':') => {
                toks.push(Tok {
                    kind: TokKind::DoubleColon,
                    start: i,
                    end: i + 2,
                });
                i += 2;
            }
            b':' if bytes.get(i + 1) == Some(&b'=') => {
                toks.push(Tok {
                    kind: TokKind::ColonEq,
                    start: i,
                    end: i + 2,
                });
                i += 2;
            }
            b'=' if bytes.get(i + 1) == Some(&b'>') => {
                toks.push(Tok {
                    kind: TokKind::FatArrow,
                    start: i,
                    end: i + 2,
                });
                i += 2;
            }
            _ if is_pg_op_char(b) => {
                let start = i;
                while let Some(&c) = bytes.get(i) {
                    if !is_pg_op_char(c) {
                        break;
                    }
                    if c == b'-' && bytes.get(i + 1) == Some(&b'-') {
                        break;
                    }
                    if c == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        break;
                    }
                    i += 1;
                }
                if i == start {
                    toks.push(Tok {
                        kind: TokKind::Other,
                        start,
                        end: start + 1,
                    });
                    i += 1;
                } else {
                    toks.push(Tok {
                        kind: TokKind::Op,
                        start,
                        end: i,
                    });
                }
            }
            _ => {
                toks.push(Tok {
                    kind: TokKind::Other,
                    start: i,
                    end: i + 1,
                });
                i += 1;
            }
        }
    }
    toks
}

#[inline]
fn is_pg_builtin_single_type_lower(lower: &str) -> bool {
    matches!(
        lower,
        "bool"
            | "boolean"
            | "char"
            | "bpchar"
            | "varchar"
            | "text"
            | "name"
            | "int2"
            | "smallint"
            | "int4"
            | "int"
            | "integer"
            | "int8"
            | "bigint"
            | "float4"
            | "real"
            | "float8"
            | "numeric"
            | "decimal"
            | "money"
            | "date"
            | "time"
            | "timetz"
            | "timestamp"
            | "timestamptz"
            | "uuid"
            | "bytea"
            | "json"
            | "jsonb"
            | "jsonpath"
            | "oid"
            | "regclass"
            | "regtype"
            | "regproc"
            | "regprocedure"
            | "regoper"
            | "regoperator"
            | "regnamespace"
            | "regrole"
            | "regconfig"
            | "regdictionary"
            | "xid"
            | "xid8"
            | "cid"
            | "tid"
            | "inet"
            | "cidr"
            | "macaddr"
            | "macaddr8"
            | "bit"
            | "varbit"
            | "int4range"
            | "int8range"
            | "numrange"
            | "tsrange"
            | "tstzrange"
            | "daterange"
            | "int4multirange"
            | "int8multirange"
            | "nummultirange"
            | "tsmultirange"
            | "tstzmultirange"
            | "datemultirange"
            | "tsvector"
            | "tsquery"
            | "point"
            | "line"
            | "lseg"
            | "box"
            | "path"
            | "polygon"
            | "circle"
            | "xml"
            | "pg_lsn"
    )
}

#[inline]
fn is_non_expr_ending_keyword(upper: &str) -> bool {
    matches!(
        upper,
        "SELECT"
            | "FROM"
            | "WHERE"
            | "AND"
            | "OR"
            | "NOT"
            | "IS"
            | "AS"
            | "ON"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "NATURAL"
            | "USING"
            | "HAVING"
            | "ORDER"
            | "GROUP"
            | "BY"
            | "INTO"
            | "VALUES"
            | "SET"
            | "CASE"
            | "WHEN"
            | "THEN"
            | "ELSE"
            | "IN"
            | "LIKE"
            | "ILIKE"
            | "SIMILAR"
            | "TO"
            | "BETWEEN"
            | "CREATE"
            | "ALTER"
            | "DROP"
            | "TABLE"
            | "COLUMN"
            | "ADD"
            | "CONSTRAINT"
            | "IF"
            | "ELSIF"
            | "ELSEIF"
            | "WHILE"
            | "RETURN"
            | "ASSERT"
            | "EXIT"
            | "CONTINUE"
            | "UNION"
            | "INTERSECT"
            | "EXCEPT"
            | "ALL"
            | "ANY"
            | "SOME"
            | "EXISTS"
            | "NOTNULL"
            | "ISNULL"
            | "DISTINCT"
            | "OVER"
            | "PARTITION"
            | "FILTER"
            | "WITHIN"
            | "RETURNING"
            | "DO"
            | "DECLARE"
            | "BEGIN"
            | "PERFORM"
            | "RAISE"
    )
}

fn prev_disallows_typed_literal(toks: &[Tok], idx: usize, candidate_idx: usize, sql: &str) -> bool {
    let Some(&prev) = idx.checked_sub(1).and_then(|k| toks.get(k)) else {
        return false;
    };
    match prev.kind {
        TokKind::DoubleColon
        | TokKind::Dot
        | TokKind::RParen
        | TokKind::RBracket
        | TokKind::StringLit
        | TokKind::NumLit
        | TokKind::DollarQuote
        | TokKind::Param
        | TokKind::QuotedIdent => true,
        TokKind::Word => {
            let prev_lower = prev.text(sql).to_ascii_lowercase();
            if is_pg_builtin_single_type_lower(&prev_lower) {
                return true;
            }
            let prev_upper = prev_lower.to_ascii_uppercase();
            if matches!(
                prev_upper.as_str(),
                "CREATE"
                    | "ALTER"
                    | "DROP"
                    | "TYPE"
                    | "DOMAIN"
                    | "RETURNS"
                    | "CAST"
                    | "AS"
                    | "IS"
                    | "COLLATE"
                    | "CONSTRAINT"
                    | "OPTION"
                    | "OPTIONS"
                    | "LANGUAGE"
                    | "ENCODING"
                    | "FORMAT"
                    | "DELIMITER"
                    | "QUOTE"
                    | "ESCAPE"
                    | "INTO"
                    | "TABLE"
                    | "FROM"
                    | "OF"
                    | "SYSTEM"
                    | "AT"
                    | "NESTED"
                    | "EXISTS"
                    | "PRECISION"
                    | "VARYING"
                    | "ZONE"
                    | "UTF8"
                    | "WITHOUT"
            ) {
                return true;
            }
            if toks
                .get(candidate_idx)
                .is_some_and(|t| t.kind == TokKind::Word && t.text(sql).eq_ignore_ascii_case("path"))
            {
                return !matches!(
                    prev_upper.as_str(),
                    "SELECT"
                        | "DISTINCT"
                        | "ALL"
                        | "WHERE"
                        | "AND"
                        | "OR"
                        | "NOT"
                        | "WHEN"
                        | "THEN"
                        | "ELSE"
                        | "CASE"
                        | "VALUES"
                        | "DEFAULT"
                        | "LIMIT"
                        | "OFFSET"
                        | "HAVING"
                        | "BY"
                        | "ON"
                        | "BETWEEN"
                        | "SYMMETRIC"
                        | "ASYMMETRIC"
                        | "RETURNING"
                        | "RETURN"
                        | "PASSING"
                        | "PLACING"
                        | "FOR"
                );
            }
            false
        }
        _ => false,
    }
}

/// Attempts to match a PG typed literal `[pg_catalog.]<type>[(mods)][[]] '<str>'` at `toks[idx]`.
/// Returns `Some((end_tok_idx_inclusive, canonical_type_string, literal_token))`.
fn match_typed_literal(toks: &[Tok], mut idx: usize, sql: &str) -> Option<(usize, String, Tok)> {
    let start_idx = idx;
    if toks.get(idx).is_some_and(|t| t.kind == TokKind::Word && t.text(sql).eq_ignore_ascii_case("pg_catalog"))
        && toks.get(idx + 1).is_some_and(|t| t.kind == TokKind::Dot)
    {
        idx += 2;
    }

    if prev_disallows_typed_literal(toks, start_idx, idx, sql) {
        return None;
    }

    let t0 = *toks.get(idx)?;
    let (base_type, after_base) = match t0.kind {
        TokKind::QuotedIdent => {
            if t0.text(sql) == "\"char\"" {
                ("\"char\"".to_string(), idx + 1)
            } else {
                return None;
            }
        }
        TokKind::Word => {
            let w0 = t0.text(sql).to_ascii_lowercase();
            if w0 == "double"
                && toks
                    .get(idx + 1)
                    .is_some_and(|t| t.kind == TokKind::Word && t.text(sql).eq_ignore_ascii_case("precision"))
            {
                ("double precision".to_string(), idx + 2)
            } else if w0 == "character"
                && toks
                    .get(idx + 1)
                    .is_some_and(|t| t.kind == TokKind::Word && t.text(sql).eq_ignore_ascii_case("varying"))
            {
                ("varchar".to_string(), idx + 2)
            } else if w0 == "character" {
                ("char".to_string(), idx + 1)
            } else if w0 == "bit"
                && toks
                    .get(idx + 1)
                    .is_some_and(|t| t.kind == TokKind::Word && t.text(sql).eq_ignore_ascii_case("varying"))
            {
                ("varbit".to_string(), idx + 2)
            } else if (w0 == "timestamp" || w0 == "time")
                && toks.get(idx + 1).is_some_and(|t| {
                    t.kind == TokKind::Word
                        && (t.text(sql).eq_ignore_ascii_case("with") || t.text(sql).eq_ignore_ascii_case("without"))
                })
                && toks
                    .get(idx + 2)
                    .is_some_and(|t| t.kind == TokKind::Word && t.text(sql).eq_ignore_ascii_case("time"))
                && toks
                    .get(idx + 3)
                    .is_some_and(|t| t.kind == TokKind::Word && t.text(sql).eq_ignore_ascii_case("zone"))
            {
                let tz = toks.get(idx + 1)?.text(sql).eq_ignore_ascii_case("with");
                let canon = match (w0.as_str(), tz) {
                    ("timestamp", true) => "timestamptz",
                    ("timestamp", false) => "timestamp",
                    ("time", true) => "timetz",
                    _ => "time",
                };
                (canon.to_string(), idx + 4)
            } else if is_pg_builtin_single_type_lower(&w0) {
                (w0, idx + 1)
            } else {
                return None;
            }
        }
        _ => return None,
    };

    let mut cur = after_base;
    let mut type_str = base_type;

    if let Some(&open_tok) = toks.get(cur).filter(|t| t.kind == TokKind::LParen) {
        let mut j = cur + 1;
        let mut valid = false;
        while let Some(&t) = toks.get(j) {
            match t.kind {
                TokKind::RParen => {
                    if valid {
                        type_str.push_str(sql.get(open_tok.start..t.end).unwrap_or_default());
                        cur = j + 1;
                    }
                    break;
                }
                TokKind::NumLit | TokKind::Comma => {
                    valid = matches!(t.kind, TokKind::NumLit) || valid;
                }
                TokKind::Op if t.text(sql) == "-" => {}
                _ => return None,
            }
            j += 1;
        }
        if cur == after_base {
            return None;
        }
    }

    while toks.get(cur).is_some_and(|t| t.kind == TokKind::LBracket)
        && toks.get(cur + 1).is_some_and(|t| t.kind == TokKind::RBracket)
    {
        type_str.push_str("[]");
        cur += 2;
    }

    let lit = *toks.get(cur)?;
    if lit.kind != TokKind::StringLit {
        return None;
    }
    let lit_bytes = lit.text(sql).as_bytes();
    if !(lit_bytes.first() == Some(&b'\'')
        || (matches!(lit_bytes.first(), Some(b'e' | b'E')) && lit_bytes.get(1) == Some(&b'\'')))
    {
        return None;
    }

    Some((cur, type_str, lit))
}

/// Normalizes PostgreSQL surface constructs (`typed literals`, `pg_catalog.` type/fn prefixes,
/// `OPERATOR(...)`, postfix `ISNULL`/`NOTNULL`) with zero heap allocation when unchanged.
pub fn normalize_pg_tokens(sql: &str) -> Cow<'_, str> {
    if !sql.bytes().any(|b| matches!(b, b'\'' | b'.' | b'(' | b'n' | b'N' | b'l' | b'L')) {
        return Cow::Borrowed(sql);
    }

    let toks = scan_tokens(sql);
    if toks.is_empty() {
        return Cow::Borrowed(sql);
    }

    let mut out: Option<String> = None;
    let mut copied = 0usize;
    let mut i = 0usize;

    while let Some(&tok) = toks.get(i) {
        // 1. `OPERATOR([schema.]<op>)` expression wrapper
        if tok.kind == TokKind::Word
            && tok.text(sql).eq_ignore_ascii_case("OPERATOR")
            && toks.get(i + 1).is_some_and(|t| t.kind == TokKind::LParen)
        {
            let mut j = i + 2;
            if toks.get(j).is_some_and(|t| matches!(t.kind, TokKind::Word | TokKind::QuotedIdent))
                && toks.get(j + 1).is_some_and(|t| t.kind == TokKind::Dot)
            {
                j += 2;
            }
            if let (Some(&op_tok), Some(&close_tok)) = (toks.get(j), toks.get(j + 1)) {
                if op_tok.kind == TokKind::Op && close_tok.kind == TokKind::RParen {
                    let buf = out.get_or_insert_with(|| String::with_capacity(sql.len() + 16));
                    buf.push_str(sql.get(copied..tok.start).unwrap_or_default());
                    if !buf.ends_with(|c: char| c.is_whitespace() || c == '(') {
                        buf.push(' ');
                    }
                    buf.push_str(op_tok.text(sql));
                    if sql
                        .as_bytes()
                        .get(close_tok.end)
                        .is_some_and(|b| !b.is_ascii_whitespace() && *b != b')' && *b != b',' && *b != b';')
                    {
                        buf.push(' ');
                    }
                    copied = close_tok.end;
                    i = j + 2;
                    continue;
                }
            }
        }

        // 2. Typed literals `[pg_catalog.]<pg_type>[(mods)][[]] '<str>'` -> `CAST('<str>' AS <type>)`
        if matches!(tok.kind, TokKind::Word | TokKind::QuotedIdent) {
            if let Some((end_idx, canon_type, lit_tok)) = match_typed_literal(&toks, i, sql) {
                let buf = out.get_or_insert_with(|| String::with_capacity(sql.len() + 32));
                buf.push_str(sql.get(copied..tok.start).unwrap_or_default());
                buf.push_str("CAST(");
                buf.push_str(lit_tok.text(sql));
                buf.push_str(" AS ");
                buf.push_str(&canon_type);
                buf.push(')');
                copied = lit_tok.end;
                i = end_idx + 1;
                continue;
            }
        }

        // 3. `pg_catalog.` prefix stripping on types (`::pg_catalog."char"`), type specs, and `pg_catalog.fn(` calls
        if tok.kind == TokKind::Word
            && tok.text(sql).eq_ignore_ascii_case("pg_catalog")
            && toks.get(i + 1).is_some_and(|t| t.kind == TokKind::Dot)
        {
            let prev_is_target_kw = i
                .checked_sub(1)
                .and_then(|k| toks.get(k))
                .is_some_and(|prev| {
                    prev.kind == TokKind::Word
                        && matches!(
                            prev.text(sql).to_ascii_uppercase().as_str(),
                            "INTO" | "COPY" | "TABLE" | "VIEW" | "INDEX" | "SEQUENCE"
                        )
                });
            if !prev_is_target_kw {
                if let Some(&next_tok) = toks.get(i + 2) {
                    let is_fn_call = matches!(next_tok.kind, TokKind::Word | TokKind::QuotedIdent)
                        && toks.get(i + 3).is_some_and(|t| t.kind == TokKind::LParen);
                    let is_known_type = (next_tok.kind == TokKind::QuotedIdent && next_tok.text(sql) == "\"char\"")
                        || (next_tok.kind == TokKind::Word
                            && is_pg_builtin_single_type_lower(&next_tok.text(sql).to_ascii_lowercase()));
                    if is_fn_call || is_known_type {
                        let buf = out.get_or_insert_with(|| String::with_capacity(sql.len()));
                        buf.push_str(sql.get(copied..tok.start).unwrap_or_default());
                        copied = next_tok.start;
                        i += 2;
                        continue;
                    }
                }
            }
        }

        // 4. Postfix `ISNULL` -> `IS NULL` and `NOTNULL` -> `IS NOT NULL`
        if tok.kind == TokKind::Word
            && (tok.text(sql).eq_ignore_ascii_case("ISNULL") || tok.text(sql).eq_ignore_ascii_case("NOTNULL"))
        {
            if let Some(&prev) = i.checked_sub(1).and_then(|k| toks.get(k)) {
                let prev_ends_expr = match prev.kind {
                    TokKind::QuotedIdent
                    | TokKind::StringLit
                    | TokKind::NumLit
                    | TokKind::Param
                    | TokKind::RParen
                    | TokKind::RBracket => true,
                    TokKind::Word => !is_non_expr_ending_keyword(&prev.text(sql).to_ascii_uppercase()),
                    _ => false,
                };
                let next_disallows = toks.get(i + 1).is_some_and(|n| {
                    matches!(
                        n.kind,
                        TokKind::LParen | TokKind::Dot | TokKind::DoubleColon | TokKind::ColonEq | TokKind::FatArrow
                    )
                });
                if prev_ends_expr && !next_disallows {
                    let replacement = if tok.text(sql).eq_ignore_ascii_case("ISNULL") {
                        "IS NULL"
                    } else {
                        "IS NOT NULL"
                    };
                    let buf = out.get_or_insert_with(|| String::with_capacity(sql.len() + 8));
                    buf.push_str(sql.get(copied..tok.start).unwrap_or_default());
                    buf.push_str(replacement);
                    copied = tok.end;
                    i += 1;
                    continue;
                }
            }
        }

        i += 1;
    }

    match out {
        None => Cow::Borrowed(sql),
        Some(mut buf) => {
            buf.push_str(sql.get(copied..).unwrap_or_default());
            Cow::Owned(buf)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::normalize_pg_tokens;

    #[test]
    fn preserves_json_table_path_clauses_while_rewriting_typed_path_literal() {
        let jt_sql = "SELECT * FROM JSON_TABLE((SELECT '[{\"id\":9}]'::jsonb), '$[*]' COLUMNS (id INT PATH '$.id', v VARCHAR(10) PATH '$.v', NESTED PATH '$.a[*]' COLUMNS (x TEXT PATH '$'))) AS jt";
        let jt_norm = normalize_pg_tokens(jt_sql);
        assert_eq!(jt_norm.as_ref(), jt_sql);

        let custom_col = "SELECT * FROM JSON_TABLE('{}', '$' COLUMNS (c custom_type PATH '$.c'))";
        assert_eq!(normalize_pg_tokens(custom_col).as_ref(), custom_col);

        let typed_lit = "SELECT path '((0,0),(1,1))'";
        assert_eq!(
            normalize_pg_tokens(typed_lit).as_ref(),
            "SELECT CAST('((0,0),(1,1))' AS path)"
        );
    }
}
