//! A small lexical scanner over SQL text.
//!
//! It yields the words, numbers and punctuation of a statement with their
//! byte positions and parenthesis depth, and skips what cannot hold a keyword:
//! string literals (`'…'`, `E'…'`, `$tag$…$tag$`), quoted identifiers and
//! comments. The statements whose grammar the SQL parser does not have
//! (`MERGE … DO NOTHING … RETURNING`, `DECLARE … CURSOR`, `FETCH`, `MOVE`)
//! are split with it, so a keyword inside a literal is never taken for one.
//!
//! The rewrites of a statement's text that run before the parser use it too:
//! [`rewrite_code`] shows them the statement without what its literals and
//! quoted names hold, so that they can only change code.

/// What a token is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokKind {
    /// An unquoted word: a keyword or an identifier.
    Word,
    /// A quoted identifier (`"…"`).
    Quoted,
    /// A string literal of any spelling.
    Str,
    /// A number.
    Number,
    /// One punctuation character (or a multi-character operator's part).
    Punct,
}

/// One token of a statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tok {
    /// What it is.
    pub kind: TokKind,
    /// Byte offset of its first character.
    pub start: usize,
    /// Byte offset one past its last character.
    pub end: usize,
    /// Parenthesis depth at the token (an opening parenthesis has the depth
    /// outside it, a closing one too).
    pub depth: usize,
}

impl Tok {
    /// The token's text.
    pub(crate) fn text<'a>(&self, sql: &'a str) -> &'a str {
        sql.get(self.start..self.end).unwrap_or("")
    }

    /// Is this the unquoted word `word` (ASCII case-insensitive)?
    pub(crate) fn is_word(&self, sql: &str, word: &str) -> bool {
        self.kind == TokKind::Word && self.text(sql).eq_ignore_ascii_case(word)
    }

    /// Is this the punctuation character `c`?
    pub(crate) fn is_punct(&self, sql: &str, c: char) -> bool {
        self.kind == TokKind::Punct && self.text(sql).starts_with(c)
    }
}

fn is_word_start(c: char) -> bool {
    c.is_alphabetic() || c == '_'
}

fn is_word_part(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '$'
}

/// The end of a `$tag$` opener starting at `start` (which holds `$`), if one
/// starts there: the offset one past its closing `$`.
fn dollar_tag_end(sql: &str, start: usize) -> Option<usize> {
    let rest = sql.get(start + 1..)?;
    for (offset, c) in rest.char_indices() {
        if c == '$' {
            return Some(start + 1 + offset + 1);
        }
        if !(c.is_alphanumeric() || c == '_') || (offset == 0 && c.is_ascii_digit()) {
            return None;
        }
    }
    None
}

/// Tokenize `sql`. An unterminated literal or comment runs to the end of the
/// text.
pub fn tokens(sql: &str) -> Vec<Tok> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut chars = sql.char_indices().peekable();
    while let Some((start, c)) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        let next = chars.peek().map(|&(_, n)| n);
        // Comments.
        if c == '-' && next == Some('-') {
            for (_, n) in chars.by_ref() {
                if n == '\n' {
                    break;
                }
            }
            continue;
        }
        if c == '/' && next == Some('*') {
            chars.next();
            let mut nesting = 1usize;
            let mut previous = '\0';
            for (_, n) in chars.by_ref() {
                if previous == '*' && n == '/' {
                    nesting -= 1;
                    if nesting == 0 {
                        break;
                    }
                    previous = '\0';
                    continue;
                }
                if previous == '/' && n == '*' {
                    nesting += 1;
                    previous = '\0';
                    continue;
                }
                previous = n;
            }
            continue;
        }
        // String literals.
        if c == '\'' {
            let end = scan_quoted(sql, &mut chars, '\'', false);
            out.push(Tok {
                kind: TokKind::Str,
                start,
                end,
                depth,
            });
            continue;
        }
        if (c == 'e' || c == 'E') && next == Some('\'') {
            chars.next();
            let end = scan_quoted(sql, &mut chars, '\'', true);
            out.push(Tok {
                kind: TokKind::Str,
                start,
                end,
                depth,
            });
            continue;
        }
        if c == '"' {
            let end = scan_quoted(sql, &mut chars, '"', false);
            out.push(Tok {
                kind: TokKind::Quoted,
                start,
                end,
                depth,
            });
            continue;
        }
        if c == '$' {
            if let Some(tag_end) = dollar_tag_end(sql, start) {
                let tag = sql.get(start..tag_end).unwrap_or("$$");
                let end = match sql.get(tag_end..).and_then(|rest| rest.find(tag)) {
                    Some(offset) => tag_end + offset + tag.len(),
                    None => sql.len(),
                };
                while chars.peek().is_some_and(|&(i, _)| i < end) {
                    chars.next();
                }
                out.push(Tok {
                    kind: TokKind::Str,
                    start,
                    end,
                    depth,
                });
                continue;
            }
        }
        if is_word_start(c) {
            let mut end = start + c.len_utf8();
            while let Some(&(i, n)) = chars.peek() {
                if is_word_part(n) {
                    end = i + n.len_utf8();
                    chars.next();
                } else {
                    break;
                }
            }
            out.push(Tok {
                kind: TokKind::Word,
                start,
                end,
                depth,
            });
            continue;
        }
        if c.is_ascii_digit() {
            let mut end = start + 1;
            while let Some(&(i, n)) = chars.peek() {
                if n.is_ascii_alphanumeric() || n == '.' {
                    // `1..10` is a range, not a number with two dots.
                    if n == '.' && sql.get(i + 1..i + 2) == Some(".") {
                        break;
                    }
                    end = i + 1;
                    chars.next();
                } else {
                    break;
                }
            }
            out.push(Tok {
                kind: TokKind::Number,
                start,
                end,
                depth,
            });
            continue;
        }
        if c == ')' || c == ']' {
            depth = depth.saturating_sub(1);
        }
        out.push(Tok {
            kind: TokKind::Punct,
            start,
            end: start + c.len_utf8(),
            depth,
        });
        if c == '(' || c == '[' {
            depth += 1;
        }
    }
    out
}

/// Consume a quoted run whose opening quote was already taken; returns the
/// offset one past its closing quote. A doubled quote is an escaped quote;
/// with `backslash`, so is a backslash-escaped one.
fn scan_quoted(
    sql: &str,
    chars: &mut std::iter::Peekable<std::str::CharIndices<'_>>,
    quote: char,
    backslash: bool,
) -> usize {
    while let Some((i, n)) = chars.next() {
        if backslash && n == '\\' {
            chars.next();
            continue;
        }
        if n == quote {
            if chars.peek().is_some_and(|&(_, m)| m == quote) {
                chars.next();
                continue;
            }
            return i + n.len_utf8();
        }
    }
    sql.len()
}

/// The value of an identifier token: a quoted one loses its quotes and keeps
/// its case, an unquoted one is lower-cased.
pub fn ident_value(tok: &Tok, sql: &str) -> String {
    let text = tok.text(sql);
    match tok.kind {
        TokKind::Quoted => text
            .strip_prefix('"')
            .and_then(|t| t.strip_suffix('"'))
            .unwrap_or(text)
            .replace("\"\"", "\""),
        _ => text.to_lowercase(),
    }
}

/// `sql` without leading whitespace and comments and without a trailing `;`.
pub fn statement_text(sql: &str) -> &str {
    let toks = tokens(sql);
    let Some(first) = toks.first() else {
        return "";
    };
    let mut end = sql.len();
    if let Some(last) = toks.last() {
        end = last.end;
        if last.is_punct(sql, ';') {
            end = last.start;
        }
    }
    sql.get(first.start..end).unwrap_or("").trim_end()
}

/// Stands on both sides of the number of a content in a [`Lifted`] text.
const MARK: char = '\u{1}';

/// A statement whose literals and quoted names have a number in the place of
/// what they hold: `SELECT 'a b', "c"` is `SELECT '␁0␁', "␁1␁"`. The quotes
/// stay, so a text rewrite still sees a literal and a name where they stand.
struct Lifted<'a> {
    source: &'a str,
    /// `None` when `source` holds nothing to take out.
    text: Option<String>,
    contents: Vec<&'a str>,
}

impl<'a> Lifted<'a> {
    fn new(source: &'a str) -> Self {
        let mut contents: Vec<&'a str> = Vec::new();
        let mut text = String::new();
        // A mark in the code of a statement is a syntax error, reported by the parser.
        if !source.contains(MARK) && source.contains(['\'', '"', '$']) {
            let mut copied = 0usize;
            for tok in tokens(source) {
                let Some((from, to)) = content_range(&tok, source) else {
                    continue;
                };
                let (Some(before), Some(content)) = (source.get(copied..from), source.get(from..to)) else {
                    continue;
                };
                if content.is_empty() {
                    continue;
                }
                text.push_str(before);
                text.push(MARK);
                text.push_str(&contents.len().to_string());
                text.push(MARK);
                contents.push(content);
                copied = to;
            }
            text.push_str(source.get(copied..).unwrap_or(""));
        }
        Self {
            source,
            text: (!contents.is_empty()).then_some(text),
            contents,
        }
    }

    fn text(&self) -> &str {
        self.text.as_deref().unwrap_or(self.source)
    }

    /// `rewritten`, a text made from [`Self::text`], with the contents back in
    /// their places.
    fn restore(&self, rewritten: String) -> String {
        if self.contents.is_empty() {
            return rewritten;
        }
        let mut out = String::with_capacity(self.source.len() + 32);
        let mut rest = rewritten.as_str();
        while let Some((before, marked)) = rest.split_once(MARK) {
            out.push_str(before);
            let Some((number, after)) = marked.split_once(MARK) else {
                rest = marked;
                break;
            };
            if let Some(content) = number.parse::<usize>().ok().and_then(|n| self.contents.get(n)) {
                out.push_str(content);
            }
            rest = after;
        }
        out.push_str(rest);
        out
    }
}

/// The bytes between the quotes of a literal or a quoted name.
fn content_range(tok: &Tok, sql: &str) -> Option<(usize, usize)> {
    if !matches!(tok.kind, TokKind::Str | TokKind::Quoted) {
        return None;
    }
    let text = tok.text(sql);
    let (open, close) = match text.chars().next()? {
        '$' => {
            let tag = dollar_tag_end(text, 0)?;
            (tag, tag)
        }
        '\'' | '"' => (1, 1),
        // `E'…'`
        _ => (2, 1),
    };
    Some((tok.start + open, tok.end.checked_sub(close)?))
}

/// Run a rewrite of a statement's text on its code only: `rewrite` sees every
/// literal (`'…'`, `E'…'`, `$tag$…$tag$`) and every quoted name with a short
/// mark in the place of what it holds, and what they hold is put back after.
pub fn rewrite_code(sql: &str, rewrite: impl FnOnce(&str) -> String) -> String {
    let lifted = Lifted::new(sql);
    let rewritten = rewrite(lifted.text());
    lifted.restore(rewritten)
}

/// [`rewrite_code`] for a rewrite that may decline.
pub fn rewrite_code_if(sql: &str, rewrite: impl FnOnce(&str) -> Option<String>) -> Option<String> {
    let lifted = Lifted::new(sql);
    rewrite(lifted.text()).map(|rewritten| lifted.restore(rewritten))
}

/// `SELECT FROM t`, PostgreSQL's query without columns, as `SELECT 1 FROM t`,
/// which the parser reads. Only code is changed, never a literal, a quoted
/// name or a comment that holds these words.
pub fn fill_empty_projection(sql: &str) -> std::borrow::Cow<'_, str> {
    // `SELECT` before `FROM` or a comment, by its bytes: most statements stop here.
    let bytes = sql.as_bytes();
    let candidate = bytes.windows(6).enumerate().any(|(at, word)| {
        word.eq_ignore_ascii_case(b"SELECT")
            && bytes.get(at + 6..).is_some_and(|rest| {
                let rest = rest.trim_ascii_start();
                rest.get(..4).is_some_and(|w| w.eq_ignore_ascii_case(b"FROM"))
                    || rest.starts_with(b"--")
                    || rest.starts_with(b"/*")
            })
    });
    if !candidate {
        return std::borrow::Cow::Borrowed(sql);
    }
    let toks = tokens(sql);
    let mut out = String::with_capacity(sql.len() + 16);
    let mut copied = 0usize;
    for (at, (select, from)) in toks.iter().zip(toks.iter().skip(1)).enumerate() {
        if select.is_word(sql, "SELECT") && from.is_word(sql, "FROM") && !is_label(&toks, at, sql) {
            out.push_str(sql.get(copied..select.end).unwrap_or(""));
            out.push_str(" 1");
            copied = select.end;
        }
    }
    if copied == 0 {
        return std::borrow::Cow::Borrowed(sql);
    }
    out.push_str(sql.get(copied..).unwrap_or(""));
    std::borrow::Cow::Owned(out)
}

/// Is the word at `at` a name although it is spelled like a keyword: a column
/// after a dot (`t.select`), or a label (`SELECT a AS select FROM t`)? The
/// `SELECT` of `CREATE VIEW v AS SELECT …` is none: its query starts there.
fn is_label(toks: &[Tok], at: usize, sql: &str) -> bool {
    let Some((previous, before)) = toks.get(..at).and_then(<[Tok]>::split_last) else {
        return false;
    };
    if previous.is_punct(sql, '.') {
        return true;
    }
    previous.is_word(sql, "AS")
        && before
            .iter()
            .rev()
            .take_while(|tok| !tok.is_punct(sql, ';'))
            .any(|tok| tok.depth == previous.depth && tok.is_word(sql, "SELECT"))
}

/// Byte offset of a top-level `RETURNING` clause in `sql`, if one exists.
///
/// Checks both the preceding token (which must be able to end a DML clause or
/// expression) and the following token (which must be able to start a
/// `RETURNING` expression) at parenthesis depth `0`, stopping at a depth-0 `;`.
/// This distinguishes a real `RETURNING` clause from columns, tables, or aliases
/// named `returning` (e.g. `UPDATE t SET returning = 88`, `ORDER BY returning`,
/// `WHERE returning = 1`, `INSERT INTO t SELECT returning FROM u`,
/// `DELETE FROM t returning`) as well as `RETURNING` inside strings or comments.
pub fn top_level_returning_start(sql: &str) -> Option<usize> {
    if !sql.as_bytes().windows(9).any(|w| w.eq_ignore_ascii_case(b"returning")) {
        return None;
    }
    let toks = tokens(sql);
    for (at, tok) in toks.iter().enumerate() {
        if tok.depth != 0 {
            continue;
        }
        if tok.is_punct(sql, ';') {
            return None;
        }
        if tok.is_word(sql, "RETURNING")
            && prev_allows_returning(&toks, at, sql)
            && next_starts_returning_expr(&toks, at, sql)
        {
            if is_table_alias_before_returning(&toks, at, sql) {
                if let Some(actual_returning) = toks.get(at + 1) {
                    return Some(actual_returning.start);
                }
            }
            return Some(tok.start);
        }
    }
    None
}

fn is_table_alias_before_returning(toks: &[Tok], at: usize, sql: &str) -> bool {
    let Some(next) = toks.get(at + 1) else {
        return false;
    };
    if !next.is_word(sql, "RETURNING") {
        return false;
    }
    if !ends_table_ref_without_alias(toks, at, sql) {
        return false;
    }
    if !next_starts_returning_expr(toks, at + 1, sql) {
        return false;
    }
    // Preserve `DELETE FROM t RETURNING returning + 1`, `returning - 1`, and
    // `returning(1)`, which are lexically identical at depth 0 to a bare alias
    // `returning` followed by `RETURNING +1` / `-1` / `(1)`.
    !toks
        .get(at + 2)
        .is_some_and(|t| t.is_punct(sql, '+') || t.is_punct(sql, '-') || t.is_punct(sql, '('))
}

fn ends_table_ref_without_alias(toks: &[Tok], at: usize, sql: &str) -> bool {
    let Some(mut idx) = at.checked_sub(1) else {
        return false;
    };
    let Some(last) = toks.get(idx) else {
        return false;
    };
    if last.depth != 0 {
        return false;
    }
    let mut from_paren = false;
    match last.kind {
        TokKind::Word | TokKind::Quoted => {
            while idx >= 2
                && toks.get(idx - 1).is_some_and(|t| t.is_punct(sql, '.'))
                && toks
                    .get(idx - 2)
                    .is_some_and(|t| matches!(t.kind, TokKind::Word | TokKind::Quoted))
            {
                idx -= 2;
            }
            if idx >= 1 && toks.get(idx - 1).is_some_and(|t| t.is_word(sql, "ONLY")) {
                idx -= 1;
            }
        }
        TokKind::Punct if last.is_punct(sql, ')') => {
            let target_depth = last.depth;
            let Some(open_idx) = (0..idx).rev().find(|&k| {
                toks.get(k)
                    .is_some_and(|t| t.depth == target_depth && t.is_punct(sql, '('))
            }) else {
                return false;
            };
            idx = open_idx;
            from_paren = true;
            if idx >= 1
                && toks.get(idx - 1).is_some_and(|t| {
                    matches!(t.kind, TokKind::Word | TokKind::Quoted)
                        && !t.is_word(sql, "LATERAL")
                        && !t.is_word(sql, "VALUES")
                        && !t.is_word(sql, "IN")
                        && !t.is_word(sql, "EXISTS")
                        && !t.is_word(sql, "USING")
                        && !t.is_word(sql, "ON")
                        && !t.is_word(sql, "WHERE")
                        && !t.is_word(sql, "AND")
                        && !t.is_word(sql, "OR")
                        && !t.is_word(sql, "NOT")
                        && !t.is_word(sql, "WHEN")
                        && !t.is_word(sql, "CASE")
                        && !t.is_word(sql, "SELECT")
                        && !t.is_word(sql, "FROM")
                        && !t.is_word(sql, "HAVING")
                        && !t.is_word(sql, "FILTER")
                        && !t.is_word(sql, "OVER")
                })
            {
                idx -= 1;
                while idx >= 2
                    && toks.get(idx - 1).is_some_and(|t| t.is_punct(sql, '.'))
                    && toks
                        .get(idx - 2)
                        .is_some_and(|t| matches!(t.kind, TokKind::Word | TokKind::Quoted))
                {
                    idx -= 2;
                }
            }
            if idx >= 1 && toks.get(idx - 1).is_some_and(|t| t.is_word(sql, "LATERAL")) {
                idx -= 1;
            }
        }
        _ => return false,
    }
    let Some(before_ref) = idx.checked_sub(1).and_then(|k| toks.get(k)) else {
        return false;
    };
    if before_ref.is_word(sql, "JOIN") {
        return true;
    }
    if before_ref.is_word(sql, "FROM") {
        return !idx
            .checked_sub(2)
            .and_then(|k| toks.get(k))
            .is_some_and(|t| t.is_word(sql, "DISTINCT"));
    }
    if before_ref.is_word(sql, "USING") {
        // Distinguish `DELETE FROM t USING u` from `JOIN u USING (col)`.
        if from_paren {
            return toks
                .iter()
                .skip(idx + 1)
                .take_while(|t| t.start < last.start)
                .any(|t| t.is_word(sql, "SELECT") || t.is_word(sql, "VALUES") || t.is_word(sql, "TABLE"));
        }
        return true;
    }
    if before_ref.is_punct(sql, ',') {
        let mut scan = idx - 1;
        while let Some(prev_idx) = scan.checked_sub(1) {
            scan = prev_idx;
            let Some(t) = toks.get(scan) else {
                break;
            };
            if t.depth != 0 {
                continue;
            }
            if t.is_punct(sql, ';') {
                return false;
            }
            if t.is_word(sql, "FROM") {
                return !scan
                    .checked_sub(1)
                    .and_then(|k| toks.get(k))
                    .is_some_and(|w| w.is_word(sql, "DISTINCT"));
            }
            if t.is_word(sql, "USING") {
                return true;
            }
            if t.kind == TokKind::Word
                && [
                    "SELECT",
                    "SET",
                    "VALUES",
                    "WHERE",
                    "GROUP",
                    "HAVING",
                    "WINDOW",
                    "QUALIFY",
                    "ORDER",
                    "LIMIT",
                    "OFFSET",
                    "FETCH",
                    "FOR",
                    "UNION",
                    "INTERSECT",
                    "EXCEPT",
                    "INTO",
                    "UPDATE",
                    "DELETE",
                    "INSERT",
                    "REPLACE",
                    "RETURNING",
                ]
                .iter()
                .any(|kw| t.is_word(sql, kw))
            {
                return false;
            }
        }
    }
    false
}

fn is_distinct_on_or_operator_rparen(toks: &[Tok], rparen_idx: usize, sql: &str) -> bool {
    let Some(target_depth) = toks.get(rparen_idx).map(|t| t.depth) else {
        return false;
    };
    let Some(open_idx) = (0..rparen_idx).rev().find(|&k| {
        toks.get(k)
            .is_some_and(|t| t.depth == target_depth && t.is_punct(sql, '('))
    }) else {
        return false;
    };
    let prev1 = open_idx.checked_sub(1).and_then(|k| toks.get(k));
    let prev2 = open_idx.checked_sub(2).and_then(|k| toks.get(k));
    prev1.is_some_and(|w| w.is_word(sql, "OPERATOR"))
        || (prev1.is_some_and(|w| w.is_word(sql, "ON")) && prev2.is_some_and(|w| w.is_word(sql, "DISTINCT")))
}

fn prev_allows_returning(toks: &[Tok], at: usize, sql: &str) -> bool {
    const BEFORE_NON_RETURNING_WORD: &[&str] = &[
        "INSERT",
        "INTO",
        "REPLACE",
        "UPDATE",
        "DELETE",
        "ONLY",
        "FROM",
        "USING",
        "JOIN",
        "INNER",
        "LEFT",
        "RIGHT",
        "FULL",
        "CROSS",
        "NATURAL",
        "OUTER",
        "LATERAL",
        "ON",
        "SET",
        "SELECT",
        "DISTINCT",
        "WHERE",
        "HAVING",
        "GROUP",
        "ORDER",
        "BY",
        "LIMIT",
        "OFFSET",
        "FETCH",
        "CONFLICT",
        "DO",
        "AS",
        "AND",
        "OR",
        "NOT",
        "IS",
        "IN",
        "ANY",
        "SOME",
        "LIKE",
        "ILIKE",
        "SIMILAR",
        "GLOB",
        "MATCH",
        "REGEXP",
        "RLIKE",
        "XOR",
        "TO",
        "BETWEEN",
        "SYMMETRIC",
        "ASYMMETRIC",
        "ESCAPE",
        "CASE",
        "WHEN",
        "THEN",
        "ELSE",
        "OVER",
        "PARTITION",
        "FILTER",
        "CAST",
        "COLLATE",
        "EXISTS",
        "UNION",
        "INTERSECT",
        "EXCEPT",
    ];
    // SQL clauses/operators where an immediately following `?` is a positional
    // placeholder (`LIMIT ? RETURNING ...`, `WHERE x LIKE ? RETURNING ...`), as
    // opposed to an infix JSONB `?` operator after an operand (`payload ? returning`).
    const BEFORE_QMARK_PLACEHOLDER_WORD: &[&str] = &[
        "LIMIT", "OFFSET", "BY", "WHERE", "HAVING", "ON", "FROM", "AND", "OR", "NOT", "IS", "IN", "LIKE", "ILIKE",
        "SIMILAR", "GLOB", "MATCH", "REGEXP", "RLIKE", "XOR", "TO", "BETWEEN", "ESCAPE", "CASE", "WHEN", "THEN",
        "ELSE", "SET", "VALUES", "SELECT", "DISTINCT", "ANY", "SOME",
    ];
    let Some(prev) = at.checked_sub(1).and_then(|p| toks.get(p)) else {
        return false;
    };
    let before_prev = at.checked_sub(2).and_then(|k| toks.get(k));
    match prev.kind {
        TokKind::Quoted | TokKind::Str | TokKind::Number => true,
        TokKind::Punct => match prev.text(sql).as_bytes().first().copied() {
            Some(b')') => !is_distinct_on_or_operator_rparen(toks, at - 1, sql),
            Some(b']') => true,
            Some(b'?') => {
                let Some(bp) = before_prev else {
                    return false;
                };
                match bp.kind {
                    TokKind::Quoted | TokKind::Str | TokKind::Number => false,
                    TokKind::Punct => {
                        !(matches!(bp.text(sql).as_bytes().first().copied(), Some(b')' | b']'))
                            || (bp.is_punct(sql, '@') && bp.end == prev.start))
                    }
                    TokKind::Word => {
                        if bp.is_word(sql, "ZONE") {
                            at >= 4
                                && toks.get(at - 4).is_some_and(|w| w.is_word(sql, "AT"))
                                && toks.get(at - 3).is_some_and(|w| w.is_word(sql, "TIME"))
                        } else {
                            BEFORE_QMARK_PLACEHOLDER_WORD.iter().any(|w| bp.is_word(sql, w))
                        }
                    }
                }
            }
            _ => false,
        },
        TokKind::Word => {
            if prev.is_word(sql, "ALL") {
                return before_prev.is_some_and(|bp| bp.is_word(sql, "LIMIT"));
            }
            if prev.is_word(sql, "ONLY") {
                return before_prev.is_some_and(|bp| bp.is_word(sql, "ROW") || bp.is_word(sql, "ROWS"));
            }
            if prev.is_word(sql, "UPDATE") {
                return before_prev.is_some_and(|bp| {
                    bp.is_word(sql, "FOR")
                        || (bp.is_word(sql, "KEY")
                            && at >= 3
                            && (toks.get(at - 3).is_some_and(|w| w.is_word(sql, "FOR"))
                                || (at >= 4
                                    && toks.get(at - 4).is_some_and(|w| w.is_word(sql, "FOR"))
                                    && toks.get(at - 3).is_some_and(|w| w.is_word(sql, "NO")))))
                });
            }
            if prev.is_word(sql, "ZONE")
                && at >= 3
                && toks.get(at - 3).is_some_and(|w| w.is_word(sql, "AT"))
                && toks.get(at - 2).is_some_and(|w| w.is_word(sql, "TIME"))
            {
                return false;
            }
            !BEFORE_NON_RETURNING_WORD.iter().any(|w| prev.is_word(sql, w))
        }
    }
}

fn next_starts_returning_expr(toks: &[Tok], at: usize, sql: &str) -> bool {
    const AFTER_IDENT_NOT_RETURNING_WORD: &[&str] = &[
        "SET",
        "WHERE",
        "FROM",
        "INTO",
        "VALUES",
        "ORDER",
        "GROUP",
        "HAVING",
        "WINDOW",
        "LIMIT",
        "OFFSET",
        "FETCH",
        "FOR",
        "WITH",
        "END",
        "LATERAL",
        "USING",
        "JOIN",
        "INNER",
        "LEFT",
        "RIGHT",
        "FULL",
        "CROSS",
        "NATURAL",
        "OUTER",
        "ON",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "CONFLICT",
        "DO",
        "ASC",
        "DESC",
        "NULLS",
        "AND",
        "OR",
        "IS",
        "IN",
        "LIKE",
        "ILIKE",
        "SIMILAR",
        "BETWEEN",
        "AS",
    ];
    let Some(next) = toks.get(at + 1) else {
        return false;
    };
    let next_byte = next.text(sql).as_bytes().first().copied();
    let adjacent_byte = sql.as_bytes().get(next.end).copied();
    let after_next = toks.get(at + 2);
    match next.kind {
        TokKind::Quoted | TokKind::Str | TokKind::Number => true,
        TokKind::Punct => match next_byte {
            Some(b'*') => after_next.is_none_or(|a| {
                a.is_punct(sql, ',')
                    || a.is_punct(sql, ';')
                    || a.is_punct(sql, ')')
                    || a.is_word(sql, "LIMIT")
                    || (a.is_word(sql, "ORDER") && toks.get(at + 3).is_some_and(|w| w.is_word(sql, "BY")))
            }),
            Some(b'(' | b'+' | b'$' | b'?') => true,
            Some(b'~') => !matches!(adjacent_byte, Some(b'*' | b'=')),
            Some(b'-') => adjacent_byte != Some(b'>'),
            Some(b'@') => !matches!(adjacent_byte, Some(b'>' | b'?' | b'@')),
            Some(b'|') => {
                adjacent_byte == Some(b'/')
                    || sql
                        .as_bytes()
                        .get(next.end..)
                        .is_some_and(|rest| rest.starts_with(b"|/"))
            }
            Some(b':') => !matches!(adjacent_byte, Some(b':' | b'=')),
            Some(b'.') => adjacent_byte.is_some_and(|b| b.is_ascii_digit()),
            _ => false,
        },
        TokKind::Word => {
            let is_safe_kw_col_continuation = |a: &Tok| -> bool {
                let after_op = toks.get(at + 3);
                let after_adj = sql.as_bytes().get(a.end).copied();
                a.is_word(sql, "AS")
                    || a.is_word(sql, "LIMIT")
                    || (a.is_word(sql, "ORDER") && after_op.is_some_and(|w| w.is_word(sql, "BY")))
                    || a.is_word(sql, "OFFSET")
                    || a.is_word(sql, "FETCH")
                    || a.is_word(sql, "FOR")
                    || a.is_word(sql, "UNION")
                    || a.is_word(sql, "INTERSECT")
                    || a.is_word(sql, "EXCEPT")
                    || a.is_word(sql, "IS")
                    || a.is_word(sql, "ISNULL")
                    || a.is_word(sql, "NOTNULL")
                    || a.is_word(sql, "AND")
                    || a.is_word(sql, "OR")
                    || a.is_word(sql, "XOR")
                    || a.is_word(sql, "IN")
                    || a.is_word(sql, "BETWEEN")
                    || a.is_word(sql, "LIKE")
                    || a.is_word(sql, "ILIKE")
                    || a.is_word(sql, "SIMILAR")
                    || a.is_word(sql, "GLOB")
                    || a.is_word(sql, "MATCH")
                    || a.is_word(sql, "REGEXP")
                    || a.is_word(sql, "RLIKE")
                    || a.is_word(sql, "COLLATE")
                    || a.is_word(sql, "OVERLAPS")
                    || (a.is_word(sql, "SOUNDS") && after_op.is_some_and(|w| w.is_word(sql, "LIKE")))
                    || (a.is_word(sql, "MEMBER") && after_op.is_some_and(|w| w.is_word(sql, "OF")))
                    || (a.is_word(sql, "AT")
                        && after_op.is_some_and(|w| w.is_word(sql, "TIME"))
                        && toks.get(at + 4).is_some_and(|w| w.is_word(sql, "ZONE")))
                    || (a.is_word(sql, "OPERATOR") && after_op.is_some_and(|w| w.is_punct(sql, '(')))
                    || (a.is_word(sql, "NOT")
                        && after_op.is_some_and(|op| {
                            op.is_word(sql, "IN")
                                || op.is_word(sql, "BETWEEN")
                                || op.is_word(sql, "LIKE")
                                || op.is_word(sql, "ILIKE")
                                || op.is_word(sql, "SIMILAR")
                                || op.is_word(sql, "GLOB")
                                || op.is_word(sql, "MATCH")
                                || op.is_word(sql, "REGEXP")
                                || op.is_word(sql, "RLIKE")
                                || op.is_word(sql, "MEMBER")
                                || op.is_word(sql, "SOUNDS")
                        }))
                    || (a.kind == TokKind::Punct
                        && match a.text(sql).as_bytes().first().copied() {
                            Some(
                                b',' | b';' | b')' | b'+' | b'-' | b'*' | b'/' | b'%' | b':' | b'|' | b'[' | b'='
                                | b'<' | b'>' | b'!' | b'&' | b'^' | b'~' | b'#',
                            ) => true,
                            Some(b'.') => !after_adj.is_some_and(|b| b.is_ascii_digit()),
                            Some(b'@') => matches!(after_adj, Some(b'>' | b'?' | b'@')),
                            Some(b'?') => {
                                matches!(after_adj, Some(b'|' | b'&'))
                                    || after_op.is_some_and(|rhs| {
                                        matches!(rhs.kind, TokKind::Str | TokKind::Quoted)
                                            || rhs.is_punct(sql, '$')
                                            || rhs.is_punct(sql, '(')
                                            || (rhs.kind == TokKind::Word
                                                && !rhs.is_word(sql, "NOT")
                                                && !AFTER_IDENT_NOT_RETURNING_WORD.iter().any(|w| rhs.is_word(sql, w)))
                                    })
                            }
                            _ => false,
                        })
            };
            if next.is_word(sql, "LEFT") || next.is_word(sql, "RIGHT") {
                return after_next.is_none_or(|a| a.is_punct(sql, '(') || is_safe_kw_col_continuation(a));
            }
            if next.is_word(sql, "QUALIFY") || next.is_word(sql, "PREWHERE") {
                return after_next.is_none_or(is_safe_kw_col_continuation);
            }
            if (next.is_word(sql, "START") && after_next.is_some_and(|a| a.is_word(sql, "WITH")))
                || (next.is_word(sql, "CONNECT") && after_next.is_some_and(|a| a.is_word(sql, "BY")))
                || ((next.is_word(sql, "CLUSTER") || next.is_word(sql, "DISTRIBUTE") || next.is_word(sql, "SORT"))
                    && after_next.is_some_and(|a| a.is_word(sql, "BY")))
                || ((next.is_word(sql, "ANTI") || next.is_word(sql, "SEMI") || next.is_word(sql, "ASOF"))
                    && after_next.is_some_and(|a| a.is_word(sql, "JOIN")))
                || ((next.is_word(sql, "PIVOT")
                    || next.is_word(sql, "UNPIVOT")
                    || next.is_word(sql, "MATCH_RECOGNIZE"))
                    && after_next.is_some_and(|a| a.is_punct(sql, '(')))
                || (next.is_word(sql, "AT")
                    && toks.get(at + 2).is_some_and(|w| w.is_word(sql, "TIME"))
                    && toks.get(at + 3).is_some_and(|w| w.is_word(sql, "ZONE")))
                || (next.is_word(sql, "SETTINGS")
                    && after_next.is_some_and(|a| a.kind == TokKind::Word)
                    && toks.get(at + 3).is_some_and(|w| w.is_punct(sql, '=')))
            {
                return false;
            }
            !AFTER_IDENT_NOT_RETURNING_WORD.iter().any(|w| next.is_word(sql, w))
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn words(sql: &str) -> Vec<String> {
        tokens(sql)
            .iter()
            .filter(|t| t.kind == TokKind::Word)
            .map(|t| t.text(sql).to_uppercase())
            .collect()
    }

    #[test]
    fn literals_and_comments_hold_no_words() {
        let sql = "SELECT 'THEN x', \"Then\", $q$ RETURNING $q$ -- when\n /* do /* nothing */ */ FROM t";
        assert_eq!(words(sql), vec!["SELECT", "FROM", "T"]);
    }

    #[test]
    fn depth_follows_parentheses() {
        let sql = "a (b (c) d) e";
        let depths: Vec<usize> = tokens(sql)
            .iter()
            .filter(|t| t.kind == TokKind::Word)
            .map(|t| t.depth)
            .collect();
        assert_eq!(depths, vec![0, 1, 2, 1, 0]);
    }

    #[test]
    fn a_positional_parameter_is_not_a_dollar_quote() {
        let sql = "x = $1 AND y = $2";
        assert_eq!(words(sql), vec!["X", "AND", "Y"]);
    }

    #[test]
    fn statement_text_drops_the_semicolon_and_leading_comment() {
        assert_eq!(statement_text("  -- c\n MERGE INTO t ; "), "MERGE INTO t");
    }

    #[test]
    fn a_rewrite_sees_code_only() {
        let sql = "SELECT 'x é', E'x\\'x', $q$ x $q$, \"x\", x, '' FROM t -- x";
        let mut seen = String::new();
        let out = rewrite_code(sql, |code| {
            seen.push_str(code);
            code.replace('x', "longer")
        });
        assert_eq!(
            out,
            "SELECT 'x é', E'x\\'x', $q$ x $q$, \"x\", longer, '' FROM t -- longer"
        );
        assert!(!seen.contains('é'));
        // What the rewrite drops stays dropped, and what it repeats is repeated.
        let first = rewrite_code("a 'one' b 'two'", |code| code.split(" b").next().unwrap().to_string());
        assert_eq!(first, "a 'one'");
        assert_eq!(
            rewrite_code("a 'one'", |code| format!("{code} {code}")),
            "a 'one' a 'one'"
        );
        assert_eq!(rewrite_code_if("a 'one'", |_| None), None);
        // Unterminated text goes through unchanged.
        for sql in ["a 'one", "a $x$ é", "a \"é", "a E'é", "a '"] {
            assert_eq!(rewrite_code(sql, str::to_string), sql);
        }
    }

    #[test]
    fn an_empty_projection_is_filled_in_code_only() {
        for (sql, want) in [
            ("SELECT FROM t", "SELECT 1 FROM t"),
            (
                "select 1 where exists (select\n from t)",
                "select 1 where exists (select 1\n from t)",
            ),
            ("SELECT /* c */ FROM t", "SELECT 1 /* c */ FROM t"),
            (
                "SELECT 'select from x', $$select from y$$",
                "SELECT 'select from x', $$select from y$$",
            ),
            (
                "SELECT E'\\'select from x' -- select from y",
                "SELECT E'\\'select from x' -- select from y",
            ),
            ("SELECT \"select from x\" FROM t", "SELECT \"select from x\" FROM t"),
            ("SELECT a FROM t", "SELECT a FROM t"),
            ("SELECT a AS select FROM t", "SELECT a AS select FROM t"),
            ("SELECT t.select FROM t", "SELECT t.select FROM t"),
            ("CREATE VIEW v AS SELECT FROM t", "CREATE VIEW v AS SELECT 1 FROM t"),
        ] {
            assert_eq!(fill_empty_projection(sql), want);
        }
    }

    #[test]
    fn escaped_quotes_stay_inside_the_literal() {
        let sql = "'it''s THEN' x E'a\\' THEN' y";
        assert_eq!(words(sql), vec!["X", "Y"]);
    }

    #[test]
    fn top_level_returning_start_ignores_identifiers_and_literals_but_finds_real_clause() {
        for no_returning in [
            "UPDATE t SET returning = 88 WHERE id = 1",
            "UPDATE t SET a = 1, returning = 88 WHERE id = 1",
            "UPDATE t SET v = 88 ORDER BY returning ASC LIMIT 1",
            "UPDATE t SET v = 88 ORDER BY t.returning, id",
            "DELETE FROM t WHERE returning = 1",
            "DELETE FROM t returning",
            "DELETE FROM t returning WHERE returning = 1",
            "INSERT INTO t(returning) VALUES (1)",
            "INSERT INTO t SELECT returning FROM u",
            "INSERT INTO t SELECT a returning FROM u",
            "INSERT INTO returning VALUES (1)",
            "UPDATE ONLY returning SET v = 1",
            r#"UPDATE t SET "returning" = 1 WHERE "returning" = 2"#,
            "UPDATE t SET v = 'RETURNING id'",
            "UPDATE t SET v = $$RETURNING id$$",
            "UPDATE t SET v = $tag$RETURNING id$tag$",
            "UPDATE t SET v = E'x\\'RETURNING id'",
            "UPDATE t SET v = 1 /* RETURNING id */ -- RETURNING id",
            "UPDATE t SET v = 1; SELECT 1 RETURNING id",
            "UPDATE ret_tbl SET v = 2 * returning + 1 WHERE id = 1",
            "DELETE FROM ret_tbl WHERE 2 * returning - 1 = 999",
            "UPDATE ret_tbl SET v = 2 * returning * 3 WHERE id = 1",
            "ORDER BY 2 * returning + 1 LIMIT 1",
            "UPDATE ret_tbl SET v = 77 ORDER BY 2 * returning + 1 LIMIT 1",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning::text",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning || 'x'",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning + 1",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning - 1",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning * 2",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning * (x + 1)",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning -> 'k'",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning ->> 'k'",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning | 1",
            "UPDATE ret_json SET v = 99 WHERE payload ? returning @> '{}'",
            r#"UPDATE ret_json SET v = 99 WHERE "payload" ? returning + 1"#,
            "UPDATE ret_json SET v = 99 WHERE (payload::jsonb) ? returning + 1",
            "UPDATE ret_json SET v = 99 WHERE returning ? returning + 1",
            "UPDATE ret_json SET v = 99 WHERE payload @? returning + 1",
            "UPDATE ret_json SET v = 99 WHERE zone ? returning + 1",
            "INSERT INTO t (v) SELECT ALL returning + 1 FROM u",
            "INSERT INTO t (v) SELECT DISTINCT ALL returning + 1 FROM u",
            "INSERT INTO t (v) SELECT DISTINCT ON (id) returning + 1 FROM u",
            "DELETE FROM t WHERE 5 BETWEEN SYMMETRIC returning + 1 AND 10",
            "DELETE FROM t WHERE 5 BETWEEN ASYMMETRIC returning + 1 AND 10",
            "UPDATE t SET v = ts AT TIME ZONE returning || 'x'",
            "UPDATE t SET v = 2 OPERATOR(+) returning + 1 WHERE id = 1",
            "DELETE FROM t returning LEFT JOIN u ON u.id = t.id",
            "DELETE FROM t returning RIGHT JOIN u ON u.id = t.id",
            "DELETE FROM t returning LEFT OUTER JOIN u ON u.id = t.id",
            "DELETE FROM t returning RIGHT SEMI JOIN u ON u.id = t.id",
            "DELETE FROM t returning RIGHT ANTI JOIN u ON u.id = t.id",
            "INSERT INTO t (v) SELECT id FROM u returning WINDOW w AS (ORDER BY id)",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY row_number() OVER () = 1",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY qualify IS NOT NULL",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY a = 1",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY NOT flag",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY NOT (a = 1)",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY NOT EXISTS (SELECT 1)",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY order = 1",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY at = 1",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY .5 > 0",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY @ -5 < 0",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY ? = 1",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY ? AND id = 1",
            "INSERT INTO t (v) SELECT id FROM u returning QUALIFY ? NOT IN (1, 2)",
            "INSERT INTO t (v) SELECT id FROM u returning PREWHERE id > 0",
            "INSERT INTO t (v) SELECT id FROM u returning PREWHERE prewhere IS NOT NULL",
            "INSERT INTO t (v) SELECT id FROM u returning PREWHERE NOT active",
            "INSERT INTO t (v) SELECT id FROM u returning PREWHERE ? = 1",
            "INSERT INTO t (v) SELECT id FROM u returning START WITH id = 1 CONNECT BY PRIOR id = parent",
            "INSERT INTO t (v) SELECT id FROM u returning SORT BY id",
            "INSERT INTO t (v) SELECT id FROM u returning PIVOT (SUM(v) FOR k IN ('a'))",
            "INSERT INTO t (v) SELECT id FROM u returning WITH (NOLOCK)",
            "INSERT INTO t (v) SELECT id FROM u returning LATERAL VIEW explode(arr) e",
            "UPDATE t SET v = CASE WHEN ok THEN returning END",
            "UPDATE t returning SET (a, b) = (1, 2)",
            "INSERT INTO t returning VALUES (1, 2)",
            "UPDATE t SET v = 1 WHERE returning || 'x' = 'ax'",
            "UPDATE t SET v = 1 WHERE returning.col = 1",
            "UPDATE t SET v = 1 WHERE returning.* IS NOT NULL",
            "UPDATE t SET v = 1 WHERE returning ~* 'abc'",
            "UPDATE t SET v = 1 WHERE returning ~= point(0, 0)",
            "UPDATE t SET v = 1 WHERE returning | 1 = 1",
            "UPDATE t SET v = 1 WHERE returning[1] = 1",
            "SELECT * FROM t returning",
        ] {
            assert_eq!(top_level_returning_start(no_returning), None, "{no_returning}");
        }

        for (sql, expected_suffix) in [
            ("UPDATE t SET v = 1 RETURNING returning", "RETURNING returning"),
            ("UPDATE t SET v = 1 RETURNING returning + 1", "RETURNING returning + 1"),
            ("DELETE FROM t RETURNING returning", "RETURNING returning"),
            ("DELETE FROM t RETURNING returning + 1", "RETURNING returning + 1"),
            ("DELETE FROM t RETURNING returning, id", "RETURNING returning, id"),
            (
                "DELETE FROM t WHERE returning = 1 RETURNING returning",
                "RETURNING returning",
            ),
            (
                "UPDATE t SET v = 1 ORDER BY a, b RETURNING returning + 1",
                "RETURNING returning + 1",
            ),
            (
                "INSERT INTO t(returning) VALUES (1) RETURNING returning + 1",
                "RETURNING returning + 1",
            ),
            ("DELETE FROM t returning RETURNING *", "RETURNING *"),
            ("DELETE FROM schema.t returning RETURNING *", "RETURNING *"),
            ("DELETE FROM ONLY t returning RETURNING *", "RETURNING *"),
            ("DELETE FROM t AS returning RETURNING *", "RETURNING *"),
            ("UPDATE t SET v = returning RETURNING *", "RETURNING *"),
            ("DELETE FROM t WHERE returning RETURNING *", "RETURNING *"),
            ("UPDATE t SET v = 1 ORDER BY returning RETURNING *", "RETURNING *"),
            ("UPDATE t returning SET v = 1 RETURNING *", "RETURNING *"),
            ("UPDATE t SET v = 1 FROM u1, u2 returning RETURNING *", "RETURNING *"),
            ("INSERT INTO u SELECT * FROM t returning RETURNING *", "RETURNING *"),
            (
                "INSERT INTO u SELECT * FROM (SELECT 1) returning RETURNING *",
                "RETURNING *",
            ),
            ("DELETE FROM t returning RETURNING returning", "RETURNING returning"),
            (
                "DELETE FROM t returning RETURNING returning + 1",
                "RETURNING returning + 1",
            ),
            ("DELETE FROM t USING u returning RETURNING *", "RETURNING *"),
            (
                "DELETE FROM t JOIN u USING (id) RETURNING returning",
                "RETURNING returning",
            ),
            ("UPDATE t SET returning = 1 RETURNING id", "RETURNING id"),
            ("INSERT INTO t(id) VALUES (1) RETURNING *", "RETURNING *"),
            ("INSERT INTO t VALUES (1) RETURNING *", "RETURNING *"),
            ("INSERT INTO t DEFAULT VALUES RETURNING *", "RETURNING *"),
            ("UPDATE t SET v = 1 RETURNING *, id", "RETURNING *, id"),
            ("DELETE FROM t RETURNING * LIMIT 1", "RETURNING * LIMIT 1"),
            (
                "DELETE FROM t RETURNING * ORDER BY id LIMIT 1",
                "RETURNING * ORDER BY id LIMIT 1",
            ),
            ("UPDATE t SET v = 1 WHERE id = ? RETURNING *", "RETURNING *"),
            ("UPDATE t SET v = 1 WHERE id = ? RETURNING -1", "RETURNING -1"),
            ("UPDATE t SET v = 1 ORDER BY id LIMIT ? RETURNING +1", "RETURNING +1"),
            ("UPDATE t SET v = 1 WHERE id = $1 RETURNING 'ok'", "RETURNING 'ok'"),
            ("UPDATE t SET v = 1 WHERE id = $1 RETURNING $2", "RETURNING $2"),
            ("UPDATE t SET v = 1 WHERE id = $1 RETURNING id", "RETURNING id"),
            (
                "UPDATE t SET v = 1 WHERE id = ? ORDER BY returning LIMIT ? RETURNING returning",
                "RETURNING returning",
            ),
            (
                "UPDATE t SET v = 77 ORDER BY 2 * returning + 1 LIMIT 1 RETURNING returning",
                "RETURNING returning",
            ),
            ("DELETE FROM t LIMIT ALL RETURNING *", "RETURNING *"),
            (
                "INSERT INTO t SELECT a FROM u FETCH FIRST 5 ROWS ONLY RETURNING *",
                "RETURNING *",
            ),
            (
                "INSERT INTO t SELECT a FROM u FETCH NEXT ROW ONLY RETURNING id",
                "RETURNING id",
            ),
            ("INSERT INTO t SELECT a FROM u FOR UPDATE RETURNING *", "RETURNING *"),
            (
                "INSERT INTO t SELECT a FROM u FOR NO KEY UPDATE RETURNING *",
                "RETURNING *",
            ),
            ("DELETE FROM zone RETURNING *", "RETURNING *"),
            ("DELETE FROM t WHERE ts AT TIME ZONE ? RETURNING *", "RETURNING *"),
            ("INSERT INTO t SELECT DISTINCT ? RETURNING *", "RETURNING *"),
            (
                "UPDATE t SET name = 'hello' WHERE id = 1 RETURNING left(name, 2)",
                "RETURNING left(name, 2)",
            ),
            (
                "UPDATE t SET name = 'world' WHERE id = 2 RETURNING right(name, 2)",
                "RETURNING right(name, 2)",
            ),
            (
                "UPDATE t SET name = 'hello' WHERE id = 1 RETURNING left (name, 2)",
                "RETURNING left (name, 2)",
            ),
            ("UPDATE t SET v = 1 WHERE id = ? RETURNING |/ 9", "RETURNING |/ 9"),
            ("UPDATE t SET v = 1 RETURNING ||/ 27", "RETURNING ||/ 27"),
            ("UPDATE t SET v = 1 RETURNING ||/27", "RETURNING ||/27"),
            ("UPDATE t SET v = 1 RETURNING -|/ 9", "RETURNING -|/ 9"),
            ("UPDATE t SET v = 1 RETURNING @ -5", "RETURNING @ -5"),
            ("UPDATE t SET v = 1 RETURNING ~1", "RETURNING ~1"),
            ("UPDATE t SET v = 1 RETURNING .5", "RETURNING .5"),
            (
                "UPDATE t SET v = 1 RETURNING .5, returning.col",
                "RETURNING .5, returning.col",
            ),
            ("UPDATE t SET v = 1 RETURNING qualify", "RETURNING qualify"),
            ("UPDATE t SET v = 1 RETURNING qualify + 1", "RETURNING qualify + 1"),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify IS NOT NULL",
                "RETURNING qualify IS NOT NULL",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify IS NULL",
                "RETURNING qualify IS NULL",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify IS DISTINCT FROM 0",
                "RETURNING qualify IS DISTINCT FROM 0",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify ISNULL",
                "RETURNING qualify ISNULL",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify NOTNULL",
                "RETURNING qualify NOTNULL",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify AND flag",
                "RETURNING qualify AND flag",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify OR flag",
                "RETURNING qualify OR flag",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify XOR flag",
                "RETURNING qualify XOR flag",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify IN (1, 4)",
                "RETURNING qualify IN (1, 4)",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify NOT IN (0, 2)",
                "RETURNING qualify NOT IN (0, 2)",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify BETWEEN 1 AND 10",
                "RETURNING qualify BETWEEN 1 AND 10",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify NOT BETWEEN 1 AND 10",
                "RETURNING qualify NOT BETWEEN 1 AND 10",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify LIKE 'a%'",
                "RETURNING qualify LIKE 'a%'",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify NOT LIKE 'a%'",
                "RETURNING qualify NOT LIKE 'a%'",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify ILIKE 'a%'",
                "RETURNING qualify ILIKE 'a%'",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify SIMILAR TO 'a%'",
                "RETURNING qualify SIMILAR TO 'a%'",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify COLLATE \"C\"",
                "RETURNING qualify COLLATE \"C\"",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify AT TIME ZONE 'UTC'",
                "RETURNING qualify AT TIME ZONE 'UTC'",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify OPERATOR(+) 1",
                "RETURNING qualify OPERATOR(+) 1",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify::text",
                "RETURNING qualify::text",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify @> '{\"a\":1}'",
                "RETURNING qualify @> '{\"a\":1}'",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify @? '$.a'",
                "RETURNING qualify @? '$.a'",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify @@ to_tsquery('a')",
                "RETURNING qualify @@ to_tsquery('a')",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify ? 'k'",
                "RETURNING qualify ? 'k'",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify ?| array['a']",
                "RETURNING qualify ?| array['a']",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify ?& array['a']",
                "RETURNING qualify ?& array['a']",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify #> '{a}'",
                "RETURNING qualify #> '{a}'",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify ORDER BY id LIMIT 1",
                "RETURNING qualify ORDER BY id LIMIT 1",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING prewhere IS NOT NULL",
                "RETURNING prewhere IS NOT NULL",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING prewhere NOT IN (0)",
                "RETURNING prewhere NOT IN (0)",
            ),
            (
                "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING prewhere ? 'k'",
                "RETURNING prewhere ? 'k'",
            ),
            ("UPDATE t SET v = 1 RETURNING left, right", "RETURNING left, right"),
            ("UPDATE t SET v = 1 RETURNING left", "RETURNING left"),
            ("UPDATE t SET v = 1 RETURNING right + 1", "RETURNING right + 1"),
            (
                "UPDATE t SET v = 1 RETURNING left IS NOT NULL",
                "RETURNING left IS NOT NULL",
            ),
            ("DELETE FROM t RETURNING returning - 1", "RETURNING returning - 1"),
            ("DELETE FROM t RETURNING (returning)", "RETURNING (returning)"),
            ("DELETE FROM t RETURNING (id)", "RETURNING (id)"),
            ("DELETE FROM t RETURNING returning AS r", "RETURNING returning AS r"),
            (
                "DELETE FROM schema.t RETURNING returning + 1",
                "RETURNING returning + 1",
            ),
            ("DELETE FROM ONLY t RETURNING returning + 1", "RETURNING returning + 1"),
            ("/* c */ UPDATE t SET v = 1 RETURNING id", "RETURNING id"),
            (
                "UPDATE t SET v = 1 RETURNING sort, start, model, qualify, format",
                "RETURNING sort, start, model, qualify, format",
            ),
            ("UPDATE t SET v = 1 RETURNING text 'ok'", "RETURNING text 'ok'"),
        ] {
            let at = top_level_returning_start(sql).unwrap_or_else(|| panic!("expected Some for: {sql}"));
            assert_eq!(&sql[at..], expected_suffix, "{sql}");
        }
        assert!(top_level_returning_start("DELETE FROM t returning RETURNING (id)").is_some());
    }
}
