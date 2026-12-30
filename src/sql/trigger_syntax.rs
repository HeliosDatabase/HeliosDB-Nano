//! Trigger statements the SQL grammar in use cannot take as written.
//!
//! [`preprocess`] runs on the statement text before it is parsed and rewrites
//! four things into text the grammar accepts, without losing anything:
//!
//! * `CREATE TRIGGER … EXECUTE FUNCTION f('a', 'b')`: the grammar reads the
//!   parenthesis as a parameter declaration list, so literal arguments do not
//!   parse. The function name, the arguments, `OR REPLACE` and `IF NOT
//!   EXISTS` are folded into one quoted name ([`decode_target`] unfolds it).
//! * `CREATE TRIGGER … [FOR EACH ROW] [WHEN …] BEGIN … END` and the MySQL
//!   single-statement body: the inline body is translated to a block the
//!   procedural interpreter runs ([`translate_inline_body`]) and folded into
//!   the same quoted name, as a call of
//!   [`INLINE_TRIGGER_FUNCTION`](super::trigger_exec::INLINE_TRIGGER_FUNCTION).
//! * `DROP TRIGGER name` without `ON table` (MySQL, SQLite): the table is
//!   looked up by the trigger's name ([`ANY_TABLE`]).
//! * `ALTER TRIGGER … RENAME TO …` and `ALTER TABLE … ENABLE | DISABLE
//!   TRIGGER …`: planned as a call of
//!   [`TRIGGER_ADMIN_PROCEDURE`](super::trigger_exec::TRIGGER_ADMIN_PROCEDURE).
//!
//! Anything this module does not recognise is returned unchanged, so the
//! parser reports it as it always did.

use super::sql_scan;
use super::trigger_exec::{quoted_span, INLINE_TRIGGER_FUNCTION, TRIGGER_ADMIN_PROCEDURE, TRIGGER_UNSUPPORTED_MARKER};
use crate::{Error, Result};
use std::borrow::Cow;

/// The table name `DROP TRIGGER name` (no `ON`) is planned with.
pub(crate) const ANY_TABLE: &str = "__hdb_trigger_any_table";

const TARGET_PREFIX: &str = "__hdb_trg_z";

/// The name `DROP FUNCTION f CASCADE` is planned under (the plan carries the
/// name only): see [`decode_drop_function`].
const DROP_CASCADE_PREFIX: &str = "__hdb_dropfn_z";

/// `(function name, CASCADE given)` of a `DROP FUNCTION` plan's name.
pub(crate) fn decode_drop_function(name: &str) -> (String, bool) {
    // The planner keeps the quotes the encoded name was written with.
    let bare = name.trim_matches('"');
    match bare.strip_prefix(DROP_CASCADE_PREFIX).and_then(unhex) {
        Some(decoded) => (decoded, true),
        None => (name.to_string(), false),
    }
}

/// `DROP FUNCTION [IF EXISTS] f [(…)] CASCADE`, one function.
fn drop_function_cascade(sql: &str, toks: &[Tok<'_>]) -> Option<String> {
    if !toks.get(1).is_some_and(|t| t.is_word("FUNCTION")) {
        return None;
    }
    let last = toks.iter().rev().find(|t| !t.is_punct(';'))?;
    if !last.is_word("CASCADE") {
        return None;
    }
    let mut k = 2;
    if toks.get(k).is_some_and(|t| t.is_word("IF")) && toks.get(k + 1).is_some_and(|t| t.is_word("EXISTS")) {
        k += 2;
    }
    let first = toks.get(k).filter(|t| t.is_name())?;
    let mut name = first;
    k += 1;
    while toks.get(k).is_some_and(|t| t.is_punct('.')) {
        name = toks.get(k + 1).filter(|t| t.is_name())?;
        k += 2;
    }
    if toks.iter().skip(k).any(|t| t.is_punct(',')) && !toks.get(k).is_some_and(|t| t.is_punct('(')) {
        return None;
    }
    Some(format!(
        "{}\"{DROP_CASCADE_PREFIX}{}\"{}",
        sql.get(..first.start)?,
        hex(&name_of(name)),
        sql.get(name.end..)?
    ))
}

/// A trigger's name as it is stored: the last part of the parsed name,
/// without quotes. (`CREATE TRIGGER "audit"` and `DROP TRIGGER audit` name the
/// same trigger; the quotes used to be kept as part of the name.)
pub(crate) fn trigger_name_of(name: &sqlparser::ast::ObjectName) -> String {
    name.0
        .last()
        .map_or_else(|| name.to_string(), |ident| ident.value.clone())
}

/// A name as a statement spells it so that it reads back as the same name:
/// bare when it is a plain lower-case identifier, quoted otherwise.
pub(crate) fn plain_or_quoted(name: &str) -> String {
    let plain = !name.is_empty()
        && name
            .chars()
            .enumerate()
            .all(|(i, c)| c == '_' || c.is_ascii_lowercase() || (i > 0 && c.is_ascii_digit()));
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

/// What `CREATE TRIGGER` runs, unfolded from the planned function name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TriggerTarget {
    pub function: String,
    pub args: Vec<String>,
    pub or_replace: bool,
    pub if_not_exists: bool,
    /// The `WHEN` condition as it was written (without its parentheses).
    pub when: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Word,
    Quoted,
    Punct,
}

#[derive(Debug, Clone, Copy)]
struct Tok<'a> {
    kind: Kind,
    text: &'a str,
    start: usize,
    end: usize,
}

impl Tok<'_> {
    fn is_word(&self, word: &str) -> bool {
        self.kind == Kind::Word && self.text.eq_ignore_ascii_case(word)
    }
    fn is_punct(&self, c: char) -> bool {
        self.kind == Kind::Punct && self.text.starts_with(c)
    }
    fn is_name(&self) -> bool {
        self.kind == Kind::Word
            || (self.kind == Kind::Quoted && (self.text.starts_with('"') || self.text.starts_with('`')))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LexMode {
    Pg,
    HashComments,
    Mysql,
}

fn quoted_span_mysql_mode(text: &str, prev: Option<char>, backslash_escapes: bool) -> Option<usize> {
    let mut chars = text.char_indices();
    let (_, first) = chars.next()?;
    match first {
        '\'' | '"' => {
            let mut iter = text.char_indices().skip(1).peekable();
            while let Some((i, c)) = iter.next() {
                if backslash_escapes && c == '\\' {
                    let _ = iter.next();
                    continue;
                }
                if c == first {
                    if matches!(iter.peek(), Some(&(_, next)) if next == first) {
                        iter.next();
                        continue;
                    }
                    return Some(i + c.len_utf8());
                }
            }
            Some(text.len())
        }
        '`' => {
            let mut iter = text.char_indices().skip(1).peekable();
            while let Some((i, c)) = iter.next() {
                if c == '`' {
                    if matches!(iter.peek(), Some(&(_, '`'))) {
                        iter.next();
                        continue;
                    }
                    return Some(i + c.len_utf8());
                }
            }
            Some(text.len())
        }
        '-' if text.starts_with("--")
            && prev != Some('-')
            && text
                .as_bytes()
                .get(2)
                .is_none_or(|b| b.is_ascii_whitespace() || b.is_ascii_control()) =>
        {
            Some(text.find('\n').map_or(text.len(), |i| i + 1))
        }
        '/' if text.starts_with("/*") => Some(text.find("*/").map_or(text.len(), |i| i + 2)),
        '#' if prev != Some('<') && !matches!(text.as_bytes().get(1), Some(b'>' | b'-')) => {
            Some(text.find('\n').map_or(text.len(), |i| i + 1))
        }
        '$' => {
            let tag_end = text.get(1..)?.find('$')? + 1;
            let tag = text.get(..=tag_end)?;
            let inner = tag.get(1..tag.len().saturating_sub(1))?;
            if inner.starts_with(|c: char| c.is_ascii_digit())
                || !inner.chars().all(|c| c.is_alphanumeric() || c == '_')
            {
                return None;
            }
            let body = text.get(tag.len()..)?;
            Some(body.find(tag).map_or(text.len(), |i| tag.len() + i + tag.len()))
        }
        _ => None,
    }
}

fn tokenize_with(sql: &str, mode: LexMode) -> Vec<Tok<'_>> {
    let mut out = Vec::new();
    let mut at = 0usize;
    let mut prev: Option<char> = None;
    while let Some(rest) = sql.get(at..) {
        let Some(c) = rest.chars().next() else { break };
        if c.is_whitespace() {
            prev = Some(c);
            at += c.len_utf8();
            continue;
        }
        let span = match mode {
            LexMode::Pg => quoted_span(rest),
            LexMode::HashComments => quoted_span_mysql_mode(rest, prev, false),
            LexMode::Mysql => quoted_span_mysql_mode(rest, prev, true),
        };
        if let Some(len) = span {
            let is_comment = match mode {
                LexMode::Pg => rest.starts_with("--") || rest.starts_with("/*"),
                LexMode::HashComments | LexMode::Mysql => {
                    rest.starts_with("--") || rest.starts_with("/*") || rest.starts_with('#')
                }
            };
            if !is_comment {
                out.push(Tok {
                    kind: Kind::Quoted,
                    text: rest.get(..len).unwrap_or(rest),
                    start: at,
                    end: at + len,
                });
            }
            prev = rest.get(..len).and_then(|s| s.chars().next_back());
            at += len;
            continue;
        }
        if c.is_alphanumeric() || c == '_' || c == '@' {
            let len = rest
                .char_indices()
                .find(|&(_, ch)| !(ch.is_alphanumeric() || ch == '_' || ch == '@' || ch == '$'))
                .map_or(rest.len(), |(i, _)| i);
            out.push(Tok {
                kind: Kind::Word,
                text: rest.get(..len).unwrap_or(rest),
                start: at,
                end: at + len,
            });
            prev = rest.get(..len).and_then(|s| s.chars().next_back());
            at += len;
            continue;
        }
        out.push(Tok {
            kind: Kind::Punct,
            text: rest.get(..c.len_utf8()).unwrap_or(rest),
            start: at,
            end: at + c.len_utf8(),
        });
        prev = Some(c);
        at += c.len_utf8();
    }
    out
}

fn tokenize(sql: &str) -> Vec<Tok<'_>> {
    tokenize_with(sql, LexMode::Pg)
}

fn unsupported(what: &str) -> Error {
    Error::query_execution(format!("{what}: this {TRIGGER_UNSUPPORTED_MARKER}"))
}

fn hex(text: &str) -> String {
    use std::fmt::Write as _;
    text.bytes().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

fn unhex(text: &str) -> Option<String> {
    if text.len() % 2 != 0 {
        return None;
    }
    let mut bytes = Vec::with_capacity(text.len() / 2);
    let mut at = 0;
    while at < text.len() {
        bytes.push(u8::from_str_radix(text.get(at..at + 2)?, 16).ok()?);
        at += 2;
    }
    String::from_utf8(bytes).ok()
}

fn encode_target(target: &TriggerTarget) -> String {
    let mut flags = String::new();
    if target.or_replace {
        flags.push('r');
    }
    if target.if_not_exists {
        flags.push('n');
    }
    if target.when.is_some() {
        flags.push('w');
    }
    let mut out = format!("\"{TARGET_PREFIX}{flags}z{}", hex(&target.function));
    if let Some(when) = &target.when {
        out.push('z');
        out.push_str(&hex(when));
    }
    for arg in &target.args {
        out.push('z');
        out.push_str(&hex(arg));
    }
    out.push('"');
    out
}

/// Unfold a function name written by [`preprocess`]. `None` for a plain name.
pub(crate) fn decode_target(name: &str) -> Option<TriggerTarget> {
    let rest = name.strip_prefix(TARGET_PREFIX)?;
    let mut parts = rest.split('z');
    let flags = parts.next()?;
    let function = unhex(parts.next()?)?;
    let when = if flags.contains('w') {
        Some(unhex(parts.next()?)?)
    } else {
        None
    };
    let args = parts.map(unhex).collect::<Option<Vec<_>>>()?;
    Some(TriggerTarget {
        function,
        args,
        or_replace: flags.contains('r'),
        if_not_exists: flags.contains('n'),
        when,
    })
}

/// An identifier token as a name: quotes removed, an unquoted name lower-cased.
fn name_of(tok: &Tok<'_>) -> String {
    let text = tok.text;
    match text.chars().next() {
        Some(q @ ('"' | '`')) if tok.kind == Kind::Quoted => {
            let inner = text.get(1..text.len().saturating_sub(1)).unwrap_or("");
            inner.replace(&format!("{q}{q}"), &q.to_string())
        }
        _ => text.to_lowercase(),
    }
}

/// A literal token as `TG_ARGV` text.
fn literal_text(tok: &Tok<'_>) -> String {
    if tok.kind == Kind::Quoted && tok.text.starts_with('\'') {
        let inner = tok.text.get(1..tok.text.len().saturating_sub(1)).unwrap_or("");
        return inner.replace("''", "'");
    }
    tok.text.to_string()
}

fn sql_string(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Is `sql` a `CREATE TRIGGER` whose body is written inline (`BEGIN … END` or
/// a single MySQL statement)? Such a statement holds `;` that do not end it,
/// so a statement splitter must hand it on whole.
pub fn is_inline_trigger(sql: &str) -> bool {
    let head = sql.trim_start();
    if !head.get(..6).is_some_and(|h| h.eq_ignore_ascii_case("CREATE"))
        || !sql.as_bytes().windows(7).any(|w| w.eq_ignore_ascii_case(b"TRIGGER"))
    {
        return false;
    }
    let toks = tokenize(sql);
    match create_trigger_shape(&toks) {
        Ok(Some(shape)) => shape.body.is_some(),
        _ => false,
    }
}

/// `text` after its leading whitespace and comments.
fn skip_leading_comments(text: &str) -> &str {
    let mut rest = text.trim_start();
    loop {
        if rest.starts_with("--") {
            rest = rest.find('\n').map_or("", |i| rest.get(i + 1..).unwrap_or(""));
        } else if rest.starts_with("/*") {
            rest = rest.find("*/").map_or("", |i| rest.get(i + 2..).unwrap_or(""));
        } else if rest.starts_with('#')
            && !matches!(rest.as_bytes().get(1), Some(b'>' | b'-'))
        {
            rest = rest.find('\n').map_or("", |i| rest.get(i + 1..).unwrap_or(""));
        } else {
            return rest;
        }
        rest = rest.trim_start();
    }
}

/// How a split inline body ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Closer {
    /// `BEGIN …; END` (trigger, procedure, or function): open `BEGIN`/`CASE` depth after first piece.
    CompoundBegin(i32),
    /// A MySQL `IF … THEN …; END IF` body: the `END IF` of the outermost `IF`,
    /// which is this many levels open after the first piece.
    EndIf(i32),
}

/// Net `BEGIN` / `CASE` blocks opened minus matching `END` / `END CASE` closed in `toks[from..]`.
fn compound_begin_depth(toks: &[Tok<'_>], from: usize) -> i32 {
    let mut depth = 0i32;
    for (k, tok) in toks.iter().enumerate().skip(from) {
        if tok.is_word("BEGIN") {
            let prev = k.checked_sub(1).and_then(|p| toks.get(p)).filter(|_| k > from);
            // Ignore transaction `START TRANSACTION` etc.; every `BEGIN` here opens a block.
            if !prev.is_some_and(|p| p.is_word("END")) {
                depth += 1;
            }
        } else if tok.is_word("CASE") {
            let prev = k.checked_sub(1).and_then(|p| toks.get(p)).filter(|_| k > from);
            if !prev.is_some_and(|p| p.is_word("END")) {
                depth += 1;
            }
        } else if tok.is_word("END") {
            let next = toks.get(k + 1);
            let closes_loop_or_if = next.is_some_and(|n| {
                n.is_word("IF") || n.is_word("WHILE") || n.is_word("LOOP") || n.is_word("REPEAT") || n.is_word("FOR")
            });
            if !closes_loop_or_if {
                depth -= 1;
            }
        }
    }
    depth
}

/// Statement-level `IF`s opened minus `END IF`s closed in `toks` from `from`:
/// an `IF` counts where a statement can start (the start, or after `THEN` or
/// `ELSE`), so the function `IF(…)` inside an expression does not.
fn if_depth(toks: &[Tok<'_>], from: usize) -> i32 {
    let mut depth = 0;
    for (k, tok) in toks.iter().enumerate().skip(from) {
        if !tok.is_word("IF") {
            continue;
        }
        let previous = k.checked_sub(1).and_then(|p| toks.get(p)).filter(|_| k > from);
        match previous {
            None => depth += 1,
            Some(p) if p.is_word("THEN") || p.is_word("ELSE") => depth += 1,
            Some(p) if p.is_word("END") => depth -= 1,
            Some(_) => {}
        }
    }
    depth
}

/// Is `piece` the start of a `CREATE TRIGGER` or MySQL `CREATE PROCEDURE/FUNCTION`
/// (or `CREATE EVENT` when `mysql == true`) with an inline compound body that
/// a statement splitter cut at the first `;`?
fn opens_inline_block_with(piece: &str, mysql: bool) -> Option<Closer> {
    let head = skip_leading_comments(piece);
    if !head.get(..6).is_some_and(|h| h.eq_ignore_ascii_case("CREATE")) {
        return None;
    }
    let toks = tokenize_with(head, if mysql { LexMode::Mysql } else { LexMode::Pg });
    if head.as_bytes().windows(7).any(|w| w.eq_ignore_ascii_case(b"TRIGGER")) {
        if let Ok(Some(shape)) = create_trigger_shape(&toks) {
            if let Some(body) = shape.body {
                let first = toks.get(body)?;
                if first.is_word("BEGIN") {
                    let depth = compound_begin_depth(&toks, body);
                    return (depth > 0).then_some(Closer::CompoundBegin(depth));
                }
                if first.is_word("IF") {
                    let depth = if_depth(&toks, body);
                    return (depth > 0).then_some(Closer::EndIf(depth));
                }
            }
        }
    }
    // MySQL `CREATE [OR REPLACE] [DEFINER = ...] PROCEDURE | FUNCTION | EVENT ... BEGIN ...` (no `AS` before `BEGIN`).
    if let Some(begin_idx) = toks.iter().position(|t| t.is_word("BEGIN")) {
        let header = toks.get(..begin_idx).unwrap_or(&[]);
        let is_proc_or_fn = header
            .iter()
            .any(|t| t.is_word("PROCEDURE") || t.is_word("FUNCTION") || (mysql && t.is_word("EVENT")));
        if is_proc_or_fn && !header.iter().any(|t| t.is_word("AS")) {
            let depth = compound_begin_depth(&toks, begin_idx);
            return (depth > 0).then_some(Closer::CompoundBegin(depth));
        }
    }
    None
}

fn rejoin_inline_triggers_with(statements: Vec<String>, mysql: bool) -> Vec<String> {
    if statements.len() < 2 || !statements.iter().any(|s| opens_inline_block_with(s, mysql).is_some()) {
        return statements;
    }
    let mode = if mysql { LexMode::Mysql } else { LexMode::Pg };
    let mut out = Vec::with_capacity(statements.len());
    let mut pieces = statements.into_iter();
    while let Some(statement) = pieces.next() {
        let Some(closer) = opens_inline_block_with(&statement, mysql) else {
            out.push(statement);
            continue;
        };
        let mut joined = statement;
        let mut depth = match closer {
            Closer::CompoundBegin(d) | Closer::EndIf(d) => d,
        };
        for piece in pieces.by_ref() {
            let piece_toks = tokenize_with(&piece, mode);
            let closes = match closer {
                Closer::CompoundBegin(_) => {
                    depth += compound_begin_depth(&piece_toks, 0);
                    depth <= 0
                }
                Closer::EndIf(_) => {
                    depth += if_depth(&piece_toks, 0);
                    depth <= 0
                }
            };
            joined.push_str(";\n");
            joined.push_str(&piece);
            if closes {
                break;
            }
        }
        out.push(joined);
    }
    out
}

/// Put back together the `CREATE TRIGGER` / `CREATE PROCEDURE|FUNCTION`
/// statements a statement splitter cut at the `;` inside their inline bodies.
pub fn rejoin_inline_triggers(statements: Vec<String>) -> Vec<String> {
    rejoin_inline_triggers_with(statements, false)
}

/// MySQL-aware variant of [`rejoin_inline_triggers`] handling `\'` / `\"`
/// backslash escapes, `#` comments, `--` with `prev != '-'`, and `CREATE EVENT`.
pub fn rejoin_inline_triggers_mysql(statements: Vec<String>) -> Vec<String> {
    rejoin_inline_triggers_with(statements, true)
}

struct Shape {
    or_replace: bool,
    definer_span: Option<(usize, usize)>,
    if_not_exists: Option<(usize, usize)>,
    /// Index one past the table name.
    after_table: usize,
    level: Option<&'static str>,
    when: Option<(usize, usize)>,
    /// Token index the inline body starts at.
    body: Option<usize>,
    /// Token index of `EXECUTE`.
    execute: Option<usize>,
}

fn skip_trigger_definer_clause(toks: &[Tok<'_>], idx: usize) -> Option<(usize, (usize, usize))> {
    let def_tok = toks.get(idx).filter(|t| t.is_word("DEFINER"))?;
    if !toks.get(idx + 1).is_some_and(|t| t.is_punct('=')) {
        return None;
    }
    let user_tok = toks.get(idx + 2)?;
    let mut next = idx + 3;
    let mut end_byte = user_tok.end;
    if toks.get(next).is_some_and(|t| t.is_punct('(')) && toks.get(next + 1).is_some_and(|t| t.is_punct(')')) {
        end_byte = toks.get(next + 1).map_or(end_byte, |t| t.end);
        next += 2;
    } else if let Some(at_tok) = toks.get(next) {
        if at_tok.text == "@" {
            if let Some(host_tok) = toks.get(next + 1) {
                end_byte = host_tok.end;
                next += 2;
            }
        } else if at_tok.kind == Kind::Word && at_tok.text.starts_with('@') {
            end_byte = at_tok.end;
            next += 1;
        }
    }
    Some((next, (def_tok.start, end_byte)))
}

fn create_trigger_shape(toks: &[Tok<'_>]) -> Result<Option<Shape>> {
    let mut i = 0;
    if !toks.first().is_some_and(|t| t.is_word("CREATE")) {
        return Ok(None);
    }
    i += 1;
    let mut or_replace = false;
    if toks.get(i).is_some_and(|t| t.is_word("OR")) && toks.get(i + 1).is_some_and(|t| t.is_word("REPLACE")) {
        or_replace = true;
        i += 2;
    }
    let mut definer_span = None;
    if toks.get(i).is_some_and(|t| t.is_word("DEFINER")) {
        if let Some((next_i, span)) = skip_trigger_definer_clause(toks, i) {
            definer_span = Some(span);
            i = next_i;
        }
    }
    if toks.get(i).is_some_and(|t| t.is_word("TEMP") || t.is_word("TEMPORARY"))
        && toks.get(i + 1).is_some_and(|t| t.is_word("TRIGGER"))
    {
        return Err(unsupported("CREATE TEMPORARY TRIGGER"));
    }
    if toks.get(i).is_some_and(|t| t.is_word("CONSTRAINT")) {
        i += 1;
    }
    if !toks.get(i).is_some_and(|t| t.is_word("TRIGGER")) {
        return Ok(None);
    }
    i += 1;
    let mut if_not_exists = None;
    if toks.get(i).is_some_and(|t| t.is_word("IF"))
        && toks.get(i + 1).is_some_and(|t| t.is_word("NOT"))
        && toks.get(i + 2).is_some_and(|t| t.is_word("EXISTS"))
    {
        let start = toks.get(i).map_or(0, |t| t.start);
        let end = toks.get(i + 2).map_or(0, |t| t.end);
        if_not_exists = Some((start, end));
        i += 3;
    }
    // The table: the first ON after the name, then `name[.name]`.
    let Some(on) = toks
        .iter()
        .enumerate()
        .skip(i + 1)
        .find(|(_, t)| t.is_word("ON"))
        .map(|(k, _)| k)
    else {
        return Ok(None);
    };
    let mut k = on + 1;
    if !toks.get(k).is_some_and(Tok::is_name) {
        return Ok(None);
    }
    k += 1;
    while toks.get(k).is_some_and(|t| t.is_punct('.')) && toks.get(k + 1).is_some_and(Tok::is_name) {
        k += 2;
    }
    let after_table = k;
    let mut shape = Shape {
        or_replace,
        definer_span,
        if_not_exists,
        after_table,
        level: None,
        when: None,
        body: None,
        execute: None,
    };
    const BODY_START: [&str; 16] = [
        "BEGIN", "SET", "INSERT", "UPDATE", "DELETE", "REPLACE", "SIGNAL", "RESIGNAL", "IF", "CASE", "WHILE", "REPEAT",
        "LOOP", "CALL", "SELECT", "WITH",
    ];
    while let Some(tok) = toks.get(k) {
        if tok.is_word("EXECUTE") {
            shape.execute = Some(k);
            return Ok(Some(shape));
        }
        if tok.is_word("FOR") {
            let mut n = k + 1;
            if toks.get(n).is_some_and(|t| t.is_word("EACH")) {
                n += 1;
            }
            if toks.get(n).is_some_and(|t| t.is_word("ROW")) {
                shape.level = Some("ROW");
            } else if toks.get(n).is_some_and(|t| t.is_word("STATEMENT")) {
                shape.level = Some("STATEMENT");
            } else {
                return Ok(None);
            }
            k = n + 1;
            continue;
        }
        if tok.is_word("WHEN") {
            if toks.get(k + 1).is_some_and(|t| t.is_punct('(')) {
                let mut depth = 0usize;
                let mut n = k + 1;
                let mut close = None;
                while let Some(t) = toks.get(n) {
                    if t.is_punct('(') {
                        depth += 1;
                    } else if t.is_punct(')') {
                        depth = depth.saturating_sub(1);
                        if depth == 0 {
                            close = Some(n);
                            break;
                        }
                    }
                    n += 1;
                }
                let Some(close) = close else { return Ok(None) };
                // `WHEN (a) AND (b) BEGIN` (SQLite, no outer parentheses).
                if toks.get(close + 1).is_some_and(|t| t.is_word("AND") || t.is_word("OR")) {
                    let Some(begin) = toks
                        .iter()
                        .enumerate()
                        .skip(k)
                        .find(|(_, t)| t.is_word("BEGIN"))
                        .map(|(b, _)| b)
                    else {
                        return Ok(None);
                    };
                    shape.when = Some((k + 1, begin));
                    k = begin;
                } else {
                    shape.when = Some((k + 2, close));
                    k = close + 1;
                }
            } else {
                let Some(begin) = toks
                    .iter()
                    .enumerate()
                    .skip(k)
                    .find(|(_, t)| t.is_word("BEGIN"))
                    .map(|(b, _)| b)
                else {
                    return Ok(None);
                };
                shape.when = Some((k + 1, begin));
                k = begin;
            }
            continue;
        }
        if tok.is_word("FOLLOWS") || tok.is_word("PRECEDES") {
            return Err(unsupported(&format!(
                "CREATE TRIGGER … {} (triggers fire in name order)",
                tok.text.to_uppercase()
            )));
        }
        if BODY_START.iter().any(|w| tok.is_word(w)) {
            shape.body = Some(k);
            return Ok(Some(shape));
        }
        k += 1;
    }
    Ok(None)
}

fn strip_hash_comments(sql: &str, backslash_escapes: bool) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut at = 0usize;
    let mut prev: Option<char> = None;
    while let Some(rest) = sql.get(at..) {
        let Some(c) = rest.chars().next() else { break };
        if let Some(len) = quoted_span_mysql_mode(rest, prev, backslash_escapes) {
            if rest.starts_with('#') {
                // Keep trailing `\n` if present so adjacent tokens remain separated.
                let slice = rest.get(..len).unwrap_or(rest);
                if slice.ends_with('\n') {
                    out.push('\n');
                    prev = Some('\n');
                } else {
                    prev = Some(' ');
                }
            } else {
                let slice = rest.get(..len).unwrap_or(rest);
                out.push_str(slice);
                prev = slice.chars().next_back();
            }
            at += len;
            continue;
        }
        out.push(c);
        prev = Some(c);
        at += c.len_utf8();
    }
    out
}

fn normalize_mysql_string_escapes(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut at = 0usize;
    let mut prev: Option<char> = None;
    while let Some(rest) = sql.get(at..) {
        let Some(c) = rest.chars().next() else { break };
        if let Some(len) = quoted_span_mysql_mode(rest, prev, true) {
            let slice = rest.get(..len).unwrap_or(rest);
            if slice.starts_with('\'') {
                let mut iter = slice.char_indices().peekable();
                while let Some((idx, ch)) = iter.next() {
                    if ch == '\\' {
                        match iter.peek().map(|&(_, n)| n) {
                            Some('\'') => {
                                out.push_str("''");
                                let _ = iter.next();
                            }
                            Some('\\') => {
                                out.push('\\');
                                let _ = iter.next();
                            }
                            _ => out.push('\\'),
                        }
                    } else {
                        let _ = idx;
                        out.push(ch);
                    }
                }
            } else {
                out.push_str(slice);
            }
            prev = slice.chars().next_back();
            at += len;
            continue;
        }
        out.push(c);
        prev = Some(c);
        at += c.len_utf8();
    }
    out
}

fn has_unclosed_single_quote(toks: &[Tok<'_>]) -> bool {
    toks.iter().any(|t| {
        t.kind == Kind::Quoted
            && t.text.starts_with('\'')
            && (t.text.len() < 2 || !t.text.ends_with('\''))
    })
}

/// Rewrite the trigger statements described in the module documentation.
pub(crate) fn preprocess(sql: &str) -> Result<Cow<'_, str>> {
    let head = sql.trim_start();
    let first = head.get(..6).unwrap_or(head);
    let starts =
        |word: &str| first.len() >= word.len() && first.get(..word.len()).is_some_and(|h| h.eq_ignore_ascii_case(word));
    if !(starts("CREATE") || starts("ALTER") || starts("DROP")) {
        return Ok(Cow::Borrowed(sql));
    }
    let mentions = |word: &[u8]| sql.as_bytes().windows(word.len()).any(|w| w.eq_ignore_ascii_case(word));
    if !mentions(b"TRIGGER") {
        if starts("DROP") && mentions(b"CASCADE") {
            let toks = tokenize(sql);
            return Ok(drop_function_cascade(sql, &toks).map_or(Cow::Borrowed(sql), Cow::Owned));
        }
        return Ok(Cow::Borrowed(sql));
    }
    let is_mysql_wire = crate::sql::params::sql_dialect_name() == "mysql";
    let mut toks = tokenize_with(sql, if is_mysql_wire { LexMode::HashComments } else { LexMode::Pg });
    if toks.first().is_some_and(|t| t.is_word("ALTER")) {
        return Ok(alter(&toks)?.map_or(Cow::Borrowed(sql), Cow::Owned));
    }
    if toks.first().is_some_and(|t| t.is_word("DROP")) {
        return Ok(drop_without_table(sql, &toks).map_or(Cow::Borrowed(sql), Cow::Owned));
    }
    let mut shape_opt = create_trigger_shape(&toks)?;
    let mut lex_mode = if is_mysql_wire { LexMode::HashComments } else { LexMode::Pg };
    if !is_mysql_wire {
        let is_pg_exec = shape_opt.as_ref().is_some_and(|s| s.execute.is_some());
        if !is_pg_exec {
            let hash_toks = tokenize_with(sql, LexMode::HashComments);
            let hash_shape = create_trigger_shape(&hash_toks)?;
            if let Some(hs) = hash_shape {
                if hs.execute.is_none() && hs.body.is_some() {
                    if hs.level.is_some() && has_unclosed_single_quote(&hash_toks) {
                        let my_toks = tokenize_with(sql, LexMode::Mysql);
                        if let Ok(Some(my_shape)) = create_trigger_shape(&my_toks) {
                            if my_shape.execute.is_none() && my_shape.body.is_some() {
                                toks = my_toks;
                                shape_opt = Some(my_shape);
                                lex_mode = LexMode::Mysql;
                            }
                        }
                    } else {
                        toks = hash_toks;
                        shape_opt = Some(hs);
                        lex_mode = LexMode::HashComments;
                    }
                }
            } else {
                let my_toks = tokenize_with(sql, LexMode::Mysql);
                if let Ok(Some(my_shape)) = create_trigger_shape(&my_toks) {
                    if my_shape.execute.is_none() && my_shape.body.is_some() && my_shape.level.is_some() {
                        toks = my_toks;
                        shape_opt = Some(my_shape);
                        lex_mode = LexMode::Mysql;
                    }
                }
            }
        }
    }
    let Some(shape) = shape_opt else {
        return Ok(Cow::Borrowed(sql));
    };
    let text = |from: usize, to: usize| {
        let start = toks.get(from).map_or(sql.len(), |t| t.start);
        let end = toks.get(to).map_or(sql.len(), |t| t.start);
        sql.get(start..end).unwrap_or("")
    };
    // The statement up to a byte offset, without DEFINER / IF NOT EXISTS and
    // with backtick names as standard quoted names.
    let head_until = |end: usize| -> String {
        let mut spans = Vec::new();
        if let Some((a, b)) = shape.definer_span {
            spans.push((a, b));
        }
        if let Some((a, b)) = shape.if_not_exists {
            spans.push((a, b));
        }
        spans.sort_by_key(|&(a, _)| a);
        let mut head = String::new();
        let mut cursor = 0usize;
        for (a, b) in spans {
            if a <= end && a >= cursor {
                head.push_str(sql.get(cursor..a).unwrap_or(""));
                cursor = b.min(end);
            }
        }
        head.push_str(sql.get(cursor..end).unwrap_or(""));
        head
    };
    let when_source = shape.when.map(|(from, to)| {
        let raw_when = text(from, to).trim();
        if lex_mode != LexMode::Pg && shape.execute.is_none() {
            strip_hash_comments(raw_when, lex_mode == LexMode::Mysql)
                .trim()
                .to_string()
        } else {
            raw_when.to_string()
        }
    });
    if let Some(execute) = shape.execute {
        // EXECUTE FUNCTION|PROCEDURE name[.name] ( literal, … )
        let mut k = execute + 1;
        if !toks
            .get(k)
            .is_some_and(|t| t.is_word("FUNCTION") || t.is_word("PROCEDURE"))
        {
            return Ok(Cow::Borrowed(sql));
        }
        k += 1;
        let Some(first_tok) = toks.get(k).filter(|t| t.is_name()) else {
            return Ok(Cow::Borrowed(sql));
        };
        let mut name_parts = vec![name_of(first_tok)];
        k += 1;
        while toks.get(k).is_some_and(|t| t.is_punct('.')) {
            let Some(next) = toks.get(k + 1).filter(|t| t.is_name()) else {
                return Ok(Cow::Borrowed(sql));
            };
            name_parts.push(name_of(next));
            k += 2;
        }
        let fn_qualified = match name_parts.as_slice() {
            [only] => only.clone(),
            [schema, bare] if schema == "public" || schema == "pg_catalog" => bare.clone(),
            _ => name_parts.join("."),
        };
        let mut args = Vec::new();
        if toks.get(k).is_some_and(|t| t.is_punct('(')) {
            k += 1;
            loop {
                let Some(tok) = toks.get(k) else {
                    return Ok(Cow::Borrowed(sql));
                };
                if tok.is_punct(')') {
                    k += 1;
                    break;
                }
                if tok.is_punct(',') {
                    k += 1;
                    continue;
                }
                let mut arg = literal_text(tok);
                // A signed number: `-1`.
                if tok.is_punct('-') || tok.is_punct('+') {
                    if let Some(next) = toks.get(k + 1) {
                        arg.push_str(next.text);
                        k += 1;
                    }
                }
                args.push(arg);
                k += 1;
            }
        }
        if toks.get(k).is_some_and(|t| !t.is_punct(';')) {
            return Ok(Cow::Borrowed(sql));
        }
        let target = TriggerTarget {
            function: fn_qualified,
            args,
            or_replace: shape.or_replace,
            if_not_exists: shape.if_not_exists.is_some(),
            when: when_source,
        };
        let start = toks.get(execute).map_or(sql.len(), |t| t.start);
        return Ok(Cow::Owned(format!(
            "{}EXECUTE FUNCTION {}()",
            head_until(start),
            encode_target(&target)
        )));
    }
    let Some(body) = shape.body else {
        return Ok(Cow::Borrowed(sql));
    };
    let source = text(body, usize::MAX).trim().trim_end_matches(';').trim().to_string();
    let is_sqlite = shape.level.is_none() || source.to_ascii_uppercase().contains("RAISE");
    let body_mode = if is_sqlite {
        LexMode::Pg
    } else if lex_mode == LexMode::Pg {
        LexMode::HashComments
    } else {
        lex_mode
    };
    let block = match translate_inline_body_with(&source, body_mode) {
        Ok(b) => b,
        Err(first_err) => {
            if !is_mysql_wire && !is_sqlite && body_mode != LexMode::Mysql {
                translate_inline_body_with(&source, LexMode::Mysql).map_err(|_| first_err)?
            } else {
                return Err(first_err);
            }
        }
    };
    let dialect = if is_sqlite { "sqlite" } else { "mysql" };
    let target = TriggerTarget {
        function: INLINE_TRIGGER_FUNCTION.to_string(),
        args: vec![dialect.to_string(), source, block],
        or_replace: shape.or_replace,
        if_not_exists: shape.if_not_exists.is_some(),
        when: when_source.clone(),
    };
    let header_end = toks
        .get(shape.after_table.saturating_sub(1))
        .map_or(sql.len(), |t| t.end);
    let mut out = sql_scan::rewrite_code(&head_until(header_end), |code| code.replace('`', "\""));
    out.push_str(" FOR EACH ");
    out.push_str(shape.level.unwrap_or("ROW"));
    if let Some((from, to)) = shape.when {
        out.push_str(" WHEN (");
        out.push_str(when_source.as_deref().unwrap_or_else(|| text(from, to).trim()));
        out.push(')');
    }
    out.push_str(" EXECUTE FUNCTION ");
    out.push_str(&encode_target(&target));
    out.push_str("()");
    Ok(Cow::Owned(out))
}

/// `DROP TRIGGER [IF EXISTS] name` without `ON table`.
fn drop_without_table(sql: &str, toks: &[Tok<'_>]) -> Option<String> {
    if !toks.get(1).is_some_and(|t| t.is_word("TRIGGER")) {
        return None;
    }
    if toks.iter().any(|t| t.is_word("ON")) {
        return None;
    }
    let last = toks.iter().rev().find(|t| !t.is_punct(';'))?;
    if !last.is_name() {
        return None;
    }
    let head = sql_scan::rewrite_code(sql.get(..last.end)?, |code| code.replace('`', "\""));
    Some(format!("{head} ON {ANY_TABLE}"))
}

/// `ALTER TRIGGER … RENAME TO …`, `ALTER TABLE … ENABLE | DISABLE TRIGGER …`.
fn alter(toks: &[Tok<'_>]) -> Result<Option<String>> {
    let call = |action: &str, table: &str, name: &str, to: &str| {
        format!(
            "CALL {TRIGGER_ADMIN_PROCEDURE}({}, {}, {}, {})",
            sql_string(action),
            sql_string(table),
            sql_string(name),
            sql_string(to)
        )
    };
    // A possibly qualified name starting at `k`: (dotted text, next index).
    let qualified = |mut k: usize| -> Option<(String, usize)> {
        let mut name = name_of(toks.get(k).filter(|t| t.is_name())?);
        k += 1;
        while toks.get(k).is_some_and(|t| t.is_punct('.')) {
            let next = toks.get(k + 1).filter(|t| t.is_name())?;
            name.push('.');
            name.push_str(&name_of(next));
            k += 2;
        }
        Some((name, k))
    };
    let at_end = |k: usize| match toks.get(k) {
        None => true,
        Some(t) => t.is_punct(';') && toks.get(k + 1).is_none(),
    };
    if toks.get(1).is_some_and(|t| t.is_word("TRIGGER")) {
        // ALTER TRIGGER name ON table RENAME TO new_name
        let Some(name) = toks.get(2).filter(|t| t.is_name()) else {
            return Ok(None);
        };
        if !toks.get(3).is_some_and(|t| t.is_word("ON")) {
            return Ok(None);
        }
        let Some((table, k)) = qualified(4) else {
            return Ok(None);
        };
        if toks.get(k).is_some_and(|t| t.is_word("RENAME")) && toks.get(k + 1).is_some_and(|t| t.is_word("TO")) {
            if let Some(to) = toks.get(k + 2).filter(|t| t.is_name()) {
                if at_end(k + 3) {
                    return Ok(Some(call("rename", &table, &name_of(name), &name_of(to))));
                }
            }
            return Ok(None);
        }
        let what = toks.get(k).map_or(String::new(), |t| t.text.to_uppercase());
        return Err(unsupported(&format!("ALTER TRIGGER … {what}")));
    }
    if !toks.get(1).is_some_and(|t| t.is_word("TABLE")) {
        return Ok(None);
    }
    let mut k = 2;
    if toks.get(k).is_some_and(|t| t.is_word("IF")) && toks.get(k + 1).is_some_and(|t| t.is_word("EXISTS")) {
        k += 2;
    }
    if toks.get(k).is_some_and(|t| t.is_word("ONLY")) {
        k += 1;
    }
    let Some((table, mut k)) = qualified(k) else {
        return Ok(None);
    };
    let action = match toks.get(k) {
        Some(t) if t.is_word("ENABLE") => "enable",
        Some(t) if t.is_word("DISABLE") => "disable",
        _ => return Ok(None),
    };
    k += 1;
    if toks.get(k).is_some_and(|t| t.is_word("ALWAYS")) && toks.get(k + 1).is_some_and(|t| t.is_word("TRIGGER")) {
        k += 1;
    } else if toks.get(k).is_some_and(|t| t.is_word("REPLICA")) && toks.get(k + 1).is_some_and(|t| t.is_word("TRIGGER"))
    {
        return Err(unsupported("ALTER TABLE … ENABLE REPLICA TRIGGER"));
    }
    if !toks.get(k).is_some_and(|t| t.is_word("TRIGGER")) {
        return Ok(None);
    }
    let Some(name) = toks.get(k + 1).filter(|t| t.is_name()) else {
        return Ok(None);
    };
    if !at_end(k + 2) {
        return Ok(None);
    }
    let name = if name.is_word("ALL") || name.is_word("USER") {
        "*".to_string()
    } else {
        name_of(name)
    };
    Ok(Some(call(action, &table, &name, "")))
}

/// Split `text` at each top-level `;` (outside quotes and parentheses).
fn split_statements_with(text: &str, mode: LexMode) -> Vec<&str> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    let mut at = 0usize;
    let mut prev: Option<char> = None;
    while let Some(rest) = text.get(at..) {
        let Some(c) = rest.chars().next() else { break };
        let span = match mode {
            LexMode::Pg => quoted_span(rest),
            LexMode::HashComments => quoted_span_mysql_mode(rest, prev, false),
            LexMode::Mysql => quoted_span_mysql_mode(rest, prev, true),
        };
        if let Some(len) = span {
            prev = rest.get(..len).and_then(|s| s.chars().next_back());
            at += len;
            continue;
        }
        match c {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ';' if depth == 0 => {
                out.push(text.get(start..at).unwrap_or(""));
                start = at + 1;
            }
            _ => {}
        }
        prev = Some(c);
        at += c.len_utf8();
    }
    out.push(text.get(start..).unwrap_or(""));
    out
}

/// The byte offset of the first top-level occurrence of the word `word`.
fn find_word_with(text: &str, word: &str, mode: LexMode) -> Option<usize> {
    let mut depth = 0usize;
    tokenize_with(text, mode).into_iter().find_map(|t| {
        if t.is_punct('(') {
            depth += 1;
        } else if t.is_punct(')') {
            depth = depth.saturating_sub(1);
        }
        (depth == 0 && t.is_word(word)).then_some(t.start)
    })
}

fn leading_word_with(text: &str, mode: LexMode) -> String {
    tokenize_with(text, mode)
        .first()
        .filter(|t| t.kind == Kind::Word)
        .map_or(String::new(), |t| t.text.to_uppercase())
}

/// Translate an inline trigger body (MySQL or SQLite form) into a block the
/// procedural interpreter runs.
///
/// Runs as written: `INSERT`, `UPDATE`, `DELETE`, `REPLACE` and `SELECT`
/// statements using `NEW.col` / `OLD.col`; `IF … THEN … [ELSEIF … THEN …]
/// [ELSE …] END IF`; MySQL `SET NEW.col = expr[, NEW.col = expr]` and
/// `SIGNAL SQLSTATE 'xxxxx' [SET MESSAGE_TEXT = expr]`; SQLite `SELECT
/// RAISE(ABORT, 'message')` and `SELECT RAISE(IGNORE)`, each alone or with a
/// `WHERE` or `FROM … WHERE` that decides whether it applies. Everything else
/// is refused here, at CREATE TRIGGER, by name.
pub(crate) fn translate_inline_body(source: &str) -> Result<String> {
    let mode = if crate::sql::params::sql_dialect_name() == "mysql" {
        LexMode::HashComments
    } else {
        LexMode::Pg
    };
    translate_inline_body_with(source, mode)
}

fn translate_inline_body_with(source: &str, mode: LexMode) -> Result<String> {
    let normalized;
    let body_src = if mode == LexMode::Mysql {
        normalized = normalize_mysql_string_escapes(source);
        normalized.as_str()
    } else {
        source
    };
    let effective_mode = if mode == LexMode::Mysql {
        LexMode::HashComments
    } else {
        mode
    };
    let body_trimmed = body_src.trim().trim_end_matches(';').trim();
    let toks = tokenize_with(body_trimmed, effective_mode);

    // Check for `@user_var` references first so the existing refusal diagnostics
    // stay intact (`SET @n = 1` vs general `@var`).
    for (idx, tok) in toks.iter().enumerate() {
        if tok.kind == Kind::Word && tok.text.starts_with('@') {
            let prev = idx.checked_sub(1).and_then(|p| toks.get(p));
            if prev.is_some_and(|p| p.is_word("SET") || p.is_punct(',')) {
                return Err(unsupported(&format!(
                    "SET of anything but NEW.<column> in a trigger body (\"{}\")",
                    tok.text
                )));
            }
            return Err(unsupported(&format!(
                "the user variable {} in a trigger body",
                tok.text
            )));
        }
    }

    let uses_compound_mysql = toks.iter().enumerate().any(|(i, t)| {
        if t.is_word("DECLARE")
            || t.is_word("WHILE")
            || t.is_word("REPEAT")
            || t.is_word("LOOP")
            || t.is_word("LEAVE")
            || t.is_word("ITERATE")
            || t.is_word("RESIGNAL")
            || t.is_word("OPEN")
            || t.is_word("FETCH")
            || t.is_word("CLOSE")
            || t.is_word("CALL")
        {
            return true;
        }
        // Statement-level `CASE` (preceded by BEGIN or `;`) or labeled block `<ident>: BEGIN|LOOP|WHILE|REPEAT`.
        if t.is_word("CASE") {
            let prev = i.checked_sub(1).and_then(|p| toks.get(p));
            if prev.is_none_or(|p| p.is_word("BEGIN") || p.is_punct(';')) {
                return true;
            }
        }
        t.is_punct(':')
            && i > 0
            && toks
                .get(i + 1)
                .is_some_and(|n| n.is_word("BEGIN") || n.is_word("LOOP") || n.is_word("WHILE") || n.is_word("REPEAT"))
    });

    if uses_compound_mysql {
        return super::procedural::mysql::translate_mysql_body(
            body_trimmed,
            super::procedural::mysql::MysqlBodyContext::Trigger,
            &[],
        );
    }

    let mut body = body_trimmed;
    if toks.first().is_some_and(|t| t.is_word("BEGIN")) {
        let Some(end) = toks.last().filter(|t| t.is_word("END")) else {
            return Err(unsupported(
                "a trigger body that starts with BEGIN and does not end with END",
            ));
        };
        let start = toks.first().map_or(0, |t| t.end);
        body = body.get(start..end.start).unwrap_or("");
    }
    let mut out = String::from("BEGIN\n");
    for piece in split_statements_with(body, effective_mode) {
        let translated = translate_piece_with(piece.trim(), effective_mode)?;
        if !translated.is_empty() {
            out.push_str(&translated);
            out.push_str(";\n");
        }
    }
    out.push_str("END");
    Ok(out)
}

fn translate_piece_with(raw_piece: &str, mode: LexMode) -> Result<String> {
    let stripped;
    let piece = if mode != LexMode::Pg {
        stripped = strip_hash_comments(raw_piece, false);
        stripped.trim()
    } else {
        raw_piece
    };
    if piece.is_empty() {
        return Ok(String::new());
    }
    let toks = tokenize_with(piece, mode);
    let word = leading_word_with(piece, mode);
    let after_first = toks.first().and_then(|t| piece.get(t.end..)).unwrap_or("").trim();
    match word.as_str() {
        "IF" | "ELSEIF" | "ELSIF" => {
            let Some(then) = find_word_with(piece, "THEN", mode) else {
                return Err(unsupported(&format!("{word} without THEN in a trigger body")));
            };
            let cond_start = toks.first().map_or(0, |t| t.end);
            let cond = piece.get(cond_start..then).unwrap_or("").trim();
            let rest = piece.get(then + 4..).unwrap_or("").trim();
            let keyword = if word == "IF" { "IF" } else { "ELSIF" };
            Ok(format!("{keyword} {cond} THEN\n{}", translate_piece_with(rest, mode)?))
        }
        "ELSE" => Ok(format!("ELSE\n{}", translate_piece_with(after_first, mode)?)),
        "END" => {
            if toks.get(1).is_some_and(|t| t.is_word("IF")) && toks.len() == 2 {
                // The piece before `END IF` ended with `;`, which the block needs.
                Ok("END IF".to_string())
            } else {
                Err(unsupported(&format!("\"{piece}\" in a trigger body")))
            }
        }
        "SET" => {
            let mut assignments = Vec::new();
            for item in split_commas_with(after_first, mode) {
                let item = item.trim();
                let is_new = item.get(..4).is_some_and(|h| h.eq_ignore_ascii_case("NEW."));
                let Some((target, expr)) = item.split_once('=').filter(|_| is_new) else {
                    return Err(unsupported(&format!(
                        "SET of anything but NEW.<column> in a trigger body (\"{item}\")"
                    )));
                };
                assignments.push(format!("{} := {}", target.trim().replace('`', "\""), expr.trim()));
            }
            Ok(assignments.join(";\n"))
        }
        "SIGNAL" => {
            let mut k = 1;
            if !toks.get(k).is_some_and(|t| t.is_word("SQLSTATE")) {
                return Err(unsupported("SIGNAL of a named condition in a trigger body"));
            }
            k += 1;
            if toks.get(k).is_some_and(|t| t.is_word("VALUE")) {
                k += 1;
            }
            let Some(code) = toks
                .get(k)
                .filter(|t| t.kind == Kind::Quoted && t.text.starts_with('\''))
            else {
                return Err(unsupported("SIGNAL SQLSTATE without a quoted code in a trigger body"));
            };
            let rest = piece.get(code.end..).unwrap_or("").trim();
            let message = if rest.is_empty() {
                "'Unhandled user-defined exception condition'".to_string()
            } else {
                let items = rest
                    .get(..3)
                    .filter(|h| h.eq_ignore_ascii_case("SET"))
                    .and_then(|_| rest.get(3..));
                let Some(items) = items else {
                    return Err(unsupported(&format!("SIGNAL … {rest} in a trigger body")));
                };
                let mut message = None;
                for item in split_commas_with(items, mode) {
                    match item.split_once('=') {
                        Some((name, expr)) if name.trim().eq_ignore_ascii_case("MESSAGE_TEXT") => {
                            message = Some(expr.trim().to_string());
                        }
                        _ => {
                            return Err(unsupported(&format!(
                                "SIGNAL … SET {} in a trigger body (only MESSAGE_TEXT is taken)",
                                item.trim()
                            )))
                        }
                    }
                }
                message.unwrap_or_else(|| "'Unhandled user-defined exception condition'".to_string())
            };
            Ok(format!("RAISE EXCEPTION SQLSTATE {} '%', {message}", code.text))
        }
        "SELECT" if toks.get(1).is_some_and(|t| t.is_word("RAISE")) && toks.get(2).is_some_and(|t| t.is_punct('(')) => {
            let Some(close) = toks.iter().position(|t| t.is_punct(')')) else {
                return Err(unsupported("RAISE( without a closing parenthesis in a trigger body"));
            };
            let kind = toks.get(3).map_or(String::new(), |t| t.text.to_uppercase());
            let action = match kind.as_str() {
                "IGNORE" => "RETURN NULL".to_string(),
                "ABORT" => {
                    let message = toks
                        .get(5)
                        .filter(|t| {
                            t.kind == Kind::Quoted && toks.get(4).is_some_and(|c| c.is_punct(',')) && close == 6
                        })
                        .map(|t| t.text);
                    let Some(message) = message else {
                        return Err(unsupported(
                            "RAISE(ABORT, …) without a string message in a trigger body",
                        ));
                    };
                    format!("RAISE EXCEPTION '%', {message}")
                }
                other => {
                    return Err(unsupported(&format!(
                        "RAISE({other}, …) in a trigger body (ABORT and IGNORE are taken)"
                    )))
                }
            };
            let rest = toks.get(close).and_then(|t| piece.get(t.end..)).unwrap_or("").trim();
            let rest_word = leading_word_with(rest, mode);
            if rest.is_empty() {
                Ok(action)
            } else if rest_word == "WHERE" {
                Ok(format!(
                    "IF ({}) THEN\n{action};\nEND IF",
                    rest.get(5..).unwrap_or("").trim()
                ))
            } else if rest_word == "FROM" {
                Ok(format!("IF EXISTS (SELECT 1 {rest}) THEN\n{action};\nEND IF"))
            } else {
                Err(unsupported(&format!("SELECT RAISE(…) {rest} in a trigger body")))
            }
        }
        "DECLARE" | "WHILE" | "LOOP" | "REPEAT" | "CASE" | "LEAVE" | "ITERATE" | "RETURN" | "OPEN" | "FETCH"
        | "CLOSE" | "BEGIN" | "CALL" | "RAISE" => Err(unsupported(&format!("{word} in a trigger body"))),
        _ => {
            let mut previous: Option<&Tok<'_>> = None;
            for tok in &toks {
                if tok.is_punct('(') && previous.is_some_and(|p| p.is_word("RAISE")) {
                    return Err(unsupported(
                        "RAISE(…) inside an expression in a trigger body (write SELECT RAISE(ABORT, '…') WHERE …)",
                    ));
                }
                if tok.kind == Kind::Word && tok.text.starts_with('@') {
                    return Err(unsupported(&format!(
                        "the user variable {} in a trigger body",
                        tok.text
                    )));
                }
                previous = Some(tok);
            }
            Ok(piece.to_string())
        }
    }
}

/// Split at top-level commas.
fn split_commas_with(text: &str, mode: LexMode) -> Vec<&str> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for tok in tokenize_with(text, mode) {
        if tok.is_punct('(') {
            depth += 1;
        } else if tok.is_punct(')') {
            depth = depth.saturating_sub(1);
        } else if tok.is_punct(',') && depth == 0 {
            out.push(text.get(start..tok.start).unwrap_or(""));
            start = tok.end;
        }
    }
    out.push(text.get(start..).unwrap_or(""));
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn target_of(sql: &str) -> (String, TriggerTarget) {
        let out = preprocess(sql).unwrap().into_owned();
        let start = out.find(TARGET_PREFIX).expect("an encoded target");
        let end = out[start..].find('"').unwrap() + start;
        (out[..start - 1].to_string(), decode_target(&out[start..end]).unwrap())
    }

    #[test]
    fn other_statements_are_untouched() {
        for sql in [
            "SELECT 1",
            "CREATE TABLE trigger_log (id INT)",
            "ALTER TABLE t ADD COLUMN trigger_count INT",
            "DROP TRIGGER trg ON t",
        ] {
            assert!(matches!(preprocess(sql).unwrap(), Cow::Borrowed(_)), "{sql}");
        }
    }

    #[test]
    fn execute_function_arguments_and_flags_are_folded_into_the_name() {
        let (head, target) = target_of(
            "CREATE OR REPLACE TRIGGER trg AFTER INSERT OR UPDATE OF a ON s.t FOR EACH ROW WHEN (NEW.a > 0) \
             EXECUTE FUNCTION Public.Audit('it''s', 7, -1);",
        );
        assert_eq!(
            head,
            "CREATE OR REPLACE TRIGGER trg AFTER INSERT OR UPDATE OF a ON s.t FOR EACH ROW WHEN (NEW.a > 0) \
             EXECUTE FUNCTION "
        );
        assert_eq!(target.function, "audit");
        assert_eq!(target.args, vec!["it's", "7", "-1"]);
        assert!(target.or_replace && !target.if_not_exists);
        assert_eq!(target.when.as_deref(), Some("NEW.a > 0"));
    }

    #[test]
    fn a_mysql_body_becomes_an_inline_function() {
        let (head, target) = target_of(
            "CREATE TRIGGER `trg` BEFORE INSERT ON `t` FOR EACH ROW BEGIN IF NEW.qty < 0 THEN SET NEW.qty = 0; \
             ELSEIF NEW.qty > 100 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'too many'; END IF; INSERT INTO \
             log(v) VALUES (NEW.qty); END",
        );
        assert_eq!(
            head,
            "CREATE TRIGGER \"trg\" BEFORE INSERT ON \"t\" FOR EACH ROW EXECUTE FUNCTION "
        );
        assert_eq!(target.function, INLINE_TRIGGER_FUNCTION);
        assert_eq!(target.args[0], "mysql");
        assert_eq!(
            target.args[2],
            "BEGIN\nIF NEW.qty < 0 THEN\nNEW.qty := 0;\nELSIF NEW.qty > 100 THEN\nRAISE EXCEPTION SQLSTATE '45000' \
             '%', 'too many';\nEND IF;\nINSERT INTO log(v) VALUES (NEW.qty);\nEND"
        );
    }

    #[test]
    fn a_mysql_single_statement_body_is_taken() {
        let (_, target) =
            target_of("CREATE TRIGGER trg BEFORE UPDATE ON t FOR EACH ROW SET NEW.a = OLD.a + 1, NEW.b = 2");
        assert_eq!(target.args[2], "BEGIN\nNEW.a := OLD.a + 1;\nNEW.b := 2;\nEND");
    }

    #[test]
    fn a_sqlite_body_gets_row_level_when_and_raise() {
        let (head, target) = target_of(
            "CREATE TRIGGER IF NOT EXISTS trg BEFORE DELETE ON t WHEN OLD.locked = 1 BEGIN SELECT RAISE(ABORT, \
             'locked'); END;",
        );
        assert_eq!(
            head,
            "CREATE TRIGGER  trg BEFORE DELETE ON t FOR EACH ROW WHEN (OLD.locked = 1) EXECUTE FUNCTION "
        );
        assert!(target.if_not_exists);
        assert_eq!(target.when.as_deref(), Some("OLD.locked = 1"));
        assert_eq!(target.args[0], "sqlite");
        assert_eq!(target.args[2], "BEGIN\nRAISE EXCEPTION '%', 'locked';\nEND");

        let (_, target) = target_of(
            "CREATE TRIGGER trg BEFORE INSERT ON t BEGIN SELECT RAISE(IGNORE) WHERE NEW.a IS NULL; SELECT \
             RAISE(ABORT, 'dup') FROM t WHERE a = NEW.a; END",
        );
        assert_eq!(
            target.args[2],
            "BEGIN\nIF (NEW.a IS NULL) THEN\nRETURN NULL;\nEND IF;\nIF EXISTS (SELECT 1 FROM t WHERE a = NEW.a) \
             THEN\nRAISE EXCEPTION '%', 'dup';\nEND IF;\nEND"
        );
    }

    #[test]
    fn unsupported_body_constructs_are_named() {
        for (sql, what) in [
            (
                "CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW BEGIN SET @n = 1; END",
                "SET of anything but",
            ),
            (
                "CREATE TRIGGER g BEFORE INSERT ON t BEGIN SELECT RAISE(ROLLBACK, 'x'); END",
                "RAISE(ROLLBACK",
            ),
            (
                "CREATE TRIGGER g AFTER INSERT ON t FOR EACH ROW FOLLOWS h SET NEW.a = 1",
                "FOLLOWS",
            ),
            (
                "CREATE TEMP TRIGGER g AFTER INSERT ON t BEGIN DELETE FROM u; END",
                "TEMPORARY",
            ),
        ] {
            let err = preprocess(sql).unwrap_err().to_string();
            assert!(
                err.contains(what) && err.contains(TRIGGER_UNSUPPORTED_MARKER),
                "{sql}: {err}"
            );
        }

        // Compound MySQL trigger constructs (DECLARE, WHILE, DEFINER) now translate cleanly.
        let (_, target) = target_of(
            "CREATE DEFINER = 'root'@'localhost' TRIGGER g BEFORE INSERT ON t FOR EACH ROW \
             BEGIN DECLARE x INT DEFAULT 0; WHILE x < 2 DO SET x = x + 1; END WHILE; SET NEW.a = x; END",
        );
        assert_eq!(target.function, INLINE_TRIGGER_FUNCTION);
        assert!(target.args[2].contains("DECLARE"));
        assert!(target.args[2].contains("WHILE"));
    }

    #[test]
    fn inline_bodies_are_recognised_for_statement_splitting() {
        assert!(is_inline_trigger(
            "CREATE TRIGGER g AFTER INSERT ON t BEGIN DELETE FROM u; DELETE FROM v; END"
        ));
        assert!(!is_inline_trigger(
            "CREATE TRIGGER g AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()"
        ));
        assert!(!is_inline_trigger("INSERT INTO t VALUES ('CREATE TRIGGER')"));
    }

    #[test]
    fn a_split_inline_body_is_put_back_together_and_other_statements_stay_apart() {
        let pieces = |list: &[&str]| list.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
        let joined = rejoin_inline_triggers(pieces(&[
            "CREATE TABLE u (a INT)",
            "-- Triggers\nCREATE TRIGGER g AFTER INSERT ON t BEGIN UPDATE u SET a = CASE WHEN a > 1 THEN 1 ELSE 2 END",
            "DELETE FROM v",
            "END",
            "CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1",
            "INSERT INTO t VALUES (1)",
        ]));
        assert_eq!(
            joined,
            pieces(&[
                "CREATE TABLE u (a INT)",
                "-- Triggers\nCREATE TRIGGER g AFTER INSERT ON t BEGIN UPDATE u SET a = CASE WHEN a > 1 THEN 1 ELSE 2 \
                 END;\nDELETE FROM v;\nEND",
                "CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1",
                "INSERT INTO t VALUES (1)",
            ])
        );
        let nested = rejoin_inline_triggers(pieces(&[
            "CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW IF NEW.a < 0 THEN IF (NEW.b > IF(NEW.a, 1, 2)) THEN SET \
             NEW.b = 0",
            "END IF",
            "SET NEW.a = 0",
            "END IF",
            "SELECT 1",
        ]));
        assert_eq!(nested.len(), 2, "{nested:?}");
        assert!(nested[0].ends_with("SET NEW.a = 0;\nEND IF"), "{nested:?}");
        let plain = pieces(&["BEGIN", "INSERT INTO t VALUES (1)", "END"]);
        assert_eq!(rejoin_inline_triggers(plain.clone()), plain);
    }

    #[test]
    fn drop_function_cascade_is_folded_into_the_name() {
        let out = preprocess("DROP FUNCTION IF EXISTS public.Audit_Fn() CASCADE;")
            .unwrap()
            .into_owned();
        let start = out.find(DROP_CASCADE_PREFIX).unwrap();
        let end = out[start..].find('"').unwrap() + start;
        assert_eq!(decode_drop_function(&out[start..end]), ("audit_fn".to_string(), true));
        assert!(
            out.starts_with("DROP FUNCTION IF EXISTS \"") && out.ends_with("() CASCADE;"),
            "{out}"
        );
        let quoted = format!("\"{}\"", &out[start..end]);
        assert_eq!(decode_drop_function(&quoted), ("audit_fn".to_string(), true));
        assert_eq!(decode_drop_function("audit_fn"), ("audit_fn".to_string(), false));
        assert!(matches!(preprocess("DROP TABLE t CASCADE").unwrap(), Cow::Borrowed(_)));
    }

    #[test]
    fn drop_without_a_table_and_the_alter_forms_are_planned() {
        assert_eq!(
            preprocess("DROP TRIGGER IF EXISTS `trg`;").unwrap(),
            format!("DROP TRIGGER IF EXISTS \"trg\" ON {ANY_TABLE}")
        );
        assert_eq!(
            preprocess("ALTER TRIGGER a ON s.t RENAME TO b").unwrap(),
            format!("CALL {TRIGGER_ADMIN_PROCEDURE}('rename', 's.t', 'a', 'b')")
        );
        assert_eq!(
            preprocess("ALTER TABLE t DISABLE TRIGGER ALL;").unwrap(),
            format!("CALL {TRIGGER_ADMIN_PROCEDURE}('disable', 't', '*', '')")
        );
        assert_eq!(
            preprocess("ALTER TABLE ONLY t ENABLE ALWAYS TRIGGER \"Trg\"").unwrap(),
            format!("CALL {TRIGGER_ADMIN_PROCEDURE}('enable', 't', 'Trg', '')")
        );
        assert!(preprocess("ALTER TABLE t ENABLE REPLICA TRIGGER g").is_err());
    }

    #[test]
    fn c1_3_mysql_rejoin_and_preprocess_handles_escapes_hash_comments_and_events() {
        let pieces = |list: &[&str]| list.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
        let proc_sq = rejoin_inline_triggers_mysql(pieces(&[
            "CREATE PROCEDURE p_sq() BEGIN SELECT 'it\\'s; END;' AS s",
            "SELECT 42 AS n",
            "END",
            "SELECT 1",
        ]));
        assert_eq!(proc_sq.len(), 2, "{proc_sq:?}");
        assert!(proc_sq[0].contains("SELECT 42 AS n"), "{proc_sq:?}");

        let proc_hash = rejoin_inline_triggers_mysql(pieces(&[
            "CREATE PROCEDURE p_hash() BEGIN SELECT 1 AS a",
            "# comment (END) 'quote\n SELECT 2 AS b",
            "END",
            "SELECT 9",
        ]));
        assert_eq!(proc_hash.len(), 2, "{proc_hash:?}");

        let ev_joined = rejoin_inline_triggers_mysql(pieces(&[
            "CREATE EVENT ev1 ON SCHEDULE EVERY 1 HOUR DO BEGIN SELECT 1",
            "SELECT 2",
            "END",
        ]));
        assert_eq!(ev_joined.len(), 1, "{ev_joined:?}");

        let (_, target) = target_of(
            "CREATE TRIGGER trg_hash BEFORE INSERT ON tbl FOR EACH ROW BEGIN # END 'quote; @var\n \
             SET NEW.v = 'it\\'s; END;'; END # trailing",
        );
        assert_eq!(target.args[0], "mysql");
        assert!(target.args[2].contains("'it''s; END;'"), "{:?}", target.args[2]);

        let (_, simple) = target_of(
            "CREATE TRIGGER trg_s BEFORE INSERT ON tbl FOR EACH ROW # comment\n SET NEW.a = 1; # tail",
        );
        assert_eq!(simple.args[2], "BEGIN\nNEW.a := 1;\nEND");

        // PostgreSQL EXECUTE FUNCTION with `#` operator and `\'` in literal stays untouched.
        let (pg_head, pg_target) = target_of(
            "CREATE TRIGGER pg_t BEFORE INSERT ON tbl FOR EACH ROW WHEN (NEW.flags # 1 = 0) EXECUTE FUNCTION f('a\\')",
        );
        assert!(pg_head.contains("WHEN (NEW.flags # 1 = 0)"), "{pg_head}");
        assert_eq!(pg_target.args, vec!["a\\"]);
    }
}
