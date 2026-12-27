//! Unified preprocessor and planner for PostgreSQL and MySQL routine DDL,
//! `SHOW CREATE {PROCEDURE|FUNCTION}`, `SHOW {PROCEDURE|FUNCTION} STATUS`,
//! `CREATE EVENT` explicit refusal, and `LATERAL fn(...) WITH ORDINALITY`.

use super::meta::{pack_body, MysqlRoutineMeta, RoutineMeta, RoutineReturnShape};
use super::mysql::{map_mysql_type_name, normalize_mysql_fragment, translate_mysql_body, MysqlBodyContext};
use crate::sql::logical_plan::{FunctionParam, LogicalExpr, LogicalPlan, ParamMode};
use crate::sql::sql_scan::{self, TokKind};
use crate::{DataType, Error, Result, Value};
use std::borrow::Cow;

/// Marker prefix used internally to carry `WITH ORDINALITY` across `sqlparser`'s
/// `LATERAL <fn>(...)` table-factor branch. Contains no `:` and no leading `__`.
pub const LATERAL_ORDINALITY_PREFIX: &str = "hdb_ordwrap_";

const POLYMORPHIC_TYPES: &[&str] = &[
    "ANY",
    "ANYELEMENT",
    "ANYARRAY",
    "ANYNONARRAY",
    "ANYENUM",
    "ANYRANGE",
    "ANYMULTIRANGE",
    "ANYCOMPATIBLE",
    "ANYCOMPATIBLEARRAY",
    "ANYCOMPATIBLENONARRAY",
    "ANYCOMPATIBLERANGE",
    "ANYCOMPATIBLEMULTIRANGE",
];

/// Preprocess top-level SQL before `sqlparser` sees it:
/// 1. Explicit `0A000` refusal for `CREATE / ALTER / DROP EVENT`.
/// 2. Rewrites `SHOW CREATE PROCEDURE|FUNCTION` and `SHOW PROCEDURE|FUNCTION STATUS`
///    into `SELECT` queries over the engine's routine metadata table functions.
/// 3. Rewrites `LATERAL fn(...) WITH ORDINALITY` so `sqlparser` 0.53 accepts it.
pub fn preprocess_sql(sql: &str) -> Result<Cow<'_, str>> {
    let trimmed = sql.trim_start();
    if trimmed.is_empty() {
        return Ok(Cow::Borrowed(sql));
    }

    if let Some(err) = check_event_ddl_refusal(trimmed) {
        return Err(err);
    }

    if crate::starts_with_icase(trimmed, "SHOW") {
        if let Some(rewritten) = try_rewrite_show_routine(trimmed)? {
            return Ok(Cow::Owned(rewritten));
        }
    }

    if contains_icase(trimmed, "LATERAL") && contains_icase(trimmed, "ORDINALITY") {
        if let Some(rewritten) = rewrite_lateral_with_ordinality(sql) {
            return Ok(Cow::Owned(rewritten));
        }
    }

    Ok(Cow::Borrowed(sql))
}

fn contains_icase(haystack: &str, needle_upper: &str) -> bool {
    let nb = needle_upper.as_bytes();
    haystack
        .as_bytes()
        .windows(nb.len())
        .any(|w| w.eq_ignore_ascii_case(nb))
}

fn check_event_ddl_refusal(trimmed: &str) -> Option<Error> {
    if !(crate::starts_with_icase(trimmed, "CREATE")
        || crate::starts_with_icase(trimmed, "ALTER")
        || crate::starts_with_icase(trimmed, "DROP"))
    {
        return None;
    }
    let toks = tokenize_mixed(trimmed);
    let first = toks.first()?;
    let verb = first.text(trimmed).to_ascii_uppercase();
    if !matches!(verb.as_str(), "CREATE" | "ALTER" | "DROP") {
        return None;
    }
    let mut i = 1usize;
    if verb == "CREATE" {
        if toks.get(i).is_some_and(|t| t.is_word(trimmed, "OR"))
            && toks.get(i + 1).is_some_and(|t| t.is_word(trimmed, "REPLACE"))
        {
            i += 2;
        }
        if toks.get(i).is_some_and(|t| t.is_word(trimmed, "DEFINER")) {
            i = skip_definer_clause(trimmed, &toks, i)?;
        }
    } else if verb == "ALTER" && toks.get(i).is_some_and(|t| t.is_word(trimmed, "DEFINER")) {
        i = skip_definer_clause(trimmed, &toks, i)?;
    }
    if toks.get(i).is_some_and(|t| t.is_word(trimmed, "EVENT")) {
        return Some(Error::sql_state(
            "0A000",
            format!("{verb} EVENT is not supported: HeliosDB Nano does not run a background event scheduler"),
        ));
    }
    None
}

/// Rewrite `SHOW CREATE {PROCEDURE|FUNCTION} <name>` and
/// `SHOW {PROCEDURE|FUNCTION} STATUS [LIKE 'pat' | WHERE <expr>]`.
fn try_rewrite_show_routine(sql: &str) -> Result<Option<String>> {
    let clean = sql.trim().trim_end_matches(';').trim();
    let toks = tokenize_mixed(clean);
    if !toks.first().is_some_and(|t| t.is_word(clean, "SHOW")) {
        return Ok(None);
    }
    // SHOW CREATE PROCEDURE | FUNCTION <name>
    if toks.get(1).is_some_and(|t| t.is_word(clean, "CREATE")) {
        let kind = if toks.get(2).is_some_and(|t| t.is_word(clean, "PROCEDURE")) {
            "procedure"
        } else if toks.get(2).is_some_and(|t| t.is_word(clean, "FUNCTION")) {
            "function"
        } else {
            return Ok(None);
        };
        let name_toks = toks.get(3..).unwrap_or(&[]);
        if name_toks.is_empty() {
            return Err(Error::sql_parse(format!(
                "SHOW CREATE {} expects a routine name",
                kind.to_ascii_uppercase()
            )));
        }
        let last = name_toks
            .last()
            .and_then(|t| unquote_ident(t.text(clean)))
            .ok_or_else(|| Error::sql_parse("invalid routine name in SHOW CREATE"))?;
        let escaped = last.replace('\'', "''");
        let fn_name = if kind == "procedure" {
            "hdb_show_create_procedure"
        } else {
            "hdb_show_create_function"
        };
        return Ok(Some(format!("SELECT * FROM {fn_name}('{escaped}')")));
    }

    // SHOW {PROCEDURE | FUNCTION} STATUS [LIKE '...' | WHERE ...]
    let kind = if toks.get(1).is_some_and(|t| t.is_word(clean, "PROCEDURE")) {
        "procedure"
    } else if toks.get(1).is_some_and(|t| t.is_word(clean, "FUNCTION")) {
        "function"
    } else {
        return Ok(None);
    };
    if !toks.get(2).is_some_and(|t| t.is_word(clean, "STATUS")) {
        return Ok(None);
    }
    let fn_name = if kind == "procedure" {
        "hdb_show_procedure_status"
    } else {
        "hdb_show_function_status"
    };
    let tail = toks.get(3..).unwrap_or(&[]);
    if tail.is_empty() {
        return Ok(Some(format!("SELECT * FROM {fn_name}()")));
    }
    if tail.first().is_some_and(|t| t.is_word(clean, "LIKE")) {
        let pat_tok = tail
            .get(1)
            .filter(|_| tail.len() == 2)
            .ok_or_else(|| Error::sql_parse("SHOW ... STATUS LIKE expects a string pattern"))?;
        let pat_raw = normalize_mysql_fragment(pat_tok.text(clean));
        return Ok(Some(format!(
            "SELECT * FROM {fn_name}() WHERE \"Name\" ILIKE {pat_raw}"
        )));
    }
    if tail.first().is_some_and(|t| t.is_word(clean, "WHERE")) {
        let where_start = tail.get(1).map_or(clean.len(), |t| t.start);
        let expr = normalize_mysql_fragment(clean.get(where_start..).unwrap_or(""));
        if expr.is_empty() {
            return Err(Error::sql_parse("SHOW ... STATUS WHERE expects an expression"));
        }
        return Ok(Some(format!("SELECT * FROM {fn_name}() WHERE {expr}")));
    }
    Err(Error::sql_parse("unexpected clause after SHOW ... STATUS"))
}

/// Rewrite `LATERAL [schema.]fn(args) WITH ORDINALITY` into `LATERAL [schema.]hdb_ordwrap_fn(args)`
/// so `sqlparser` 0.53 parses the `TableFactor::Function` arm without choking on `WITH ORDINALITY`.
fn rewrite_lateral_with_ordinality(sql: &str) -> Option<String> {
    let toks = sql_scan::tokens(sql);
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut i = 0usize;
    while i < toks.len() {
        let tok = toks.get(i)?;
        if !tok.is_word(sql, "LATERAL") {
            i += 1;
            continue;
        }
        // Check `LATERAL <ident>[.<ident>] ( ... ) WITH ORDINALITY`
        let mut name_idx = i + 1;
        let Some(first_name) = toks.get(name_idx) else {
            break;
        };
        if !matches!(first_name.kind, TokKind::Word | TokKind::Quoted) {
            i += 1;
            continue;
        }
        while toks.get(name_idx + 1).is_some_and(|t| t.is_punct(sql, '.'))
            && toks
                .get(name_idx + 2)
                .is_some_and(|t| matches!(t.kind, TokKind::Word | TokKind::Quoted))
        {
            name_idx += 2;
        }
        let fn_tok = toks.get(name_idx)?;
        let Some(open_paren) = toks.get(name_idx + 1).filter(|t| t.is_punct(sql, '(')) else {
            i += 1;
            continue;
        };
        let target_depth = open_paren.depth.saturating_sub(1);
        let mut close_idx = None;
        for (k, cand) in toks.iter().enumerate().skip(name_idx + 2) {
            if cand.depth == target_depth && cand.is_punct(sql, ')') {
                close_idx = Some(k);
                break;
            }
        }
        let Some(c_idx) = close_idx else {
            i += 1;
            continue;
        };
        if toks.get(c_idx + 1).is_some_and(|t| t.is_word(sql, "WITH"))
            && toks.get(c_idx + 2).is_some_and(|t| t.is_word(sql, "ORDINALITY"))
        {
            let with_tok = toks.get(c_idx + 1)?;
            let ord_tok = toks.get(c_idx + 2)?;
            let bare_fn = sql_scan::ident_value(fn_tok, sql);
            let wrapped = format!("{LATERAL_ORDINALITY_PREFIX}{bare_fn}");
            let middle = sql.get(fn_tok.end..with_tok.start).unwrap_or("");
            edits.push((fn_tok.start, ord_tok.end, format!("{wrapped}{middle}")));
            i = c_idx + 3;
            continue;
        }
        i += 1;
    }

    if edits.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(sql.len() + 16);
    let mut cursor = 0usize;
    for (start, end, rep) in edits {
        out.push_str(sql.get(cursor..start).unwrap_or(""));
        out.push_str(&rep);
        cursor = end;
    }
    out.push_str(sql.get(cursor..).unwrap_or(""));
    Some(out)
}

/// Try to parse any `CREATE [OR REPLACE] [DEFINER = ...] {FUNCTION | PROCEDURE}` statement
/// into [`LogicalPlan::CreateFunction`] or [`LogicalPlan::CreateProcedure`].
///
/// Handles both PostgreSQL (including `RETURNS TABLE`, `RETURNS SETOF`, `OUT`/`INOUT`,
/// `VARIADIC`, `DEFAULT`, `SECURITY DEFINER`/`INVOKER`, `STRICT`, `SET search_path`)
/// and MySQL (`DEFINER = ...`, `BEGIN ... END`, `DETERMINISTIC`, `READS SQL DATA`, `NO SQL`, etc.).
pub fn try_plan_create_routine(sql: &str) -> Result<Option<LogicalPlan>> {
    let trimmed = sql.trim_start();
    if !crate::starts_with_icase(trimmed, "CREATE") {
        return Ok(None);
    }
    let clean = trimmed.trim_end().trim_end_matches(';').trim_end();
    let toks = tokenize_mixed(clean);
    if !toks.first().is_some_and(|t| t.is_word(clean, "CREATE")) {
        return Ok(None);
    }
    let mut idx = 1usize;
    let mut or_replace = false;
    if toks.get(idx).is_some_and(|t| t.is_word(clean, "OR"))
        && toks.get(idx + 1).is_some_and(|t| t.is_word(clean, "REPLACE"))
    {
        or_replace = true;
        idx += 2;
    }

    let mut definer: Option<String> = None;
    if toks.get(idx).is_some_and(|t| t.is_word(clean, "DEFINER")) {
        let (def_str, next_idx) = parse_definer_clause(clean, &toks, idx)?;
        definer = Some(def_str);
        idx = next_idx;
    }

    let is_function = if toks.get(idx).is_some_and(|t| t.is_word(clean, "FUNCTION")) {
        true
    } else if toks.get(idx).is_some_and(|t| t.is_word(clean, "PROCEDURE")) {
        false
    } else {
        return Ok(None);
    };
    idx += 1;

    // Parse `[schema.]name`
    let (routine_name, after_name_idx) = parse_routine_name(clean, &toks, idx)?;
    idx = after_name_idx;

    // Parse `(<params>)`
    let (params, after_params_idx, mysql_mode_first, poly_params, composite_array_params) =
        parse_routine_params(clean, &toks, idx, is_function)?;
    idx = after_params_idx;

    // Decide whether this is MySQL dialect or PostgreSQL dialect, and parse tail.
    if is_mysql_routine(clean, &toks, idx, definer.is_some(), mysql_mode_first) {
        return parse_mysql_routine_tail(
            clean,
            &toks,
            idx,
            routine_name,
            or_replace,
            is_function,
            params,
            definer,
        )
        .map(Some);
    }

    parse_pg_routine_tail(
        clean,
        &toks,
        idx,
        routine_name,
        or_replace,
        is_function,
        params,
        poly_params,
        composite_array_params,
    )
    .map(Some)
}

#[derive(Debug, Clone)]
struct MixedTok {
    start: usize,
    end: usize,
    depth: usize,
    is_quoted_ident: bool,
    is_string: bool,
}

impl MixedTok {
    fn text<'a>(&self, src: &'a str) -> &'a str {
        src.get(self.start..self.end).unwrap_or("")
    }

    fn is_word(&self, src: &str, kw: &str) -> bool {
        !self.is_quoted_ident && !self.is_string && self.text(src).eq_ignore_ascii_case(kw)
    }

    fn is_punct(&self, src: &str, ch: char) -> bool {
        !self.is_quoted_ident && !self.is_string && self.text(src) == ch.encode_utf8(&mut [0; 4])
    }
}

/// Tokenize SQL supporting both PostgreSQL (`$tag$...$tag$`, `"ident"`) and MySQL (`` `ident` ``, `\'`, `#`).
fn tokenize_mixed(src: &str) -> Vec<MixedTok> {
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut out = Vec::new();
    let mut i = 0usize;
    let mut depth = 0usize;

    while let Some(&b) = bytes.get(i) {
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while let Some(&c) = bytes.get(i) {
                i += 1;
                if c == b'\n' {
                    break;
                }
            }
            continue;
        }
        if b == b'#' && !matches!(bytes.get(i + 1), Some(b'>' | b'-')) {
            i += 1;
            while let Some(&c) = bytes.get(i) {
                i += 1;
                if c == b'\n' {
                    break;
                }
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i < len {
                if bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/') {
                    i += 2;
                    break;
                }
                i += 1;
            }
            continue;
        }
        // Dollar-quoted string `$$...$$` or `$tag$...$tag$`
        if b == b'$' {
            if let Some(tag_len) = dollar_delim_len(src.get(i..).unwrap_or("")) {
                let start = i;
                let tag = src.get(i..i + tag_len).unwrap_or("$$");
                let after = src.get(i + tag_len..).unwrap_or("");
                let end = match after.find(tag) {
                    Some(rel) => i + tag_len + rel + tag_len,
                    None => len,
                };
                out.push(MixedTok {
                    start,
                    end,
                    depth,
                    is_quoted_ident: false,
                    is_string: true,
                });
                i = end;
                continue;
            }
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            let start = i;
            let quote = b;
            let escape_str = quote == b'\'' && i > 0 && matches!(bytes.get(i - 1), Some(b'e' | b'E'));
            i += 1;
            while let Some(&c) = bytes.get(i) {
                if c == b'\\' && (escape_str || quote == b'\'') {
                    i = (i + 2).min(len);
                    continue;
                }
                if c == quote {
                    if bytes.get(i + 1) == Some(&quote) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push(MixedTok {
                start,
                end: i,
                depth,
                is_quoted_ident: quote != b'\'',
                is_string: quote == b'\'',
            });
            continue;
        }
        if b == b'(' {
            out.push(MixedTok {
                start: i,
                end: i + 1,
                depth,
                is_quoted_ident: false,
                is_string: false,
            });
            depth += 1;
            i += 1;
            continue;
        }
        if b == b')' {
            depth = depth.saturating_sub(1);
            out.push(MixedTok {
                start: i,
                end: i + 1,
                depth,
                is_quoted_ident: false,
                is_string: false,
            });
            i += 1;
            continue;
        }
        if b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b == b'@' {
            let start = i;
            i += 1;
            while bytes
                .get(i)
                .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_' || *c == b'$')
            {
                i += 1;
            }
            out.push(MixedTok {
                start,
                end: i,
                depth,
                is_quoted_ident: false,
                is_string: false,
            });
            continue;
        }
        if matches!((b, bytes.get(i + 1).copied()), (b':', Some(b'=')) | (b'[', Some(b']'))) {
            out.push(MixedTok {
                start: i,
                end: i + 2,
                depth,
                is_quoted_ident: false,
                is_string: false,
            });
            i += 2;
            continue;
        }
        let ch_len = src.get(i..).and_then(|s| s.chars().next()).map_or(1, char::len_utf8);
        out.push(MixedTok {
            start: i,
            end: i + ch_len,
            depth,
            is_quoted_ident: false,
            is_string: false,
        });
        i += ch_len;
    }
    out
}

fn dollar_delim_len(s: &str) -> Option<usize> {
    let mut chars = s.char_indices();
    if !matches!(chars.next(), Some((_, '$'))) {
        return None;
    }
    for (idx, ch) in chars {
        if ch == '$' {
            return Some(idx + 1);
        }
        if !(ch.is_ascii_alphanumeric() || ch == '_') || (idx == 1 && ch.is_ascii_digit()) {
            return None;
        }
    }
    None
}

fn unquote_ident(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(inner) = trimmed.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        return Some(inner.replace("\"\"", "\""));
    }
    if let Some(inner) = trimmed.strip_prefix('`').and_then(|s| s.strip_suffix('`')) {
        return Some(inner.replace("``", "`"));
    }
    if let Some(inner) = trimmed.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
        return Some(inner.replace("''", "'"));
    }
    Some(trimmed.to_string())
}

fn unquote_string_body(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if let Some(tag_len) = dollar_delim_len(trimmed) {
        let tag = trimmed.get(..tag_len).unwrap_or("$$");
        let inner = trimmed
            .get(tag_len..)
            .and_then(|s| s.strip_suffix(tag))
            .ok_or_else(|| Error::sql_parse("unterminated dollar-quoted routine body"))?;
        return Ok(inner.to_string());
    }
    let (escaped, rest) = if let Some(r) = trimmed.strip_prefix("E'").or_else(|| trimmed.strip_prefix("e'")) {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix('\'') {
        (false, r)
    } else {
        return Err(Error::sql_parse("expected string or dollar-quoted routine body"));
    };
    let inner = rest
        .strip_suffix('\'')
        .ok_or_else(|| Error::sql_parse("unterminated string-quoted routine body"))?;
    if !escaped {
        return Ok(inner.replace("''", "'"));
    }
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('\\') => out.push('\\'),
                Some('\'') => out.push('\''),
                Some(other) => out.push(other),
                None => break,
            }
        } else if c == '\'' && chars.peek() == Some(&'\'') {
            let _ = chars.next();
            out.push('\'');
        } else {
            out.push(c);
        }
    }
    Ok(out)
}

fn skip_definer_clause(src: &str, toks: &[MixedTok], idx: usize) -> Option<usize> {
    parse_definer_clause(src, toks, idx).ok().map(|(_, next)| next)
}

/// Parse `DEFINER = user [@ host]` starting at `idx` (`DEFINER`), returning `(definer_str, next_idx)`.
pub fn parse_definer_clause_str(src: &str) -> Result<Option<(String, usize)>> {
    let toks = tokenize_mixed(src);
    let Some(def_pos) = toks.iter().position(|t| t.is_word(src, "DEFINER")) else {
        return Ok(None);
    };
    let (def, next_idx) = parse_definer_clause(src, &toks, def_pos)?;
    let byte_end = toks.get(next_idx).map_or(src.len(), |t| t.start);
    Ok(Some((def, byte_end)))
}

fn parse_definer_clause(src: &str, toks: &[MixedTok], idx: usize) -> Result<(String, usize)> {
    if !toks.get(idx).is_some_and(|t| t.is_word(src, "DEFINER")) {
        return Err(Error::sql_parse("expected DEFINER"));
    }
    if !toks.get(idx + 1).is_some_and(|t| t.is_punct(src, '=')) {
        return Err(Error::sql_parse("expected `=` after DEFINER"));
    }
    let mut cur = idx + 2;
    let user_tok = toks
        .get(cur)
        .ok_or_else(|| Error::sql_parse("expected user after DEFINER ="))?;
    if user_tok.is_word(src, "CURRENT_USER") {
        cur += 1;
        if toks.get(cur).is_some_and(|t| t.is_punct(src, '('))
            && toks.get(cur + 1).is_some_and(|t| t.is_punct(src, ')'))
        {
            cur += 2;
        }
        return Ok(("root@localhost".to_string(), cur));
    }
    let user_raw = user_tok.text(src);
    // Notice `@host` might be attached to an unquoted word or separate after a quoted user `'root'@'localhost'`.
    if let Some((u, h)) = user_raw.split_once('@') {
        let u_clean = unquote_ident(u).unwrap_or_else(|| "root".to_string());
        let h_clean = if h.is_empty() {
            let next_h = toks
                .get(cur + 1)
                .and_then(|t| unquote_ident(t.text(src)))
                .unwrap_or_else(|| "%".to_string());
            cur += 2;
            next_h
        } else {
            cur += 1;
            unquote_ident(h).unwrap_or_else(|| "%".to_string())
        };
        return Ok((format!("{u_clean}@{h_clean}"), cur));
    }
    let u_clean = unquote_ident(user_raw).unwrap_or_else(|| "root".to_string());
    cur += 1;
    if let Some(at_tok) = toks.get(cur) {
        let at_txt = at_tok.text(src);
        if at_txt == "@" {
            let h_clean = toks
                .get(cur + 1)
                .and_then(|t| unquote_ident(t.text(src)))
                .unwrap_or_else(|| "%".to_string());
            cur += 2;
            return Ok((format!("{u_clean}@{h_clean}"), cur));
        } else if let Some(stripped) = at_txt.strip_prefix('@') {
            let h_clean = if stripped.is_empty() {
                let next_h = toks
                    .get(cur + 1)
                    .and_then(|t| unquote_ident(t.text(src)))
                    .unwrap_or_else(|| "%".to_string());
                cur += 2;
                next_h
            } else {
                cur += 1;
                unquote_ident(stripped).unwrap_or_else(|| "%".to_string())
            };
            return Ok((format!("{u_clean}@{h_clean}"), cur));
        }
    }
    Ok((format!("{u_clean}@%"), cur))
}

fn parse_routine_name(src: &str, toks: &[MixedTok], mut idx: usize) -> Result<(String, usize)> {
    let first = toks.get(idx).ok_or_else(|| Error::sql_parse("expected routine name"))?;
    let mut parts = vec![unquote_ident(first.text(src)).ok_or_else(|| Error::sql_parse("invalid routine name"))?];
    idx += 1;
    while toks.get(idx).is_some_and(|t| t.is_punct(src, '.')) {
        let next = toks
            .get(idx + 1)
            .ok_or_else(|| Error::sql_parse("expected identifier after `.` in routine name"))?;
        parts.push(unquote_ident(next.text(src)).ok_or_else(|| Error::sql_parse("invalid routine name"))?);
        idx += 2;
    }
    // Match `Planner::create_function_to_plan`: bare name when `public.` or single part, else `schema.name`.
    let resolved = match parts.as_slice() {
        [only] => only.clone(),
        [schema, bare] if schema.eq_ignore_ascii_case("public") || schema.eq_ignore_ascii_case("heliosdb") => {
            bare.clone()
        }
        _ => parts.join("."),
    };
    Ok((resolved, idx))
}

/// Parse `(<params>)`, returning `(params, next_idx, saw_mysql_specific_syntax, poly_params, composite_array_params)`.
fn parse_routine_params(
    src: &str,
    toks: &[MixedTok],
    idx: usize,
    _is_function: bool,
) -> Result<(
    Vec<FunctionParam>,
    usize,
    bool,
    Vec<(usize, String)>,
    Vec<(usize, String)>,
)> {
    let Some(open) = toks.get(idx) else {
        return Err(Error::sql_parse("expected `(` for routine parameter list"));
    };
    if !open.is_punct(src, '(') {
        return Ok((Vec::new(), idx, false, Vec::new(), Vec::new()));
    }
    let open_depth = open.depth;
    let close_idx = toks
        .iter()
        .enumerate()
        .skip(idx + 1)
        .find(|(_, t)| t.depth == open_depth && t.is_punct(src, ')'))
        .map(|(k, _)| k)
        .ok_or_else(|| Error::sql_parse("unclosed `(` in routine parameter list"))?;

    let inner = toks.get(idx + 1..close_idx).unwrap_or(&[]);
    if inner.is_empty() {
        return Ok((Vec::new(), close_idx + 1, false, Vec::new(), Vec::new()));
    }

    // Split `inner` on depth == open_depth + 1 commas
    let param_depth = open_depth + 1;
    let mut groups: Vec<&[MixedTok]> = Vec::new();
    let mut from = 0usize;
    for (i, t) in inner.iter().enumerate() {
        if t.depth == param_depth && t.is_punct(src, ',') {
            groups.push(inner.get(from..i).unwrap_or(&[]));
            from = i + 1;
        }
    }
    groups.push(inner.get(from..).unwrap_or(&[]));

    let mut params = Vec::with_capacity(groups.len());
    let mut poly_params = Vec::new();
    let mut composite_array_params = Vec::new();
    let mut saw_mysql_syntax = false;

    for group in groups {
        if group.is_empty() {
            continue;
        }
        if group
            .iter()
            .any(|t| src.get(t.start..t.end).is_some_and(|s| s.starts_with('`')))
        {
            saw_mysql_syntax = true;
        }
        let mut p = 0usize;
        let mut is_variadic = false;
        let mode = if group.get(p).is_some_and(|t| t.is_word(src, "INOUT")) {
            p += 1;
            ParamMode::InOut
        } else if group.get(p).is_some_and(|t| t.is_word(src, "IN"))
            && group.get(p + 1).is_some_and(|t| t.is_word(src, "OUT"))
        {
            p += 2;
            ParamMode::InOut
        } else if group.get(p).is_some_and(|t| t.is_word(src, "OUT")) {
            p += 1;
            ParamMode::Out
        } else if group.get(p).is_some_and(|t| t.is_word(src, "IN")) {
            p += 1;
            ParamMode::In
        } else if group.get(p).is_some_and(|t| t.is_word(src, "VARIADIC")) {
            p += 1;
            is_variadic = true;
            ParamMode::In
        } else {
            ParamMode::In
        };

        // Locate optional `DEFAULT` / `:=` / `=` at `param_depth`
        let def_pos = group
            .iter()
            .enumerate()
            .skip(p)
            .find(|(_, t)| {
                t.depth == param_depth && (t.is_word(src, "DEFAULT") || t.text(src) == ":=" || t.is_punct(src, '='))
            })
            .map(|(k, _)| k);

        let type_slice = group.get(p..def_pos.unwrap_or(group.len())).unwrap_or(&[]);
        if type_slice.is_empty() {
            return Err(Error::sql_parse("empty parameter specification in routine"));
        }

        // Distinguish `<name> <type...>` from unnamed `<type...>` (PostgreSQL allows `(INT, TEXT)`).
        let (param_name, raw_type_slice) = if type_slice.len() == 1 {
            (String::new(), type_slice)
        } else if let Some(first_tok) = type_slice.first() {
            let candidate = first_tok.text(src);
            // Multi-word SQL type starting at token 0 (`DOUBLE PRECISION`, `CHARACTER VARYING`,
            // `TIMESTAMP WITH TIME ZONE`, `TIME WITHOUT TIME ZONE`) when unnamed:
            let second_txt = type_slice.get(1).map_or("", |t| t.text(src));
            let is_unnamed_multiword_type = !first_tok.is_quoted_ident
                && ((candidate.eq_ignore_ascii_case("DOUBLE") && second_txt.eq_ignore_ascii_case("PRECISION"))
                    || (candidate.eq_ignore_ascii_case("CHARACTER") && second_txt.eq_ignore_ascii_case("VARYING"))
                    || ((candidate.eq_ignore_ascii_case("TIMESTAMP") || candidate.eq_ignore_ascii_case("TIME"))
                        && (second_txt.eq_ignore_ascii_case("WITH") || second_txt.eq_ignore_ascii_case("WITHOUT")))
                    || second_txt == "("
                    || second_txt == "[]");
            if is_unnamed_multiword_type {
                (String::new(), type_slice)
            } else {
                let pname = unquote_ident(candidate).unwrap_or_default();
                (pname, type_slice.get(1..).unwrap_or(&[]))
            }
        } else {
            (String::new(), type_slice)
        };

        let t_start = raw_type_slice.first().map_or(0, |t| t.start);
        let t_end = raw_type_slice.last().map_or(t_start, |t| t.end);
        let raw_type_str = src.get(t_start..t_end).unwrap_or("").trim();
        let poly_kind = classify_polymorphic_type(raw_type_str);
        let data_type = parse_routine_data_type(raw_type_str)?;
        if is_variadic && !matches!(data_type, DataType::Array(_)) {
            return Err(Error::sql_state(
                "42P13",
                format!("VARIADIC parameter must be an array type, got {raw_type_str}"),
            ));
        }

        let default_expr = if let Some(d_idx) = def_pos {
            let expr_slice = group.get(d_idx + 1..).unwrap_or(&[]);
            let d_start = expr_slice.first().map_or(0, |t| t.start);
            let d_end = expr_slice.last().map_or(d_start, |t| t.end);
            let expr_sql = normalize_mysql_fragment(src.get(d_start..d_end).unwrap_or(""));
            if expr_sql.is_empty() {
                return Err(Error::sql_parse("expected default expression for routine parameter"));
            }
            Some(parse_default_logical_expr(&expr_sql)?)
        } else {
            None
        };

        if let Some(poly) = poly_kind {
            if mode != ParamMode::Out {
                poly_params.push((params.len(), poly.to_ascii_lowercase()));
            }
        } else if let Some(base) = raw_type_str.trim().strip_suffix("[]").map(str::trim) {
            let upper = base.to_ascii_uppercase();
            if upper != "REFCURSOR" && upper != "RECORD" && crate::sql::Planner::parse_data_type_string(base).is_err() {
                composite_array_params.push((params.len(), base.trim_matches('"').to_ascii_lowercase()));
            }
        }

        params.push(FunctionParam {
            name: param_name,
            data_type,
            mode,
            default: default_expr,
        });
    }

    Ok((
        params,
        close_idx + 1,
        saw_mysql_syntax,
        poly_params,
        composite_array_params,
    ))
}

fn classify_polymorphic_type(raw_type: &str) -> Option<&'static str> {
    let base = raw_type.trim().trim_end_matches("[]").trim().to_ascii_uppercase();
    POLYMORPHIC_TYPES.iter().copied().find(|p| *p == base.as_str())
}

fn parse_routine_data_type(raw_type: &str) -> Result<DataType> {
    let trimmed = raw_type.trim();
    if let Some(poly) = classify_polymorphic_type(trimmed) {
        return Ok(
            if matches!(poly, "ANYARRAY" | "ANYCOMPATIBLEARRAY") || trimmed.ends_with("[]") {
                DataType::Array(Box::new(DataType::Text))
            } else {
                DataType::Text
            },
        );
    }
    let (inner, is_array) = match trimmed.strip_suffix("[]") {
        Some(base) => (base.trim(), true),
        None => (trimmed, false),
    };
    let upper = inner.to_ascii_uppercase();
    let dt = if upper == "REFCURSOR" || upper == "RECORD" {
        DataType::Text
    } else if upper.contains("UNSIGNED")
        || matches!(
            upper.split('(').next().unwrap_or("").trim(),
            "TINYINT"
                | "MEDIUMINT"
                | "DATETIME"
                | "TINYTEXT"
                | "MEDIUMTEXT"
                | "LONGTEXT"
                | "TINYBLOB"
                | "MEDIUMBLOB"
                | "LONGBLOB"
                | "VARBINARY"
                | "BINARY"
        )
    {
        let mapped = map_mysql_type_name(inner);
        crate::sql::Planner::parse_data_type_string(&mapped).unwrap_or(DataType::Text)
    } else {
        crate::sql::Planner::parse_data_type_string(inner).unwrap_or(DataType::Text)
    };
    if is_array {
        Ok(DataType::Array(Box::new(dt)))
    } else {
        Ok(dt)
    }
}

fn parse_default_logical_expr(expr_sql: &str) -> Result<LogicalExpr> {
    let select_sql = format!("SELECT {expr_sql}");
    if let Ok(stmt) = crate::sql::Parser::new().parse_one(&select_sql) {
        if let Ok(mut plan) = crate::sql::Planner::new().statement_to_plan(stmt) {
            if let LogicalPlan::Project { ref mut exprs, .. } = plan {
                if let Some(first) = std::mem::take(exprs).into_iter().next() {
                    return Ok(first);
                }
            }
        }
    }
    Ok(LogicalExpr::Literal(Value::String(expr_sql.to_string())))
}

/// Determine whether the routine header starting at `idx` (right after `(<params>)`) is MySQL dialect.
fn is_mysql_routine(src: &str, toks: &[MixedTok], idx: usize, has_definer: bool, saw_mysql_param_syntax: bool) -> bool {
    if has_definer || saw_mysql_param_syntax {
        return true;
    }
    let tail = toks.get(idx..).unwrap_or(&[]);
    // Only inspect header tokens BEFORE the body starts (`BEGIN`); otherwise SQL inside a MySQL
    // compound body like `SELECT x AS alias;` would falsely match `AS`!
    let mut header_end = tail.len();
    for (i, t) in tail.iter().enumerate() {
        if t.depth != 0 {
            continue;
        }
        if t.is_word(src, "AS") {
            return false;
        }
        if t.is_word(src, "BEGIN") {
            header_end = i;
            break;
        }
    }
    let header = tail.get(..header_end).unwrap_or(tail);
    if header.len() < tail.len() {
        // Reached inline `BEGIN` with no prior `AS`: MySQL compound body.
        return true;
    }
    for (i, t) in header.iter().enumerate() {
        if t.depth != 0 {
            continue;
        }
        if t.is_word(src, "DETERMINISTIC")
            || t.is_word(src, "COMMENT")
            || t.is_word(src, "CONTAINS")
            || t.is_word(src, "MODIFIES")
        {
            return true;
        }
        if t.is_word(src, "READS") && header.get(i + 1).is_some_and(|n| n.is_word(src, "SQL")) {
            return true;
        }
        if t.is_word(src, "NO") && header.get(i + 1).is_some_and(|n| n.is_word(src, "SQL")) {
            return true;
        }
        if t.is_word(src, "SQL") && header.get(i + 1).is_some_and(|n| n.is_word(src, "SECURITY")) {
            return true;
        }
    }
    // A `CREATE PROCEDURE p(...) INSERT / SET / CALL ...` with no `LANGUAGE` and no `AS` is MySQL single-statement.
    let has_language = header.iter().any(|t| t.depth == 0 && t.is_word(src, "LANGUAGE"));
    let starts_returns = header.first().is_some_and(|t| t.is_word(src, "RETURNS"));
    !has_language && !starts_returns
}

#[allow(clippy::too_many_arguments)]
fn parse_mysql_routine_tail(
    src: &str,
    toks: &[MixedTok],
    mut idx: usize,
    routine_name: String,
    or_replace: bool,
    is_function: bool,
    params: Vec<FunctionParam>,
    definer: Option<String>,
) -> Result<LogicalPlan> {
    let return_type = if is_function {
        if !toks.get(idx).is_some_and(|t| t.is_word(src, "RETURNS")) {
            return Err(Error::sql_parse(
                "MySQL CREATE FUNCTION requires a RETURNS <type> clause",
            ));
        }
        idx += 1;
        let (dt, next_idx) = parse_mysql_returns_type(src, toks, idx)?;
        idx = next_idx;
        Some(dt)
    } else {
        None
    };

    let mut deterministic = false;
    let mut sql_data_access = "CONTAINS SQL".to_string();
    let mut comment = String::new();
    // MySQL stored routines default to SQL SECURITY DEFINER unless SQL SECURITY INVOKER is specified.
    let mut security_definer = true;

    while let Some(tok) = toks.get(idx) {
        if tok.depth != 0 {
            break;
        }
        if tok.is_word(src, "DETERMINISTIC") {
            deterministic = true;
            idx += 1;
        } else if tok.is_word(src, "NOT") && toks.get(idx + 1).is_some_and(|n| n.is_word(src, "DETERMINISTIC")) {
            deterministic = false;
            idx += 2;
        } else if tok.is_word(src, "NO") && toks.get(idx + 1).is_some_and(|n| n.is_word(src, "SQL")) {
            sql_data_access = "NO SQL".to_string();
            idx += 2;
        } else if tok.is_word(src, "CONTAINS") && toks.get(idx + 1).is_some_and(|n| n.is_word(src, "SQL")) {
            sql_data_access = "CONTAINS SQL".to_string();
            idx += 2;
        } else if tok.is_word(src, "READS")
            && toks.get(idx + 1).is_some_and(|n| n.is_word(src, "SQL"))
            && toks.get(idx + 2).is_some_and(|n| n.is_word(src, "DATA"))
        {
            sql_data_access = "READS SQL DATA".to_string();
            idx += 3;
        } else if tok.is_word(src, "MODIFIES")
            && toks.get(idx + 1).is_some_and(|n| n.is_word(src, "SQL"))
            && toks.get(idx + 2).is_some_and(|n| n.is_word(src, "DATA"))
        {
            sql_data_access = "MODIFIES SQL DATA".to_string();
            idx += 3;
        } else if tok.is_word(src, "LANGUAGE") && toks.get(idx + 1).is_some_and(|n| n.is_word(src, "SQL")) {
            idx += 2;
        } else if tok.is_word(src, "SQL") && toks.get(idx + 1).is_some_and(|n| n.is_word(src, "SECURITY")) {
            if toks.get(idx + 2).is_some_and(|n| n.is_word(src, "INVOKER")) {
                security_definer = false;
                idx += 3;
            } else if toks.get(idx + 2).is_some_and(|n| n.is_word(src, "DEFINER")) {
                security_definer = true;
                idx += 3;
            } else {
                return Err(Error::sql_parse("expected DEFINER or INVOKER after SQL SECURITY"));
            }
        } else if tok.is_word(src, "COMMENT") {
            let c_tok = toks
                .get(idx + 1)
                .filter(|t| t.is_string)
                .ok_or_else(|| Error::sql_parse("expected string literal after COMMENT"))?;
            comment = unquote_string_body(c_tok.text(src)).unwrap_or_default();
            idx += 2;
        } else {
            break;
        }
    }

    let body_start = toks
        .get(idx)
        .map(|t| t.start)
        .ok_or_else(|| Error::sql_parse("missing routine body in MySQL CREATE statement"))?;
    let raw_body = src.get(body_start..).unwrap_or("").trim();
    let param_names: Vec<String> = params
        .iter()
        .filter(|p| !p.name.is_empty())
        .map(|p| p.name.clone())
        .collect();
    let ctx = if is_function {
        MysqlBodyContext::Function
    } else {
        MysqlBodyContext::Procedure
    };
    let translated_body = translate_mysql_body(raw_body, ctx, &param_names)?;

    let definer_str = definer.unwrap_or_else(|| "root@localhost".to_string());
    let meta = RoutineMeta {
        return_shape: RoutineReturnShape::Scalar,
        security_definer,
        strict_on_null: false,
        search_path: None,
        mysql: Some(MysqlRoutineMeta {
            definer: definer_str,
            sql_data_access,
            deterministic,
            comment,
            raw_body: raw_body.to_string(),
            create_sql: src.to_string(),
        }),
        polymorphic_params: Vec::new(),
        polymorphic_return: None,
        composite_array_params: Vec::new(),
        composite_array_return: None,
    };
    let packed_body = pack_body(&translated_body, &meta);
    let volatility = if deterministic {
        Some("IMMUTABLE".to_string())
    } else {
        Some("VOLATILE".to_string())
    };

    if is_function {
        Ok(LogicalPlan::CreateFunction {
            name: routine_name,
            or_replace,
            params,
            return_type,
            body: packed_body,
            language: "plpgsql".to_string(),
            volatility,
        })
    } else {
        Ok(LogicalPlan::CreateProcedure {
            name: routine_name,
            or_replace,
            params,
            body: packed_body,
            language: "plpgsql".to_string(),
        })
    }
}

fn parse_mysql_returns_type(src: &str, toks: &[MixedTok], mut idx: usize) -> Result<(DataType, usize)> {
    let first = toks
        .get(idx)
        .ok_or_else(|| Error::sql_parse("expected return type after RETURNS"))?;
    let start_byte = first.start;
    let mut end_byte = first.end;
    idx += 1;
    // Optional `(p[, s])` type length/scale
    if let Some(open) = toks.get(idx).filter(|t| t.is_punct(src, '(')) {
        let d = open.depth;
        if let Some((close_i, close_t)) = toks
            .iter()
            .enumerate()
            .skip(idx + 1)
            .find(|(_, t)| t.depth == d && t.is_punct(src, ')'))
        {
            end_byte = close_t.end;
            idx = close_i + 1;
        }
    }
    // Optional `UNSIGNED` / `ZEROFILL` / `CHARACTER SET name` / `CHARSET name` / `COLLATE name`
    loop {
        if toks
            .get(idx)
            .is_some_and(|t| t.is_word(src, "UNSIGNED") || t.is_word(src, "ZEROFILL"))
        {
            if let Some(t) = toks.get(idx) {
                end_byte = t.end;
            }
            idx += 1;
        } else if toks.get(idx).is_some_and(|t| t.is_word(src, "CHARSET")) {
            idx = (idx + 2).min(toks.len());
        } else if toks.get(idx).is_some_and(|t| t.is_word(src, "CHARACTER"))
            && toks.get(idx + 1).is_some_and(|t| t.is_word(src, "SET"))
        {
            idx = (idx + 3).min(toks.len());
        } else if toks.get(idx).is_some_and(|t| t.is_word(src, "COLLATE")) {
            idx = (idx + 2).min(toks.len());
        } else {
            break;
        }
    }
    let raw_type = src.get(start_byte..end_byte).unwrap_or("TEXT");
    let dt = parse_routine_data_type(raw_type)?;
    Ok((dt, idx))
}

#[allow(clippy::too_many_arguments)]
fn parse_pg_routine_tail(
    src: &str,
    toks: &[MixedTok],
    mut idx: usize,
    routine_name: String,
    or_replace: bool,
    is_function: bool,
    params: Vec<FunctionParam>,
    polymorphic_params: Vec<(usize, String)>,
    composite_array_params: Vec<(usize, String)>,
) -> Result<LogicalPlan> {
    let out_params: Vec<(String, DataType)> = params
        .iter()
        .enumerate()
        .filter(|(_, p)| matches!(p.mode, ParamMode::Out | ParamMode::InOut))
        .map(|(k, p)| {
            let col = if p.name.is_empty() {
                format!("column{}", k + 1)
            } else {
                p.name.clone()
            };
            (col, p.data_type.clone())
        })
        .collect();

    let mut return_type: Option<DataType> = None;
    let mut return_shape = RoutineReturnShape::Scalar;
    let mut polymorphic_return: Option<String> = None;
    let mut composite_array_return: Option<String> = None;

    if is_function {
        if toks.get(idx).is_some_and(|t| t.is_word(src, "RETURNS")) {
            idx += 1;
            let parsed_ret = parse_pg_returns_clause(src, toks, idx, &out_params)?;
            return_type = parsed_ret.return_type;
            return_shape = parsed_ret.return_shape;
            polymorphic_return = parsed_ret.polymorphic_return;
            composite_array_return = parsed_ret.composite_array_return;
            idx = parsed_ret.next_idx;
        } else if out_params.len() == 1 {
            return_type = out_params.first().map(|(_, dt)| dt.clone());
            return_shape = RoutineReturnShape::Scalar;
        } else if out_params.len() > 1 {
            return_type = None;
            return_shape = RoutineReturnShape::CompositeOut(out_params.clone());
        } else {
            return Err(Error::sql_parse(
                "CREATE FUNCTION requires a RETURNS clause (or OUT parameters)",
            ));
        }
        if polymorphic_return.is_some() && polymorphic_params.is_empty() {
            return Err(Error::sql_state(
                "42P13",
                "cannot determine result data type because input is not polymorphic",
            ));
        }
    }

    let mut language: Option<String> = None;
    let mut volatility: Option<String> = None;
    let mut security_definer = false;
    let mut strict_on_null = false;
    let mut search_path: Option<Vec<String>> = None;
    let mut body: Option<String> = None;

    while let Some(tok) = toks.get(idx) {
        if tok.depth != 0 {
            idx += 1;
            continue;
        }
        if tok.is_word(src, "LANGUAGE") {
            let lang_tok = toks
                .get(idx + 1)
                .ok_or_else(|| Error::sql_parse("expected language name after LANGUAGE"))?;
            language = Some(unquote_ident(lang_tok.text(src)).unwrap_or_else(|| lang_tok.text(src).to_string()));
            idx += 2;
        } else if tok.is_word(src, "IMMUTABLE") {
            volatility = Some("IMMUTABLE".to_string());
            idx += 1;
        } else if tok.is_word(src, "STABLE") {
            volatility = Some("STABLE".to_string());
            idx += 1;
        } else if tok.is_word(src, "VOLATILE") {
            volatility = Some("VOLATILE".to_string());
            idx += 1;
        } else if tok.is_word(src, "STRICT") {
            strict_on_null = true;
            idx += 1;
        } else if tok.is_word(src, "RETURNS")
            && toks.get(idx + 1).is_some_and(|t| t.is_word(src, "NULL"))
            && toks.get(idx + 2).is_some_and(|t| t.is_word(src, "ON"))
            && toks.get(idx + 3).is_some_and(|t| t.is_word(src, "NULL"))
            && toks.get(idx + 4).is_some_and(|t| t.is_word(src, "INPUT"))
        {
            strict_on_null = true;
            idx += 5;
        } else if tok.is_word(src, "CALLED")
            && toks.get(idx + 1).is_some_and(|t| t.is_word(src, "ON"))
            && toks.get(idx + 2).is_some_and(|t| t.is_word(src, "NULL"))
            && toks.get(idx + 3).is_some_and(|t| t.is_word(src, "INPUT"))
        {
            strict_on_null = false;
            idx += 4;
        } else if tok.is_word(src, "EXTERNAL") && toks.get(idx + 1).is_some_and(|t| t.is_word(src, "SECURITY")) {
            idx += 1;
        } else if tok.is_word(src, "SECURITY") {
            if toks.get(idx + 1).is_some_and(|t| t.is_word(src, "DEFINER")) {
                security_definer = true;
                idx += 2;
            } else if toks.get(idx + 1).is_some_and(|t| t.is_word(src, "INVOKER")) {
                security_definer = false;
                idx += 2;
            } else {
                return Err(Error::sql_parse("expected DEFINER or INVOKER after SECURITY"));
            }
        } else if tok.is_word(src, "PARALLEL") {
            idx = (idx + 2).min(toks.len());
        } else if tok.is_word(src, "COST") || tok.is_word(src, "ROWS") || tok.is_word(src, "SUPPORT") {
            idx = (idx + 2).min(toks.len());
        } else if tok.is_word(src, "LEAKPROOF") {
            idx += 1;
        } else if tok.is_word(src, "NOT") && toks.get(idx + 1).is_some_and(|t| t.is_word(src, "LEAKPROOF")) {
            idx += 2;
        } else if tok.is_word(src, "SET") {
            let (maybe_sp, next_idx) = parse_pg_routine_set_clause(src, toks, idx)?;
            if let Some(sp) = maybe_sp {
                search_path = Some(sp);
            }
            idx = next_idx;
        } else if tok.is_word(src, "AS") {
            idx += 1;
            let body_tok = toks
                .get(idx)
                .ok_or_else(|| Error::sql_parse("expected routine body after AS"))?;
            if body_tok.is_string {
                let mut extracted = unquote_string_body(body_tok.text(src))?;
                idx += 1;
                // `AS 'obj_file', 'link_symbol'` (C functions)
                if toks.get(idx).is_some_and(|t| t.is_punct(src, ',')) && toks.get(idx + 1).is_some_and(|t| t.is_string)
                {
                    if let Some(sym_tok) = toks.get(idx + 1) {
                        let sym = unquote_string_body(sym_tok.text(src)).unwrap_or_default();
                        extracted = format!("{extracted}, {sym}");
                    }
                    idx += 2;
                }
                body = Some(extracted);
            } else if body_tok.is_word(src, "BEGIN") {
                // T-SQL `CREATE PROCEDURE p AS BEGIN ... END`
                let raw = src.get(body_tok.start..).unwrap_or("").trim().to_string();
                body = Some(raw);
                if language.is_none() {
                    language = Some("plpgsql".to_string());
                }
                break;
            } else {
                return Err(Error::sql_parse("expected string or dollar-quoted body after AS"));
            }
        } else if is_function && tok.is_word(src, "RETURN") && body.is_none() {
            // SQL-standard `RETURN <expr>` body (preserved verbatim for `routine_check`)
            let raw = src.get(tok.start..).unwrap_or("").trim().to_string();
            body = Some(raw);
            break;
        } else if !is_function && tok.is_word(src, "BEGIN") && body.is_none() {
            let raw = src.get(tok.start..).unwrap_or("").trim().to_string();
            body = Some(raw);
            if language.is_none() {
                language = Some("plpgsql".to_string());
            }
            break;
        } else {
            return Err(Error::sql_parse(format!(
                "unexpected token `{}` in routine definition",
                tok.text(src)
            )));
        }
    }

    let raw_body = body.ok_or_else(|| Error::sql_parse("CREATE routine is missing its AS body"))?;
    let language = language.unwrap_or_else(|| "sql".to_string());

    let meta = RoutineMeta {
        return_shape,
        security_definer,
        strict_on_null,
        search_path,
        mysql: None,
        polymorphic_params,
        polymorphic_return,
        composite_array_params,
        composite_array_return,
    };
    let packed_body = pack_body(&raw_body, &meta);

    if is_function {
        Ok(LogicalPlan::CreateFunction {
            name: routine_name,
            or_replace,
            params,
            return_type,
            body: packed_body,
            language,
            volatility,
        })
    } else {
        Ok(LogicalPlan::CreateProcedure {
            name: routine_name,
            or_replace,
            params,
            body: packed_body,
            language,
        })
    }
}

struct ParsedPgReturns {
    return_type: Option<DataType>,
    return_shape: RoutineReturnShape,
    polymorphic_return: Option<String>,
    composite_array_return: Option<String>,
    next_idx: usize,
}

fn parse_pg_returns_clause(
    src: &str,
    toks: &[MixedTok],
    mut idx: usize,
    out_params: &[(String, DataType)],
) -> Result<ParsedPgReturns> {
    let first = toks
        .get(idx)
        .ok_or_else(|| Error::sql_parse("expected return type after RETURNS"))?;

    // `RETURNS TABLE (col1 type1, col2 type2, ...)`
    if first.is_word(src, "TABLE") {
        let open = toks
            .get(idx + 1)
            .filter(|t| t.is_punct(src, '('))
            .ok_or_else(|| Error::sql_parse("expected `(` after RETURNS TABLE"))?;
        let d = open.depth;
        let close_idx = toks
            .iter()
            .enumerate()
            .skip(idx + 2)
            .find(|(_, t)| t.depth == d && t.is_punct(src, ')'))
            .map(|(k, _)| k)
            .ok_or_else(|| Error::sql_parse("unclosed `(` in RETURNS TABLE"))?;
        let inner = toks.get(idx + 2..close_idx).unwrap_or(&[]);
        let col_depth = d + 1;
        let mut cols = Vec::new();
        let mut from = 0usize;
        for (i, t) in inner.iter().enumerate() {
            if t.depth == col_depth && t.is_punct(src, ',') {
                cols.push(parse_table_return_col(src, inner.get(from..i).unwrap_or(&[]))?);
                from = i + 1;
            }
        }
        if from < inner.len() {
            cols.push(parse_table_return_col(src, inner.get(from..).unwrap_or(&[]))?);
        }
        if cols.is_empty() {
            return Err(Error::sql_parse("RETURNS TABLE requires at least one column"));
        }
        return Ok(ParsedPgReturns {
            return_type: None,
            return_shape: RoutineReturnShape::Table(cols),
            polymorphic_return: None,
            composite_array_return: None,
            next_idx: close_idx + 1,
        });
    }

    // `RETURNS SETOF <type | RECORD | table_name>`
    if first.is_word(src, "SETOF") {
        idx += 1;
        let (type_str, next_idx) = scan_pg_type_tokens(src, toks, idx)?;
        if let Some(poly) = classify_polymorphic_type(&type_str) {
            let elem_dt = if matches!(poly, "ANYARRAY" | "ANYCOMPATIBLEARRAY") || type_str.trim_end().ends_with("[]") {
                DataType::Array(Box::new(DataType::Text))
            } else {
                DataType::Text
            };
            return Ok(ParsedPgReturns {
                return_type: Some(elem_dt.clone()),
                return_shape: RoutineReturnShape::SetOfScalar(elem_dt),
                polymorphic_return: Some(poly.to_ascii_lowercase()),
                composite_array_return: None,
                next_idx,
            });
        }
        if type_str.eq_ignore_ascii_case("RECORD") {
            let shape = if !out_params.is_empty() {
                RoutineReturnShape::Table(out_params.to_vec())
            } else {
                RoutineReturnShape::SetOfRecord
            };
            return Ok(ParsedPgReturns {
                return_type: None,
                return_shape: shape,
                polymorphic_return: None,
                composite_array_return: None,
                next_idx,
            });
        }
        // Distinguish scalar/array SQL type from a table composite name (`RETURNS SETOF users`).
        let base_str = type_str.trim_end_matches("[]").trim();
        if let Ok(dt) = crate::sql::Planner::parse_data_type_string(base_str) {
            let final_dt = if type_str.trim_end().ends_with("[]") {
                DataType::Array(Box::new(dt))
            } else {
                dt
            };
            return Ok(ParsedPgReturns {
                return_type: Some(final_dt.clone()),
                return_shape: RoutineReturnShape::SetOfScalar(final_dt),
                polymorphic_return: None,
                composite_array_return: None,
                next_idx,
            });
        }
        let clean_tbl = type_str.replace('"', "");
        return Ok(ParsedPgReturns {
            return_type: None,
            return_shape: RoutineReturnShape::SetOfTable(clean_tbl),
            polymorphic_return: None,
            composite_array_return: None,
            next_idx,
        });
    }

    if first.is_word(src, "VOID") || first.is_word(src, "EVENT_TRIGGER") {
        return Ok(ParsedPgReturns {
            return_type: None,
            return_shape: RoutineReturnShape::Void,
            polymorphic_return: None,
            composite_array_return: None,
            next_idx: idx + 1,
        });
    }

    if first.is_word(src, "TRIGGER") {
        return Ok(ParsedPgReturns {
            return_type: None,
            return_shape: RoutineReturnShape::Scalar,
            polymorphic_return: None,
            composite_array_return: None,
            next_idx: idx + 1,
        });
    }

    let (type_str, next_idx) = scan_pg_type_tokens(src, toks, idx)?;
    if let Some(poly) = classify_polymorphic_type(&type_str) {
        if out_params.len() > 1 {
            return Err(Error::sql_state(
                "42P13",
                "function result type must be record because of OUT parameters",
            ));
        }
        return Ok(ParsedPgReturns {
            return_type: None,
            return_shape: RoutineReturnShape::Scalar,
            polymorphic_return: Some(poly.to_ascii_lowercase()),
            composite_array_return: None,
            next_idx,
        });
    }

    if type_str.eq_ignore_ascii_case("REFCURSOR") {
        return Ok(ParsedPgReturns {
            return_type: Some(DataType::Text),
            return_shape: RoutineReturnShape::RefCursor,
            polymorphic_return: None,
            composite_array_return: None,
            next_idx,
        });
    }
    if type_str.eq_ignore_ascii_case("RECORD") {
        if out_params.len() == 1 {
            let dt = out_params.first().map(|(_, d)| d.clone());
            return Ok(ParsedPgReturns {
                return_type: dt,
                return_shape: RoutineReturnShape::Scalar,
                polymorphic_return: None,
                composite_array_return: None,
                next_idx,
            });
        }
        return Ok(ParsedPgReturns {
            return_type: None,
            return_shape: RoutineReturnShape::CompositeOut(out_params.to_vec()),
            polymorphic_return: None,
            composite_array_return: None,
            next_idx,
        });
    }

    if out_params.len() > 1 {
        return Err(Error::sql_state(
            "42P13",
            "function result type must be record because of OUT parameters",
        ));
    }

    let trimmed_type = type_str.trim();
    if out_params.is_empty() && !trimmed_type.ends_with("[]") {
        let upper_type = trimmed_type.to_ascii_uppercase();
        let is_mysql_scalar = upper_type.contains("UNSIGNED")
            || matches!(
                upper_type.split('(').next().unwrap_or("").trim(),
                "TINYINT"
                    | "MEDIUMINT"
                    | "DATETIME"
                    | "TINYTEXT"
                    | "MEDIUMTEXT"
                    | "LONGTEXT"
                    | "TINYBLOB"
                    | "MEDIUMBLOB"
                    | "LONGBLOB"
                    | "VARBINARY"
                    | "BINARY"
            );
        if !is_mysql_scalar && crate::sql::Planner::parse_data_type_string(trimmed_type).is_err() {
            let clean_tbl = trimmed_type.replace('"', "");
            return Ok(ParsedPgReturns {
                return_type: Some(DataType::Text),
                return_shape: RoutineReturnShape::CompositeType(clean_tbl),
                polymorphic_return: None,
                composite_array_return: None,
                next_idx,
            });
        }
    }

    let composite_array_return = if out_params.is_empty() {
        trimmed_type.strip_suffix("[]").and_then(|base_raw| {
            let base_trim = base_raw.trim();
            if !base_trim.is_empty() && crate::sql::Planner::parse_data_type_string(base_trim).is_err() {
                Some(base_trim.replace('"', "").to_ascii_lowercase())
            } else {
                None
            }
        })
    } else {
        None
    };

    let dt = parse_routine_data_type(&type_str)?;
    Ok(ParsedPgReturns {
        return_type: Some(dt),
        return_shape: RoutineReturnShape::Scalar,
        polymorphic_return: None,
        composite_array_return,
        next_idx,
    })
}

fn parse_table_return_col(src: &str, slice: &[MixedTok]) -> Result<(String, DataType)> {
    let name_tok = slice
        .first()
        .ok_or_else(|| Error::sql_parse("expected column name in RETURNS TABLE"))?;
    let col_name =
        unquote_ident(name_tok.text(src)).ok_or_else(|| Error::sql_parse("invalid column name in RETURNS TABLE"))?;
    let type_slice = slice.get(1..).unwrap_or(&[]);
    if type_slice.is_empty() {
        return Err(Error::sql_parse(format!(
            "expected column type for `{col_name}` in RETURNS TABLE"
        )));
    }
    let t_start = type_slice.first().map_or(0, |t| t.start);
    let t_end = type_slice.last().map_or(t_start, |t| t.end);
    let dt = parse_routine_data_type(src.get(t_start..t_end).unwrap_or(""))?;
    Ok((col_name, dt))
}

/// Scan a PostgreSQL type specification in a `RETURNS` clause up to the first option keyword.
fn scan_pg_type_tokens(src: &str, toks: &[MixedTok], mut idx: usize) -> Result<(String, usize)> {
    const OPTION_WORDS: &[&str] = &[
        "LANGUAGE",
        "IMMUTABLE",
        "STABLE",
        "VOLATILE",
        "STRICT",
        "CALLED",
        "RETURNS",
        "SECURITY",
        "EXTERNAL",
        "PARALLEL",
        "COST",
        "ROWS",
        "SUPPORT",
        "LEAKPROOF",
        "NOT",
        "SET",
        "AS",
        "RETURN",
        "BEGIN",
    ];
    let first = toks.get(idx).ok_or_else(|| Error::sql_parse("expected data type"))?;
    let start_byte = first.start;
    let mut end_byte = first.end;
    idx += 1;
    while let Some(tok) = toks.get(idx) {
        if tok.depth == 0 && (tok.is_string || OPTION_WORDS.iter().any(|kw| tok.is_word(src, kw))) {
            break;
        }
        end_byte = tok.end;
        idx += 1;
    }
    Ok((src.get(start_byte..end_byte).unwrap_or("").trim().to_string(), idx))
}

/// Parse `SET <param> { TO | = } <value[, ...]> | FROM CURRENT` inside a PG routine header.
fn parse_pg_routine_set_clause(src: &str, toks: &[MixedTok], idx: usize) -> Result<(Option<Vec<String>>, usize)> {
    const NEXT_OPTION_WORDS: &[&str] = &[
        "LANGUAGE",
        "IMMUTABLE",
        "STABLE",
        "VOLATILE",
        "STRICT",
        "CALLED",
        "RETURNS",
        "SECURITY",
        "EXTERNAL",
        "PARALLEL",
        "COST",
        "ROWS",
        "SUPPORT",
        "LEAKPROOF",
        "SET",
        "AS",
        "RETURN",
    ];
    let param_tok = toks
        .get(idx + 1)
        .ok_or_else(|| Error::sql_parse("expected configuration parameter name after SET"))?;
    let param_name = unquote_ident(param_tok.text(src))
        .unwrap_or_default()
        .to_ascii_lowercase();
    let mut cur = idx + 2;
    if toks.get(cur).is_some_and(|t| t.is_word(src, "FROM"))
        && toks.get(cur + 1).is_some_and(|t| t.is_word(src, "CURRENT"))
    {
        return Ok((None, cur + 2));
    }
    if !(toks.get(cur).is_some_and(|t| t.is_word(src, "TO")) || toks.get(cur).is_some_and(|t| t.is_punct(src, '='))) {
        return Err(Error::sql_parse("expected `=` or `TO` in routine SET clause"));
    }
    cur += 1;
    let mut values = Vec::new();
    while let Some(tok) = toks.get(cur) {
        if tok.depth == 0 && NEXT_OPTION_WORDS.iter().any(|kw| tok.is_word(src, kw)) {
            break;
        }
        // A dollar-quoted string starting without `AS` stops the SET clause; a plain `'val'`
        // belongs to SET unless `AS` precedes it (handled above).
        if tok.depth == 0 && tok.is_string && tok.text(src).starts_with('$') {
            break;
        }
        if tok.is_punct(src, ',') {
            cur += 1;
            continue;
        }
        if let Some(val) = unquote_ident(tok.text(src)) {
            for piece in val.split(',') {
                let p = piece.trim().trim_matches('"').trim_matches('\'');
                if !p.is_empty() {
                    values.push(p.to_string());
                }
            }
        }
        cur += 1;
    }
    if param_name == "search_path" {
        Ok((Some(values), cur))
    } else {
        Ok((None, cur))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::sql::procedural::meta::unpack_body;

    #[test]
    fn parses_pg_returns_table_and_set_search_path() {
        let plan = try_plan_create_routine(
            "CREATE OR REPLACE FUNCTION get_items(lim INT DEFAULT 5) \
             RETURNS TABLE (id INT, label TEXT) \
             LANGUAGE plpgsql SECURITY DEFINER SET search_path = app, public \
             AS $$ BEGIN RETURN QUERY SELECT 1, 'a'; END $$",
        )
        .unwrap()
        .unwrap();
        match &plan {
            LogicalPlan::CreateFunction {
                name,
                or_replace,
                params,
                body,
                language,
                ..
            } => {
                assert_eq!(name, "get_items");
                assert!(*or_replace);
                assert_eq!(params.len(), 1);
                assert!(params[0].default.is_some());
                assert_eq!(language, "plpgsql");
                let (_, meta) = unpack_body(body);
                assert!(meta.security_definer);
                assert_eq!(meta.search_path, Some(vec!["app".to_string(), "public".to_string()]));
                assert!(matches!(meta.return_shape, RoutineReturnShape::Table(cols) if cols.len() == 2));
            }
            other => panic!("unexpected plan: {other:?}"),
        }
    }

    #[test]
    fn parses_mysql_procedure_and_show_rewrites() {
        let plan = try_plan_create_routine(
            "CREATE DEFINER = 'admin'@'localhost' PROCEDURE bump(IN step INT, OUT res INT) \
             MODIFIES SQL DATA DETERMINISTIC \
             BEGIN SET res = step + 1; END",
        )
        .unwrap()
        .unwrap();
        match &plan {
            LogicalPlan::CreateProcedure { name, params, body, .. } => {
                assert_eq!(name, "bump");
                assert_eq!(params.len(), 2);
                assert_eq!(params[1].mode, ParamMode::Out);
                let (_, meta) = unpack_body(body);
                let my = meta.mysql.unwrap();
                assert_eq!(my.definer, "admin@localhost");
                assert!(my.deterministic);
            }
            other => panic!("unexpected plan: {other:?}"),
        }

        let show_sql = preprocess_sql("SHOW PROCEDURE STATUS LIKE 'bump%'").unwrap();
        assert!(show_sql.contains("hdb_show_procedure_status()"));
    }

    #[test]
    fn refuses_polymorphic_and_create_event() {
        let poly = try_plan_create_routine(
            "CREATE FUNCTION poly(x anyelement) RETURNS anyelement AS $$ SELECT $1 $$ LANGUAGE sql",
        );
        assert!(poly.is_ok());

        let bad_poly =
            try_plan_create_routine("CREATE FUNCTION bad_poly() RETURNS anyelement AS $$ SELECT 1 $$ LANGUAGE sql");
        assert!(bad_poly.is_err());

        let ev = preprocess_sql("CREATE EVENT my_ev ON SCHEDULE EVERY 1 HOUR DO SELECT 1");
        assert!(ev.is_err());
    }
}
