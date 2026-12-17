//! The PL/pgSQL statements that are read from their whole text: `RAISE`,
//! `GET DIAGNOSTICS`, `EXECUTE` (dynamic SQL), `RETURNING … INTO`, and the
//! declaration types that name no scalar type (`RECORD`, `%ROWTYPE`, `%TYPE`).

use super::ProceduralParser;
use crate::sql::procedural::ast::{
    CursorDeclaration, FetchDirection, PlExpr, ProceduralDialect, ProceduralStatement, RaiseLevel, ROW_COUNT_EXPR,
};
use crate::sql::procedural::conditions::condition_sqlstate;
use crate::sql::sql_scan::{self, Tok, TokKind};
use crate::{Error, Result};

fn syntax(message: impl Into<String>) -> Error {
    Error::sql_state("42601", message)
}

/// The text the tokens span, trimmed.
fn span<'a>(text: &'a str, toks: &[Tok]) -> &'a str {
    match (toks.first(), toks.last()) {
        (Some(first), Some(last)) => text.get(first.start..last.end).unwrap_or("").trim(),
        _ => "",
    }
}

/// Split on the commas outside parentheses.
fn split_commas<'a>(text: &'a str, toks: &[Tok]) -> Vec<&'a str> {
    let mut parts = Vec::new();
    let mut from = 0usize;
    for (i, tok) in toks.iter().enumerate() {
        if tok.depth == 0 && tok.is_punct(text, ',') {
            parts.push(span(text, toks.get(from..i).unwrap_or(&[])));
            from = i + 1;
        }
    }
    parts.push(span(text, toks.get(from..).unwrap_or(&[])));
    parts
}

/// The value of a plain `'…'` literal.
fn string_value(tok: &Tok, text: &str, what: &str) -> Result<String> {
    let raw = tok.text(text);
    raw.strip_prefix('\'')
        .and_then(|r| r.strip_suffix('\''))
        .map(|inner| inner.replace("''", "'"))
        .ok_or_else(|| syntax(format!("{what} must be a plain quoted string")))
}

/// A list of variable names (`a, b, c`), as written.
fn target_names(text: &str, toks: &[Tok], what: &str) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for part in split_commas(text, toks) {
        let part_toks = sql_scan::tokens(part);
        match part_toks.as_slice() {
            [one] if matches!(one.kind, TokKind::Word | TokKind::Quoted) => {
                names.push(one.text(part).trim_matches('"').to_string());
            }
            _ => return Err(syntax(format!("{what}: `{part}` is not a variable name"))),
        }
    }
    Ok(names)
}

/// `DML … RETURNING list INTO [STRICT] a, b`: the statement without its INTO clause,
/// the target variables, and whether STRICT was requested. `None` for any other statement.
pub(super) fn split_returning_into(sql: &str) -> Result<Option<(String, Vec<String>, bool)>> {
    let toks = sql_scan::tokens(sql);
    let Some(first) = toks.first() else {
        return Ok(None);
    };
    if !(first.is_word(sql, "INSERT") || first.is_word(sql, "UPDATE") || first.is_word(sql, "DELETE")) {
        return Ok(None);
    }
    let Some(returning) = toks.iter().position(|t| t.depth == 0 && t.is_word(sql, "RETURNING")) else {
        return Ok(None);
    };
    let Some(into) = toks
        .iter()
        .enumerate()
        .skip(returning + 1)
        .find(|(_, t)| t.depth == 0 && t.is_word(sql, "INTO"))
        .map(|(i, _)| i)
    else {
        return Ok(None);
    };
    let mut targets = toks.get(into + 1..).unwrap_or(&[]);
    if targets.last().is_some_and(|t| t.is_punct(sql, ';')) {
        targets = targets.get(..targets.len() - 1).unwrap_or(&[]);
    }
    let strict = targets.first().is_some_and(|t| t.is_word(sql, "STRICT"));
    if strict {
        targets = targets.get(1..).unwrap_or(&[]);
    }
    let names = target_names(sql, targets, "RETURNING … INTO")?;
    let statement = toks
        .get(into)
        .and_then(|t| sql.get(..t.start))
        .unwrap_or(sql)
        .trim_end()
        .to_string();
    Ok(Some((statement, names, strict)))
}

/// Does `SELECT … INTO STRICT …` say STRICT?
pub(super) fn select_into_is_strict(sql: &str) -> bool {
    let toks = sql_scan::tokens(sql);
    toks.iter().enumerate().any(|(i, t)| {
        t.depth == 0 && t.is_word(sql, "INTO") && toks.get(i + 1).is_some_and(|next| next.is_word(sql, "STRICT"))
    })
}

/// A name as a routine writes it: unquoted as written, quoted without its quotes.
fn name_text(tok: &Tok, text: &str) -> Option<String> {
    matches!(tok.kind, TokKind::Word | TokKind::Quoted).then(|| tok.text(text).trim_matches('"').to_string())
}

/// The direction of a `FETCH` or `MOVE` in a routine: PostgreSQL allows
/// single-row directions on `FETCH ... INTO` and all scroll directions
/// (`ALL`, `FORWARD n`, `FORWARD ALL`, `BACKWARD n`, `BACKWARD ALL`) on `MOVE`.
fn cursor_direction(text: &str, toks: &[Tok], verb: &str) -> Result<FetchDirection> {
    let count = |from: usize| -> Result<i64> {
        span(text, toks.get(from..).unwrap_or(&[]))
            .replace(' ', "")
            .parse::<i64>()
            .map_err(|_| syntax(format!("{verb}: a whole number is expected after the direction")))
    };
    let single_row_only = verb.eq_ignore_ascii_case("FETCH");
    let single_row_err = || {
        Error::sql_state(
            "0A000",
            format!(
                "{verb} in a routine moves by one row: NEXT, PRIOR, FIRST, LAST, ABSOLUTE n, RELATIVE n, \
                 FORWARD or BACKWARD (got `{}`)",
                span(text, toks)
            ),
        )
    };
    let Some(first) = toks.first() else {
        return Ok(FetchDirection::Next);
    };
    let word = first.text(text).to_ascii_uppercase();
    let alone = toks.len() == 1;
    let is_second_all = toks.len() == 2 && toks.get(1).is_some_and(|t| t.is_word(text, "ALL"));
    match word.as_str() {
        "NEXT" if alone => Ok(FetchDirection::Next),
        "PRIOR" if alone => Ok(FetchDirection::Prior),
        "FIRST" if alone => Ok(FetchDirection::First),
        "LAST" if alone => Ok(FetchDirection::Last),
        "ABSOLUTE" if !alone => count(1).map(FetchDirection::Absolute),
        "RELATIVE" if !alone => count(1).map(FetchDirection::Relative),
        "FORWARD" if alone => Ok(if single_row_only {
            FetchDirection::Next
        } else {
            FetchDirection::Forward(None)
        }),
        "BACKWARD" if alone => Ok(if single_row_only {
            FetchDirection::Prior
        } else {
            FetchDirection::Backward(None)
        }),
        "ALL" if alone && !single_row_only => Ok(FetchDirection::All),
        "FORWARD" if is_second_all && !single_row_only => Ok(FetchDirection::ForwardAll),
        "FORWARD" if !single_row_only => count(1).map(|n| FetchDirection::Forward(Some(n))),
        "BACKWARD" if is_second_all && !single_row_only => Ok(FetchDirection::BackwardAll),
        "BACKWARD" if !single_row_only => count(1).map(|n| FetchDirection::Backward(Some(n))),
        _ => {
            if !single_row_only {
                if let Ok(n) = span(text, toks).replace(' ', "").parse::<i64>() {
                    return Ok(FetchDirection::Forward(Some(n)));
                }
            }
            Err(single_row_err())
        }
    }
}

/// `[direction [FROM | IN]] cursor`: the direction and the cursor's name.
fn direction_and_cursor(text: &str, toks: &[Tok], verb: &str) -> Result<(FetchDirection, String)> {
    let (name, before) = match toks.split_last() {
        Some((name, before)) => (name, before),
        None => return Err(syntax(format!("{verb}: a cursor name is expected"))),
    };
    let name = name_text(name, text).ok_or_else(|| syntax(format!("{verb}: a cursor name is expected")))?;
    let before = match before.split_last() {
        Some((last, rest)) if last.is_word(text, "FROM") || last.is_word(text, "IN") => rest,
        _ => before,
    };
    Ok((cursor_direction(text, before, verb)?, name))
}

impl ProceduralParser {
    /// In a declaration, after the variable's name: `[[NO] SCROLL] CURSOR
    /// [(arguments)] FOR | IS query;`. `None` (nothing consumed) for any
    /// other declaration.
    pub(super) fn try_parse_cursor_declaration(&mut self) -> Result<Option<CursorDeclaration>> {
        let head = self.rest().split(';').next().unwrap_or("");
        let head_toks = sql_scan::tokens(head);
        let mut at = 0usize;
        if head_toks.first().is_some_and(|t| t.is_word(head, "NO")) {
            at += 1;
        }
        if head_toks.get(at).is_some_and(|t| t.is_word(head, "SCROLL")) {
            at += 1;
        }
        if !head_toks.get(at).is_some_and(|t| t.is_word(head, "CURSOR")) {
            return Ok(None);
        }
        let text = self.parse_until_semicolon();
        let toks = sql_scan::tokens(&text);
        let mut next = at + 1;
        let mut arguments = Vec::new();
        if toks.get(next).is_some_and(|t| t.is_punct(&text, '(')) {
            let close = toks
                .iter()
                .enumerate()
                .skip(next + 1)
                .find(|(_, t)| t.depth == 0 && t.is_punct(&text, ')'))
                .map(|(i, _)| i)
                .ok_or_else(|| syntax("CURSOR: the argument list is not closed"))?;
            let inner: Vec<Tok> = toks
                .get(next + 1..close)
                .unwrap_or(&[])
                .iter()
                .map(|t| Tok {
                    depth: t.depth.saturating_sub(1),
                    ..*t
                })
                .collect();
            let mut from = 0usize;
            for i in 0..=inner.len() {
                let at_comma = inner.get(i).is_some_and(|t| t.depth == 0 && t.is_punct(&text, ','));
                if (at_comma || i == inner.len()) && !inner.is_empty() {
                    let name = inner
                        .get(from)
                        .filter(|_| i > from)
                        .and_then(|t| name_text(t, &text))
                        .ok_or_else(|| syntax("CURSOR: each argument is `name type`"))?;
                    arguments.push(name);
                    from = i + 1;
                }
            }
            next = close + 1;
        }
        let mut with_hold = false;
        if (toks.get(next).is_some_and(|t| t.is_word(&text, "WITH"))
            || toks.get(next).is_some_and(|t| t.is_word(&text, "WITHOUT")))
            && toks.get(next + 1).is_some_and(|t| t.is_word(&text, "HOLD"))
        {
            with_hold = toks.get(next).is_some_and(|t| t.is_word(&text, "WITH"));
            next += 2;
        }
        if !toks
            .get(next)
            .is_some_and(|t| t.is_word(&text, "FOR") || t.is_word(&text, "IS"))
        {
            return Err(syntax("CURSOR: FOR and the cursor's query are expected"));
        }
        let query = span(&text, toks.get(next + 1..).unwrap_or(&[])).to_string();
        if query.is_empty() {
            return Err(syntax("CURSOR: FOR and the cursor's query are expected"));
        }
        Ok(Some(CursorDeclaration {
            arguments,
            query,
            with_hold,
        }))
    }

    /// After `FOR variable IN`: is what follows up to `LOOP` something other
    /// than a range (`first .. last`)? Then it is a query or a cursor.
    pub(super) fn for_source_is_not_a_range(&self) -> bool {
        let rest = self.rest();
        let toks = sql_scan::tokens(rest);
        let end = toks
            .iter()
            .find(|t| t.depth == 0 && t.is_word(rest, "LOOP"))
            .map_or(rest.len(), |t| t.start);
        !rest.get(..end).unwrap_or(rest).contains("..")
    }

    /// `OPEN`, `FETCH … INTO`, `MOVE` and `CLOSE` of a cursor variable, after
    /// the statement was read to its `;`.
    fn parse_cursor_statement(text: &str) -> Result<ProceduralStatement> {
        let toks = sql_scan::tokens(text);
        let verb = toks
            .first()
            .map(|t| t.text(text).to_ascii_uppercase())
            .unwrap_or_default();
        let rest = toks.get(1..).unwrap_or(&[]);
        match verb.as_str() {
            "OPEN" => {
                let cursor_name = rest
                    .first()
                    .and_then(|t| name_text(t, text))
                    .ok_or_else(|| syntax("OPEN: a cursor variable is expected"))?;
                let after = rest.get(1..).unwrap_or(&[]);
                let for_at = after.iter().position(|t| t.depth == 0 && t.is_word(text, "FOR"));
                if let Some(for_at) = for_at {
                    let options_ok = after
                        .get(..for_at)
                        .unwrap_or(&[])
                        .iter()
                        .all(|t| t.is_word(text, "NO") || t.is_word(text, "SCROLL"));
                    if !options_ok {
                        return Err(syntax("OPEN: `OPEN cursor FOR query` is expected"));
                    }
                    let query_toks = after.get(for_at + 1..).unwrap_or(&[]);
                    if query_toks.first().is_some_and(|t| t.is_word(text, "EXECUTE")) {
                        let exec_toks = query_toks.get(1..).unwrap_or(&[]);
                        let using_at = exec_toks.iter().position(|t| t.depth == 0 && t.is_word(text, "USING"));
                        let cmd_end = using_at.unwrap_or(exec_toks.len());
                        let cmd = span(text, exec_toks.get(..cmd_end).unwrap_or(&[]));
                        if cmd.is_empty() {
                            return Err(syntax("OPEN … FOR EXECUTE: a command expression is expected"));
                        }
                        let mut arguments = Vec::new();
                        if let Some(using_idx) = using_at {
                            for val in split_commas(text, exec_toks.get(using_idx + 1..).unwrap_or(&[])) {
                                if val.is_empty() {
                                    return Err(syntax("OPEN … FOR EXECUTE USING: a value is missing"));
                                }
                                arguments.push(PlExpr::new(val));
                            }
                        }
                        return Ok(ProceduralStatement::OpenCursor {
                            cursor_name,
                            query: None,
                            dynamic_query: Some(PlExpr::new(cmd)),
                            arguments,
                        });
                    }
                    let query = span(text, query_toks).to_string();
                    if query.is_empty() {
                        return Err(syntax("OPEN: a query is expected after FOR"));
                    }
                    return Ok(ProceduralStatement::OpenCursor {
                        cursor_name,
                        query: Some(query),
                        dynamic_query: None,
                        arguments: Vec::new(),
                    });
                }
                let mut arguments = Vec::new();
                match after {
                    [] => {}
                    [open, inner @ .., close] if open.is_punct(text, '(') && close.is_punct(text, ')') => {
                        let inner: Vec<Tok> = inner
                            .iter()
                            .map(|t| Tok {
                                depth: t.depth.saturating_sub(1),
                                ..*t
                            })
                            .collect();
                        for value in split_commas(text, &inner) {
                            if value.is_empty() {
                                return Err(syntax("OPEN: an argument is missing"));
                            }
                            arguments.push(PlExpr::new(value));
                        }
                    }
                    _ => {
                        return Err(syntax(
                            "OPEN: `OPEN cursor`, `OPEN cursor(arguments)` or `OPEN cursor FOR query`",
                        ))
                    }
                }
                Ok(ProceduralStatement::OpenCursor {
                    cursor_name,
                    query: None,
                    dynamic_query: None,
                    arguments,
                })
            }
            "FETCH" => {
                let into = rest
                    .iter()
                    .position(|t| t.depth == 0 && t.is_word(text, "INTO"))
                    .ok_or_else(|| syntax("FETCH: INTO and its target variables are expected"))?;
                let (direction, cursor_name) = direction_and_cursor(text, rest.get(..into).unwrap_or(&[]), "FETCH")?;
                let into_variables = target_names(text, rest.get(into + 1..).unwrap_or(&[]), "FETCH … INTO")?;
                Ok(ProceduralStatement::FetchCursor {
                    cursor_name,
                    into_variables,
                    direction,
                    move_only: false,
                })
            }
            "MOVE" => {
                let (direction, cursor_name) = direction_and_cursor(text, rest, "MOVE")?;
                Ok(ProceduralStatement::FetchCursor {
                    cursor_name,
                    into_variables: Vec::new(),
                    direction,
                    move_only: true,
                })
            }
            _ => match rest {
                [name] => Ok(ProceduralStatement::CloseCursor {
                    cursor_name: name_text(name, text).ok_or_else(|| syntax("CLOSE: a cursor variable is expected"))?,
                }),
                _ => Err(syntax("CLOSE: one cursor variable is expected")),
            },
        }
    }

    /// In a declaration, after the variable's name: parse a type that names no
    /// fixed scalar type (`RECORD`, `refcursor`, `table%ROWTYPE`, `table.column%TYPE`).
    /// Returns `Some((rowtype_table, copied_type))` when matched.
    pub(super) fn parse_special_declaration_type(&mut self) -> Option<(Option<String>, Option<(String, String)>)> {
        let head = self.rest().split(';').next().unwrap_or("");
        let toks = sql_scan::tokens(head);
        let first = toks.first()?;
        if first.is_word(head, "RECORD")
            || first.is_word(head, "REFCURSOR")
            || first.is_word(head, "ANY")
            || first.is_word(head, "ANYELEMENT")
            || first.is_word(head, "ANYARRAY")
            || first.is_word(head, "ANYNONARRAY")
            || first.is_word(head, "ANYENUM")
            || first.is_word(head, "ANYRANGE")
            || first.is_word(head, "ANYMULTIRANGE")
            || first.is_word(head, "ANYCOMPATIBLE")
            || first.is_word(head, "ANYCOMPATIBLEARRAY")
            || first.is_word(head, "ANYCOMPATIBLENONARRAY")
            || first.is_word(head, "ANYCOMPATIBLERANGE")
            || first.is_word(head, "ANYCOMPATIBLEMULTIRANGE")
        {
            self.advance_bytes(first.end);
            return Some((None, None));
        }
        let pct_idx = toks.iter().take(8).enumerate().find_map(|(i, tok)| {
            let next = toks.get(i + 1)?;
            (tok.is_punct(head, '%') && (next.is_word(head, "ROWTYPE") || next.is_word(head, "TYPE"))).then_some(i)
        })?;
        let kw_tok = toks.get(pct_idx + 1)?;
        let is_rowtype = kw_tok.is_word(head, "ROWTYPE");
        let prefix_toks = toks.get(..pct_idx).unwrap_or(&[]);
        let parts: Vec<String> = prefix_toks
            .iter()
            .filter(|t| matches!(t.kind, TokKind::Word | TokKind::Quoted))
            .map(|t| sql_scan::ident_value(t, head))
            .collect();
        self.advance_bytes(kw_tok.end);
        if is_rowtype {
            let table = if parts.is_empty() { None } else { Some(parts.join(".")) };
            Some((table, None))
        } else {
            let copied = match parts.as_slice() {
                [var] => Some((String::new(), var.clone())),
                [table, col] => Some((table.clone(), col.clone())),
                [schema, table, col] => Some((format!("{schema}.{table}"), col.clone())),
                _ => None,
            };
            Some((None, copied))
        }
    }

    /// `RAISE …;` after the keyword.
    pub(super) fn parse_pg_raise(&mut self) -> Result<ProceduralStatement> {
        let text = self.parse_until_semicolon();
        let toks = sql_scan::tokens(&text);
        let mut at = 0usize;
        let mut level = RaiseLevel::Exception;
        if let Some(first) = toks.first() {
            for (word, named) in [
                ("EXCEPTION", RaiseLevel::Exception),
                ("WARNING", RaiseLevel::Warning),
                ("NOTICE", RaiseLevel::Notice),
                ("INFO", RaiseLevel::Info),
                ("LOG", RaiseLevel::Log),
                ("DEBUG", RaiseLevel::Debug),
            ] {
                if first.is_word(&text, word) {
                    level = named;
                    at = 1;
                    break;
                }
            }
        }
        let using = toks
            .iter()
            .enumerate()
            .skip(at)
            .find(|(_, t)| t.depth == 0 && t.is_word(&text, "USING"))
            .map(|(i, _)| i);
        let head = toks.get(at..using.unwrap_or(toks.len())).unwrap_or(&[]);

        let mut condition = None;
        let mut format = None;
        let mut args = Vec::new();
        match head.first() {
            None => {}
            Some(first) if first.kind == TokKind::Str => {
                format = Some(string_value(first, &text, "the RAISE format")?);
                let rest = head.get(1..).unwrap_or(&[]);
                if let Some(comma) = rest.first() {
                    if !comma.is_punct(&text, ',') {
                        return Err(syntax("RAISE: a comma is expected after the format string"));
                    }
                    for arg in split_commas(&text, rest.get(1..).unwrap_or(&[])) {
                        if arg.is_empty() {
                            return Err(syntax("RAISE: an argument is missing"));
                        }
                        args.push(PlExpr::new(arg));
                    }
                }
            }
            Some(first) if first.is_word(&text, "SQLSTATE") => match head {
                [_, code, rest @ ..] if code.kind == TokKind::Str => {
                    let code = string_value(code, &text, "the SQLSTATE of RAISE")?;
                    if code.len() != 5 || !code.bytes().all(|b| b.is_ascii_digit() || b.is_ascii_uppercase()) {
                        return Err(syntax(format!("RAISE: invalid SQLSTATE code '{code}'")));
                    }
                    condition = Some(code);
                    if let Some(fmt) = rest.first() {
                        if fmt.kind != TokKind::Str {
                            return Err(syntax("RAISE: SQLSTATE takes one quoted code"));
                        }
                        format = Some(string_value(fmt, &text, "the RAISE format")?);
                        let after_fmt = rest.get(1..).unwrap_or(&[]);
                        if let Some(comma) = after_fmt.first() {
                            if !comma.is_punct(&text, ',') {
                                return Err(syntax("RAISE: a comma is expected after the format string"));
                            }
                            for arg in split_commas(&text, after_fmt.get(1..).unwrap_or(&[])) {
                                if arg.is_empty() {
                                    return Err(syntax("RAISE: an argument is missing"));
                                }
                                args.push(PlExpr::new(arg));
                            }
                        }
                    }
                }
                _ => return Err(syntax("RAISE: SQLSTATE takes one quoted code")),
            },
            Some(first) if first.kind == TokKind::Word && head.len() == 1 => {
                let name = first.text(&text).to_ascii_lowercase();
                let code = condition_sqlstate(&name)
                    .ok_or_else(|| Error::sql_state("42704", format!("unrecognized exception condition \"{name}\"")))?;
                condition = Some(code.to_string());
            }
            Some(_) => {
                return Err(syntax(
                    "RAISE: a format string, a condition name or SQLSTATE 'code' is expected",
                ))
            }
        }

        let mut options = Vec::new();
        if let Some(using) = using {
            for part in split_commas(&text, toks.get(using + 1..).unwrap_or(&[])) {
                let Some((name, value)) = part.split_once('=') else {
                    return Err(syntax(format!("RAISE … USING: `{part}` is not `option = value`")));
                };
                let name = name.trim().trim_end_matches(':').trim().to_ascii_uppercase();
                if !matches!(
                    name.as_str(),
                    "MESSAGE"
                        | "DETAIL"
                        | "HINT"
                        | "ERRCODE"
                        | "COLUMN"
                        | "CONSTRAINT"
                        | "DATATYPE"
                        | "TABLE"
                        | "SCHEMA"
                ) {
                    return Err(Error::sql_state(
                        "0A000",
                        format!("RAISE … USING {name} is not supported"),
                    ));
                }
                if value.trim().is_empty() || options.iter().any(|(seen, _): &(String, PlExpr)| *seen == name) {
                    return Err(syntax(format!("RAISE … USING {name}: one value is expected")));
                }
                options.push((name, PlExpr::new(value.trim())));
            }
        }
        if format.is_some() && options.iter().any(|(name, _)| name == "MESSAGE") {
            return Err(syntax("RAISE: USING MESSAGE cannot be given with a format string"));
        }
        if condition.is_some() && options.iter().any(|(name, _)| name == "ERRCODE") {
            return Err(syntax("RAISE: USING ERRCODE cannot be given with a condition"));
        }
        Ok(ProceduralStatement::Raise {
            level,
            condition,
            format,
            args,
            options,
        })
    }

    /// `GET DIAGNOSTICS` and `EXECUTE` (dynamic SQL); `None` for anything else.
    pub(super) fn try_parse_pg_statement(&mut self) -> Result<Option<ProceduralStatement>> {
        if self.dialect == ProceduralDialect::TSql {
            return Ok(None);
        }
        if self.check_keyword("ASSERT") {
            let after = self.rest().get("ASSERT".len()..).unwrap_or("").trim_start();
            if !(after.starts_with(":=") || after.starts_with('=')) {
                let text = self.parse_until_semicolon();
                let toks = sql_scan::tokens(&text);
                let body_toks = toks.get(1..).unwrap_or(&[]);
                let parts = split_commas(&text, body_toks);
                let cond_str = parts.first().copied().unwrap_or("").trim();
                if cond_str.is_empty() {
                    return Err(syntax("ASSERT: a boolean condition is expected"));
                }
                let message = match parts.get(1..) {
                    None | Some([]) => None,
                    Some([msg]) => {
                        let m = msg.trim();
                        if m.is_empty() {
                            return Err(syntax("ASSERT: message expression is empty"));
                        }
                        Some(PlExpr::new(m))
                    }
                    Some(_) => return Err(syntax("ASSERT takes at most two arguments: condition [, message]")),
                };
                return Ok(Some(ProceduralStatement::Assert {
                    condition: PlExpr::new(cond_str),
                    message,
                }));
            }
        }
        if self.check_keyword("GET") {
            let save = (self.pos, self.line, self.col);
            let text = self.parse_until_semicolon();
            let toks = sql_scan::tokens(&text);
            let mut at = 1usize;
            let mut stacked = false;
            if toks.get(at).is_some_and(|t| t.is_word(&text, "CURRENT")) {
                at += 1;
            } else if toks.get(at).is_some_and(|t| t.is_word(&text, "STACKED")) {
                stacked = true;
                at += 1;
            }
            if !toks.get(at).is_some_and(|t| t.is_word(&text, "DIAGNOSTICS")) {
                (self.pos, self.line, self.col) = save;
                return Ok(None);
            }
            let item_parts = split_commas(&text, toks.get(at + 1..).unwrap_or(&[]));
            let mut items = Vec::with_capacity(item_parts.len());
            for part in item_parts {
                let p_toks = sql_scan::tokens(part);
                let target = p_toks
                    .first()
                    .filter(|t| matches!(t.kind, TokKind::Word | TokKind::Quoted))
                    .map(|t| t.text(part).trim_matches('"').to_string())
                    .ok_or_else(|| syntax("GET DIAGNOSTICS: a variable name is expected"))?;
                let mut eq_idx = 1usize;
                if p_toks.get(eq_idx).is_some_and(|t| t.is_punct(part, ':')) {
                    eq_idx += 1;
                }
                if !p_toks.get(eq_idx).is_some_and(|t| t.is_punct(part, '=')) {
                    return Err(syntax("GET DIAGNOSTICS: `variable = item` is expected"));
                }
                let item_name = match p_toks.get(eq_idx + 1..).unwrap_or(&[]) {
                    [one] if one.kind == TokKind::Word => one.text(part).to_ascii_uppercase(),
                    _ => return Err(syntax("GET DIAGNOSTICS: a diagnostic item name is expected")),
                };
                if stacked {
                    if !matches!(
                        item_name.as_str(),
                        "RETURNED_SQLSTATE"
                            | "MESSAGE_TEXT"
                            | "PG_EXCEPTION_DETAIL"
                            | "PG_EXCEPTION_HINT"
                            | "PG_EXCEPTION_CONTEXT"
                            | "COLUMN_NAME"
                            | "CONSTRAINT_NAME"
                            | "PG_DATATYPE_NAME"
                            | "DATATYPE_NAME"
                            | "TABLE_NAME"
                            | "SCHEMA_NAME"
                    ) {
                        return Err(Error::sql_state(
                            "42601",
                            format!("unrecognized GET STACKED DIAGNOSTICS item \"{item_name}\""),
                        ));
                    }
                } else if !matches!(item_name.as_str(), "ROW_COUNT" | "PG_CONTEXT") {
                    return Err(Error::sql_state(
                        "0A000",
                        format!("GET DIAGNOSTICS: item `{item_name}` is not supported (ROW_COUNT and PG_CONTEXT are)"),
                    ));
                }
                items.push((target, item_name));
            }
            if items.is_empty() {
                return Err(syntax("GET DIAGNOSTICS: at least one `variable = item` is expected"));
            }
            if !stacked {
                if let [(target, item)] = items.as_slice() {
                    if item == "ROW_COUNT" {
                        return Ok(Some(ProceduralStatement::Assignment {
                            target: target.clone(),
                            value: PlExpr::new(ROW_COUNT_EXPR),
                        }));
                    }
                }
            }
            return Ok(Some(ProceduralStatement::GetDiagnostics { stacked, items }));
        }
        let cursor_verb = ["OPEN", "FETCH", "MOVE", "CLOSE"]
            .into_iter()
            .find(|verb| self.check_keyword(verb));
        // A variable of one of those names being assigned is not a cursor statement.
        let assigned = cursor_verb.is_some_and(|verb| {
            let after = self.rest().get(verb.len()..).unwrap_or("").trim_start();
            after.starts_with(":=") || after.starts_with('=')
        });
        if cursor_verb.is_some() && !assigned {
            let text = self.parse_until_semicolon();
            return Self::parse_cursor_statement(&text).map(Some);
        }
        if self.check_keyword("EXECUTE") {
            let text = self.parse_until_semicolon();
            let toks = sql_scan::tokens(&text);
            let clause = |word: &str| {
                toks.iter()
                    .enumerate()
                    .skip(1)
                    .find(|(_, t)| t.depth == 0 && t.is_word(&text, word))
                    .map(|(i, _)| i)
            };
            let into = clause("INTO");
            let using = clause("USING");
            let end = toks.len();
            let command_end = into.unwrap_or(end).min(using.unwrap_or(end));
            let command = span(&text, toks.get(1..command_end).unwrap_or(&[]));
            if command.is_empty() {
                return Err(syntax("EXECUTE: a command string is expected"));
            }
            let (strict, into_variables) = if let Some(into) = into {
                let stop = using.filter(|u| *u > into).unwrap_or(end);
                let mut targets = toks.get(into + 1..stop).unwrap_or(&[]);
                let strict = targets.first().is_some_and(|t| t.is_word(&text, "STRICT"));
                if strict {
                    targets = targets.get(1..).unwrap_or(&[]);
                }
                (strict, target_names(&text, targets, "EXECUTE … INTO")?)
            } else {
                (false, Vec::new())
            };
            let mut using_parameters = Vec::new();
            if let Some(using) = using {
                let stop = into.filter(|i| *i > using).unwrap_or(end);
                for value in split_commas(&text, toks.get(using + 1..stop).unwrap_or(&[])) {
                    if value.is_empty() {
                        return Err(syntax("EXECUTE … USING: a value is missing"));
                    }
                    using_parameters.push(PlExpr::new(value));
                }
            }
            return Ok(Some(ProceduralStatement::ExecuteDynamic {
                sql_expression: PlExpr::new(command),
                into_variables,
                using_parameters,
                strict,
            }));
        }
        Ok(None)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn one(body: &str) -> ProceduralStatement {
        let mut parser = ProceduralParser::new(body);
        let block = parser.parse_block().unwrap();
        assert_eq!(block.statements.len(), 1, "{:?}", block.statements);
        block.statements.into_iter().next().unwrap()
    }

    #[test]
    fn raise_forms_are_read() {
        match one("BEGIN RAISE NOTICE 'a % b %', x + 1, f(y, 2); END") {
            ProceduralStatement::Raise {
                level, format, args, ..
            } => {
                assert_eq!(level, RaiseLevel::Notice);
                assert_eq!(format.as_deref(), Some("a % b %"));
                assert_eq!(args, [PlExpr::new("x + 1"), PlExpr::new("f(y, 2)")]);
            }
            other => panic!("{other:?}"),
        }
        match one("BEGIN RAISE EXCEPTION 'it''s %', n USING ERRCODE = 'P0042', HINT = 'try ' || n, DETAIL := 'd'; END")
        {
            ProceduralStatement::Raise { format, options, .. } => {
                assert_eq!(format.as_deref(), Some("it's %"));
                let names: Vec<&str> = options.iter().map(|(n, _)| n.as_str()).collect();
                assert_eq!(names, ["ERRCODE", "HINT", "DETAIL"]);
                assert_eq!(options[1].1, PlExpr::new("'try ' || n"));
            }
            other => panic!("{other:?}"),
        }
        match one("BEGIN RAISE unique_violation USING MESSAGE = 'dup'; END") {
            ProceduralStatement::Raise { condition, format, .. } => {
                assert_eq!(condition.as_deref(), Some("23505"));
                assert!(format.is_none());
            }
            other => panic!("{other:?}"),
        }
        match one("BEGIN RAISE SQLSTATE 'AB123'; END") {
            ProceduralStatement::Raise { condition, .. } => assert_eq!(condition.as_deref(), Some("AB123")),
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            one("BEGIN RAISE; END"),
            ProceduralStatement::Raise {
                condition: None,
                format: None,
                ..
            }
        ));
        let mut bad = ProceduralParser::new("BEGIN RAISE no_such_condition; END");
        assert!(bad.parse_block().is_err());
    }

    #[test]
    fn get_diagnostics_execute_and_returning_into_are_read() {
        match one("BEGIN GET DIAGNOSTICS n = ROW_COUNT; END") {
            ProceduralStatement::Assignment { target, value } => {
                assert_eq!(target, "n");
                assert_eq!(value.text, ROW_COUNT_EXPR);
            }
            other => panic!("{other:?}"),
        }
        match one("BEGIN EXECUTE 'SELECT a FROM t WHERE id = $1 AND s = $2' INTO STRICT v USING k, 'x, y'; END") {
            ProceduralStatement::ExecuteDynamic {
                sql_expression,
                into_variables,
                using_parameters,
                strict,
            } => {
                assert_eq!(sql_expression.text, "'SELECT a FROM t WHERE id = $1 AND s = $2'");
                assert_eq!(into_variables, ["v"]);
                assert_eq!(using_parameters, [PlExpr::new("k"), PlExpr::new("'x, y'")]);
                assert!(strict);
            }
            other => panic!("{other:?}"),
        }
        match one("BEGIN EXECUTE 'DELETE FROM ' || tbl USING a INTO n; END") {
            ProceduralStatement::ExecuteDynamic {
                sql_expression,
                into_variables,
                using_parameters,
                strict,
            } => {
                assert_eq!(sql_expression.text, "'DELETE FROM ' || tbl");
                assert_eq!(into_variables, ["n"]);
                assert_eq!(using_parameters, [PlExpr::new("a")]);
                assert!(!strict);
            }
            other => panic!("{other:?}"),
        }
        match one("BEGIN INSERT INTO t (v) VALUES (x) RETURNING id, v INTO new_id, new_v; END") {
            ProceduralStatement::Execute {
                sql,
                into_variables,
                strict,
            } => {
                assert_eq!(sql, "INSERT INTO t (v) VALUES (x) RETURNING id, v");
                assert_eq!(into_variables, ["new_id", "new_v"]);
                assert!(!strict);
            }
            other => panic!("{other:?}"),
        }
        match one("BEGIN SELECT a INTO STRICT v FROM t; END") {
            ProceduralStatement::SelectInto { strict, variables, .. } => {
                assert!(strict);
                assert_eq!(variables, ["v"]);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn cursor_variables_are_read() {
        let mut parser = ProceduralParser::new(
            "DECLARE c CURSOR FOR SELECT id FROM t; \
             k NO SCROLL CURSOR (lo INT, hi INT) FOR SELECT id FROM t WHERE id BETWEEN lo AND hi; \
             rc refcursor; n INT; \
             BEGIN OPEN c; OPEN k(1, n + 1); OPEN rc FOR SELECT 1; \
             FETCH c INTO n; FETCH LAST FROM c INTO n; FETCH RELATIVE -2 FROM c INTO n; \
             MOVE FIRST IN c; MOVE c; CLOSE c; \
             FOR r IN k(1, 2) LOOP NULL; END LOOP; END",
        );
        let block = parser.parse_block().unwrap();
        let c = block.declarations[0].cursor.as_ref().unwrap();
        assert_eq!(c.arguments, Vec::<String>::new());
        assert_eq!(c.query, "SELECT id FROM t");
        let k = block.declarations[1].cursor.as_ref().unwrap();
        assert_eq!(k.arguments, ["lo", "hi"]);
        assert_eq!(k.query, "SELECT id FROM t WHERE id BETWEEN lo AND hi");
        assert!(block.declarations[2].cursor.is_none() && block.declarations[2].data_type.is_none());
        let s = &block.statements;
        assert_eq!(s.len(), 10, "{s:?}");
        assert!(
            matches!(&s[0], ProceduralStatement::OpenCursor { cursor_name, query: None, dynamic_query: None, arguments }
            if cursor_name == "c" && arguments.is_empty())
        );
        assert!(matches!(&s[1], ProceduralStatement::OpenCursor { arguments, .. }
            if *arguments == [PlExpr::new("1"), PlExpr::new("n + 1")]));
        assert!(matches!(&s[2], ProceduralStatement::OpenCursor { query: Some(q), .. } if q == "SELECT 1"));
        assert!(
            matches!(&s[3], ProceduralStatement::FetchCursor { direction: FetchDirection::Next, move_only: false, into_variables, .. }
            if *into_variables == ["n"])
        );
        assert!(
            matches!(&s[4], ProceduralStatement::FetchCursor { direction: FetchDirection::Last, cursor_name, .. } if cursor_name == "c")
        );
        assert!(matches!(
            &s[5],
            ProceduralStatement::FetchCursor {
                direction: FetchDirection::Relative(-2),
                ..
            }
        ));
        assert!(matches!(
            &s[6],
            ProceduralStatement::FetchCursor {
                direction: FetchDirection::First,
                move_only: true,
                ..
            }
        ));
        assert!(matches!(
            &s[7],
            ProceduralStatement::FetchCursor {
                direction: FetchDirection::Next,
                move_only: true,
                ..
            }
        ));
        assert!(matches!(&s[8], ProceduralStatement::CloseCursor { cursor_name } if cursor_name == "c"));
        assert!(matches!(&s[9], ProceduralStatement::ForQuery { query, .. } if query == "k(1, 2)"));
        let mut many = ProceduralParser::new("BEGIN FETCH FORWARD 5 FROM c INTO n; END");
        assert!(many.parse_block().is_err());
    }

    #[test]
    fn record_and_copied_types_declare_untyped_variables() {
        let mut parser = ProceduralParser::new(
            "DECLARE r RECORD; row_of t%ROWTYPE; like_col public.t.id%TYPE; n INT := 3; BEGIN NULL; END",
        );
        let block = parser.parse_block().unwrap();
        let names: Vec<&str> = block.declarations.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(names, ["r", "row_of", "like_col", "n"]);
        assert!(block.declarations[0].data_type.is_none());
        assert!(block.declarations[1].data_type.is_none());
        assert!(block.declarations[2].data_type.is_none());
        assert!(block.declarations[3].data_type.is_some());
    }
}
