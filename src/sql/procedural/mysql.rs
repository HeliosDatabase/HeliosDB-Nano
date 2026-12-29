//! MySQL stored-program body translator (procedures, functions, and triggers).
//!
//! Parses MySQL compound statements (`BEGIN ... END`, `DECLARE`, `SET`, `IF`, `CASE`,
//! `WHILE ... DO ... END WHILE`, `REPEAT ... UNTIL ... END REPEAT`, `LOOP ... END LOOP`,
//! `LEAVE`, `ITERATE`, cursors, `DECLARE ... HANDLER FOR`, `SIGNAL`, `RESIGNAL`) and
//! lowers them into canonical PL/pgSQL block source for [`super::ProceduralParser`].

use crate::sql::trigger_exec::TRIGGER_UNSUPPORTED_MARKER;
use crate::{Error, Result};
use std::collections::{HashMap, HashSet};

/// Context in which a MySQL body is translated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MysqlBodyContext {
    Procedure,
    Function,
    Trigger,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokKind {
    Word,
    Backtick,
    DQuote,
    SQuote,
    Number,
    Punct,
}

#[derive(Debug, Clone)]
struct MTok {
    kind: TokKind,
    start: usize,
    end: usize,
}

impl MTok {
    fn text<'a>(&self, src: &'a str) -> &'a str {
        src.get(self.start..self.end).unwrap_or("")
    }

    fn is_word(&self, src: &str, kw: &str) -> bool {
        self.kind == TokKind::Word && self.text(src).eq_ignore_ascii_case(kw)
    }

    fn is_punct(&self, src: &str, ch: char) -> bool {
        self.kind == TokKind::Punct && self.text(src) == ch.encode_utf8(&mut [0; 4])
    }

    fn ident_name(&self, src: &str) -> Option<String> {
        let raw = self.text(src);
        match self.kind {
            TokKind::Word => Some(raw.to_string()),
            TokKind::Backtick => Some(
                raw.strip_prefix('`')
                    .and_then(|s| s.strip_suffix('`'))
                    .unwrap_or(raw)
                    .replace("``", "`"),
            ),
            TokKind::DQuote => Some(
                raw.strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                    .unwrap_or(raw)
                    .replace("\"\"", "\""),
            ),
            _ => None,
        }
    }
}

fn syntax_err(ctx: MysqlBodyContext, msg: impl Into<String>) -> Error {
    let msg = msg.into();
    match ctx {
        MysqlBodyContext::Trigger => Error::query_execution(format!("{msg}: {TRIGGER_UNSUPPORTED_MARKER}")),
        MysqlBodyContext::Procedure | MysqlBodyContext::Function => Error::sql_state("42601", msg),
    }
}

/// Tokenize MySQL source, skipping comments (`--`, `#`, `/* ... */`) while keeping byte spans.
fn tokenize_mysql(src: &str) -> Vec<MTok> {
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut out = Vec::new();
    let mut i = 0usize;

    while let Some(&b) = bytes.get(i) {
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // `--` comment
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
        // `#` comment (outside JSON `#>` / `#>>` / `#-`)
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
        // `/* ... */` block comment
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
        // Quoted strings and identifiers
        if matches!(b, b'\'' | b'"' | b'`') {
            let start = i;
            let quote = b;
            i += 1;
            while let Some(&c) = bytes.get(i) {
                if c == b'\\' && quote != b'`' {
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
            let kind = match quote {
                b'\'' => TokKind::SQuote,
                b'"' => TokKind::DQuote,
                _ => TokKind::Backtick,
            };
            out.push(MTok { kind, start, end: i });
            continue;
        }
        // Numbers
        if b.is_ascii_digit() {
            let start = i;
            i += 1;
            while let Some(&c) = bytes.get(i) {
                if c.is_ascii_digit() {
                    i += 1;
                } else if c == b'.' && bytes.get(i + 1) != Some(&b'.') {
                    i += 1;
                } else {
                    break;
                }
            }
            out.push(MTok {
                kind: TokKind::Number,
                start,
                end: i,
            });
            continue;
        }
        // Words (including `@var` / `@@var`)
        if b.is_ascii_alphabetic() || b == b'_' || b == b'@' || b == b'$' {
            let start = i;
            if b == b'@' && bytes.get(i + 1) == Some(&b'@') {
                i += 2;
            } else {
                i += 1;
            }
            while bytes
                .get(i)
                .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_' || *c == b'$')
            {
                i += 1;
            }
            out.push(MTok {
                kind: TokKind::Word,
                start,
                end: i,
            });
            continue;
        }
        // Multi-char operators `:=`, `<=`, `>=`, `<>`, `!=`, `..`
        if matches!(
            (b, bytes.get(i + 1).copied()),
            (b':', Some(b'='))
                | (b'<', Some(b'='))
                | (b'>', Some(b'='))
                | (b'<', Some(b'>'))
                | (b'!', Some(b'='))
                | (b'.', Some(b'.'))
        ) {
            out.push(MTok {
                kind: TokKind::Punct,
                start: i,
                end: i + 2,
            });
            i += 2;
            continue;
        }
        let ch_len = src.get(i..).and_then(|s| s.chars().next()).map_or(1, char::len_utf8);
        out.push(MTok {
            kind: TokKind::Punct,
            start: i,
            end: i + ch_len,
        });
        i += ch_len;
    }
    out
}

/// Normalize a MySQL SQL/expression fragment for the engine:
/// converts `` `ident` `` -> `"ident"` and `\'` escapes inside `'...'` -> `''`.
pub fn normalize_mysql_fragment(fragment: &str) -> String {
    normalize_mysql_fragment_with_uvars(fragment, None)
}

fn normalize_mysql_fragment_with_uvars(fragment: &str, mut user_vars: Option<&mut Vec<String>>) -> String {
    let bytes = fragment.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0usize;

    while let Some(&b) = bytes.get(i) {
        match b {
            b'`' => {
                i += 1;
                let mut ident = String::new();
                while let Some(&c) = bytes.get(i) {
                    if c == b'`' {
                        if bytes.get(i + 1) == Some(&b'`') {
                            ident.push('`');
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    if let Some(ch) = fragment.get(i..).and_then(|s| s.chars().next()) {
                        ident.push(ch);
                        i += ch.len_utf8();
                    } else {
                        i += 1;
                    }
                }
                out.push('"');
                out.push_str(&ident.replace('"', "\"\""));
                out.push('"');
            }
            b'"' => {
                out.push('"');
                i += 1;
                while let Some(&c) = bytes.get(i) {
                    if c == b'"' {
                        if bytes.get(i + 1) == Some(&b'"') {
                            out.push_str("\"\"");
                            i += 2;
                            continue;
                        }
                        out.push('"');
                        i += 1;
                        break;
                    }
                    if let Some(ch) = fragment.get(i..).and_then(|s| s.chars().next()) {
                        out.push(ch);
                        i += ch.len_utf8();
                    } else {
                        i += 1;
                    }
                }
            }
            b'\'' => {
                out.push('\'');
                i += 1;
                while let Some(&c) = bytes.get(i) {
                    if c == b'\\' {
                        match bytes.get(i + 1).copied() {
                            Some(b'\'') => {
                                out.push_str("''");
                                i += 2;
                                continue;
                            }
                            Some(b'\\') => {
                                out.push('\\');
                                i += 2;
                                continue;
                            }
                            Some(b'n') => {
                                out.push('\n');
                                i += 2;
                                continue;
                            }
                            Some(b'r') => {
                                out.push('\r');
                                i += 2;
                                continue;
                            }
                            Some(b't') => {
                                out.push('\t');
                                i += 2;
                                continue;
                            }
                            // `\x` is `x` for every other character.
                            Some(_) => {
                                i += 1;
                                if let Some(ch) = fragment.get(i..).and_then(|s| s.chars().next()) {
                                    out.push(ch);
                                    i += ch.len_utf8();
                                } else {
                                    i += 1;
                                }
                                continue;
                            }
                            None => {
                                i += 1;
                                break;
                            }
                        }
                    }
                    if c == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            out.push_str("''");
                            i += 2;
                            continue;
                        }
                        out.push('\'');
                        i += 1;
                        break;
                    }
                    if let Some(ch) = fragment.get(i..).and_then(|s| s.chars().next()) {
                        out.push(ch);
                        i += ch.len_utf8();
                    } else {
                        i += 1;
                    }
                }
            }
            b'@' => {
                if bytes.get(i + 1) == Some(&b'@') {
                    out.push_str("@@");
                    i += 2;
                    continue;
                }
                let before_ok = i == 0
                    || !bytes.get(i - 1).is_some_and(|prev| {
                        prev.is_ascii_alphanumeric()
                            || matches!(prev, b'_' | b'$' | b'@' | b'\'' | b'"' | b'`' | b'<' | b'-')
                    });
                if before_ok && bytes.get(i + 1).is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_') {
                    if let Some(ref mut vars) = user_vars {
                        let start = i + 1;
                        let mut end = start;
                        while bytes.get(end).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_') {
                            end += 1;
                        }
                        let lower = fragment.get(start..end).unwrap_or("").to_ascii_lowercase();
                        if !vars.contains(&lower) {
                            vars.push(lower.clone());
                        }
                        out.push_str("__hdb_uvar_");
                        out.push_str(&lower);
                        i = end;
                        continue;
                    }
                }
                out.push('@');
                i += 1;
            }
            _ => {
                if let Some(ch) = fragment.get(i..).and_then(|s| s.chars().next()) {
                    out.push(ch);
                    i += ch.len_utf8();
                } else {
                    i += 1;
                }
            }
        }
    }
    out.trim().to_string()
}

/// Map a MySQL type specification to a PL/pgSQL type string.
pub fn map_mysql_type_name(raw_type: &str) -> String {
    let trimmed = raw_type.trim();
    let upper = trimmed.to_ascii_uppercase();
    let base_end = upper.find(|c: char| !c.is_ascii_alphabetic()).unwrap_or(upper.len());
    let base = upper.get(..base_end).unwrap_or("");
    let rest = trimmed.get(base_end..).unwrap_or("").trim();
    let is_unsigned = upper.contains("UNSIGNED");

    match base {
        "TINYINT" => {
            if rest.starts_with("(1)") && !is_unsigned {
                "SMALLINT".to_string()
            } else {
                "SMALLINT".to_string()
            }
        }
        "SMALLINT" => {
            if is_unsigned {
                "INTEGER".to_string()
            } else {
                "SMALLINT".to_string()
            }
        }
        "MEDIUMINT" | "INT" | "INTEGER" => {
            if is_unsigned {
                "BIGINT".to_string()
            } else {
                "INTEGER".to_string()
            }
        }
        "BIGINT" => {
            if is_unsigned {
                "NUMERIC".to_string()
            } else {
                "BIGINT".to_string()
            }
        }
        "FLOAT" => "FLOAT4".to_string(),
        "DOUBLE" | "REAL" => "FLOAT8".to_string(),
        "DECIMAL" | "DEC" | "NUMERIC" | "FIXED" => {
            if let Some(close) = rest.find(')') {
                let modifier = rest.get(..=close).unwrap_or("");
                format!("NUMERIC{modifier}")
            } else {
                "NUMERIC".to_string()
            }
        }
        "CHAR" | "VARCHAR" | "NVARCHAR" | "NCHAR" => {
            if let Some(close) = rest.find(')') {
                let modifier = rest.get(..=close).unwrap_or("");
                format!("VARCHAR{modifier}")
            } else {
                "VARCHAR(255)".to_string()
            }
        }
        "TINYTEXT" | "TEXT" | "MEDIUMTEXT" | "LONGTEXT" | "ENUM" | "SET" => "TEXT".to_string(),
        "BOOL" | "BOOLEAN" | "BIT" => "BOOLEAN".to_string(),
        "DATE" | "YEAR" => "DATE".to_string(),
        "TIME" => "TIME".to_string(),
        "DATETIME" | "TIMESTAMP" => "TIMESTAMP".to_string(),
        "JSON" => "JSON".to_string(),
        "BINARY" | "VARBINARY" | "TINYBLOB" | "BLOB" | "MEDIUMBLOB" | "LONGBLOB" => "BYTEA".to_string(),
        _ => "TEXT".to_string(),
    }
}

fn mysql_errno_to_sqlstate(errno: u32) -> &'static str {
    match errno {
        1048 => "23502",
        1062 => "23505",
        1216 | 1217 | 1451 | 1452 => "23503",
        1329 => "02000",
        1365 => "22012",
        1406 => "22001",
        1644 => "45000",
        3819 => "23514",
        _ => "HY000",
    }
}

struct Translator<'a> {
    src: &'a str,
    toks: Vec<MTok>,
    pos: usize,
    ctx: MysqlBodyContext,
    declared_vars: Vec<HashSet<String>>,
    conditions: Vec<HashMap<String, String>>,
    user_vars: Vec<String>,
    prepared_stmts: Vec<String>,
}

impl<'a> Translator<'a> {
    fn new(src: &'a str, ctx: MysqlBodyContext, initial_vars: &[String]) -> Self {
        let mut root_vars = HashSet::new();
        for v in initial_vars {
            root_vars.insert(v.to_lowercase());
        }
        Self {
            src,
            toks: tokenize_mysql(src),
            pos: 0,
            ctx,
            declared_vars: vec![root_vars],
            conditions: vec![HashMap::new()],
            user_vars: Vec::new(),
            prepared_stmts: Vec::new(),
        }
    }

    fn normalize_fragment(&mut self, fragment: &str) -> String {
        if self.ctx == MysqlBodyContext::Trigger {
            normalize_mysql_fragment(fragment)
        } else {
            normalize_mysql_fragment_with_uvars(fragment, Some(&mut self.user_vars))
        }
    }

    fn record_user_var(&mut self, name: &str) -> String {
        let lower = name.trim().to_ascii_lowercase();
        if !self.user_vars.contains(&lower) {
            self.user_vars.push(lower.clone());
        }
        lower
    }

    fn record_prepared_stmt(&mut self, name: &str) -> String {
        let lower = name.trim().to_ascii_lowercase();
        if !self.prepared_stmts.contains(&lower) {
            self.prepared_stmts.push(lower.clone());
        }
        lower
    }

    fn peek(&self) -> Option<&MTok> {
        self.toks.get(self.pos)
    }

    fn peek_at(&self, offset: usize) -> Option<&MTok> {
        self.toks.get(self.pos + offset)
    }

    fn at_word(&self, kw: &str) -> bool {
        self.peek().is_some_and(|t| t.is_word(self.src, kw))
    }

    fn eat_word(&mut self, kw: &str) -> bool {
        if self.at_word(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_word(&mut self, kw: &str) -> Result<()> {
        if self.eat_word(kw) {
            Ok(())
        } else {
            let found = self
                .peek()
                .map_or_else(|| "end of body".to_string(), |t| t.text(self.src).to_string());
            Err(syntax_err(
                self.ctx,
                format!("expected `{kw}` in stored program body, found `{found}`"),
            ))
        }
    }

    fn eat_semis(&mut self) {
        while self.peek().is_some_and(|t| t.is_punct(self.src, ';')) {
            self.pos += 1;
        }
    }

    fn is_var_declared(&self, name: &str) -> bool {
        let lower = name.to_lowercase();
        self.declared_vars.iter().any(|s| s.contains(&lower))
    }

    fn resolve_condition(&self, name: &str) -> Option<String> {
        let lower = name.to_lowercase();
        self.conditions.iter().rev().find_map(|m| m.get(&lower).cloned())
    }

    /// Read tokens until a depth-0 semicolon, consuming the semicolon and returning `(start_byte, end_byte, slice)`.
    fn read_to_semi(&mut self) -> Result<(usize, usize, usize)> {
        let start_idx = self.pos;
        let Some(first) = self.toks.get(start_idx) else {
            return Err(syntax_err(self.ctx, "unexpected end of stored program body"));
        };
        let start_byte = first.start;
        let mut depth = 0usize;
        while let Some(tok) = self.peek() {
            if tok.is_punct(self.src, '(') {
                depth += 1;
            } else if tok.is_punct(self.src, ')') {
                depth = depth.saturating_sub(1);
            } else if depth == 0 && tok.is_punct(self.src, ';') {
                let end_idx = self.pos;
                let end_byte = self
                    .toks
                    .get(end_idx.saturating_sub(1))
                    .map_or(start_byte, |prev| prev.end);
                self.pos += 1;
                return Ok((start_byte, end_byte, end_idx));
            }
            self.pos += 1;
        }
        let end_idx = self.pos;
        let end_byte = self
            .toks
            .get(end_idx.saturating_sub(1))
            .map_or(start_byte, |prev| prev.end);
        Ok((start_byte, end_byte, end_idx))
    }

    /// Read expression tokens until one of `stop_words` at paren/CASE depth 0 (not consuming the stop word).
    fn read_until_word(&mut self, stop_words: &[&str]) -> Result<String> {
        let Some(first) = self.peek() else {
            return Err(syntax_err(self.ctx, "expected expression in stored program body"));
        };
        let start_byte = first.start;
        let mut end_byte = start_byte;
        let mut depth = 0usize;
        let mut case_depth = 0usize;
        while let Some(tok) = self.peek() {
            if tok.is_punct(self.src, '(') {
                depth += 1;
            } else if tok.is_punct(self.src, ')') {
                if depth == 0 {
                    break;
                }
                depth -= 1;
            } else if depth == 0 {
                if tok.is_word(self.src, "CASE") {
                    case_depth += 1;
                } else if tok.is_word(self.src, "END") && case_depth > 0 {
                    case_depth -= 1;
                } else if case_depth == 0
                    && (tok.is_punct(self.src, ';') || stop_words.iter().any(|w| tok.is_word(self.src, w)))
                {
                    break;
                }
            }
            end_byte = tok.end;
            self.pos += 1;
        }
        let raw = self.src.get(start_byte..end_byte).unwrap_or("");
        Ok(self.normalize_fragment(raw))
    }

    /// Read expression tokens until `..` at paren/CASE depth 0 and consume `..`.
    fn read_until_dotdot(&mut self) -> Result<String> {
        let Some(first) = self.peek() else {
            return Err(syntax_err(self.ctx, "expected range lower bound in FOR loop"));
        };
        let start_byte = first.start;
        let mut end_byte = start_byte;
        let mut depth = 0usize;
        let mut case_depth = 0usize;
        let mut found = false;
        while let Some(tok) = self.peek() {
            if tok.is_punct(self.src, '(') {
                depth += 1;
            } else if tok.is_punct(self.src, ')') {
                if depth == 0 {
                    break;
                }
                depth -= 1;
            } else if depth == 0 {
                if tok.is_word(self.src, "CASE") {
                    case_depth += 1;
                } else if tok.is_word(self.src, "END") && case_depth > 0 {
                    case_depth -= 1;
                } else if case_depth == 0 {
                    if tok.kind == TokKind::Punct && tok.text(self.src) == ".." {
                        self.pos += 1;
                        found = true;
                        break;
                    }
                    if tok.is_punct(self.src, '.') && self.peek_at(1).is_some_and(|n| n.is_punct(self.src, '.')) {
                        self.pos += 2;
                        found = true;
                        break;
                    }
                    if tok.is_punct(self.src, ';') {
                        break;
                    }
                }
            }
            end_byte = tok.end;
            self.pos += 1;
        }
        if !found {
            return Err(syntax_err(self.ctx, "expected `..` in FOR loop range"));
        }
        let raw = self.src.get(start_byte..end_byte).unwrap_or("");
        Ok(self.normalize_fragment(raw))
    }

    /// Translate the top-level routine or trigger body into a PL/pgSQL `BEGIN ... END` string.
    fn translate_root(&mut self) -> Result<String> {
        self.eat_semis();
        if self.peek().is_none() {
            return Ok("BEGIN NULL; END".to_string());
        }
        // Check for `[label:] BEGIN ... END [label]`
        let out = if let Some(label) = self.try_eat_label_before(&["BEGIN"]) {
            let body = self.translate_begin_block(Some(label))?;
            self.eat_semis();
            body
        } else if self.at_word("BEGIN") {
            let body = self.translate_begin_block(None)?;
            self.eat_semis();
            body
        } else {
            // Single-statement MySQL routine or trigger body
            let stmt = self.translate_statement()?;
            self.eat_semis();
            return Ok(self.wrap_root_decls_single_stmt(&stmt));
        };
        if self.user_vars.is_empty() && self.prepared_stmts.is_empty() {
            Ok(out)
        } else {
            let decls = self.format_root_decls();
            Ok(format!("{decls}BEGIN\n{out}\nEND"))
        }
    }

    fn format_root_decls(&self) -> String {
        let mut decls = String::from("DECLARE\n");
        for uv in &self.user_vars {
            decls.push_str(&format!("  __hdb_uvar_{uv} ANYELEMENT;\n"));
        }
        for prep in &self.prepared_stmts {
            decls.push_str(&format!("  __hdb_prep_{prep} TEXT;\n"));
        }
        decls
    }

    fn wrap_root_decls_single_stmt(&self, stmt: &str) -> String {
        if self.user_vars.is_empty() && self.prepared_stmts.is_empty() {
            format!("BEGIN\n{stmt}\nEND")
        } else {
            let decls = self.format_root_decls();
            format!("{decls}BEGIN\n{stmt}\nEND")
        }
    }

    fn try_eat_label_before(&mut self, next_keywords: &[&str]) -> Option<String> {
        let name = self.peek()?.ident_name(self.src)?;
        if !self.peek_at(1).is_some_and(|t| t.is_punct(self.src, ':')) {
            return None;
        }
        let third = self.peek_at(2)?;
        if next_keywords.iter().any(|kw| third.is_word(self.src, kw)) {
            self.pos += 2;
            Some(name)
        } else {
            None
        }
    }

    fn translate_begin_block(&mut self, label: Option<String>) -> Result<String> {
        self.expect_word("BEGIN")?;
        self.declared_vars.push(HashSet::new());
        self.conditions.push(HashMap::new());

        let mut decls: Vec<String> = Vec::new();
        let mut exit_handlers: Vec<(String, String)> = Vec::new();
        let mut cont_handlers: Vec<(String, String)> = Vec::new();
        let mut stmts: Vec<String> = Vec::new();

        // In MySQL, DECLARE statements come at the top of a BEGIN...END block.
        while self.at_word("DECLARE") {
            self.parse_declare(&mut decls, &mut exit_handlers, &mut cont_handlers)?;
            self.eat_semis();
        }

        while self.peek().is_some() && !self.at_word("END") {
            let s = self.translate_statement()?;
            if !s.is_empty() {
                stmts.push(s);
            }
            self.eat_semis();
        }

        self.expect_word("END")?;
        // Optional closing label `END [label]`
        if let Some(ref lbl) = label {
            if self
                .peek()
                .and_then(|t| t.ident_name(self.src))
                .is_some_and(|n| n.eq_ignore_ascii_case(lbl))
            {
                self.pos += 1;
            }
        }

        self.declared_vars.pop();
        self.conditions.pop();

        let mut out = String::new();
        if let Some(ref lbl) = label {
            out.push_str(&format!("<<{lbl}>>\n"));
        }
        if !decls.is_empty() {
            out.push_str("DECLARE\n");
            for d in decls {
                out.push_str("  ");
                out.push_str(&d);
                out.push('\n');
            }
        }
        out.push_str("BEGIN\n");
        if stmts.is_empty() {
            out.push_str("  NULL;\n");
        } else {
            for s in stmts {
                out.push_str("  ");
                out.push_str(&s);
                out.push('\n');
            }
        }
        if !exit_handlers.is_empty() {
            out.push_str("EXCEPTION\n");
            for (conds, body) in exit_handlers {
                out.push_str(&format!("  WHEN {conds} THEN\n    {body}\n"));
            }
        }
        if !cont_handlers.is_empty() {
            out.push_str("CONTINUE_HANDLERS\n");
            for (conds, body) in cont_handlers {
                out.push_str(&format!("  WHEN {conds} THEN\n    {body}\n"));
            }
        }
        if let Some(lbl) = label {
            out.push_str(&format!("END {lbl};"));
        } else {
            out.push_str("END;");
        }
        Ok(out)
    }

    fn parse_declare(
        &mut self,
        decls: &mut Vec<String>,
        exit_handlers: &mut Vec<(String, String)>,
        cont_handlers: &mut Vec<(String, String)>,
    ) -> Result<()> {
        self.expect_word("DECLARE")?;
        // 1. `DECLARE CONTINUE | EXIT | UNDO HANDLER FOR cond [, ...] stmt`
        if (self.at_word("CONTINUE") || self.at_word("EXIT") || self.at_word("UNDO"))
            && self.peek_at(1).is_some_and(|t| t.is_word(self.src, "HANDLER"))
        {
            let is_continue = self.eat_word("CONTINUE");
            if !is_continue {
                if self.eat_word("UNDO") {
                    return Err(Error::sql_state(
                        "0A000",
                        "DECLARE UNDO HANDLER is not supported in MySQL stored programs",
                    ));
                }
                self.expect_word("EXIT")?;
            }
            self.expect_word("HANDLER")?;
            self.expect_word("FOR")?;
            let mut cond_parts = Vec::new();
            loop {
                cond_parts.push(self.parse_handler_condition()?);
                if self.peek().is_some_and(|t| t.is_punct(self.src, ',')) {
                    self.pos += 1;
                } else {
                    break;
                }
            }
            let stmt = self.translate_statement()?;
            let joined = cond_parts.join(" OR ");
            if is_continue {
                cont_handlers.push((joined, stmt));
            } else {
                exit_handlers.push((joined, stmt));
            }
            return Ok(());
        }

        // First identifier after DECLARE
        let first_name = self
            .peek()
            .and_then(|t| t.ident_name(self.src))
            .ok_or_else(|| syntax_err(self.ctx, "DECLARE expects an identifier"))?;
        self.pos += 1;

        // 2. `DECLARE name CONDITION FOR SQLSTATE [VALUE] 'xxxxx' | errno`
        if self.eat_word("CONDITION") {
            self.expect_word("FOR")?;
            let code = if self.eat_word("SQLSTATE") {
                let _ = self.eat_word("VALUE");
                let raw = self
                    .peek()
                    .filter(|t| t.kind == TokKind::SQuote)
                    .map(|t| t.text(self.src).trim_matches('\'').to_string())
                    .ok_or_else(|| syntax_err(self.ctx, "CONDITION FOR SQLSTATE expects a string code"))?;
                self.pos += 1;
                raw
            } else {
                let errno_str = self
                    .peek()
                    .filter(|t| t.kind == TokKind::Number)
                    .map(|t| t.text(self.src))
                    .ok_or_else(|| syntax_err(self.ctx, "CONDITION FOR expects SQLSTATE or error number"))?;
                let errno: u32 = errno_str
                    .parse()
                    .map_err(|_| syntax_err(self.ctx, "invalid MySQL error number in CONDITION"))?;
                self.pos += 1;
                mysql_errno_to_sqlstate(errno).to_string()
            };
            let (_, _, _) = self.read_to_semi()?;
            if let Some(frame) = self.conditions.last_mut() {
                frame.insert(first_name.to_lowercase(), code);
            }
            return Ok(());
        }

        // 3. `DECLARE cur CURSOR FOR <select>`
        if self.eat_word("CURSOR") {
            self.expect_word("FOR")?;
            let (q_start, q_end, _) = self.read_to_semi()?;
            let raw_q = self.src.get(q_start..q_end).unwrap_or("").to_string();
            let query = self.normalize_fragment(&raw_q);
            if query.is_empty() {
                return Err(syntax_err(self.ctx, "DECLARE CURSOR FOR expects a query"));
            }
            if let Some(vars) = self.declared_vars.last_mut() {
                vars.insert(first_name.to_lowercase());
            }
            decls.push(format!("{first_name} CURSOR FOR {query};"));
            return Ok(());
        }

        // 4. `DECLARE v1 [, v2 ...] <type> [DEFAULT <expr>];`
        let mut names = vec![first_name];
        while self.peek().is_some_and(|t| t.is_punct(self.src, ',')) {
            self.pos += 1;
            let next_name = self
                .peek()
                .and_then(|t| t.ident_name(self.src))
                .ok_or_else(|| syntax_err(self.ctx, "expected variable name after `,` in DECLARE"))?;
            self.pos += 1;
            names.push(next_name);
        }
        let type_start_pos = self.pos;
        let (_, end_byte, end_idx) = self.read_to_semi()?;
        let sub_toks = self.toks.get(type_start_pos..end_idx).unwrap_or(&[]);
        let default_tok_idx = sub_toks.iter().position(|t| t.is_word(self.src, "DEFAULT"));
        let (raw_type, default_sql) = match default_tok_idx {
            Some(d_pos) => {
                let t_start = sub_toks.first().map_or(end_byte, |t| t.start);
                let t_end = sub_toks.get(d_pos).map_or(end_byte, |t| t.start);
                let def_start = sub_toks.get(d_pos + 1).map_or(end_byte, |t| t.start);
                let def_raw = self.src.get(def_start..end_byte).unwrap_or("").to_string();
                let def_norm = self.normalize_fragment(&def_raw);
                (self.src.get(t_start..t_end).unwrap_or(""), Some(def_norm))
            }
            None => {
                let t_start = sub_toks.first().map_or(end_byte, |t| t.start);
                (self.src.get(t_start..end_byte).unwrap_or(""), None)
            }
        };
        if raw_type.trim().is_empty() {
            return Err(syntax_err(self.ctx, "DECLARE expects a data type"));
        }
        let mapped_type = map_mysql_type_name(raw_type);
        for n in names {
            if let Some(vars) = self.declared_vars.last_mut() {
                vars.insert(n.to_lowercase());
            }
            match &default_sql {
                Some(def) => decls.push(format!("{n} {mapped_type} DEFAULT {def};")),
                None => decls.push(format!("{n} {mapped_type};")),
            }
        }
        Ok(())
    }

    fn parse_handler_condition(&mut self) -> Result<String> {
        if self.eat_word("NOT") {
            self.expect_word("FOUND")?;
            return Ok("not_found".to_string());
        }
        if self.eat_word("SQLEXCEPTION") {
            return Ok("OTHERS".to_string());
        }
        if self.eat_word("SQLWARNING") {
            return Ok("SQLSTATE '01000'".to_string());
        }
        if self.eat_word("SQLSTATE") {
            let _ = self.eat_word("VALUE");
            let code = self
                .peek()
                .filter(|t| t.kind == TokKind::SQuote)
                .map(|t| t.text(self.src).trim_matches('\'').to_string())
                .ok_or_else(|| syntax_err(self.ctx, "SQLSTATE expects a single-quoted 5-char code"))?;
            self.pos += 1;
            return Ok(format!("SQLSTATE '{code}'"));
        }
        if let Some(tok) = self.peek() {
            if tok.kind == TokKind::Number {
                let errno: u32 = tok
                    .text(self.src)
                    .parse()
                    .map_err(|_| syntax_err(self.ctx, "invalid MySQL error code in HANDLER"))?;
                self.pos += 1;
                return Ok(format!("SQLSTATE '{}'", mysql_errno_to_sqlstate(errno)));
            }
            if let Some(name) = tok.ident_name(self.src) {
                self.pos += 1;
                if let Some(code) = self.resolve_condition(&name) {
                    return Ok(format!("SQLSTATE '{code}'"));
                }
                return Ok(name);
            }
        }
        Err(syntax_err(self.ctx, "expected condition in DECLARE HANDLER"))
    }

    fn translate_statement(&mut self) -> Result<String> {
        crate::stack_guard::check()?;
        self.eat_semis();
        if self.peek().is_none() {
            return Ok(String::new());
        }

        // Optional `[label:]` before BEGIN / LOOP / WHILE / REPEAT / FOR
        if let Some(label) = self.try_eat_label_before(&["BEGIN", "LOOP", "WHILE", "REPEAT", "FOR"]) {
            if self.at_word("BEGIN") {
                return self.translate_begin_block(Some(label));
            }
            if self.at_word("WHILE") {
                return self.translate_while(Some(label));
            }
            if self.at_word("REPEAT") {
                return self.translate_repeat(Some(label));
            }
            if self.at_word("LOOP") {
                return self.translate_loop(Some(label));
            }
            if self.at_word("FOR") {
                return self.translate_for(Some(label));
            }
        }

        let Some(first) = self.peek() else {
            return Ok(String::new());
        };
        let head = first.text(self.src).to_ascii_uppercase();
        match head.as_str() {
            "BEGIN" => self.translate_begin_block(None),
            "IF" => self.translate_if(),
            "CASE" => self.translate_case(),
            "WHILE" => self.translate_while(None),
            "REPEAT" => self.translate_repeat(None),
            "LOOP" => self.translate_loop(None),
            "FOR" => self.translate_for(None),
            "PREPARE" if self.ctx != MysqlBodyContext::Trigger => self.translate_prepare(),
            "EXECUTE"
                if self.ctx != MysqlBodyContext::Trigger
                    && self
                        .peek_at(1)
                        .is_some_and(|t| matches!(t.kind, TokKind::Word | TokKind::Backtick | TokKind::DQuote)) =>
            {
                self.translate_execute_prepared()
            }
            "DEALLOCATE"
                if self.ctx != MysqlBodyContext::Trigger
                    && self.peek_at(1).is_some_and(|t| t.is_word(self.src, "PREPARE")) =>
            {
                self.translate_deallocate_prepare()
            }
            "DROP"
                if self.ctx != MysqlBodyContext::Trigger
                    && self.peek_at(1).is_some_and(|t| t.is_word(self.src, "PREPARE")) =>
            {
                self.translate_deallocate_prepare()
            }
            "LEAVE" => {
                self.pos += 1;
                let maybe_lbl = self
                    .peek()
                    .filter(|t| !t.is_punct(self.src, ';') && !t.is_word(self.src, "END"))
                    .and_then(|t| t.ident_name(self.src));
                if let Some(lbl) = maybe_lbl {
                    self.pos += 1;
                    self.eat_semis();
                    Ok(format!("EXIT {lbl};"))
                } else {
                    self.eat_semis();
                    Ok("EXIT;".to_string())
                }
            }
            "ITERATE" => {
                self.pos += 1;
                let maybe_lbl = self
                    .peek()
                    .filter(|t| !t.is_punct(self.src, ';') && !t.is_word(self.src, "END"))
                    .and_then(|t| t.ident_name(self.src));
                if let Some(lbl) = maybe_lbl {
                    self.pos += 1;
                    self.eat_semis();
                    Ok(format!("CONTINUE {lbl};"))
                } else {
                    self.eat_semis();
                    Ok("CONTINUE;".to_string())
                }
            }
            "SET" => self.translate_set(),
            "SIGNAL" => self.translate_signal(false),
            "RESIGNAL" => self.translate_signal(true),
            "RETURN" => {
                if self.ctx == MysqlBodyContext::Trigger {
                    return Err(syntax_err(self.ctx, "RETURN in a trigger body"));
                }
                self.pos += 1;
                if self.peek().is_none_or(|t| t.is_punct(self.src, ';')) {
                    self.eat_semis();
                    return Ok("RETURN;".to_string());
                }
                let (s, e, _) = self.read_to_semi()?;
                let raw_ret = self.src.get(s..e).unwrap_or("").to_string();
                let expr = self.normalize_fragment(&raw_ret);
                Ok(format!("RETURN {expr};"))
            }
            "DECLARE" => Err(syntax_err(
                self.ctx,
                "DECLARE is only allowed at the start of a BEGIN ... END block",
            )),
            "RAISE" if self.ctx == MysqlBodyContext::Trigger => Err(syntax_err(self.ctx, "RAISE in a trigger body")),
            _ => self.translate_plain_sql(),
        }
    }

    fn translate_if(&mut self) -> Result<String> {
        self.expect_word("IF")?;
        let cond = self.read_until_word(&["THEN"])?;
        self.expect_word("THEN")?;
        let mut out = format!("IF {cond} THEN\n");
        while self.peek().is_some()
            && !self.at_word("ELSEIF")
            && !self.at_word("ELSIF")
            && !self.at_word("ELSE")
            && !self.at_word("END")
        {
            let s = self.translate_statement()?;
            if !s.is_empty() {
                out.push_str("  ");
                out.push_str(&s);
                out.push('\n');
            }
            self.eat_semis();
        }
        while self.eat_word("ELSEIF") || self.eat_word("ELSIF") {
            let econd = self.read_until_word(&["THEN"])?;
            self.expect_word("THEN")?;
            out.push_str(&format!("ELSIF {econd} THEN\n"));
            while self.peek().is_some()
                && !self.at_word("ELSEIF")
                && !self.at_word("ELSIF")
                && !self.at_word("ELSE")
                && !self.at_word("END")
            {
                let s = self.translate_statement()?;
                if !s.is_empty() {
                    out.push_str("  ");
                    out.push_str(&s);
                    out.push('\n');
                }
                self.eat_semis();
            }
        }
        if self.eat_word("ELSE") {
            out.push_str("ELSE\n");
            while self.peek().is_some() && !self.at_word("END") {
                let s = self.translate_statement()?;
                if !s.is_empty() {
                    out.push_str("  ");
                    out.push_str(&s);
                    out.push('\n');
                }
                self.eat_semis();
            }
        }
        self.expect_word("END")?;
        self.expect_word("IF")?;
        self.eat_semis();
        out.push_str("END IF;");
        Ok(out)
    }

    fn translate_case(&mut self) -> Result<String> {
        self.expect_word("CASE")?;
        let operand = if self.at_word("WHEN") {
            None
        } else {
            Some(self.read_until_word(&["WHEN"])?)
        };
        let mut out = match operand {
            Some(op) => format!("CASE {op}\n"),
            None => "CASE\n".to_string(),
        };
        while self.eat_word("WHEN") {
            let w_expr = self.read_until_word(&["THEN"])?;
            self.expect_word("THEN")?;
            out.push_str(&format!("WHEN {w_expr} THEN\n"));
            while self.peek().is_some() && !self.at_word("WHEN") && !self.at_word("ELSE") && !self.at_word("END") {
                let s = self.translate_statement()?;
                if !s.is_empty() {
                    out.push_str("  ");
                    out.push_str(&s);
                    out.push('\n');
                }
                self.eat_semis();
            }
        }
        if self.eat_word("ELSE") {
            out.push_str("ELSE\n");
            while self.peek().is_some() && !self.at_word("END") {
                let s = self.translate_statement()?;
                if !s.is_empty() {
                    out.push_str("  ");
                    out.push_str(&s);
                    out.push('\n');
                }
                self.eat_semis();
            }
        }
        self.expect_word("END")?;
        let _ = self.eat_word("CASE");
        self.eat_semis();
        out.push_str("END CASE;");
        Ok(out)
    }

    fn translate_while(&mut self, label: Option<String>) -> Result<String> {
        self.expect_word("WHILE")?;
        let cond = self.read_until_word(&["DO"])?;
        self.expect_word("DO")?;
        let mut out = String::new();
        if let Some(ref lbl) = label {
            out.push_str(&format!("<<{lbl}>>\n"));
        }
        out.push_str(&format!("WHILE {cond} LOOP\n"));
        while self.peek().is_some() && !self.at_word("END") {
            let s = self.translate_statement()?;
            if !s.is_empty() {
                out.push_str("  ");
                out.push_str(&s);
                out.push('\n');
            }
            self.eat_semis();
        }
        self.expect_word("END")?;
        self.expect_word("WHILE")?;
        if let Some(ref lbl) = label {
            if self
                .peek()
                .and_then(|t| t.ident_name(self.src))
                .is_some_and(|n| n.eq_ignore_ascii_case(lbl))
            {
                self.pos += 1;
            }
            out.push_str(&format!("END LOOP {lbl};"));
        } else {
            out.push_str("END LOOP;");
        }
        self.eat_semis();
        Ok(out)
    }

    fn translate_repeat(&mut self, label: Option<String>) -> Result<String> {
        self.expect_word("REPEAT")?;
        let mut out = String::new();
        if let Some(ref lbl) = label {
            out.push_str(&format!("<<{lbl}>>\n"));
        }
        out.push_str("REPEAT\n");
        while self.peek().is_some() && !self.at_word("UNTIL") {
            let s = self.translate_statement()?;
            if !s.is_empty() {
                out.push_str("  ");
                out.push_str(&s);
                out.push('\n');
            }
            self.eat_semis();
        }
        self.expect_word("UNTIL")?;
        let cond = self.read_until_word(&["END"])?;
        self.expect_word("END")?;
        self.expect_word("REPEAT")?;
        if let Some(ref lbl) = label {
            if self
                .peek()
                .and_then(|t| t.ident_name(self.src))
                .is_some_and(|n| n.eq_ignore_ascii_case(lbl))
            {
                self.pos += 1;
            }
            out.push_str(&format!("UNTIL {cond} END REPEAT {lbl};"));
        } else {
            out.push_str(&format!("UNTIL {cond} END REPEAT;"));
        }
        self.eat_semis();
        Ok(out)
    }

    fn translate_loop(&mut self, label: Option<String>) -> Result<String> {
        self.expect_word("LOOP")?;
        let mut out = String::new();
        if let Some(ref lbl) = label {
            out.push_str(&format!("<<{lbl}>>\n"));
        }
        out.push_str("LOOP\n");
        while self.peek().is_some() && !self.at_word("END") {
            let s = self.translate_statement()?;
            if !s.is_empty() {
                out.push_str("  ");
                out.push_str(&s);
                out.push('\n');
            }
            self.eat_semis();
        }
        self.expect_word("END")?;
        self.expect_word("LOOP")?;
        if let Some(ref lbl) = label {
            if self
                .peek()
                .and_then(|t| t.ident_name(self.src))
                .is_some_and(|n| n.eq_ignore_ascii_case(lbl))
            {
                self.pos += 1;
            }
            out.push_str(&format!("END LOOP {lbl};"));
        } else {
            out.push_str("END LOOP;");
        }
        self.eat_semis();
        Ok(out)
    }

    fn translate_for(&mut self, label: Option<String>) -> Result<String> {
        self.expect_word("FOR")?;
        let var = self
            .peek()
            .and_then(|t| t.ident_name(self.src))
            .ok_or_else(|| syntax_err(self.ctx, "FOR expects a loop variable name"))?;
        self.pos += 1;
        self.expect_word("IN")?;
        let reverse = self.eat_word("REVERSE");
        let low = self.read_until_dotdot()?;
        let high = self.read_until_word(&["DO"])?;
        self.expect_word("DO")?;

        let mut out = String::new();
        if let Some(ref lbl) = label {
            out.push_str(&format!("<<{lbl}>>\n"));
        }
        // MariaDB `FOR i IN REVERSE 1..5 DO` iterates 5..=1, whereas PL/pgSQL requires `REVERSE 5..1`.
        if reverse {
            out.push_str(&format!("FOR {var} IN REVERSE {high}..{low} LOOP\n"));
        } else {
            out.push_str(&format!("FOR {var} IN {low}..{high} LOOP\n"));
        }
        while self.peek().is_some() && !self.at_word("END") {
            let s = self.translate_statement()?;
            if !s.is_empty() {
                out.push_str("  ");
                out.push_str(&s);
                out.push('\n');
            }
            self.eat_semis();
        }
        self.expect_word("END")?;
        self.expect_word("FOR")?;
        if let Some(ref lbl) = label {
            if self
                .peek()
                .and_then(|t| t.ident_name(self.src))
                .is_some_and(|n| n.eq_ignore_ascii_case(lbl))
            {
                self.pos += 1;
            }
            out.push_str(&format!("END LOOP {lbl};"));
        } else {
            out.push_str("END LOOP;");
        }
        self.eat_semis();
        Ok(out)
    }

    fn translate_prepare(&mut self) -> Result<String> {
        self.expect_word("PREPARE")?;
        let stmt_name = self
            .peek()
            .and_then(|t| t.ident_name(self.src))
            .ok_or_else(|| syntax_err(self.ctx, "PREPARE expects a statement name"))?;
        self.pos += 1;
        self.expect_word("FROM")?;
        let (s, e, _) = self.read_to_semi()?;
        let raw_expr = self.src.get(s..e).unwrap_or("").trim().to_string();
        if raw_expr.is_empty() {
            return Err(syntax_err(
                self.ctx,
                "PREPARE expects a SQL string or variable expression",
            ));
        }
        let prep_var = self.record_prepared_stmt(&stmt_name);
        let norm = self.normalize_fragment(&raw_expr);
        Ok(format!("__hdb_prep_{prep_var} := {norm};"))
    }

    fn translate_execute_prepared(&mut self) -> Result<String> {
        self.expect_word("EXECUTE")?;
        let stmt_name = self
            .peek()
            .and_then(|t| t.ident_name(self.src))
            .ok_or_else(|| syntax_err(self.ctx, "EXECUTE expects a prepared statement name"))?;
        self.pos += 1;
        let prep_var = self.record_prepared_stmt(&stmt_name);
        if self.eat_word("USING") {
            let (s, e, _) = self.read_to_semi()?;
            let raw_args = self.src.get(s..e).unwrap_or("").to_string();
            let args: Vec<String> = split_top_commas(&raw_args)
                .into_iter()
                .map(|a| self.normalize_fragment(a))
                .filter(|a| !a.is_empty())
                .collect();
            if args.is_empty() {
                return Err(syntax_err(
                    self.ctx,
                    "EXECUTE ... USING expects at least one expression",
                ));
            }
            Ok(format!("EXECUTE __hdb_prep_{prep_var} USING {};", args.join(", ")))
        } else {
            self.eat_semis();
            Ok(format!("EXECUTE __hdb_prep_{prep_var};"))
        }
    }

    fn translate_deallocate_prepare(&mut self) -> Result<String> {
        self.pos += 1; // DEALLOCATE or DROP
        self.expect_word("PREPARE")?;
        let stmt_name = self
            .peek()
            .and_then(|t| t.ident_name(self.src))
            .ok_or_else(|| syntax_err(self.ctx, "DEALLOCATE PREPARE expects a statement name"))?;
        self.pos += 1;
        let prep_var = self.record_prepared_stmt(&stmt_name);
        let _ = self.read_to_semi()?;
        Ok(format!("__hdb_prep_{prep_var} := NULL;"))
    }

    fn translate_set(&mut self) -> Result<String> {
        self.expect_word("SET")?;
        let (s, e, _) = self.read_to_semi()?;
        let body = self.src.get(s..e).unwrap_or("").to_string();
        let parts = split_top_commas(&body);
        let mut out = Vec::new();
        for item in parts {
            let item = item.trim();
            if item.is_empty() {
                continue;
            }
            let (lhs, rhs) = split_assignment(item)
                .ok_or_else(|| syntax_err(self.ctx, format!("invalid SET assignment `{item}`")))?;
            let lhs_trim = lhs.trim();
            let rhs_norm = self.normalize_fragment(rhs);
            let is_new = lhs_trim.get(..4).is_some_and(|h| h.eq_ignore_ascii_case("NEW."));
            if self.ctx == MysqlBodyContext::Trigger {
                let clean_var = lhs_trim.trim_matches('`').trim_matches('"');
                if !is_new && !self.is_var_declared(clean_var) {
                    return Err(syntax_err(
                        self.ctx,
                        format!("SET of anything but NEW.<column> in a trigger body (\"{item}\")"),
                    ));
                }
            }
            if lhs_trim.starts_with("@@") {
                out.push(format!("SET {lhs_trim} = {rhs_norm};"));
            } else if let Some(raw_uvar) = lhs_trim.strip_prefix('@') {
                let uvar = raw_uvar.trim().trim_matches('`').trim_matches('"').trim_matches('\'');
                let lower = self.record_user_var(uvar);
                out.push(format!("__hdb_uvar_{lower} := {rhs_norm};"));
            } else {
                let lhs_norm = normalize_mysql_fragment(lhs_trim);
                out.push(format!("{lhs_norm} := {rhs_norm};"));
            }
        }
        Ok(out.join("\n"))
    }

    fn translate_signal(&mut self, is_resignal: bool) -> Result<String> {
        self.pos += 1; // SIGNAL or RESIGNAL
        if is_resignal && self.peek().is_none_or(|t| t.is_punct(self.src, ';')) {
            self.eat_semis();
            return Ok("RAISE;".to_string());
        }
        let mut code: Option<String> = None;
        if self.eat_word("SQLSTATE") {
            let _ = self.eat_word("VALUE");
            let raw = self
                .peek()
                .filter(|t| t.kind == TokKind::SQuote)
                .map(|t| t.text(self.src).trim_matches('\'').to_string())
                .ok_or_else(|| syntax_err(self.ctx, "SIGNAL SQLSTATE without a quoted code in a trigger body"))?;
            self.pos += 1;
            code = Some(raw);
        } else if !self.at_word("SET") {
            if let Some(cond_name) = self.peek().and_then(|t| t.ident_name(self.src)) {
                if let Some(resolved) = self.resolve_condition(&cond_name) {
                    self.pos += 1;
                    code = Some(resolved);
                } else {
                    return Err(syntax_err(self.ctx, "SIGNAL of a named condition in a trigger body"));
                }
            }
        }
        let mut message_expr: Option<String> = None;
        let mut detail_expr: Option<String> = None;
        if self.eat_word("SET") {
            let (s, e, _) = self.read_to_semi()?;
            let items = self.src.get(s..e).unwrap_or("");
            for item in split_top_commas(items) {
                let Some((k, v)) = split_assignment(item) else {
                    return Err(syntax_err(self.ctx, format!("SIGNAL … SET {item}")));
                };
                let key = k.trim().to_ascii_uppercase();
                let val_norm = self.normalize_fragment(v);
                match key.as_str() {
                    "MESSAGE_TEXT" => message_expr = Some(val_norm),
                    "MYSQL_ERRNO" => {
                        if self.ctx == MysqlBodyContext::Trigger {
                            return Err(syntax_err(
                                self.ctx,
                                format!(
                                    "SIGNAL … SET {} in a trigger body (only MESSAGE_TEXT is taken)",
                                    item.trim()
                                ),
                            ));
                        }
                    }
                    "CONSTRAINT_NAME" | "TABLE_NAME" | "SCHEMA_NAME" | "COLUMN_NAME" => {
                        if self.ctx == MysqlBodyContext::Trigger {
                            return Err(syntax_err(
                                self.ctx,
                                format!(
                                    "SIGNAL … SET {} in a trigger body (only MESSAGE_TEXT is taken)",
                                    item.trim()
                                ),
                            ));
                        }
                        detail_expr = Some(val_norm);
                    }
                    _ => {
                        return Err(syntax_err(
                            self.ctx,
                            format!(
                                "SIGNAL … SET {} in a trigger body (only MESSAGE_TEXT is taken)",
                                item.trim()
                            ),
                        ))
                    }
                }
            }
        } else {
            self.eat_semis();
        }
        if is_resignal && code.is_none() && message_expr.is_none() {
            return Ok("RAISE;".to_string());
        }
        let sqlstate = code.unwrap_or_else(|| "45000".to_string());
        let msg = message_expr.unwrap_or_else(|| "'Unhandled user-defined exception condition'".to_string());
        let mut opts = vec![format!("MESSAGE = {msg}")];
        if let Some(det) = detail_expr {
            opts.push(format!("DETAIL = {det}"));
        }
        Ok(format!(
            "RAISE EXCEPTION SQLSTATE '{sqlstate}' USING {};",
            opts.join(", ")
        ))
    }

    fn translate_plain_sql(&mut self) -> Result<String> {
        let stmt_start = self.pos;
        let (s, e, end_idx) = self.read_to_semi()?;
        let raw = self.src.get(s..e).unwrap_or("").trim();
        if raw.is_empty() {
            return Ok(String::new());
        }
        let stmt_toks = self.toks.get(stmt_start..end_idx).unwrap_or(&[]);
        // SQLite `SELECT RAISE(ABORT|IGNORE, ...)` inside triggers
        if self.ctx == MysqlBodyContext::Trigger
            && stmt_toks.first().is_some_and(|t| t.is_word(self.src, "SELECT"))
            && stmt_toks.get(1).is_some_and(|t| t.is_word(self.src, "RAISE"))
            && stmt_toks.get(2).is_some_and(|t| t.is_punct(self.src, '('))
        {
            return translate_sqlite_raise(self.src, stmt_toks, self.ctx);
        }
        if self.ctx == MysqlBodyContext::Trigger {
            let mut prev: Option<&MTok> = None;
            for tok in stmt_toks {
                if tok.is_punct(self.src, '(') && prev.is_some_and(|p| p.is_word(self.src, "RAISE")) {
                    return Err(syntax_err(
                        self.ctx,
                        "RAISE(…) inside an expression in a trigger body (write SELECT RAISE(ABORT, '…') WHERE …)",
                    ));
                }
                if tok.kind == TokKind::Word && tok.text(self.src).starts_with('@') {
                    return Err(syntax_err(
                        self.ctx,
                        format!("the user variable {} in a trigger body", tok.text(self.src)),
                    ));
                }
                prev = Some(tok);
            }
        }
        let raw_owned = raw.to_string();
        let norm = self.normalize_fragment(&raw_owned);
        Ok(format!("{norm};"))
    }
}

fn translate_sqlite_raise(src: &str, toks: &[MTok], ctx: MysqlBodyContext) -> Result<String> {
    let Some(close) = toks.iter().position(|t| t.is_punct(src, ')')) else {
        return Err(syntax_err(
            ctx,
            "RAISE( without a closing parenthesis in a trigger body",
        ));
    };
    let kind = toks
        .get(3)
        .map_or_else(String::new, |t| t.text(src).to_ascii_uppercase());
    let action = match kind.as_str() {
        "IGNORE" => "RETURN NULL".to_string(),
        "ABORT" => {
            let msg = toks
                .get(5)
                .filter(|t| {
                    t.kind == TokKind::SQuote && toks.get(4).is_some_and(|c| c.is_punct(src, ',')) && close == 6
                })
                .map(|t| t.text(src))
                .ok_or_else(|| syntax_err(ctx, "RAISE(ABORT, …) without a string message in a trigger body"))?;
            format!("RAISE EXCEPTION '%', {msg}")
        }
        other => {
            return Err(syntax_err(
                ctx,
                format!("RAISE({other}, …) in a trigger body (ABORT and IGNORE are taken)"),
            ))
        }
    };
    let close_end = toks.get(close).map_or(src.len(), |t| t.end);
    let last_end = toks.last().map_or(close_end, |t| t.end);
    let rest = src.get(close_end..last_end).unwrap_or("").trim();
    if rest.is_empty() {
        return Ok(format!("{action};"));
    }
    let rest_toks = tokenize_mysql(rest);
    let first_word = rest_toks
        .first()
        .map_or_else(String::new, |t| t.text(rest).to_ascii_uppercase());
    if first_word == "WHERE" {
        let cond = normalize_mysql_fragment(rest.get(5..).unwrap_or(""));
        Ok(format!("IF ({cond}) THEN\n  {action};\nEND IF;"))
    } else if first_word == "FROM" {
        let tail = normalize_mysql_fragment(rest);
        Ok(format!("IF EXISTS (SELECT 1 {tail}) THEN\n  {action};\nEND IF;"))
    } else {
        Err(syntax_err(ctx, format!("SELECT RAISE(…) {rest} in a trigger body")))
    }
}

fn split_top_commas(text: &str) -> Vec<&str> {
    let toks = tokenize_mysql(text);
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for tok in toks {
        if tok.is_punct(text, '(') {
            depth += 1;
        } else if tok.is_punct(text, ')') {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && tok.is_punct(text, ',') {
            out.push(text.get(start..tok.start).unwrap_or(""));
            start = tok.end;
        }
    }
    out.push(text.get(start..).unwrap_or(""));
    out
}

fn split_assignment(item: &str) -> Option<(&str, &str)> {
    let toks = tokenize_mysql(item);
    let mut depth = 0usize;
    for tok in toks {
        if tok.is_punct(item, '(') {
            depth += 1;
        } else if tok.is_punct(item, ')') {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && (tok.text(item) == ":=" || tok.text(item) == "=") {
            return Some((item.get(..tok.start).unwrap_or(""), item.get(tok.end..).unwrap_or("")));
        }
    }
    None
}

/// Translate a MySQL stored procedure, function, or trigger body into a PL/pgSQL block string.
pub fn translate_mysql_body(source: &str, ctx: MysqlBodyContext, param_names: &[String]) -> Result<String> {
    let mut translator = Translator::new(source, ctx, param_names);
    translator.translate_root()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::sql::procedural::ProceduralParser;

    #[test]
    fn mysql_compound_body_with_loops_handlers_and_signal_parses_cleanly() {
        let mysql_src = r#"
            BEGIN
                DECLARE done INT DEFAULT 0;
                DECLARE total, v INT DEFAULT 0;
                DECLARE cur CURSOR FOR SELECT `val` FROM `nums`;
                DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = 1;
                OPEN cur;
                read_loop: LOOP
                    FETCH cur INTO v;
                    IF done = 1 THEN
                        LEAVE read_loop;
                    END IF;
                    IF v < 0 THEN
                        ITERATE read_loop;
                    END IF;
                    SET total = total + v;
                END LOOP read_loop;
                CLOSE cur;
                w_lbl: WHILE total < 10 DO
                    SET total = total + 1;
                END WHILE w_lbl;
                r_lbl: REPEAT
                    SET total = total + 2;
                UNTIL total >= 20 END REPEAT r_lbl;
                IF total > 100 THEN
                    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'too high';
                END IF;
                RETURN total;
            END
        "#;
        let plpgsql = translate_mysql_body(mysql_src, MysqlBodyContext::Function, &[]).unwrap();
        let block = ProceduralParser::new(&plpgsql).parse_block().unwrap();
        assert_eq!(block.declarations.len(), 4);
        assert_eq!(block.continue_handlers.len(), 1);
        assert!(block.not_found_watched);
    }
}
