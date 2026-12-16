//! Recursive-descent PostgreSQL 18 DDL & utility parser (`pg18-parser`).
//!
//! Handles PG 18 statements that `sqlparser-0.53` rejects cleanly and converts
//! them into typed `PgUtilityDdlPlan` nodes encoded into `Statement::Execute`
//! via `PG_FRONTEND_STMT_MARKER` so `Parser::parse()` preserves its public API.

use sqlparser::ast::Statement;

use super::keywords;
use super::lexer::{split_statements, tokenize, Token, TokenKind};
use super::stmt::{
    encode_marker_statement, PgAlterDomainOp, PgAlterTableOp, PgAlterTypeOp, PgCompositeFieldSpec,
    PgTypeCreateSpec, PgUtilityDdlPlan,
};
use crate::{Error, Result};

struct Cursor<'a> {
    sql: &'a str,
    tokens: &'a [Token<'a>],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(sql: &'a str, tokens: &'a [Token<'a>]) -> Self {
        Self { sql, tokens, pos: 0 }
    }

    fn peek(&self) -> Option<&Token<'a>> {
        self.tokens.get(self.pos)
    }

    fn peek_n(&self, offset: usize) -> Option<&Token<'a>> {
        self.tokens.get(self.pos + offset)
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.tokens.len()
    }

    fn peek_kw(&self, kw: &str) -> bool {
        self.peek().is_some_and(|t| t.is_keyword(kw))
    }

    fn peek_n_kw(&self, offset: usize, kw: &str) -> bool {
        self.peek_n(offset).is_some_and(|t| t.is_keyword(kw))
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.peek_kw(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<()> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            let found = self.peek().map_or("<eof>", |t| t.raw);
            Err(Error::sql_parse(format!("expected keyword {kw}, found '{found}'")))
        }
    }

    fn eat_punct(&mut self, ch: char) -> bool {
        if self
            .peek()
            .is_some_and(|t| matches!(t.kind, TokenKind::Punct(c) if c == ch))
        {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_punct(&mut self, ch: char) -> Result<()> {
        if self.eat_punct(ch) {
            Ok(())
        } else {
            let found = self.peek().map_or("<eof>", |t| t.raw);
            Err(Error::sql_parse(format!("expected '{ch}', found '{found}'")))
        }
    }

    fn consume_optional_if_exists(&mut self) -> Result<bool> {
        if self.eat_kw("IF") {
            self.expect_kw("EXISTS")?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn consume_optional_if_not_exists(&mut self) -> Result<bool> {
        if self.eat_kw("IF") {
            self.expect_kw("NOT")?;
            self.expect_kw("EXISTS")?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn consume_cascade_restrict(&mut self) -> bool {
        if self.eat_kw("CASCADE") {
            true
        } else {
            let _ = self.eat_kw("RESTRICT");
            false
        }
    }

    fn consume_semi_and_eof(&mut self) -> Result<()> {
        let _ = self.eat_punct(';');
        if self.is_eof() {
            Ok(())
        } else {
            let found = self.peek().map_or("", |t| t.raw);
            Err(Error::sql_parse(format!("unexpected trailing token '{found}'")))
        }
    }

    fn parse_ident(&mut self) -> Result<String> {
        let tok = self
            .peek()
            .ok_or_else(|| Error::sql_parse("expected identifier, found end of input"))?;
        match &tok.kind {
            TokenKind::Word => {
                if keywords::is_reserved(tok.raw) {
                    return Err(Error::sql_parse(format!(
                        "syntax error near reserved keyword '{}'",
                        tok.raw
                    )));
                }
                let out = tok.raw.to_ascii_lowercase();
                self.pos += 1;
                Ok(out)
            }
            TokenKind::QuotedIdent(s) => {
                let out = s.clone();
                self.pos += 1;
                Ok(out)
            }
            _ => Err(Error::sql_parse(format!("expected identifier, found '{}'", tok.raw))),
        }
    }

    fn parse_object_name(&mut self) -> Result<String> {
        let mut parts = vec![self.parse_ident()?];
        while self.eat_punct('.') {
            parts.push(self.parse_ident()?);
        }
        if parts.len() == 2 && parts.first().is_some_and(|p| p == "public") {
            return Ok(parts.get(1).cloned().unwrap_or_default());
        }
        Ok(parts.join("."))
    }

    fn parse_string_lit(&mut self) -> Result<String> {
        let tok = self
            .peek()
            .ok_or_else(|| Error::sql_parse("expected string literal"))?;
        let val = match &tok.kind {
            TokenKind::StringLit(s)
            | TokenKind::EscapedString(s)
            | TokenKind::UnicodeString(s)
            | TokenKind::DollarString(s) => s.clone(),
            _ => return Err(Error::sql_parse(format!("expected string literal, found '{}'", tok.raw))),
        };
        self.pos += 1;
        Ok(val)
    }

    fn parse_type_sql(&mut self) -> Result<String> {
        let start = self
            .peek()
            .ok_or_else(|| Error::sql_parse("expected data type"))?
            .start;
        // Consume base identifier (plus schema prefix or multi-word PG type)
        let _ = self.parse_object_name()?;
        while self.peek_kw("PRECISION")
            || self.peek_kw("VARYING")
            || self.peek_kw("WITH")
            || self.peek_kw("WITHOUT")
            || self.peek_kw("TIME")
            || self.peek_kw("ZONE")
        {
            self.pos += 1;
        }
        if self.eat_punct('(') {
            let _ = self.consume_balanced_parens_inner()?;
        }
        while self.eat_punct('[') {
            let mut depth = 1usize;
            while let Some(tok) = self.peek() {
                if matches!(tok.kind, TokenKind::Punct('[')) {
                    depth += 1;
                } else if matches!(tok.kind, TokenKind::Punct(']')) {
                    depth -= 1;
                    self.pos += 1;
                    if depth == 0 {
                        break;
                    }
                    continue;
                }
                self.pos += 1;
            }
        }
        let end = self
            .tokens
            .get(self.pos.saturating_sub(1))
            .map_or(start, |t| t.end);
        Ok(self.sql.get(start..end).unwrap_or_default().to_string())
    }

    fn consume_balanced_parens_inner(&mut self) -> Result<String> {
        let start_byte = self.peek().map_or(self.sql.len(), |t| t.start);
        let mut depth = 1usize;
        while let Some(tok) = self.peek() {
            if matches!(tok.kind, TokenKind::Punct('(')) {
                depth += 1;
            } else if matches!(tok.kind, TokenKind::Punct(')')) {
                depth -= 1;
                if depth == 0 {
                    let end_byte = tok.start;
                    self.pos += 1;
                    return Ok(self.sql.get(start_byte..end_byte).unwrap_or_default().trim().to_string());
                }
            }
            self.pos += 1;
        }
        Err(Error::sql_parse("unclosed '(' in statement"))
    }

    fn consume_option_kv_list(&mut self) -> Result<Vec<(String, String)>> {
        self.expect_punct('(')?;
        let mut opts = Vec::new();
        while !self.eat_punct(')') {
            let key = self.parse_ident()?;
            let val = if self.peek().is_some_and(|t| matches!(&t.kind, TokenKind::Operator(op) if op == "=")) {
                self.pos += 1;
                self.consume_option_val()?
            } else if !self.peek_punct(',') && !self.peek_punct(')') {
                self.consume_option_val()?
            } else {
                "true".to_string()
            };
            opts.push((key, val));
            let _ = self.eat_punct(',');
        }
        Ok(opts)
    }

    fn consume_option_val(&mut self) -> Result<String> {
        let start = self
            .peek()
            .ok_or_else(|| Error::sql_parse("expected option value"))?
            .start;
        while let Some(tok) = self.peek() {
            if matches!(tok.kind, TokenKind::Punct(',') | TokenKind::Punct(')')) {
                break;
            }
            if matches!(tok.kind, TokenKind::Punct('(')) {
                self.pos += 1;
                let _ = self.consume_balanced_parens_inner()?;
                continue;
            }
            self.pos += 1;
        }
        let end = self
            .tokens
            .get(self.pos.saturating_sub(1))
            .map_or(start, |t| t.end);
        Ok(self.sql.get(start..end).unwrap_or_default().trim().to_string())
    }

    fn peek_punct(&self, ch: char) -> bool {
        self.peek()
            .is_some_and(|t| matches!(t.kind, TokenKind::Punct(c) if c == ch))
    }
}

/// True for statements we should always intercept eagerly before `sqlparser`
/// (e.g., `CREATE DOMAIN` / `ALTER DOMAIN` / `DROP DOMAIN` that have no valid `sqlparser` plan).
pub fn is_eager_pg_ddl(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    let Ok(tokens) = tokenize_head(trimmed, 4) else {
        return false;
    };
    let (Some(w0), Some(w1)) = (tokens.first(), tokens.get(1)) else {
        return false;
    };
    (w0.is_keyword("CREATE") || w0.is_keyword("ALTER") || w0.is_keyword("DROP")) && w1.is_keyword("DOMAIN")
}

fn tokenize_head(sql: &str, max: usize) -> Result<Vec<Token<'_>>> {
    let tokens = tokenize(sql)?;
    Ok(tokens.into_iter().take(max).collect())
}

/// Attempt to parse one PG 18 DDL/utility statement (or multi-statement fallback)
/// into `Statement::Execute` carrying `PgUtilityDdlPlan`.
pub fn try_parse_pg_ddl(sql: &str) -> Result<Option<Vec<Statement>>> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let stmts = split_statements(trimmed)?;
    if stmts.len() > 1 {
        let mut parsed = Vec::with_capacity(stmts.len());
        for frag in stmts {
            let Some(single) = try_parse_single(frag)? else {
                return Ok(None);
            };
            parsed.push(single);
        }
        return Ok(Some(parsed));
    }
    Ok(try_parse_single(trimmed)?.map(|s| vec![s]))
}

fn try_parse_single(sql: &str) -> Result<Option<Statement>> {
    let tokens = tokenize(sql)?;
    if tokens.is_empty() {
        return Ok(None);
    }
    let Some(first) = tokens.first() else {
        return Ok(None);
    };
    let mut cur = Cursor::new(sql, &tokens);

    let plan_opt: Option<PgUtilityDdlPlan> = if first.is_keyword("ALTER") {
        if cur.peek_n_kw(1, "TYPE") {
            Some(parse_alter_type(&mut cur)?)
        } else if cur.peek_n_kw(1, "DOMAIN") {
            Some(parse_alter_domain(&mut cur)?)
        } else if cur.peek_n_kw(1, "STATISTICS") {
            Some(parse_alter_statistics(&mut cur)?)
        } else if cur.peek_n_kw(1, "PUBLICATION") {
            Some(parse_alter_publication(&mut cur)?)
        } else if cur.peek_n_kw(1, "TABLE") {
            parse_alter_table_pg(&mut cur)?
        } else {
            None
        }
    } else if first.is_keyword("CREATE") {
        if cur.peek_n_kw(1, "TYPE") {
            parse_create_type(&mut cur)?
        } else if cur.peek_n_kw(1, "DOMAIN") {
            Some(parse_create_domain(&mut cur)?)
        } else if cur.peek_n_kw(1, "RULE")
            || (cur.peek_n_kw(1, "OR") && cur.peek_n_kw(2, "REPLACE") && cur.peek_n_kw(3, "RULE"))
        {
            Some(parse_create_rule(&mut cur)?)
        } else if cur.peek_n_kw(1, "STATISTICS") {
            Some(parse_create_statistics(&mut cur)?)
        } else if cur.peek_n_kw(1, "PUBLICATION") {
            Some(parse_create_publication(&mut cur)?)
        } else if cur.peek_n_kw(1, "COLLATION") {
            Some(parse_create_collation(&mut cur)?)
        } else if cur.peek_n_kw(1, "EXTENSION") {
            Some(parse_create_extension(&mut cur)?)
        } else {
            None
        }
    } else if first.is_keyword("DROP") {
        if cur.peek_n_kw(1, "TYPE") {
            Some(parse_drop_list(&mut cur, "TYPE", |names, if_exists, cascade| {
                PgUtilityDdlPlan::DropTypes {
                    names,
                    if_exists,
                    cascade,
                }
            })?)
        } else if cur.peek_n_kw(1, "DOMAIN") {
            Some(parse_drop_list(&mut cur, "DOMAIN", |names, if_exists, cascade| {
                PgUtilityDdlPlan::DropDomains {
                    names,
                    if_exists,
                    cascade,
                }
            })?)
        } else if cur.peek_n_kw(1, "RULE") {
            Some(parse_drop_rule(&mut cur)?)
        } else if cur.peek_n_kw(1, "STATISTICS") {
            Some(parse_drop_list(&mut cur, "STATISTICS", |names, if_exists, cascade| {
                PgUtilityDdlPlan::DropStatistics {
                    names,
                    if_exists,
                    cascade,
                }
            })?)
        } else if cur.peek_n_kw(1, "PUBLICATION") {
            Some(parse_drop_list(&mut cur, "PUBLICATION", |names, if_exists, cascade| {
                PgUtilityDdlPlan::DropPublication {
                    names,
                    if_exists,
                    cascade,
                }
            })?)
        } else if cur.peek_n_kw(1, "COLLATION") {
            Some(parse_drop_list(&mut cur, "COLLATION", |names, if_exists, cascade| {
                PgUtilityDdlPlan::DropCollation {
                    names,
                    if_exists,
                    cascade,
                }
            })?)
        } else if cur.peek_n_kw(1, "EXTENSION") {
            Some(parse_drop_list(&mut cur, "EXTENSION", |names, if_exists, cascade| {
                PgUtilityDdlPlan::DropExtensions {
                    names,
                    if_exists,
                    cascade,
                }
            })?)
        } else {
            None
        }
    } else if first.is_keyword("LOCK") {
        Some(parse_lock(&mut cur)?)
    } else if first.is_keyword("CLUSTER") {
        Some(parse_cluster(&mut cur)?)
    } else {
        None
    };

    Ok(plan_opt.and_then(|plan| encode_marker_statement(&plan)))
}

fn parse_create_type(cur: &mut Cursor<'_>) -> Result<Option<PgUtilityDdlPlan>> {
    cur.expect_kw("CREATE")?;
    cur.expect_kw("TYPE")?;
    let name = cur.parse_object_name()?;

    // Shell type: `CREATE TYPE name;` or EOF
    if cur.is_eof() || cur.eat_punct(';') {
        cur.consume_semi_and_eof()?;
        return Ok(Some(PgUtilityDdlPlan::CreateType {
            name,
            spec: PgTypeCreateSpec::Shell,
        }));
    }

    // Base I/O type: `CREATE TYPE name (INPUT = ..., OUTPUT = ...)`
    if cur.peek_punct('(') {
        let options = cur.consume_option_kv_list()?;
        cur.consume_semi_and_eof()?;
        return Ok(Some(PgUtilityDdlPlan::CreateType {
            name,
            spec: PgTypeCreateSpec::Base { options },
        }));
    }

    cur.expect_kw("AS")?;
    if cur.eat_kw("ENUM") {
        cur.expect_punct('(')?;
        let mut labels = Vec::new();
        while !cur.eat_punct(')') {
            labels.push(cur.parse_string_lit()?);
            let _ = cur.eat_punct(',');
        }
        cur.consume_semi_and_eof()?;
        return Ok(Some(PgUtilityDdlPlan::CreateType {
            name,
            spec: PgTypeCreateSpec::Enum { labels },
        }));
    }

    if cur.eat_kw("RANGE") {
        let options = cur.consume_option_kv_list()?;
        cur.consume_semi_and_eof()?;
        let subtype = options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("subtype"))
            .map(|(_, v)| v.clone())
            .ok_or_else(|| Error::sql_parse("CREATE TYPE ... AS RANGE requires SUBTYPE = <type>"))?;
        return Ok(Some(PgUtilityDdlPlan::CreateType {
            name,
            spec: PgTypeCreateSpec::Range { subtype, options },
        }));
    }

    // Composite type: `CREATE TYPE name AS (col1 type1 [COLLATE c1], ...)`
    cur.expect_punct('(')?;
    let mut fields = Vec::new();
    while !cur.eat_punct(')') {
        let fname = cur.parse_ident()?;
        let ftype = cur.parse_type_sql()?;
        let collation = if cur.eat_kw("COLLATE") {
            Some(cur.parse_object_name()?)
        } else {
            None
        };
        fields.push(PgCompositeFieldSpec {
            name: fname,
            type_sql: ftype,
            collation,
        });
        let _ = cur.eat_punct(',');
    }
    cur.consume_semi_and_eof()?;
    Ok(Some(PgUtilityDdlPlan::CreateType {
        name,
        spec: PgTypeCreateSpec::Composite { fields },
    }))
}

fn parse_alter_type(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("ALTER")?;
    cur.expect_kw("TYPE")?;
    let name = cur.parse_object_name()?;

    let op = if cur.eat_kw("ADD") {
        cur.expect_kw("VALUE")?;
        let if_not_exists = cur.consume_optional_if_not_exists()?;
        let value = cur.parse_string_lit()?;
        let mut before = None;
        let mut after = None;
        if cur.eat_kw("BEFORE") {
            before = Some(cur.parse_string_lit()?);
        } else if cur.eat_kw("AFTER") {
            after = Some(cur.parse_string_lit()?);
        }
        PgAlterTypeOp::AddValue {
            value,
            if_not_exists,
            before,
            after,
        }
    } else if cur.eat_kw("RENAME") {
        if cur.eat_kw("VALUE") {
            let old_value = cur.parse_string_lit()?;
            cur.expect_kw("TO")?;
            let new_value = cur.parse_string_lit()?;
            PgAlterTypeOp::RenameValue { old_value, new_value }
        } else {
            cur.expect_kw("TO")?;
            PgAlterTypeOp::RenameTo {
                new_name: cur.parse_object_name()?,
            }
        }
    } else if cur.eat_kw("OWNER") {
        cur.expect_kw("TO")?;
        PgAlterTypeOp::OwnerTo {
            new_owner: cur.parse_ident()?,
        }
    } else if cur.eat_kw("SET") {
        cur.expect_kw("SCHEMA")?;
        PgAlterTypeOp::SetSchema {
            new_schema: cur.parse_ident()?,
        }
    } else {
        let tok = cur.peek().map_or("<eof>", |t| t.raw);
        return Err(Error::sql_parse(format!("unsupported ALTER TYPE action near '{tok}'")));
    };

    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::AlterType { name, op })
}

fn parse_create_domain(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("CREATE")?;
    cur.expect_kw("DOMAIN")?;
    let name = cur.parse_object_name()?;
    let _ = cur.eat_kw("AS");
    let base_type_sql = cur.parse_type_sql()?;

    let mut collation = None;
    let mut default_sql = None;
    let mut not_null = false;
    let mut checks = Vec::new();

    while !cur.is_eof() && !cur.peek_punct(';') {
        if cur.eat_kw("COLLATE") {
            collation = Some(cur.parse_object_name()?);
            continue;
        }
        if cur.eat_kw("DEFAULT") {
            default_sql = Some(consume_domain_default_expr(cur)?);
            continue;
        }
        let cname = if cur.eat_kw("CONSTRAINT") {
            Some(cur.parse_ident()?)
        } else {
            None
        };
        if cur.eat_kw("NOT") {
            cur.expect_kw("NULL")?;
            not_null = true;
        } else if cur.eat_kw("NULL") {
            not_null = false;
        } else if cur.eat_kw("CHECK") {
            cur.expect_punct('(')?;
            let expr_sql = cur.consume_balanced_parens_inner()?;
            checks.push((cname, expr_sql));
        } else {
            let tok = cur.peek().map_or("<eof>", |t| t.raw);
            return Err(Error::sql_parse(format!(
                "unexpected token '{tok}' in CREATE DOMAIN"
            )));
        }
    }
    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::CreateDomain {
        name,
        base_type_sql,
        collation,
        default_sql,
        not_null,
        checks,
    })
}

fn consume_domain_default_expr(cur: &mut Cursor<'_>) -> Result<String> {
    let start = cur
        .peek()
        .ok_or_else(|| Error::sql_parse("expected DEFAULT expression in CREATE DOMAIN"))?
        .start;
    let mut depth = 0usize;
    while let Some(tok) = cur.peek() {
        match tok.kind {
            TokenKind::Punct('(') => depth += 1,
            TokenKind::Punct(')') => depth = depth.saturating_sub(1),
            TokenKind::Punct(';') if depth == 0 => break,
            _ if depth == 0
                && (tok.is_keyword("CONSTRAINT")
                    || tok.is_keyword("NOT")
                    || tok.is_keyword("NULL")
                    || tok.is_keyword("CHECK")
                    || tok.is_keyword("COLLATE")) =>
            {
                break
            }
            _ => {}
        }
        cur.pos += 1;
    }
    let end = cur
        .tokens
        .get(cur.pos.saturating_sub(1))
        .map_or(start, |t| t.end);
    Ok(cur.sql.get(start..end).unwrap_or_default().trim().to_string())
}

fn parse_alter_domain(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("ALTER")?;
    cur.expect_kw("DOMAIN")?;
    let name = cur.parse_object_name()?;

    let op = if cur.eat_kw("SET") {
        if cur.eat_kw("DEFAULT") {
            let expr_start = cur
                .peek()
                .ok_or_else(|| Error::sql_parse("expected DEFAULT expression"))?
                .start;
            while let Some(t) = cur.peek() {
                if matches!(t.kind, TokenKind::Punct(';')) {
                    break;
                }
                cur.pos += 1;
            }
            let expr_end = cur
                .tokens
                .get(cur.pos.saturating_sub(1))
                .map_or(expr_start, |t| t.end);
            PgAlterDomainOp::SetDefault(cur.sql.get(expr_start..expr_end).unwrap_or_default().trim().to_string())
        } else if cur.eat_kw("NOT") {
            cur.expect_kw("NULL")?;
            PgAlterDomainOp::SetNotNull
        } else if cur.eat_kw("SCHEMA") {
            PgAlterDomainOp::SetSchema(cur.parse_ident()?)
        } else {
            return Err(Error::sql_parse("invalid ALTER DOMAIN SET clause"));
        }
    } else if cur.eat_kw("DROP") {
        if cur.eat_kw("DEFAULT") {
            PgAlterDomainOp::DropDefault
        } else if cur.eat_kw("NOT") {
            cur.expect_kw("NULL")?;
            PgAlterDomainOp::DropNotNull
        } else if cur.eat_kw("CONSTRAINT") {
            let if_exists = cur.consume_optional_if_exists()?;
            let cname = cur.parse_ident()?;
            let cascade = cur.consume_cascade_restrict();
            PgAlterDomainOp::DropConstraint {
                name: cname,
                if_exists,
                cascade,
            }
        } else {
            return Err(Error::sql_parse("invalid ALTER DOMAIN DROP clause"));
        }
    } else if cur.eat_kw("ADD") {
        let cname = if cur.eat_kw("CONSTRAINT") {
            Some(cur.parse_ident()?)
        } else {
            None
        };
        cur.expect_kw("CHECK")?;
        cur.expect_punct('(')?;
        let expr_sql = cur.consume_balanced_parens_inner()?;
        let not_valid = if cur.eat_kw("NOT") {
            cur.expect_kw("VALID")?;
            true
        } else {
            false
        };
        PgAlterDomainOp::AddCheck {
            name: cname,
            expr_sql,
            not_valid,
        }
    } else if cur.eat_kw("VALIDATE") {
        cur.expect_kw("CONSTRAINT")?;
        PgAlterDomainOp::ValidateConstraint(cur.parse_ident()?)
    } else if cur.eat_kw("OWNER") {
        cur.expect_kw("TO")?;
        PgAlterDomainOp::OwnerTo(cur.parse_ident()?)
    } else if cur.eat_kw("RENAME") {
        if cur.eat_kw("CONSTRAINT") {
            let old_name = cur.parse_ident()?;
            cur.expect_kw("TO")?;
            let new_name = cur.parse_ident()?;
            PgAlterDomainOp::RenameConstraint { old_name, new_name }
        } else {
            cur.expect_kw("TO")?;
            PgAlterDomainOp::RenameTo(cur.parse_object_name()?)
        }
    } else {
        let tok = cur.peek().map_or("<eof>", |t| t.raw);
        return Err(Error::sql_parse(format!("unsupported ALTER DOMAIN action near '{tok}'")));
    };

    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::AlterDomain { name, op })
}

fn parse_drop_list<F>(cur: &mut Cursor<'_>, kind_kw: &str, build: F) -> Result<PgUtilityDdlPlan>
where
    F: FnOnce(Vec<String>, bool, bool) -> PgUtilityDdlPlan,
{
    cur.expect_kw("DROP")?;
    cur.expect_kw(kind_kw)?;
    let if_exists = cur.consume_optional_if_exists()?;
    let mut names = vec![cur.parse_object_name()?];
    while cur.eat_punct(',') {
        names.push(cur.parse_object_name()?);
    }
    let cascade = cur.consume_cascade_restrict();
    cur.consume_semi_and_eof()?;
    Ok(build(names, if_exists, cascade))
}

fn parse_create_rule(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("CREATE")?;
    let or_replace = if cur.eat_kw("OR") {
        cur.expect_kw("REPLACE")?;
        true
    } else {
        false
    };
    cur.expect_kw("RULE")?;
    let name = cur.parse_ident()?;
    cur.expect_kw("AS")?;
    cur.expect_kw("ON")?;
    let event_tok = cur
        .peek()
        .ok_or_else(|| Error::sql_parse("expected SELECT/INSERT/UPDATE/DELETE in CREATE RULE"))?;
    let event = event_tok.raw.to_ascii_uppercase();
    if !matches!(event.as_str(), "SELECT" | "INSERT" | "UPDATE" | "DELETE") {
        return Err(Error::sql_parse(format!("invalid rule event '{event}'")));
    }
    cur.pos += 1;
    cur.expect_kw("TO")?;
    let table_name = cur.parse_object_name()?;

    let where_sql = if cur.eat_kw("WHERE") {
        let start = cur
            .peek()
            .ok_or_else(|| Error::sql_parse("expected WHERE condition in CREATE RULE"))?
            .start;
        let mut depth = 0usize;
        while let Some(t) = cur.peek() {
            match t.kind {
                TokenKind::Punct('(') => depth += 1,
                TokenKind::Punct(')') => depth = depth.saturating_sub(1),
                _ if depth == 0 && t.is_keyword("DO") => break,
                _ => {}
            }
            cur.pos += 1;
        }
        let end = cur
            .tokens
            .get(cur.pos.saturating_sub(1))
            .map_or(start, |t| t.end);
        Some(cur.sql.get(start..end).unwrap_or_default().trim().to_string())
    } else {
        None
    };

    cur.expect_kw("DO")?;
    let instead = if cur.eat_kw("INSTEAD") {
        true
    } else {
        let _ = cur.eat_kw("ALSO");
        false
    };

    let actions_sql = if cur.eat_kw("NOTHING") {
        Vec::new()
    } else if cur.eat_punct('(') {
        let inner = cur.consume_balanced_parens_inner()?;
        if inner.eq_ignore_ascii_case("NOTHING") || inner.is_empty() {
            Vec::new()
        } else {
            split_statements(&inner)?
                .into_iter()
                .map(str::to_string)
                .collect()
        }
    } else {
        let start = cur
            .peek()
            .ok_or_else(|| Error::sql_parse("expected rule action after DO"))?
            .start;
        while let Some(t) = cur.peek() {
            if matches!(t.kind, TokenKind::Punct(';')) {
                break;
            }
            cur.pos += 1;
        }
        let end = cur
            .tokens
            .get(cur.pos.saturating_sub(1))
            .map_or(start, |t| t.end);
        vec![cur.sql.get(start..end).unwrap_or_default().trim().to_string()]
    };

    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::CreateRule {
        or_replace,
        name,
        event,
        table_name,
        where_sql,
        instead,
        actions_sql,
    })
}

fn parse_drop_rule(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("DROP")?;
    cur.expect_kw("RULE")?;
    let if_exists = cur.consume_optional_if_exists()?;
    let name = cur.parse_ident()?;
    cur.expect_kw("ON")?;
    let table_name = cur.parse_object_name()?;
    let cascade = cur.consume_cascade_restrict();
    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::DropRule {
        name,
        table_name,
        if_exists,
        cascade,
    })
}

fn parse_create_statistics(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("CREATE")?;
    cur.expect_kw("STATISTICS")?;
    let if_not_exists = cur.consume_optional_if_not_exists()?;
    let name = if !cur.peek_punct('(') && !cur.peek_kw("ON") {
        Some(cur.parse_object_name()?)
    } else {
        None
    };
    let mut kinds = Vec::new();
    if cur.eat_punct('(') {
        while !cur.eat_punct(')') {
            kinds.push(cur.parse_ident()?);
            let _ = cur.eat_punct(',');
        }
    }
    cur.expect_kw("ON")?;
    let mut columns_sql = Vec::new();
    loop {
        let start = cur
            .peek()
            .ok_or_else(|| Error::sql_parse("expected expression/column list in CREATE STATISTICS"))?
            .start;
        let mut depth = 0usize;
        while let Some(t) = cur.peek() {
            match t.kind {
                TokenKind::Punct('(') => depth += 1,
                TokenKind::Punct(')') => depth = depth.saturating_sub(1),
                TokenKind::Punct(',') if depth == 0 => break,
                _ if depth == 0 && t.is_keyword("FROM") => break,
                _ => {}
            }
            cur.pos += 1;
        }
        let end = cur
            .tokens
            .get(cur.pos.saturating_sub(1))
            .map_or(start, |t| t.end);
        columns_sql.push(cur.sql.get(start..end).unwrap_or_default().trim().to_string());
        if !cur.eat_punct(',') {
            break;
        }
    }
    cur.expect_kw("FROM")?;
    let table_name = cur.parse_object_name()?;
    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::CreateStatistics {
        name,
        if_not_exists,
        kinds,
        columns_sql,
        table_name,
    })
}

fn parse_alter_statistics(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("ALTER")?;
    cur.expect_kw("STATISTICS")?;
    let name = cur.parse_object_name()?;
    let mut target = None;
    let mut new_name = None;
    let mut new_schema = None;
    let mut owner = None;

    if cur.eat_kw("SET") {
        if cur.eat_kw("STATISTICS") {
            let sign = if cur
                .peek()
                .is_some_and(|t| matches!(&t.kind, TokenKind::Operator(op) if op == "-"))
            {
                cur.pos += 1;
                -1i32
            } else {
                1i32
            };
            let num_tok = cur
                .peek()
                .ok_or_else(|| Error::sql_parse("expected statistics target"))?;
            let n = if num_tok.is_keyword("DEFAULT") {
                cur.pos += 1;
                -1
            } else {
                let raw = num_tok.raw;
                cur.pos += 1;
                sign * raw
                    .parse::<i32>()
                    .map_err(|_| Error::sql_parse(format!("invalid statistics target '{raw}'")))?
            };
            target = Some(n);
        } else {
            cur.expect_kw("SCHEMA")?;
            new_schema = Some(cur.parse_ident()?);
        }
    } else if cur.eat_kw("RENAME") {
        cur.expect_kw("TO")?;
        new_name = Some(cur.parse_object_name()?);
    } else if cur.eat_kw("OWNER") {
        cur.expect_kw("TO")?;
        owner = Some(cur.parse_ident()?);
    } else {
        return Err(Error::sql_parse("unsupported ALTER STATISTICS clause"));
    }

    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::AlterStatistics {
        name,
        target,
        new_name,
        new_schema,
        owner,
    })
}

fn parse_create_publication(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("CREATE")?;
    cur.expect_kw("PUBLICATION")?;
    let name = cur.parse_ident()?;
    let mut all_tables = false;
    let mut tables = Vec::new();
    let mut publish_ops = "insert, update, delete, truncate".to_string();

    if cur.eat_kw("FOR") {
        if cur.eat_kw("ALL") {
            cur.expect_kw("TABLES")?;
            all_tables = true;
        } else {
            while !cur.is_eof() && !cur.peek_kw("WITH") && !cur.peek_punct(';') {
                if cur.eat_kw("TABLE") {
                    tables.push(cur.parse_object_name()?);
                } else {
                    let _ = cur.eat_punct(',');
                    if !cur.peek_kw("WITH") && !cur.peek_punct(';') {
                        tables.push(cur.parse_object_name()?);
                    }
                }
                let _ = cur.eat_punct(',');
            }
        }
    }
    if cur.eat_kw("WITH") {
        for (k, v) in cur.consume_option_kv_list()? {
            if k.eq_ignore_ascii_case("publish") {
                publish_ops = v.trim_matches('\'').to_string();
            }
        }
    }
    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::CreatePublication {
        name,
        all_tables,
        tables,
        publish_ops,
    })
}

fn parse_alter_publication(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("ALTER")?;
    cur.expect_kw("PUBLICATION")?;
    let name = cur.parse_ident()?;
    let mut add_tables = Vec::new();
    let mut drop_tables = Vec::new();
    let mut set_tables = None;
    let mut all_tables = None;
    let mut publish_ops = None;
    let mut new_name = None;
    let mut owner = None;

    if cur.eat_kw("ADD") {
        cur.expect_kw("TABLE")?;
        add_tables.push(cur.parse_object_name()?);
        while cur.eat_punct(',') {
            add_tables.push(cur.parse_object_name()?);
        }
    } else if cur.eat_kw("DROP") {
        cur.expect_kw("TABLE")?;
        drop_tables.push(cur.parse_object_name()?);
        while cur.eat_punct(',') {
            drop_tables.push(cur.parse_object_name()?);
        }
    } else if cur.eat_kw("SET") {
        if cur.peek_punct('(') {
            for (k, v) in cur.consume_option_kv_list()? {
                if k.eq_ignore_ascii_case("publish") {
                    publish_ops = Some(v.trim_matches('\'').to_string());
                }
            }
        } else if cur.eat_kw("ALL") {
            cur.expect_kw("TABLES")?;
            all_tables = Some(true);
        } else {
            let _ = cur.eat_kw("TABLE");
            let mut list = vec![cur.parse_object_name()?];
            while cur.eat_punct(',') {
                list.push(cur.parse_object_name()?);
            }
            set_tables = Some(list);
        }
    } else if cur.eat_kw("RENAME") {
        cur.expect_kw("TO")?;
        new_name = Some(cur.parse_ident()?);
    } else if cur.eat_kw("OWNER") {
        cur.expect_kw("TO")?;
        owner = Some(cur.parse_ident()?);
    }
    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::AlterPublication {
        name,
        add_tables,
        drop_tables,
        set_tables,
        all_tables,
        publish_ops,
        new_name,
        owner,
    })
}

fn parse_create_collation(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("CREATE")?;
    cur.expect_kw("COLLATION")?;
    let if_not_exists = cur.consume_optional_if_not_exists()?;
    let name = cur.parse_object_name()?;
    let mut provider = None;
    let mut locale = None;
    let mut lc_collate = None;
    let mut lc_ctype = None;
    let mut deterministic = true;
    let mut from_collation = None;

    if cur.eat_kw("FROM") {
        from_collation = Some(cur.parse_object_name()?);
    } else if cur.peek_punct('(') {
        for (k, v) in cur.consume_option_kv_list()? {
            let val = v.trim_matches('\'').to_string();
            match k.to_ascii_lowercase().as_str() {
                "provider" => provider = Some(val),
                "locale" => locale = Some(val),
                "lc_collate" => lc_collate = Some(val),
                "lc_ctype" => lc_ctype = Some(val),
                "deterministic" => deterministic = !val.eq_ignore_ascii_case("false"),
                _ => {}
            }
        }
    }
    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::CreateCollation {
        name,
        if_not_exists,
        provider,
        locale,
        lc_collate,
        lc_ctype,
        deterministic,
        from_collation,
    })
}

fn parse_lock(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("LOCK")?;
    let _ = cur.eat_kw("TABLE");
    let _ = cur.eat_kw("ONLY");
    let mut tables = vec![cur.parse_object_name()?];
    while cur.eat_punct(',') {
        let _ = cur.eat_kw("ONLY");
        tables.push(cur.parse_object_name()?);
    }
    let mut mode = "ACCESS EXCLUSIVE".to_string();
    if cur.eat_kw("IN") {
        let start = cur
            .peek()
            .ok_or_else(|| Error::sql_parse("expected lock mode in LOCK TABLE"))?
            .start;
        while let Some(t) = cur.peek() {
            if t.is_keyword("MODE") || t.is_keyword("NOWAIT") || matches!(t.kind, TokenKind::Punct(';')) {
                break;
            }
            cur.pos += 1;
        }
        let end = cur
            .tokens
            .get(cur.pos.saturating_sub(1))
            .map_or(start, |t| t.end);
        mode = cur.sql.get(start..end).unwrap_or_default().to_ascii_uppercase();
        let _ = cur.eat_kw("MODE");
    }
    let nowait = cur.eat_kw("NOWAIT");
    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::LockTable { tables, mode, nowait })
}

fn parse_cluster(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("CLUSTER")?;
    let mut verbose = cur.eat_kw("VERBOSE");
    if cur.eat_punct('(') {
        let opts = cur.consume_balanced_parens_inner()?;
        if opts.to_ascii_uppercase().contains("VERBOSE") {
            verbose = true;
        }
    }
    let mut table_name = None;
    let mut index_name = None;
    if !cur.is_eof() && !cur.peek_punct(';') {
        if cur.eat_kw("ON") {
            index_name = Some(cur.parse_object_name()?);
        } else {
            table_name = Some(cur.parse_object_name()?);
            if cur.eat_kw("USING") {
                index_name = Some(cur.parse_object_name()?);
            }
        }
    }
    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::Cluster {
        verbose,
        table_name,
        index_name,
    })
}

fn parse_alter_table_pg(cur: &mut Cursor<'_>) -> Result<Option<PgUtilityDdlPlan>> {
    cur.expect_kw("ALTER")?;
    cur.expect_kw("TABLE")?;
    let if_exists = cur.consume_optional_if_exists()?;
    let _only = cur.eat_kw("ONLY");

    let table_start = cur
        .peek()
        .ok_or_else(|| Error::sql_parse("expected table name in ALTER TABLE"))?
        .start;
    let table_name = cur.parse_object_name()?;
    let table_end = cur
        .tokens
        .get(cur.pos.saturating_sub(1))
        .map_or(table_start, |t| t.end);
    let raw_table = cur.sql.get(table_start..table_end).unwrap_or(&table_name);

    // Split top-level comma clauses at depth == 0.
    let mut clauses: Vec<(&[Token<'_>], String)> = Vec::new();
    while !cur.is_eof() && !cur.peek_punct(';') {
        let clause_tok_start = cur.pos;
        let start_byte = cur.peek().map_or(cur.sql.len(), |t| t.start);
        let mut depth = 0usize;
        while let Some(tok) = cur.peek() {
            match tok.kind {
                TokenKind::Punct('(') => depth += 1,
                TokenKind::Punct(')') => depth = depth.saturating_sub(1),
                TokenKind::Punct(',') | TokenKind::Punct(';') if depth == 0 => break,
                _ => {}
            }
            cur.pos += 1;
        }
        let end_byte = cur
            .tokens
            .get(cur.pos.saturating_sub(1))
            .map_or(start_byte, |t| t.end);
        let clause_tokens = cur.tokens.get(clause_tok_start..cur.pos).unwrap_or_default();
        let clause_sql = cur.sql.get(start_byte..end_byte).unwrap_or_default().trim().to_string();
        if !clause_tokens.is_empty() {
            clauses.push((clause_tokens, clause_sql));
        }
        let _ = cur.eat_punct(',');
    }
    cur.consume_semi_and_eof()?;

    let mut pg_ops = Vec::new();
    let mut standard_clauses = Vec::new();
    for (ctoks, csql) in &clauses {
        if let Some(op) = parse_pg_alter_table_clause(csql, ctoks)? {
            pg_ops.push(op);
        } else {
            standard_clauses.push(csql.clone());
        }
    }

    // Only hijack via pg_frontend if there is at least one PG extended clause
    // that `sqlparser` cannot execute cleanly on its own.
    if pg_ops.is_empty() {
        return Ok(None);
    }

    let standard_alter_sql = if standard_clauses.is_empty() {
        None
    } else {
        Some(format!("ALTER TABLE {raw_table} {}", standard_clauses.join(", ")))
    };

    Ok(Some(PgUtilityDdlPlan::AlterTablePg {
        table_name,
        if_exists,
        ops: pg_ops,
        standard_alter_sql,
    }))
}

fn parse_pg_alter_table_clause(sql_slice: &str, tokens: &[Token<'_>]) -> Result<Option<PgAlterTableOp>> {
    let mut c = Cursor::new(sql_slice, tokens);
    // Notice `c.sql` is `sql_slice` (wait: token byte offsets are into the FULL sql!
    // So never slice `c.sql` with `tok.start..tok.end`; use `tok.raw` / token iteration!).
    let op = if c.eat_kw("INHERIT") {
        PgAlterTableOp::Inherit(c.parse_object_name()?)
    } else if c.eat_kw("NO") && c.eat_kw("INHERIT") {
        PgAlterTableOp::NoInherit(c.parse_object_name()?)
    } else if c.eat_kw("CLUSTER") && c.eat_kw("ON") {
        PgAlterTableOp::ClusterOn(c.parse_object_name()?)
    } else if c.eat_kw("SET") {
        if c.eat_kw("WITHOUT") {
            if c.eat_kw("CLUSTER") {
                PgAlterTableOp::SetWithoutCluster
            } else if c.eat_kw("OIDS") {
                PgAlterTableOp::SetWithoutOids
            } else {
                return Ok(None);
            }
        } else if c.eat_kw("LOGGED") {
            PgAlterTableOp::SetLogged
        } else if c.eat_kw("UNLOGGED") {
            PgAlterTableOp::SetUnlogged
        } else if c.eat_kw("TABLESPACE") {
            PgAlterTableOp::UnsupportedForm("SET TABLESPACE".to_string())
        } else if c.eat_kw("ACCESS") && c.eat_kw("METHOD") {
            PgAlterTableOp::UnsupportedForm("SET ACCESS METHOD".to_string())
        } else if c.peek_punct('(') {
            PgAlterTableOp::SetRelOptions(parse_kv_tokens_from_tok_raw(&mut c)?)
        } else {
            return Ok(None);
        }
    } else if c.eat_kw("RESET") && c.peek_punct('(') {
        c.expect_punct('(')?;
        let mut names = Vec::new();
        while !c.eat_punct(')') {
            names.push(c.parse_ident()?);
            let _ = c.eat_punct(',');
        }
        PgAlterTableOp::ResetRelOptions(names)
    } else if c.eat_kw("REPLICA") && c.eat_kw("IDENTITY") {
        if c.eat_kw("DEFAULT") {
            PgAlterTableOp::ReplicaIdentityDefault
        } else if c.eat_kw("FULL") {
            PgAlterTableOp::ReplicaIdentityFull
        } else if c.eat_kw("NOTHING") {
            PgAlterTableOp::ReplicaIdentityNothing
        } else if c.eat_kw("USING") && c.eat_kw("INDEX") {
            PgAlterTableOp::ReplicaIdentityUsingIndex(c.parse_object_name()?)
        } else {
            return Err(Error::sql_parse("invalid REPLICA IDENTITY specification"));
        }
    } else if c.eat_kw("VALIDATE") && c.eat_kw("CONSTRAINT") {
        PgAlterTableOp::ValidateConstraint(c.parse_ident()?)
    } else if c.eat_kw("OF") {
        PgAlterTableOp::UnsupportedForm("OF".to_string())
    } else if c.peek_kw("NOT") && c.peek_n_kw(1, "OF") {
        PgAlterTableOp::UnsupportedForm("NOT OF".to_string())
    } else if c.eat_kw("ENABLE") {
        let mode = if c.eat_kw("REPLICA") {
            'R'
        } else if c.eat_kw("ALWAYS") {
            'A'
        } else {
            'O'
        };
        if c.eat_kw("RULE") {
            PgAlterTableOp::EnableRule {
                mode,
                rule_name: c.parse_ident()?,
            }
        } else if c.eat_kw("TRIGGER") {
            let target = c
                .peek()
                .map(|t| t.raw.to_ascii_lowercase())
                .ok_or_else(|| Error::sql_parse("expected trigger name or ALL/USER"))?;
            PgAlterTableOp::EnableTrigger { mode, target }
        } else {
            return Ok(None);
        }
    } else if c.eat_kw("DISABLE") {
        if c.eat_kw("RULE") {
            PgAlterTableOp::DisableRule(c.parse_ident()?)
        } else if c.eat_kw("TRIGGER") {
            let target = c
                .peek()
                .map(|t| t.raw.to_ascii_lowercase())
                .ok_or_else(|| Error::sql_parse("expected trigger name or ALL/USER"))?;
            PgAlterTableOp::DisableTrigger(target)
        } else {
            return Ok(None);
        }
    } else if c.eat_kw("ALTER") {
        let _ = c.eat_kw("COLUMN");
        let column = c.parse_ident()?;
        if c.eat_kw("SET") {
            if c.eat_kw("COMPRESSION") {
                let method = c.parse_ident()?;
                PgAlterTableOp::ColumnSetCompression { column, method }
            } else if c.eat_kw("GENERATED") {
                PgAlterTableOp::UnsupportedForm("ALTER COLUMN … SET GENERATED".to_string())
            } else if c.eat_kw("EXPRESSION") {
                PgAlterTableOp::UnsupportedForm("ALTER COLUMN … SET EXPRESSION".to_string())
            } else if c.peek_punct('(') {
                PgAlterTableOp::ColumnSetOptions {
                    column,
                    options: parse_kv_tokens_from_tok_raw(&mut c)?,
                }
            } else {
                return Ok(None);
            }
        } else if c.eat_kw("RESET") && c.peek_punct('(') {
            c.expect_punct('(')?;
            let mut names = Vec::new();
            while !c.eat_punct(')') {
                names.push(c.parse_ident()?);
                let _ = c.eat_punct(',');
            }
            PgAlterTableOp::ColumnResetOptions { column, names }
        } else if c.eat_kw("DROP") && c.eat_kw("EXPRESSION") {
            PgAlterTableOp::UnsupportedForm("ALTER COLUMN … DROP EXPRESSION".to_string())
        } else if c.eat_kw("RESTART") {
            PgAlterTableOp::UnsupportedForm("ALTER COLUMN … RESTART".to_string())
        } else {
            return Ok(None);
        }
    } else {
        return Ok(None);
    };

    Ok(Some(op))
}

fn parse_create_extension(cur: &mut Cursor<'_>) -> Result<PgUtilityDdlPlan> {
    cur.expect_kw("CREATE")?;
    cur.expect_kw("EXTENSION")?;
    let if_not_exists = cur.consume_optional_if_not_exists()?;
    let name = cur.parse_object_name()?;
    let _ = cur.eat_kw("WITH");
    let mut schema = None;
    let mut version = None;
    let mut cascade = false;
    while !cur.is_eof() && !cur.peek_punct(';') {
        if cur.eat_kw("SCHEMA") {
            schema = Some(cur.parse_object_name()?);
        } else if cur.eat_kw("VERSION") {
            version = Some(
                cur.parse_string_lit()
                    .or_else(|_| cur.parse_ident())?,
            );
        } else if cur.eat_kw("CASCADE") {
            cascade = true;
        } else if cur.eat_kw("FROM") {
            // Optional legacy PG `FROM old_version` clause
            let _ = cur.parse_string_lit().or_else(|_| cur.parse_ident())?;
        } else {
            let tok = cur.peek().map_or("<eof>", |t| t.raw);
            return Err(Error::sql_parse(format!("unexpected token '{tok}' in CREATE EXTENSION")));
        }
    }
    cur.consume_semi_and_eof()?;
    Ok(PgUtilityDdlPlan::CreateExtension {
        name,
        if_not_exists,
        schema,
        version,
        cascade,
    })
}

fn parse_kv_tokens_from_tok_raw(cur: &mut Cursor<'_>) -> Result<Vec<(String, String)>> {
    cur.expect_punct('(')?;
    let mut opts = Vec::new();
    while !cur.eat_punct(')') {
        let key = cur.parse_ident()?;
        let val = if cur
            .peek()
            .is_some_and(|t| matches!(&t.kind, TokenKind::Operator(op) if op == "="))
        {
            cur.pos += 1;
            let mut parts = Vec::new();
            while let Some(t) = cur.peek() {
                if matches!(t.kind, TokenKind::Punct(',') | TokenKind::Punct(')')) {
                    break;
                }
                parts.push(t.raw.to_string());
                cur.pos += 1;
            }
            parts.join(" ")
        } else {
            "true".to_string()
        };
        opts.push((key, val));
        let _ = cur.eat_punct(',');
    }
    Ok(opts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::pg_frontend::stmt::{decode_marker_statement, PG_FRONTEND_STMT_MARKER};

    #[test]
    fn parses_alter_type_domain_rule_statistics_lock_cluster() {
        for sql in [
            "ALTER TYPE mood ADD VALUE IF NOT EXISTS 'ecstatic' AFTER 'happy';",
            "ALTER TYPE mood RENAME VALUE 'ok' TO 'fine';",
            "CREATE TYPE shell_t;",
            "CREATE TYPE pair_t AS (a INT, b TEXT COLLATE \"C\");",
            "CREATE TYPE float_range AS RANGE (SUBTYPE = float8);",
            "CREATE DOMAIN pos_int AS INT DEFAULT 1 NOT NULL CHECK (VALUE > 0);",
            "ALTER DOMAIN pos_int ADD CONSTRAINT chk_max CHECK (VALUE < 1000);",
            "DROP DOMAIN pos_int CASCADE;",
            "CREATE RULE r_ins AS ON INSERT TO t DO INSTEAD NOTHING;",
            "DROP RULE IF EXISTS r_ins ON t;",
            "CREATE STATISTICS s1 (ndistinct, dependencies) ON a, b FROM t;",
            "CREATE PUBLICATION pub1 FOR TABLE a, b WITH (publish = 'insert, update');",
            "LOCK TABLE t IN SHARE ROW EXCLUSIVE MODE NOWAIT;",
            "CLUSTER VERBOSE t USING idx_t;",
            "ALTER TABLE t ADD COLUMN z INT, CLUSTER ON idx_t, SET LOGGED;",
        ] {
            let stmts = try_parse_pg_ddl(sql).unwrap().expect(sql);
            assert_eq!(stmts.len(), 1);
            if let Statement::Execute { name, parameters, .. } = stmts.first().unwrap() {
                assert_eq!(name.to_string(), PG_FRONTEND_STMT_MARKER);
                assert!(decode_marker_statement(PG_FRONTEND_STMT_MARKER, parameters).unwrap().is_ok());
            } else {
                panic!("expected marker Execute statement for {sql}");
            }
        }
    }
}
