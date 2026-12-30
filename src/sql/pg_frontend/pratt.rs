//! Precedence-climbing Pratt expression parser & canonical lowerer for
//! PostgreSQL 18 expression syntax not natively handled by `sqlparser-0.53`.
//!
//! Handles `expr IS [NOT] JSON [VALUE | ARRAY | OBJECT | SCALAR] [WITH | WITHOUT UNIQUE [KEYS]]`,
//! custom PG operators (`^@`, `#-`, `?-`, `@-@`, `##`, `-|-`, `&<`, `&>`, `<<=`, `>>=`),
//! unary `|/` (sqrt), `||/` (cbrt), `@` (abs), postfix `::type` / `[idx]` / `COLLATE`,
//! and inline column `COLLATE` clauses in DDL.

use super::lexer::{tokenize, Token, TokenKind};
use crate::{Error, Result};

#[derive(Debug, Clone)]
enum PrattExpr {
    Raw(String),
    Group(Box<PrattExpr>),
    Unary {
        op: String,
        expr: Box<PrattExpr>,
    },
    Binary {
        left: Box<PrattExpr>,
        op: String,
        right: Box<PrattExpr>,
    },
    PostfixCast {
        expr: Box<PrattExpr>,
        type_sql: String,
    },
    PostfixSubscript {
        expr: Box<PrattExpr>,
        inside: String,
    },
    PostfixMember {
        expr: Box<PrattExpr>,
        field: String,
    },
    PostfixCollate {
        expr: Box<PrattExpr>,
        collation: String,
    },
    AtTimeZone {
        expr: Box<PrattExpr>,
        zone: Box<PrattExpr>,
    },
    IsJson {
        expr: Box<PrattExpr>,
        negated: bool,
        kind: String,
        unique_keys: bool,
    },
    IsPredicate {
        expr: Box<PrattExpr>,
        tail_sql: String,
    },
}

impl PrattExpr {
    fn to_compat_sql(&self) -> String {
        match self {
            PrattExpr::Raw(s) => s.clone(),
            PrattExpr::Group(inner) => format!("({})", inner.to_compat_sql()),
            PrattExpr::Unary { op, expr } => {
                let rhs = expr.to_compat_sql();
                match op.as_str() {
                    "|/" => format!("sqrt({rhs})"),
                    "||/" => format!("cbrt({rhs})"),
                    "@" => format!("abs({rhs})"),
                    "NOT" => format!("NOT {rhs}"),
                    "+" | "-" => format!("{op}{rhs}"),
                    _ => format!("__pg_unary_op({}, {rhs})", quote_sql_str(op)),
                }
            }
            PrattExpr::Binary { left, op, right } => {
                let lhs = left.to_compat_sql();
                let rhs = right.to_compat_sql();
                if is_custom_pg_lowered_op(op) {
                    format!("__pg_op({}, {lhs}, {rhs})", quote_sql_str(op))
                } else {
                    format!("{lhs} {op} {rhs}")
                }
            }
            PrattExpr::PostfixCast { expr, type_sql } => {
                format!("{}::{type_sql}", expr.to_compat_sql())
            }
            PrattExpr::PostfixSubscript { expr, inside } => {
                format!("{}[{inside}]", expr.to_compat_sql())
            }
            PrattExpr::PostfixMember { expr, field } => {
                format!("{}.{field}", expr.to_compat_sql())
            }
            PrattExpr::PostfixCollate { expr, collation } => {
                format!("{} COLLATE {collation}", expr.to_compat_sql())
            }
            PrattExpr::AtTimeZone { expr, zone } => {
                format!("{} AT TIME ZONE {}", expr.to_compat_sql(), zone.to_compat_sql())
            }
            PrattExpr::IsJson {
                expr,
                negated,
                kind,
                unique_keys,
            } => {
                let inner = format!(
                    "__pg_is_json({}, {}, {})",
                    expr.to_compat_sql(),
                    quote_sql_str(kind),
                    if *unique_keys { "TRUE" } else { "FALSE" }
                );
                if *negated {
                    format!("(NOT {inner})")
                } else {
                    inner
                }
            }
            PrattExpr::IsPredicate { expr, tail_sql } => {
                format!("{} {tail_sql}", expr.to_compat_sql())
            }
        }
    }
}

fn quote_sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn is_custom_pg_lowered_op(op: &str) -> bool {
    matches!(
        op,
        "^@" | "#-"
            | "?-"
            | "?#"
            | "?-|"
            | "?||"
            | "@-@"
            | "##"
            | "-|-"
            | "&<"
            | "&>"
            | "<<="
            | ">>="
            | "<<|"
            | ">>|"
            | "|>>"
            | "&<|"
            | "|>&"
            | "<^"
            | ">^"
    )
}

fn sql_needs_pg_expr_rewrite(sql: &str) -> bool {
    sql.contains("^@")
        || sql.contains("#-")
        || sql.contains("?-")
        || sql.contains("?#")
        || sql.contains("?-|")
        || sql.contains("?||")
        || sql.contains("|/")
        || sql.contains("@-@")
        || sql.contains("##")
        || sql.contains("-|-")
        || sql.contains("&<")
        || sql.contains("&>")
        || sql.contains("<<=")
        || sql.contains(">>=")
        || sql.contains("<<|")
        || sql.contains(">>|")
        || sql.contains("|>>")
        || sql.contains("<^")
        || sql.contains(">^")
        || sql.to_ascii_uppercase().contains("JSON")
        || sql.to_ascii_uppercase().contains("COLLATE")
}

/// Fast non-destructive compatibility rewriter over PostgreSQL 18 expressions
/// and inline column `COLLATE` clauses that `sqlparser-0.53` fails to parse.
///
/// Returns `Some(rewritten_sql)` only when at least one expression/clause was
/// rewritten using the Pratt parser and token-span engine.
pub fn rewrite_pg_syntax_for_compat(sql: &str) -> Option<String> {
    if !sql_needs_pg_expr_rewrite(sql) {
        return None;
    }
    let tokens = tokenize(sql).ok()?;
    let (mut current, changed_collate) = strip_column_def_collate(sql, &tokens);

    let active_tokens = if changed_collate {
        tokenize(&current).ok()?
    } else {
        tokens
    };

    let mut changed_expr = false;
    if has_special_pg_expr_tokens(&active_tokens) {
        if let Some(rewritten) = rewrite_expression_spans(&current, &active_tokens) {
            if rewritten != current {
                current = rewritten;
                changed_expr = true;
            }
        }
    }

    if changed_collate || changed_expr {
        Some(current)
    } else {
        None
    }
}

fn has_special_pg_expr_tokens(tokens: &[Token<'_>]) -> bool {
    tokens.iter().enumerate().any(|(idx, tok)| {
        matches!(&tok.kind, TokenKind::Operator(op) if is_custom_pg_lowered_op(op) || matches!(op.as_str(), "|/" | "||/" | "@"))
            || (tok.is_keyword("IS")
                && (tokens.get(idx + 1).is_some_and(|n| n.is_keyword("JSON"))
                    || (tokens.get(idx + 1).is_some_and(|n| n.is_keyword("NOT"))
                        && tokens.get(idx + 2).is_some_and(|n| n.is_keyword("JSON")))))
    })
}

/// Remove inline `COLLATE <coll>` modifiers from column definitions inside
/// `CREATE TABLE (...)` or `ALTER TABLE ... ALTER COLUMN ... TYPE ... COLLATE <coll>`
/// when `sqlparser` fails on quoted/qualified collation identifiers.
fn strip_column_def_collate(sql: &str, tokens: &[Token<'_>]) -> (String, bool) {
    let is_create_table =
        tokens.first().is_some_and(|t| t.is_keyword("CREATE")) && tokens.iter().take(5).any(|t| t.is_keyword("TABLE"));
    let is_alter_table =
        tokens.first().is_some_and(|t| t.is_keyword("ALTER")) && tokens.get(1).is_some_and(|t| t.is_keyword("TABLE"));
    if !is_create_table && !is_alter_table {
        return (sql.to_string(), false);
    }

    let mut edits: Vec<(usize, usize)> = Vec::new();
    let mut depth = 0usize;
    let mut idx = 0usize;
    while let Some(tok) = tokens.get(idx) {
        match tok.kind {
            TokenKind::Punct('(') => depth += 1,
            TokenKind::Punct(')') => depth = depth.saturating_sub(1),
            _ => {}
        }
        let target_depth = if is_create_table { 1 } else { 0 };
        if depth == target_depth && tok.is_keyword("COLLATE") {
            let mut end_idx = idx + 1;
            if tokens.get(end_idx).is_some() {
                end_idx += 1;
                while tokens
                    .get(end_idx)
                    .is_some_and(|t| matches!(t.kind, TokenKind::Punct('.')))
                    && tokens.get(end_idx + 1).is_some()
                {
                    end_idx += 2;
                }
                if let Some(last) = tokens.get(end_idx.saturating_sub(1)) {
                    // Only strip when NOT preceded by expression operators or ORDER BY
                    let prev_is_expr = idx > 0
                        && tokens.get(idx - 1).is_some_and(|p| {
                            matches!(
                                &p.kind,
                                TokenKind::StringLit(_)
                                    | TokenKind::EscapedString(_)
                                    | TokenKind::DollarString(_)
                                    | TokenKind::Operator(_)
                            ) || p.is_keyword("BY")
                        });
                    if !prev_is_expr {
                        edits.push((tok.start, last.end));
                        idx = end_idx;
                        continue;
                    }
                }
            }
        }
        idx += 1;
    }

    if edits.is_empty() {
        return (sql.to_string(), false);
    }

    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    for (s, e) in edits {
        if let Some(chunk) = sql.get(cursor..s) {
            out.push_str(chunk);
        }
        cursor = e;
    }
    if let Some(tail) = sql.get(cursor..) {
        out.push_str(tail);
    }
    (out, true)
}

fn rewrite_expression_spans(sql: &str, tokens: &[Token<'_>]) -> Option<String> {
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut idx = 0usize;
    while idx < tokens.len() {
        let Some(tok) = tokens.get(idx) else {
            break;
        };
        if !is_expr_boundary_keyword(tok)
            && !matches!(
                tok.kind,
                TokenKind::Punct('(') | TokenKind::Punct(',') | TokenKind::Punct(';')
            )
        {
            // Check top-level expression if query begins directly after clause keyword
            idx += 1;
            continue;
        }
        let expr_start_idx = idx + 1;
        if expr_start_idx >= tokens.len() {
            break;
        }
        let Some(first_expr_tok) = tokens.get(expr_start_idx) else {
            break;
        };
        if matches!(
            first_expr_tok.kind,
            TokenKind::Punct(')') | TokenKind::Punct(',') | TokenKind::Punct(';')
        ) || is_expr_terminating_keyword(first_expr_tok)
        {
            idx += 1;
            continue;
        }

        // Skip CREATE/ALTER DDL column lists that don't start with an expression
        let mut cursor = expr_start_idx;
        let mut budget = crate::sql::stmt_depth::levels_left();
        if let Ok(parsed) = parse_pratt_expr(sql, tokens, &mut cursor, 0, &mut budget, 0) {
            let rendered = parsed.to_compat_sql();
            let end_byte = tokens
                .get(cursor.saturating_sub(1))
                .map_or(first_expr_tok.end, |t| t.end);
            let original = sql.get(first_expr_tok.start..end_byte).unwrap_or_default();
            if cursor > expr_start_idx && rendered != original && contains_pg_lowered_node(&parsed) {
                edits.push((first_expr_tok.start, end_byte, rendered));
                idx = cursor;
                continue;
            }
        }
        idx += 1;
    }

    if edits.is_empty() {
        return None;
    }

    let mut out = String::with_capacity(sql.len() + 32);
    let mut pos = 0usize;
    for (s, e, rep) in edits {
        if s < pos {
            continue;
        }
        out.push_str(sql.get(pos..s)?);
        out.push_str(&rep);
        pos = e;
    }
    out.push_str(sql.get(pos..)?);
    Some(out)
}

fn contains_pg_lowered_node(expr: &PrattExpr) -> bool {
    match expr {
        PrattExpr::IsJson { .. } => true,
        PrattExpr::Unary { op, expr } => matches!(op.as_str(), "|/" | "||/" | "@") || contains_pg_lowered_node(expr),
        PrattExpr::Binary { left, op, right } => {
            is_custom_pg_lowered_op(op) || contains_pg_lowered_node(left) || contains_pg_lowered_node(right)
        }
        PrattExpr::Group(inner)
        | PrattExpr::PostfixCast { expr: inner, .. }
        | PrattExpr::PostfixSubscript { expr: inner, .. }
        | PrattExpr::PostfixMember { expr: inner, .. }
        | PrattExpr::PostfixCollate { expr: inner, .. }
        | PrattExpr::IsPredicate { expr: inner, .. } => contains_pg_lowered_node(inner),
        PrattExpr::AtTimeZone { expr, zone } => contains_pg_lowered_node(expr) || contains_pg_lowered_node(zone),
        PrattExpr::Raw(_) => false,
    }
}

fn is_expr_boundary_keyword(tok: &Token<'_>) -> bool {
    matches!(tok.kind, TokenKind::Word)
        && matches!(
            tok.raw.to_ascii_uppercase().as_str(),
            "SELECT"
                | "DISTINCT"
                | "WHERE"
                | "AND"
                | "OR"
                | "ON"
                | "HAVING"
                | "WHEN"
                | "THEN"
                | "ELSE"
                | "DEFAULT"
                | "CHECK"
                | "RETURNING"
                | "SET"
                | "BY"
                | "CASE"
                | "NOT"
                | "FILTER"
                | "VALUES"
        )
}

fn is_expr_terminating_keyword(tok: &Token<'_>) -> bool {
    matches!(tok.kind, TokenKind::Word)
        && matches!(
            tok.raw.to_ascii_uppercase().as_str(),
            "FROM"
                | "WHERE"
                | "GROUP"
                | "HAVING"
                | "ORDER"
                | "LIMIT"
                | "OFFSET"
                | "FETCH"
                | "FOR"
                | "UNION"
                | "INTERSECT"
                | "EXCEPT"
                | "AS"
                | "WHEN"
                | "THEN"
                | "ELSE"
                | "END"
                | "INTO"
                | "RETURNING"
                | "WINDOW"
                | "ASC"
                | "DESC"
                | "NULLS"
                | "ON"
                | "USING"
                | "OVER"
                | "FILTER"
                | "WITHIN"
        )
}

/// One more level of the expression that is being read, out of `budget`: the
/// operators of a chain nest one in the other, and reading them back goes down
/// one call for each.
fn spend(budget: &mut usize) -> Result<()> {
    *budget = budget.checked_sub(1).ok_or_else(crate::stack_guard::too_deep)?;
    Ok(())
}

const MAX_PRATT_DEPTH: usize = 256;

fn parse_pratt_expr<'a>(
    sql: &'a str,
    tokens: &[Token<'a>],
    pos: &mut usize,
    min_bp: u8,
    budget: &mut usize,
    depth: usize,
) -> Result<PrattExpr> {
    crate::stack_guard::check()?;
    spend(budget)?;
    if depth > MAX_PRATT_DEPTH {
        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
    }
    let mut lhs = parse_prefix(sql, tokens, pos, budget, depth)?;
    let mut chain_depth = depth;

    while let Some(tok) = tokens.get(*pos) {
        if matches!(
            tok.kind,
            TokenKind::Punct(')') | TokenKind::Punct(']') | TokenKind::Punct(',') | TokenKind::Punct(';')
        ) || is_expr_terminating_keyword(tok)
        {
            break;
        }
        spend(budget)?;

        let mut bump_chain = || -> Result<usize> {
            chain_depth += 1;
            if chain_depth > MAX_PRATT_DEPTH {
                return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
            }
            Ok(chain_depth)
        };

        // Postfix: `::type`, `[idx]`, `.field`, `COLLATE col`
        if matches!(tok.kind, TokenKind::ColonColon) && 98 >= min_bp {
            bump_chain()?;
            *pos += 1;
            let type_sql = consume_type_name_sql(sql, tokens, pos)?;
            lhs = PrattExpr::PostfixCast {
                expr: Box::new(lhs),
                type_sql,
            };
            continue;
        }
        if matches!(tok.kind, TokenKind::Punct('[')) && 98 >= min_bp {
            bump_chain()?;
            *pos += 1;
            let inside = consume_balanced_span(sql, tokens, pos, '[', ']')?;
            lhs = PrattExpr::PostfixSubscript {
                expr: Box::new(lhs),
                inside,
            };
            continue;
        }
        if matches!(tok.kind, TokenKind::Punct('.')) && 99 >= min_bp {
            bump_chain()?;
            *pos += 1;
            if let Some(field_tok) = tokens.get(*pos) {
                let field = field_tok.raw.to_string();
                *pos += 1;
                lhs = PrattExpr::PostfixMember {
                    expr: Box::new(lhs),
                    field,
                };
                continue;
            }
            break;
        }
        if tok.is_keyword("COLLATE") && 96 >= min_bp {
            bump_chain()?;
            *pos += 1;
            let collation = consume_qualified_name(sql, tokens, pos)?;
            lhs = PrattExpr::PostfixCollate {
                expr: Box::new(lhs),
                collation,
            };
            continue;
        }

        // `AT TIME ZONE expr`
        if tok.is_keyword("AT")
            && tokens.get(*pos + 1).is_some_and(|t| t.is_keyword("TIME"))
            && tokens.get(*pos + 2).is_some_and(|t| t.is_keyword("ZONE"))
        {
            let lbp = 95;
            if lbp < min_bp {
                break;
            }
            let next_depth = bump_chain()?;
            *pos += 3;
            let zone = parse_pratt_expr(sql, tokens, pos, 96, budget, next_depth)?;
            lhs = PrattExpr::AtTimeZone {
                expr: Box::new(lhs),
                zone: Box::new(zone),
            };
            continue;
        }

        // `IS [NOT] JSON [VALUE | ARRAY | OBJECT | SCALAR] [WITH | WITHOUT UNIQUE [KEYS]]`
        // and other `IS [NOT] ...` predicates.
        if tok.is_keyword("IS") {
            let lbp = 30;
            if lbp < min_bp {
                break;
            }
            let start_is = tok.start;
            let mut look = *pos + 1;
            let negated = if tokens.get(look).is_some_and(|t| t.is_keyword("NOT")) {
                look += 1;
                true
            } else {
                false
            };
            if tokens.get(look).is_some_and(|t| t.is_keyword("JSON")) {
                bump_chain()?;
                look += 1;
                let mut kind = "VALUE".to_string();
                if let Some(kind_tok) = tokens.get(look) {
                    if kind_tok.is_keyword("VALUE")
                        || kind_tok.is_keyword("ARRAY")
                        || kind_tok.is_keyword("OBJECT")
                        || kind_tok.is_keyword("SCALAR")
                    {
                        kind = kind_tok.raw.to_ascii_uppercase();
                        look += 1;
                    }
                }
                // Optional STRICT / LAX modifier accepted by SQL:2023 dialects
                if tokens
                    .get(look)
                    .is_some_and(|t| t.is_keyword("STRICT") || t.is_keyword("LAX"))
                {
                    look += 1;
                }
                let mut unique_keys = false;
                if tokens
                    .get(look)
                    .is_some_and(|t| t.is_keyword("WITH") || t.is_keyword("WITHOUT"))
                {
                    let is_with = tokens.get(look).is_some_and(|t| t.is_keyword("WITH"));
                    look += 1;
                    if tokens.get(look).is_some_and(|t| t.is_keyword("UNIQUE")) {
                        if is_with {
                            unique_keys = true;
                        }
                        look += 1;
                    }
                    if tokens.get(look).is_some_and(|t| t.is_keyword("KEYS")) {
                        look += 1;
                    }
                }
                *pos = look;
                lhs = PrattExpr::IsJson {
                    expr: Box::new(lhs),
                    negated,
                    kind,
                    unique_keys,
                };
                continue;
            }
            // Regular `IS [NOT] NULL / TRUE / FALSE / UNKNOWN / DISTINCT FROM expr`
            if tokens.get(look).is_some_and(|t| {
                t.is_keyword("NULL") || t.is_keyword("TRUE") || t.is_keyword("FALSE") || t.is_keyword("UNKNOWN")
            }) {
                bump_chain()?;
                let end_pos = tokens.get(look).map_or(start_is, |t| t.end);
                *pos = look + 1;
                let tail_sql = sql.get(start_is..end_pos).unwrap_or("IS NULL").to_string();
                lhs = PrattExpr::IsPredicate {
                    expr: Box::new(lhs),
                    tail_sql,
                };
                continue;
            }
            break;
        }

        // Standard and custom PG binary operators
        if let Some((op, lbp, rbp, consume_count)) = infix_binding_power(tokens, *pos) {
            if lbp < min_bp {
                break;
            }
            let next_depth = bump_chain()?;
            *pos += consume_count;
            let rhs = parse_pratt_expr(sql, tokens, pos, rbp, budget, next_depth)?;
            lhs = PrattExpr::Binary {
                left: Box::new(lhs),
                op,
                right: Box::new(rhs),
            };
            continue;
        }

        break;
    }

    Ok(lhs)
}

fn parse_prefix<'a>(
    sql: &'a str,
    tokens: &[Token<'a>],
    pos: &mut usize,
    budget: &mut usize,
    depth: usize,
) -> Result<PrattExpr> {
    if depth > MAX_PRATT_DEPTH {
        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
    }
    let tok = tokens
        .get(*pos)
        .ok_or_else(|| Error::sql_parse("unexpected end of SQL expression"))?;

    // Prefix unary operators
    if tok.is_keyword("NOT") {
        *pos += 1;
        let rhs = parse_pratt_expr(sql, tokens, pos, 25, budget, depth + 1)?;
        return Ok(PrattExpr::Unary {
            op: "NOT".to_string(),
            expr: Box::new(rhs),
        });
    }
    if let TokenKind::Operator(op) = &tok.kind {
        let prefix_bp = match op.as_str() {
            "+" | "-" => Some(92),
            "|/" | "||/" | "@" | "~" => Some(85),
            _ => None,
        };
        if let Some(bp) = prefix_bp {
            let op_owned = op.clone();
            *pos += 1;
            let rhs = parse_pratt_expr(sql, tokens, pos, bp, budget, depth + 1)?;
            return Ok(PrattExpr::Unary {
                op: op_owned,
                expr: Box::new(rhs),
            });
        }
    }

    // Parenthesized expression or subquery `( ... )`
    if matches!(tok.kind, TokenKind::Punct('(')) {
        let start = tok.start;
        *pos += 1;
        // Subqueries or tuple constructors keep raw span when not single expression
        if tokens
            .get(*pos)
            .is_some_and(|t| t.is_keyword("SELECT") || t.is_keyword("WITH") || t.is_keyword("VALUES"))
        {
            let _ = consume_balanced_span(sql, tokens, pos, '(', ')')?;
            let end = tokens.get(pos.saturating_sub(1)).map_or(start + 1, |t| t.end);
            let slice = sql.get(start..end).unwrap_or("()");
            if let Ok(sub_tokens) = tokenize(slice) {
                if has_special_pg_expr_tokens(&sub_tokens) {
                    if let Some(rewritten) = rewrite_expression_spans(slice, &sub_tokens) {
                        return Ok(PrattExpr::Raw(rewritten));
                    }
                }
            }
            return Ok(PrattExpr::Raw(slice.to_string()));
        }
        let inner = parse_pratt_expr(sql, tokens, pos, 0, budget, depth + 1)?;
        if tokens
            .get(*pos)
            .is_some_and(|t| matches!(t.kind, TokenKind::Punct(')')))
        {
            *pos += 1;
            return Ok(PrattExpr::Group(Box::new(inner)));
        }
        // Fallback tuple `(a, b)` -> consume through matching `)`
        let _ = consume_balanced_span(sql, tokens, pos, '(', ')')?;
        let end = tokens.get(pos.saturating_sub(1)).map_or(start + 1, |t| t.end);
        return Ok(PrattExpr::Raw(sql.get(start..end).unwrap_or("()").to_string()));
    }

    // Typed literal prefix `type 'string'` or `ARRAY[...]` or `CASE ... END` or `fn(...)`
    let atom_start = tok.start;
    if tok.is_keyword("ARRAY")
        && tokens
            .get(*pos + 1)
            .is_some_and(|t| matches!(t.kind, TokenKind::Punct('[')))
    {
        *pos += 2;
        let inside = consume_balanced_span(sql, tokens, pos, '[', ']')?;
        return Ok(PrattExpr::Raw(format!("ARRAY[{inside}]")));
    }
    if tok.is_keyword("CASE") {
        consume_case_expr(tokens, pos)?;
        let end = tokens.get(pos.saturating_sub(1)).map_or(atom_start + 4, |t| t.end);
        return Ok(PrattExpr::Raw(sql.get(atom_start..end).unwrap_or("NULL").to_string()));
    }

    // Function call or qualified identifier/atom
    *pos += 1;
    // Handle `schema.func(...)` or `func(...)`
    while tokens
        .get(*pos)
        .is_some_and(|t| matches!(t.kind, TokenKind::Punct('.')))
        && tokens
            .get(*pos + 1)
            .is_some_and(|t| matches!(t.kind, TokenKind::Word | TokenKind::QuotedIdent(_)))
    {
        *pos += 2;
    }
    if tokens
        .get(*pos)
        .is_some_and(|t| matches!(t.kind, TokenKind::Punct('(')))
    {
        *pos += 1;
        let inside = consume_balanced_span(sql, tokens, pos, '(', ')')?;
        // Rewrite nested expressions inside function call args if needed
        let fn_name = sql
            .get(atom_start..tokens.get(*pos - 1).map_or(atom_start, |t| t.start))
            .unwrap_or_default();
        let rewritten_inside = rewrite_arg_list(&inside);
        let head = tokens.get(atom_start).map_or("", |_| fn_name);
        let _ = head;
        let prefix = sql
            .get(atom_start..find_open_paren_before(sql, tokens, *pos))
            .unwrap_or_default()
            .trim_end();
        let mut raw = format!("{prefix}({rewritten_inside})");
        // Optional `FILTER (WHERE ...)` / `OVER (...)`
        if tokens.get(*pos).is_some_and(|t| t.is_keyword("FILTER"))
            && tokens
                .get(*pos + 1)
                .is_some_and(|t| matches!(t.kind, TokenKind::Punct('(')))
        {
            *pos += 2;
            let f_inside = consume_balanced_span(sql, tokens, pos, '(', ')')?;
            raw.push_str(&format!(" FILTER ({f_inside})"));
        }
        if tokens.get(*pos).is_some_and(|t| t.is_keyword("OVER")) {
            *pos += 1;
            if tokens
                .get(*pos)
                .is_some_and(|t| matches!(t.kind, TokenKind::Punct('(')))
            {
                *pos += 1;
                let w_inside = consume_balanced_span(sql, tokens, pos, '(', ')')?;
                raw.push_str(&format!(" OVER ({w_inside})"));
            } else if let Some(w_name) = tokens.get(*pos) {
                raw.push_str(&format!(" OVER {}", w_name.raw));
                *pos += 1;
            }
        }
        return Ok(PrattExpr::Raw(raw));
    }

    let end = tokens.get(pos.saturating_sub(1)).map_or(tok.end, |t| t.end);
    Ok(PrattExpr::Raw(sql.get(atom_start..end).unwrap_or(tok.raw).to_string()))
}

fn rewrite_arg_list(inside: &str) -> String {
    if !sql_needs_pg_expr_rewrite(inside) {
        return inside.to_string();
    }
    let wrapped = format!("SELECT {inside}");
    if let Some(rewritten) = rewrite_pg_syntax_for_compat(&wrapped) {
        if let Some(stripped) = rewritten.strip_prefix("SELECT ") {
            return stripped.to_string();
        }
    }
    inside.to_string()
}

fn find_open_paren_before(sql: &str, tokens: &[Token<'_>], after_close_idx: usize) -> usize {
    let mut depth = 0isize;
    let mut i = after_close_idx;
    while i > 0 {
        i -= 1;
        if let Some(t) = tokens.get(i) {
            match t.kind {
                TokenKind::Punct(')') => depth += 1,
                TokenKind::Punct('(') => {
                    depth -= 1;
                    if depth == 0 {
                        return t.start;
                    }
                }
                _ => {}
            }
        }
    }
    sql.len()
}

fn infix_binding_power(tokens: &[Token<'_>], pos: usize) -> Option<(String, u8, u8, usize)> {
    let tok = tokens.get(pos)?;
    if tok.is_keyword("OR") {
        return Some(("OR".to_string(), 10, 11, 1));
    }
    if tok.is_keyword("AND") {
        return Some(("AND".to_string(), 20, 21, 1));
    }
    if let TokenKind::Operator(op) = &tok.kind {
        let (lbp, rbp) = match op.as_str() {
            "<" | "<=" | ">" | ">=" | "=" | "<>" | "!=" => (50, 51),
            "+" | "-" => (70, 71),
            "*" | "/" | "%" => (80, 81),
            "^" => (91, 90), // right-associative
            _ => (60, 61),
        };
        return Some((op.clone(), lbp, rbp, 1));
    }
    None
}

fn consume_type_name_sql<'a>(sql: &'a str, tokens: &[Token<'a>], pos: &mut usize) -> Result<String> {
    let start = tokens
        .get(*pos)
        .ok_or_else(|| Error::sql_parse("expected type name after ::"))?
        .start;
    // Handle `schema.type` or multi-word PG types (`double precision`, `character varying`, `timestamp with time zone`)
    if tokens.get(*pos).is_none() {
        return Err(Error::sql_parse("expected type name"));
    }
    *pos += 1;
    while let Some(t) = tokens.get(*pos) {
        if matches!(t.kind, TokenKind::Punct('.')) && tokens.get(*pos + 1).is_some() {
            *pos += 2;
        } else if t.is_keyword("PRECISION")
            || t.is_keyword("VARYING")
            || t.is_keyword("WITH")
            || t.is_keyword("WITHOUT")
            || t.is_keyword("TIME")
            || t.is_keyword("ZONE")
        {
            *pos += 1;
        } else {
            break;
        }
    }
    if tokens
        .get(*pos)
        .is_some_and(|t| matches!(t.kind, TokenKind::Punct('(')))
    {
        *pos += 1;
        let _ = consume_balanced_span(sql, tokens, pos, '(', ')')?;
    }
    while tokens
        .get(*pos)
        .is_some_and(|t| matches!(t.kind, TokenKind::Punct('[')))
    {
        *pos += 1;
        let _ = consume_balanced_span(sql, tokens, pos, '[', ']')?;
    }
    let end = tokens.get(pos.saturating_sub(1)).map_or(start, |t| t.end);
    Ok(sql.get(start..end).unwrap_or_default().to_string())
}

fn consume_qualified_name<'a>(sql: &'a str, tokens: &[Token<'a>], pos: &mut usize) -> Result<String> {
    let start = tokens
        .get(*pos)
        .ok_or_else(|| Error::sql_parse("expected identifier"))?
        .start;
    *pos += 1;
    while tokens
        .get(*pos)
        .is_some_and(|t| matches!(t.kind, TokenKind::Punct('.')))
        && tokens.get(*pos + 1).is_some()
    {
        *pos += 2;
    }
    let end = tokens.get(pos.saturating_sub(1)).map_or(start, |t| t.end);
    Ok(sql.get(start..end).unwrap_or_default().to_string())
}

fn consume_balanced_span<'a>(
    sql: &'a str,
    tokens: &[Token<'a>],
    pos: &mut usize,
    open: char,
    close: char,
) -> Result<String> {
    let start_byte = tokens.get(*pos).map_or(sql.len(), |t| t.start);
    let mut depth = 1usize;
    while let Some(tok) = tokens.get(*pos) {
        if matches!(tok.kind, TokenKind::Punct(c) if c == open) {
            depth += 1;
        } else if matches!(tok.kind, TokenKind::Punct(c) if c == close) {
            depth -= 1;
            if depth == 0 {
                let end_byte = tok.start;
                *pos += 1;
                return Ok(sql.get(start_byte..end_byte).unwrap_or_default().to_string());
            }
        }
        *pos += 1;
    }
    Err(Error::sql_parse(format!("unclosed '{open}' delimiter")))
}

fn consume_case_expr(tokens: &[Token<'_>], pos: &mut usize) -> Result<()> {
    let mut depth = 0usize;
    while let Some(tok) = tokens.get(*pos) {
        if tok.is_keyword("CASE") {
            depth += 1;
        } else if tok.is_keyword("END") {
            depth = depth.saturating_sub(1);
            *pos += 1;
            if depth == 0 {
                return Ok(());
            }
            continue;
        }
        *pos += 1;
    }
    Err(Error::sql_parse("unterminated CASE expression"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_is_json_variants_and_custom_pg_operators() {
        let out = rewrite_pg_syntax_for_compat(
            "SELECT '{\"a\":1}' IS JSON OBJECT WITH UNIQUE KEYS, 'hello' ^@ 'he', |/ 9, '{\"a\":1}'::jsonb #- '{a}'",
        )
        .unwrap();
        assert!(out.contains("__pg_is_json("), "{out}");
        assert!(out.contains("'OBJECT', TRUE"), "{out}");
        assert!(out.contains("__pg_op('^@', 'hello', 'he')"), "{out}");
        assert!(out.contains("sqrt(9)"), "{out}");
        assert!(out.contains("__pg_op('#-',"), "{out}");
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn deep_postfix_member_chain_rejects_above_max_pratt_depth() {
        let chain = format!("(a){}", ".b".repeat(400));
        let tokens = tokenize(&chain).expect("tokenize");
        let mut pos = 0;
        let mut budget = crate::sql::stmt_depth::levels_left();
        let err = parse_pratt_expr(&chain, &tokens, &mut pos, 0, &mut budget, 0)
            .expect_err("deep .field chain must reject");
        assert_eq!(err.raised_sqlstate(), Some("54001"));
    }
}
