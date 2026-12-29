//! Statements with very long operator chains.
//!
//! The SQL parser limits how deep a statement nests, but it reads `a OR b OR c`,
//! `a || b || c` or `q1 UNION ALL q2 UNION ALL q3` in a loop and returns a tree
//! with one level per operator. Everything that reads the tree afterwards goes
//! down one call per level, and generated statements have thousands of them.
//!
//! [`parse_sql`] is the one way to the parser for text that a client wrote. It
//! looks at the tokens first:
//!
//! - `AND`, `OR`, `UNION` and `INTERSECT` are associative. More than
//!   [`LONG_CHAIN`] of them in a row become a balanced tree, which evaluates the
//!   same operands in the same order and is a few levels deep. The last operand
//!   of a set operation stays the right side of the whole: `WITH RECURSIVE` takes
//!   that side as the term to repeat.
//! - Any other chain keeps its shape. One that is deeper than the stack of the
//!   running thread allows is refused before a tree is built, with the parser's
//!   `RecursionLimitExceeded` (SQLSTATE 54001).

use sqlparser::ast::{BinaryOperator, Expr, Query, SetExpr, SetOperator, SetQuantifier, Statement, Value};
use sqlparser::ast::{VisitMut, VisitorMut};
use sqlparser::dialect::Dialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};
use std::ops::ControlFlow;

/// A chain of up to this many associative operators keeps the tree the parser
/// builds, and with it the plans that are recognised by their shape.
pub const LONG_CHAIN: usize = 64;

/// Statements with fewer tokens cannot hold a chain that matters.
const SHORT_STATEMENT: usize = 256;

/// The parser itself stops at 50 nested expressions. The few forms it does not
/// count (`JSON_TABLE` columns) are stopped here.
const MAX_BRACKETS: usize = 200;

/// Stack that functions without a check of their own need for one level of an
/// expression, and for one link of a chain that is balanced right after parsing
/// (only the parser's own tree and its release see that one).
const LEVEL_STACK: usize = if cfg!(debug_assertions) { 8 * 1024 } else { 2 * 1024 };
const LINK_STACK: usize = if cfg!(debug_assertions) { 1024 } else { 512 };

/// The type parser goes down several calls for each `ARRAY<`.
const ARRAY_TYPE_LEVELS: usize = 32;

/// [`Parser::parse_sql`] for statements of any length.
pub fn parse_sql(dialect: &dyn Dialect, sql: &str) -> Result<Vec<Statement>, ParserError> {
    let tokens = Tokenizer::new(dialect, sql).tokenize_with_location()?;
    let long = check(&tokens)?;
    let mut statements = Parser::new(dialect)
        .with_tokens_with_locations(tokens)
        .parse_statements()?;
    if long {
        let mut balance = Balance {
            deepest: levels_left().max(crate::sql::ast_safety::MAX_UNBALANCED_SET_OP_DEPTH + 1024),
            saved_bodies: Vec::new(),
        };
        for statement in &mut statements {
            if statement.visit(&mut balance).is_break() {
                for stmt in statements {
                    crate::sql::ast_safety::drop_statement_iterative(stmt);
                }
                return Err(ParserError::RecursionLimitExceeded);
            }
        }
    }
    Ok(statements)
}

/// How many levels a tree may have that this thread builds and reads.
pub fn levels_left() -> usize {
    crate::stack_guard::remaining_or_assumed() / LEVEL_STACK
}

/// A parser over `sql` for callers that read a part of a statement themselves.
pub fn parser<'a>(dialect: &'a dyn Dialect, sql: &str) -> Result<Parser<'a>, ParserError> {
    let tokens = Tokenizer::new(dialect, sql).tokenize_with_location()?;
    check(&tokens)?;
    Ok(Parser::new(dialect).with_tokens_with_locations(tokens))
}

/// Refuse tokens whose tree would be too deep for this thread. `true` when they
/// have a chain to balance.
fn check(tokens: &[TokenWithSpan]) -> Result<bool, ParserError> {
    if tokens.len() < SHORT_STATEMENT {
        return Ok(false);
    }
    let links_left = crate::stack_guard::remaining_or_assumed() / LINK_STACK;
    // Wave P8 (`ast_safety`) handles SetOperation spines iteratively up to
    // MAX_UNBALANCED_SET_OP_DEPTH (4096); keep headroom above 4096 so `parse_one`
    // succeeds on 4098-way chains and `validate_set_op_depth` enforces the exact cap.
    let sets_left = links_left.max(crate::sql::ast_safety::MAX_UNBALANCED_SET_OP_DEPTH + 1024);
    match measure(tokens) {
        Some(found) if found.levels <= levels_left() && found.links <= links_left && found.sets <= sets_left => {
            Ok(found.links > LONG_CHAIN || found.sets > LONG_CHAIN)
        }
        _ => Err(ParserError::RecursionLimitExceeded),
    }
}

/// Join `items` pairwise, neighbours first, so that the result is
/// `log2(items)` levels deep and reads them in their order. `None` for no items.
pub fn balanced<T>(mut items: Vec<T>, mut join: impl FnMut(T, T) -> T) -> Option<T> {
    while items.len() > 1 {
        let mut halved = Vec::with_capacity(items.len().div_ceil(2));
        let mut rest = items.into_iter();
        while let Some(left) = rest.next() {
            halved.push(match rest.next() {
                Some(right) => join(left, right),
                None => left,
            });
        }
        items = halved;
    }
    items.pop()
}

/// [`balanced`] for all `items` but the last, which stays the right side of the
/// whole as in the parser's `((a, b), c)`.
fn balanced_before_last<T>(mut items: Vec<T>, mut join: impl FnMut(T, T) -> T) -> Option<T> {
    let last = items.pop()?;
    Some(match balanced(items, &mut join) {
        Some(before) => join(before, last),
        None => last,
    })
}

/// Join `items` from the left as the parser would (`((a, b), c)`), or
/// [`balanced_before_last`] when there are more than [`LONG_CHAIN`].
pub fn join_chain<T>(items: Vec<T>, join: impl FnMut(T, T) -> T) -> Option<T> {
    if items.len() > LONG_CHAIN {
        return balanced_before_last(items, join);
    }
    items.into_iter().reduce(join)
}

// ---- measuring ------------------------------------------------------------

/// How deep the tree of some tokens gets.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Depth {
    /// Levels on the longest way down, chains that will be balanced not counted.
    levels: usize,
    /// The longest chain of `AND`/`OR`.
    links: usize,
    /// The longest chain of set operations (`UNION`, `INTERSECT`, `EXCEPT`).
    sets: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Opened {
    Bracket,
    /// The brackets of `OPERATOR(pg_catalog.+)`: an operand follows them.
    OperatorName,
    /// `CASE`, up to its `END`.
    Case,
}

/// One bracket level (or `CASE`) that is being read.
#[derive(Debug)]
struct Level {
    opened: Opened,
    /// Operators since the operands started that bind tighter than `AND`: each
    /// can be one level above the ones before it.
    run: usize,
    /// The deepest bracket among those operands.
    inner: usize,
    /// `AND` and `OR` in the current expression.
    links: usize,
    /// `UNION`, `INTERSECT` and `EXCEPT` on this level.
    sets: usize,
    /// `BETWEEN`s whose `AND` is still to come.
    betweens: usize,
    /// The deepest run and the longest chain of `AND`/`OR` that have ended.
    deepest: usize,
    longest: usize,
    /// The longest chain in the brackets of this level.
    inner_links: usize,
    /// The longest set-operation chain in the brackets of this level.
    inner_sets: usize,
}

impl Level {
    const fn new(opened: Opened) -> Self {
        Self {
            opened,
            run: 0,
            inner: 0,
            links: 0,
            sets: 0,
            betweens: 0,
            deepest: 0,
            longest: 0,
            inner_links: 0,
            inner_sets: 0,
        }
    }

    /// The operands of an `AND` or `OR` end.
    fn end_run(&mut self) {
        self.deepest = self.deepest.max(self.run + self.inner);
        self.run = 0;
        self.inner = 0;
    }

    /// An expression ends: a comma, or a word that starts another clause.
    fn end_expression(&mut self) {
        self.end_run();
        self.longest = self.longest.max(self.links);
        self.links = 0;
        self.betweens = 0;
    }

    fn finish(&mut self) -> Depth {
        self.end_expression();
        Depth {
            levels: self.deepest + self.longest.min(LONG_CHAIN) + self.sets.min(LONG_CHAIN) + 1,
            links: self.longest.max(self.inner_links),
            sets: self.sets.max(self.inner_sets),
        }
    }

    /// The bracket `closed` was read inside this level.
    fn take(&mut self, closed: Depth) {
        self.inner = self.inner.max(closed.levels);
        self.inner_links = self.inner_links.max(closed.links);
        self.inner_sets = self.inner_sets.max(closed.sets);
    }
}

/// The start of a form whose next word matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum After {
    Other,
    At,
    AtTime,
    Similar,
    Operator,
    Array,
}

/// An upper bound of the depth of the tree of `tokens`; `None` when brackets
/// nest deeper than [`MAX_BRACKETS`].
///
/// A word where an operand is due is a name whatever it spells (`1 + and + and`
/// is a sum), so only words in the place of an operator end a run.
fn measure(tokens: &[TokenWithSpan]) -> Option<Depth> {
    let mut found = Depth::default();
    let mut outer: Vec<Level> = Vec::new();
    let mut level = Level::new(Opened::Bracket);
    let mut brackets = 0usize;
    let mut operand_due = false;
    let mut after = After::Other;

    for token in tokens {
        if matches!(token.token, Token::Whitespace(_) | Token::EOF) {
            continue;
        }
        let previous = std::mem::replace(&mut after, After::Other);
        match &token.token {
            Token::Comma => {
                level.end_expression();
                operand_due = false;
            }
            Token::SemiColon => {
                found = deeper(found, close_all(&mut outer, &mut level));
                level = Level::new(Opened::Bracket);
                brackets = 0;
                operand_due = false;
            }
            Token::LParen | Token::LBracket | Token::LBrace => {
                if token.token == Token::LBracket {
                    level.run += 1;
                }
                brackets += 1;
                if brackets > MAX_BRACKETS {
                    return None;
                }
                let opened = if previous == After::Operator {
                    Opened::OperatorName
                } else {
                    Opened::Bracket
                };
                outer.push(std::mem::replace(&mut level, Level::new(opened)));
                operand_due = false;
            }
            Token::RParen | Token::RBracket | Token::RBrace => {
                while level.opened == Opened::Case && close(&mut outer, &mut level) {}
                operand_due = level.opened == Opened::OperatorName;
                if close(&mut outer, &mut level) {
                    brackets = brackets.saturating_sub(1);
                }
            }
            Token::Number(..)
            | Token::SingleQuotedString(_)
            | Token::DollarQuotedString(_)
            | Token::NationalStringLiteral(_)
            | Token::EscapedStringLiteral(_)
            | Token::UnicodeStringLiteral(_)
            | Token::HexStringLiteral(_)
            | Token::SingleQuotedByteStringLiteral(_)
            | Token::Placeholder(_) => operand_due = false,
            Token::Period => operand_due = true,
            Token::Word(word) if operand_due => {
                // `+ NOT x`, `LIKE ANY x`, `+ INTERVAL x`: the operand is yet to come.
                operand_due = matches!(
                    word.keyword,
                    Keyword::NOT | Keyword::ANY | Keyword::ALL | Keyword::SOME | Keyword::INTERVAL | Keyword::PRIOR
                );
                match word.keyword {
                    Keyword::CASE => outer.push(std::mem::replace(&mut level, Level::new(Opened::Case))),
                    Keyword::TIME if previous == After::At => after = After::AtTime,
                    Keyword::ARRAY => after = After::Array,
                    _ => {}
                }
            }
            Token::Word(word) => match word.keyword {
                Keyword::AND if level.betweens > 0 => {
                    level.betweens -= 1;
                    operand_due = true;
                }
                Keyword::AND | Keyword::OR => {
                    level.end_run();
                    level.links += 1;
                    operand_due = true;
                }
                Keyword::BETWEEN => {
                    level.run += 1;
                    level.betweens += 1;
                    operand_due = true;
                }
                Keyword::IS
                | Keyword::IN
                | Keyword::LIKE
                | Keyword::ILIKE
                | Keyword::RLIKE
                | Keyword::REGEXP
                | Keyword::XOR
                | Keyword::DIV
                | Keyword::COLLATE
                | Keyword::OVERLAPS
                | Keyword::MEMBER => {
                    level.run += 1;
                    operand_due = true;
                }
                Keyword::AT => {
                    level.run += 1;
                    operand_due = true;
                    after = After::At;
                }
                Keyword::ZONE if previous == After::AtTime => operand_due = true,
                Keyword::SIMILAR => {
                    level.run += 1;
                    after = After::Similar;
                }
                Keyword::TO if previous == After::Similar => operand_due = true,
                Keyword::OPERATOR => {
                    level.run += 1;
                    after = After::Operator;
                }
                Keyword::ARRAY => after = After::Array,
                Keyword::CASE => outer.push(std::mem::replace(&mut level, Level::new(Opened::Case))),
                Keyword::END if level.opened == Opened::Case => {
                    close(&mut outer, &mut level);
                }
                Keyword::WHEN | Keyword::THEN | Keyword::ELSE if level.opened == Opened::Case => {
                    level.end_expression();
                }
                Keyword::SELECT | Keyword::WHERE | Keyword::HAVING | Keyword::JOIN | Keyword::ON => {
                    level.end_expression();
                }
                Keyword::UNION | Keyword::INTERSECT | Keyword::EXCEPT => {
                    level.end_expression();
                    level.sets += 1;
                }
                _ => {}
            },
            Token::Lt if previous == After::Array => {
                level.run += ARRAY_TYPE_LEVELS;
                operand_due = true;
            }
            // Every other token is an operator, or stands between two operands.
            _ => {
                level.run += 1;
                operand_due = true;
            }
        }
    }
    Some(deeper(found, close_all(&mut outer, &mut level)))
}

fn deeper(one: Depth, other: Depth) -> Depth {
    Depth {
        levels: one.levels.max(other.levels),
        links: one.links.max(other.links),
        sets: one.sets.max(other.sets),
    }
}

/// Go back to the level around `level`; `false` when there is none.
fn close(outer: &mut Vec<Level>, level: &mut Level) -> bool {
    let Some(mut around) = outer.pop() else {
        return false;
    };
    around.take(level.finish());
    *level = around;
    true
}

/// A statement ends, with whatever is still open in it.
fn close_all(outer: &mut Vec<Level>, level: &mut Level) -> Depth {
    while close(outer, level) {}
    level.finish()
}

// ---- balancing ------------------------------------------------------------

fn set_op_spine_depth(mut body: &SetExpr) -> usize {
    let mut depth = 0usize;
    while let SetExpr::SetOperation { left, .. } = body {
        depth += 1;
        body = left;
    }
    depth
}

/// Balances every chain of a statement from the top down, so that the walk
/// itself never goes down an unbalanced one.
struct Balance {
    /// Set operations that may stay in one chain.
    deepest: usize,
    /// Saved deep set-operation spines while `VisitorMut` skips over `empty_body()`.
    saved_bodies: Vec<Option<SetExpr>>,
}

impl VisitorMut for Balance {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        let left_over = balance_set_operations(&mut query.body);
        if left_over > self.deepest {
            return ControlFlow::Break(());
        }
        if set_op_spine_depth(&query.body) > LONG_CHAIN {
            let mut spine = std::mem::replace(&mut *query.body, empty_body());
            let mut steps: Vec<(SetOperator, SetQuantifier, SetExpr)> = Vec::new();
            let mut first = loop {
                match spine {
                    SetExpr::SetOperation {
                        op,
                        set_quantifier,
                        left,
                        right,
                    } => {
                        steps.push((op, set_quantifier, *right));
                        spine = *left;
                    }
                    other => break other,
                }
            };
            let mut broken = first.visit(self).is_break();
            if !broken {
                for (_, _, right) in steps.iter_mut().rev() {
                    if right.visit(self).is_break() {
                        broken = true;
                        break;
                    }
                }
            }
            let mut rebuilt = first;
            for (op, set_quantifier, right) in steps.into_iter().rev() {
                rebuilt = SetExpr::SetOperation {
                    op,
                    set_quantifier,
                    left: Box::new(rebuilt),
                    right: Box::new(right),
                };
            }
            if broken {
                *query.body = rebuilt;
                return ControlFlow::Break(());
            }
            self.saved_bodies.push(Some(rebuilt));
        } else {
            self.saved_bodies.push(None);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        if let Some(Some(rebuilt)) = self.saved_bodies.pop() {
            *query.body = rebuilt;
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        balance_conditions(expr);
        ControlFlow::Continue(())
    }
}

/// `((a OR b) OR c) OR d` as `(a OR b) OR (c OR d)`, when it is long.
fn balance_conditions(expr: &mut Expr) {
    let joined_by = match &*expr {
        Expr::BinaryOp {
            op: BinaryOperator::And,
            ..
        } => BinaryOperator::And,
        Expr::BinaryOp {
            op: BinaryOperator::Or, ..
        } => BinaryOperator::Or,
        _ => return,
    };
    let mut links = 0usize;
    let mut below = &*expr;
    while let Expr::BinaryOp { left, op, .. } = below {
        if *op != joined_by {
            break;
        }
        links += 1;
        below = &**left;
    }
    if links <= LONG_CHAIN {
        return;
    }
    let mut operands = Vec::with_capacity(links + 1);
    let mut rest = std::mem::replace(expr, Expr::Value(Value::Null));
    loop {
        match rest {
            Expr::BinaryOp { left, op, right } if op == joined_by => {
                operands.push(*right);
                rest = *left;
            }
            first => {
                operands.push(first);
                break;
            }
        }
    }
    operands.reverse();
    let whole = balanced(operands, |left, right| Expr::BinaryOp {
        left: Box::new(left),
        op: joined_by.clone(),
        right: Box::new(right),
    });
    if let Some(whole) = whole {
        *expr = whole;
    }
}

/// Balance the runs of one associative operation in a chain of set operations.
/// Answers how many levels are left one below the other.
///
/// The last operand of the chain stays the right side of the body. In `WITH
/// RECURSIVE` it is the recursive term, and all that is left of it runs once.
fn balance_set_operations(body: &mut SetExpr) -> usize {
    let mut links = 0usize;
    let mut below = &*body;
    while let SetExpr::SetOperation { left, .. } = below {
        links += 1;
        below = &**left;
    }
    if links == 0 {
        return 0;
    }
    if links <= LONG_CHAIN {
        // INTERSECT binds tighter, so a chain of them can be the right side.
        let mut deepest = 0usize;
        let mut below = body;
        while let SetExpr::SetOperation { left, right, .. } = below {
            deepest = deepest.max(balance_set_operations(right));
            below = &mut **left;
        }
        return links + deepest;
    }

    let mut operands: Vec<(SetOperator, SetQuantifier, SetExpr)> = Vec::with_capacity(links);
    let mut rest = std::mem::replace(body, empty_body());
    let first = loop {
        match rest {
            SetExpr::SetOperation {
                op,
                set_quantifier,
                left,
                right,
            } => {
                operands.push((op, set_quantifier, *right));
                rest = *left;
            }
            first => break first,
        }
    };
    let mut whole = first;
    let mut left_over = 0usize;
    let mut deepest = 0usize;
    let mut operands = operands.into_iter().rev().peekable();
    while let Some((op, set_quantifier, mut right)) = operands.next() {
        deepest = deepest.max(balance_set_operations(&mut right));
        let mut run = vec![whole, right];
        if op != SetOperator::Except {
            while let Some((_, _, mut next)) = operands.next_if(|next| next.0 == op && next.1 == set_quantifier) {
                deepest = deepest.max(balance_set_operations(&mut next));
                run.push(next);
            }
        }
        // The balanced part and the last operand beside it.
        left_over += 1 + (run.len() - 1).next_power_of_two().trailing_zeros() as usize;
        let joined = balanced_before_last(run, |left, right| SetExpr::SetOperation {
            op,
            set_quantifier,
            left: Box::new(left),
            right: Box::new(right),
        });
        whole = joined.unwrap_or_else(empty_body);
    }
    *body = whole;
    left_over + deepest
}

/// Stands in for a query body while its parts are moved.
fn empty_body() -> SetExpr {
    SetExpr::Values(sqlparser::ast::Values {
        explicit_row: false,
        rows: Vec::new(),
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::stack_guard::STATEMENT_THREAD_STACK;
    use sqlparser::dialect::PostgreSqlDialect;

    fn on_a_stack_of<T: Send + 'static>(size: usize, work: impl FnOnce() -> T + Send + 'static) -> T {
        let thread = std::thread::Builder::new().stack_size(size).spawn(work).unwrap();
        thread.join().unwrap()
    }

    fn depth_of(sql: &str) -> Depth {
        let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
            .tokenize_with_location()
            .unwrap();
        measure(&tokens).unwrap()
    }

    /// Counts how many expressions are open at once.
    #[derive(Default)]
    struct Deepest {
        open: usize,
        most: usize,
    }

    impl VisitorMut for Deepest {
        type Break = ();

        fn pre_visit_expr(&mut self, _expr: &mut Expr) -> ControlFlow<()> {
            self.open += 1;
            self.most = self.most.max(self.open);
            ControlFlow::Continue(())
        }

        fn post_visit_expr(&mut self, _expr: &mut Expr) -> ControlFlow<()> {
            self.open -= 1;
            ControlFlow::Continue(())
        }
    }

    fn where_clause(statements: Vec<Statement>) -> Expr {
        let Some(Statement::Query(query)) = statements.into_iter().next() else {
            panic!("not a query");
        };
        let SetExpr::Select(select) = *query.body else {
            panic!("not a plain SELECT");
        };
        select.selection.unwrap()
    }

    /// The operands of a tree of `OR` in reading order, and its levels.
    fn read_or(expr: &Expr, operands: &mut Vec<String>) -> usize {
        match expr {
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Or,
                right,
            } => {
                let left = read_or(left, operands);
                1 + left.max(read_or(right, operands))
            }
            operand => {
                operands.push(operand.to_string());
                0
            }
        }
    }

    #[test]
    fn thousands_of_or_become_a_few_levels_in_the_same_order() {
        let (levels, operands) = on_a_stack_of(STATEMENT_THREAD_STACK, || {
            let conditions: Vec<String> = (0..10_000).map(|n| format!("a = {n}")).collect();
            let sql = format!("SELECT * FROM t WHERE {}", conditions.join(" OR "));
            let tree = where_clause(parse_sql(&PostgreSqlDialect {}, &sql).unwrap());
            let mut operands = Vec::new();
            (read_or(&tree, &mut operands), operands)
        });
        assert_eq!(levels, 14);
        let expected: Vec<String> = (0..10_000).map(|n| format!("a = {n}")).collect();
        assert_eq!(operands, expected);
    }

    #[test]
    fn a_chain_of_the_usual_length_keeps_the_tree_of_the_parser() {
        let conditions: Vec<String> = (0..=LONG_CHAIN).map(|n| format!("(a = {n} AND b < {n} + 1)")).collect();
        let sql = format!("SELECT * FROM t WHERE {}", conditions.join(" OR "));
        let dialect = PostgreSqlDialect {};
        assert_eq!(
            parse_sql(&dialect, &sql).unwrap(),
            Parser::parse_sql(&dialect, &sql).unwrap()
        );
    }

    #[test]
    fn thousands_of_union_all_become_a_few_levels_in_the_same_order() {
        fn levels(body: &SetExpr) -> usize {
            match body {
                SetExpr::SetOperation { left, right, .. } => 1 + levels(left).max(levels(right)),
                _ => 0,
            }
        }
        let (levels, text, sql) = on_a_stack_of(STATEMENT_THREAD_STACK, || {
            let parts: Vec<String> = (0..5_000).map(|n| format!("SELECT {n}")).collect();
            let sql = parts.join(" UNION ALL ");
            let statements = parse_sql(&PostgreSqlDialect {}, &sql).unwrap();
            let Some(Statement::Query(query)) = statements.first() else {
                panic!("not a query");
            };
            (levels(&query.body), query.to_string(), sql)
        });
        assert_eq!(levels, 14);
        assert_eq!(text, sql);
    }

    /// `WITH RECURSIVE` repeats the right side of the body and runs the left side
    /// once, so the last operand is the right side at any length.
    #[test]
    fn the_last_set_operation_stays_the_right_side() {
        for chain in [" UNION ALL SELECT 1", " UNION SELECT 1", " INTERSECT SELECT 1"] {
            let operation = chain.trim_end_matches("SELECT 1");
            for count in [2, LONG_CHAIN - 1, LONG_CHAIN, LONG_CHAIN + 1, 70, 1_000] {
                for last in [operation, " UNION ALL ", " UNION "] {
                    let anchors = format!("SELECT 1{}", chain.repeat(count));
                    let sql = format!("{anchors}{last}SELECT n + 1 FROM t");
                    let statements = parse_sql(&PostgreSqlDialect {}, &sql).unwrap();
                    let Some(Statement::Query(query)) = statements.first() else {
                        panic!("not a query");
                    };
                    let SetExpr::SetOperation { left, right, .. } = &*query.body else {
                        panic!("not a set operation");
                    };
                    assert_eq!(right.to_string(), "SELECT n + 1 FROM t", "{count}{chain}{last}");
                    assert_eq!(left.to_string(), anchors);
                }
            }
        }
    }

    /// `EXCEPT` is not associative and `UNION` removes the duplicates of what is
    /// on its left only, so neither may move across the other operations.
    #[test]
    fn only_runs_of_one_set_operation_are_regrouped() {
        let all = " UNION ALL SELECT 1".repeat(70);
        let sql = format!("SELECT 1{all} UNION SELECT 1{all} EXCEPT SELECT 2 EXCEPT SELECT 3");
        let statements = parse_sql(&PostgreSqlDialect {}, &sql).unwrap();
        let Some(Statement::Query(query)) = statements.first() else {
            panic!("not a query");
        };
        assert_eq!(query.to_string(), sql);
        let mut spine = Vec::new();
        let mut below = &*query.body;
        while let SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            ..
        } = below
        {
            let step = (*op, *set_quantifier);
            if spine.last() != Some(&step) {
                spine.push(step);
            }
            below = &**left;
        }
        assert_eq!(
            spine,
            [
                (SetOperator::Except, SetQuantifier::None),
                (SetOperator::Union, SetQuantifier::All),
                (SetOperator::Union, SetQuantifier::None),
                (SetOperator::Union, SetQuantifier::All),
            ]
        );
    }

    #[test]
    fn a_chain_deeper_than_the_stack_is_refused_before_it_is_built() {
        for link in ["1 + ", "a || ", "a - "] {
            let sql = format!("SELECT {}1", link.repeat(50_000));
            let refused = on_a_stack_of(2 * 1024 * 1024, move || {
                parse_sql(&PostgreSqlDialect {}, &sql).map(|_| ())
            });
            assert_eq!(refused, Err(ParserError::RecursionLimitExceeded), "{link}");
        }
    }

    /// The measured depth is never below that of the tree the parser builds.
    #[test]
    fn the_depth_of_every_kind_of_chain_is_seen() {
        for link in [
            " + a",
            " || a",
            " AND a",
            "::text",
            " IS NULL",
            "[1]",
            " -> 'a'",
            " AT TIME ZONE 'UTC'",
        ] {
            let sql = format!("SELECT a{} FROM t", link.repeat(40));
            let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, &sql).unwrap();
            let mut deepest = Deepest::default();
            for statement in &mut statements {
                assert!(statement.visit(&mut deepest).is_continue());
            }
            assert!(deepest.most > 40, "{link}: {}", deepest.most);
            let measured = depth_of(&sql).levels;
            assert!(measured >= deepest.most, "{link}: {measured} < {}", deepest.most);
            assert!(measured < 100, "{link}: {measured}");
        }
    }

    /// A word is an operator only between two operands, and the `AND` of
    /// `BETWEEN` is not one that joins conditions.
    #[test]
    fn names_that_spell_an_operator_do_not_end_a_chain() {
        assert_eq!(
            depth_of("SELECT 1 + and + or").levels,
            depth_of("SELECT 1 + a + b").levels
        );
        assert_eq!(depth_of("SELECT t.and + 1 + t.or").levels, 3);
        assert_eq!(depth_of("SELECT x BETWEEN 1 AND 2 AND y").links, 1);
        assert_eq!(depth_of("SELECT x BETWEEN 1 AND 2").links, 0);
        assert_eq!(depth_of("SELECT CASE WHEN a OR b THEN 1 ELSE 2 END OR c OR d").links, 2);
        assert_eq!(depth_of("SELECT a OR b; SELECT a OR b OR c OR d").links, 3);
    }

    #[test]
    fn thousands_of_brackets_are_refused() {
        let sql = format!("SELECT {}1{}", "(".repeat(5_000), ")".repeat(5_000));
        assert_eq!(
            parse_sql(&PostgreSqlDialect {}, &sql),
            Err(ParserError::RecursionLimitExceeded)
        );
    }

    #[test]
    fn a_long_chain_is_joined_in_pairs() {
        let join = |left: String, right: String| format!("({left}{right})");
        let letters = |n: usize| vec!["x".to_string(); n];
        assert_eq!(join_chain(letters(3), join), Some("((xx)x)".to_string()));
        assert_eq!(balanced(letters(5), join), Some("(((xx)(xx))x)".to_string()));
        assert_eq!(join_chain(Vec::<String>::new(), join), None);
        assert_eq!(balanced(letters(1), join), Some("x".to_string()));
        assert_eq!(
            balanced_before_last(letters(5), join),
            Some("(((xx)(xx))x)".to_string())
        );
        assert_eq!(balanced_before_last(letters(4), join), Some("(((xx)x)x)".to_string()));
        assert_eq!(balanced_before_last(letters(1), join), Some("x".to_string()));
        let mut long = letters(LONG_CHAIN);
        long.push("y".to_string());
        assert!(join_chain(long, join).unwrap().ends_with("y)"));
    }
}
