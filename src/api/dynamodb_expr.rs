//! DynamoDB wire `AttributeValue` helpers and expression parsers/evaluators.
//!
//! Supports the pragmatic 80/20 subset of DynamoDB expressions:
//! - `ConditionExpression` / `FilterExpression` / `KeyConditionExpression`
//!   (`=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `AND`, `OR`, `NOT`,
//!   `attribute_exists`, `attribute_not_exists`, `attribute_type`, `begins_with`,
//!   `contains`, `size`)
//! - `UpdateExpression` (`SET`, `REMOVE`, `ADD`, `DELETE`, `if_not_exists`,
//!   `list_append`, `+`, `-`)
//! - `ProjectionExpression` (nested paths and `#name` aliases)
//!
//! All numeric (`{"N": "..."}`) comparisons and arithmetic use `rust_decimal::Decimal`.

#![forbid(unsafe_code)]

use rust_decimal::Decimal;
use serde_json::{json, Map, Value as JsonValue};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;

pub type ItemMap = Map<String, JsonValue>;

const MAX_EXPR_DEPTH: usize = 64;

/// Error returned by expression parsing or evaluation.
#[derive(Debug, Clone)]
pub struct ExprError {
    pub err_type: &'static str,
    pub message: String,
}

impl ExprError {
    pub fn validation(msg: impl Into<String>) -> Self {
        Self {
            err_type: "ValidationException",
            message: msg.into(),
        }
    }

    pub fn too_deep() -> Self {
        Self::validation("The expression is nested too deeply (exceeds maximum nesting depth)")
    }

    /// An expression with more brackets inside each other than can be read.
    fn check_depth() -> Result<(), Self> {
        crate::stack_guard::check().map_err(|_| Self::too_deep())
    }

    pub fn condition_failed(msg: impl Into<String>) -> Self {
        Self {
            err_type: "ConditionalCheckFailedException",
            message: msg.into(),
        }
    }
}

/// Extract DynamoDB type code (`S`, `N`, `B`, `BOOL`, `NULL`, `M`, `L`, `SS`, `NS`, `BS`).
pub fn attr_type(v: &JsonValue) -> Option<&'static str> {
    let obj = v.as_object()?;
    for key in ["S", "N", "B", "BOOL", "NULL", "M", "L", "SS", "NS", "BS"] {
        if obj.contains_key(key) {
            return Some(key);
        }
    }
    None
}

/// Parse a DynamoDB `{"N": "..."}` attribute into `Decimal`.
pub fn parse_decimal(v: &JsonValue) -> Option<Decimal> {
    let s = v.get("N")?.as_str()?;
    Decimal::from_str(s).ok()
}

/// Canonical string encoding of a scalar key attribute (`S`, `N`, `B`) for storage lookup.
pub fn encode_key_attr(v: &JsonValue, expected_type: &str) -> Result<String, ExprError> {
    match expected_type {
        "S" => v
            .get("S")
            .and_then(JsonValue::as_str)
            .map(ToOwned::to_owned)
            .ok_or_else(|| ExprError::validation("Key attribute must have type 'S'")),
        "N" => {
            let d = parse_decimal(v)
                .ok_or_else(|| ExprError::validation("Key attribute must have valid numeric type 'N'"))?;
            Ok(d.normalize().to_string())
        }
        "B" => v
            .get("B")
            .and_then(JsonValue::as_str)
            .map(ToOwned::to_owned)
            .ok_or_else(|| ExprError::validation("Key attribute must have type 'B'")),
        other => Err(ExprError::validation(format!("Unsupported key type '{other}'"))),
    }
}

/// Compare two DynamoDB `AttributeValue` scalars of matching type.
pub fn compare_attr(a: &JsonValue, b: &JsonValue) -> Option<Ordering> {
    if let (Some(sa), Some(sb)) = (a.get("S").and_then(JsonValue::as_str), b.get("S").and_then(JsonValue::as_str)) {
        return Some(sa.cmp(sb));
    }
    if let (Some(da), Some(db)) = (parse_decimal(a), parse_decimal(b)) {
        return Some(da.cmp(&db));
    }
    if let (Some(ba), Some(bb)) = (a.get("B").and_then(JsonValue::as_str), b.get("B").and_then(JsonValue::as_str)) {
        return Some(ba.cmp(bb));
    }
    None
}

/// Equality check across DynamoDB `AttributeValue`s (numbers compare numerically via `Decimal`).
pub fn attr_eq(a: &JsonValue, b: &JsonValue) -> bool {
    if let (Some(da), Some(db)) = (parse_decimal(a), parse_decimal(b)) {
        return da == db;
    }
    if let (Some(sa), Some(sb)) = (a.get("S"), b.get("S")) {
        return sa == sb;
    }
    if let (Some(ba), Some(bb)) = (a.get("BOOL"), b.get("BOOL")) {
        return ba == bb;
    }
    if a.get("NULL").is_some() && b.get("NULL").is_some() {
        return true;
    }
    if let (Some(ba), Some(bb)) = (a.get("B"), b.get("B")) {
        return ba == bb;
    }
    a == b
}

/// Extract a plain human/SQL-friendly scalar string from a key `AttributeValue`.
pub fn key_attr_to_sql_text(v: &JsonValue) -> Result<String, ExprError> {
    if let Some(s) = v.get("S").and_then(JsonValue::as_str) {
        return Ok(s.to_string());
    }
    if let Some(n) = parse_decimal(v) {
        return Ok(n.normalize().to_string());
    }
    if let Some(b) = v.get("B").and_then(JsonValue::as_str) {
        return Ok(b.to_string());
    }
    Err(ExprError::validation("Key attribute must be S, N, or B"))
}

// ── Path parsing & resolution ────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub enum PathSegment {
    Key(String),
    Index(usize),
}

fn resolve_name(raw: &str, names: &HashMap<String, String>) -> Result<String, ExprError> {
    if raw.starts_with('#') {
        names
            .get(raw)
            .cloned()
            .ok_or_else(|| ExprError::validation(format!("ExpressionAttributeNames missing key '{raw}'")))
    } else {
        Ok(raw.to_string())
    }
}

pub fn parse_path(raw: &str, names: &HashMap<String, String>) -> Result<Vec<PathSegment>, ExprError> {
    let mut segs = Vec::new();
    let s = raw.trim();
    if s.is_empty() {
        return Err(ExprError::validation("Empty attribute path"));
    }
    let bytes = s.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let &b = bytes.get(i).ok_or_else(|| ExprError::validation("Invalid path"))?;
        if b == b'.' {
            i += 1;
            continue;
        }
        if b == b'[' {
            i += 1;
            let start = i;
            while i < bytes.len() && bytes.get(i) != Some(&b']') {
                i += 1;
            }
            if bytes.get(i) != Some(&b']') {
                return Err(ExprError::validation(format!("Unclosed '[' in path '{s}'")));
            }
            let idx_str = s.get(start..i).unwrap_or("").trim();
            let idx = idx_str
                .parse::<usize>()
                .map_err(|_| ExprError::validation(format!("Invalid list index '{idx_str}'")))?;
            segs.push(PathSegment::Index(idx));
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && bytes.get(i) != Some(&b'.') && bytes.get(i) != Some(&b'[') {
            i += 1;
        }
        let ident = s.get(start..i).unwrap_or("").trim();
        if ident.is_empty() {
            return Err(ExprError::validation(format!("Empty segment in path '{s}'")));
        }
        segs.push(PathSegment::Key(resolve_name(ident, names)?));
    }
    Ok(segs)
}

pub fn get_path<'a>(item: &'a ItemMap, segs: &[PathSegment]) -> Option<&'a JsonValue> {
    let first = segs.first()?;
    let PathSegment::Key(ref root_key) = *first else {
        return None;
    };
    let mut cur = item.get(root_key)?;
    for seg in segs.iter().skip(1) {
        match seg {
            PathSegment::Key(k) => cur = cur.get("M")?.as_object()?.get(k)?,
            PathSegment::Index(idx) => cur = cur.get("L")?.as_array()?.get(*idx)?,
        }
    }
    Some(cur)
}

pub fn set_path(item: &mut ItemMap, segs: &[PathSegment], val: JsonValue) -> Result<(), ExprError> {
    let Some((first, rest)) = segs.split_first() else {
        return Err(ExprError::validation("Empty SET path"));
    };
    let PathSegment::Key(ref root_key) = *first else {
        return Err(ExprError::validation("SET path must start with attribute name"));
    };
    if rest.is_empty() {
        item.insert(root_key.clone(), val);
        return Ok(());
    }
    let mut cur = item
        .get_mut(root_key)
        .ok_or_else(|| ExprError::validation("The document path provided in the update expression is invalid for update"))?;
    let Some((last, mids)) = rest.split_last() else {
        return Ok(());
    };
    for seg in mids {
        cur = match seg {
            PathSegment::Key(k) => cur
                .get_mut("M")
                .and_then(JsonValue::as_object_mut)
                .and_then(|m| m.get_mut(k))
                .ok_or_else(|| ExprError::validation("Document path does not exist"))?,
            PathSegment::Index(idx) => cur
                .get_mut("L")
                .and_then(JsonValue::as_array_mut)
                .and_then(|a| a.get_mut(*idx))
                .ok_or_else(|| ExprError::validation("Document list path does not exist"))?,
        };
    }
    match last {
        PathSegment::Key(k) => {
            let map = cur
                .get_mut("M")
                .and_then(JsonValue::as_object_mut)
                .ok_or_else(|| ExprError::validation("Parent attribute is not a map (M)"))?;
            map.insert(k.clone(), val);
        }
        PathSegment::Index(idx) => {
            let arr = cur
                .get_mut("L")
                .and_then(JsonValue::as_array_mut)
                .ok_or_else(|| ExprError::validation("Parent attribute is not a list (L)"))?;
            if *idx < arr.len() {
                if let Some(slot) = arr.get_mut(*idx) {
                    *slot = val;
                }
            } else {
                arr.push(val);
            }
        }
    }
    Ok(())
}

pub fn remove_path(item: &mut ItemMap, segs: &[PathSegment]) -> Option<JsonValue> {
    let (first, rest) = segs.split_first()?;
    let PathSegment::Key(ref root_key) = *first else {
        return None;
    };
    if rest.is_empty() {
        return item.remove(root_key);
    }
    let mut cur = item.get_mut(root_key)?;
    let (last, mids) = rest.split_last()?;
    for seg in mids {
        cur = match seg {
            PathSegment::Key(k) => cur.get_mut("M")?.as_object_mut()?.get_mut(k)?,
            PathSegment::Index(idx) => cur.get_mut("L")?.as_array_mut()?.get_mut(*idx)?,
        };
    }
    match last {
        PathSegment::Key(k) => cur.get_mut("M")?.as_object_mut()?.remove(k),
        PathSegment::Index(idx) => {
            let arr = cur.get_mut("L")?.as_array_mut()?;
            if *idx < arr.len() {
                Some(arr.remove(*idx))
            } else {
                None
            }
        }
    }
}

/// Apply `ProjectionExpression` to an item.
pub fn apply_projection(
    item: &ItemMap,
    projection: Option<&str>,
    names: &HashMap<String, String>,
) -> Result<ItemMap, ExprError> {
    let Some(expr) = projection.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(item.clone());
    };
    let mut out = ItemMap::new();
    for part in expr.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        let segs = parse_path(trimmed, names)?;
        if let Some(val) = get_path(item, &segs) {
            if let Some(PathSegment::Key(root_key)) = segs.first() {
                if segs.len() == 1 {
                    out.insert(root_key.clone(), val.clone());
                } else {
                    insert_projected(&mut out, &segs, val.clone());
                }
            }
        }
    }
    Ok(out)
}

fn insert_projected(out: &mut ItemMap, segs: &[PathSegment], val: JsonValue) {
    let Some((PathSegment::Key(root_key), rest)) = segs.split_first() else {
        return;
    };
    if rest.is_empty() {
        out.insert(root_key.clone(), val);
        return;
    }
    let entry = out.entry(root_key.clone()).or_insert_with(|| json!({ "M": {} }));
    let mut cur = entry;
    let Some((last, mids)) = rest.split_last() else {
        return;
    };
    for seg in mids {
        if let PathSegment::Key(k) = seg {
            if let Some(m) = cur.get_mut("M").and_then(JsonValue::as_object_mut) {
                cur = m.entry(k.clone()).or_insert_with(|| json!({ "M": {} }));
            } else {
                return;
            }
        } else {
            return;
        }
    }
    if let PathSegment::Key(k) = last {
        if let Some(m) = cur.get_mut("M").and_then(JsonValue::as_object_mut) {
            m.insert(k.clone(), val);
        }
    }
}

// ── Condition / Filter / KeyCondition tokenizer & recursive-descent evaluator ─

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    LParen,
    RParen,
    Comma,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Ident(String),
}

fn tokenize_cond(input: &str) -> Result<Vec<Tok>, ExprError> {
    let mut toks = Vec::new();
    let bytes = input.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let Some(&b) = bytes.get(i) else { break };
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        match b {
            b'(' => {
                toks.push(Tok::LParen);
                i += 1;
            }
            b')' => {
                toks.push(Tok::RParen);
                i += 1;
            }
            b',' => {
                toks.push(Tok::Comma);
                i += 1;
            }
            b'=' => {
                toks.push(Tok::Eq);
                i += 1;
            }
            b'<' => {
                if bytes.get(i + 1) == Some(&b'>') {
                    toks.push(Tok::Ne);
                    i += 2;
                } else if bytes.get(i + 1) == Some(&b'=') {
                    toks.push(Tok::Le);
                    i += 2;
                } else {
                    toks.push(Tok::Lt);
                    i += 1;
                }
            }
            b'>' => {
                if bytes.get(i + 1) == Some(&b'=') {
                    toks.push(Tok::Ge);
                    i += 2;
                } else {
                    toks.push(Tok::Gt);
                    i += 1;
                }
            }
            _ => {
                let start = i;
                while i < bytes.len() {
                    let Some(&c) = bytes.get(i) else { break };
                    if c.is_ascii_whitespace() || matches!(c, b'(' | b')' | b',' | b'=' | b'<' | b'>') {
                        break;
                    }
                    i += 1;
                }
                let word = input.get(start..i).unwrap_or("").to_string();
                toks.push(Tok::Ident(word));
            }
        }
    }
    Ok(toks)
}

struct CondParser<'a> {
    toks: &'a [Tok],
    pos: usize,
    depth: usize,
    item: &'a ItemMap,
    names: &'a HashMap<String, String>,
    values: &'a HashMap<String, JsonValue>,
}

impl<'a> CondParser<'a> {
    fn with_depth<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T, ExprError>) -> Result<T, ExprError> {
        if self.depth >= MAX_EXPR_DEPTH {
            return Err(ExprError::too_deep());
        }
        self.depth += 1;
        let res = f(self);
        self.depth -= 1;
        res
    }

    fn peek(&self) -> Option<&'a Tok> {
        self.toks.get(self.pos)
    }

    fn next(&mut self) -> Option<&'a Tok> {
        let t = self.toks.get(self.pos)?;
        self.pos += 1;
        Some(t)
    }

    fn expect_ident_kw(&self, kw: &str) -> bool {
        matches!(self.peek(), Some(Tok::Ident(w)) if w.eq_ignore_ascii_case(kw))
    }

    fn parse_or(&mut self) -> Result<bool, ExprError> {
        let mut lhs = self.parse_and()?;
        while self.expect_ident_kw("OR") {
            self.next();
            let rhs = self.parse_and()?;
            lhs = lhs || rhs;
        }
        Ok(lhs)
    }

    fn parse_and(&mut self) -> Result<bool, ExprError> {
        let mut lhs = self.parse_not()?;
        while self.expect_ident_kw("AND") {
            self.next();
            let rhs = self.parse_not()?;
            lhs = lhs && rhs;
        }
        Ok(lhs)
    }

    fn parse_not(&mut self) -> Result<bool, ExprError> {
        // Every bracket and every NOT comes through here.
        ExprError::check_depth()?;
        if self.expect_ident_kw("NOT") {
            self.next();
            return Ok(!self.with_depth(Self::parse_not)?);
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<bool, ExprError> {
        if matches!(self.peek(), Some(Tok::LParen)) {
            self.next();
            let res = self.with_depth(Self::parse_or)?;
            if !matches!(self.next(), Some(Tok::RParen)) {
                return Err(ExprError::validation("Expected ')' in expression"));
            }
            return Ok(res);
        }

        // Check boolean predicate functions before operand comparison
        if let Some(Tok::Ident(fn_name)) = self.peek() {
            let lower = fn_name.to_ascii_lowercase();
            if matches!(self.toks.get(self.pos + 1), Some(Tok::LParen)) {
                if matches!(
                    lower.as_str(),
                    "attribute_exists"
                        | "attribute_not_exists"
                        | "attribute_type"
                        | "begins_with"
                        | "contains"
                ) {
                    return self.parse_bool_fn(&lower);
                }
            }
        }

        let lhs = self.parse_operand()?;
        match self.peek() {
            Some(Tok::Eq) => {
                self.next();
                let rhs = self.parse_operand()?;
                Ok(matches!((lhs, rhs), (Some(a), Some(b)) if attr_eq(&a, &b)))
            }
            Some(Tok::Ne) => {
                self.next();
                let rhs = self.parse_operand()?;
                Ok(match (lhs, rhs) {
                    (Some(a), Some(b)) => !attr_eq(&a, &b),
                    (None, None) => false,
                    _ => true,
                })
            }
            Some(Tok::Lt) => {
                self.next();
                let rhs = self.parse_operand()?;
                Ok(matches!((lhs, rhs), (Some(a), Some(b)) if compare_attr(&a, &b).is_some_and(|o| o.is_lt())))
            }
            Some(Tok::Le) => {
                self.next();
                let rhs = self.parse_operand()?;
                Ok(matches!((lhs, rhs), (Some(a), Some(b)) if compare_attr(&a, &b).is_some_and(|o| o.is_le())))
            }
            Some(Tok::Gt) => {
                self.next();
                let rhs = self.parse_operand()?;
                Ok(matches!((lhs, rhs), (Some(a), Some(b)) if compare_attr(&a, &b).is_some_and(|o| o.is_gt())))
            }
            Some(Tok::Ge) => {
                self.next();
                let rhs = self.parse_operand()?;
                Ok(matches!((lhs, rhs), (Some(a), Some(b)) if compare_attr(&a, &b).is_some_and(|o| o.is_ge())))
            }
            Some(Tok::Ident(kw)) if kw.eq_ignore_ascii_case("BETWEEN") => {
                self.next();
                let lo = self.parse_operand()?;
                if !self.expect_ident_kw("AND") {
                    return Err(ExprError::validation("BETWEEN requires AND"));
                }
                self.next();
                let hi = self.parse_operand()?;
                Ok(matches!(
                    (lhs, lo, hi),
                    (Some(v), Some(a), Some(b))
                        if compare_attr(&v, &a).is_some_and(|o| o.is_ge())
                            && compare_attr(&v, &b).is_some_and(|o| o.is_le())
                ))
            }
            Some(Tok::Ident(kw)) if kw.eq_ignore_ascii_case("IN") => {
                self.next();
                if !matches!(self.next(), Some(Tok::LParen)) {
                    return Err(ExprError::validation("IN requires '('"));
                }
                let mut found = false;
                loop {
                    let candidate = self.parse_operand()?;
                    if let (Some(ref l), Some(ref r)) = (&lhs, &candidate) {
                        if attr_eq(l, r) {
                            found = true;
                        }
                    }
                    match self.next() {
                        Some(Tok::Comma) => continue,
                        Some(Tok::RParen) => break,
                        _ => return Err(ExprError::validation("Expected ',' or ')' in IN list")),
                    }
                }
                Ok(found)
            }
            other => Err(ExprError::validation(format!(
                "Unexpected token in condition expression: {other:?}"
            ))),
        }
    }

    fn parse_bool_fn(&mut self, lower: &str) -> Result<bool, ExprError> {
        self.next(); // fn name
        self.next(); // '('
        match lower {
            "attribute_exists" => {
                let raw_path = self.take_ident("attribute_exists path")?;
                self.expect_rparen()?;
                let segs = parse_path(&raw_path, self.names)?;
                Ok(get_path(self.item, &segs).is_some())
            }
            "attribute_not_exists" => {
                let raw_path = self.take_ident("attribute_not_exists path")?;
                self.expect_rparen()?;
                let segs = parse_path(&raw_path, self.names)?;
                Ok(get_path(self.item, &segs).is_none())
            }
            "attribute_type" => {
                let lhs = self.parse_operand()?;
                self.expect_comma()?;
                let rhs = self.parse_operand()?;
                self.expect_rparen()?;
                let want = rhs
                    .as_ref()
                    .and_then(|v| v.get("S"))
                    .and_then(JsonValue::as_str)
                    .unwrap_or("");
                Ok(lhs.as_ref().and_then(attr_type) == Some(want))
            }
            "begins_with" => {
                let lhs = self.parse_operand()?;
                self.expect_comma()?;
                let rhs = self.parse_operand()?;
                self.expect_rparen()?;
                Ok(match (lhs.as_ref(), rhs.as_ref()) {
                    (Some(a), Some(b)) => match (a.get("S").and_then(JsonValue::as_str), b.get("S").and_then(JsonValue::as_str)) {
                        (Some(sa), Some(sb)) => sa.starts_with(sb),
                        _ => false,
                    },
                    _ => false,
                })
            }
            "contains" => {
                let lhs = self.parse_operand()?;
                self.expect_comma()?;
                let rhs = self.parse_operand()?;
                self.expect_rparen()?;
                Ok(match (lhs.as_ref(), rhs.as_ref()) {
                    (Some(a), Some(b)) => {
                        if let (Some(sa), Some(sb)) = (a.get("S").and_then(JsonValue::as_str), b.get("S").and_then(JsonValue::as_str)) {
                            sa.contains(sb)
                        } else if let Some(list) = a.get("L").and_then(JsonValue::as_array) {
                            list.iter().any(|el| attr_eq(el, b))
                        } else if let (Some(ss), Some(sb)) = (a.get("SS").and_then(JsonValue::as_array), b.get("S")) {
                            ss.contains(sb)
                        } else if let (Some(ns), Some(nb)) = (a.get("NS").and_then(JsonValue::as_array), parse_decimal(b)) {
                            ns.iter().filter_map(JsonValue::as_str).filter_map(|s| Decimal::from_str(s).ok()).any(|d| d == nb)
                        } else {
                            false
                        }
                    }
                    _ => false,
                })
            }
            _ => Err(ExprError::validation(format!("Unsupported function '{lower}'"))),
        }
    }

    fn parse_operand(&mut self) -> Result<Option<JsonValue>, ExprError> {
        let Some(Tok::Ident(word)) = self.next() else {
            return Err(ExprError::validation("Expected operand in expression"));
        };
        if word.eq_ignore_ascii_case("size") && matches!(self.peek(), Some(Tok::LParen)) {
            self.next();
            let arg = self.with_depth(Self::parse_operand)?;
            self.expect_rparen()?;
            let sz = arg.as_ref().map_or(0usize, attr_size);
            return Ok(Some(json!({ "N": sz.to_string() })));
        }
        if word.starts_with(':') {
            let v = self
                .values
                .get(word)
                .cloned()
                .ok_or_else(|| ExprError::validation(format!("ExpressionAttributeValues missing key '{word}'")))?;
            return Ok(Some(v));
        }
        let segs = parse_path(word, self.names)?;
        Ok(get_path(self.item, &segs).cloned())
    }

    fn take_ident(&mut self, ctx: &str) -> Result<String, ExprError> {
        match self.next() {
            Some(Tok::Ident(w)) => Ok(w.clone()),
            _ => Err(ExprError::validation(format!("Expected {ctx}"))),
        }
    }

    fn expect_comma(&mut self) -> Result<(), ExprError> {
        if matches!(self.next(), Some(Tok::Comma)) {
            Ok(())
        } else {
            Err(ExprError::validation("Expected ',' in function call"))
        }
    }

    fn expect_rparen(&mut self) -> Result<(), ExprError> {
        if matches!(self.next(), Some(Tok::RParen)) {
            Ok(())
        } else {
            Err(ExprError::validation("Expected ')' in function call"))
        }
    }
}

fn attr_size(v: &JsonValue) -> usize {
    if let Some(s) = v.get("S").and_then(JsonValue::as_str) {
        return s.len();
    }
    if let Some(a) = v.get("L").and_then(JsonValue::as_array) {
        return a.len();
    }
    if let Some(m) = v.get("M").and_then(JsonValue::as_object) {
        return m.len();
    }
    if let Some(ss) = v.get("SS").and_then(JsonValue::as_array) {
        return ss.len();
    }
    if let Some(ns) = v.get("NS").and_then(JsonValue::as_array) {
        return ns.len();
    }
    0
}

/// Evaluate a DynamoDB `ConditionExpression`, `FilterExpression`, or `KeyConditionExpression`.
pub fn eval_condition(
    expr: &str,
    item: &ItemMap,
    names: &HashMap<String, String>,
    values: &HashMap<String, JsonValue>,
) -> Result<bool, ExprError> {
    let trimmed = expr.trim();
    if trimmed.is_empty() {
        return Ok(true);
    }
    let toks = tokenize_cond(trimmed)?;
    let mut parser = CondParser {
        toks: &toks,
        pos: 0,
        depth: 0,
        item,
        names,
        values,
    };
    let result = parser.parse_or()?;
    if parser.pos < toks.len() {
        return Err(ExprError::validation("Trailing tokens in condition expression"));
    }
    Ok(result)
}

// ── UpdateExpression parser & applier ────────────────────────────────────────

/// How deep the functions of an update may nest: each level reads the text of
/// all the levels in it again.
const MAX_NESTED_FUNCTIONS: usize = 64;

/// How many brackets are open at once in `text`.
fn deepest_bracket(text: &str) -> usize {
    let mut open = 0usize;
    let mut deepest = 0usize;
    for byte in text.bytes() {
        match byte {
            b'(' => {
                open += 1;
                deepest = deepest.max(open);
            }
            b')' => open = open.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

/// Apply `UpdateExpression` (`SET`, `REMOVE`, `ADD`, `DELETE`) in place on `item`.
/// Returns the set of top-level modified attribute names (for `UPDATED_OLD`/`UPDATED_NEW`).
pub fn apply_update_expression(
    expr: &str,
    item: &mut ItemMap,
    names: &HashMap<String, String>,
    values: &HashMap<String, JsonValue>,
) -> Result<HashSet<String>, ExprError> {
    if deepest_bracket(expr) > MAX_NESTED_FUNCTIONS {
        return Err(ExprError::too_deep());
    }
    let mut touched = HashSet::new();
    let sections = split_update_sections(expr)?;
    for (clause, body) in sections {
        match clause.as_str() {
            "SET" => {
                for assign in split_top_level_commas(&body) {
                    let trimmed = assign.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let Some((lhs_raw, rhs_raw)) = trimmed.split_once('=') else {
                        return Err(ExprError::validation(format!("Invalid SET action '{trimmed}'")));
                    };
                    let segs = parse_path(lhs_raw, names)?;
                    if let Some(PathSegment::Key(root)) = segs.first() {
                        touched.insert(root.clone());
                    }
                    let val = eval_update_value(rhs_raw.trim(), item, names, values, 0)?;
                    set_path(item, &segs, val)?;
                }
            }
            "REMOVE" => {
                for path_raw in split_top_level_commas(&body) {
                    let trimmed = path_raw.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let segs = parse_path(trimmed, names)?;
                    if let Some(PathSegment::Key(root)) = segs.first() {
                        touched.insert(root.clone());
                    }
                    remove_path(item, &segs);
                }
            }
            "ADD" => {
                for action in split_top_level_commas(&body) {
                    let trimmed = action.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let mut parts = trimmed.split_whitespace();
                    let path_raw = parts
                        .next()
                        .ok_or_else(|| ExprError::validation("ADD missing path"))?;
                    let val_raw = parts
                        .next()
                        .ok_or_else(|| ExprError::validation("ADD missing value"))?;
                    let segs = parse_path(path_raw, names)?;
                    if let Some(PathSegment::Key(root)) = segs.first() {
                        touched.insert(root.clone());
                    }
                    let delta = lookup_value(val_raw, values)?;
                    let current = get_path(item, &segs).cloned();
                    let new_val = apply_add(current, delta)?;
                    set_path(item, &segs, new_val)?;
                }
            }
            "DELETE" => {
                for action in split_top_level_commas(&body) {
                    let trimmed = action.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let mut parts = trimmed.split_whitespace();
                    let path_raw = parts
                        .next()
                        .ok_or_else(|| ExprError::validation("DELETE missing path"))?;
                    let val_raw = parts
                        .next()
                        .ok_or_else(|| ExprError::validation("DELETE missing value"))?;
                    let segs = parse_path(path_raw, names)?;
                    if let Some(PathSegment::Key(root)) = segs.first() {
                        touched.insert(root.clone());
                    }
                    let remove_set = lookup_value(val_raw, values)?;
                    if let Some(current) = get_path(item, &segs).cloned() {
                        let updated = apply_delete_set(current, remove_set)?;
                        match updated {
                            Some(v) => set_path(item, &segs, v)?,
                            None => {
                                remove_path(item, &segs);
                            }
                        }
                    }
                }
            }
            other => return Err(ExprError::validation(format!("Unsupported update clause '{other}'"))),
        }
    }
    Ok(touched)
}

fn split_update_sections(expr: &str) -> Result<Vec<(String, String)>, ExprError> {
    let mut sections: Vec<(String, String)> = Vec::new();
    let mut cur_clause: Option<String> = None;
    let mut cur_buf = String::new();
    let mut depth = 0usize;

    for tok in expr.split_whitespace() {
        let upper = tok.to_ascii_uppercase();
        if depth == 0 && matches!(upper.as_str(), "SET" | "REMOVE" | "ADD" | "DELETE") {
            if let Some(c) = cur_clause.take() {
                sections.push((c, cur_buf.trim().to_string()));
                cur_buf.clear();
            }
            cur_clause = Some(upper);
            continue;
        }
        for ch in tok.chars() {
            if ch == '(' {
                depth += 1;
            } else if ch == ')' {
                depth = depth.saturating_sub(1);
            }
        }
        if !cur_buf.is_empty() {
            cur_buf.push(' ');
        }
        cur_buf.push_str(tok);
    }
    if let Some(c) = cur_clause {
        sections.push((c, cur_buf.trim().to_string()));
    } else if !expr.trim().is_empty() {
        return Err(ExprError::validation("UpdateExpression must start with SET, REMOVE, ADD, or DELETE"));
    }
    Ok(sections)
}

fn split_top_level_commas(input: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut depth = 0usize;
    for ch in input.chars() {
        match ch {
            '(' => {
                depth += 1;
                cur.push(ch);
            }
            ')' => {
                depth = depth.saturating_sub(1);
                cur.push(ch);
            }
            ',' if depth == 0 => {
                out.push(std::mem::take(&mut cur));
            }
            _ => cur.push(ch),
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

fn lookup_value(tok: &str, values: &HashMap<String, JsonValue>) -> Result<JsonValue, ExprError> {
    let t = tok.trim();
    values
        .get(t)
        .cloned()
        .ok_or_else(|| ExprError::validation(format!("ExpressionAttributeValues missing key '{t}'")))
}

fn eval_update_value(
    raw: &str,
    item: &ItemMap,
    names: &HashMap<String, String>,
    values: &HashMap<String, JsonValue>,
    depth: usize,
) -> Result<JsonValue, ExprError> {
    if depth >= MAX_EXPR_DEPTH {
        return Err(ExprError::too_deep());
    }
    ExprError::check_depth()?;
    let s = raw.trim();
    // Check top-level '+' or '-' arithmetic
    if let Some((lhs_s, op, rhs_s)) = split_top_level_arith(s) {
        let lhs = eval_update_value(lhs_s, item, names, values, depth + 1)?;
        let rhs = eval_update_value(rhs_s, item, names, values, depth + 1)?;
        let a = parse_decimal(&lhs).ok_or_else(|| ExprError::validation("Arithmetic operand is not a number (N)"))?;
        let b = parse_decimal(&rhs).ok_or_else(|| ExprError::validation("Arithmetic operand is not a number (N)"))?;
        let res = if op == '+' { a + b } else { a - b };
        return Ok(json!({ "N": res.normalize().to_string() }));
    }
    // Check if_not_exists(path, default) / list_append(a, b)
    if let Some(open) = s.find('(') {
        if s.ends_with(')') {
            let fn_name = s.get(..open).unwrap_or("").trim().to_ascii_lowercase();
            let inner = s.get(open + 1..s.len() - 1).unwrap_or("");
            let args = split_top_level_commas(inner);
            if fn_name == "if_not_exists" && args.len() == 2 {
                let p_raw = args.first().map(String::as_str).unwrap_or("");
                let d_raw = args.get(1).map(String::as_str).unwrap_or("");
                let segs = parse_path(p_raw, names)?;
                if let Some(existing) = get_path(item, &segs) {
                    return Ok(existing.clone());
                }
                return eval_update_value(d_raw, item, names, values, depth + 1);
            }
            if fn_name == "list_append" && args.len() == 2 {
                let a = eval_update_value(args.first().map(String::as_str).unwrap_or(""), item, names, values, depth + 1)?;
                let b = eval_update_value(args.get(1).map(String::as_str).unwrap_or(""), item, names, values, depth + 1)?;
                let mut list = a
                    .get("L")
                    .and_then(JsonValue::as_array)
                    .cloned()
                    .ok_or_else(|| ExprError::validation("list_append requires list (L) operands"))?;
                let more = b
                    .get("L")
                    .and_then(JsonValue::as_array)
                    .cloned()
                    .ok_or_else(|| ExprError::validation("list_append requires list (L) operands"))?;
                list.extend(more);
                return Ok(json!({ "L": list }));
            }
            return Err(ExprError::validation(format!("Unsupported update function '{fn_name}'")));
        }
    }
    if s.starts_with(':') {
        return lookup_value(s, values);
    }
    let segs = parse_path(s, names)?;
    get_path(item, &segs)
        .cloned()
        .ok_or_else(|| ExprError::validation(format!("Attribute path '{s}' not found in item")))
}

fn split_top_level_arith(s: &str) -> Option<(&str, char, &str)> {
    let mut depth = 0usize;
    for (idx, ch) in s.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            '+' | '-' if depth == 0 && idx > 0 => {
                let lhs = s.get(..idx)?.trim();
                let rhs = s.get(idx + 1..)?.trim();
                if !lhs.is_empty() && !rhs.is_empty() {
                    return Some((lhs, ch, rhs));
                }
            }
            _ => {}
        }
    }
    None
}

fn apply_add(current: Option<JsonValue>, delta: JsonValue) -> Result<JsonValue, ExprError> {
    if let Some(d_num) = parse_decimal(&delta) {
        let base = current
            .as_ref()
            .and_then(parse_decimal)
            .unwrap_or(Decimal::ZERO);
        return Ok(json!({ "N": (base + d_num).normalize().to_string() }));
    }
    if let Some(add_ss) = delta.get("SS").and_then(JsonValue::as_array) {
        let mut set: Vec<JsonValue> = current
            .as_ref()
            .and_then(|c| c.get("SS"))
            .and_then(JsonValue::as_array)
            .cloned()
            .unwrap_or_default();
        for el in add_ss {
            if !set.contains(el) {
                set.push(el.clone());
            }
        }
        return Ok(json!({ "SS": set }));
    }
    if let Some(add_ns) = delta.get("NS").and_then(JsonValue::as_array) {
        let mut set: Vec<JsonValue> = current
            .as_ref()
            .and_then(|c| c.get("NS"))
            .and_then(JsonValue::as_array)
            .cloned()
            .unwrap_or_default();
        for el in add_ns {
            if !set.contains(el) {
                set.push(el.clone());
            }
        }
        return Ok(json!({ "NS": set }));
    }
    Err(ExprError::validation("ADD supports N, SS, and NS operands"))
}

fn apply_delete_set(current: JsonValue, rem: JsonValue) -> Result<Option<JsonValue>, ExprError> {
    if let (Some(cur_ss), Some(rem_ss)) = (
        current.get("SS").and_then(JsonValue::as_array),
        rem.get("SS").and_then(JsonValue::as_array),
    ) {
        let kept: Vec<JsonValue> = cur_ss.iter().filter(|el| !rem_ss.contains(el)).cloned().collect();
        return Ok(if kept.is_empty() { None } else { Some(json!({ "SS": kept })) });
    }
    if let (Some(cur_ns), Some(rem_ns)) = (
        current.get("NS").and_then(JsonValue::as_array),
        rem.get("NS").and_then(JsonValue::as_array),
    ) {
        let rem_decs: Vec<Decimal> = rem_ns
            .iter()
            .filter_map(JsonValue::as_str)
            .filter_map(|s| Decimal::from_str(s).ok())
            .collect();
        let kept: Vec<JsonValue> = cur_ns
            .iter()
            .filter(|el| {
                el.as_str()
                    .and_then(|s| Decimal::from_str(s).ok())
                    .is_none_or(|d| !rem_decs.contains(&d))
            })
            .cloned()
            .collect();
        return Ok(if kept.is_empty() { None } else { Some(json!({ "NS": kept })) });
    }
    Err(ExprError::validation("DELETE supports SS and NS set operands"))
}
