//! PostgreSQL-compatible full-text query evaluation (`to_tsquery`,
//! `plainto_tsquery`, `phraseto_tsquery`, `websearch_to_tsquery`, `setweight`,
//! `@@`, and weighted/normalized `ts_rank` / `ts_rank_cd`).
//!
//! Preserves Nano's canonical `Value::Json(["tok1","tok2"])` representation for
//! plain `to_tsvector` outputs and single-term `tsquery` values while encoding
//! compound boolean/phrase queries and `setweight` vectors cleanly in JSON.

use crate::{Error, Result, Value};
use serde::{Deserialize, Serialize};

/// Weighted `tsvector` payload produced by `setweight(tsvector, 'A'|'B'|'C'|'D')`
/// or tsvector concatenation (`||` / `tsvector_concat`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct WeightedTsVector {
    pub t: Vec<String>,
    pub w: Vec<char>,
}

/// Parsed boolean / phrase `tsquery` AST stored inside `Value::Json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct StoredTsQuery {
    pub tsq: TsQueryNode,
}

/// Recursive boolean and positional-phrase AST for `tsquery`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) enum TsQueryNode {
    /// Exact normalized token match (`'fox'`).
    Term(String),
    /// Prefix match (`'hel':*`).
    Prefix(String),
    /// Positional phrase match (`'quick' <-> 'fox'` or `'a' <2> 'b'`).
    /// First element has step `0`; subsequent elements carry their positive token distance.
    Phrase(Vec<(String, usize)>),
    /// Logical negation (`!expr`).
    Not(Box<TsQueryNode>),
    /// Logical conjunction (`lhs & rhs`).
    And(Box<TsQueryNode>, Box<TsQueryNode>),
    /// Logical disjunction (`lhs | rhs`).
    Or(Box<TsQueryNode>, Box<TsQueryNode>),
}

/// More operands than this of one `&` or `|` are joined in pairs.
const LONG_CHAIN: usize = 8;

/// JSON is read back to 127 levels. A query that would need more could be stored
/// but would not match anything afterwards.
const MOST_JSON_LEVELS: usize = 120;

/// `a & b & c` or `a | b | c` as a tree. A document given to `plainto_tsquery`
/// has thousands of words, so a long list becomes a tree of a few levels, which
/// matches the same and is written the same.
fn join_operands(
    operands: Vec<TsQueryNode>,
    operator: fn(Box<TsQueryNode>, Box<TsQueryNode>) -> TsQueryNode,
) -> Option<TsQueryNode> {
    let join = |left: TsQueryNode, right: TsQueryNode| operator(Box::new(left), Box::new(right));
    if operands.len() > LONG_CHAIN {
        super::stmt_depth::balanced(operands, join)
    } else {
        operands.into_iter().reduce(join)
    }
}

impl TsQueryNode {
    /// Levels of the JSON this is stored as.
    fn json_levels(&self) -> usize {
        match self {
            Self::Term(_) | Self::Prefix(_) => 1,
            Self::Phrase(_) => 3,
            Self::Not(inner) => 1 + inner.json_levels(),
            Self::And(a, b) | Self::Or(a, b) => 2 + a.json_levels().max(b.json_levels()),
        }
    }

    fn collect_positive_terms<'a>(&'a self, out: &mut Vec<&'a str>) {
        match self {
            Self::Term(t) | Self::Prefix(t) => out.push(t.as_str()),
            Self::Phrase(items) => {
                for (t, _) in items {
                    out.push(t.as_str());
                }
            }
            Self::Not(_) => {}
            Self::And(a, b) | Self::Or(a, b) => {
                a.collect_positive_terms(out);
                b.collect_positive_terms(out);
            }
        }
    }

    pub(crate) fn to_pg_text(&self) -> String {
        match self {
            Self::Term(t) => format!("'{}'", t.replace('\'', "''")),
            Self::Prefix(t) => format!("'{}':*", t.replace('\'', "''")),
            Self::Phrase(items) => {
                let mut out = String::new();
                for (idx, (tok, dist)) in items.iter().enumerate() {
                    if idx > 0 {
                        if *dist == 1 {
                            out.push_str(" <-> ");
                        } else {
                            out.push_str(&format!(" <{dist}> "));
                        }
                    }
                    out.push_str(&format!("'{}'", tok.replace('\'', "''")));
                }
                out
            }
            Self::Not(inner) => match inner.as_ref() {
                Self::And(_, _) | Self::Or(_, _) => format!("!( {} )", inner.to_pg_text()),
                _ => format!("!{}", inner.to_pg_text()),
            },
            Self::And(a, b) => {
                let lhs = match a.as_ref() {
                    Self::Or(_, _) => format!("( {} )", a.to_pg_text()),
                    _ => a.to_pg_text(),
                };
                let rhs = match b.as_ref() {
                    Self::Or(_, _) => format!("( {} )", b.to_pg_text()),
                    _ => b.to_pg_text(),
                };
                format!("{lhs} & {rhs}")
            }
            Self::Or(a, b) => format!("{} | {}", a.to_pg_text(), b.to_pg_text()),
        }
    }

    pub(crate) fn matches_tokens(&self, doc_tokens: &[String]) -> bool {
        match self {
            Self::Term(target) => doc_tokens.iter().any(|tok| tok == target),
            Self::Prefix(prefix) => doc_tokens.iter().any(|tok| tok.starts_with(prefix.as_str())),
            Self::Phrase(items) => {
                let Some((first_tok, _)) = items.first() else {
                    return false;
                };
                for (start_idx, tok) in doc_tokens.iter().enumerate() {
                    if tok != first_tok {
                        continue;
                    }
                    let mut pos = start_idx;
                    let mut all_ok = true;
                    for (next_tok, dist) in items.iter().skip(1) {
                        let Some(next_pos) = pos.checked_add(*dist) else {
                            all_ok = false;
                            break;
                        };
                        if doc_tokens.get(next_pos) != Some(next_tok) {
                            all_ok = false;
                            break;
                        }
                        pos = next_pos;
                    }
                    if all_ok {
                        return true;
                    }
                }
                false
            }
            Self::Not(inner) => !inner.matches_tokens(doc_tokens),
            Self::And(a, b) => a.matches_tokens(doc_tokens) && b.matches_tokens(doc_tokens),
            Self::Or(a, b) => a.matches_tokens(doc_tokens) || b.matches_tokens(doc_tokens),
        }
    }
}

fn encode_query_node(node: Option<TsQueryNode>) -> Result<Value> {
    match node {
        None => Ok(Value::Json("[]".to_string())),
        Some(TsQueryNode::Term(single)) => {
            let json =
                serde_json::to_string(&[single]).map_err(|e| Error::query_execution(format!("tsquery encode: {e}")))?;
            Ok(Value::Json(json))
        }
        Some(tsq) => {
            if tsq.json_levels() > MOST_JSON_LEVELS {
                return Err(crate::stack_guard::too_deep());
            }
            let json = serde_json::to_string(&StoredTsQuery { tsq })
                .map_err(|e| Error::query_execution(format!("tsquery encode: {e}")))?;
            Ok(Value::Json(json))
        }
    }
}

fn extract_text_arg<'a>(args: &'a [Value], fn_name: &str) -> Result<Option<&'a str>> {
    let val = match args.len() {
        1 => args.first(),
        2 => args.get(1),
        n => {
            return Err(Error::query_execution(format!(
                "{fn_name} expects 1 or 2 arguments, got {n}"
            )));
        }
    };
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s) | Value::Json(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(Error::query_execution(format!("{fn_name} expects text argument"))),
    }
}

/// Build a `tsquery` for `to_tsquery`, `plainto_tsquery`, `phraseto_tsquery`,
/// or `websearch_to_tsquery`.
pub(crate) fn eval_tsquery_constructor(args: &[Value], fn_name: &str) -> Result<Value> {
    let Some(text) = extract_text_arg(args, fn_name)? else {
        return Ok(Value::Null);
    };
    let short_name = fn_name.rsplit('.').next().unwrap_or(fn_name);
    let node = match short_name {
        "plainto_tsquery" => build_and_chain(crate::search::tokenizer::tokenize(text)),
        "phraseto_tsquery" => build_phrase_node(crate::search::tokenizer::tokenize(text)),
        "websearch_to_tsquery" => parse_websearch(text),
        _ => parse_to_tsquery(text)?,
    };
    encode_query_node(node)
}

/// Cast a raw `TEXT` literal to `DataType::TsQuery`, preserving boolean/phrase
/// operators when present while keeping simple lexemes in canonical array form.
pub(crate) fn cast_text_to_tsquery(text: &str) -> Result<Value> {
    if text
        .chars()
        .any(|c| matches!(c, '&' | '|' | '!' | '(' | ')' | '<' | '*'))
    {
        let node = parse_to_tsquery(text)?;
        return encode_query_node(node);
    }
    let tokens = crate::sql::evaluator::fts_input_tokens(text);
    crate::sql::Evaluator::fts_tokens_to_value(&tokens)
}

/// Evaluate `setweight(tsvector, 'A'|'B'|'C'|'D')`.
pub(crate) fn eval_setweight(args: &[Value]) -> Result<Value> {
    if args.len() != 2 {
        return Err(Error::query_execution(format!(
            "setweight expects 2 arguments, got {}",
            args.len()
        )));
    }
    let (Some(vec_arg), Some(weight_arg)) = (args.first(), args.get(1)) else {
        return Ok(Value::Null);
    };
    if matches!(vec_arg, Value::Null) || matches!(weight_arg, Value::Null) {
        return Ok(Value::Null);
    }
    let weight_str = match weight_arg {
        Value::String(s) => s.trim(),
        _ => {
            return Err(Error::sql_state(
                "22023",
                "setweight weight must be 'A', 'B', 'C', or 'D'",
            ))
        }
    };
    let mut chars = weight_str.chars();
    let Some(first_ch) = chars.next() else {
        return Err(Error::sql_state("22023", "setweight weight cannot be empty"));
    };
    if chars.next().is_some() {
        return Err(Error::sql_state("22023", "setweight weight must be a single character"));
    }
    let label = first_ch.to_ascii_uppercase();
    if !matches!(label, 'A' | 'B' | 'C' | 'D') {
        return Err(Error::sql_state(
            "22023",
            format!("unrecognized weight label {label:?}; expected 'A', 'B', 'C', or 'D'"),
        ));
    }
    let (tokens, _) = decode_doc_tokens_and_weights(vec_arg);
    let weights = vec![label; tokens.len()];
    let json = serde_json::to_string(&WeightedTsVector { t: tokens, w: weights })
        .map_err(|e| Error::query_execution(format!("setweight encode: {e}")))?;
    Ok(Value::Json(json))
}

/// Decode a `tsvector` into `(tokens, optional_weights)`.
pub(crate) fn decode_doc_tokens_and_weights(v: &Value) -> (Vec<String>, Option<Vec<char>>) {
    match v {
        Value::Json(s) => {
            if let Ok(tokens) = serde_json::from_str::<Vec<String>>(s) {
                return (tokens, None);
            }
            if let Ok(wt) = serde_json::from_str::<WeightedTsVector>(s) {
                return (wt.t, Some(wt.w));
            }
            if let Ok(sq) = serde_json::from_str::<StoredTsQuery>(s) {
                let mut pos = Vec::new();
                sq.tsq.collect_positive_terms(&mut pos);
                return (pos.into_iter().map(str::to_string).collect(), None);
            }
            (crate::search::tokenizer::tokenize(s), None)
        }
        Value::String(s) => (crate::search::tokenizer::tokenize(s), None),
        Value::Array(items) => {
            let tokens = items
                .iter()
                .filter_map(|item| match item {
                    Value::String(s) => Some(s.clone()),
                    _ => None,
                })
                .collect();
            (tokens, None)
        }
        _ => (Vec::new(), None),
    }
}

/// Render either a `tsvector` or `tsquery` `Value` in PostgreSQL wire text format.
pub(crate) fn render_pg_text(v: &Value) -> Option<String> {
    if let Value::Json(s) = v {
        if let Ok(sq) = serde_json::from_str::<StoredTsQuery>(s) {
            return Some(sq.tsq.to_pg_text());
        }
        if let Ok(wt) = serde_json::from_str::<WeightedTsVector>(s) {
            let rendered: Vec<String> =
                wt.t.iter()
                    .zip(wt.w.iter().chain(std::iter::repeat(&'D')))
                    .map(|(tok, w)| {
                        let esc = tok.replace('\'', "''");
                        if *w == 'D' {
                            format!("'{esc}'")
                        } else {
                            format!("'{esc}':{w}")
                        }
                    })
                    .collect();
            return Some(rendered.join(" "));
        }
    }
    None
}

fn decode_query_node(v: &Value) -> Option<TsQueryNode> {
    match v {
        Value::Json(s) => {
            if let Ok(sq) = serde_json::from_str::<StoredTsQuery>(s) {
                return Some(sq.tsq);
            }
            if let Ok(tokens) = serde_json::from_str::<Vec<String>>(s) {
                return build_or_chain(tokens);
            }
            parse_to_tsquery(s).ok().flatten()
        }
        Value::String(s) => {
            if s.chars().any(|c| matches!(c, '&' | '|' | '!' | '(' | ')' | '<' | '*')) {
                parse_to_tsquery(s).ok().flatten()
            } else {
                build_or_chain(crate::search::tokenizer::tokenize(s))
            }
        }
        Value::Array(items) => {
            let tokens: Vec<String> = items
                .iter()
                .filter_map(|i| match i {
                    Value::String(s) => Some(s.clone()),
                    _ => None,
                })
                .collect();
            build_or_chain(tokens)
        }
        _ => None,
    }
}

/// Evaluate `left @@ right` with full boolean (`&`, `|`, `!`), prefix (`:*`),
/// and positional phrase (`<->`, `<N>`) semantics.
pub(crate) fn evaluate_match(left: &Value, right: &Value) -> Result<Value> {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(Value::Null);
    }
    let (doc_tokens, _) = decode_doc_tokens_and_weights(left);
    let Some(qnode) = decode_query_node(right) else {
        return Ok(Value::Boolean(false));
    };
    Ok(Value::Boolean(qnode.matches_tokens(&doc_tokens)))
}

fn extract_weights_array(v: &Value) -> Option<[f64; 4]> {
    match v {
        Value::Array(items) if items.len() == 4 => {
            let mut out = [0.1, 0.2, 0.4, 1.0];
            for (dst, item) in out.iter_mut().zip(items.iter()) {
                *dst = match item {
                    Value::Float8(f) => *f,
                    Value::Float4(f) => f64::from(*f),
                    Value::Int4(i) => f64::from(*i),
                    Value::Int8(i) => *i as f64,
                    Value::Numeric(s) | Value::String(s) => s.parse::<f64>().ok()?,
                    _ => return None,
                };
            }
            Some(out)
        }
        Value::String(s) if s.trim_start().starts_with('{') && s.trim_end().ends_with('}') => {
            let inner = s.trim().trim_start_matches('{').trim_end_matches('}');
            let parts: Vec<&str> = inner.split(',').collect();
            if parts.len() != 4 {
                return None;
            }
            let mut out = [0.1, 0.2, 0.4, 1.0];
            for (dst, part) in out.iter_mut().zip(parts.iter()) {
                *dst = part.trim().parse::<f64>().ok()?;
            }
            Some(out)
        }
        _ => None,
    }
}

fn extract_norm_flag(v: &Value) -> Option<i64> {
    match v {
        Value::Int2(i) => Some(i64::from(*i)),
        Value::Int4(i) => Some(i64::from(*i)),
        Value::Int8(i) => Some(*i),
        _ => None,
    }
}

/// Evaluate `ts_rank([weights,] vector, query [, normalization])` and `ts_rank_cd`.
pub(crate) fn evaluate_rank(args: &[Value]) -> Result<Value> {
    let default_weights = [0.1_f64, 0.2, 0.4, 1.0]; // {D, C, B, A}
    let (weights, doc, query, norm): ([f64; 4], &Value, &Value, i64) = match args {
        [d, q] => (default_weights, d, q, 0),
        [a0, a1, a2] => {
            if let Some(w) = extract_weights_array(a0) {
                (w, a1, a2, 0)
            } else {
                (default_weights, a0, a1, extract_norm_flag(a2).unwrap_or(0))
            }
        }
        [a0, a1, a2, a3] => {
            let w = extract_weights_array(a0).unwrap_or(default_weights);
            (w, a1, a2, extract_norm_flag(a3).unwrap_or(0))
        }
        other => {
            return Err(Error::query_execution(format!(
                "ts_rank expects 2..4 arguments, got {}",
                other.len()
            )));
        }
    };

    if matches!(doc, Value::Null) || matches!(query, Value::Null) {
        return Ok(Value::Null);
    }
    let (doc_tokens, doc_weights) = decode_doc_tokens_and_weights(doc);
    let Some(qnode) = decode_query_node(query) else {
        return Ok(Value::Float8(0.0));
    };
    if doc_tokens.is_empty() || !qnode.matches_tokens(&doc_tokens) {
        return Ok(Value::Float8(0.0));
    }

    let mut pos_terms = Vec::new();
    qnode.collect_positive_terms(&mut pos_terms);
    if pos_terms.is_empty() {
        // Pure negation match (`!fox` against `'cats'`): matched, small constant rank.
        return Ok(Value::Float8(0.1));
    }

    let idx = crate::search::Bm25Index::new();
    idx.add_document(1, &doc_tokens.join(" "));
    let query_str = pos_terms.join(" ");
    let base_bm25 = idx
        .score(&query_str, Some(1))
        .first()
        .map(|h| h.score)
        .unwrap_or(0.1)
        .max(1e-6);

    // Weight multiplier from matched lexeme labels (defaults to 1.0 when unweighted
    // with default weights so existing unweighted scores remain unchanged).
    let weight_factor = if let Some(ref w_labels) = doc_weights {
        let mut matched_sum = 0.0_f64;
        let mut matched_cnt = 0_usize;
        for (tok, label) in doc_tokens.iter().zip(w_labels.iter().chain(std::iter::repeat(&'D'))) {
            let hit = pos_terms.iter().any(|qt| tok == qt || tok.starts_with(*qt));
            if hit {
                let lw = match label {
                    'A' => weights[3],
                    'B' => weights[2],
                    'C' => weights[1],
                    _ => weights[0],
                };
                matched_sum += lw;
                matched_cnt += 1;
            }
        }
        if matched_cnt > 0 {
            matched_sum / (matched_cnt as f64)
        } else {
            weights[0]
        }
    } else if weights
        .iter()
        .zip(default_weights.iter())
        .any(|(a, b)| (a - b).abs() > f64::EPSILON)
    {
        // Unlabeled lexemes carry PostgreSQL's implicit 'D' label when custom weights are supplied.
        weights[0] / default_weights[0]
    } else {
        1.0
    };

    let mut score = base_bm25 * weight_factor;
    let doc_len = (doc_tokens.len().max(1)) as f64;
    if (norm & 1) != 0 {
        score /= 1.0 + doc_len.ln();
    }
    if (norm & 2) != 0 {
        score /= doc_len;
    }
    if (norm & 32) != 0 {
        score /= score + 1.0;
    }
    Ok(Value::Float8(score))
}

fn build_and_chain(tokens: Vec<String>) -> Option<TsQueryNode> {
    join_operands(tokens.into_iter().map(TsQueryNode::Term).collect(), TsQueryNode::And)
}

fn build_or_chain(tokens: Vec<String>) -> Option<TsQueryNode> {
    join_operands(tokens.into_iter().map(TsQueryNode::Term).collect(), TsQueryNode::Or)
}

fn build_phrase_node(tokens: Vec<String>) -> Option<TsQueryNode> {
    match tokens.len() {
        0 => None,
        1 => tokens.into_iter().next().map(TsQueryNode::Term),
        _ => {
            let items: Vec<(String, usize)> = tokens
                .into_iter()
                .enumerate()
                .map(|(idx, tok)| (tok, usize::from(idx > 0)))
                .collect();
            Some(TsQueryNode::Phrase(items))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TsqTok {
    Word { text: String, prefix: bool },
    And,
    Or,
    Not,
    Follow(usize),
    LParen,
    RParen,
}

fn lex_tsquery(input: &str) -> Result<Vec<TsqTok>> {
    let mut out = Vec::new();
    let mut chars = input.chars().peekable();
    while let Some(&ch) = chars.peek() {
        if ch.is_whitespace() {
            chars.next();
            continue;
        }
        match ch {
            '&' => {
                chars.next();
                out.push(TsqTok::And);
            }
            '|' => {
                chars.next();
                out.push(TsqTok::Or);
            }
            '!' => {
                chars.next();
                out.push(TsqTok::Not);
            }
            '(' => {
                chars.next();
                out.push(TsqTok::LParen);
            }
            ')' => {
                chars.next();
                out.push(TsqTok::RParen);
            }
            '<' => {
                chars.next();
                let mut inner = String::new();
                let mut closed = false;
                for c in chars.by_ref() {
                    if c == '>' {
                        closed = true;
                        break;
                    }
                    inner.push(c);
                }
                if !closed {
                    return Err(Error::sql_state("42601", "syntax error in tsquery: unclosed '<'"));
                }
                let dist = if inner.trim() == "-" {
                    1
                } else {
                    inner
                        .trim()
                        .parse::<usize>()
                        .ok()
                        .filter(|d| *d >= 1)
                        .ok_or_else(|| Error::sql_state("42601", format!("invalid phrase operator <{inner}>")))?
                };
                out.push(TsqTok::Follow(dist));
            }
            '\'' => {
                chars.next();
                let mut raw = String::new();
                let mut closed = false;
                while let Some(c) = chars.next() {
                    if c == '\'' {
                        if chars.peek() == Some(&'\'') {
                            chars.next();
                            raw.push('\'');
                        } else {
                            closed = true;
                            break;
                        }
                    } else if c == '\\' {
                        if let Some(esc) = chars.next() {
                            raw.push(esc);
                        }
                    } else {
                        raw.push(c);
                    }
                }
                if !closed {
                    return Err(Error::sql_state("42601", "syntax error in tsquery: unterminated quote"));
                }
                let prefix = consume_suffix_is_prefix(&mut chars);
                push_tokenized_words(&raw, prefix, &mut out);
            }
            _ => {
                let mut raw = String::new();
                while let Some(&c) = chars.peek() {
                    if c.is_whitespace() || matches!(c, '&' | '|' | '!' | '(' | ')' | '<' | ':' | '\'') {
                        break;
                    }
                    raw.push(c);
                    chars.next();
                }
                let prefix = consume_suffix_is_prefix(&mut chars);
                push_tokenized_words(&raw, prefix, &mut out);
            }
        }
    }
    Ok(out)
}

fn consume_suffix_is_prefix(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> bool {
    if chars.peek() != Some(&':') {
        return false;
    }
    chars.next();
    let mut is_prefix = false;
    while let Some(&c) = chars.peek() {
        if c == '*' {
            is_prefix = true;
            chars.next();
        } else if c.is_ascii_alphanumeric() {
            chars.next();
        } else {
            break;
        }
    }
    is_prefix
}

fn push_tokenized_words(raw: &str, prefix: bool, out: &mut Vec<TsqTok>) {
    let words = crate::search::tokenizer::tokenize(raw);
    let len = words.len();
    for (idx, w) in words.into_iter().enumerate() {
        if idx > 0 {
            out.push(TsqTok::Follow(1));
        }
        out.push(TsqTok::Word {
            text: w,
            prefix: prefix && idx + 1 == len,
        });
    }
}

fn parse_to_tsquery(input: &str) -> Result<Option<TsQueryNode>> {
    let tokens = lex_tsquery(input)?;
    if tokens.is_empty() {
        return Ok(None);
    }
    let mut pos = 0_usize;
    let node = parse_or(&tokens, &mut pos)?;
    if pos < tokens.len() {
        return Err(Error::sql_state("42601", "syntax error in tsquery"));
    }
    Ok(Some(node))
}

/// The operands of one `&` or `|` in the text of a query, joined. The operands
/// have few enough levels, and so must the whole.
fn join_parsed(
    operands: Vec<TsQueryNode>,
    operator: fn(Box<TsQueryNode>, Box<TsQueryNode>) -> TsQueryNode,
) -> Result<TsQueryNode> {
    let one = operands.len() == 1;
    let whole =
        join_operands(operands, operator).ok_or_else(|| Error::sql_state("42601", "syntax error in tsquery"))?;
    if !one && whole.json_levels() > MOST_JSON_LEVELS {
        return Err(crate::stack_guard::too_deep());
    }
    Ok(whole)
}

fn parse_or(tokens: &[TsqTok], pos: &mut usize) -> Result<TsQueryNode> {
    let mut operands = vec![parse_and(tokens, pos)?];
    while tokens.get(*pos) == Some(&TsqTok::Or) {
        *pos += 1;
        operands.push(parse_and(tokens, pos)?);
    }
    join_parsed(operands, TsQueryNode::Or)
}

fn parse_and(tokens: &[TsqTok], pos: &mut usize) -> Result<TsQueryNode> {
    let mut operands = vec![parse_not(tokens, pos)?];
    loop {
        if tokens.get(*pos) == Some(&TsqTok::And) {
            *pos += 1;
            operands.push(parse_not(tokens, pos)?);
        } else if matches!(
            tokens.get(*pos),
            Some(TsqTok::Word { .. } | TsqTok::Not | TsqTok::LParen)
        ) {
            // Adjacent words without an explicit operator (e.g. `'a b'`) act as AND.
            operands.push(parse_not(tokens, pos)?);
        } else {
            break;
        }
    }
    join_parsed(operands, TsQueryNode::And)
}

fn parse_not(tokens: &[TsqTok], pos: &mut usize) -> Result<TsQueryNode> {
    // Every bracket and every `!` comes through here.
    crate::stack_guard::check()?;
    if tokens.get(*pos) == Some(&TsqTok::Not) {
        *pos += 1;
        let negated = TsQueryNode::Not(Box::new(parse_not(tokens, pos)?));
        if negated.json_levels() > MOST_JSON_LEVELS {
            return Err(crate::stack_guard::too_deep());
        }
        return Ok(negated);
    }
    parse_phrase(tokens, pos)
}

fn parse_phrase(tokens: &[TsqTok], pos: &mut usize) -> Result<TsQueryNode> {
    let first = parse_primary(tokens, pos)?;
    let TsQueryNode::Term(first_word) = &first else {
        return Ok(first);
    };
    if !matches!(tokens.get(*pos), Some(TsqTok::Follow(_))) {
        return Ok(first);
    }
    let mut items = vec![(first_word.clone(), 0_usize)];
    while let Some(&TsqTok::Follow(dist)) = tokens.get(*pos) {
        *pos += 1;
        let next = parse_primary(tokens, pos)?;
        match next {
            TsQueryNode::Term(w) | TsQueryNode::Prefix(w) => items.push((w, dist)),
            _ => {
                return Err(Error::sql_state("42601", "phrase operator requires adjacent lexemes"));
            }
        }
    }
    Ok(TsQueryNode::Phrase(items))
}

fn parse_primary(tokens: &[TsqTok], pos: &mut usize) -> Result<TsQueryNode> {
    match tokens.get(*pos) {
        Some(TsqTok::Word { text, prefix }) => {
            *pos += 1;
            if *prefix {
                Ok(TsQueryNode::Prefix(text.clone()))
            } else {
                Ok(TsQueryNode::Term(text.clone()))
            }
        }
        Some(TsqTok::LParen) => {
            *pos += 1;
            let inner = parse_or(tokens, pos)?;
            if tokens.get(*pos) != Some(&TsqTok::RParen) {
                return Err(Error::sql_state("42601", "syntax error in tsquery: missing ')'"));
            }
            *pos += 1;
            Ok(inner)
        }
        _ => Err(Error::sql_state("42601", "syntax error in tsquery")),
    }
}

/// Parse PostgreSQL `websearch_to_tsquery` syntax (never raises syntax error:
/// `"quoted phrases"`, `or`, `-negated`, and default AND).
fn parse_websearch(input: &str) -> Option<TsQueryNode> {
    #[derive(Debug)]
    enum WsItem {
        Or,
        Node(TsQueryNode),
    }

    let mut items: Vec<WsItem> = Vec::new();
    let mut chars = input.chars().peekable();
    let mut negate_next = false;

    while let Some(&ch) = chars.peek() {
        if ch.is_whitespace() {
            chars.next();
            continue;
        }
        if ch == '-' {
            chars.next();
            negate_next = true;
            continue;
        }
        if ch == '"' {
            chars.next();
            let mut phrase_text = String::new();
            for c in chars.by_ref() {
                if c == '"' {
                    break;
                }
                phrase_text.push(c);
            }
            if let Some(mut node) = build_phrase_node(crate::search::tokenizer::tokenize(&phrase_text)) {
                if negate_next {
                    node = TsQueryNode::Not(Box::new(node));
                    negate_next = false;
                }
                items.push(WsItem::Node(node));
            } else {
                negate_next = false;
            }
            continue;
        }
        let mut word = String::new();
        while let Some(&c) = chars.peek() {
            if c.is_whitespace() || c == '"' {
                break;
            }
            word.push(c);
            chars.next();
        }
        if word.eq_ignore_ascii_case("or") && !negate_next {
            items.push(WsItem::Or);
            continue;
        }
        if let Some(mut node) = build_and_chain(crate::search::tokenizer::tokenize(&word)) {
            if negate_next {
                node = TsQueryNode::Not(Box::new(node));
                negate_next = false;
            }
            items.push(WsItem::Node(node));
        } else {
            negate_next = false;
        }
    }

    let mut or_groups: Vec<TsQueryNode> = Vec::new();
    let mut current_and: Vec<TsQueryNode> = Vec::new();
    for item in items {
        match item {
            WsItem::Or => {
                or_groups.extend(join_operands(std::mem::take(&mut current_and), TsQueryNode::And));
            }
            WsItem::Node(n) => current_and.push(n),
        }
    }
    or_groups.extend(join_operands(current_and, TsQueryNode::And));
    join_operands(or_groups, TsQueryNode::Or)
}
