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

/// Max AST depth is capped at 60 so `StoredTsQuery` JSON nesting (`1 + 2 * 60 + 3 = 124`)
/// always stays strictly below `serde_json`'s default 128-level recursion limit.
const MAX_TSQUERY_AST_DEPTH: usize = 60;
const MAX_TSQUERY_PAREN_DEPTH: usize = 16_384;

impl Drop for TsQueryNode {
    fn drop(&mut self) {
        let mut stack = Vec::new();
        match self {
            Self::Not(inner) => {
                stack.push(std::mem::replace(inner.as_mut(), Self::Term(String::new())));
            }
            Self::And(a, b) | Self::Or(a, b) => {
                stack.push(std::mem::replace(a.as_mut(), Self::Term(String::new())));
                stack.push(std::mem::replace(b.as_mut(), Self::Term(String::new())));
            }
            Self::Term(_) | Self::Prefix(_) | Self::Phrase(_) => return,
        }
        while let Some(mut node) = stack.pop() {
            match &mut node {
                Self::Not(inner) => {
                    stack.push(std::mem::replace(inner.as_mut(), Self::Term(String::new())));
                }
                Self::And(a, b) | Self::Or(a, b) => {
                    stack.push(std::mem::replace(a.as_mut(), Self::Term(String::new())));
                    stack.push(std::mem::replace(b.as_mut(), Self::Term(String::new())));
                }
                Self::Term(_) | Self::Prefix(_) | Self::Phrase(_) => {}
            }
        }
    }
}

impl TsQueryNode {
    fn collect_positive_terms<'a>(&'a self, out: &mut Vec<&'a str>) {
        let mut stack = vec![self];
        while let Some(node) = stack.pop() {
            match node {
                Self::Term(t) | Self::Prefix(t) => out.push(t.as_str()),
                Self::Phrase(items) => {
                    for (t, _) in items {
                        out.push(t.as_str());
                    }
                }
                Self::Not(_) => {}
                Self::And(a, b) | Self::Or(a, b) => {
                    stack.push(b.as_ref());
                    stack.push(a.as_ref());
                }
            }
        }
    }

    pub(crate) fn to_pg_text(&self) -> String {
        enum TextOp<'a> {
            Visit(&'a TsQueryNode),
            WrapNot { parens: bool },
            JoinAnd { wrap_lhs: bool, wrap_rhs: bool },
            JoinOr,
        }

        let mut work = vec![TextOp::Visit(self)];
        let mut out: Vec<String> = Vec::new();
        while let Some(step) = work.pop() {
            match step {
                TextOp::Visit(node) => match node {
                    Self::Term(t) => out.push(format!("'{}'", t.replace('\'', "''"))),
                    Self::Prefix(t) => out.push(format!("'{}':*", t.replace('\'', "''"))),
                    Self::Phrase(items) => {
                        let mut phrase = String::new();
                        for (idx, (tok, dist)) in items.iter().enumerate() {
                            if idx > 0 {
                                if *dist == 1 {
                                    phrase.push_str(" <-> ");
                                } else {
                                    phrase.push_str(&format!(" <{dist}> "));
                                }
                            }
                            phrase.push_str(&format!("'{}'", tok.replace('\'', "''")));
                        }
                        out.push(phrase);
                    }
                    Self::Not(inner) => {
                        let parens = matches!(inner.as_ref(), Self::And(_, _) | Self::Or(_, _));
                        work.push(TextOp::WrapNot { parens });
                        work.push(TextOp::Visit(inner.as_ref()));
                    }
                    Self::And(a, b) => {
                        let wrap_lhs = matches!(a.as_ref(), Self::Or(_, _));
                        let wrap_rhs = matches!(b.as_ref(), Self::Or(_, _));
                        work.push(TextOp::JoinAnd { wrap_lhs, wrap_rhs });
                        work.push(TextOp::Visit(b.as_ref()));
                        work.push(TextOp::Visit(a.as_ref()));
                    }
                    Self::Or(a, b) => {
                        work.push(TextOp::JoinOr);
                        work.push(TextOp::Visit(b.as_ref()));
                        work.push(TextOp::Visit(a.as_ref()));
                    }
                },
                TextOp::WrapNot { parens } => {
                    if let Some(inner) = out.pop() {
                        if parens {
                            out.push(format!("!( {inner} )"));
                        } else {
                            out.push(format!("!{inner}"));
                        }
                    }
                }
                TextOp::JoinAnd { wrap_lhs, wrap_rhs } => {
                    if let (Some(rhs), Some(lhs)) = (out.pop(), out.pop()) {
                        let lhs = if wrap_lhs { format!("( {lhs} )") } else { lhs };
                        let rhs = if wrap_rhs { format!("( {rhs} )") } else { rhs };
                        out.push(format!("{lhs} & {rhs}"));
                    }
                }
                TextOp::JoinOr => {
                    if let (Some(rhs), Some(lhs)) = (out.pop(), out.pop()) {
                        out.push(format!("{lhs} | {rhs}"));
                    }
                }
            }
        }
        out.pop().unwrap_or_default()
    }

    pub(crate) fn matches_tokens(&self, doc_tokens: &[String]) -> bool {
        enum MatchOp<'a> {
            Visit(&'a TsQueryNode),
            Invert,
            CheckAndRhs(&'a TsQueryNode),
            CheckOrRhs(&'a TsQueryNode),
        }

        let mut work = vec![MatchOp::Visit(self)];
        let mut results: Vec<bool> = Vec::new();
        while let Some(step) = work.pop() {
            match step {
                MatchOp::Visit(node) => match node {
                    Self::Term(target) => results.push(doc_tokens.iter().any(|tok| tok == target)),
                    Self::Prefix(prefix) => results.push(doc_tokens.iter().any(|tok| tok.starts_with(prefix.as_str()))),
                    Self::Phrase(items) => {
                        let matched = match items.first() {
                            None => false,
                            Some((first_tok, _)) => {
                                let mut found = false;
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
                                        found = true;
                                        break;
                                    }
                                }
                                found
                            }
                        };
                        results.push(matched);
                    }
                    Self::Not(inner) => {
                        work.push(MatchOp::Invert);
                        work.push(MatchOp::Visit(inner.as_ref()));
                    }
                    Self::And(a, b) => {
                        work.push(MatchOp::CheckAndRhs(b.as_ref()));
                        work.push(MatchOp::Visit(a.as_ref()));
                    }
                    Self::Or(a, b) => {
                        work.push(MatchOp::CheckOrRhs(b.as_ref()));
                        work.push(MatchOp::Visit(a.as_ref()));
                    }
                },
                MatchOp::Invert => {
                    if let Some(v) = results.pop() {
                        results.push(!v);
                    }
                }
                MatchOp::CheckAndRhs(rhs) => {
                    if results.pop() == Some(true) {
                        work.push(MatchOp::Visit(rhs));
                    } else {
                        results.push(false);
                    }
                }
                MatchOp::CheckOrRhs(rhs) => {
                    if results.pop() == Some(false) {
                        work.push(MatchOp::Visit(rhs));
                    } else {
                        results.push(true);
                    }
                }
            }
        }
        results.pop().unwrap_or(false)
    }
}

fn encode_query_node(node: Option<TsQueryNode>) -> Result<Value> {
    match node {
        None => Ok(Value::Json("[]".to_string())),
        Some(TsQueryNode::Term(ref single)) => {
            let json =
                serde_json::to_string(&[single]).map_err(|e| Error::query_execution(format!("tsquery encode: {e}")))?;
            Ok(Value::Json(json))
        }
        Some(tsq) => {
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

pub(crate) fn decode_query_node(v: &Value) -> Option<TsQueryNode> {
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

fn build_balanced_nodes(
    mut nodes: Vec<TsQueryNode>,
    combine: fn(Box<TsQueryNode>, Box<TsQueryNode>) -> TsQueryNode,
) -> Option<TsQueryNode> {
    if nodes.is_empty() {
        return None;
    }
    while nodes.len() > 1 {
        let mut next = Vec::with_capacity(nodes.len().div_ceil(2));
        let mut iter = nodes.into_iter();
        while let Some(lhs) = iter.next() {
            if let Some(rhs) = iter.next() {
                next.push(combine(Box::new(lhs), Box::new(rhs)));
            } else {
                next.push(lhs);
            }
        }
        nodes = next;
    }
    nodes.into_iter().next()
}

fn build_and_chain(tokens: Vec<String>) -> Option<TsQueryNode> {
    let nodes: Vec<TsQueryNode> = tokens.into_iter().map(TsQueryNode::Term).collect();
    build_balanced_nodes(nodes, TsQueryNode::And)
}

fn build_or_chain(tokens: Vec<String>) -> Option<TsQueryNode> {
    let nodes: Vec<TsQueryNode> = tokens.into_iter().map(TsQueryNode::Term).collect();
    build_balanced_nodes(nodes, TsQueryNode::Or)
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

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum TsqOp {
        LParen,
        Or,
        And,
        Not,
        Follow(usize),
    }

    impl TsqOp {
        const fn precedence(self) -> u8 {
            match self {
                Self::LParen => 0,
                Self::Or => 1,
                Self::And => 2,
                Self::Not => 3,
                Self::Follow(_) => 4,
            }
        }
    }

    fn apply_op(op: TsqOp, values: &mut Vec<(TsQueryNode, usize)>) -> Result<()> {
        match op {
            TsqOp::LParen => Err(Error::sql_state("42601", "syntax error in tsquery: missing ')'")),
            TsqOp::Not => {
                let Some((inner, depth)) = values.pop() else {
                    return Err(Error::sql_state("42601", "syntax error in tsquery"));
                };
                let next_depth = depth.saturating_add(1);
                if next_depth > MAX_TSQUERY_AST_DEPTH {
                    return Err(Error::sql_state("54001", "tsquery exceeds maximum nesting depth"));
                }
                values.push((TsQueryNode::Not(Box::new(inner)), next_depth));
                Ok(())
            }
            TsqOp::And | TsqOp::Or => {
                let (Some((rhs, rd)), Some((lhs, ld))) = (values.pop(), values.pop()) else {
                    return Err(Error::sql_state("42601", "syntax error in tsquery"));
                };
                let next_depth = ld.max(rd).saturating_add(1);
                if next_depth > MAX_TSQUERY_AST_DEPTH {
                    return Err(Error::sql_state("54001", "tsquery exceeds maximum nesting depth"));
                }
                let combined = if matches!(op, TsqOp::And) {
                    TsQueryNode::And(Box::new(lhs), Box::new(rhs))
                } else {
                    TsQueryNode::Or(Box::new(lhs), Box::new(rhs))
                };
                values.push((combined, next_depth));
                Ok(())
            }
            TsqOp::Follow(dist) => {
                let (Some((mut rhs, _)), Some((mut lhs, _))) = (values.pop(), values.pop()) else {
                    return Err(Error::sql_state("42601", "syntax error in tsquery"));
                };
                let next_tok = match &mut rhs {
                    TsQueryNode::Term(w) | TsQueryNode::Prefix(w) => std::mem::take(w),
                    _ => return Err(Error::sql_state("42601", "phrase operator requires adjacent lexemes")),
                };
                let merged = match &mut lhs {
                    TsQueryNode::Term(first_word) => {
                        TsQueryNode::Phrase(vec![(std::mem::take(first_word), 0), (next_tok, dist)])
                    }
                    TsQueryNode::Phrase(items) => {
                        let mut items = std::mem::take(items);
                        items.push((next_tok, dist));
                        TsQueryNode::Phrase(items)
                    }
                    _ => return Err(Error::sql_state("42601", "syntax error in tsquery")),
                };
                values.push((merged, 0));
                Ok(())
            }
        }
    }

    let mut values: Vec<(TsQueryNode, usize)> = Vec::new();
    let mut ops: Vec<TsqOp> = Vec::new();
    let mut pos = 0_usize;
    let mut expect_operand = true;
    let mut paren_depth = 0_usize;

    while let Some(tok) = tokens.get(pos) {
        if expect_operand {
            match tok {
                TsqTok::Word { text, prefix } => {
                    let node = if *prefix {
                        TsQueryNode::Prefix(text.clone())
                    } else {
                        TsQueryNode::Term(text.clone())
                    };
                    values.push((node, 0));
                    pos += 1;
                    expect_operand = false;
                }
                TsqTok::LParen => {
                    if paren_depth >= MAX_TSQUERY_PAREN_DEPTH {
                        return Err(Error::sql_state("54001", "tsquery exceeds maximum nesting depth"));
                    }
                    paren_depth += 1;
                    ops.push(TsqOp::LParen);
                    pos += 1;
                }
                TsqTok::Not => {
                    if matches!(ops.last(), Some(TsqOp::Follow(_))) {
                        return Err(Error::sql_state("42601", "phrase operator requires adjacent lexemes"));
                    }
                    ops.push(TsqOp::Not);
                    pos += 1;
                }
                _ => return Err(Error::sql_state("42601", "syntax error in tsquery")),
            }
        } else {
            match tok {
                TsqTok::RParen => {
                    loop {
                        match ops.pop() {
                            Some(TsqOp::LParen) => {
                                paren_depth = paren_depth.saturating_sub(1);
                                break;
                            }
                            Some(op) => apply_op(op, &mut values)?,
                            None => return Err(Error::sql_state("42601", "syntax error in tsquery")),
                        }
                    }
                    pos += 1;
                }
                TsqTok::Or => {
                    while let Some(&top) = ops.last() {
                        if top.precedence() >= TsqOp::Or.precedence() {
                            ops.pop();
                            apply_op(top, &mut values)?;
                        } else {
                            break;
                        }
                    }
                    ops.push(TsqOp::Or);
                    pos += 1;
                    expect_operand = true;
                }
                TsqTok::And => {
                    while let Some(&top) = ops.last() {
                        if top.precedence() >= TsqOp::And.precedence() {
                            ops.pop();
                            apply_op(top, &mut values)?;
                        } else {
                            break;
                        }
                    }
                    ops.push(TsqOp::And);
                    pos += 1;
                    expect_operand = true;
                }
                TsqTok::Word { .. } | TsqTok::Not | TsqTok::LParen => {
                    // Adjacent words without an explicit operator (e.g. `'a b'`) act as AND.
                    while let Some(&top) = ops.last() {
                        if top.precedence() >= TsqOp::And.precedence() {
                            ops.pop();
                            apply_op(top, &mut values)?;
                        } else {
                            break;
                        }
                    }
                    ops.push(TsqOp::And);
                    expect_operand = true;
                }
                TsqTok::Follow(dist) => {
                    if !matches!(values.last(), Some((TsQueryNode::Term(_) | TsQueryNode::Phrase(_), _))) {
                        return Err(Error::sql_state("42601", "syntax error in tsquery"));
                    }
                    while let Some(&top) = ops.last() {
                        if matches!(top, TsqOp::Follow(_)) {
                            ops.pop();
                            apply_op(top, &mut values)?;
                        } else {
                            break;
                        }
                    }
                    ops.push(TsqOp::Follow(*dist));
                    pos += 1;
                    expect_operand = true;
                }
            }
        }
    }

    if expect_operand {
        return Err(Error::sql_state("42601", "syntax error in tsquery"));
    }

    while let Some(op) = ops.pop() {
        apply_op(op, &mut values)?;
    }

    if values.len() != 1 {
        return Err(Error::sql_state("42601", "syntax error in tsquery"));
    }
    Ok(values.pop().map(|(node, _)| node))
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
                if !current_and.is_empty() {
                    if let Some(group) = build_balanced_nodes(std::mem::take(&mut current_and), TsQueryNode::And) {
                        or_groups.push(group);
                    }
                }
            }
            WsItem::Node(n) => current_and.push(n),
        }
    }
    if !current_and.is_empty() {
        if let Some(group) = build_balanced_nodes(current_and, TsQueryNode::And) {
            or_groups.push(group);
        }
    }
    build_balanced_nodes(or_groups, TsQueryNode::Or)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn deep_parenthesized_to_tsquery_succeeds_on_2mib_stack() {
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let deep = format!("{}a{}", "(".repeat(2000), ")".repeat(2000));
                let parsed = parse_to_tsquery(&deep).expect("2000 parens should parse").expect("non-empty");
                assert_eq!(parsed, TsQueryNode::Term("a".to_string()));
                assert!(parsed.matches_tokens(&["a".to_string()]));
                assert_eq!(parsed.to_pg_text(), "'a'");

                // Deep boolean chains and negations should fail cleanly with 54001 instead of crashing.
                let deep_not = format!("{}a", "!".repeat(2000));
                let err_not = parse_to_tsquery(&deep_not).expect_err("2000 negations must return 54001");
                assert!(err_not.to_string().contains("54001") || err_not.to_string().contains("nesting depth"));

                let deep_and = format!("{}a", "a & ".repeat(2000));
                let err_and = parse_to_tsquery(&deep_and).expect_err("2000 ANDs must return 54001");
                assert!(err_and.to_string().contains("54001") || err_and.to_string().contains("nesting depth"));

                // Large plainto_tsquery / websearch_to_tsquery should produce balanced trees that round-trip JSON.
                let many_words = "word ".repeat(1000);
                let plain = build_and_chain(crate::search::tokenizer::tokenize(&many_words)).expect("plain");
                let encoded = encode_query_node(Some(plain)).expect("encode");
                assert!(decode_query_node(&encoded).is_some());
            })
            .expect("spawn 2MiB thread");
        handle.join().expect("2MiB thread completed without stack overflow");
    }

    #[test]
    fn tsquery_ast_depth_limit_60_roundtrips_json_and_rejects_61() {
        let doc = Value::Json(r#"["a"]"#.to_string());

        // Depth 55 (55 `&` operators) and boundary depth 60 must parse, JSON-roundtrip, and match `true`.
        for ops in [55usize, 60usize] {
            let q = format!("a{}", " & a".repeat(ops));
            let parsed = parse_to_tsquery(&q).expect("depth <= 60 should parse");
            let encoded = encode_query_node(parsed).expect("depth <= 60 should encode");
            assert!(decode_query_node(&encoded).is_some(), "depth {ops} must decode from JSON");
            let matched = evaluate_match(&doc, &encoded).expect("evaluate_match");
            assert_eq!(matched, Value::Boolean(true), "depth {ops} @@ match must be true");
        }

        // Depth 61 (`&` and `!`) must reject cleanly with SQLSTATE 54001.
        let over_and = format!("a{}", " & a".repeat(61));
        let err_and = parse_to_tsquery(&over_and).expect_err("depth 61 AND must reject");
        assert_eq!(err_and.raised_sqlstate(), Some("54001"));

        let ok_not = format!("{}a", "!".repeat(60));
        assert!(parse_to_tsquery(&ok_not).is_ok(), "depth 60 NOT must parse");
        let over_not = format!("{}a", "!".repeat(61));
        let err_not = parse_to_tsquery(&over_not).expect_err("depth 61 NOT must reject");
        assert_eq!(err_not.raised_sqlstate(), Some("54001"));
    }
}
