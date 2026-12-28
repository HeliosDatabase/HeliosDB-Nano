#![forbid(unsafe_code)]
//! `OADS-004` CtxQL: KV-prefix-stable, token-budgeted context compilation over live tables.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::core::error::OadsError;
use super::util::{current_scn, oci_digest, query_on_branch, tokenize_ascii};
use crate::api::models::data::value_to_json;
use crate::EmbeddedDatabase;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextTier {
    Pinned = 0,
    Exact = 1,
    Ranked = 2,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextChunk {
    pub id: String,
    pub table: String,
    pub pk: String,
    pub scn: u64,
    pub tier: ContextTier,
    pub tokens: usize,
    pub utility_score: f64,
    pub citation: String,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PinnedChunkInput {
    pub id: String,
    #[serde(default = "default_pinned_table")]
    pub table: String,
    #[serde(default)]
    pub pk: String,
    pub content: String,
    #[serde(default)]
    pub tokens: Option<usize>,
}

fn default_pinned_table() -> String {
    "pinned".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct ContextCompileRequest {
    pub query: String,
    pub budget_tokens: usize,
    #[serde(default = "default_true")]
    pub kv_prefix_stable: bool,
    #[serde(default = "default_main")]
    pub branch: String,
    #[serde(default)]
    pub tables: Vec<String>,
    #[serde(default)]
    pub pinned_chunks: Vec<PinnedChunkInput>,
    #[serde(default)]
    pub delta_since_scn: Option<u64>,
    #[serde(default)]
    pub vector_index: Option<String>,
    #[serde(default)]
    pub query_vector: Option<Vec<f32>>,
    #[serde(default)]
    pub bm25_index: Option<String>,
}

fn default_true() -> bool {
    true
}

fn default_main() -> String {
    "main".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompiledContext {
    pub query: String,
    pub branch: String,
    pub scn: u64,
    pub total_tokens: usize,
    pub budget_tokens: usize,
    pub kv_prefix_stable: bool,
    pub prefix_hash_chunks: usize,
    pub kv_prefix_hash: String,
    pub truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_since_scn: Option<u64>,
    pub chunks: Vec<ContextChunk>,
}

fn estimate_tokens(text: &str) -> usize {
    text.split_whitespace().count().max(1)
}

/// Compile a deterministic, KV-prefix-stable context from live database rows within `budget_tokens`.
pub fn compile_context(db: &EmbeddedDatabase, req: &ContextCompileRequest) -> Result<CompiledContext, OadsError> {
    let scn = current_scn(db);
    let q_tokens: BTreeSet<String> = tokenize_ascii(&req.query).into_iter().collect();

    let mut pinned = Vec::new();
    let mut exact = Vec::new();
    let mut ranked = Vec::new();

    for p in &req.pinned_chunks {
        let tokens = p.tokens.unwrap_or_else(|| estimate_tokens(&p.content));
        let pk = if p.pk.is_empty() { p.id.clone() } else { p.pk.clone() };
        pinned.push(ContextChunk {
            id: p.id.clone(),
            table: p.table.clone(),
            pk: pk.clone(),
            scn,
            tier: ContextTier::Pinned,
            tokens,
            utility_score: 1.0,
            citation: format!("[hdb:{}:{}@scn={scn}]", p.table, pk),
            content: p.content.clone(),
        });
    }

    // Skip table scan if delta_since_scn is already at or ahead of current SCN.
    let skip_scan = req.delta_since_scn.is_some_and(|since| scn <= since);
    if !skip_scan {
        let scan_res: Result<(), OadsError> = db
            .with_request_branch_scope(&req.branch, || -> crate::Result<Result<(), OadsError>> {
                let candidate_tables: Vec<String> = if req.tables.is_empty() {
                    db.storage
                        .catalog()
                        .list_tables()
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|t| {
                            !crate::api::internal_tables::is_hidden_table(t)
                                && !crate::api::internal_tables::view_reads_private_table(db, t)
                                && !t.starts_with("_helios_mcp_")
                        })
                        .take(16)
                        .collect()
                } else {
                    req.tables.clone()
                };

                for table in candidate_tables {
                    if crate::api::internal_tables::is_hidden_table(&table)
                        || crate::api::internal_tables::view_reads_private_table(db, &table)
                        || table.starts_with("_helios_mcp_")
                    {
                        if !req.tables.is_empty() {
                            return Ok(Err(OadsError::PermissionDenied(format!(
                                "access to internal or private relation '{table}' is denied"
                            ))));
                        }
                        continue;
                    }
                    if !super::util::is_safe_ident(&table) {
                        continue;
                    }
                    let qtbl = crate::storage::dump::sql_text::quote_table_name(&table);
                    let sql = format!("SELECT * FROM {qtbl} LIMIT 64");
                    let Ok((cols, rows)) = query_on_branch(db, &req.branch, &sql, true) else {
                        continue;
                    };
                    for (idx, tuple) in rows.iter().enumerate() {
                        let mut pairs = Vec::with_capacity(tuple.values.len());
                        let mut pk = idx.to_string();
                        for (ci, v) in tuple.values.iter().enumerate() {
                            let cname = cols.get(ci).map(String::as_str).unwrap_or("col");
                            let jv = value_to_json(v);
                            if ci == 0 {
                                pk = match &jv {
                                    serde_json::Value::String(s) => s.clone(),
                                    other => other.to_string(),
                                };
                            }
                            pairs.push(format!("{cname}={jv}"));
                        }
                        let content = pairs.join(", ");
                        let row_tokens: BTreeSet<String> = tokenize_ascii(&content).into_iter().collect();
                        let overlap = if q_tokens.is_empty() {
                            0usize
                        } else {
                            q_tokens.intersection(&row_tokens).count()
                        };
                        let (tier, score) = if !q_tokens.is_empty() && overlap == q_tokens.len() {
                            (ContextTier::Exact, 1.0 + overlap as f64)
                        } else {
                            let base = if q_tokens.is_empty() {
                                0.5
                            } else {
                                (overlap as f64) / (q_tokens.len() as f64)
                            };
                            (ContextTier::Ranked, base.max(0.05))
                        };
                        let tokens = estimate_tokens(&content);
                        let chunk = ContextChunk {
                            id: format!("{table}:{pk}"),
                            table: table.clone(),
                            pk: pk.clone(),
                            scn,
                            tier,
                            tokens,
                            utility_score: score,
                            citation: format!("[hdb:{table}:{pk}@scn={scn}]"),
                            content,
                        };
                        match tier {
                            ContextTier::Exact => exact.push(chunk),
                            ContextTier::Ranked => ranked.push(chunk),
                            ContextTier::Pinned => pinned.push(chunk),
                        }
                    }
                }
                Ok(Ok(()))
            })
            .map_err(|e| OadsError::InvalidSyntax(e.to_string()))?;
        scan_res?;
    }

    // Optional hybrid vector + BM25 retrieval folded into the Ranked knapsack tier.
    if let (Some(ref idx_name), Some(ref qvec)) = (&req.vector_index, &req.query_vector) {
        if crate::api::internal_tables::is_hidden_table(idx_name) {
            return Err(OadsError::PermissionDenied(format!(
                "access to internal vector index '{idx_name}' is denied"
            )));
        }
        if let Ok(hits) = db.storage.vector_indexes().search(idx_name, qvec, 16) {
            for (doc_id, score) in hits {
                let content = format!("vector_hit index={idx_name} doc_id={doc_id} score={score:.4}");
                ranked.push(ContextChunk {
                    id: format!("vec:{idx_name}:{doc_id}"),
                    table: idx_name.clone(),
                    pk: doc_id.to_string(),
                    scn,
                    tier: ContextTier::Ranked,
                    tokens: estimate_tokens(&content),
                    utility_score: f64::from(score).max(0.05),
                    citation: format!("[hdb:vec:{idx_name}:{doc_id}@scn={scn}]"),
                    content,
                });
            }
        }
    }
    #[cfg(feature = "mcp-endpoint")]
    if let Some(ref bm25_name) = req.bm25_index {
        if crate::api::internal_tables::is_hidden_table(bm25_name) {
            return Err(OadsError::PermissionDenied(format!(
                "access to internal bm25 index '{bm25_name}' is denied"
            )));
        }
        if let Some(idx) = crate::mcp::tools::BM25_INDEXES.get(bm25_name) {
            for hit in crate::search::hybrid::bm25_hits(idx.value(), &req.query, Some(16)) {
                let content = format!(
                    "bm25_hit index={bm25_name} doc_id={} score={:.4}",
                    hit.doc_id, hit.score
                );
                ranked.push(ContextChunk {
                    id: format!("bm25:{bm25_name}:{}", hit.doc_id),
                    table: bm25_name.clone(),
                    pk: hit.doc_id.to_string(),
                    scn,
                    tier: ContextTier::Ranked,
                    tokens: estimate_tokens(&content),
                    utility_score: f64::from(hit.score).max(0.05),
                    citation: format!("[hdb:bm25:{bm25_name}:{}@scn={scn}]", hit.doc_id),
                    content,
                });
            }
        }
    }

    pinned.sort_by(|a, b| a.id.cmp(&b.id));
    exact.sort_by(|a, b| a.id.cmp(&b.id));
    ranked.sort_by(|a, b| {
        let da = a.utility_score / (a.tokens.max(1) as f64);
        let db_val = b.utility_score / (b.tokens.max(1) as f64);
        db_val.total_cmp(&da).then_with(|| a.id.cmp(&b.id))
    });

    let mut selected = Vec::new();
    let mut used = 0usize;
    let mut truncated = false;

    for chunk in pinned {
        if used.saturating_add(chunk.tokens) > req.budget_tokens {
            return Err(OadsError::TokenBudgetExceeded(format!(
                "pinned tokens ({}) exceed budget ({})",
                used.saturating_add(chunk.tokens),
                req.budget_tokens
            )));
        }
        used = used.saturating_add(chunk.tokens);
        selected.push(chunk);
    }
    let prefix_hash_chunks = selected.len();

    for chunk in exact {
        if used.saturating_add(chunk.tokens) <= req.budget_tokens {
            used = used.saturating_add(chunk.tokens);
            selected.push(chunk);
        } else {
            truncated = true;
        }
    }
    for chunk in ranked {
        if used.saturating_add(chunk.tokens) <= req.budget_tokens {
            used = used.saturating_add(chunk.tokens);
            selected.push(chunk);
        } else {
            truncated = true;
        }
    }

    if req.kv_prefix_stable {
        selected.sort_by(|a, b| a.tier.cmp(&b.tier).then_with(|| a.id.cmp(&b.id)));
    }
    let prefix_payload: String = selected
        .iter()
        .map(|c| format!("{}|{}|{}", c.id, c.citation, c.content))
        .collect::<Vec<_>>()
        .join("\n");
    let kv_prefix_hash = oci_digest(prefix_payload.as_bytes());

    Ok(CompiledContext {
        query: req.query.clone(),
        branch: req.branch.clone(),
        scn,
        total_tokens: used,
        budget_tokens: req.budget_tokens,
        kv_prefix_stable: req.kv_prefix_stable,
        prefix_hash_chunks,
        kv_prefix_hash,
        truncated,
        delta_since_scn: req.delta_since_scn,
        chunks: selected,
    })
}

/// Parse `COMPILE CONTEXT '<query>' BUDGET <n> [TOKENS] [KV_PREFIX_STABLE] [DELTA SINCE @<scn>]`.
pub fn try_execute_sql(db: &EmbeddedDatabase, sql: &str) -> Option<crate::Result<(Vec<String>, Vec<crate::Tuple>)>> {
    use crate::{Tuple, Value};
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if !crate::starts_with_icase(trimmed, "COMPILE CONTEXT ") {
        return None;
    }
    let after = trimmed.get(16..).unwrap_or("").trim();
    let (query, rest) = if let Some(stripped) = after.strip_prefix('\'') {
        let Some(end_q) = stripped.find('\'') else {
            return Some(Err(crate::Error::from(OadsError::InvalidSyntax(
                "unterminated query string in COMPILE CONTEXT".into(),
            ))));
        };
        (
            stripped.get(..end_q).unwrap_or("").to_string(),
            stripped.get(end_q + 1..).unwrap_or("").trim(),
        )
    } else {
        let mut split = after.split_ascii_whitespace();
        let q = split.next().unwrap_or("").to_string();
        (
            q,
            after.get(after.find(' ').unwrap_or(after.len())..).unwrap_or("").trim(),
        )
    };
    let toks: Vec<&str> = rest.split_ascii_whitespace().collect();
    let Some(b_idx) = toks.iter().position(|t| t.eq_ignore_ascii_case("BUDGET")) else {
        return Some(Err(crate::Error::from(OadsError::InvalidSyntax(
            "expected BUDGET <n> TOKENS".into(),
        ))));
    };
    let Some(budget) = toks.get(b_idx + 1).and_then(|s| s.parse::<usize>().ok()) else {
        return Some(Err(crate::Error::from(OadsError::InvalidSyntax(
            "invalid BUDGET token count".into(),
        ))));
    };
    let kv_prefix_stable = toks.iter().any(|t| t.eq_ignore_ascii_case("KV_PREFIX_STABLE"));
    let delta_since_scn = toks
        .iter()
        .position(|t| t.eq_ignore_ascii_case("SINCE"))
        .and_then(|i| toks.get(i + 1))
        .and_then(|s| s.trim_start_matches('@').parse::<u64>().ok());

    let branch = db
        .storage
        .active_branch()
        .map(|b| b.name.clone())
        .unwrap_or_else(|| "main".into());
    let req = ContextCompileRequest {
        query,
        budget_tokens: budget,
        kv_prefix_stable,
        branch,
        tables: Vec::new(),
        pinned_chunks: Vec::new(),
        delta_since_scn,
        vector_index: None,
        query_vector: None,
        bm25_index: None,
    };
    Some(
        compile_context(db, &req)
            .map(|c| {
                let json = serde_json::to_string(&c).unwrap_or_default();
                (
                    vec![
                        "total_tokens".into(),
                        "budget_tokens".into(),
                        "kv_prefix_hash".into(),
                        "chunk_count".into(),
                        "context_json".into(),
                    ],
                    vec![Tuple {
                        values: vec![
                            Value::Int8(c.total_tokens as i64),
                            Value::Int8(c.budget_tokens as i64),
                            Value::String(c.kv_prefix_hash),
                            Value::Int8(c.chunks.len() as i64),
                            Value::String(json),
                        ],
                        row_id: None,
                        branch_id: None,
                    }],
                )
            })
            .map_err(crate::Error::from),
    )
}
