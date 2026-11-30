//! SQL table function `hdb_hybrid_search(table, text_col, vec_col, query, k)`.
//!
//! Fuses BM25 full-text scoring on `text_col` with vector similarity on `vec_col`
//! via Reciprocal Rank Fusion (`k = 60`), enforcing both indexes, caller `SELECT`
//! privileges, and row-level security policies.

use crate::privileges::gate::{Gate, RequiredColumns};
use crate::search::bm25::Bm25Index;
use crate::search::reranker::{rrf_fuse, RrfParams};
use crate::sql::{Evaluator, LogicalExpr};
use crate::storage::StorageEngine;
use crate::{Column, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};
use std::collections::HashMap;
use std::sync::Arc;

pub const HYBRID_SEARCH_FN: &str = "hdb_hybrid_search";

/// True if `name` (lowercase) is `hdb_hybrid_search`.
pub fn is_hybrid_search_function(name: &str) -> bool {
    name == HYBRID_SEARCH_FN
}

/// Output schema of `hdb_hybrid_search`.
pub fn schema(name: &str, alias: Option<&str>) -> Option<Schema> {
    if name != HYBRID_SEARCH_FN {
        return None;
    }
    let cols = [
        ("doc_id", DataType::Text),
        ("rrf_score", DataType::Float8),
        ("bm25_score", DataType::Float8),
        ("vector_distance", DataType::Float8),
        ("content", DataType::Text),
    ];
    Some(Schema::new(
        cols.into_iter()
            .map(|(n, dt)| {
                let c = Column::new(n, dt);
                match alias {
                    Some(a) => c.with_source_table(a),
                    None => c,
                }
            })
            .collect(),
    ))
}

fn eval_arg(expr: &LogicalExpr, params: &[Value]) -> Result<Value> {
    let empty_schema = Arc::new(Schema::new(Vec::new()));
    let eval = Evaluator::with_parameters(empty_schema, params.to_vec());
    eval.evaluate(expr, &Tuple::new(Vec::new()))
}

fn text_arg(pos: usize, args: &[LogicalExpr], params: &[Value], label: &str) -> Result<String> {
    let expr = args.get(pos).ok_or_else(|| {
        Error::query_execution(format!(
            "hdb_hybrid_search requires 5 arguments (table, text_col, vec_col, query, k): missing {label}"
        ))
    })?;
    match eval_arg(expr, params)? {
        Value::String(s) => Ok(s),
        other => Err(Error::query_execution(format!(
            "hdb_hybrid_search argument '{label}' must be text, got {other:?}"
        ))),
    }
}

fn usize_arg(pos: usize, args: &[LogicalExpr], params: &[Value], label: &str) -> Result<usize> {
    let expr = args.get(pos).ok_or_else(|| {
        Error::query_execution(format!(
            "hdb_hybrid_search requires 5 arguments (table, text_col, vec_col, query, k): missing {label}"
        ))
    })?;
    let n = match eval_arg(expr, params)? {
        Value::Int2(v) => i64::from(v),
        Value::Int4(v) => i64::from(v),
        Value::Int8(v) => v,
        other => {
            return Err(Error::query_execution(format!(
                "hdb_hybrid_search argument '{label}' must be integer, got {other:?}"
            )))
        }
    };
    if n <= 0 {
        return Ok(0);
    }
    Ok(n as usize)
}

/// Execute `hdb_hybrid_search(table, text_col, vec_col, query, k)` against `storage`.
pub fn execute(storage: Option<&StorageEngine>, args: &[LogicalExpr], params: &[Value]) -> Result<Vec<Tuple>> {
    if args.len() != 5 {
        return Err(Error::query_execution(
            "hdb_hybrid_search requires exactly 5 arguments: hdb_hybrid_search(table, text_col, vec_col, query, k)",
        ));
    }
    let storage = storage.ok_or_else(|| Error::query_execution("hdb_hybrid_search requires an open database"))?;

    let raw_table = text_arg(0, args, params, "table")?;
    let text_col = text_arg(1, args, params, "text_col")?;
    let vec_col = text_arg(2, args, params, "vec_col")?;
    let query_text = text_arg(3, args, params, "query")?;
    let k = usize_arg(4, args, params, "k")?;

    let table_key = {
        let trimmed = raw_table.trim();
        if let Some(stripped) = trimmed.strip_prefix("public.") {
            stripped.to_string()
        } else {
            trimmed.to_string()
        }
    };

    // Enforce caller SELECT privilege BEFORE revealing metadata or index state (fail-closed).
    if let Some(gate) = Gate::current(storage)? {
        gate.require_relation(&table_key, "SELECT", &RequiredColumns::AllColumns)?;
    }

    let table_schema = storage.catalog().get_table_schema(&table_key)?;
    let text_idx = table_schema
        .columns
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(&text_col))
        .ok_or_else(|| {
            Error::query_execution(format!(
                "hdb_hybrid_search: column '{text_col}' does not exist on table '{raw_table}'"
            ))
        })?;
    let vec_idx = table_schema
        .columns
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(&vec_col))
        .ok_or_else(|| {
            Error::query_execution(format!(
                "hdb_hybrid_search: column '{vec_col}' does not exist on table '{raw_table}'"
            ))
        })?;

    // Verify BOTH a vector index on `vec_col` AND a text index on `text_col` exist!
    let vec_indexes = storage.vector_indexes().find_indexes(&table_key, &vec_col);
    let persisted_defs = storage.catalog().list_index_definitions()?;
    let has_vec_index = !vec_indexes.is_empty()
        || persisted_defs.iter().any(|(_, def)| {
            def.table_name.eq_ignore_ascii_case(&table_key)
                && def.column_name.eq_ignore_ascii_case(&vec_col)
                && matches!(def.index_type.as_deref(), Some("hnsw" | "hnsw_pq" | "persistent_hnsw"))
        });
    if !has_vec_index {
        return Err(Error::sql_state(
            "55000",
            format!("hdb_hybrid_search requires a vector index on '{raw_table}.{vec_col}'"),
        ));
    }

    let has_text_index = persisted_defs.iter().any(|(_, def)| {
        def.table_name.eq_ignore_ascii_case(&table_key)
            && def
                .column_name
                .split(',')
                .any(|c| c.trim().eq_ignore_ascii_case(&text_col))
            && matches!(def.index_type.as_deref(), Some("gin" | "bm25" | "fulltext" | "gist"))
    });
    if !has_text_index {
        return Err(Error::sql_state(
            "55000",
            format!("hdb_hybrid_search requires a text index (USING gin or bm25) on '{raw_table}.{text_col}'"),
        ));
    }

    let ai_rt = crate::ai::AiRuntime::current()
        .or_else(|| storage.ai_runtime())
        .ok_or_else(|| {
            Error::sql_state(
                "0A000",
                "AI embedding provider is not configured; set [ai] default_embedding and [ai.provider.<name>]",
            )
        })?;
    let query_vec = ai_rt.embed_one(&query_text, None)?;

    if k == 0 {
        return Ok(Vec::new());
    }

    let pk_idx = table_schema.columns.iter().position(|c| c.primary_key);
    let rls_pred = EmbeddedDatabase::storage_rls_select_predicate(storage, &table_key, None)?;
    let rls_eval = Evaluator::with_parameters(Arc::new(table_schema.clone()), params.to_vec());

    let metric = vec_indexes
        .first()
        .and_then(|name| storage.vector_indexes().get_metadata(name).ok())
        .map(|m| m.distance_metric())
        .unwrap_or(crate::vector::DistanceMetric::Cosine);

    let scanned = storage.scan_table_with_schema(&table_key, &table_schema)?;
    let bm25 = Bm25Index::new();
    struct VisibleDoc {
        doc_id: String,
        body: String,
        vec_dist: Option<f64>,
    }
    let mut docs_by_slot: Vec<VisibleDoc> = Vec::new();
    let mut vec_candidates: Vec<(u64, f64)> = Vec::new();

    for (pos, tuple) in scanned.into_iter().enumerate() {
        if let Some(pred) = &rls_pred {
            match rls_eval.evaluate(pred, &tuple)? {
                Value::Boolean(true) => {}
                Value::Boolean(false) | Value::Null => continue,
                other => {
                    return Err(Error::query_execution(format!(
                        "RLS policy predicate must evaluate to boolean, got {other:?}"
                    )));
                }
            }
        }

        let doc_id = match pk_idx.and_then(|i| tuple.values.get(i)) {
            Some(Value::String(s)) => s.clone(),
            Some(v) if !matches!(v, Value::Null) => v.to_string(),
            _ => tuple.row_id.map_or_else(|| format!("row_{pos}"), |rid| rid.to_string()),
        };

        let slot = docs_by_slot.len() as u64;
        let body = match tuple.values.get(text_idx) {
            Some(Value::String(s)) => s.clone(),
            _ => String::new(),
        };
        if !body.is_empty() {
            bm25.add_document(slot, &body);
        }

        let vec_dist = match tuple.values.get(vec_idx) {
            Some(Value::Vector(v)) if v.len() == query_vec.len() => {
                let d = match metric {
                    crate::vector::DistanceMetric::Cosine => crate::vector::cosine_distance(v, &query_vec),
                    crate::vector::DistanceMetric::L2 => crate::vector::l2_distance(v, &query_vec),
                    crate::vector::DistanceMetric::InnerProduct => crate::vector::inner_product_distance(v, &query_vec),
                };
                vec_candidates.push((slot, f64::from(d)));
                Some(f64::from(d))
            }
            _ => None,
        };

        docs_by_slot.push(VisibleDoc { doc_id, body, vec_dist });
    }

    let pool_limit = k.saturating_mul(4).max(32);
    let bm25_hits = bm25.score(&query_text, Some(pool_limit));
    let bm25_map: HashMap<u64, f64> = bm25_hits.iter().map(|h| (h.doc_id, h.score)).collect();
    let bm25_ranked: Vec<u64> = bm25_hits.into_iter().map(|h| h.doc_id).collect();

    vec_candidates.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
    vec_candidates.truncate(pool_limit);
    let vec_ranked: Vec<u64> = vec_candidates.iter().map(|(slot, _)| *slot).collect();

    let fused = rrf_fuse(&[bm25_ranked, vec_ranked], RrfParams { k: 60.0 });
    let mut out = Vec::with_capacity(k.min(fused.len()));
    for (slot, rrf_score) in fused.into_iter().take(k) {
        if let Some(doc) = docs_by_slot.get(slot as usize) {
            let bm25_val = bm25_map.get(&slot).copied().unwrap_or(0.0);
            let dist_val = doc.vec_dist.map_or(Value::Null, Value::Float8);
            out.push(Tuple::new(vec![
                Value::String(doc.doc_id.clone()),
                Value::Float8(rrf_score),
                Value::Float8(bm25_val),
                dist_val,
                Value::String(doc.body.clone()),
            ]));
        }
    }
    Ok(out)
}
