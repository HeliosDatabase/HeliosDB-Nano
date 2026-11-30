//! Durable SQL-backed implementations for the 6 RAG and graph MCP tools.
//!
//! When an `EmbeddedDatabase` is attached, BM25 documents (`heliosdb_bm25_index`,
//! `heliosdb_embed_and_store`, `heliosdb_hybrid_search`) and graph edges
//! (`heliosdb_graph_add_edge`, `heliosdb_graph_traverse`, `heliosdb_graph_path`)
//! live in SQL tables (`_helios_mcp_bm25_docs`, `_helios_mcp_graph_edges`)
//! accessed through the caller's governed session. Data therefore survives
//! database restarts, stays isolated per database and per branch, and obeys
//! role grants, statement-class policies, and row-level security.

use serde::Deserialize;
use serde_json::{json, Value as JsonValue};

use crate::graph::{
    sql as graph_sql,
    storage::{Edge, GraphStore},
};
use crate::search::{hybrid::bm25_hits, hybrid_search, Bm25Index, FusionMethod, ScoredHit};
use crate::{EmbeddedDatabase, Value};

use super::governed::{self, GovError};
use super::tools::ToolOutcome;

pub const BM25_DOCS_TABLE: &str = "_helios_mcp_bm25_docs";
pub const GRAPH_EDGES_TABLE: &str = "_helios_mcp_graph_edges";

const CREATE_BM25_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS _helios_mcp_bm25_docs (\
    doc_key TEXT PRIMARY KEY, \
    index_name TEXT NOT NULL, \
    doc_id BIGINT NOT NULL, \
    owner_role TEXT NOT NULL, \
    body TEXT NOT NULL\
)";

const CREATE_GRAPH_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS _helios_mcp_graph_edges (\
    edge_id TEXT PRIMARY KEY, \
    src_node TEXT NOT NULL, \
    dst_node TEXT NOT NULL, \
    edge_label TEXT NOT NULL, \
    weight DOUBLE PRECISION NOT NULL, \
    owner_role TEXT NOT NULL\
)";

/// Pre-create the durable MCP backing tables on the current branch (default
/// `main`) so roles without `CREATE` schema rights can be granted `SELECT`,
/// `INSERT`, `UPDATE`, `DELETE` and optional RLS policies on them.
///
/// # Errors
/// Returns an engine error if DDL execution fails.
pub fn bootstrap_durable_tables(db: &EmbeddedDatabase) -> crate::Result<()> {
    db.with_request_branch_scope("main", || {
        db.execute(CREATE_BM25_TABLE_SQL)?;
        db.execute(CREATE_GRAPH_TABLE_SQL)?;
        Ok(())
    })
}

fn validate_logical_name(kind: &str, name: &str) -> Result<String, GovError> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':'))
    {
        return Err(GovError {
            code: "invalid_input",
            sqlstate: "22023",
            message: format!("invalid {kind}"),
        });
    }
    Ok(trimmed.to_string())
}

fn ensure_table(db: &EmbeddedDatabase, branch: Option<&str>, table: &str, ddl: &str) -> crate::Result<()> {
    let target_branch = super::principal::resolve_branch(db, branch)?;
    let exists = db.with_request_branch_scope(&target_branch, || {
        Ok(db.storage.catalog().get_table_schema(table).is_ok())
    })?;
    if exists {
        return Ok(());
    }
    super::principal::execute_sql_in_context(db, branch, ddl).map(|_| ())
}

fn active_role_label() -> String {
    super::principal::current()
        .and_then(|s| s.role().map(str::to_string))
        .or_else(|| crate::privileges::request::account().map(|a| a.to_string()))
        .unwrap_or_else(|| "heliosdb".to_string())
}

#[derive(Debug, Deserialize)]
struct Bm25IndexInput {
    name: String,
    documents: Vec<Bm25Doc>,
    #[serde(default)]
    branch: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Bm25Doc {
    doc_id: i64,
    text: String,
}

#[derive(Debug, Deserialize)]
struct HybridInput {
    index_name: String,
    query_text: String,
    #[serde(default)]
    vector_hits: Vec<HybridVecHit>,
    #[serde(default = "default_fusion")]
    fusion: String,
    #[serde(default = "default_lambda")]
    lambda: f64,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    branch: Option<String>,
}

#[derive(Debug, Deserialize)]
struct HybridVecHit {
    doc_id: u64,
    score: f64,
    #[serde(default)]
    vector: Option<Vec<f32>>,
}

#[derive(Debug, Deserialize)]
struct EmbedAndStoreInput {
    index_name: String,
    doc_id: i64,
    text: String,
    #[serde(default)]
    branch: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GraphAddEdgeInput {
    from: String,
    to: String,
    #[serde(default = "default_edge_label")]
    label: String,
    #[serde(default = "default_edge_weight")]
    weight: f64,
    #[serde(default)]
    branch: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GraphTraverseInput {
    start: String,
    #[serde(default)]
    edge_label: Option<String>,
    #[serde(default = "default_direction")]
    direction: String,
    #[serde(default = "default_depth")]
    depth: usize,
    #[serde(default)]
    branch: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GraphPathInput {
    from: String,
    to: String,
    #[serde(default = "default_algorithm")]
    algorithm: String,
    #[serde(default = "default_direction")]
    direction: String,
    #[serde(default)]
    edge_label: Option<String>,
    #[serde(default)]
    branch: Option<String>,
}

fn default_fusion() -> String {
    "rrf".to_string()
}
fn default_lambda() -> f64 {
    0.5
}
fn default_limit() -> usize {
    10
}
fn default_edge_label() -> String {
    "edge".to_string()
}
fn default_edge_weight() -> f64 {
    1.0
}
fn default_direction() -> String {
    "out".to_string()
}
fn default_depth() -> usize {
    3
}
fn default_algorithm() -> String {
    "bfs".to_string()
}

pub fn bm25_index(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: Bm25IndexInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let index_name = match validate_logical_name("index name", &input.name) {
        Ok(n) => n,
        Err(e) => return governed::refusal(&e),
    };
    if let Err(e) = super::principal::current_policy().check("INSERT INTO _helios_mcp_bm25_docs VALUES ('k')") {
        return governed::refusal(&e);
    }
    if let Err(e) = ensure_table(db, input.branch.as_deref(), BM25_DOCS_TABLE, CREATE_BM25_TABLE_SQL) {
        return governed::engine_error("bm25 index setup failed", &e);
    }

    // Clear existing docs for this index that this caller may delete, then insert fresh docs.
    let del_sql = "DELETE FROM _helios_mcp_bm25_docs WHERE index_name = $1";
    let _ = super::principal::execute_params_in_context(
        db,
        input.branch.as_deref(),
        del_sql,
        &[Value::String(index_name.clone())],
    );

    let owner = active_role_label();
    let ins_sql =
        "INSERT INTO _helios_mcp_bm25_docs (doc_key, index_name, doc_id, owner_role, body) VALUES ($1, $2, $3, $4, $5)";
    for doc in &input.documents {
        if doc.doc_id < 0 {
            return governed::refusal(&GovError {
                code: "invalid_input",
                sqlstate: "22023",
                message: "doc_id must be non-negative".into(),
            });
        }
        let doc_key = format!("{index_name}:{}", doc.doc_id);
        let params = [
            Value::String(doc_key),
            Value::String(index_name.clone()),
            Value::Int8(doc.doc_id),
            Value::String(owner.clone()),
            Value::String(doc.text.clone()),
        ];
        if let Err(e) = super::principal::execute_params_in_context(db, input.branch.as_deref(), ins_sql, &params) {
            return governed::engine_error("bm25 index write failed", &e);
        }
    }

    ToolOutcome::ok(json!({
        "index": index_name,
        "indexed_documents": input.documents.len(),
    }))
}

pub fn embed_and_store(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: EmbedAndStoreInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let index_name = match validate_logical_name("index name", &input.index_name) {
        Ok(n) => n,
        Err(e) => return governed::refusal(&e),
    };
    if input.doc_id < 0 {
        return governed::refusal(&GovError {
            code: "invalid_input",
            sqlstate: "22023",
            message: "doc_id must be non-negative".into(),
        });
    }
    if let Err(e) = super::principal::current_policy().check("INSERT INTO _helios_mcp_bm25_docs VALUES ('k')") {
        return governed::refusal(&e);
    }
    if let Err(e) = ensure_table(db, input.branch.as_deref(), BM25_DOCS_TABLE, CREATE_BM25_TABLE_SQL) {
        return governed::engine_error("embed_and_store setup failed", &e);
    }

    let doc_key = format!("{index_name}:{}", input.doc_id);
    let _ = super::principal::execute_params_in_context(
        db,
        input.branch.as_deref(),
        "DELETE FROM _helios_mcp_bm25_docs WHERE doc_key = $1",
        &[Value::String(doc_key.clone())],
    );

    let owner = active_role_label();
    let ins_sql =
        "INSERT INTO _helios_mcp_bm25_docs (doc_key, index_name, doc_id, owner_role, body) VALUES ($1, $2, $3, $4, $5)";
    let params = [
        Value::String(doc_key),
        Value::String(index_name.clone()),
        Value::Int8(input.doc_id),
        Value::String(owner),
        Value::String(input.text),
    ];
    if let Err(e) = super::principal::execute_params_in_context(db, input.branch.as_deref(), ins_sql, &params) {
        return governed::engine_error("embed_and_store failed", &e);
    }

    ToolOutcome::ok(json!({
        "index": index_name,
        "doc_id": input.doc_id,
        "bm25": "indexed",
    }))
}

pub fn hybrid_search_durable(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: HybridInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let index_name = match validate_logical_name("index name", &input.index_name) {
        Ok(n) => n,
        Err(e) => return governed::refusal(&e),
    };
    if let Err(e) = super::principal::current_policy().check("SELECT 1 FROM _helios_mcp_bm25_docs") {
        return governed::refusal(&e);
    }
    let fusion = match input.fusion.to_ascii_lowercase().as_str() {
        "rrf" => FusionMethod::Rrf,
        "mmr" => FusionMethod::Mmr,
        "linear" => FusionMethod::Linear,
        other => {
            return governed::refusal(&GovError {
                code: "invalid_input",
                sqlstate: "22023",
                message: format!("unknown fusion method '{other}'"),
            })
        }
    };

    let sql = "SELECT doc_id, body FROM _helios_mcp_bm25_docs WHERE index_name = $1";
    let rows = match super::principal::query_params_in_context(
        db,
        input.branch.as_deref(),
        sql,
        &[Value::String(index_name.clone())],
    ) {
        Ok(r) => r,
        Err(e) => return governed::engine_error("hybrid search failed", &e),
    };

    if rows.is_empty() && input.vector_hits.is_empty() {
        return governed::envelope(
            "permission_or_missing",
            "42501",
            "permission denied or object does not exist",
            &format!("BM25 index '{index_name}' has no accessible documents"),
        );
    }

    let idx = Bm25Index::new();
    for tuple in &rows {
        let doc_id = match tuple.values.first() {
            Some(Value::Int8(n)) if *n >= 0 => *n as u64,
            Some(Value::Int4(n)) if *n >= 0 => *n as u64,
            _ => continue,
        };
        let Some(Value::String(body)) = tuple.values.get(1) else {
            continue;
        };
        idx.add_document(doc_id, body);
    }

    let caps = super::principal::current_caps();
    let effective_limit = input.limit.min(caps.max_rows.max(1));
    let bm25 = bm25_hits(&idx, &input.query_text, Some(effective_limit.saturating_mul(4)));
    let vec_hits: Vec<ScoredHit> = input
        .vector_hits
        .into_iter()
        .map(|h| ScoredHit {
            doc_id: h.doc_id,
            score: h.score,
            vector: h.vector,
        })
        .collect();
    let res = hybrid_search(&bm25, &vec_hits, fusion, input.lambda, input.limit);
    let raw_rows: Vec<JsonValue> = res
        .iter()
        .map(|h| json!({ "doc_id": h.doc_id, "score": h.score }))
        .collect();
    let (kept, truncated) = governed::cap_rows(raw_rows, caps);
    let kept_len = kept.len();
    let mut payload = json!({
        "index": index_name,
        "fusion": input.fusion,
        "results": kept,
    });
    governed::mark_truncated(&mut payload, truncated, kept_len);
    ToolOutcome::ok(payload)
}

pub fn graph_add_edge(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: GraphAddEdgeInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let from = match uuid::Uuid::parse_str(&input.from) {
        Ok(u) => u,
        Err(e) => {
            return governed::refusal(&GovError {
                code: "invalid_input",
                sqlstate: "22023",
                message: format!("invalid 'from' uuid: {e}"),
            })
        }
    };
    let to = match uuid::Uuid::parse_str(&input.to) {
        Ok(u) => u,
        Err(e) => {
            return governed::refusal(&GovError {
                code: "invalid_input",
                sqlstate: "22023",
                message: format!("invalid 'to' uuid: {e}"),
            })
        }
    };
    let label = match validate_logical_name("edge label", &input.label) {
        Ok(l) => l,
        Err(e) => return governed::refusal(&e),
    };
    if !input.weight.is_finite() {
        return governed::refusal(&GovError {
            code: "invalid_input",
            sqlstate: "22023",
            message: "edge weight must be finite".into(),
        });
    }
    if let Err(e) = super::principal::current_policy().check("INSERT INTO _helios_mcp_graph_edges VALUES ('k')") {
        return governed::refusal(&e);
    }
    if let Err(e) = ensure_table(db, input.branch.as_deref(), GRAPH_EDGES_TABLE, CREATE_GRAPH_TABLE_SQL) {
        return governed::engine_error("graph table setup failed", &e);
    }

    let edge_id = uuid::Uuid::new_v4();
    let owner = active_role_label();
    let ins_sql = "INSERT INTO _helios_mcp_graph_edges (edge_id, src_node, dst_node, edge_label, weight, owner_role) \
                   VALUES ($1, $2, $3, $4, $5, $6)";
    let params = [
        Value::String(edge_id.to_string()),
        Value::String(from.to_string()),
        Value::String(to.to_string()),
        Value::String(label),
        Value::Float8(input.weight),
        Value::String(owner),
    ];
    if let Err(e) = super::principal::execute_params_in_context(db, input.branch.as_deref(), ins_sql, &params) {
        return governed::engine_error("graph add edge failed", &e);
    }

    let count_rows = super::principal::query_params_in_context(
        db,
        input.branch.as_deref(),
        "SELECT COUNT(*) FROM _helios_mcp_graph_edges",
        &[],
    )
    .unwrap_or_default();
    let edge_count = count_rows
        .first()
        .and_then(|t| t.values.first())
        .map(|v| match v {
            Value::Int8(n) => *n,
            Value::Int4(n) => i64::from(*n),
            _ => 1,
        })
        .unwrap_or(1);

    ToolOutcome::ok(json!({
        "edge_id": edge_id.to_string(),
        "from": from.to_string(),
        "to": to.to_string(),
        "edge_count": edge_count,
    }))
}

fn load_graph_store(db: &EmbeddedDatabase, branch: Option<&str>) -> Result<std::sync::Arc<GraphStore>, ToolOutcome> {
    let target_branch = match super::principal::resolve_branch(db, branch) {
        Ok(b) => b,
        Err(e) => return Err(governed::engine_error("graph query failed", &e)),
    };
    let table_exists = db
        .with_request_branch_scope(&target_branch, || {
            Ok(db.storage.catalog().get_table_schema(GRAPH_EDGES_TABLE).is_ok())
        })
        .unwrap_or(false);
    if !table_exists {
        if super::principal::role_bound() {
            return Err(governed::envelope(
                "permission_or_missing",
                "42501",
                "permission denied or object does not exist",
                "graph edges table does not exist",
            ));
        }
        return Ok(std::sync::Arc::new(GraphStore::new()));
    }

    let sql = "SELECT edge_id, src_node, dst_node, edge_label, weight FROM _helios_mcp_graph_edges";
    let rows = match super::principal::query_params_in_context(db, branch, sql, &[]) {
        Ok(r) => r,
        Err(e) => return Err(governed::engine_error("graph query failed", &e)),
    };

    let store = GraphStore::new();
    for tuple in &rows {
        let Some(Value::String(edge_id_s)) = tuple.values.first() else {
            continue;
        };
        let Some(Value::String(src_s)) = tuple.values.get(1) else {
            continue;
        };
        let Some(Value::String(dst_s)) = tuple.values.get(2) else {
            continue;
        };
        let Some(Value::String(label)) = tuple.values.get(3) else {
            continue;
        };
        let weight = match tuple.values.get(4) {
            Some(Value::Float8(w)) => *w,
            Some(Value::Float4(w)) => f64::from(*w),
            Some(Value::Int8(w)) => *w as f64,
            Some(Value::Int4(w)) => f64::from(*w),
            _ => 1.0,
        };
        let (Ok(edge_id), Ok(src), Ok(dst)) = (
            uuid::Uuid::parse_str(edge_id_s),
            uuid::Uuid::parse_str(src_s),
            uuid::Uuid::parse_str(dst_s),
        ) else {
            continue;
        };
        let mut edge = Edge::new(src, dst, label.clone()).with_weight(weight);
        edge.id = edge_id;
        let _ = store.add_edge(edge);
    }
    Ok(std::sync::Arc::new(store))
}

pub fn graph_traverse_durable(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: GraphTraverseInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let start = match uuid::Uuid::parse_str(&input.start) {
        Ok(u) => u,
        Err(e) => {
            return governed::refusal(&GovError {
                code: "invalid_input",
                sqlstate: "22023",
                message: format!("invalid 'start' uuid: {e}"),
            })
        }
    };
    let direction = match graph_sql::parse_direction(&input.direction) {
        Ok(d) => d,
        Err(e) => return ToolOutcome::err(e.to_string()),
    };
    if let Err(e) = super::principal::current_policy().check("SELECT 1 FROM _helios_mcp_graph_edges") {
        return governed::refusal(&e);
    }
    let store = match load_graph_store(db, input.branch.as_deref()) {
        Ok(s) => s,
        Err(outcome) => return outcome,
    };
    let rows = graph_sql::graph_traverse(&store, start, input.edge_label.as_deref(), direction, input.depth);
    let json_rows: Vec<JsonValue> = rows
        .iter()
        .map(|r| json!({ "node": r.node.to_string(), "depth": r.depth }))
        .collect();
    let (kept, truncated) = governed::cap_rows(json_rows, super::principal::current_caps());
    let kept_len = kept.len();
    let mut payload = json!({
        "start": start.to_string(),
        "direction": format!("{direction:?}"),
        "rows": kept,
    });
    governed::mark_truncated(&mut payload, truncated, kept_len);
    ToolOutcome::ok(payload)
}

pub fn graph_path_durable(db: &EmbeddedDatabase, args: JsonValue) -> ToolOutcome {
    let input: GraphPathInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let from = match uuid::Uuid::parse_str(&input.from) {
        Ok(u) => u,
        Err(e) => {
            return governed::refusal(&GovError {
                code: "invalid_input",
                sqlstate: "22023",
                message: format!("invalid 'from' uuid: {e}"),
            })
        }
    };
    let to = match uuid::Uuid::parse_str(&input.to) {
        Ok(u) => u,
        Err(e) => {
            return governed::refusal(&GovError {
                code: "invalid_input",
                sqlstate: "22023",
                message: format!("invalid 'to' uuid: {e}"),
            })
        }
    };
    let direction = match graph_sql::parse_direction(&input.direction) {
        Ok(d) => d,
        Err(e) => return ToolOutcome::err(e.to_string()),
    };
    let algorithm = match graph_sql::parse_algorithm(&input.algorithm) {
        Ok(a) => a,
        Err(e) => return ToolOutcome::err(e.to_string()),
    };
    if let Err(e) = super::principal::current_policy().check("SELECT 1 FROM _helios_mcp_graph_edges") {
        return governed::refusal(&e);
    }
    let store = match load_graph_store(db, input.branch.as_deref()) {
        Ok(s) => s,
        Err(outcome) => return outcome,
    };
    let path = graph_sql::graph_shortest_path(&store, from, to, algorithm, direction, input.edge_label.as_deref());
    match path {
        Some(p) => ToolOutcome::ok(json!({
            "from": from.to_string(),
            "to": to.to_string(),
            "algorithm": input.algorithm,
            "hops": p.hops(),
            "total_weight": p.total_weight,
            "nodes": p.nodes.iter().map(uuid::Uuid::to_string).collect::<Vec<_>>(),
            "edges": p.edges.iter().map(uuid::Uuid::to_string).collect::<Vec<_>>(),
        })),
        None => ToolOutcome::ok(json!({
            "from": from.to_string(),
            "to": to.to_string(),
            "path_found": false,
        })),
    }
}
