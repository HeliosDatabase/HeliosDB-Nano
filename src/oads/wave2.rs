#![forbid(unsafe_code)]
//! Wave 2 Open Agent-Data Standards (`OADS-007`–`OADS-013`) storage-backed runtimes:
//! ToolDDL, LiveBind, GhostBranch, AgentWASM, SemCacheWire, ContractSQL (+ `code-graph` AST guard),
//! and DataLease.

use std::collections::BTreeSet;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use super::core::error::OadsError;
use super::signer::DprSigner;
use super::util::{
    current_unix_secs, ensure_relation_not_private, ensure_sql_no_private_tables, execute_on_branch, hmac_sha256_hex,
    is_read_only_sql, is_safe_ident, json_rows_from_tuples, kv_delete, kv_load_prefix_json, kv_put_json, oci_digest,
    query_on_branch, table_matches, tokenize_ascii,
};
use crate::api::internal_tables::{collect_sql_non_cte_relations, is_hidden_table, view_reads_private_table};
use crate::storage::dump::sql_text::quote_table_name;
use crate::storage::{BranchOptions, StorageEngine};
use crate::EmbeddedDatabase;

const TOOL_PREFIX: &str = "oads:tool:";
const LIVEBIND_PREFIX: &str = "oads:livebind:";
const GHOST_PREFIX: &str = "oads:ghost:";
const WASM_META_PREFIX: &str = "oads:wasm:meta:";
const WASM_BIN_PREFIX: &str = "oads:wasm:bin:";
const SEMCACHE_PREFIX: &str = "oads:semcache:";
const CONTRACT_PREFIX: &str = "oads:contract:";
const LEASE_PREFIX: &str = "oads:lease:";

const WASM_MAGIC: [u8; 4] = [0x00, 0x61, 0x73, 0x6d];
const WASM_VERSION_1: [u8; 4] = [0x01, 0x00, 0x00, 0x00];
const WASM_MAX_BYTES: usize = 4 * 1024 * 1024;

// ===========================================================================
// OADS-007 ToolDDL — Declarative SQL-to-MCP tools
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentToolRecord {
    pub name: String,
    pub source_object: String,
    pub description: String,
    #[serde(default = "default_true")]
    pub read_only: bool,
    #[serde(default)]
    pub required_role: Option<String>,
    #[serde(default = "default_max_rows")]
    pub max_rows: u64,
    #[serde(default)]
    pub sql_template: Option<String>,
    pub created_at_secs: u64,
}

fn default_true() -> bool {
    true
}

fn default_max_rows() -> u64 {
    100
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateToolRequest {
    pub name: String,
    pub source_object: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_true")]
    pub read_only: bool,
    #[serde(default)]
    pub required_role: Option<String>,
    #[serde(default = "default_max_rows")]
    pub max_rows: u64,
    #[serde(default)]
    pub sql_template: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct InvokeToolRequest {
    #[serde(default = "default_main")]
    pub branch: String,
    #[serde(default)]
    pub sql: Option<String>,
    #[serde(default)]
    pub limit: Option<u64>,
}

fn default_main() -> String {
    "main".to_string()
}

pub struct ToolDdlStore {
    tools: DashMap<String, AgentToolRecord>,
}

impl Default for ToolDdlStore {
    fn default() -> Self {
        Self::new()
    }
}

impl ToolDdlStore {
    #[must_use]
    pub fn new() -> Self {
        Self { tools: DashMap::new() }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<AgentToolRecord>(storage, TOOL_PREFIX)? {
            self.tools.insert(rec.name.clone(), rec);
        }
        Ok(())
    }

    pub fn create_tool(&self, db: &EmbeddedDatabase, req: CreateToolRequest) -> Result<AgentToolRecord, OadsError> {
        ensure_relation_not_private(db, "main", &req.source_object)?;
        if !is_safe_ident(&req.name) || !is_safe_ident(&req.source_object) {
            return Err(OadsError::ToolPolicyViolation(
                "invalid tool name or source_object".into(),
            ));
        }
        if req.max_rows == 0 {
            return Err(OadsError::ToolPolicyViolation("max_rows must be >= 1".into()));
        }
        if let Some(ref tpl) = req.sql_template {
            ensure_sql_no_private_tables(db, "main", tpl, req.read_only)?;
        }
        let rec = AgentToolRecord {
            name: req.name,
            source_object: req.source_object,
            description: req.description,
            read_only: req.read_only,
            required_role: req.required_role,
            max_rows: req.max_rows,
            sql_template: req.sql_template,
            created_at_secs: current_unix_secs(),
        };
        kv_put_json(&db.storage, &format!("{TOOL_PREFIX}{}", rec.name), &rec)?;
        self.tools.insert(rec.name.clone(), rec.clone());
        Ok(rec)
    }

    pub fn delete_tool(&self, storage: &StorageEngine, name: &str) -> Result<bool, OadsError> {
        let existed = self.tools.remove(name).is_some();
        kv_delete(storage, &format!("{TOOL_PREFIX}{name}"))?;
        Ok(existed)
    }

    #[must_use]
    pub fn list(&self) -> Vec<AgentToolRecord> {
        let mut out: Vec<AgentToolRecord> = self.tools.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    #[must_use]
    pub fn get(&self, name: &str) -> Option<AgentToolRecord> {
        self.tools.get(name).map(|e| e.value().clone())
    }

    #[must_use]
    pub fn render_skills_markdown(&self) -> String {
        let mut out = String::from("# HeliosDB-Nano Agent Skills (ToolDDL)\n\n");
        let tools = self.list();
        if tools.is_empty() {
            out.push_str("_No agent tools registered._\n");
            return out;
        }
        for t in tools {
            out.push_str(&format!(
                "## `{}`\n- **Source:** `{}`\n- **Read-Only:** `{}`\n- **Max Rows:** `{}`\n- **Description:** {}\n\n",
                t.name, t.source_object, t.read_only, t.max_rows, t.description
            ));
        }
        out
    }

    pub fn invoke(
        &self,
        db: &EmbeddedDatabase,
        name: &str,
        req: InvokeToolRequest,
    ) -> Result<serde_json::Value, OadsError> {
        let tool = self
            .get(name)
            .ok_or_else(|| OadsError::ToolPolicyViolation(format!("agent tool '{name}' not found")))?;
        ensure_relation_not_private(db, &req.branch, &tool.source_object)?;
        let eff_limit = req.limit.unwrap_or(tool.max_rows).min(tool.max_rows);
        let sql = req.sql.or_else(|| tool.sql_template.clone()).unwrap_or_else(|| {
            if tool.source_object.eq_ignore_ascii_case("dual") {
                "SELECT 1 AS ok".to_string()
            } else {
                let qtbl = quote_table_name(&tool.source_object);
                format!("SELECT * FROM {qtbl} LIMIT {eff_limit}")
            }
        });
        if tool.read_only && !is_read_only_sql(&sql) {
            return Err(OadsError::ToolPolicyViolation(format!(
                "read-only agent tool '{name}' rejected mutating SQL"
            )));
        }
        ensure_sql_no_private_tables(db, &req.branch, &sql, tool.read_only)?;
        let (cols, rows) = query_on_branch(db, &req.branch, &sql, tool.read_only)
            .map_err(|e| OadsError::ToolPolicyViolation(e.to_string()))?;
        let truncated = rows.len() as u64 > eff_limit;
        let capped: Vec<_> = rows.into_iter().take(eff_limit as usize).collect();
        Ok(serde_json::json!({
            "tool": tool.name,
            "branch": req.branch,
            "columns": cols,
            "row_count": capped.len(),
            "truncated": truncated,
            "rows": json_rows_from_tuples(&capped),
        }))
    }
}

// ===========================================================================
// OADS-008 LiveBind — Reactive query bindings with RFC-6902 JSON Patch diffs
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveDeltaEvent {
    pub version: u64,
    pub ts_secs: u64,
    pub patches: Vec<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveBindingRecord {
    pub name: String,
    pub query_sql: String,
    pub target_channel: String,
    #[serde(default = "default_main")]
    pub branch: String,
    #[serde(default)]
    pub rls_scoped: bool,
    pub version: u64,
    pub last_rows: Vec<Vec<serde_json::Value>>,
    #[serde(default)]
    pub history: Vec<LiveDeltaEvent>,
    pub created_at_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateLiveBindingRequest {
    pub name: String,
    pub query_sql: String,
    pub target_channel: String,
    #[serde(default = "default_main")]
    pub branch: String,
    #[serde(default)]
    pub rls_scoped: bool,
}

pub struct LiveBindStore {
    bindings: DashMap<String, LiveBindingRecord>,
}

impl Default for LiveBindStore {
    fn default() -> Self {
        Self::new()
    }
}

impl LiveBindStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            bindings: DashMap::new(),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<LiveBindingRecord>(storage, LIVEBIND_PREFIX)? {
            self.bindings.insert(rec.name.clone(), rec);
        }
        Ok(())
    }

    pub fn create(&self, db: &EmbeddedDatabase, req: CreateLiveBindingRequest) -> Result<LiveBindingRecord, OadsError> {
        if !is_safe_ident(&req.name) || req.target_channel.trim().is_empty() {
            return Err(OadsError::LiveBindingError(
                "invalid binding name or target_channel".into(),
            ));
        }
        if !is_read_only_sql(&req.query_sql) {
            return Err(OadsError::LiveBindingError(
                "livebind query_sql must be read-only".into(),
            ));
        }
        ensure_sql_no_private_tables(db, &req.branch, &req.query_sql, true)?;
        let (_, rows) = query_on_branch(db, &req.branch, &req.query_sql, true)
            .map_err(|e| OadsError::LiveBindingError(format!("baseline query failed: {e}")))?;
        let rec = LiveBindingRecord {
            name: req.name,
            query_sql: req.query_sql,
            target_channel: req.target_channel,
            branch: req.branch,
            rls_scoped: req.rls_scoped,
            version: 1,
            last_rows: json_rows_from_tuples(&rows),
            history: Vec::new(),
            created_at_secs: current_unix_secs(),
        };
        kv_put_json(&db.storage, &format!("{LIVEBIND_PREFIX}{}", rec.name), &rec)?;
        self.bindings.insert(rec.name.clone(), rec.clone());
        Ok(rec)
    }

    #[must_use]
    pub fn list(&self) -> Vec<LiveBindingRecord> {
        let mut out: Vec<LiveBindingRecord> = self.bindings.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn poll(&self, db: &EmbeddedDatabase, name: &str) -> Result<serde_json::Value, OadsError> {
        let mut rec = self
            .bindings
            .get(name)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::LiveBindingError(format!("live binding '{name}' not found")))?;
        ensure_sql_no_private_tables(db, &rec.branch, &rec.query_sql, true)?;
        let (_, rows) = query_on_branch(db, &rec.branch, &rec.query_sql, true)
            .map_err(|e| OadsError::LiveBindingError(format!("poll query failed: {e}")))?;
        let next_rows = json_rows_from_tuples(&rows);
        let patches = rfc6902_row_diff(&rec.last_rows, &next_rows);
        if !patches.is_empty() {
            rec.version = rec.version.saturating_add(1);
            rec.last_rows = next_rows.clone();
            rec.history.push(LiveDeltaEvent {
                version: rec.version,
                ts_secs: current_unix_secs(),
                patches: patches.clone(),
            });
            if rec.history.len() > 64 {
                let drop_n = rec.history.len().saturating_sub(64);
                rec.history.drain(..drop_n);
            }
            kv_put_json(&db.storage, &format!("{LIVEBIND_PREFIX}{}", rec.name), &rec)?;
            self.bindings.insert(rec.name.clone(), rec.clone());
        }
        Ok(serde_json::json!({
            "name": rec.name,
            "channel": rec.target_channel,
            "version": rec.version,
            "patches": patches,
            "rows": next_rows,
        }))
    }

    pub fn events(&self, name: &str) -> Result<Vec<LiveDeltaEvent>, OadsError> {
        self.bindings
            .get(name)
            .map(|r| r.value().history.clone())
            .ok_or_else(|| OadsError::LiveBindingError(format!("live binding '{name}' not found")))
    }
}

fn rfc6902_row_diff(
    old_rows: &[Vec<serde_json::Value>],
    new_rows: &[Vec<serde_json::Value>],
) -> Vec<serde_json::Value> {
    let mut ops = Vec::new();
    let shared = old_rows.len().min(new_rows.len());
    for i in 0..shared {
        if old_rows.get(i) != new_rows.get(i) {
            if let Some(val) = new_rows.get(i) {
                ops.push(serde_json::json!({
                    "op": "replace",
                    "path": format!("/{i}"),
                    "value": val,
                }));
            }
        }
    }
    if new_rows.len() > shared {
        for i in shared..new_rows.len() {
            if let Some(val) = new_rows.get(i) {
                ops.push(serde_json::json!({
                    "op": "add",
                    "path": format!("/{i}"),
                    "value": val,
                }));
            }
        }
    } else if old_rows.len() > shared {
        for i in (shared..old_rows.len()).rev() {
            ops.push(serde_json::json!({
                "op": "remove",
                "path": format!("/{i}"),
            }));
        }
    }
    ops
}

// ===========================================================================
// OADS-009 GhostBranch — Ephemeral branch with deterministic read masking
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MaskRuleRecord {
    pub table: String,
    pub column: String,
    pub kind: String,
}

impl MaskRuleRecord {
    fn apply(&self, value: &serde_json::Value) -> serde_json::Value {
        let raw = match value {
            serde_json::Value::Null => return serde_json::Value::Null,
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        let masked = match self.kind.to_ascii_uppercase().as_str() {
            "REDACT" => "[REDACTED]".to_string(),
            "HASH" => oci_digest(raw.as_bytes()),
            "SYNTHETIC" => {
                let d = oci_digest(raw.as_bytes());
                let suffix = d.get(7..15).unwrap_or("00000000");
                if raw.contains('@') {
                    format!("anon-{suffix}@example.invalid")
                } else {
                    format!("syn_{suffix}")
                }
            }
            "TOKENIZE" => {
                let d = oci_digest(raw.as_bytes());
                let suffix = d.get(7..19).unwrap_or("000000000000");
                format!("tok_{suffix}")
            }
            _ => "[REDACTED]".to_string(),
        };
        serde_json::Value::String(masked)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GhostBranchRecord {
    pub name: String,
    pub parent: String,
    pub masks: Vec<MaskRuleRecord>,
    pub created_at_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateGhostBranchRequest {
    pub name: String,
    #[serde(default = "default_main")]
    pub parent: String,
    #[serde(default)]
    pub masks: Vec<MaskRuleRecord>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GhostQueryRequest {
    pub sql: String,
}

pub struct GhostBranchStore {
    branches: DashMap<String, GhostBranchRecord>,
}

impl Default for GhostBranchStore {
    fn default() -> Self {
        Self::new()
    }
}

impl GhostBranchStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            branches: DashMap::new(),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<GhostBranchRecord>(storage, GHOST_PREFIX)? {
            self.branches.insert(rec.name.clone(), rec);
        }
        Ok(())
    }

    pub fn create(&self, db: &EmbeddedDatabase, req: CreateGhostBranchRequest) -> Result<GhostBranchRecord, OadsError> {
        if !is_safe_ident(&req.name) {
            return Err(OadsError::MaskPolicyError(format!(
                "invalid ghost branch '{}'",
                req.name
            )));
        }
        if req.masks.is_empty() {
            return Err(OadsError::MaskPolicyError(
                "ghost branch requires at least one MASK rule".into(),
            ));
        }
        for m in &req.masks {
            if m.table.trim().is_empty() || m.column.trim().is_empty() {
                return Err(OadsError::MaskPolicyError(
                    "mask rule table and column must not be empty".into(),
                ));
            }
            let k = m.kind.to_ascii_uppercase();
            if !matches!(k.as_str(), "REDACT" | "HASH" | "SYNTHETIC" | "TOKENIZE") {
                return Err(OadsError::MaskPolicyError(format!(
                    "unknown mask kind '{}'; expected REDACT|HASH|SYNTHETIC|TOKENIZE",
                    m.kind
                )));
            }
        }
        if req.parent != "main" && db.storage.resolve_active_branch(&req.parent).is_err() {
            return Err(OadsError::MaskPolicyError(format!(
                "parent branch '{}' is not active",
                req.parent
            )));
        }
        if db.storage.is_ghost_branch(&req.parent) {
            return Err(OadsError::MaskPolicyError(format!(
                "ghost branch '{}' cannot be cloned (one-way sink invariant)",
                req.parent
            )));
        }
        if db.storage.resolve_active_branch(&req.name).is_ok() {
            return Err(OadsError::MaskPolicyError(format!(
                "branch '{}' already exists",
                req.name
            )));
        }
        let mut metadata = std::collections::HashMap::new();
        metadata.insert("oads:ghost".to_string(), "true".to_string());
        let opts = BranchOptions {
            replication_factor: None,
            region: None,
            metadata,
            git_link: None,
        };
        db.storage
            .create_branch(&req.name, Some(&req.parent), opts)
            .map_err(|e| OadsError::MaskPolicyError(format!("create ghost branch '{}': {e}", req.name)))?;
        let rec = GhostBranchRecord {
            name: req.name,
            parent: req.parent,
            masks: req.masks,
            created_at_secs: current_unix_secs(),
        };
        kv_put_json(&db.storage, &format!("{GHOST_PREFIX}{}", rec.name), &rec)?;
        self.branches.insert(rec.name.clone(), rec.clone());
        Ok(rec)
    }

    #[must_use]
    pub fn list(&self) -> Vec<GhostBranchRecord> {
        let mut out: Vec<GhostBranchRecord> = self.branches.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn query(&self, db: &EmbeddedDatabase, name: &str, sql: &str) -> Result<serde_json::Value, OadsError> {
        if !is_read_only_sql(sql) {
            return Err(OadsError::MaskPolicyError("ghostbranch query must be read-only".into()));
        }
        let rec = self
            .branches
            .get(name)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::MaskPolicyError(format!("ghost branch '{name}' not found")))?;
        let (plan, cols, rows) = db
            .storage
            .with_ghost_branch_access(&rec.name, || -> Result<_, OadsError> {
                ensure_sql_no_private_tables(db, &rec.name, sql, true)?;
                if rec.masks.is_empty() {
                    return Err(OadsError::MaskPolicyError(format!(
                        "ghost branch '{name}' has no mask rules (fail-closed)"
                    )));
                }
                let plan = plan_ghost_query_masks(db, &rec.name, sql, &rec.masks)?;
                let (cols, rows) = query_on_branch(db, &rec.name, sql, true)
                    .map_err(|e| OadsError::MaskPolicyError(e.to_string()))?;
                Ok((plan, cols, rows))
            })?;
        let mut json_rows = json_rows_from_tuples(&rows);
        for (ci, col) in cols.iter().enumerate() {
            let rule = match plan.projections.get(ci) {
                Some(GhostProjection::Wildcard) => find_mask_rule(&plan.table_masks, col),
                Some(GhostProjection::Column(src_col)) => find_mask_rule(&plan.table_masks, src_col),
                Some(GhostProjection::SafeExpr) => None,
                None => {
                    // Wildcard expansion yields more columns than AST items: match by returned column name.
                    if plan.has_wildcard {
                        find_mask_rule(&plan.table_masks, col)
                    } else {
                        return Err(OadsError::MaskPolicyError(
                            "query projection count mismatch against ghost mask plan".into(),
                        ));
                    }
                }
            };
            if let Some(rule) = rule {
                for row in &mut json_rows {
                    if let Some(cell) = row.get_mut(ci) {
                        *cell = rule.apply(cell);
                    }
                }
            }
        }
        Ok(serde_json::json!({
            "branch": rec.name,
            "columns": cols,
            "rows": json_rows,
            "masked_rules": rec.masks.len(),
        }))
    }

    /// Export a deterministic masked `.ghost` slice for `table` with SHA-256 digest.
    pub fn export_slice(&self, db: &EmbeddedDatabase, name: &str, table: &str) -> Result<serde_json::Value, OadsError> {
        if !is_safe_ident(table) {
            return Err(OadsError::MaskPolicyError(format!("invalid table '{table}'")));
        }
        let rec = self
            .branches
            .get(name)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::MaskPolicyError(format!("ghost branch '{name}' not found")))?;
        db.storage
            .with_ghost_branch_access(&rec.name, || ensure_relation_not_private(db, &rec.name, table))?;
        if !rec
            .masks
            .iter()
            .any(|m| mask_rule_matches_table(&m.table, table))
        {
            return Err(OadsError::MaskPolicyError(format!(
                "no mask rule matches table '{table}' on ghost branch '{name}' (fail-closed)"
            )));
        }
        let qtbl = quote_table_name(table);
        let sql = format!("SELECT * FROM {qtbl} LIMIT 1000");
        let masked = self.query(db, name, &sql)?;
        let digest = oci_digest(masked.to_string().as_bytes());
        Ok(serde_json::json!({
            "magic": "OADSGHST",
            "format_version": 1,
            "branch": name,
            "table": table,
            "digest": digest,
            "slice": masked,
        }))
    }
}

enum GhostProjection {
    Wildcard,
    Column(String),
    SafeExpr,
}

struct GhostQueryPlan {
    table_masks: Vec<MaskRuleRecord>,
    projections: Vec<GhostProjection>,
    has_wildcard: bool,
}

fn find_mask_rule<'a>(rules: &'a [MaskRuleRecord], col: &str) -> Option<&'a MaskRuleRecord> {
    rules
        .iter()
        .find(|m| m.column == "*" || m.column.eq_ignore_ascii_case(col))
}

fn unwrap_nested_expr(mut expr: &sqlparser::ast::Expr) -> &sqlparser::ast::Expr {
    while let sqlparser::ast::Expr::Nested(inner) = expr {
        expr = inner.as_ref();
    }
    expr
}

fn resolve_plain_column_ref(
    expr: &sqlparser::ast::Expr,
    source_table: &str,
    table_alias: Option<&str>,
) -> Result<Option<String>, OadsError> {
    match unwrap_nested_expr(expr) {
        sqlparser::ast::Expr::Identifier(ident) => Ok(Some(ident.value.clone())),
        sqlparser::ast::Expr::CompoundIdentifier(parts) => {
            if let [qual_ident, col_ident] = parts.as_slice() {
                let qual = qual_ident.value.as_str();
                if qual.eq_ignore_ascii_case(source_table)
                    || table_alias.is_some_and(|a| qual.eq_ignore_ascii_case(a))
                {
                    return Ok(Some(col_ident.value.clone()));
                }
            }
            Err(OadsError::MaskPolicyError(
                "ambiguous or cross-table column reference in ghost query".into(),
            ))
        }
        _ => Ok(None),
    }
}

fn check_safe_ghost_expr(
    expr: &sqlparser::ast::Expr,
    source_table: &str,
    table_alias: Option<&str>,
    table_masks: &[MaskRuleRecord],
    masked_aliases: &std::collections::BTreeSet<String>,
) -> Result<(), OadsError> {
    use sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArguments};
    use std::ops::ControlFlow;

    let mut violation: Option<String> = None;
    let _ = sqlparser::ast::visit_expressions(expr, |node| {
        if violation.is_some() {
            return ControlFlow::Break(());
        }
        match node {
            Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => {
                violation = Some("subqueries are not allowed in masked ghost queries".to_string());
                return ControlFlow::Break(());
            }
            Expr::Identifier(ident) => {
                let name = ident.value.as_str();
                if find_mask_rule(table_masks, name).is_some()
                    || masked_aliases.contains(&name.to_ascii_lowercase())
                    || name.eq_ignore_ascii_case(source_table)
                    || table_alias.is_some_and(|a| name.eq_ignore_ascii_case(a))
                {
                    violation = Some(format!(
                        "expression cannot reference masked column or table '{name}'"
                    ));
                    return ControlFlow::Break(());
                }
            }
            Expr::CompoundIdentifier(parts) => {
                let allowed = if let [qual, col] = parts.as_slice() {
                    let q = qual.value.as_str();
                    let qual_ok = q.eq_ignore_ascii_case(source_table)
                        || table_alias.is_some_and(|a| q.eq_ignore_ascii_case(a));
                    qual_ok && find_mask_rule(table_masks, &col.value).is_none()
                } else {
                    false
                };
                if !allowed {
                    violation = Some("ambiguous or masked column reference in ghost query".to_string());
                    return ControlFlow::Break(());
                }
            }
            Expr::MatchAgainst { .. } => {
                violation = Some("MATCH ... AGAINST is not allowed in masked ghost queries".to_string());
                return ControlFlow::Break(());
            }
            Expr::Function(func) => {
                let fname = func
                    .name
                    .0
                    .last()
                    .map(|i| i.value.to_ascii_lowercase())
                    .unwrap_or_default();
                if matches!(&func.args, FunctionArguments::Subquery(_)) {
                    violation = Some("subqueries inside function calls are not allowed in masked ghost queries".to_string());
                    return ControlFlow::Break(());
                }
                let has_wildcard = match &func.args {
                    FunctionArguments::List(list) => list.args.iter().any(|a| {
                        matches!(
                            a,
                            FunctionArg::Unnamed(FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_))
                        )
                    }),
                    _ => false,
                };
                if has_wildcard && fname != "count" {
                    violation = Some(format!(
                        "function '{fname}(*)' is not allowed on masked ghost table"
                    ));
                    return ControlFlow::Break(());
                }
            }
            Expr::Wildcard(_) | Expr::QualifiedWildcard(_, _) => {
                violation = Some("wildcard expression is not allowed inside ghost expression".to_string());
                return ControlFlow::Break(());
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    if let Some(reason) = violation {
        Err(OadsError::MaskPolicyError(reason))
    } else {
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn check_safe_clause_expr(
    expr: &sqlparser::ast::Expr,
    source_table: &str,
    table_alias: Option<&str>,
    table_masks: &[MaskRuleRecord],
    masked_aliases: &std::collections::BTreeSet<String>,
    masked_slots: &[bool],
    has_wildcard: bool,
    allow_positional: bool,
) -> Result<(), OadsError> {
    if allow_positional {
        if let sqlparser::ast::Expr::Value(sqlparser::ast::Value::Number(raw, _)) = unwrap_nested_expr(expr) {
            let pos = raw.parse::<usize>().map_err(|_| {
                OadsError::MaskPolicyError(format!(
                    "positional reference '{raw}' is not allowed in ghost query"
                ))
            })?;
            if has_wildcard || pos == 0 || pos > masked_slots.len() || masked_slots.get(pos - 1) == Some(&true) {
                return Err(OadsError::MaskPolicyError(format!(
                    "positional reference '{pos}' cannot target a masked or wildcard column"
                )));
            }
            return Ok(());
        }
    }
    check_safe_ghost_expr(expr, source_table, table_alias, table_masks, masked_aliases)
}

fn mask_rule_matches_table(rule_table: &str, resolved_table: &str) -> bool {
    if rule_table == "*" || rule_table.eq_ignore_ascii_case(resolved_table) {
        return true;
    }
    if !resolved_table.contains('.') {
        return rule_table
            .split_once('.')
            .is_some_and(|(schema, bare)| schema.eq_ignore_ascii_case("public") && bare.eq_ignore_ascii_case(resolved_table));
    }
    false
}

fn ensure_ghost_base_table(
    db: &EmbeddedDatabase,
    branch: &str,
    name: &sqlparser::ast::ObjectName,
) -> Result<(String, String), OadsError> {
    let resolved_table = crate::sql::Planner::normalize_object_name(name);
    let flat_name = crate::sql::Planner::normalize_nontable_name(name);
    let bare_table = name
        .0
        .last()
        .map(crate::sql::Planner::normalize_ident)
        .ok_or_else(|| OadsError::MaskPolicyError("missing source table in ghost query".into()))?;

    if crate::sql::dict::alias::dictionary_key(&name.0).is_some()
        || crate::sql::dict::alias::qualified_by_pg_catalog(&name.0)
        || crate::sql::dict::reserved::is_reserved_relation_name(&resolved_table)
        || crate::sql::dict::reserved::is_reserved_relation_name(&flat_name)
        || resolved_table.to_ascii_lowercase().starts_with("information_schema.")
        || flat_name.to_ascii_lowercase().starts_with("information_schema.")
    {
        return Err(OadsError::MaskPolicyError(format!(
            "ghost branch query cannot access system or dictionary relation '{resolved_table}'"
        )));
    }
    if crate::storage::internal_relations::is_internal_relation(&resolved_table).is_some()
        || resolved_table.starts_with("pg_temp.")
    {
        return Err(OadsError::MaskPolicyError(format!(
            "ghost branch query cannot access internal relation '{resolved_table}'"
        )));
    }

    // Bind statement branch TLS briefly so branch-local base tables/drops resolve accurately.
    let _branch_scope = db
        .oads_branch_override(branch)
        .map_err(|e| OadsError::MaskPolicyError(e.to_string()))?;
    let catalog = db.storage.catalog();
    let view_catalog = db.storage.view_catalog();
    let mv_catalog = db.storage.mv_catalog();
    let table_exists = catalog
        .table_exists(&resolved_table)
        .map_err(|e| OadsError::MaskPolicyError(e.to_string()))?;
    let is_regular_view = view_catalog
        .view_exists(&resolved_table)
        .map_err(|e| OadsError::MaskPolicyError(e.to_string()))?
        || (flat_name != resolved_table
            && !table_exists
            && view_catalog
                .view_exists(&flat_name)
                .map_err(|e| OadsError::MaskPolicyError(e.to_string()))?);
    let is_mat_view = mv_catalog
        .view_exists(&resolved_table)
        .map_err(|e| OadsError::MaskPolicyError(e.to_string()))?
        || (flat_name != resolved_table
            && !table_exists
            && mv_catalog
                .view_exists(&flat_name)
                .map_err(|e| OadsError::MaskPolicyError(e.to_string()))?);
    if is_regular_view || is_mat_view {
        return Err(OadsError::MaskPolicyError(format!(
            "ghost branch query cannot select from view or materialized view '{resolved_table}'"
        )));
    }
    if !table_exists || catalog.get_table_schema(&resolved_table).is_err() {
        return Err(OadsError::MaskPolicyError(format!(
            "ghost branch query target '{resolved_table}' is not an accessible base table"
        )));
    }
    Ok((resolved_table, bare_table))
}

fn plan_ghost_query_masks(
    db: &EmbeddedDatabase,
    branch: &str,
    sql: &str,
    all_masks: &[MaskRuleRecord],
) -> Result<GhostQueryPlan, OadsError> {
    use sqlparser::ast::{Distinct, GroupByExpr, SelectItem, SetExpr, Statement, TableFactor};
    use sqlparser::dialect::PostgreSqlDialect;

    let stmts = crate::sql::parser::parse_sql_checked(&PostgreSqlDialect {}, sql)
        .map_err(|e| OadsError::MaskPolicyError(format!("invalid SQL for ghost query: {e}")))?;
    let [Statement::Query(query)] = stmts.as_slice() else {
        return Err(OadsError::MaskPolicyError(
            "ghost branch query must be a single SELECT statement".into(),
        ));
    };
    if query.with.is_some() {
        return Err(OadsError::MaskPolicyError(
            "CTEs (WITH) are not allowed on ghost branches".into(),
        ));
    }
    if !query.limit_by.is_empty()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
    {
        return Err(OadsError::MaskPolicyError(
            "unsupported query modifier in ghost branch query".into(),
        ));
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(OadsError::MaskPolicyError(
            "set operations and subqueries are not allowed on ghost branches".into(),
        ));
    };
    if select.into.is_some()
        || select.top.is_some()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || !select.named_window.is_empty()
        || select.value_table_mode.is_some()
        || select.connect_by.is_some()
    {
        return Err(OadsError::MaskPolicyError(
            "unsupported SELECT clause in ghost branch query".into(),
        ));
    }
    let [from_item] = select.from.as_slice() else {
        return Err(OadsError::MaskPolicyError(
            "JOINs and multi-table queries are not allowed on ghost branches".into(),
        ));
    };
    if !from_item.joins.is_empty() {
        return Err(OadsError::MaskPolicyError(
            "JOINs and multi-table queries are not allowed on ghost branches".into(),
        ));
    }
    let TableFactor::Table {
        name,
        alias,
        args,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
    } = &from_item.relation
    else {
        return Err(OadsError::MaskPolicyError(
            "ghost branch query must select directly from a base table".into(),
        ));
    };
    if args.is_some()
        || !with_hints.is_empty()
        || version.is_some()
        || *with_ordinality
        || !partitions.is_empty()
        || json_path.is_some()
    {
        return Err(OadsError::MaskPolicyError(
            "table-valued functions and table modifiers are not allowed on ghost branches".into(),
        ));
    }
    let (resolved_table, source_table) = ensure_ghost_base_table(db, branch, name)?;
    let table_alias = alias.as_ref().map(|a| a.name.value.as_str());

    let table_masks: Vec<MaskRuleRecord> = all_masks
        .iter()
        .filter(|m| mask_rule_matches_table(&m.table, &resolved_table))
        .cloned()
        .collect();
    if table_masks.is_empty() {
        return Err(OadsError::MaskPolicyError(format!(
            "no mask rule matches table '{resolved_table}' on ghost branch (fail-closed)"
        )));
    }

    let mut projections = Vec::with_capacity(select.projection.len());
    let mut masked_slots = Vec::with_capacity(select.projection.len());
    let mut masked_aliases = std::collections::BTreeSet::new();
    let mut has_wildcard = false;
    for item in &select.projection {
        match item {
            SelectItem::Wildcard(_) => {
                if select.projection.len() > 1 {
                    return Err(OadsError::MaskPolicyError(
                        "mixing '*' with other projections is not allowed on ghost branches".into(),
                    ));
                }
                has_wildcard = true;
                masked_slots.push(true);
                projections.push(GhostProjection::Wildcard);
            }
            SelectItem::QualifiedWildcard(q, _) => {
                if select.projection.len() > 1 {
                    return Err(OadsError::MaskPolicyError(
                        "mixing qualified '*' with other projections is not allowed on ghost branches".into(),
                    ));
                }
                let qname = q.0.last().map(|i| i.value.as_str()).unwrap_or("");
                if !qname.eq_ignore_ascii_case(&source_table)
                    && !table_alias.is_some_and(|a| qname.eq_ignore_ascii_case(a))
                {
                    return Err(OadsError::MaskPolicyError(
                        "qualified wildcard must match source table".into(),
                    ));
                }
                has_wildcard = true;
                masked_slots.push(true);
                projections.push(GhostProjection::Wildcard);
            }
            SelectItem::UnnamedExpr(expr) => {
                if let Some(col) = resolve_plain_column_ref(expr, &source_table, table_alias)? {
                    masked_slots.push(find_mask_rule(&table_masks, &col).is_some());
                    projections.push(GhostProjection::Column(col));
                } else {
                    check_safe_ghost_expr(expr, &source_table, table_alias, &table_masks, &masked_aliases)?;
                    masked_slots.push(false);
                    projections.push(GhostProjection::SafeExpr);
                }
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                if let Some(col) = resolve_plain_column_ref(expr, &source_table, table_alias)? {
                    let is_masked = find_mask_rule(&table_masks, &col).is_some();
                    masked_slots.push(is_masked);
                    if is_masked {
                        masked_aliases.insert(alias.value.to_ascii_lowercase());
                    }
                    projections.push(GhostProjection::Column(col));
                } else {
                    check_safe_ghost_expr(expr, &source_table, table_alias, &table_masks, &masked_aliases)?;
                    masked_slots.push(false);
                    projections.push(GhostProjection::SafeExpr);
                }
            }
        }
    }

    if let Some(distinct) = &select.distinct {
        match distinct {
            Distinct::Distinct => {
                if has_wildcard || masked_slots.iter().any(|&m| m) {
                    return Err(OadsError::MaskPolicyError(
                        "DISTINCT cannot be used on masked columns in ghost queries".into(),
                    ));
                }
            }
            Distinct::On(exprs) => {
                for expr in exprs {
                    check_safe_clause_expr(
                        expr,
                        &source_table,
                        table_alias,
                        &table_masks,
                        &masked_aliases,
                        &masked_slots,
                        has_wildcard,
                        false,
                    )?;
                }
            }
        }
    }
    if let Some(selection) = &select.selection {
        check_safe_clause_expr(
            selection,
            &source_table,
            table_alias,
            &table_masks,
            &masked_aliases,
            &masked_slots,
            has_wildcard,
            false,
        )?;
    }
    match &select.group_by {
        GroupByExpr::All(_) => {
            return Err(OadsError::MaskPolicyError(
                "GROUP BY ALL is not allowed on ghost branches".into(),
            ));
        }
        GroupByExpr::Expressions(exprs, _) => {
            for expr in exprs {
                check_safe_clause_expr(
                    expr,
                    &source_table,
                    table_alias,
                    &table_masks,
                    &masked_aliases,
                    &masked_slots,
                    has_wildcard,
                    true,
                )?;
            }
        }
    }
    if let Some(having) = &select.having {
        check_safe_clause_expr(
            having,
            &source_table,
            table_alias,
            &table_masks,
            &masked_aliases,
            &masked_slots,
            has_wildcard,
            false,
        )?;
    }
    if let Some(qualify) = &select.qualify {
        check_safe_clause_expr(
            qualify,
            &source_table,
            table_alias,
            &table_masks,
            &masked_aliases,
            &masked_slots,
            has_wildcard,
            false,
        )?;
    }
    if let Some(order_by) = &query.order_by {
        if order_by.interpolate.is_some() || order_by.exprs.iter().any(|e| e.with_fill.is_some()) {
            return Err(OadsError::MaskPolicyError(
                "unsupported ORDER BY modifier in ghost query".into(),
            ));
        }
        for ob_expr in &order_by.exprs {
            check_safe_clause_expr(
                &ob_expr.expr,
                &source_table,
                table_alias,
                &table_masks,
                &masked_aliases,
                &masked_slots,
                has_wildcard,
                true,
            )?;
        }
    }
    if let Some(limit) = &query.limit {
        check_safe_clause_expr(
            limit,
            &source_table,
            table_alias,
            &table_masks,
            &masked_aliases,
            &masked_slots,
            has_wildcard,
            false,
        )?;
    }
    if let Some(offset) = &query.offset {
        check_safe_clause_expr(
            &offset.value,
            &source_table,
            table_alias,
            &table_masks,
            &masked_aliases,
            &masked_slots,
            has_wildcard,
            false,
        )?;
    }
    if let Some(fetch) = &query.fetch {
        if let Some(quantity) = &fetch.quantity {
            check_safe_clause_expr(
                quantity,
                &source_table,
                table_alias,
                &table_masks,
                &masked_aliases,
                &masked_slots,
                has_wildcard,
                false,
            )?;
        }
    }

    let mut relation_count = 0usize;
    let mut bad_relation = false;
    let _ = sqlparser::ast::visit_relations(query, |rel| {
        relation_count += 1;
        if rel != name {
            bad_relation = true;
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    if bad_relation || relation_count != 1 {
        return Err(OadsError::MaskPolicyError(
            "ghost branch query must reference only the target base table".into(),
        ));
    }

    Ok(GhostQueryPlan {
        table_masks,
        projections,
        has_wildcard,
    })
}

// ===========================================================================
// OADS-010 AgentWASM — Validated module store, fail-closed 0A000 exec
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WasmFunctionRecord {
    pub name: String,
    pub digest: String,
    pub size_bytes: usize,
    pub fuel_limit: u64,
    pub runtime_enabled: bool,
    pub registered_at_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RegisterWasmRequest {
    pub name: String,
    pub wasm_hex: String,
    #[serde(default = "default_fuel")]
    pub fuel_limit: u64,
}

fn default_fuel() -> u64 {
    1_000_000
}

pub struct AgentWasmStore {
    functions: DashMap<String, WasmFunctionRecord>,
}

impl Default for AgentWasmStore {
    fn default() -> Self {
        Self::new()
    }
}

impl AgentWasmStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            functions: DashMap::new(),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<WasmFunctionRecord>(storage, WASM_META_PREFIX)? {
            self.functions.insert(rec.name.clone(), rec);
        }
        Ok(())
    }

    pub fn register(&self, storage: &StorageEngine, req: RegisterWasmRequest) -> Result<WasmFunctionRecord, OadsError> {
        if !is_safe_ident(&req.name) {
            return Err(OadsError::WasmSandboxViolation(format!(
                "invalid WASM function name '{}'",
                req.name
            )));
        }
        if req.fuel_limit == 0 {
            return Err(OadsError::WasmSandboxViolation("fuel_limit must be > 0".into()));
        }
        let bytes = hex::decode(req.wasm_hex.trim())
            .map_err(|e| OadsError::WasmSandboxViolation(format!("invalid wasm_hex: {e}")))?;
        if bytes.len() > WASM_MAX_BYTES {
            return Err(OadsError::WasmSandboxViolation(format!(
                "module size {} exceeds limit {WASM_MAX_BYTES}",
                bytes.len()
            )));
        }
        if bytes.len() < 8 {
            return Err(OadsError::WasmSandboxViolation(
                "module shorter than 8-byte WASM header".into(),
            ));
        }
        if bytes.get(..4) != Some(&WASM_MAGIC) {
            return Err(OadsError::WasmSandboxViolation("invalid WASM magic bytes".into()));
        }
        if bytes.get(4..8) != Some(&WASM_VERSION_1) {
            return Err(OadsError::WasmSandboxViolation(
                "unsupported WASM binary version (expected v1)".into(),
            ));
        }
        let digest = oci_digest(&bytes);
        storage
            .put_raw_kv(format!("{WASM_BIN_PREFIX}{}", req.name).as_bytes(), &bytes)
            .map_err(|e| OadsError::Internal(e.to_string()))?;
        let rec = WasmFunctionRecord {
            name: req.name,
            digest,
            size_bytes: bytes.len(),
            fuel_limit: req.fuel_limit,
            runtime_enabled: cfg!(feature = "agent-wasm"),
            registered_at_secs: current_unix_secs(),
        };
        kv_put_json(storage, &format!("{WASM_META_PREFIX}{}", rec.name), &rec)?;
        self.functions.insert(rec.name.clone(), rec.clone());
        Ok(rec)
    }

    #[must_use]
    pub fn list(&self) -> Vec<WasmFunctionRecord> {
        let mut out: Vec<WasmFunctionRecord> = self.functions.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn exec(
        &self,
        storage: &StorageEngine,
        name: &str,
        entry: Option<&str>,
        args: &[i32],
    ) -> Result<serde_json::Value, OadsError> {
        let Some(meta) = self.functions.get(name).map(|e| e.value().clone()) else {
            return Err(OadsError::WasmSandboxViolation(format!(
                "WASM function '{name}' not registered"
            )));
        };
        #[cfg(not(feature = "agent-wasm"))]
        {
            let _ = (storage, entry, args, meta);
            Err(OadsError::FeatureNotSupported(format!(
                "agent-wasm execution runtime is disabled in this build (cannot execute '{name}')"
            )))
        }
        #[cfg(feature = "agent-wasm")]
        {
            let raw = storage
                .get_raw_kv(format!("{WASM_BIN_PREFIX}{name}").as_bytes())
                .map_err(|e| OadsError::Internal(e.to_string()))?
                .ok_or_else(|| OadsError::WasmSandboxViolation(format!("WASM binary '{name}' missing")))?;
            let res = super::wasm_sandbox::execute_module(&raw, entry, args, meta.fuel_limit)?;
            serde_json::to_value(res).map_err(|e| OadsError::Internal(format!("serialize wasm result: {e}")))
        }
    }
}

// ===========================================================================
// OADS-011 SemCacheWire — Role/tenant/epoch-scoped semantic cache
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SemCacheEntry {
    pub key: String,
    pub role: String,
    pub tenant_id: String,
    pub branch: String,
    pub query: String,
    pub response: String,
    pub epoch: (u64, u64, u64),
    pub digest: String,
    #[serde(default)]
    pub embedding: Option<Vec<f64>>,
    pub stored_at_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SemCachePutRequest {
    pub role: String,
    pub tenant_id: String,
    #[serde(default = "default_main")]
    pub branch: String,
    pub query: String,
    pub response: String,
    #[serde(default)]
    pub embedding: Option<Vec<f64>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SemCacheGetRequest {
    pub role: String,
    pub tenant_id: String,
    #[serde(default = "default_main")]
    pub branch: String,
    pub query: String,
    #[serde(default = "default_sim")]
    pub min_similarity: f64,
    #[serde(default)]
    pub embedding: Option<Vec<f64>>,
}

fn default_sim() -> f64 {
    0.75
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct SemCacheInvalidateRequest {
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
}

pub struct SemCacheStore {
    entries: DashMap<String, SemCacheEntry>,
}

impl Default for SemCacheStore {
    fn default() -> Self {
        Self::new()
    }
}

impl SemCacheStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: DashMap::new(),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<SemCacheEntry>(storage, SEMCACHE_PREFIX)? {
            self.entries.insert(rec.key.clone(), rec);
        }
        Ok(())
    }

    pub fn put(&self, db: &EmbeddedDatabase, req: SemCachePutRequest) -> Result<serde_json::Value, OadsError> {
        if req.role.trim().is_empty() || req.tenant_id.trim().is_empty() {
            return Err(OadsError::SemanticCacheError("role and tenant_id are required".into()));
        }
        let epoch = db.result_cache_epoch().parts();
        let norm = tokenize_ascii(&req.query).join(" ");
        let raw_key = format!("{}|{}|{}|{norm}", req.role, req.tenant_id, req.branch);
        let key = oci_digest(raw_key.as_bytes());
        let digest = oci_digest(req.response.as_bytes());
        let entry = SemCacheEntry {
            key: key.clone(),
            role: req.role,
            tenant_id: req.tenant_id,
            branch: req.branch,
            query: req.query,
            response: req.response,
            epoch,
            digest: digest.clone(),
            embedding: req.embedding,
            stored_at_secs: current_unix_secs(),
        };
        kv_put_json(&db.storage, &format!("{SEMCACHE_PREFIX}{key}"), &entry)?;
        self.entries.insert(key.clone(), entry);
        Ok(serde_json::json!({
            "status": "cached",
            "key": key,
            "digest": digest,
            "epoch": epoch,
        }))
    }

    pub fn get(&self, db: &EmbeddedDatabase, req: SemCacheGetRequest) -> Result<serde_json::Value, OadsError> {
        let cur_epoch = db.result_cache_epoch().parts();
        let q_tokens: BTreeSet<String> = tokenize_ascii(&req.query).into_iter().collect();
        let mut best: Option<(f64, SemCacheEntry)> = None;
        for item in self.entries.iter() {
            let e = item.value();
            if e.role != req.role || e.tenant_id != req.tenant_id || e.branch != req.branch {
                continue;
            }
            if e.epoch != cur_epoch {
                continue;
            }
            if e.query == req.query {
                return Ok(serde_json::json!({
                    "hit": true,
                    "similarity": 1.0,
                    "response": e.response,
                    "key": e.key,
                    "digest": e.digest,
                }));
            }
            let sim = if let (Some(ref qe), Some(ref ee)) = (&req.embedding, &e.embedding) {
                super::util::cosine_similarity(qe, ee).unwrap_or(0.0)
            } else {
                let e_tokens: BTreeSet<String> = tokenize_ascii(&e.query).into_iter().collect();
                let union = q_tokens.union(&e_tokens).count();
                if union == 0 {
                    0.0
                } else {
                    q_tokens.intersection(&e_tokens).count() as f64 / union as f64
                }
            };
            if sim >= req.min_similarity && best.as_ref().is_none_or(|(s, _)| sim > *s) {
                best = Some((sim, e.clone()));
            }
        }
        if let Some((sim, e)) = best {
            Ok(serde_json::json!({
                "hit": true,
                "similarity": sim,
                "response": e.response,
                "key": e.key,
                "digest": e.digest,
            }))
        } else {
            Ok(serde_json::json!({ "hit": false }))
        }
    }

    pub fn invalidate(
        &self,
        storage: &StorageEngine,
        req: &SemCacheInvalidateRequest,
    ) -> Result<serde_json::Value, OadsError> {
        let to_remove: Vec<String> = self
            .entries
            .iter()
            .filter(|item| {
                let e = item.value();
                req.tenant_id.as_deref().is_none_or(|t| e.tenant_id == t)
                    && req.branch.as_deref().is_none_or(|b| e.branch == b)
            })
            .map(|item| item.key().clone())
            .collect();
        for k in &to_remove {
            self.entries.remove(k);
            let _ = kv_delete(storage, &format!("{SEMCACHE_PREFIX}{k}"));
        }
        Ok(serde_json::json!({ "removed": to_remove.len() }))
    }
}

// ===========================================================================
// OADS-012 ContractSQL — Ephemeral DDL rehearsal + code-graph AST guard
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnLensRecord {
    pub source_column: String,
    pub target_column: String,
    #[serde(default)]
    pub default_expr: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaContractRecord {
    pub name: String,
    pub version: u32,
    pub table: String,
    pub required_columns: Vec<String>,
    #[serde(default)]
    pub lenses: Vec<ColumnLensRecord>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ValidateDdlRequest {
    pub table: String,
    pub ddl_sql: String,
    #[serde(default)]
    pub contract: Option<String>,
}

pub struct ContractSqlStore {
    contracts: DashMap<String, SchemaContractRecord>,
}

impl Default for ContractSqlStore {
    fn default() -> Self {
        Self::new()
    }
}

impl ContractSqlStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            contracts: DashMap::new(),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<SchemaContractRecord>(storage, CONTRACT_PREFIX)? {
            self.contracts.insert(rec.name.clone(), rec);
        }
        Ok(())
    }

    pub fn put_contract(
        &self,
        storage: &StorageEngine,
        rec: SchemaContractRecord,
    ) -> Result<SchemaContractRecord, OadsError> {
        if !is_safe_ident(&rec.name) || !is_safe_ident(&rec.table) {
            return Err(OadsError::ContractViolation("invalid contract name or table".into()));
        }
        kv_put_json(storage, &format!("{CONTRACT_PREFIX}{}", rec.name), &rec)?;
        self.contracts.insert(rec.name.clone(), rec.clone());
        Ok(rec)
    }

    #[must_use]
    pub fn list(&self) -> Vec<SchemaContractRecord> {
        let mut out: Vec<SchemaContractRecord> = self.contracts.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn validate_ddl(
        &self,
        db: &EmbeddedDatabase,
        req: &ValidateDdlRequest,
    ) -> Result<serde_json::Value, OadsError> {
        ensure_relation_not_private(db, "main", &req.table)?;
        if !is_safe_ident(&req.table) {
            return Err(OadsError::ContractViolation(format!("invalid table '{}'", req.table)));
        }
        ensure_sql_no_private_tables(db, "main", &req.ddl_sql, false)?;
        let pre_cols: Vec<String> = db
            .storage
            .catalog()
            .get_table_schema(&req.table)
            .map(|s| s.columns.iter().map(|c| c.name.clone()).collect())
            .unwrap_or_default();

        let static_drops = extract_dropped_columns(&req.ddl_sql);
        let post_cols = if !static_drops.is_empty() {
            pre_cols
                .iter()
                .filter(|old| !static_drops.iter().any(|d| d.eq_ignore_ascii_case(old)))
                .cloned()
                .collect()
        } else {
            let temp_branch = format!(
                "_oads_contract_{}",
                uuid::Uuid::new_v4()
                    .simple()
                    .to_string()
                    .chars()
                    .take(12)
                    .collect::<String>()
            );
            db.storage
                .create_branch(&temp_branch, Some("main"), BranchOptions::default())
                .map_err(|e| OadsError::ContractViolation(format!("rehearsal branch failed: {e}")))?;

            let post_result = (|| -> Result<Vec<String>, OadsError> {
                execute_on_branch(db, &temp_branch, &req.ddl_sql)
                    .map_err(|e| OadsError::ContractViolation(format!("DDL rehearsal failed: {e}")))?;
                let (cols, _) = query_on_branch(
                    db,
                    &temp_branch,
                    &format!("SELECT * FROM {} LIMIT 0", quote_table_name(&req.table)),
                    true,
                )
                .map_err(|e| OadsError::ContractViolation(format!("post-DDL schema inspect failed: {e}")))?;
                Ok(cols)
            })();
            let _ = db.storage.drop_branch(&temp_branch, true);
            post_result?
        };

        for item in self.contracts.iter() {
            let c = item.value();
            if let Some(ref only) = req.contract {
                if &c.name != only {
                    continue;
                }
            }
            if !c.table.eq_ignore_ascii_case(&req.table) {
                continue;
            }
            for needed in &c.required_columns {
                let present = post_cols.iter().any(|col| col.eq_ignore_ascii_case(needed));
                let bridged = c.lenses.iter().any(|l| l.target_column.eq_ignore_ascii_case(needed));
                if !present && !bridged {
                    return Err(OadsError::ContractViolation(format!(
                        "contract '{}' v{} missing required column '{needed}' on table '{}'",
                        c.name, c.version, c.table
                    )));
                }
            }
        }

        let dropped_cols: Vec<String> = pre_cols
            .into_iter()
            .filter(|old| !post_cols.iter().any(|p| p.eq_ignore_ascii_case(old)))
            .collect();
        let ast_refs_found = 0usize;
        #[cfg(feature = "code-graph")]
        if !dropped_cols.is_empty() && db.storage.catalog().get_table_schema("_hdb_code_symbols").is_ok() {
            for col in &dropped_cols {
                if let Ok(defs) =
                    crate::code_graph::lsp_definition(db, col, &crate::code_graph::DefinitionHint::default())
                {
                    for def in defs {
                        if let Ok(refs) = crate::code_graph::lsp_references(db, def.symbol_id) {
                            if !refs.is_empty() {
                                let loc = refs
                                    .first()
                                    .map(|r| format!("{}:{}", r.path, r.line))
                                    .unwrap_or_else(|| def.path.clone());
                                return Err(OadsError::ContractViolation(format!(
                                    "code-graph AST guard blocked dropping '{}.{}': {} active code reference(s) (e.g. {loc})",
                                    req.table,
                                    col,
                                    refs.len()
                                )));
                            }
                        }
                    }
                }
            }
        }

        Ok(serde_json::json!({
            "valid": true,
            "table": req.table,
            "rehearsed": static_drops.is_empty(),
            "columns_after": post_cols,
            "dropped_columns": dropped_cols,
            "code_graph_refs": ast_refs_found,
        }))
    }
}

fn extract_dropped_columns(ddl_sql: &str) -> Vec<String> {
    let toks: Vec<&str> = ddl_sql.split_ascii_whitespace().collect();
    let mut out = Vec::new();
    let mut i = 0usize;
    while let Some(tok) = toks.get(i) {
        if tok.eq_ignore_ascii_case("DROP") {
            let mut next = i.saturating_add(1);
            if toks.get(next).is_some_and(|w| w.eq_ignore_ascii_case("COLUMN")) {
                next = next.saturating_add(1);
            } else {
                i = i.saturating_add(1);
                continue;
            }
            if toks.get(next).is_some_and(|w| w.eq_ignore_ascii_case("IF"))
                && toks
                    .get(next.saturating_add(1))
                    .is_some_and(|w| w.eq_ignore_ascii_case("EXISTS"))
            {
                next = next.saturating_add(2);
            }
            if let Some(col) = toks.get(next) {
                let clean = col.trim_matches(|c: char| matches!(c, '"' | ',' | ';'));
                if !clean.is_empty() {
                    out.push(clean.to_string());
                }
            }
            i = next.saturating_add(1);
        } else {
            i = i.saturating_add(1);
        }
    }
    out
}

// ===========================================================================
// OADS-013 DataLease — Time-bounded table/row capability leases
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataLeaseRecord {
    pub lease_id: String,
    pub principal: String,
    pub tables: Vec<String>,
    pub max_rows: u64,
    pub created_at_secs: u64,
    pub expires_at_unix_secs: u64,
    #[serde(default)]
    pub client_key_hash: Option<String>,
    pub revoked: bool,
    pub token_digest: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateLeaseRequest {
    pub lease_id: String,
    pub principal: String,
    pub tables: Vec<String>,
    pub max_rows: u64,
    pub ttl_secs: u64,
    #[serde(default)]
    pub client_key_hash: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CheckLeaseRequest {
    pub lease_id: String,
    pub table: String,
    pub requested_rows: u64,
    #[serde(default)]
    pub presented_key_hash: Option<String>,
}

pub struct DataLeaseStore {
    leases: DashMap<String, DataLeaseRecord>,
}

impl Default for DataLeaseStore {
    fn default() -> Self {
        Self::new()
    }
}

impl DataLeaseStore {
    #[must_use]
    pub fn new() -> Self {
        Self { leases: DashMap::new() }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<DataLeaseRecord>(storage, LEASE_PREFIX)? {
            self.leases.insert(rec.lease_id.clone(), rec);
        }
        Ok(())
    }

    pub fn create(
        &self,
        storage: &StorageEngine,
        signer: &DprSigner,
        req: CreateLeaseRequest,
    ) -> Result<DataLeaseRecord, OadsError> {
        if !is_safe_ident(&req.lease_id) || req.principal.trim().is_empty() || req.tables.is_empty() {
            return Err(OadsError::LeaseDenied(
                "lease requires valid lease_id, principal, and non-empty tables".into(),
            ));
        }
        for t in &req.tables {
            if t.trim() == "*" || is_hidden_table(t) {
                return Err(OadsError::LeaseDenied(format!(
                    "lease cannot include wildcard or internal table '{t}'"
                )));
            }
        }
        if req.max_rows == 0 || req.ttl_secs == 0 {
            return Err(OadsError::LeaseDenied("max_rows and ttl_secs must be > 0".into()));
        }
        let now = current_unix_secs();
        let expires = now.saturating_add(req.ttl_secs);
        let sig_payload = format!(
            "{}|{}|{}|{}|{expires}",
            req.lease_id,
            req.principal,
            req.tables.join(","),
            req.max_rows
        );
        let sig = hmac_sha256_hex(&signer.hmac_secret(), sig_payload.as_bytes());
        let rec = DataLeaseRecord {
            lease_id: req.lease_id,
            principal: req.principal,
            tables: req.tables,
            max_rows: req.max_rows,
            created_at_secs: now,
            expires_at_unix_secs: expires,
            client_key_hash: req.client_key_hash,
            revoked: false,
            token_digest: format!("sha256:{sig}"),
        };
        kv_put_json(storage, &format!("{LEASE_PREFIX}{}", rec.lease_id), &rec)?;
        self.leases.insert(rec.lease_id.clone(), rec.clone());
        Ok(rec)
    }

    #[must_use]
    pub fn list(&self) -> Vec<DataLeaseRecord> {
        let mut out: Vec<DataLeaseRecord> = self.leases.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.lease_id.cmp(&b.lease_id));
        out
    }

    pub fn check(&self, req: &CheckLeaseRequest) -> Result<serde_json::Value, OadsError> {
        let lease = self
            .leases
            .get(&req.lease_id)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::LeaseDenied(format!("lease '{}' not found", req.lease_id)))?;
        if lease.revoked {
            return Err(OadsError::LeaseDenied(format!("lease '{}' is revoked", lease.lease_id)));
        }
        if current_unix_secs() > lease.expires_at_unix_secs {
            return Err(OadsError::LeaseDenied(format!(
                "lease '{}' has expired",
                lease.lease_id
            )));
        }
        if let Some(ref expected) = lease.client_key_hash {
            if req.presented_key_hash.as_deref() != Some(expected.as_str()) {
                return Err(OadsError::LeaseDenied(format!(
                    "lease '{}' key hash mismatch",
                    lease.lease_id
                )));
            }
        }
        if !table_matches(&lease.tables, &req.table) {
            return Err(OadsError::LeaseDenied(format!(
                "lease '{}' does not permit table '{}'",
                lease.lease_id, req.table
            )));
        }
        if req.requested_rows > lease.max_rows {
            return Err(OadsError::LeaseDenied(format!(
                "lease '{}' row cap exceeded ({} > {})",
                lease.lease_id, req.requested_rows, lease.max_rows
            )));
        }
        Ok(serde_json::json!({
            "allowed": true,
            "lease_id": lease.lease_id,
            "table": req.table,
            "requested_rows": req.requested_rows,
            "max_rows": lease.max_rows,
        }))
    }

    pub fn revoke(&self, storage: &StorageEngine, lease_id: &str) -> Result<DataLeaseRecord, OadsError> {
        let mut lease = self
            .leases
            .get(lease_id)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::LeaseDenied(format!("lease '{lease_id}' not found")))?;
        lease.revoked = true;
        kv_put_json(storage, &format!("{LEASE_PREFIX}{}", lease.lease_id), &lease)?;
        self.leases.insert(lease.lease_id.clone(), lease.clone());
        Ok(lease)
    }

    pub fn execute_leased(
        &self,
        db: &EmbeddedDatabase,
        lease_id: &str,
        req: &ExecuteLeaseRequest,
    ) -> Result<serde_json::Value, OadsError> {
        if !is_read_only_sql(&req.sql) {
            return Err(OadsError::LeaseDenied(
                "leased execute supports read-only SQL only".into(),
            ));
        }
        ensure_relation_not_private(db, &req.branch, &req.table)?;
        ensure_sql_no_private_tables(db, &req.branch, &req.sql, true)?;
        let _ = self.check(&CheckLeaseRequest {
            lease_id: lease_id.to_string(),
            table: req.table.clone(),
            requested_rows: 1,
            presented_key_hash: req.presented_key_hash.clone(),
        })?;
        let lease = self
            .leases
            .get(lease_id)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::LeaseDenied(format!("lease '{lease_id}' not found")))?;
        let rels = collect_sql_non_cte_relations(&req.sql).map_err(|e| OadsError::LeaseDenied(e.to_string()))?;
        for rel in &rels {
            let is_priv = is_hidden_table(rel)
                || db
                    .with_request_branch_scope(&req.branch, || Ok(view_reads_private_table(db, rel)))
                    .unwrap_or(true);
            if is_priv || !table_matches(&lease.tables, rel) {
                return Err(OadsError::LeaseDenied(format!(
                    "lease '{}' does not permit relation '{rel}'",
                    lease.lease_id
                )));
            }
        }
        let (cols, rows) =
            query_on_branch(db, &req.branch, &req.sql, true).map_err(|e| OadsError::LeaseDenied(e.to_string()))?;
        let _ = self.check(&CheckLeaseRequest {
            lease_id: lease_id.to_string(),
            table: req.table.clone(),
            requested_rows: rows.len() as u64,
            presented_key_hash: req.presented_key_hash.clone(),
        })?;
        Ok(serde_json::json!({
            "lease_id": lease_id,
            "table": req.table,
            "columns": cols,
            "row_count": rows.len(),
            "rows": json_rows_from_tuples(&rows),
        }))
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExecuteLeaseRequest {
    pub table: String,
    pub sql: String,
    #[serde(default = "default_main")]
    pub branch: String,
    #[serde(default)]
    pub presented_key_hash: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GhostExportRequest {
    pub table: String,
}
