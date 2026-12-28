#![forbid(unsafe_code)]
//! Wave 3 Open Agent-Data Standards (`OADS-014`–`OADS-020`) storage-backed runtimes:
//! AWP, KVSQL, CausalTrace, BudgetSQL, SemanticSQL, MeshSync, and ShadowCut.

use base64::Engine as _;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use super::core::error::OadsError;
use super::util::{
    cosine_similarity, current_scn, current_unix_secs, ensure_sql_no_private_tables, is_read_only_sql, is_safe_ident,
    json_rows_from_tuples, kv_delete, kv_get_json, kv_load_prefix_json, kv_put_json, oci_digest, query_on_branch,
};
use crate::storage::{BranchOptions, StorageEngine};
use crate::EmbeddedDatabase;

const AWP_PREFIX: &str = "oads:awp:";
const KVSQL_META_PREFIX: &str = "oads:kvsql:meta:";
const KVSQL_DATA_PREFIX: &str = "oads:kvsql:data:";
const TRACE_PREFIX: &str = "oads:trace:";
const SEMCONST_PREFIX: &str = "oads:semconst:";
const MESH_PREFIX: &str = "oads:mesh:";
const SHADOW_PREFIX: &str = "oads:shadow:";
const GENESIS_HASH: &str = "sha256:0000000000000000000000000000000000000000000000000000000000000000";

// ===========================================================================
// OADS-014 AWP — Agent World Protocol
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlackboardEntry {
    pub kind: String,
    pub key: String,
    pub value: serde_json::Value,
    pub author: String,
    pub ts_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentWorldRecord {
    pub world_id: String,
    pub base_branch: String,
    pub world_branch: String,
    pub max_agents: u32,
    pub hibernated: bool,
    pub participants: Vec<String>,
    pub blackboard: Vec<BlackboardEntry>,
    pub created_at_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateWorldRequest {
    pub world_id: String,
    #[serde(default = "default_main")]
    pub base_branch: String,
    #[serde(default = "default_max_agents")]
    pub max_agents: u32,
}

fn default_main() -> String {
    "main".to_string()
}

fn default_max_agents() -> u32 {
    8
}

#[derive(Debug, Clone, Deserialize)]
pub struct JoinWorldRequest {
    pub agent_id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BlackboardPostRequest {
    pub kind: String,
    pub key: String,
    pub value: serde_json::Value,
    #[serde(default = "default_agent")]
    pub author: String,
}

fn default_agent() -> String {
    "agent".to_string()
}

pub struct AwpStore {
    worlds: DashMap<String, AgentWorldRecord>,
}

impl Default for AwpStore {
    fn default() -> Self {
        Self::new()
    }
}

impl AwpStore {
    #[must_use]
    pub fn new() -> Self {
        Self { worlds: DashMap::new() }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<AgentWorldRecord>(storage, AWP_PREFIX)? {
            self.worlds.insert(rec.world_id.clone(), rec);
        }
        Ok(())
    }

    pub fn create_world(&self, db: &EmbeddedDatabase, req: CreateWorldRequest) -> Result<AgentWorldRecord, OadsError> {
        if !is_safe_ident(&req.world_id) {
            return Err(OadsError::WorldProtocolError(format!(
                "invalid world_id '{}'",
                req.world_id
            )));
        }
        if req.max_agents == 0 {
            return Err(OadsError::WorldProtocolError("max_agents must be >= 1".into()));
        }
        if req.base_branch != "main" && db.storage.resolve_active_branch(&req.base_branch).is_err() {
            return Err(OadsError::WorldProtocolError(format!(
                "base_branch '{}' is not active",
                req.base_branch
            )));
        }
        let world_branch = format!("_awp_{}", req.world_id);
        if db.storage.resolve_active_branch(&world_branch).is_err() {
            db.storage
                .create_branch(&world_branch, Some(&req.base_branch), BranchOptions::default())
                .map_err(|e| OadsError::WorldProtocolError(format!("create world branch '{world_branch}': {e}")))?;
        }
        let rec = AgentWorldRecord {
            world_id: req.world_id,
            base_branch: req.base_branch,
            world_branch,
            max_agents: req.max_agents,
            hibernated: false,
            participants: Vec::new(),
            blackboard: Vec::new(),
            created_at_secs: current_unix_secs(),
        };
        kv_put_json(&db.storage, &format!("{AWP_PREFIX}{}", rec.world_id), &rec)?;
        self.worlds.insert(rec.world_id.clone(), rec.clone());
        Ok(rec)
    }

    #[must_use]
    pub fn list_worlds(&self) -> Vec<AgentWorldRecord> {
        let mut out: Vec<AgentWorldRecord> = self.worlds.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.world_id.cmp(&b.world_id));
        out
    }

    pub fn join_world(
        &self,
        storage: &StorageEngine,
        world_id: &str,
        agent_id: &str,
    ) -> Result<AgentWorldRecord, OadsError> {
        let mut rec = self
            .worlds
            .get(world_id)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::WorldProtocolError(format!("world '{world_id}' not found")))?;
        if !rec.participants.iter().any(|p| p == agent_id) {
            if rec.participants.len() >= rec.max_agents as usize {
                return Err(OadsError::WorldProtocolError(format!(
                    "world '{world_id}' reached max_agents ({})",
                    rec.max_agents
                )));
            }
            rec.participants.push(agent_id.to_string());
            rec.participants.sort();
        }
        kv_put_json(storage, &format!("{AWP_PREFIX}{}", rec.world_id), &rec)?;
        self.worlds.insert(rec.world_id.clone(), rec.clone());
        Ok(rec)
    }

    pub fn post_blackboard(
        &self,
        storage: &StorageEngine,
        world_id: &str,
        req: BlackboardPostRequest,
    ) -> Result<AgentWorldRecord, OadsError> {
        let kind = req.kind.to_ascii_uppercase();
        if !matches!(kind.as_str(), "BELIEF" | "CLAIM" | "TASK_LEASE") {
            return Err(OadsError::WorldProtocolError(format!(
                "invalid blackboard kind '{kind}'; expected BELIEF|CLAIM|TASK_LEASE"
            )));
        }
        let mut rec = self
            .worlds
            .get(world_id)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::WorldProtocolError(format!("world '{world_id}' not found")))?;
        rec.blackboard.push(BlackboardEntry {
            kind,
            key: req.key,
            value: req.value,
            author: req.author,
            ts_secs: current_unix_secs(),
        });
        kv_put_json(storage, &format!("{AWP_PREFIX}{}", rec.world_id), &rec)?;
        self.worlds.insert(rec.world_id.clone(), rec.clone());
        Ok(rec)
    }

    pub fn set_hibernated(
        &self,
        storage: &StorageEngine,
        world_id: &str,
        hibernated: bool,
    ) -> Result<AgentWorldRecord, OadsError> {
        let mut rec = self
            .worlds
            .get(world_id)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::WorldProtocolError(format!("world '{world_id}' not found")))?;
        rec.hibernated = hibernated;
        kv_put_json(storage, &format!("{AWP_PREFIX}{}", rec.world_id), &rec)?;
        self.worlds.insert(rec.world_id.clone(), rec.clone());
        Ok(rec)
    }

    pub fn get_blackboard(
        &self,
        world_id: &str,
        kind_filter: Option<&str>,
        query_filter: Option<&str>,
    ) -> Result<Vec<BlackboardEntry>, OadsError> {
        let rec = self
            .worlds
            .get(world_id)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::WorldProtocolError(format!("world '{world_id}' not found")))?;
        let out = rec
            .blackboard
            .into_iter()
            .filter(|e| kind_filter.is_none_or(|k| e.kind.eq_ignore_ascii_case(k)))
            .filter(|e| {
                query_filter.is_none_or(|q| {
                    let ql = q.to_ascii_lowercase();
                    e.key.to_ascii_lowercase().contains(&ql) || e.value.to_string().to_ascii_lowercase().contains(&ql)
                })
            })
            .collect();
        Ok(out)
    }
}

// ===========================================================================
// OADS-015 KVSQL — Content-addressed KV-cache block store
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KvBlockMeta {
    pub namespace: String,
    pub prefix_hash: String,
    pub layer_index: u32,
    pub digest: String,
    pub size_bytes: u64,
    pub stored_at_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PutKvBlockRequest {
    pub namespace: String,
    pub prefix_hash: String,
    pub layer_index: u32,
    pub payload_b64: String,
}

pub struct KvSqlStore;

impl Default for KvSqlStore {
    fn default() -> Self {
        Self::new()
    }
}

impl KvSqlStore {
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    fn key_suffix(ns: &str, prefix_hash: &str, layer_index: u32) -> String {
        format!("{ns}:{prefix_hash}:{layer_index}")
    }

    pub fn put_block(&self, storage: &StorageEngine, req: PutKvBlockRequest) -> Result<KvBlockMeta, OadsError> {
        if !is_safe_ident(&req.namespace) || !is_safe_ident(&req.prefix_hash) {
            return Err(OadsError::KvStoreError("invalid namespace or prefix_hash".into()));
        }
        let payload = base64::engine::general_purpose::STANDARD
            .decode(req.payload_b64.trim())
            .map_err(|e| OadsError::KvStoreError(format!("invalid base64 payload: {e}")))?;
        let digest = oci_digest(&payload);
        let suffix = Self::key_suffix(&req.namespace, &req.prefix_hash, req.layer_index);
        let meta = KvBlockMeta {
            namespace: req.namespace,
            prefix_hash: req.prefix_hash,
            layer_index: req.layer_index,
            digest,
            size_bytes: payload.len() as u64,
            stored_at_secs: current_unix_secs(),
        };
        storage
            .put_raw_kv(format!("{KVSQL_DATA_PREFIX}{suffix}").as_bytes(), &payload)
            .map_err(|e| OadsError::KvStoreError(e.to_string()))?;
        kv_put_json(storage, &format!("{KVSQL_META_PREFIX}{suffix}"), &meta)?;
        Ok(meta)
    }

    pub fn get_block(
        &self,
        storage: &StorageEngine,
        ns: &str,
        prefix_hash: &str,
        layer_index: u32,
    ) -> Result<serde_json::Value, OadsError> {
        let suffix = Self::key_suffix(ns, prefix_hash, layer_index);
        let meta: KvBlockMeta = kv_get_json(storage, &format!("{KVSQL_META_PREFIX}{suffix}"))?
            .ok_or_else(|| OadsError::KvStoreError(format!("kv block '{suffix}' not found")))?;
        let raw = storage
            .get_raw_kv(format!("{KVSQL_DATA_PREFIX}{suffix}").as_bytes())
            .map_err(|e| OadsError::KvStoreError(e.to_string()))?
            .ok_or_else(|| OadsError::KvStoreError(format!("kv block payload '{suffix}' missing")))?;
        Ok(serde_json::json!({
            "meta": meta,
            "payload_b64": base64::engine::general_purpose::STANDARD.encode(raw),
        }))
    }

    pub fn delete_block(
        &self,
        storage: &StorageEngine,
        ns: &str,
        prefix_hash: &str,
        layer_index: u32,
    ) -> Result<bool, OadsError> {
        let suffix = Self::key_suffix(ns, prefix_hash, layer_index);
        let existed = storage
            .get_raw_kv(format!("{KVSQL_META_PREFIX}{suffix}").as_bytes())
            .map_err(|e| OadsError::KvStoreError(e.to_string()))?
            .is_some();
        kv_delete(storage, &format!("{KVSQL_META_PREFIX}{suffix}"))?;
        kv_delete(storage, &format!("{KVSQL_DATA_PREFIX}{suffix}"))?;
        Ok(existed)
    }

    pub fn list_prefix(
        &self,
        storage: &StorageEngine,
        ns: &str,
        prefix_hash: &str,
    ) -> Result<Vec<KvBlockMeta>, OadsError> {
        let prefix = format!("{KVSQL_META_PREFIX}{ns}:{prefix_hash}:");
        let mut out: Vec<KvBlockMeta> = kv_load_prefix_json::<KvBlockMeta>(storage, &prefix)?
            .into_iter()
            .map(|(_, m)| m)
            .collect();
        out.sort_by_key(|m| m.layer_index);
        Ok(out)
    }
}

// ===========================================================================
// OADS-016 CausalTrace — Hash-chained replay receipts
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CausalReceiptRecord {
    pub seq: u64,
    pub trace_id: String,
    pub branch: String,
    pub sql: String,
    pub as_of_scn: u64,
    pub row_count: u64,
    pub prev_chain_hash: String,
    pub digest: String,
    pub recorded_at_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RecordTraceRequest {
    pub trace_id: String,
    #[serde(default = "default_main")]
    pub branch: String,
    pub sql: String,
}

pub struct CausalTraceStore {
    traces: DashMap<String, CausalReceiptRecord>,
    tip: parking_lot::Mutex<(u64, String)>,
}

impl Default for CausalTraceStore {
    fn default() -> Self {
        Self::new()
    }
}

impl CausalTraceStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            traces: DashMap::new(),
            tip: parking_lot::Mutex::new((0, GENESIS_HASH.to_string())),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        let mut best = (0u64, GENESIS_HASH.to_string());
        for (_, rec) in kv_load_prefix_json::<CausalReceiptRecord>(storage, TRACE_PREFIX)? {
            if rec.seq > best.0 {
                best = (rec.seq, rec.digest.clone());
            }
            self.traces.insert(rec.trace_id.clone(), rec);
        }
        *self.tip.lock() = best;
        Ok(())
    }

    pub fn record(&self, db: &EmbeddedDatabase, req: RecordTraceRequest) -> Result<CausalReceiptRecord, OadsError> {
        if !is_safe_ident(&req.trace_id) {
            return Err(OadsError::CausalTraceError(format!(
                "invalid trace_id '{}'",
                req.trace_id
            )));
        }
        let scn = current_scn(db);
        let row_count = if is_read_only_sql(&req.sql) {
            ensure_sql_no_private_tables(db, &req.branch, &req.sql, true)?;
            let (_, rows) = query_on_branch(db, &req.branch, &req.sql, true)
                .map_err(|e| OadsError::CausalTraceError(e.to_string()))?;
            rows.len() as u64
        } else {
            return Err(OadsError::CausalTraceError(
                "causaltrace record executes read-only SQL snapshots".into(),
            ));
        };

        let mut tip = self.tip.lock();
        let seq = tip.0.saturating_add(1);
        let prev_chain_hash = tip.1.clone();
        let payload = serde_json::json!({
            "seq": seq,
            "trace_id": req.trace_id,
            "branch": req.branch,
            "sql": req.sql,
            "as_of_scn": scn,
            "row_count": row_count,
            "prev_chain_hash": prev_chain_hash,
        })
        .to_string();
        let digest = oci_digest(payload.as_bytes());
        let rec = CausalReceiptRecord {
            seq,
            trace_id: req.trace_id,
            branch: req.branch,
            sql: req.sql,
            as_of_scn: scn,
            row_count,
            prev_chain_hash,
            digest: digest.clone(),
            recorded_at_secs: current_unix_secs(),
        };
        kv_put_json(&db.storage, &format!("{TRACE_PREFIX}{seq:020}_{}", rec.trace_id), &rec)?;
        *tip = (seq, digest);
        self.traces.insert(rec.trace_id.clone(), rec.clone());
        Ok(rec)
    }

    pub fn get(&self, trace_id: &str) -> Result<CausalReceiptRecord, OadsError> {
        self.traces
            .get(trace_id)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::CausalTraceError(format!("trace '{trace_id}' not found")))
    }

    #[must_use]
    pub fn list(&self) -> Vec<CausalReceiptRecord> {
        let mut out: Vec<CausalReceiptRecord> = self.traces.iter().map(|e| e.value().clone()).collect();
        out.sort_by_key(|r| r.seq);
        out
    }

    #[must_use]
    pub fn verify_chain(&self) -> serde_json::Value {
        let records = self.list();
        let mut expected_prev = GENESIS_HASH.to_string();
        for rec in &records {
            if rec.prev_chain_hash != expected_prev {
                return serde_json::json!({
                    "valid": false,
                    "broken_at_seq": rec.seq,
                    "trace_id": rec.trace_id,
                    "reason": "prev_chain_hash mismatch",
                });
            }
            let payload = serde_json::json!({
                "seq": rec.seq,
                "trace_id": rec.trace_id,
                "branch": rec.branch,
                "sql": rec.sql,
                "as_of_scn": rec.as_of_scn,
                "row_count": rec.row_count,
                "prev_chain_hash": rec.prev_chain_hash,
            })
            .to_string();
            let recomputed = oci_digest(payload.as_bytes());
            if recomputed != rec.digest {
                return serde_json::json!({
                    "valid": false,
                    "broken_at_seq": rec.seq,
                    "trace_id": rec.trace_id,
                    "reason": "digest mismatch",
                });
            }
            expected_prev = rec.digest.clone();
        }
        serde_json::json!({
            "valid": true,
            "count": records.len(),
            "tip_digest": expected_prev,
        })
    }

    pub fn replay(&self, db: &EmbeddedDatabase, trace_id: &str) -> Result<serde_json::Value, OadsError> {
        let rec = self.get(trace_id)?;
        ensure_sql_no_private_tables(db, &rec.branch, &rec.sql, true)?;
        let (_, rows) = query_on_branch(db, &rec.branch, &rec.sql, true)
            .map_err(|e| OadsError::CausalTraceError(format!("replay failed: {e}")))?;
        let observed_rows = rows.len() as u64;
        Ok(serde_json::json!({
            "trace_id": rec.trace_id,
            "branch": rec.branch,
            "recorded_rows": rec.row_count,
            "replayed_rows": observed_rows,
            "parity": observed_rows == rec.row_count,
            "digest": rec.digest,
        }))
    }
}

// ===========================================================================
// OADS-017 BudgetSQL — Row/latency budget enforcement (HTTP 429 [BS001])
// ===========================================================================

#[derive(Debug, Clone, Deserialize)]
pub struct BudgetEvaluateRequest {
    pub max_latency_ms: u64,
    pub max_rows_scanned: u64,
    #[serde(default)]
    pub estimated_rows: Option<u64>,
    #[serde(default)]
    pub allow_approximate: bool,
    #[serde(default)]
    pub sql: Option<String>,
    #[serde(default = "default_main")]
    pub branch: String,
}

pub fn evaluate_budget(db: &EmbeddedDatabase, req: &BudgetEvaluateRequest) -> Result<serde_json::Value, OadsError> {
    let estimated = if let Some(est) = req.estimated_rows {
        est
    } else if let Some(ref sql) = req.sql {
        ensure_sql_no_private_tables(db, &req.branch, sql, true)?;
        let (_, rows) =
            query_on_branch(db, &req.branch, sql, true).map_err(|e| OadsError::InvalidSyntax(e.to_string()))?;
        rows.len() as u64
    } else {
        0
    };
    if estimated <= req.max_rows_scanned {
        return Ok(serde_json::json!({
            "allowed": true,
            "approximate": false,
            "estimated_rows": estimated,
            "max_rows_scanned": req.max_rows_scanned,
            "max_latency_ms": req.max_latency_ms,
        }));
    }
    if req.allow_approximate {
        return Ok(serde_json::json!({
            "allowed": true,
            "approximate": true,
            "estimated_rows": estimated,
            "max_rows_scanned": req.max_rows_scanned,
            "max_latency_ms": req.max_latency_ms,
        }));
    }
    Err(OadsError::BudgetExceeded(format!(
        "estimated scan {estimated} rows exceeds budget {} rows",
        req.max_rows_scanned
    )))
}

// ===========================================================================
// OADS-018 SemanticSQL — Vector similarity integrity constraints
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SemanticConstraintRecord {
    pub name: String,
    pub table: String,
    pub column: String,
    pub min_similarity: f64,
    #[serde(default)]
    pub reference_vector: Option<Vec<f64>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SemanticCheckRequest {
    pub name: String,
    pub vector: Vec<f64>,
    #[serde(default)]
    pub reference_vector: Option<Vec<f64>>,
}

pub struct SemanticSqlStore {
    constraints: DashMap<String, SemanticConstraintRecord>,
}

impl Default for SemanticSqlStore {
    fn default() -> Self {
        Self::new()
    }
}

impl SemanticSqlStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            constraints: DashMap::new(),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<SemanticConstraintRecord>(storage, SEMCONST_PREFIX)? {
            self.constraints.insert(rec.name.clone(), rec);
        }
        Ok(())
    }

    pub fn put_constraint(
        &self,
        storage: &StorageEngine,
        rec: SemanticConstraintRecord,
    ) -> Result<SemanticConstraintRecord, OadsError> {
        if !is_safe_ident(&rec.name) {
            return Err(OadsError::SemanticConstraintViolation(format!(
                "invalid constraint name '{}'",
                rec.name
            )));
        }
        if !rec.min_similarity.is_finite() || !(0.0..=1.0).contains(&rec.min_similarity) {
            return Err(OadsError::SemanticConstraintViolation(
                "min_similarity must be between 0.0 and 1.0".into(),
            ));
        }
        kv_put_json(storage, &format!("{SEMCONST_PREFIX}{}", rec.name), &rec)?;
        self.constraints.insert(rec.name.clone(), rec.clone());
        Ok(rec)
    }

    #[must_use]
    pub fn list(&self) -> Vec<SemanticConstraintRecord> {
        let mut out: Vec<SemanticConstraintRecord> = self.constraints.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn check(&self, req: &SemanticCheckRequest) -> Result<serde_json::Value, OadsError> {
        let c = self
            .constraints
            .get(&req.name)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::SemanticConstraintViolation(format!("constraint '{}' not found", req.name)))?;
        let reference = req
            .reference_vector
            .as_deref()
            .or(c.reference_vector.as_deref())
            .ok_or_else(|| {
                OadsError::SemanticConstraintViolation(format!("constraint '{}' requires a reference_vector", req.name))
            })?;
        let sim = cosine_similarity(&req.vector, reference).ok_or_else(|| {
            OadsError::SemanticConstraintViolation("vectors must be non-empty, finite, and equal length".into())
        })?;
        if sim < c.min_similarity {
            return Err(OadsError::SemanticConstraintViolation(format!(
                "constraint '{}' on {}.{} failed: similarity {:.4} < {:.4}",
                c.name, c.table, c.column, sim, c.min_similarity
            )));
        }
        Ok(serde_json::json!({
            "valid": true,
            "constraint": c.name,
            "similarity": sim,
            "min_similarity": c.min_similarity,
        }))
    }

    pub fn validate_row(
        &self,
        table: &str,
        column: &str,
        vector: &[f64],
        reference_vector: Option<&[f64]>,
    ) -> Result<serde_json::Value, OadsError> {
        let mut checked = 0usize;
        for entry in self.constraints.iter() {
            let c = entry.value();
            if !c.table.eq_ignore_ascii_case(table) || !c.column.eq_ignore_ascii_case(column) {
                continue;
            }
            let _ = self.check(&SemanticCheckRequest {
                name: c.name.clone(),
                vector: vector.to_vec(),
                reference_vector: reference_vector.map(|v| v.to_vec()),
            })?;
            checked = checked.saturating_add(1);
        }
        Ok(serde_json::json!({
            "valid": true,
            "table": table,
            "column": column,
            "constraints_checked": checked,
        }))
    }
}

// ===========================================================================
// OADS-019 MeshSync — Blind encrypted delta relay
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlindDeltaRecord {
    pub peer_id: String,
    pub clock_seq: u64,
    pub ciphertext_digest: String,
    pub ciphertext_bytes: u64,
    pub key_id: String,
}

pub struct MeshSyncStore {
    deltas: DashMap<String, BlindDeltaRecord>,
    peer_clock: DashMap<String, u64>,
}

impl Default for MeshSyncStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MeshSyncStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            deltas: DashMap::new(),
            peer_clock: DashMap::new(),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (k, rec) in kv_load_prefix_json::<BlindDeltaRecord>(storage, MESH_PREFIX)? {
            self.peer_clock
                .entry(rec.peer_id.clone())
                .and_modify(|cur| *cur = (*cur).max(rec.clock_seq))
                .or_insert(rec.clock_seq);
            self.deltas.insert(k, rec);
        }
        Ok(())
    }

    pub fn accept_delta(&self, storage: &StorageEngine, rec: BlindDeltaRecord) -> Result<serde_json::Value, OadsError> {
        if rec.peer_id.trim().is_empty() || rec.key_id.trim().is_empty() {
            return Err(OadsError::MeshSyncError(
                "blind delta envelope requires non-empty peer_id and key_id".into(),
            ));
        }
        let hex_part = rec.ciphertext_digest.strip_prefix("sha256:");
        let valid_digest = hex_part.is_some_and(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()));
        if !valid_digest {
            return Err(OadsError::MeshSyncError(
                "invalid ciphertext_digest (expected sha256:<64-hex>)".into(),
            ));
        }
        if rec.ciphertext_bytes == 0 {
            return Err(OadsError::MeshSyncError("ciphertext_bytes must be > 0".into()));
        }
        if let Some(prev) = self.peer_clock.get(&rec.peer_id) {
            if rec.clock_seq <= *prev {
                return Err(OadsError::MeshSyncError(format!(
                    "replay rejected for peer '{}': clock_seq {} <= {}",
                    rec.peer_id, rec.clock_seq, *prev
                )));
            }
        }
        let key = format!("{MESH_PREFIX}{}:{:020}", rec.peer_id, rec.clock_seq);
        kv_put_json(storage, &key, &rec)?;
        self.peer_clock.insert(rec.peer_id.clone(), rec.clock_seq);
        self.deltas.insert(key, rec.clone());
        Ok(serde_json::json!({
            "status": "accepted",
            "peer_id": rec.peer_id,
            "clock_seq": rec.clock_seq,
            "ciphertext_digest": rec.ciphertext_digest,
        }))
    }

    #[must_use]
    pub fn list(&self) -> Vec<BlindDeltaRecord> {
        let mut out: Vec<BlindDeltaRecord> = self.deltas.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.peer_id.cmp(&b.peer_id).then_with(|| a.clock_seq.cmp(&b.clock_seq)));
        out
    }

    pub fn export_branch_delta(
        &self,
        db: &EmbeddedDatabase,
        source_branch: &str,
        target_branch: &str,
        peer_id: &str,
        key_id: &str,
    ) -> Result<serde_json::Value, OadsError> {
        let mut patches = db
            .storage
            .generate_branch_patch(source_branch, target_branch, None)
            .map_err(|e| OadsError::MeshSyncError(format!("generate_branch_patch failed: {e}")))?;
        patches.retain(|e| !crate::api::internal_tables::is_hidden_table(&e.table));
        let payload = serde_json::to_vec(&patches)
            .map_err(|e| OadsError::MeshSyncError(format!("serialize branch patch: {e}")))?;
        let digest = oci_digest(&payload);
        let next_seq = self.peer_clock.get(peer_id).map(|c| c.saturating_add(1)).unwrap_or(1);
        let accepted = self.accept_delta(
            &db.storage,
            BlindDeltaRecord {
                peer_id: peer_id.to_string(),
                clock_seq: next_seq,
                ciphertext_digest: digest,
                ciphertext_bytes: payload.len().max(1) as u64,
                key_id: key_id.to_string(),
            },
        )?;
        Ok(serde_json::json!({
            "patch_count": patches.len(),
            "envelope": accepted,
        }))
    }
}

// ===========================================================================
// OADS-020 ShadowCut — Dual-branch shadow parity & promote gate
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowCutRecord {
    pub cut_id: String,
    pub primary_branch: String,
    pub shadow_branch: String,
    pub queries_compared: u64,
    pub mismatches: u64,
    pub promoted: bool,
    #[serde(default)]
    pub last_primary_digest: Option<String>,
    #[serde(default)]
    pub last_shadow_digest: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateShadowCutRequest {
    pub cut_id: String,
    #[serde(default = "default_main")]
    pub primary_branch: String,
    #[serde(default = "default_main")]
    pub shadow_branch: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ShadowCompareRequest {
    pub sql: String,
}

pub struct ShadowCutStore {
    cuts: DashMap<String, ShadowCutRecord>,
}

impl Default for ShadowCutStore {
    fn default() -> Self {
        Self::new()
    }
}

impl ShadowCutStore {
    #[must_use]
    pub fn new() -> Self {
        Self { cuts: DashMap::new() }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<ShadowCutRecord>(storage, SHADOW_PREFIX)? {
            self.cuts.insert(rec.cut_id.clone(), rec);
        }
        Ok(())
    }

    pub fn create(&self, db: &EmbeddedDatabase, req: CreateShadowCutRequest) -> Result<ShadowCutRecord, OadsError> {
        if !is_safe_ident(&req.cut_id) {
            return Err(OadsError::ShadowCutMismatch(format!("invalid cut_id '{}'", req.cut_id)));
        }
        for b in [&req.primary_branch, &req.shadow_branch] {
            if b != "main" && db.storage.resolve_active_branch(b).is_err() {
                return Err(OadsError::ShadowCutMismatch(format!("branch '{b}' is not active")));
            }
        }
        let rec = ShadowCutRecord {
            cut_id: req.cut_id,
            primary_branch: req.primary_branch,
            shadow_branch: req.shadow_branch,
            queries_compared: 0,
            mismatches: 0,
            promoted: false,
            last_primary_digest: None,
            last_shadow_digest: None,
        };
        kv_put_json(&db.storage, &format!("{SHADOW_PREFIX}{}", rec.cut_id), &rec)?;
        self.cuts.insert(rec.cut_id.clone(), rec.clone());
        Ok(rec)
    }

    pub fn compare(&self, db: &EmbeddedDatabase, cut_id: &str, sql: &str) -> Result<ShadowCutRecord, OadsError> {
        if !is_read_only_sql(sql) {
            return Err(OadsError::InvalidSyntax(
                "shadowcut compare requires a read-only SQL query".into(),
            ));
        }
        let mut rec = self
            .cuts
            .get(cut_id)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::ShadowCutMismatch(format!("shadow cut '{cut_id}' not found")))?;
        ensure_sql_no_private_tables(db, &rec.primary_branch, sql, true)?;
        ensure_sql_no_private_tables(db, &rec.shadow_branch, sql, true)?;
        let (p_cols, p_rows) = query_on_branch(db, &rec.primary_branch, sql, true)
            .map_err(|e| OadsError::ShadowCutMismatch(format!("primary failed: {e}")))?;
        let (s_cols, s_rows) = query_on_branch(db, &rec.shadow_branch, sql, true)
            .map_err(|e| OadsError::ShadowCutMismatch(format!("shadow failed: {e}")))?;
        let p_json = serde_json::json!({ "cols": p_cols, "rows": json_rows_from_tuples(&p_rows) }).to_string();
        let s_json = serde_json::json!({ "cols": s_cols, "rows": json_rows_from_tuples(&s_rows) }).to_string();
        let p_digest = oci_digest(p_json.as_bytes());
        let s_digest = oci_digest(s_json.as_bytes());
        rec.queries_compared = rec.queries_compared.saturating_add(1);
        if p_digest != s_digest {
            rec.mismatches = rec.mismatches.saturating_add(1);
        }
        rec.last_primary_digest = Some(p_digest);
        rec.last_shadow_digest = Some(s_digest);
        kv_put_json(&db.storage, &format!("{SHADOW_PREFIX}{}", rec.cut_id), &rec)?;
        self.cuts.insert(rec.cut_id.clone(), rec.clone());
        Ok(rec)
    }

    pub fn promote(
        &self,
        db: &EmbeddedDatabase,
        cut_id: &str,
        merge_on_promote: bool,
    ) -> Result<serde_json::Value, OadsError> {
        let mut rec = self
            .cuts
            .get(cut_id)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::ShadowCutMismatch(format!("shadow cut '{cut_id}' not found")))?;
        if rec.queries_compared == 0 {
            return Err(OadsError::ShadowCutMismatch(format!(
                "shadow cut '{cut_id}' has zero compared queries"
            )));
        }
        if rec.mismatches > 0 {
            return Err(OadsError::ShadowCutMismatch(format!(
                "shadow cut '{cut_id}' has {} mismatch(es) across {} queries",
                rec.mismatches, rec.queries_compared
            )));
        }
        if merge_on_promote && rec.shadow_branch != rec.primary_branch {
            db.storage
                .merge_branch(
                    &rec.shadow_branch,
                    &rec.primary_branch,
                    crate::storage::MergeStrategy::Auto,
                )
                .map_err(|e| OadsError::ShadowCutMismatch(format!("merge_on_promote failed: {e}")))?;
        }
        rec.promoted = true;
        kv_put_json(&db.storage, &format!("{SHADOW_PREFIX}{}", rec.cut_id), &rec)?;
        self.cuts.insert(rec.cut_id.clone(), rec.clone());
        Ok(serde_json::json!({
            "cut_id": rec.cut_id,
            "promoted": true,
            "merged": merge_on_promote && rec.shadow_branch != rec.primary_branch,
            "queries_compared": rec.queries_compared,
            "mismatches": rec.mismatches,
        }))
    }

    #[must_use]
    pub fn list(&self) -> Vec<ShadowCutRecord> {
        let mut out: Vec<ShadowCutRecord> = self.cuts.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.cut_id.cmp(&b.cut_id));
        out
    }
}
