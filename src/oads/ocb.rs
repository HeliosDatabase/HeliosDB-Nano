#![forbid(unsafe_code)]
//! `OADS-005` OCB (`.mind`): OCI v1.1 5-plane cognitive bundle export, hibernate, and wake.

use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use super::core::error::OadsError;
use super::util::{current_scn, current_unix_secs, is_safe_ident, kv_load_prefix_json, kv_put_json, oci_digest};
use crate::storage::StorageEngine;
use crate::EmbeddedDatabase;

const MIND_PREFIX: &str = "oads:mind:";

pub const OCB_CONFIG_MEDIA_TYPE: &str = "application/vnd.ocb.mind.config.v1+json";
pub const OCI_MANIFEST_MEDIA_TYPE: &str = "application/vnd.oci.image.manifest.v1+json";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MindState {
    Active,
    Hibernated,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OcbLayerRecord {
    pub plane: String,
    pub media_type: String,
    pub digest: String,
    pub size_bytes: u64,
    pub encrypted_zke: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MindCapsuleRecord {
    pub name: String,
    pub branch: String,
    pub state: MindState,
    pub schema_version: u32,
    pub media_type: String,
    pub config_media_type: String,
    pub engine_profile: String,
    pub digest: String,
    pub scn: u64,
    pub exported_at_secs: u64,
    pub layers: Vec<OcbLayerRecord>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExportMindRequest {
    pub name: String,
    #[serde(default = "default_main")]
    pub branch: String,
    #[serde(default)]
    pub encrypted_zke: bool,
}

fn default_main() -> String {
    "main".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct MindNameRequest {
    pub name: String,
}

pub struct OcbStore {
    capsules: DashMap<String, MindCapsuleRecord>,
}

impl Default for OcbStore {
    fn default() -> Self {
        Self::new()
    }
}

impl OcbStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            capsules: DashMap::new(),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<MindCapsuleRecord>(storage, MIND_PREFIX)? {
            self.capsules.insert(rec.name.clone(), rec);
        }
        Ok(())
    }

    pub fn export_mind(&self, db: &EmbeddedDatabase, req: &ExportMindRequest) -> Result<MindCapsuleRecord, OadsError> {
        if !is_safe_ident(&req.name) {
            return Err(OadsError::InvalidSyntax(format!("invalid mind name '{}'", req.name)));
        }
        if req.branch != "main" && db.storage.resolve_active_branch(&req.branch).is_err() {
            return Err(OadsError::SnapshotNotFound(format!(
                "branch '{}' is not active",
                req.branch
            )));
        }
        let scn = current_scn(db);
        let mut tables = db.storage.catalog().list_tables().unwrap_or_default();
        tables.sort();
        let sql_payload = serde_json::json!({
            "branch": req.branch,
            "scn": scn,
            "tables": tables,
        })
        .to_string();
        let vectors_payload = serde_json::json!({
            "vector_indexes": db.storage.vector_indexes().list_all_metadata().len(),
        })
        .to_string();
        let graph_payload = serde_json::json!({
            "graph_enabled": cfg!(feature = "graph-rag"),
            "code_graph_enabled": cfg!(feature = "code-graph"),
        })
        .to_string();
        let skills_payload = serde_json::json!({
            "guards": db.oads_runtime.proposal_store.list_guards().len(),
            "tools": db.oads_runtime.toolddl.list().len(),
        })
        .to_string();
        let ledger_payload = serde_json::json!({
            "proposals": db.oads_runtime.proposal_store.list_proposals().len(),
            "traces": db.oads_runtime.causaltrace.list().len(),
            "scn": scn,
        })
        .to_string();

        let layers = vec![
            OcbLayerRecord {
                plane: "working_sql".into(),
                media_type: "application/vnd.ocb.plane.sql.v1+tar+zstd".into(),
                digest: oci_digest(sql_payload.as_bytes()),
                size_bytes: sql_payload.len() as u64,
                encrypted_zke: req.encrypted_zke,
            },
            OcbLayerRecord {
                plane: "semantic_vectors".into(),
                media_type: "application/vnd.ocb.plane.vectors.v1+pq".into(),
                digest: oci_digest(vectors_payload.as_bytes()),
                size_bytes: vectors_payload.len() as u64,
                encrypted_zke: req.encrypted_zke,
            },
            OcbLayerRecord {
                plane: "causal_graph".into(),
                media_type: "application/vnd.ocb.plane.graph.v1+jsonl".into(),
                digest: oci_digest(graph_payload.as_bytes()),
                size_bytes: graph_payload.len() as u64,
                encrypted_zke: req.encrypted_zke,
            },
            OcbLayerRecord {
                plane: "procedural_skills".into(),
                media_type: "application/vnd.ocb.plane.skills.v1+tar".into(),
                digest: oci_digest(skills_payload.as_bytes()),
                size_bytes: skills_payload.len() as u64,
                encrypted_zke: req.encrypted_zke,
            },
            OcbLayerRecord {
                plane: "merkle_ledger".into(),
                media_type: "application/vnd.ocb.plane.merkle.v1+json".into(),
                digest: oci_digest(ledger_payload.as_bytes()),
                size_bytes: ledger_payload.len() as u64,
                encrypted_zke: req.encrypted_zke,
            },
        ];

        let manifest_bytes = serde_json::to_vec(&layers)
            .map_err(|e| OadsError::Internal(format!("serialize mind layers: {e}")))?;
        let digest = oci_digest(&manifest_bytes);

        let rec = MindCapsuleRecord {
            name: req.name.clone(),
            branch: req.branch.clone(),
            state: MindState::Active,
            schema_version: 2,
            media_type: OCI_MANIFEST_MEDIA_TYPE.into(),
            config_media_type: OCB_CONFIG_MEDIA_TYPE.into(),
            engine_profile: "1-container-nano".into(),
            digest,
            scn,
            exported_at_secs: current_unix_secs(),
            layers,
        };
        kv_put_json(&db.storage, &format!("{MIND_PREFIX}{}", rec.name), &rec)?;
        self.capsules.insert(rec.name.clone(), rec.clone());
        Ok(rec)
    }

    pub fn hibernate(&self, db: &EmbeddedDatabase, name: &str) -> Result<MindCapsuleRecord, OadsError> {
        let mut rec = self.get(name)?;
        rec.state = MindState::Hibernated;
        rec.scn = current_scn(db);
        kv_put_json(&db.storage, &format!("{MIND_PREFIX}{}", rec.name), &rec)?;
        self.capsules.insert(rec.name.clone(), rec.clone());
        Ok(rec)
    }

    pub fn wake(&self, db: &EmbeddedDatabase, name: &str) -> Result<MindCapsuleRecord, OadsError> {
        let mut rec = self.get(name)?;
        rec.state = MindState::Active;
        rec.scn = current_scn(db);
        kv_put_json(&db.storage, &format!("{MIND_PREFIX}{}", rec.name), &rec)?;
        self.capsules.insert(rec.name.clone(), rec.clone());
        Ok(rec)
    }

    pub fn get(&self, name: &str) -> Result<MindCapsuleRecord, OadsError> {
        self.capsules
            .get(name)
            .map(|r| r.value().clone())
            .ok_or_else(|| OadsError::ProposalNotFound(format!("mind capsule '{name}' not found")))
    }
}

/// Parse `EXPORT MIND '<name>' [FROM BRANCH '<branch>']`, `HIBERNATE MIND '<name>'`, `WAKE MIND '<name>'`.
pub fn try_execute_sql(db: &EmbeddedDatabase, sql: &str) -> Option<crate::Result<(Vec<String>, Vec<crate::Tuple>)>> {
    use crate::{Tuple, Value};
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let toks: Vec<&str> = trimmed.split_ascii_whitespace().collect();
    if toks.len() < 3 || !toks.get(1).is_some_and(|t| t.eq_ignore_ascii_case("MIND")) {
        return None;
    }
    let name = toks.get(2).map(|s| s.trim_matches('\'').to_string()).unwrap_or_default();
    let verb = toks.first().map(|s| s.to_ascii_uppercase()).unwrap_or_default();
    let res = match verb.as_str() {
        "EXPORT" => {
            let branch = toks
                .iter()
                .position(|t| t.eq_ignore_ascii_case("BRANCH"))
                .and_then(|i| toks.get(i + 1))
                .map(|s| s.trim_matches('\'').to_string())
                .unwrap_or_else(|| "main".into());
            db.oads_runtime
                .ocb
                .export_mind(
                    db,
                    &ExportMindRequest {
                        name,
                        branch,
                        encrypted_zke: false,
                    },
                )
        }
        "HIBERNATE" => db.oads_runtime.ocb.hibernate(db, &name),
        "WAKE" => db.oads_runtime.ocb.wake(db, &name),
        _ => return None,
    };
    Some(
        res.map(|rec| {
            (
                vec!["name".into(), "state".into(), "digest".into(), "layers".into()],
                vec![Tuple {
                    values: vec![
                        Value::String(rec.name),
                        Value::String(format!("{:?}", rec.state).to_ascii_lowercase()),
                        Value::String(rec.digest),
                        Value::Int8(rec.layers.len() as i64),
                    ],
                    row_id: None,
                    branch_id: None,
                }],
            )
        })
        .map_err(crate::Error::from),
    )
}
