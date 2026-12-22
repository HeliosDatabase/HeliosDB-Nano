#![forbid(unsafe_code)]
//! `OADS-006` PolySpec (`dbstack.yaml`): fail-closed multi-protocol binding validator.

use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use super::core::error::OadsError;
use super::util::{current_unix_secs, is_safe_ident, kv_load_prefix_json, kv_put_json};
use crate::storage::StorageEngine;

const STACK_PREFIX: &str = "oads:polyspec:";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FidelityLevel {
    FullNative,
    SubsetVerified,
    ProxyEmulated,
    RefusedFailClosed,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BindingInput {
    pub protocol: String,
    pub port: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedBinding {
    pub protocol: String,
    pub port: u16,
    pub fidelity: FidelityLevel,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PolySpecRequest {
    pub name: String,
    #[serde(default = "default_tier")]
    pub engine_tier: String,
    #[serde(default)]
    pub branch_per_test: bool,
    pub bindings: Vec<BindingInput>,
}

fn default_tier() -> String {
    "nano".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolySpecStackRecord {
    pub name: String,
    pub engine_tier: String,
    pub branch_per_test: bool,
    pub valid: bool,
    pub validated_at_secs: u64,
    pub bindings: Vec<ResolvedBinding>,
}

fn classify_protocol(protocol: &str) -> FidelityLevel {
    match protocol.trim().to_ascii_lowercase().as_str() {
        "postgres" | "postgresql" | "pg" | "mysql" | "mariadb" | "http" | "rest" | "hrana" | "libsql" | "mcp" => {
            FidelityLevel::FullNative
        }
        "sqlite" => FidelityLevel::SubsetVerified,
        _ => FidelityLevel::RefusedFailClosed,
    }
}

pub struct PolySpecStore {
    stacks: DashMap<String, PolySpecStackRecord>,
}

impl Default for PolySpecStore {
    fn default() -> Self {
        Self::new()
    }
}

impl PolySpecStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            stacks: DashMap::new(),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        for (_, rec) in kv_load_prefix_json::<PolySpecStackRecord>(storage, STACK_PREFIX)? {
            self.stacks.insert(rec.name.clone(), rec);
        }
        Ok(())
    }

    pub fn validate_and_save(
        &self,
        storage: &StorageEngine,
        req: PolySpecRequest,
    ) -> Result<PolySpecStackRecord, OadsError> {
        if !is_safe_ident(&req.name) {
            return Err(OadsError::InvalidSyntax(format!("invalid stack name '{}'", req.name)));
        }
        let mut resolved = Vec::with_capacity(req.bindings.len());
        for b in &req.bindings {
            let fidelity = classify_protocol(&b.protocol);
            if fidelity == FidelityLevel::RefusedFailClosed {
                return Err(OadsError::UnsupportedProtocol(format!(
                    "{} on port {} has no real storage backing in tier {}",
                    b.protocol, b.port, req.engine_tier
                )));
            }
            resolved.push(ResolvedBinding {
                protocol: b.protocol.clone(),
                port: b.port,
                fidelity,
            });
        }
        let rec = PolySpecStackRecord {
            name: req.name.clone(),
            engine_tier: req.engine_tier,
            branch_per_test: req.branch_per_test,
            valid: true,
            validated_at_secs: current_unix_secs(),
            bindings: resolved,
        };
        kv_put_json(storage, &format!("{STACK_PREFIX}{}", rec.name), &rec)?;
        self.stacks.insert(rec.name.clone(), rec.clone());
        Ok(rec)
    }

    #[must_use]
    pub fn list(&self) -> Vec<PolySpecStackRecord> {
        let mut out: Vec<PolySpecStackRecord> = self.stacks.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }
}
