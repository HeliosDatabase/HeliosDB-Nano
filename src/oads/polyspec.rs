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
        Self { stacks: DashMap::new() }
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

    pub fn validate_yaml(&self, storage: &StorageEngine, yaml: &str) -> Result<PolySpecStackRecord, OadsError> {
        let req = parse_dbstack_yaml(yaml)?;
        self.validate_and_save(storage, req)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct PolySpecYamlRequest {
    pub yaml: String,
}

fn parse_dbstack_yaml(yaml: &str) -> Result<PolySpecRequest, OadsError> {
    let mut name = String::new();
    let mut engine_tier = "nano".to_string();
    let mut branch_per_test = false;
    let mut bindings = Vec::new();
    let mut cur_proto: Option<String> = None;
    let mut cur_port: Option<u16> = None;

    let flush = |bindings: &mut Vec<BindingInput>, proto: &mut Option<String>, port: &mut Option<u16>| {
        if let (Some(p), Some(n)) = (proto.take(), port.take()) {
            bindings.push(BindingInput { protocol: p, port: n });
        }
    };

    for raw_line in yaml.lines() {
        let line = raw_line.split('#').next().unwrap_or("").trim();
        if line.is_empty() || line == "bindings:" {
            continue;
        }
        if let Some(item) = line.strip_prefix("- ") {
            flush(&mut bindings, &mut cur_proto, &mut cur_port);
            if let Some((k, v)) = item.split_once(':') {
                match k.trim() {
                    "protocol" => cur_proto = Some(v.trim().trim_matches('"').trim_matches('\'').to_string()),
                    "port" => cur_port = v.trim().parse::<u16>().ok(),
                    _ => {}
                }
            }
            continue;
        }
        if let Some((k, v)) = line.split_once(':') {
            let val = v.trim().trim_matches('"').trim_matches('\'');
            match k.trim() {
                "name" => name = val.to_string(),
                "engine_tier" => engine_tier = val.to_string(),
                "branch_per_test" => branch_per_test = val.eq_ignore_ascii_case("true"),
                "protocol" => cur_proto = Some(val.to_string()),
                "port" => cur_port = val.parse::<u16>().ok(),
                _ => {}
            }
        }
    }
    flush(&mut bindings, &mut cur_proto, &mut cur_port);
    if name.is_empty() {
        return Err(OadsError::InvalidSyntax("dbstack.yaml requires 'name'".into()));
    }
    Ok(PolySpecRequest {
        name,
        engine_tier,
        branch_per_test,
        bindings,
    })
}
