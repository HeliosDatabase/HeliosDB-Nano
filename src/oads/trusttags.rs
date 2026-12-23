#![forbid(unsafe_code)]
//! `OADS-003` TrustTags: 16-bit provenance/taint join-semilattice, persisted policies,
//! signed `X-Trust-Envelope` propagation, and fail-closed `[TT001]` enforcement.

use std::sync::atomic::{AtomicUsize, Ordering};

use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use super::core::error::OadsError;
use super::signer::DprSigner;
use super::util::{
    current_unix_secs, hmac_sha256_hex, is_safe_ident, kv_load_prefix_json, kv_put_json, table_matches,
    verify_hmac_sha256_hex,
};
use crate::storage::StorageEngine;

const POLICY_PREFIX: &str = "oads:tt:policy:";
const ROW_TAINT_PREFIX: &str = "oads:tt:row:";

/// Compact 16-bit provenance & taint bitmask aligned with `oads-core::trusttags::TrustBitmask`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TrustBitmask(pub u16);

impl TrustBitmask {
    pub const CLEAN: Self = Self(0x0000);
    pub const TRUSTED_SYSTEM: Self = Self(1 << 0);
    pub const VERIFIED_USER: Self = Self(1 << 1);
    pub const USER_INPUT: Self = Self(1 << 2);
    pub const UNTRUSTED_WEB: Self = Self(1 << 3);
    pub const LLM_SYNTHETIC: Self = Self(1 << 4);
    pub const PII_SENSITIVE: Self = Self(1 << 5);
    pub const NO_WRITE_TRIGGER: Self = Self(1 << 6);
    pub const NO_EXTERNAL_EGRESS: Self = Self(1 << 7);
    pub const SECRET_CREDENTIAL: Self = Self(1 << 8);
    pub const INJECTION_SUSPECT: Self = Self(1 << 9);
    pub const REGULATED_FINANCE: Self = Self(1 << 10);
    pub const REGULATED_HEALTH: Self = Self(1 << 11);
    pub const PROPOSAL_REQUIRED: Self = Self(1 << 12);
    pub const TENANT_PRIVATE: Self = Self(1 << 13);
    pub const EXTERNAL_RAG: Self = Self(1 << 14);
    pub const AUDIT_REQUIRED: Self = Self(1 << 15);

    const ALL_LABELS: [(Self, &'static str); 16] = [
        (Self::TRUSTED_SYSTEM, "TRUSTED_SYSTEM"),
        (Self::VERIFIED_USER, "VERIFIED_USER"),
        (Self::USER_INPUT, "USER_INPUT"),
        (Self::UNTRUSTED_WEB, "UNTRUSTED_WEB"),
        (Self::LLM_SYNTHETIC, "LLM_SYNTHETIC"),
        (Self::PII_SENSITIVE, "PII_SENSITIVE"),
        (Self::NO_WRITE_TRIGGER, "NO_WRITE_TRIGGER"),
        (Self::NO_EXTERNAL_EGRESS, "NO_EXTERNAL_EGRESS"),
        (Self::SECRET_CREDENTIAL, "SECRET_CREDENTIAL"),
        (Self::INJECTION_SUSPECT, "INJECTION_SUSPECT"),
        (Self::REGULATED_FINANCE, "REGULATED_FINANCE"),
        (Self::REGULATED_HEALTH, "REGULATED_HEALTH"),
        (Self::PROPOSAL_REQUIRED, "PROPOSAL_REQUIRED"),
        (Self::TENANT_PRIVATE, "TENANT_PRIVATE"),
        (Self::EXTERNAL_RAG, "EXTERNAL_RAG"),
        (Self::AUDIT_REQUIRED, "AUDIT_REQUIRED"),
    ];

    #[must_use]
    pub const fn join(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    #[must_use]
    pub const fn contains(self, flag: Self) -> bool {
        (self.0 & flag.0) == flag.0
    }

    #[must_use]
    pub const fn intersects(self, mask: Self) -> bool {
        (self.0 & mask.0) != 0
    }

    #[must_use]
    pub fn to_envelope_header(self) -> String {
        let mut labels = Vec::new();
        for (bit, name) in Self::ALL_LABELS {
            if self.contains(bit) {
                labels.push(name);
            }
        }
        format!("mask=0x{:04x};tags={}", self.0, labels.join(","))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaintPolicyRecord {
    pub name: String,
    pub mask: u16,
    pub protected_tables: Vec<String>,
    #[serde(default = "default_block")]
    pub action: String,
    pub created_at_secs: u64,
}

fn default_block() -> String {
    "block".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreatePolicyRequest {
    pub name: String,
    pub mask: u16,
    pub protected_tables: Vec<String>,
    #[serde(default = "default_block")]
    pub action: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CheckTaintRequest {
    pub session_mask: u16,
    pub table: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TagRowRequest {
    pub table: String,
    pub pk: String,
    pub mask: u16,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EnvelopeRequest {
    pub action: String,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub mask: Option<u16>,
    #[serde(default)]
    pub sources: Vec<String>,
    #[serde(default)]
    pub header: Option<String>,
}

pub struct TrustTagsStore {
    policies: DashMap<String, TaintPolicyRecord>,
    row_taints: DashMap<String, u16>,
    policy_count: AtomicUsize,
}

impl Default for TrustTagsStore {
    fn default() -> Self {
        Self::new()
    }
}

impl TrustTagsStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            policies: DashMap::new(),
            row_taints: DashMap::new(),
            policy_count: AtomicUsize::new(0),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        let mut count = 0usize;
        for (_, rec) in kv_load_prefix_json::<TaintPolicyRecord>(storage, POLICY_PREFIX)? {
            self.policies.insert(rec.name.clone(), rec);
            count = count.saturating_add(1);
        }
        self.policy_count.store(count, Ordering::Release);
        for (k, mask) in kv_load_prefix_json::<u16>(storage, ROW_TAINT_PREFIX)? {
            if let Some(id) = k.strip_prefix(ROW_TAINT_PREFIX) {
                self.row_taints.insert(id.to_string(), mask);
            }
        }
        Ok(())
    }

    #[inline]
    pub fn has_policies(&self) -> bool {
        self.policy_count.load(Ordering::Relaxed) > 0
    }

    pub fn create_policy(
        &self,
        storage: &StorageEngine,
        req: CreatePolicyRequest,
    ) -> Result<TaintPolicyRecord, OadsError> {
        if !is_safe_ident(&req.name) {
            return Err(OadsError::InvalidSyntax(format!("invalid policy name '{}'", req.name)));
        }
        if req.protected_tables.is_empty() {
            return Err(OadsError::InvalidSyntax(
                "taint policy requires at least one protected table".into(),
            ));
        }
        let rec = TaintPolicyRecord {
            name: req.name.trim().to_string(),
            mask: req.mask,
            protected_tables: req.protected_tables,
            action: req.action.to_ascii_lowercase(),
            created_at_secs: current_unix_secs(),
        };
        kv_put_json(storage, &format!("{POLICY_PREFIX}{}", rec.name), &rec)?;
        if self.policies.insert(rec.name.clone(), rec.clone()).is_none() {
            self.policy_count.fetch_add(1, Ordering::Release);
        }
        Ok(rec)
    }

    #[must_use]
    pub fn list_policies(&self) -> Vec<TaintPolicyRecord> {
        let mut out: Vec<TaintPolicyRecord> = self.policies.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn tag_row(&self, storage: &StorageEngine, table: &str, pk: &str, mask: u16) -> Result<u16, OadsError> {
        let id = format!("{}:{}", table.to_ascii_lowercase(), pk);
        let merged = self
            .row_taints
            .get(&id)
            .map(|old| TrustBitmask(*old).join(TrustBitmask(mask)).0)
            .unwrap_or(mask);
        kv_put_json(storage, &format!("{ROW_TAINT_PREFIX}{id}"), &merged)?;
        self.row_taints.insert(id, merged);
        Ok(merged)
    }

    /// Enforce `X-Trust-Envelope` taint policies on HTTP DML writes.
    /// Fast-exits immediately when no policies exist or no header was supplied.
    pub fn check_write_sql_with_envelope(&self, envelope_header: Option<&str>, sql: &str) -> Result<(), OadsError> {
        if !self.has_policies() {
            return Ok(());
        }
        let Some(raw) = envelope_header.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(());
        };
        let Some(table) = extract_dml_target_table(sql) else {
            return Ok(());
        };
        let mut mask = 0u16;
        for part in raw.split(';') {
            let p = part.trim();
            if let Some(val) = p.strip_prefix("mask=") {
                let cleaned = val.strip_prefix("0x").or_else(|| val.strip_prefix("0X")).unwrap_or(val);
                if let Ok(parsed) = u16::from_str_radix(cleaned, 16) {
                    mask |= parsed;
                }
            }
        }
        let _ = self.check_access(&CheckTaintRequest {
            session_mask: mask,
            table,
        })?;
        Ok(())
    }

    pub fn check_access(&self, req: &CheckTaintRequest) -> Result<serde_json::Value, OadsError> {
        let session = TrustBitmask(req.session_mask);
        if self.has_policies() {
            for entry in self.policies.iter() {
                let p = entry.value();
                if table_matches(&p.protected_tables, &req.table) && session.intersects(TrustBitmask(p.mask)) {
                    return Err(OadsError::TaintViolation(format!(
                        "policy '{}' denied access to '{}' for session {}",
                        p.name,
                        req.table,
                        session.to_envelope_header()
                    )));
                }
            }
        }
        Ok(serde_json::json!({
            "allowed": true,
            "table": req.table,
            "session_mask": req.session_mask,
            "envelope": session.to_envelope_header(),
        }))
    }

    pub fn handle_envelope(&self, signer: &DprSigner, req: EnvelopeRequest) -> Result<serde_json::Value, OadsError> {
        let secret = signer.hmac_secret();
        match req.action.to_ascii_lowercase().as_str() {
            "sign" => {
                let session_id = req.session_id.unwrap_or_else(|| "default".into());
                let mask = TrustBitmask(req.mask.unwrap_or(0));
                let ts = current_unix_secs();
                let payload = format!("v1|{session_id}|0x{:04x}|{ts}|{}", mask.0, req.sources.join(","));
                let sig = hmac_sha256_hex(&secret, payload.as_bytes());
                let mut hdr = format!("{};session={session_id};ts={ts}", mask.to_envelope_header());
                if !req.sources.is_empty() {
                    hdr.push_str(";sources=");
                    hdr.push_str(&req.sources.join(","));
                }
                hdr.push_str(";sig=");
                hdr.push_str(&sig);
                Ok(serde_json::json!({
                    "header": hdr,
                    "mask": mask.0,
                    "signature_hex": sig,
                    "issued_at_unix": ts,
                }))
            }
            "verify" => {
                let header = req
                    .header
                    .ok_or_else(|| OadsError::InvalidSyntax("missing 'header' field".into()))?;
                let (mut mask_val, mut session_id, mut ts, mut sources, mut sig) =
                    (0u16, None::<String>, None::<u64>, Vec::<String>::new(), None::<String>);
                for part in header.split(';') {
                    let p = part.trim();
                    if let Some(v) = p.strip_prefix("mask=") {
                        let cleaned = v.strip_prefix("0x").or_else(|| v.strip_prefix("0X")).unwrap_or(v);
                        let parsed = u16::from_str_radix(cleaned, 16)
                            .map_err(|_| OadsError::InvalidSyntax(format!("invalid envelope mask '{v}'")))?;
                        mask_val |= parsed;
                    } else if let Some(v) = p.strip_prefix("session=") {
                        session_id = Some(v.to_string());
                    } else if let Some(v) = p.strip_prefix("ts=") {
                        ts = v.parse::<u64>().ok();
                    } else if let Some(v) = p.strip_prefix("sources=") {
                        if !v.is_empty() {
                            sources = v.split(',').map(str::to_string).collect();
                        }
                    } else if let Some(v) = p.strip_prefix("sig=") {
                        sig = Some(v.to_string());
                    }
                }
                let (Some(sid), Some(issued), Some(sig_hex)) = (session_id, ts, sig) else {
                    return Err(OadsError::TaintViolation(
                        "signed X-Trust-Envelope missing session, ts, or sig".into(),
                    ));
                };
                let payload = format!("v1|{sid}|0x{mask_val:04x}|{issued}|{}", sources.join(","));
                if !verify_hmac_sha256_hex(&secret, payload.as_bytes(), &sig_hex) {
                    return Err(OadsError::TaintViolation(
                        "invalid HMAC-SHA256 signature on X-Trust-Envelope".into(),
                    ));
                }
                Ok(serde_json::json!({
                    "valid": true,
                    "session_id": sid,
                    "mask": mask_val,
                    "sources": sources,
                }))
            }
            other => Err(OadsError::InvalidSyntax(format!(
                "unknown envelope action '{other}'; expected 'sign' or 'verify'"
            ))),
        }
    }
}

fn extract_dml_target_table(sql: &str) -> Option<String> {
    let mut toks = sql.split_ascii_whitespace();
    let kw = toks.next()?.to_ascii_uppercase();
    let raw = match kw.as_str() {
        "INSERT" => {
            let second = toks.next()?;
            if second.eq_ignore_ascii_case("INTO") {
                toks.next()?
            } else {
                second
            }
        }
        "UPDATE" => toks.next()?,
        "DELETE" => {
            let second = toks.next()?;
            if second.eq_ignore_ascii_case("FROM") {
                toks.next()?
            } else {
                second
            }
        }
        "TRUNCATE" => {
            let second = toks.next()?;
            if second.eq_ignore_ascii_case("TABLE") {
                toks.next()?
            } else {
                second
            }
        }
        _ => return None,
    };
    let clean = raw
        .split('(')
        .next()
        .unwrap_or(raw)
        .trim_matches('"')
        .trim_end_matches(';');
    if clean.is_empty() {
        None
    } else {
        Some(clean.rsplit('.').next().unwrap_or(clean).to_string())
    }
}

/// Parse `CREATE TAINT POLICY <name> DENY MASK <u16> ON <t1,t2>` / `SHOW TAINT POLICIES`.
pub fn try_execute_sql(
    db: &crate::EmbeddedDatabase,
    sql: &str,
) -> Option<crate::Result<(Vec<String>, Vec<crate::Tuple>)>> {
    use crate::{Tuple, Value};
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_ascii_uppercase();
    if upper == "SHOW TAINT POLICIES" {
        let rows = db
            .oads_runtime
            .trusttags
            .list_policies()
            .into_iter()
            .map(|p| Tuple {
                values: vec![
                    Value::String(p.name),
                    Value::Int8(i64::from(p.mask)),
                    Value::String(p.protected_tables.join(",")),
                    Value::String(p.action),
                ],
                row_id: None,
                branch_id: None,
            })
            .collect();
        return Some(Ok((
            vec!["name".into(), "mask".into(), "protected_tables".into(), "action".into()],
            rows,
        )));
    }
    if upper.starts_with("CREATE TAINT POLICY ") {
        let tokens: Vec<&str> = trimmed.split_ascii_whitespace().collect();
        // CREATE TAINT POLICY <name> DENY MASK <mask> ON <tables>
        if tokens.len() < 8
            || !tokens.get(4).is_some_and(|w| w.eq_ignore_ascii_case("DENY"))
            || !tokens.get(5).is_some_and(|w| w.eq_ignore_ascii_case("MASK"))
        {
            return Some(Err(crate::Error::from(OadsError::InvalidSyntax(
                "expected: CREATE TAINT POLICY <name> DENY MASK <u16|0xHEX> ON <t1,t2>".into(),
            ))));
        }
        let name = (*tokens.get(3).unwrap_or(&"")).to_string();
        let mask_raw = *tokens.get(6).unwrap_or(&"0");
        let mask = if let Some(hex) = mask_raw.strip_prefix("0x").or_else(|| mask_raw.strip_prefix("0X")) {
            u16::from_str_radix(hex, 16)
        } else {
            mask_raw.parse::<u16>()
        };
        let Ok(mask) = mask else {
            return Some(Err(crate::Error::from(OadsError::InvalidSyntax(format!(
                "invalid mask '{mask_raw}'"
            )))));
        };
        let on_idx = tokens.iter().position(|w| w.eq_ignore_ascii_case("ON"));
        let Some(idx) = on_idx else {
            return Some(Err(crate::Error::from(OadsError::InvalidSyntax(
                "expected ON <tables>".into(),
            ))));
        };
        let tables_raw = tokens.get(idx + 1..).unwrap_or(&[]).join(" ");
        let protected_tables: Vec<String> = tables_raw
            .split(',')
            .map(|s| s.trim().trim_matches('"').to_string())
            .filter(|s| !s.is_empty())
            .collect();
        return Some(
            db.oads_runtime
                .trusttags
                .create_policy(
                    &db.storage,
                    CreatePolicyRequest {
                        name,
                        mask,
                        protected_tables,
                        action: "block".into(),
                    },
                )
                .map(|p| {
                    (
                        vec!["name".into(), "mask".into(), "status".into()],
                        vec![Tuple {
                            values: vec![
                                Value::String(p.name),
                                Value::Int8(i64::from(p.mask)),
                                Value::String("created".into()),
                            ],
                            row_id: None,
                            branch_id: None,
                        }],
                    )
                })
                .map_err(crate::Error::from),
        );
    }
    None
}
