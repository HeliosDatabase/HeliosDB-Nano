#![forbid(unsafe_code)]
//! Persistent metadata store for SpecTX proposals, guards, and hash-chained audit records.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::core::error::OadsError;
use super::core::spectx::{GuardSpec, ProposalRecord, ProposalState};
use crate::storage::StorageEngine;
use crate::{EmbeddedDatabase, Result};

const PROP_PREFIX: &str = "spx:prop:";
const NAME_PREFIX: &str = "spx:name:";
const GUARD_PREFIX: &str = "spx:guard:";
const AUDIT_PREFIX: &str = "spx:audit:";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpxAuditEntry {
    pub seq: u64,
    pub timestamp_rfc3339: String,
    pub action: String,
    pub proposal_id: String,
    pub proposal_name: String,
    pub actor: String,
    pub digest: Option<String>,
    pub prev_hash: String,
    pub hash: String,
}

pub struct ProposalStore {
    proposals: DashMap<String, ProposalRecord>,
    by_name: DashMap<String, String>,
    by_branch: DashMap<String, String>,
    guards: DashMap<String, GuardSpec>,
    active_proposal_count: AtomicUsize,
    active_guard_count: AtomicUsize,
    audit_seq: AtomicU64,
    audit_prev_hash: parking_lot::Mutex<String>,
}

impl Default for ProposalStore {
    fn default() -> Self {
        Self::new()
    }
}

impl ProposalStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            proposals: DashMap::new(),
            by_name: DashMap::new(),
            by_branch: DashMap::new(),
            guards: DashMap::new(),
            active_proposal_count: AtomicUsize::new(0),
            active_guard_count: AtomicUsize::new(0),
            audit_seq: AtomicU64::new(0),
            audit_prev_hash: parking_lot::Mutex::new(
                "0000000000000000000000000000000000000000000000000000000000000000".to_string(),
            ),
        }
    }

    /// Hydrate persisted proposals, guards, and audit chain tip from RocksDB.
    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<()> {
        let mut active_props = 0usize;
        for (_, v) in storage.scan_prefix_raw_kv(PROP_PREFIX.as_bytes())? {
            if let Ok(rec) = serde_json::from_slice::<ProposalRecord>(&v) {
                if matches!(rec.state, ProposalState::Open | ProposalState::Proved) {
                    active_props = active_props.saturating_add(1);
                    self.by_branch
                        .insert(rec.branch_name.clone(), rec.proposal_id.clone());
                }
                self.by_name
                    .insert(rec.name.clone(), rec.proposal_id.clone());
                self.proposals.insert(rec.proposal_id.clone(), rec);
            }
        }
        self.active_proposal_count
            .store(active_props, Ordering::Release);

        let mut guard_count = 0usize;
        for (_, v) in storage.scan_prefix_raw_kv(GUARD_PREFIX.as_bytes())? {
            if let Ok(spec) = serde_json::from_slice::<GuardSpec>(&v) {
                self.guards.insert(spec.name.clone(), spec);
                guard_count = guard_count.saturating_add(1);
            }
        }
        self.active_guard_count
            .store(guard_count, Ordering::Release);

        let mut last_seq = 0u64;
        let mut last_hash = None;
        for (_, v) in storage.scan_prefix_raw_kv(AUDIT_PREFIX.as_bytes())? {
            if let Ok(entry) = serde_json::from_slice::<SpxAuditEntry>(&v) {
                if entry.seq >= last_seq {
                    last_seq = entry.seq;
                    last_hash = Some(entry.hash);
                }
            }
        }
        self.audit_seq.store(last_seq, Ordering::Release);
        if let Some(h) = last_hash {
            *self.audit_prev_hash.lock() = h;
        }
        Ok(())
    }

    #[inline]
    pub fn has_active_proposals(&self) -> bool {
        self.active_proposal_count.load(Ordering::Relaxed) > 0
    }

    #[inline]
    pub fn has_guards(&self) -> bool {
        self.active_guard_count.load(Ordering::Relaxed) > 0
    }

    pub fn upsert_proposal(&self, storage: &StorageEngine, rec: ProposalRecord) -> Result<()> {
        let was_active = self
            .proposals
            .get(&rec.proposal_id)
            .is_some_and(|old| matches!(old.state, ProposalState::Open | ProposalState::Proved));
        let now_active = matches!(rec.state, ProposalState::Open | ProposalState::Proved);

        let key = format!("{PROP_PREFIX}{}", rec.proposal_id);
        let name_key = format!("{NAME_PREFIX}{}", rec.name);
        let payload = serde_json::to_vec(&rec)
            .map_err(|e| crate::Error::internal(format!("serialize proposal: {e}")))?;
        storage.put_raw_kv(key.as_bytes(), &payload)?;
        storage.put_raw_kv(name_key.as_bytes(), rec.proposal_id.as_bytes())?;

        self.by_name
            .insert(rec.name.clone(), rec.proposal_id.clone());
        if now_active {
            self.by_branch
                .insert(rec.branch_name.clone(), rec.proposal_id.clone());
        } else {
            self.by_branch.remove(&rec.branch_name);
        }
        self.proposals.insert(rec.proposal_id.clone(), rec);

        if !was_active && now_active {
            self.active_proposal_count.fetch_add(1, Ordering::Release);
        } else if was_active && !now_active {
            #[allow(deprecated)] // `try_update` needs Rust 1.95; the MSRV is 1.88
            let _ = self
                .active_proposal_count
                .fetch_update(Ordering::Release, Ordering::Relaxed, |n| {
                    Some(n.saturating_sub(1))
                });
        }
        Ok(())
    }

    pub fn get_by_id_or_name(&self, id_or_name: &str) -> Option<ProposalRecord> {
        if let Some(r) = self.proposals.get(id_or_name) {
            return Some(r.clone());
        }
        let id = self.by_name.get(id_or_name).map(|v| v.clone())?;
        self.proposals.get(&id).map(|r| r.clone())
    }

    pub fn get_by_branch(&self, branch_name: &str) -> Option<ProposalRecord> {
        let id = self.by_branch.get(branch_name).map(|v| v.clone())?;
        self.proposals.get(&id).map(|r| r.clone())
    }

    pub fn list_proposals(&self) -> Vec<ProposalRecord> {
        let mut out: Vec<ProposalRecord> = self.proposals.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.created_at_ms.cmp(&b.created_at_ms).then_with(|| a.name.cmp(&b.name)));
        out
    }

    pub fn put_guard(
        &self,
        storage: &StorageEngine,
        spec: GuardSpec,
    ) -> std::result::Result<(), OadsError> {
        if !spec.or_replace && self.guards.contains_key(&spec.name) {
            return Err(OadsError::InvalidSyntax(format!(
                "guard '{}' already exists (use CREATE OR REPLACE GUARD)",
                spec.name
            )));
        }
        let existed = self.guards.contains_key(&spec.name);
        let key = format!("{GUARD_PREFIX}{}", spec.name);
        let payload = serde_json::to_vec(&spec)
            .map_err(|e| OadsError::Internal(format!("serialize guard: {e}")))?;
        storage
            .put_raw_kv(key.as_bytes(), &payload)
            .map_err(|e| OadsError::Internal(e.to_string()))?;
        self.guards.insert(spec.name.clone(), spec);
        if !existed {
            self.active_guard_count.fetch_add(1, Ordering::Release);
        }
        Ok(())
    }

    pub fn drop_guard(
        &self,
        storage: &StorageEngine,
        name: &str,
        if_exists: bool,
    ) -> std::result::Result<(), OadsError> {
        if !self.guards.contains_key(name) {
            if if_exists {
                return Ok(());
            }
            return Err(OadsError::ProposalNotFound(format!(
                "guard '{name}' does not exist"
            )));
        }
        let key = format!("{GUARD_PREFIX}{name}");
        storage
            .delete_raw_kv(key.as_bytes())
            .map_err(|e| OadsError::Internal(e.to_string()))?;
        if self.guards.remove(name).is_some() {
            #[allow(deprecated)] // `try_update` needs Rust 1.95; the MSRV is 1.88
            let _ = self
                .active_guard_count
                .fetch_update(Ordering::Release, Ordering::Relaxed, |n| {
                    Some(n.saturating_sub(1))
                });
        }
        Ok(())
    }

    pub fn list_guards(&self) -> Vec<GuardSpec> {
        let mut out: Vec<GuardSpec> = self.guards.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn append_audit(
        &self,
        storage: &StorageEngine,
        action: &str,
        proposal_id: &str,
        proposal_name: &str,
        actor: &str,
        digest: Option<&str>,
    ) -> Result<SpxAuditEntry> {
        let mut prev_guard = self.audit_prev_hash.lock();
        let seq = self.audit_seq.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        let prev_hash = prev_guard.clone();
        let timestamp_rfc3339 = chrono::Utc::now().to_rfc3339();
        let mut entry = SpxAuditEntry {
            seq,
            timestamp_rfc3339,
            action: action.to_string(),
            proposal_id: proposal_id.to_string(),
            proposal_name: proposal_name.to_string(),
            actor: actor.to_string(),
            digest: digest.map(str::to_string),
            prev_hash,
            hash: String::new(),
        };
        let body = serde_json::to_vec(&entry)
            .map_err(|e| crate::Error::internal(format!("serialize audit: {e}")))?;
        let mut h = Sha256::new();
        h.update(entry.prev_hash.as_bytes());
        h.update(&body);
        entry.hash = hex::encode(h.finalize());
        *prev_guard = entry.hash.clone();

        let key = format!("{AUDIT_PREFIX}{seq:020}");
        let encoded = serde_json::to_vec(&entry)
            .map_err(|e| crate::Error::internal(format!("serialize audit: {e}")))?;
        storage.put_raw_kv(key.as_bytes(), &encoded)?;
        Ok(entry)
    }

    /// Reap expired `Open`/`Proved` proposals and drop their backing branches.
    pub fn sweep_expired_proposals(&self, db: &EmbeddedDatabase) -> usize {
        let now_ms = current_unix_ms();
        let expired: Vec<ProposalRecord> = self
            .proposals
            .iter()
            .filter(|e| {
                let r = e.value();
                matches!(r.state, ProposalState::Open | ProposalState::Proved)
                    && r.expires_at_ms.is_some_and(|exp| exp <= now_ms)
            })
            .map(|e| e.value().clone())
            .collect();
        let mut reaped = 0usize;
        for mut rec in expired {
            let _ = db.storage.drop_branch(&rec.branch_name, true);
            rec.state = ProposalState::Expired;
            if self.upsert_proposal(&db.storage, rec).is_ok() {
                reaped = reaped.saturating_add(1);
            }
        }
        reaped
    }
}

pub(crate) fn current_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
