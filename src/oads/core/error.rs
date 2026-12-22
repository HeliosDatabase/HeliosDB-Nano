#![forbid(unsafe_code)]
//! OADS error types and stable SQLSTATE / HTTP status mapping across `OADS-001`–`020`.

use crate::Error;

/// Canonical machine-readable error tags embedded in `Error::query_execution` messages.
pub const TAG_SX001: &str = "[SX001]";
pub const TAG_SX002: &str = "[SX002]";
pub const TAG_SX003: &str = "[SX003]";
pub const TAG_SX004: &str = "[SX004]";
pub const TAG_SX005: &str = "[SX005]";
pub const TAG_BG001: &str = "[BG001]";
pub const TAG_BG002: &str = "[BG002]";
pub const TAG_TT001: &str = "[TT001]";
pub const TAG_CX001: &str = "[CX001]";
pub const TAG_PS001: &str = "[PS001]";
pub const TAG_0A000: &str = "[0A000]";
pub const TAG_TD001: &str = "[TD001]";
pub const TAG_LB001: &str = "[LB001]";
pub const TAG_GB001: &str = "[GB001]";
pub const TAG_AW001: &str = "[AW001]";
pub const TAG_SC001: &str = "[SC001]";
pub const TAG_CS001: &str = "[CS001]";
pub const TAG_DL001: &str = "[DL001]";
pub const TAG_WP001: &str = "[WP001]";
pub const TAG_KV001: &str = "[KV001]";
pub const TAG_CT001: &str = "[CT001]";
pub const TAG_BS001: &str = "[BS001]";
pub const TAG_SS001: &str = "[SS001]";
pub const TAG_MS001: &str = "[MS001]";
pub const TAG_SH001: &str = "[SH001]";

/// OADS v0.1 domain error enum aligned with `oads-core`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OadsError {
    #[error("{TAG_SX001} guard violation: {0}")]
    GuardViolation(String),

    #[error("{TAG_SX002} guard timeout: {0}")]
    GuardTimeout(String),

    #[error("{TAG_SX003} merge/revert conflict: {0}")]
    MergeConflict(String),

    #[error("{TAG_SX004} proposal not found: {0}")]
    ProposalNotFound(String),

    #[error("{TAG_SX005} proof required or stale: {0}")]
    ProofInvalid(String),

    #[error("permission denied: {0}")]
    PermissionDenied(String),

    #[error("{TAG_BG002} snapshot not found: {0}")]
    SnapshotNotFound(String),

    #[error("{TAG_BG001} branch delta quota exceeded: {0}")]
    BranchQuotaExceeded(String),

    #[error("{TAG_TT001} taint policy violation: {0}")]
    TaintViolation(String),

    #[error("{TAG_CX001} token budget exceeded: {0}")]
    TokenBudgetExceeded(String),

    #[error("{TAG_PS001} unsupported protocol (fail-closed): {0}")]
    UnsupportedProtocol(String),

    #[error("{TAG_0A000} feature not supported: {0}")]
    FeatureNotSupported(String),

    #[error("{TAG_TD001} tool policy violation: {0}")]
    ToolPolicyViolation(String),

    #[error("{TAG_LB001} live binding error: {0}")]
    LiveBindingError(String),

    #[error("{TAG_GB001} ghost mask policy error: {0}")]
    MaskPolicyError(String),

    #[error("{TAG_AW001} wasm sandbox violation: {0}")]
    WasmSandboxViolation(String),

    #[error("{TAG_SC001} semantic cache error: {0}")]
    SemanticCacheError(String),

    #[error("{TAG_CS001} schema contract violation: {0}")]
    ContractViolation(String),

    #[error("{TAG_DL001} data lease denied: {0}")]
    LeaseDenied(String),

    #[error("{TAG_WP001} agent world error: {0}")]
    WorldProtocolError(String),

    #[error("{TAG_KV001} kv store error: {0}")]
    KvStoreError(String),

    #[error("{TAG_CT001} causal trace error: {0}")]
    CausalTraceError(String),

    #[error("{TAG_BS001} query budget exceeded: {0}")]
    BudgetExceeded(String),

    #[error("{TAG_SS001} semantic constraint violation: {0}")]
    SemanticConstraintViolation(String),

    #[error("{TAG_MS001} mesh sync error: {0}")]
    MeshSyncError(String),

    #[error("{TAG_SH001} shadow cut mismatch: {0}")]
    ShadowCutMismatch(String),

    #[error("syntax error in OADS statement: {0}")]
    InvalidSyntax(String),

    #[error("OADS internal error: {0}")]
    Internal(String),
}

impl OadsError {
    /// PostgreSQL SQLSTATE corresponding to this error.
    #[must_use]
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::GuardViolation(_) => "P0001",
            Self::GuardTimeout(_) => "57014",
            Self::MergeConflict(_) => "40001",
            Self::ProposalNotFound(_) => "42704",
            Self::ProofInvalid(_) => "55000",
            Self::PermissionDenied(_) => "42501",
            Self::SnapshotNotFound(_) => "22023",
            Self::BranchQuotaExceeded(_) => "53100",
            Self::TaintViolation(_) => "TT001",
            Self::TokenBudgetExceeded(_) => "CX001",
            Self::UnsupportedProtocol(_) => "PS001",
            Self::FeatureNotSupported(_) => "0A000",
            Self::ToolPolicyViolation(_) => "TD001",
            Self::LiveBindingError(_) => "LB001",
            Self::MaskPolicyError(_) => "GB001",
            Self::WasmSandboxViolation(_) => "AW001",
            Self::SemanticCacheError(_) => "SC001",
            Self::ContractViolation(_) => "CS001",
            Self::LeaseDenied(_) => "DL001",
            Self::WorldProtocolError(_) => "WP001",
            Self::KvStoreError(_) => "KV001",
            Self::CausalTraceError(_) => "CT001",
            Self::BudgetExceeded(_) => "BS001",
            Self::SemanticConstraintViolation(_) => "SS001",
            Self::MeshSyncError(_) => "MS001",
            Self::ShadowCutMismatch(_) => "SH001",
            Self::InvalidSyntax(_) => "42601",
            Self::Internal(_) => "XX000",
        }
    }

    /// Short machine-readable tag (`SX001`, `BG001`, `TT001`, ...) when defined.
    #[must_use]
    pub fn tag(&self) -> Option<&'static str> {
        match self {
            Self::GuardViolation(_) => Some("SX001"),
            Self::GuardTimeout(_) => Some("SX002"),
            Self::MergeConflict(_) => Some("SX003"),
            Self::ProposalNotFound(_) => Some("SX004"),
            Self::ProofInvalid(_) => Some("SX005"),
            Self::BranchQuotaExceeded(_) => Some("BG001"),
            Self::SnapshotNotFound(_) => Some("BG002"),
            Self::TaintViolation(_) => Some("TT001"),
            Self::TokenBudgetExceeded(_) => Some("CX001"),
            Self::UnsupportedProtocol(_) => Some("PS001"),
            Self::FeatureNotSupported(_) => Some("0A000"),
            Self::ToolPolicyViolation(_) => Some("TD001"),
            Self::LiveBindingError(_) => Some("LB001"),
            Self::MaskPolicyError(_) => Some("GB001"),
            Self::WasmSandboxViolation(_) => Some("AW001"),
            Self::SemanticCacheError(_) => Some("SC001"),
            Self::ContractViolation(_) => Some("CS001"),
            Self::LeaseDenied(_) => Some("DL001"),
            Self::WorldProtocolError(_) => Some("WP001"),
            Self::KvStoreError(_) => Some("KV001"),
            Self::CausalTraceError(_) => Some("CT001"),
            Self::BudgetExceeded(_) => Some("BS001"),
            Self::SemanticConstraintViolation(_) => Some("SS001"),
            Self::MeshSyncError(_) => Some("MS001"),
            Self::ShadowCutMismatch(_) => Some("SH001"),
            Self::PermissionDenied(_) | Self::InvalidSyntax(_) | Self::Internal(_) => None,
        }
    }
}

impl From<OadsError> for Error {
    fn from(err: OadsError) -> Self {
        match err {
            OadsError::InvalidSyntax(msg) => Error::sql_parse(format!("OADS syntax error: {msg}")),
            OadsError::PermissionDenied(msg) => Error::sql_state("42501", msg),
            other => Error::query_execution(other.to_string()),
        }
    }
}

/// Map an engine error message containing an OADS tag to its PG SQLSTATE.
#[must_use]
pub fn sqlstate_for_message(message: &str) -> Option<&'static str> {
    if message.contains(TAG_SX001) {
        Some("P0001")
    } else if message.contains(TAG_SX002) {
        Some("57014")
    } else if message.contains(TAG_SX003) {
        Some("40001")
    } else if message.contains(TAG_SX004) {
        Some("42704")
    } else if message.contains(TAG_SX005) {
        Some("55000")
    } else if message.contains(TAG_BG001) {
        Some("53100")
    } else if message.contains(TAG_BG002) {
        Some("22023")
    } else if message.contains(TAG_TT001) {
        Some("TT001")
    } else if message.contains(TAG_CX001) {
        Some("CX001")
    } else if message.contains(TAG_PS001) {
        Some("PS001")
    } else if message.contains(TAG_0A000) {
        Some("0A000")
    } else if message.contains(TAG_TD001) {
        Some("TD001")
    } else if message.contains(TAG_LB001) {
        Some("LB001")
    } else if message.contains(TAG_GB001) {
        Some("GB001")
    } else if message.contains(TAG_AW001) {
        Some("AW001")
    } else if message.contains(TAG_SC001) {
        Some("SC001")
    } else if message.contains(TAG_CS001) {
        Some("CS001")
    } else if message.contains(TAG_DL001) {
        Some("DL001")
    } else if message.contains(TAG_WP001) {
        Some("WP001")
    } else if message.contains(TAG_KV001) {
        Some("KV001")
    } else if message.contains(TAG_CT001) {
        Some("CT001")
    } else if message.contains(TAG_BS001) {
        Some("BS001")
    } else if message.contains(TAG_SS001) {
        Some("SS001")
    } else if message.contains(TAG_MS001) {
        Some("MS001")
    } else if message.contains(TAG_SH001) {
        Some("SH001")
    } else {
        None
    }
}

/// Map an engine error message containing an OADS tag to `(http_status, error_name, tag_code, retryable)`.
#[must_use]
pub fn http_mapping_for_message(message: &str) -> Option<(u16, &'static str, &'static str, bool)> {
    const TABLE: &[(&str, u16, &str, &str, bool)] = &[
        (TAG_SX001, 422, "GuardViolation", "SX001", false),
        (TAG_SX002, 422, "GuardTimeout", "SX002", true),
        (TAG_SX003, 409, "MergeConflict", "SX003", true),
        (TAG_SX004, 404, "ProposalNotFound", "SX004", false),
        (TAG_SX005, 422, "ProofInvalid", "SX005", false),
        (TAG_BG001, 400, "BranchQuotaExceeded", "BG001", false),
        (TAG_BG002, 404, "SnapshotNotFound", "BG002", false),
        (TAG_TT001, 403, "TaintPolicyViolation", "TT001", false),
        (TAG_CX001, 400, "TokenBudgetExceeded", "CX001", false),
        (TAG_PS001, 501, "UnsupportedProtocol", "PS001", false),
        (TAG_0A000, 501, "FeatureNotSupported", "0A000", false),
        (TAG_TD001, 403, "ToolPolicyViolation", "TD001", false),
        (TAG_LB001, 400, "LiveBindingError", "LB001", false),
        (TAG_GB001, 400, "MaskPolicyError", "GB001", false),
        (TAG_AW001, 403, "WasmSandboxViolation", "AW001", false),
        (TAG_SC001, 400, "SemanticCacheError", "SC001", false),
        (TAG_CS001, 422, "ContractViolation", "CS001", false),
        (TAG_DL001, 403, "LeaseDenied", "DL001", false),
        (TAG_WP001, 400, "WorldProtocolError", "WP001", false),
        (TAG_KV001, 400, "KvStoreError", "KV001", false),
        (TAG_CT001, 400, "CausalTraceError", "CT001", false),
        (TAG_BS001, 429, "BudgetExceeded", "BS001", true),
        (TAG_SS001, 422, "SemanticConstraintViolation", "SS001", false),
        (TAG_MS001, 400, "MeshSyncError", "MS001", false),
        (TAG_SH001, 409, "ShadowCutMismatch", "SH001", false),
    ];
    for &(tag, status, name, code, retryable) in TABLE {
        if message.contains(tag) {
            return Some((status, name, code, retryable));
        }
    }
    None
}
