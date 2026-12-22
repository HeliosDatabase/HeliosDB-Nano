#![forbid(unsafe_code)]
//! OADS error types and stable SQLSTATE mapping (`[SX001]`–`[SX005]`, `[TT001]`, `[BG001]`).

use crate::Error;

/// Canonical machine-readable error tags embedded in `Error::query_execution` messages.
pub const TAG_SX001: &str = "[SX001]";
pub const TAG_SX002: &str = "[SX002]";
pub const TAG_SX003: &str = "[SX003]";
pub const TAG_SX004: &str = "[SX004]";
pub const TAG_SX005: &str = "[SX005]";
pub const TAG_TT001: &str = "[TT001]";
pub const TAG_BG001: &str = "[BG001]";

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

    #[error("{TAG_TT001} snapshot not found: {0}")]
    SnapshotNotFound(String),

    #[error("{TAG_BG001} branch delta quota exceeded: {0}")]
    BranchQuotaExceeded(String),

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
            Self::InvalidSyntax(_) => "42601",
            Self::Internal(_) => "XX000",
        }
    }

    /// Short machine-readable tag (`SX001`, `BG001`, ...) when defined.
    #[must_use]
    pub fn tag(&self) -> Option<&'static str> {
        match self {
            Self::GuardViolation(_) => Some("SX001"),
            Self::GuardTimeout(_) => Some("SX002"),
            Self::MergeConflict(_) => Some("SX003"),
            Self::ProposalNotFound(_) => Some("SX004"),
            Self::ProofInvalid(_) => Some("SX005"),
            Self::SnapshotNotFound(_) => Some("TT001"),
            Self::BranchQuotaExceeded(_) => Some("BG001"),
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
    } else if message.contains(TAG_TT001) {
        Some("22023")
    } else if message.contains(TAG_BG001) {
        Some("53100")
    } else {
        None
    }
}
