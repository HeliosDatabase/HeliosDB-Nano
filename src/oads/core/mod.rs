#![forbid(unsafe_code)]
//! Self-contained OADS v0.1 core types, RFC 8785 canonicalizer, parsers, and traits.
//!
//! Kept in-tree with zero extra crate dependencies so CI and crates.io stay green;
//! mirrors `oads-core` wire/trait shapes so it can swap to `pub use oads_core::*;`
//! once the external crate is published.

pub mod branchgym;
pub mod canonical;
pub mod error;
pub mod spectx;
pub mod traits;

pub use branchgym::{
    compute_grpo_advantages, CaptureSnapshotRequest, CaptureSnapshotResponse, ForkBatchRequest,
    ForkBatchResponse, GymBatchRecord, GymStmt, ResetBranchRequest, ResetBranchResponse,
    RewardOutcome, StepBatchRequest, StepBatchResponse, StepItem, StepOutcome, VerifyBatchRequest,
    VerifyBatchResponse,
};
pub use canonical::{jcs_sha256_hex, pk_merkle_root, to_jcs_string};
pub use error::OadsError;
pub use spectx::{
    try_parse_spectx_sql, BeginProposalSpec, DataPrManifest, GuardKind, GuardSeverity, GuardSpec,
    GuardVerdict, ProposalRecord, ProposalState, RaceCandidateScore, RaceResult, SignMode,
    SpecTxStmt,
};
pub use traits::{OadsBranchGymProvider, OadsProposalProvider, OadsReceiptSigner};
