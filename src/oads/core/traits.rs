#![forbid(unsafe_code)]
//! Shared provider traits aligned with `oads-core`.

use super::branchgym::{
    CaptureSnapshotRequest, CaptureSnapshotResponse, ForkBatchRequest, ForkBatchResponse,
    ResetBranchRequest, ResetBranchResponse, StepBatchRequest, StepBatchResponse,
    VerifyBatchRequest, VerifyBatchResponse,
};
use super::error::OadsError;
use super::spectx::{
    BeginProposalSpec, DataPrManifest, ProposalRecord, RaceResult, SignMode,
};

pub trait OadsReceiptSigner: Send + Sync {
    fn sign_manifest(&self, manifest: &mut DataPrManifest, mode: SignMode) -> Result<(), OadsError>;
    fn verify_manifest(&self, manifest: &DataPrManifest) -> Result<bool, OadsError>;
    fn verify_approval_token(&self, manifest_sha256: &str, token: &str) -> bool;
}

pub trait OadsProposalProvider: Send + Sync {
    fn begin_proposal(&self, spec: &BeginProposalSpec) -> Result<ProposalRecord, OadsError>;
    fn prove_proposal(&self, name: &str, sign_mode: SignMode) -> Result<DataPrManifest, OadsError>;
    fn promote_proposal(
        &self,
        name: &str,
        require_proof: bool,
        expected_sha256: Option<&str>,
        with_rebase: bool,
        approval_token: Option<&str>,
    ) -> Result<ProposalRecord, OadsError>;
    fn revert_proposal(
        &self,
        name: &str,
        approval_token: Option<&str>,
    ) -> Result<ProposalRecord, OadsError>;
    fn abort_proposal(&self, name: &str, if_exists: bool) -> Result<(), OadsError>;
    fn race_proposals(
        &self,
        proposals: &[String],
        score_expr: &str,
        descending: bool,
        timeout_ms: u64,
        discard_losers: bool,
        promote_winner: bool,
    ) -> Result<RaceResult, OadsError>;
}

pub trait OadsBranchGymProvider: Send + Sync {
    fn capture_snapshot(
        &self,
        req: &CaptureSnapshotRequest,
    ) -> Result<CaptureSnapshotResponse, OadsError>;
    fn fork_batch(&self, req: &ForkBatchRequest) -> Result<ForkBatchResponse, OadsError>;
    fn reset_branch(&self, req: &ResetBranchRequest) -> Result<ResetBranchResponse, OadsError>;
    fn step_batch(&self, req: &StepBatchRequest) -> Result<StepBatchResponse, OadsError>;
    fn verify_batch(&self, req: &VerifyBatchRequest) -> Result<VerifyBatchResponse, OadsError>;
    fn destroy_batch(&self, batch_id: &str) -> Result<usize, OadsError>;
}
