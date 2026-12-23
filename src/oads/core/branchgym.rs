#![forbid(unsafe_code)]
//! `OADS-002` BranchGym AST, HTTP/PyO3 DTOs, SQL parser, and GRPO advantage math.

use serde::{Deserialize, Serialize};

use super::error::OadsError;

/// SQL grammar for BranchGym batch management.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GymStmt {
    ForkBatch {
        batch_id: String,
        count: usize,
        parent: String,
        max_delta_bytes: Option<u64>,
        ttl_secs: u64,
    },
    DestroyBatch {
        batch_id: String,
    },
    ShowBatches,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CaptureSnapshotRequest {
    pub name: String,
    #[serde(default = "default_main")]
    pub branch: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CaptureSnapshotResponse {
    pub name: String,
    pub branch: String,
    pub scn: u64,
    pub captured_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForkBatchRequest {
    #[serde(default, alias = "prefix")]
    pub batch_id: Option<String>,
    #[serde(default = "default_main", alias = "snapshot")]
    pub parent: String,
    pub count: usize,
    #[serde(default)]
    pub ttl_ms: Option<u64>,
    #[serde(default)]
    pub max_delta_bytes: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DestroyBatchRequest {
    #[serde(alias = "prefix")]
    pub batch_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForkBatchResponse {
    pub batch_id: String,
    pub parent: String,
    pub branches: Vec<String>,
    pub elapsed_ms: f64,
    pub max_delta_bytes: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResetBranchRequest {
    pub branch: String,
    #[serde(default = "default_true")]
    pub keep_snapshot: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResetBranchResponse {
    pub branch: String,
    pub keep_snapshot: bool,
    pub elapsed_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepItem {
    pub branch: String,
    pub sql: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepBatchRequest {
    pub steps: Vec<StepItem>,
    #[serde(default = "default_step_timeout_ms")]
    pub step_timeout_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepOutcome {
    pub branch: String,
    pub ok: bool,
    pub affected_rows: u64,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub error: Option<String>,
    pub sqlstate: Option<String>,
    pub elapsed_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepBatchResponse {
    pub outcomes: Vec<StepOutcome>,
    pub elapsed_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyBatchRequest {
    pub branches: Vec<String>,
    pub verifier_sql: String,
    #[serde(default = "default_step_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub include_diff_hash: bool,
    #[serde(default = "default_main")]
    pub base_branch: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RewardOutcome {
    pub branch: String,
    pub ok: bool,
    pub reward: f64,
    pub advantage: f64,
    pub diff_hash: Option<String>,
    pub error: Option<String>,
    pub elapsed_us: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyBatchResponse {
    pub outcomes: Vec<RewardOutcome>,
    pub mean_reward: f64,
    pub std_reward: f64,
    pub elapsed_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GymBatchRecord {
    pub batch_id: String,
    pub parent: String,
    pub branches: Vec<String>,
    pub created_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub max_delta_bytes: Option<u64>,
}

fn default_main() -> String {
    "main".to_string()
}

fn default_true() -> bool {
    true
}

fn default_step_timeout_ms() -> u64 {
    5_000
}

/// Compute GRPO normalized group advantages `(r - mean) / std` over population std-dev.
/// Empty inputs or near-zero variance return all `0.0` with no NaN or Inf values.
#[must_use]
pub fn compute_grpo_advantages(rewards: &[f64]) -> Vec<f64> {
    if rewards.is_empty() {
        return Vec::new();
    }
    let n = rewards.len() as f64;
    let sum: f64 = rewards
        .iter()
        .copied()
        .map(|r| if r.is_finite() { r } else { 0.0 })
        .sum();
    let mean = sum / n;
    let var: f64 = rewards
        .iter()
        .copied()
        .map(|r| {
            let clean = if r.is_finite() { r } else { 0.0 };
            let diff = clean - mean;
            diff * diff
        })
        .sum::<f64>()
        / n;
    let std = var.sqrt();
    if !std.is_finite() || std < 1e-12 {
        return vec![0.0; rewards.len()];
    }
    rewards
        .iter()
        .copied()
        .map(|r| {
            let clean = if r.is_finite() { r } else { 0.0 };
            (clean - mean) / std
        })
        .collect()
}

/// Fast prefix-gated parser for BranchGym SQL verbs.
pub fn try_parse_gym_sql(sql: &str) -> Result<Option<GymStmt>, OadsError> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let words: Vec<&str> = trimmed.split_ascii_whitespace().collect();
    let (Some(&w0), Some(&w1), Some(&w2)) = (words.first(), words.get(1), words.get(2)) else {
        return Ok(None);
    };
    if w0.eq_ignore_ascii_case("FORK") && w1.eq_ignore_ascii_case("GYM") && w2.eq_ignore_ascii_case("BATCH") {
        let batch_id = words
            .get(3)
            .ok_or_else(|| OadsError::InvalidSyntax("FORK GYM BATCH requires <batch_id>".into()))?
            .trim_matches('"')
            .to_string();
        let mut count: Option<usize> = None;
        let mut parent = "main".to_string();
        let mut max_delta_bytes: Option<u64> = None;
        let mut ttl_secs = 300u64;
        let mut idx = 4usize;
        while let Some(&tok) = words.get(idx) {
            if tok.eq_ignore_ascii_case("COUNT") {
                let raw = words
                    .get(idx.saturating_add(1))
                    .ok_or_else(|| OadsError::InvalidSyntax("expected integer after COUNT".into()))?;
                let parsed = raw
                    .parse::<usize>()
                    .map_err(|_| OadsError::InvalidSyntax(format!("invalid COUNT value: {raw}")))?;
                if parsed == 0 {
                    return Err(OadsError::InvalidSyntax("COUNT must be >= 1".into()));
                }
                count = Some(parsed);
                idx = idx.saturating_add(2);
            } else if tok.eq_ignore_ascii_case("FROM") {
                let raw = words
                    .get(idx.saturating_add(1))
                    .ok_or_else(|| OadsError::InvalidSyntax("expected branch name after FROM".into()))?;
                parent = raw.trim_matches('"').to_string();
                idx = idx.saturating_add(2);
            } else if tok.eq_ignore_ascii_case("MAX_DELTA_BYTES") {
                let raw = words
                    .get(idx.saturating_add(1))
                    .ok_or_else(|| OadsError::InvalidSyntax("expected byte limit after MAX_DELTA_BYTES".into()))?;
                let parsed = raw
                    .parse::<u64>()
                    .map_err(|_| OadsError::InvalidSyntax(format!("invalid MAX_DELTA_BYTES value: {raw}")))?;
                max_delta_bytes = Some(parsed);
                idx = idx.saturating_add(2);
            } else if tok.eq_ignore_ascii_case("TTL") {
                let raw = words
                    .get(idx.saturating_add(1))
                    .ok_or_else(|| OadsError::InvalidSyntax("expected seconds after TTL".into()))?;
                let parsed = parse_duration_secs(raw)?;
                ttl_secs = parsed;
                idx = idx.saturating_add(2);
            } else {
                return Err(OadsError::InvalidSyntax(format!(
                    "unexpected token in FORK GYM BATCH: {tok}"
                )));
            }
        }
        let count = count.ok_or_else(|| OadsError::InvalidSyntax("FORK GYM BATCH requires COUNT <n>".into()))?;
        return Ok(Some(GymStmt::ForkBatch {
            batch_id,
            count,
            parent,
            max_delta_bytes,
            ttl_secs,
        }));
    }
    if w0.eq_ignore_ascii_case("DESTROY") && w1.eq_ignore_ascii_case("GYM") && w2.eq_ignore_ascii_case("BATCH") {
        let batch_id = words
            .get(3)
            .ok_or_else(|| OadsError::InvalidSyntax("DESTROY GYM BATCH requires <batch_id>".into()))?
            .trim_matches('"')
            .to_string();
        if words.len() > 4 {
            return Err(OadsError::InvalidSyntax(
                "unexpected trailing tokens in DESTROY GYM BATCH".into(),
            ));
        }
        return Ok(Some(GymStmt::DestroyBatch { batch_id }));
    }
    if w0.eq_ignore_ascii_case("SHOW") && w1.eq_ignore_ascii_case("GYM") && w2.eq_ignore_ascii_case("BATCHES") {
        return Ok(Some(GymStmt::ShowBatches));
    }
    Ok(None)
}

pub(crate) fn parse_duration_secs(raw: &str) -> Result<u64, OadsError> {
    let clean = raw.trim().trim_matches('\'').to_ascii_lowercase();
    if let Some(num) = clean.strip_suffix("ms") {
        let ms = num
            .trim()
            .parse::<u64>()
            .map_err(|_| OadsError::InvalidSyntax(format!("invalid duration: {raw}")))?;
        return Ok(ms.div_ceil(1_000));
    }
    if let Some(num) = clean.strip_suffix('h') {
        let h = num
            .trim()
            .parse::<u64>()
            .map_err(|_| OadsError::InvalidSyntax(format!("invalid duration: {raw}")))?;
        return Ok(h.saturating_mul(3_600));
    }
    if let Some(num) = clean.strip_suffix('m') {
        let m = num
            .trim()
            .parse::<u64>()
            .map_err(|_| OadsError::InvalidSyntax(format!("invalid duration: {raw}")))?;
        return Ok(m.saturating_mul(60));
    }
    let num = clean.strip_suffix('s').unwrap_or(&clean);
    num.trim()
        .parse::<u64>()
        .map_err(|_| OadsError::InvalidSyntax(format!("invalid duration: {raw}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grpo_advantages_handles_normal_and_zero_variance() {
        let adv = compute_grpo_advantages(&[1.0, 3.0]);
        assert_eq!(adv.len(), 2);
        let a0 = adv.first().copied().unwrap_or(0.0);
        let a1 = adv.get(1).copied().unwrap_or(0.0);
        assert!((a0 + 1.0).abs() < 1e-9);
        assert!((a1 - 1.0).abs() < 1e-9);

        let flat = compute_grpo_advantages(&[5.0, 5.0, 5.0]);
        assert_eq!(flat, vec![0.0, 0.0, 0.0]);
        assert_eq!(compute_grpo_advantages(&[]), [] as [f64; 0]);
    }

    #[test]
    fn parses_gym_statements() {
        let stmt = try_parse_gym_sql("FORK GYM BATCH b1 COUNT 16 FROM main MAX_DELTA_BYTES 65536 TTL 120s")
            .ok()
            .flatten();
        assert_eq!(
            stmt,
            Some(GymStmt::ForkBatch {
                batch_id: "b1".into(),
                count: 16,
                parent: "main".into(),
                max_delta_bytes: Some(65536),
                ttl_secs: 120,
            })
        );
        assert_eq!(
            try_parse_gym_sql("DESTROY GYM BATCH b1").ok().flatten(),
            Some(GymStmt::DestroyBatch { batch_id: "b1".into() })
        );
        assert_eq!(
            try_parse_gym_sql("SHOW GYM BATCHES").ok().flatten(),
            Some(GymStmt::ShowBatches)
        );
    }
}
