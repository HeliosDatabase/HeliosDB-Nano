//! Deterministic skew evaluation and tail-subrange planner (`designs/shard-rebalance.md` §4).

/// Per-range load snapshot read from `hdb_shards` for an `owned` range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedRangeLoad {
    pub first_slot: u16,
    pub last_slot: u16,
    pub slots: u64,
    pub rows: u64,
    pub bytes: u64,
}

/// Per-shard load & map state collected across the cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardClusterNode {
    pub shard_id: String,
    pub sql_addr: Option<String>,
    pub move_addr: Option<String>,
    pub is_self: bool,
    pub shard_map_version: u64,
    pub rebalancer_enabled: bool,
    pub owned_ranges: Vec<OwnedRangeLoad>,
}

impl ShardClusterNode {
    pub fn total_slots(&self) -> u64 {
        self.owned_ranges.iter().map(|r| r.slots).sum()
    }

    pub fn total_rows(&self) -> u64 {
        self.owned_ranges.iter().map(|r| r.rows).sum()
    }

    pub fn total_bytes(&self) -> u64 {
        self.owned_ranges.iter().map(|r| r.bytes).sum()
    }
}

/// Output of `plan_next_move`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanDecision {
    Move(PlannedMove),
    Idle { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedMove {
    pub source_shard: String,
    pub target_shard: String,
    pub first_slot: u16,
    pub last_slot: u16,
    pub target_version: u64,
    pub effective_metric: &'static str,
    pub skew_percent: u64,
    pub reason: String,
}

/// Resolve effective metric (`"bytes"` | `"rows"` | `"slots"`), falling back to `"slots"`
/// when byte/row counts across shards are all zero or identical (`designs/shard-rebalance.md` §2).
pub fn resolve_effective_metric(configured: &str, nodes: &[ShardClusterNode]) -> &'static str {
    match configured.trim().to_ascii_lowercase().as_str() {
        "bytes" => {
            let vals: Vec<u64> = nodes.iter().map(ShardClusterNode::total_bytes).collect();
            let min_v = vals.iter().copied().min().unwrap_or(0);
            let max_v = vals.iter().copied().max().unwrap_or(0);
            if max_v > 0 && max_v != min_v {
                "bytes"
            } else {
                "slots"
            }
        }
        "rows" => {
            let vals: Vec<u64> = nodes.iter().map(ShardClusterNode::total_rows).collect();
            let min_v = vals.iter().copied().min().unwrap_or(0);
            let max_v = vals.iter().copied().max().unwrap_or(0);
            if max_v > 0 && max_v != min_v {
                "rows"
            } else {
                "slots"
            }
        }
        _ => "slots",
    }
}

fn node_load(node: &ShardClusterNode, metric: &str) -> u64 {
    match metric {
        "bytes" => node.total_bytes(),
        "rows" => node.total_rows(),
        _ => node.total_slots(),
    }
}

fn range_load(r: &OwnedRangeLoad, metric: &str) -> u64 {
    match metric {
        "bytes" => r.bytes,
        "rows" => r.rows,
        _ => r.slots,
    }
}

/// Compute the next bounded slot-range move across `nodes`, or `PlanDecision::Idle` when balanced.
pub fn plan_next_move(
    nodes: &[ShardClusterNode],
    configured_metric: &str,
    imbalance_threshold_pct: u8,
    max_batch_slots: u16,
) -> PlanDecision {
    if nodes.len() < 2 {
        return PlanDecision::Idle {
            reason: "cluster has fewer than 2 shards".to_string(),
        };
    }

    let metric = resolve_effective_metric(configured_metric, nodes);
    let loads: Vec<u64> = nodes.iter().map(|n| node_load(n, metric)).collect();
    let total_load: u64 = loads.iter().sum();
    let avg_load = total_load / (nodes.len() as u64);
    if avg_load == 0 {
        return PlanDecision::Idle {
            reason: "cluster owns 0 slots/load".to_string(),
        };
    }

    // Fullest shard `s_max` (tie-break: lexicographically highest shard_id)
    // and emptiest shard `s_min` (tie-break: lexicographically lowest shard_id).
    let mut max_idx = 0usize;
    let mut min_idx = 0usize;
    for (i, n) in nodes.iter().enumerate() {
        let l = loads.get(i).copied().unwrap_or(0);
        let cur_max = loads.get(max_idx).copied().unwrap_or(0);
        if l > cur_max || (l == cur_max && n.shard_id.as_str() > nodes.get(max_idx).map_or("", |m| m.shard_id.as_str()))
        {
            max_idx = i;
        }
        let cur_min = loads.get(min_idx).copied().unwrap_or(0);
        if l < cur_min || (l == cur_min && n.shard_id.as_str() < nodes.get(min_idx).map_or("", |m| m.shard_id.as_str()))
        {
            min_idx = i;
        }
    }

    let Some(s_max) = nodes.get(max_idx) else {
        return PlanDecision::Idle {
            reason: "no source shard".to_string(),
        };
    };
    let Some(s_min) = nodes.get(min_idx) else {
        return PlanDecision::Idle {
            reason: "no target shard".to_string(),
        };
    };
    if s_max.shard_id == s_min.shard_id {
        return PlanDecision::Idle {
            reason: "loads are identical across shards".to_string(),
        };
    }

    let l_max = loads.get(max_idx).copied().unwrap_or(0);
    let l_min = loads.get(min_idx).copied().unwrap_or(0);
    let diff = l_max.saturating_sub(l_min);
    let skew_pct = diff.saturating_mul(100) / avg_load;
    if skew_pct < u64::from(imbalance_threshold_pct) {
        return PlanDecision::Idle {
            reason: format!(
                "balanced: {metric} skew {skew_pct}% < threshold {imbalance_threshold_pct}% (max={} on {}, min={} on {})",
                l_max, s_max.shard_id, l_min, s_min.shard_id
            ),
        };
    }

    // Pick `s_max`'s highest owned range (or highest-load owned range if tail range has 0 load under metric).
    let mut candidate_ranges = s_max.owned_ranges.clone();
    candidate_ranges.sort_by_key(|r| r.first_slot);
    let chosen_range = candidate_ranges
        .iter()
        .rev()
        .find(|r| range_load(r, metric) > 0)
        .or_else(|| candidate_ranges.last());
    let Some(r) = chosen_range else {
        return PlanDecision::Idle {
            reason: format!("source shard {} owns no movable slot ranges", s_max.shard_id),
        };
    };

    let r_slots = u64::from(r.last_slot - r.first_slot) + 1;
    let r_load = range_load(r, metric).max(1);
    // Parity target: move at most `diff / 2` load so `s_min` never flips above `s_max`!
    let half_gap_load = (diff / 2).max(1);
    let slots_for_parity = if metric == "slots" {
        half_gap_load
    } else {
        // Proportional width of `r`: `half_gap_load * r_slots / r_load`
        ((half_gap_load as u128 * r_slots as u128) / (r_load as u128)).max(1) as u64
    };

    let max_batch = u64::from(max_batch_slots.max(1));
    let width = slots_for_parity.min(max_batch).min(r_slots).max(1) as u16;
    // Ensure moving `width` slots strictly reduces `|L(s_max) - L(s_min)|` without flipping `s_min > s_max`.
    let est_moved = ((r_load as u128 * u128::from(width)) / (r_slots as u128)) as u64;
    if est_moved >= diff {
        return PlanDecision::Idle {
            reason: format!("smallest subrange move ({est_moved} {metric}) would not strictly reduce gap ({diff})"),
        };
    }

    let hi = r.last_slot;
    let lo = hi.saturating_sub(width - 1);
    let max_ver = nodes.iter().map(|n| n.shard_map_version).max().unwrap_or(1);
    let target_version = max_ver.saturating_add(1);
    let reason = format!(
        "skew {skew_pct}% >= {imbalance_threshold_pct}% ({metric}: {}={l_max}, {}={l_min}); moving {width} slot(s) {lo}..={hi} at version {target_version}",
        s_max.shard_id, s_min.shard_id
    );

    PlanDecision::Move(PlannedMove {
        source_shard: s_max.shard_id.clone(),
        target_shard: s_min.shard_id.clone(),
        first_slot: lo,
        last_slot: hi,
        target_version,
        effective_metric: metric,
        skew_percent: skew_pct,
        reason,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn planner_splits_tail_subrange_and_prevents_overshoot() {
        let nodes = vec![
            ShardClusterNode {
                shard_id: "shard-a".into(),
                sql_addr: None,
                move_addr: Some("127.0.0.1:9001".into()),
                is_self: true,
                shard_map_version: 1,
                rebalancer_enabled: true,
                owned_ranges: vec![OwnedRangeLoad {
                    first_slot: 0,
                    last_slot: 16383,
                    slots: 16384,
                    rows: 0,
                    bytes: 0,
                }],
            },
            ShardClusterNode {
                shard_id: "shard-b".into(),
                sql_addr: Some("/tmp/b.sock".into()),
                move_addr: Some("127.0.0.1:9002".into()),
                is_self: false,
                shard_map_version: 1,
                rebalancer_enabled: false,
                owned_ranges: vec![],
            },
        ];

        // Configured `"bytes"` falls back to `"slots"` when bytes == 0, and caps batch at 512!
        let PlanDecision::Move(m) = plan_next_move(&nodes, "bytes", 15, 512) else {
            panic!("expected move");
        };
        assert_eq!(m.source_shard, "shard-a");
        assert_eq!(m.target_shard, "shard-b");
        assert_eq!(m.first_slot, 16384 - 512);
        assert_eq!(m.last_slot, 16383);
        assert_eq!(m.target_version, 2);
        assert_eq!(m.effective_metric, "slots");
    }
}
