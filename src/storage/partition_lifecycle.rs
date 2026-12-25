//! Wave P6 (Gap O): Partition lifecycle / tiered-quantization engine (`HOT` / `WARM` / `COLD` / `EXPIRE`).
//!
//! Layers onto `INTERVAL` / temporal `RANGE` partitions (or manual `SET PARTITION TIER`):
//! - `HOT`: full-recall HNSW (`F32` default).
//! - `WARM`: quantized HNSW (`PQ_I8`, `I8`, or `F16` rerank precision).
//! - `COLD` (`SMFI_ONLY`): unloads live HNSW graph while preserving table rows, SMFI bitmaps, and
//!   `PersistedIndexDefinition` so SQL + exact vector scans keep working and promotion back to
//!   `HOT`/`WARM` rebuilds cleanly.
//! - `EXPIRE`: O(1) `DROP TABLE` of the expired partition child (zero HNSW tombstone bloat).

use std::sync::Arc;

use crate::sql::partition::{PartitionLifecyclePolicy, PartitionTier, PartitionTierState, TierPrecision};
use crate::storage::catalog::{index_family, IndexFamily};
use crate::storage::partition_catalog as pcat;
use crate::storage::DdlBatch;
use crate::vector::DistanceMetric;
use crate::{DataType, EmbeddedDatabase, Error, Result, Value};

/// Summary returned by [`EmbeddedDatabase::run_partition_lifecycle`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LifecycleSweepReport {
    /// Partitions transitioned to `WARM`.
    pub demoted_warm: usize,
    /// Partitions transitioned to `COLD` (`SMFI_ONLY`).
    pub demoted_cold: usize,
    /// Expired partitions dropped (`O(1)`).
    pub expired_dropped: usize,
}

impl LifecycleSweepReport {
    /// Total number of transitions executed during this sweep.
    pub fn total(&self) -> usize {
        self.demoted_warm + self.demoted_cold + self.expired_dropped
    }
}

/// Pure policy evaluator: determine target `(tier, precision)` for a partition aged `age_secs`.
pub fn target_tier_for_age(policy: &PartitionLifecyclePolicy, age_secs: i64) -> (PartitionTier, TierPrecision) {
    if policy.expire_after_secs.is_some_and(|e| age_secs >= e) {
        (PartitionTier::Expired, TierPrecision::SmfiOnly)
    } else if policy.cold_after_secs.is_some_and(|c| age_secs >= c) {
        (PartitionTier::Cold, TierPrecision::SmfiOnly)
    } else if policy.warm_after_secs.is_some_and(|w| age_secs >= w) {
        (PartitionTier::Warm, policy.warm_precision)
    } else {
        (PartitionTier::Hot, policy.hot_precision)
    }
}

fn quote_ident(name: &str) -> String {
    name.split('.')
        .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(".")
}

impl EmbeddedDatabase {
    /// Transition a partition child to `tier` (with optional vector precision override).
    pub fn set_partition_tier(
        &self,
        child: &str,
        tier: PartitionTier,
        precision: Option<TierPrecision>,
    ) -> Result<()> {
        if self.storage.is_branch_active() {
            return Err(crate::sql::partition::unsupported(
                "SET PARTITION TIER on a non-main branch",
            ));
        }
        if tier == PartitionTier::Expired {
            return Err(Error::sql_state(
                "22023",
                "use DROP TABLE or RUN PARTITION LIFECYCLE to expire a partition",
            ));
        }
        if pcat::parent_of(&self.storage, child)?.is_none() {
            return Err(crate::sql::partition::wrong_object(format!(
                "\"{child}\" is not a partition"
            )));
        }
        let eff_prec = match (tier, precision) {
            (PartitionTier::Cold, _) => TierPrecision::SmfiOnly,
            (PartitionTier::Hot, Some(p)) => p,
            (PartitionTier::Hot, None) => TierPrecision::F32,
            (PartitionTier::Warm, Some(p)) => p,
            (PartitionTier::Warm, None) => TierPrecision::PqI8,
            (PartitionTier::Expired, _) => TierPrecision::SmfiOnly,
        };

        let catalog = self.storage.catalog();
        let all_indexes = catalog.list_index_definitions()?;
        let vindexes = self.storage.vector_indexes();
        let vec_indexes: Vec<_> = all_indexes
            .into_iter()
            .filter(|(_, def)| {
                def.table_name == child && index_family(def.index_type.as_deref()) == Some(IndexFamily::Vector)
            })
            .collect();

        if !vec_indexes.is_empty() {
            let schema = catalog.get_table_schema(child)?;
            let rows = if tier == PartitionTier::Cold || eff_prec == TierPrecision::SmfiOnly {
                Vec::new()
            } else {
                self.storage.scan_table_branch_aware_with_schema(child, &schema)?
            };

            for (idx_name, def) in vec_indexes {
                if tier == PartitionTier::Cold || eff_prec == TierPrecision::SmfiOnly {
                    if vindexes.index_exists(&idx_name) {
                        let _ = vindexes.drop_index(&idx_name);
                    }
                    continue;
                }
                let prev_metric = vindexes
                    .get_metadata(&idx_name)
                    .map(|m| m.distance_metric())
                    .unwrap_or(DistanceMetric::Cosine);
                let col_idx = schema
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(&def.column_name));
                let mut batch: Vec<(u64, crate::vector::Vector)> = Vec::new();
                if let Some(ci) = col_idx {
                    for row in &rows {
                        if let (Some(rid), Some(Value::Vector(v))) = (row.row_id, row.values.get(ci)) {
                            batch.push((rid, v.clone()));
                        }
                    }
                }
                let dim = col_idx
                    .and_then(|ci| schema.columns.get(ci))
                    .and_then(|c| match c.data_type {
                        DataType::Vector(d) => Some(d),
                        _ => None,
                    })
                    .or_else(|| batch.first().map(|(_, v)| v.len()))
                    .unwrap_or(0);
                if dim == 0 {
                    continue;
                }
                if vindexes.index_exists(&idx_name) {
                    let _ = vindexes.drop_index(&idx_name);
                }
                #[cfg(feature = "vector-persist")]
                {
                    let (rerank_prec, pq_cfg) = match eff_prec {
                        TierPrecision::F32 => (crate::vector::persistent::VectorPrecision::F32, None),
                        TierPrecision::F16 => (crate::vector::persistent::VectorPrecision::F16, None),
                        TierPrecision::I8 => (crate::vector::persistent::VectorPrecision::I8, None),
                        TierPrecision::PqI8 => {
                            let pq = if batch.len() >= 256 {
                                crate::vector::quantization::ProductQuantizerConfig::default_for_dimension(dim).ok()
                            } else {
                                None
                            };
                            (crate::vector::persistent::VectorPrecision::I8, pq)
                        }
                        TierPrecision::SmfiOnly => unreachable!("handled above"),
                    };
                    let training: Vec<crate::vector::Vector> = if pq_cfg.is_some() {
                        batch.iter().map(|(_, v)| v.clone()).collect()
                    } else {
                        Vec::new()
                    };
                    vindexes.create_persistent_index_with_params(
                        idx_name.clone(),
                        child.to_string(),
                        def.column_name.clone(),
                        dim,
                        prev_metric,
                        16,
                        200,
                        pq_cfg,
                        Some(rerank_prec),
                        &training,
                        self.storage.db(),
                        Arc::clone(self.storage.write_gate()),
                    )?;
                }
                #[cfg(not(feature = "vector-persist"))]
                {
                    let _ = vindexes.create_index(
                        idx_name.clone(),
                        child.to_string(),
                        def.column_name.clone(),
                        dim,
                        prev_metric,
                    )?;
                }
                for (rid, vec) in &batch {
                    vindexes.insert_vector(&idx_name, *rid, vec)?;
                }
            }
        }

        let state = PartitionTierState {
            tier,
            precision: eff_prec,
            updated_at_unix_secs: chrono::Utc::now().timestamp(),
        };
        let mut ddl = DdlBatch::new(&self.storage);
        pcat::stage_partition_tier(child, Some(&state), &mut ddl)?;
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Evaluate lifecycle policies and demote/expire partitions relative to `now_unix_secs`.
    pub fn run_partition_lifecycle(
        &self,
        parent: Option<&str>,
        now_unix_secs: i64,
    ) -> Result<LifecycleSweepReport> {
        if self.storage.is_branch_active() {
            return Err(crate::sql::partition::unsupported(
                "RUN PARTITION LIFECYCLE on a non-main branch",
            ));
        }
        let targets: Vec<(String, PartitionLifecyclePolicy)> = match parent {
            Some(p) => {
                let policy = pcat::lifecycle_policy(&self.storage, p)?.ok_or_else(|| {
                    crate::sql::partition::object_not_in_prerequisite_state(format!(
                        "table \"{p}\" has no partition lifecycle policy"
                    ))
                })?;
                vec![(p.to_string(), policy)]
            }
            None => pcat::all_lifecycle_parents(&self.storage)?,
        };

        let mut report = LifecycleSweepReport::default();
        for (parent_name, policy) in targets {
            let Some(pt) = pcat::partitioned_table(&self.storage, &parent_name)? else {
                continue;
            };
            let transform = pt.key_transforms.first().and_then(Option::as_ref);
            let parts = pt.partitions.clone();
            for part in parts {
                let upper = crate::sql::partition::partition_upper_bound_unix_secs(&part.bound, transform);
                let Some(upper_ts) = upper else {
                    continue;
                };
                let age_secs = now_unix_secs.saturating_sub(upper_ts);
                let (wanted_tier, wanted_prec) = target_tier_for_age(&policy, age_secs);
                if wanted_tier == PartitionTier::Expired {
                    self.execute(&format!("DROP TABLE {}", quote_ident(&part.name)))?;
                    report.expired_dropped += 1;
                    continue;
                }
                let current = pcat::partition_tier(&self.storage, &part.name)?;
                let already_there = match current {
                    Some(st) => st.tier == wanted_tier && st.precision == wanted_prec,
                    None => wanted_tier == PartitionTier::Hot && wanted_prec == policy.hot_precision,
                };
                if already_there {
                    continue;
                }
                self.set_partition_tier(&part.name, wanted_tier, Some(wanted_prec))?;
                match wanted_tier {
                    PartitionTier::Warm => report.demoted_warm += 1,
                    PartitionTier::Cold => report.demoted_cold += 1,
                    PartitionTier::Hot | PartitionTier::Expired => {}
                }
            }
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_tier_evaluates_monotonic_thresholds() {
        let policy = PartitionLifecyclePolicy {
            hot_after_secs: Some(7 * 86_400),
            hot_precision: TierPrecision::F32,
            warm_after_secs: Some(30 * 86_400),
            warm_precision: TierPrecision::PqI8,
            cold_after_secs: Some(90 * 86_400),
            expire_after_secs: Some(180 * 86_400),
        };
        assert_eq!(target_tier_for_age(&policy, 5 * 86_400), (PartitionTier::Hot, TierPrecision::F32));
        assert_eq!(target_tier_for_age(&policy, 30 * 86_400), (PartitionTier::Warm, TierPrecision::PqI8));
        assert_eq!(target_tier_for_age(&policy, 90 * 86_400), (PartitionTier::Cold, TierPrecision::SmfiOnly));
        assert_eq!(target_tier_for_age(&policy, 180 * 86_400), (PartitionTier::Expired, TierPrecision::SmfiOnly));
    }
}
