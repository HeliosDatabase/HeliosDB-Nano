//! Execution, routing, incremental splits, first-batch cuts, and `REBALANCE PARTITIONS`
//! for `PARTITION BY HILBERT` and `PARTITION BY ZORDER`.
//!
//! Row sweeping, fencing, per-step locking, and background slice upkeep delegate to
//! the shared [`crate::partition_settle`] engine.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::partition_exec::{display_name, EmptyClusterCreation};
use crate::partition_settle::{is_transient_or_abort, LOCK_WAIT, Patience, PlacementBackend, PlacementSnapshot};
use crate::sql::logical_plan::LogicalExpr;
use crate::sql::partition::{self, KeyDatum, PartitionBound, PartitionStrategy};
use crate::storage::partition_catalog::{self as catalog, CachedCurveLayout, Partition, PartitionedTable};
use crate::storage::partition_curve::{
    build_grid_from_sample, choose_incremental_split, CurveKind, CurveLayout, Cut,
};
use crate::storage::table_locks::{ShortWait, MAIN_LEVEL};
use crate::storage::{self, ddl_journal, layout_epochs};
use crate::{sql, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

/// A cluster with fewer rows is never split, whatever `auto_split_rows` says.
const FEWEST_ROWS_TO_SPLIT: u64 = 4;
/// Maximum partitions automatic splits create for one curve table.
const MOST_CLUSTERS: usize = 4096;
/// `R-6`: at most 3 new partitions (k_slice <= 4) created in one 20 ms upkeep slice.
const MAX_SLICE_NEW_CLUSTERS: usize = 3;
/// Maximum sample rows collected for `REBALANCE PARTITIONS` (`B4`).
const REBALANCE_SAMPLE_CAP: u64 = 262_144;
/// Maximum sample rows collected for incremental splits and `R-13` initial cuts.
const SPLIT_SAMPLE_CAP: usize = 16_384;

/// Cached incremental split plan stored in `Upkeep.training` across lock retries (`R-6`).
struct CurveSplitPlan {
    cluster: u32,
    version: u64,
    /// `(target_virtual_idx, axis, cut, keep_left_in_old)` steps; `target_virtual_idx == 0`
    /// means the source `cluster`, `1..` refer to the previously created virtual new clusters.
    steps: Vec<(usize, u8, Cut, bool)>,
}

/// Strategy backend plugging `PARTITION BY HILBERT` / `ZORDER` into [`EmbeddedDatabase::settle_placement`].
pub struct CurvePlacement;

/// Snapshot of a curve-partitioned table under one [`CurveLayout`] version.
pub struct CurveSnapshot<'a> {
    table: &'a PartitionedTable,
    cached: &'a CachedCurveLayout,
    key_indices: Vec<usize>,
    key_types: Vec<DataType>,
}

impl PlacementSnapshot for CurveSnapshot<'_> {
    fn table(&self) -> &PartitionedTable {
        self.table
    }

    fn version(&self) -> u64 {
        self.cached.layout.state.version
    }

    fn unsettled(&self) -> &[u32] {
        &self.cached.layout.state.unsettled
    }

    fn partition(&self, id: u32) -> Option<&Partition> {
        self.table.cluster_partition(id)
    }

    fn home(&self, row: &Tuple) -> Result<Option<&Partition>> {
        let mut key = Vec::with_capacity(self.key_indices.len());
        for (&idx, dt) in self.key_indices.iter().zip(self.key_types.iter()) {
            let val = row.values.get(idx).unwrap_or(&Value::Null);
            key.push(KeyDatum::from_value(val, dt)?);
        }
        Ok(self.table.partition_of_curve(&key))
    }

    fn partition_id(&self, partition: &Partition) -> Option<u32> {
        match partition.bound {
            PartitionBound::VectorCluster { cluster_id } => Some(cluster_id),
            _ => None,
        }
    }
}

impl PlacementBackend for CurvePlacement {
    type Snapshot<'a> = CurveSnapshot<'a>;

    fn kind_label(&self) -> &'static str {
        "HILBERT or ZORDER"
    }

    fn load<'a>(&self, db: &EmbeddedDatabase, table: &'a PartitionedTable) -> Result<Option<Self::Snapshot<'a>>> {
        if !matches!(
            table.key.strategy,
            PartitionStrategy::Hilbert | PartitionStrategy::Zorder
        ) {
            return Ok(None);
        }
        let Some(cached) = table.curve_layout.as_deref() else {
            return Ok(None);
        };
        let mut key_indices = Vec::with_capacity(table.key.columns.len());
        let mut schema_opt: Option<Schema> = None;
        for (slot, col_name) in table.key.columns.iter().enumerate() {
            if let Some(Some(idx)) = table.key_indices.get(slot) {
                key_indices.push(*idx);
            } else {
                let schema = match &schema_opt {
                    Some(s) => s,
                    None => schema_opt.insert(db.storage.catalog().get_table_schema(&table.name)?),
                };
                let idx = schema
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(col_name))
                    .ok_or_else(|| Error::internal(format!("column \"{col_name}\" does not exist")))?;
                key_indices.push(idx);
            }
        }
        Ok(Some(CurveSnapshot {
            table,
            cached,
            key_indices,
            key_types: table.key_types.clone(),
        }))
    }

    fn table_version(&self, table: &PartitionedTable) -> Option<u64> {
        table.curve_layout.as_ref().map(|c| c.layout.state.version)
    }

    fn report_clean(
        &self,
        db: &EmbeddedDatabase,
        parent: &str,
        version: u64,
        clean: &[u32],
        settled_at: u64,
    ) -> Result<bool> {
        db.publish_placement(parent, |ddl| {
            let Some(mut layout) = catalog::curve_layout(&db.storage, parent)? else {
                return Ok(false);
            };
            if layout.state.version != version {
                return Ok(false);
            }
            layout.state.unsettled.retain(|cluster| !clean.contains(cluster));
            layout.state.settled_at = settled_at;
            catalog::stage_curve_layout(parent, Some(&layout), ddl)?;
            Ok(true)
        })
    }

    fn mark_restored_unsettled(&self, db: &EmbeddedDatabase, parent: &str, ids: &[u32]) -> Result<bool> {
        db.publish_placement(parent, |ddl| {
            let Some(mut layout) = catalog::curve_layout(&db.storage, parent)? else {
                return Ok(false);
            };
            layout.state.rows_arrived(ids);
            catalog::stage_curve_layout(parent, Some(&layout), ddl)?;
            Ok(true)
        })
    }

    fn partition_ids(&self, table: &PartitionedTable) -> Vec<u32> {
        table.cluster_ids()
    }
}

impl EmbeddedDatabase {
    /// Create initial cluster 0 (`{parent}_cv_0`) and initial [`CurveLayout`] for a new curve table.
    pub(crate) fn curve_create_cluster_zero(&self, parent: &str, txn: Option<&storage::Transaction>) -> Result<()> {
        let Some(rec) = catalog::key_record(&self.storage, parent)? else {
            return Ok(());
        };
        let kind = CurveKind::from_strategy(rec.key.strategy)
            .ok_or_else(|| Error::internal("curve_create_cluster_zero called on non-curve table"))?;
        let dims = u8::try_from(rec.key.columns.len()).unwrap_or(2);
        {
            let writes = self.storage.layout_epochs().centroid_writes(parent);
            let _one = writes
                .try_lock_for(self.storage.table_locks().timeout())
                .ok_or_else(|| Error::table_lock_timeout(parent, "its placement is being changed", Duration::ZERO))?;
            ddl_journal::run_atomic_ddl(&self.storage, || {
                self.curve_create_empty_cluster(parent, 0, txn)?;
                let mut ddl = storage::DdlBatch::new(&self.storage);
                let layout = CurveLayout::initial(kind, dims);
                catalog::stage_curve_layout(parent, Some(&layout), &mut ddl)?;
                ddl.commit().map(|_| ())
            })?;
        }
        catalog::forget(&self.storage);
        self.placement_upkeep.forget(parent);
        Ok(())
    }

    /// Create one empty cluster partition `{parent}_cv_{cluster}` under `EmptyClusterCreation` (`R-8`),
    /// never taking an `EXCLUSIVE` lock on `parent` or `fk.references_table`.
    fn curve_create_empty_cluster(
        &self,
        parent: &str,
        cluster: u32,
        txn: Option<&storage::Transaction>,
    ) -> Result<String> {
        let _empty = EmptyClusterCreation::enter();
        let meta = self.storage.catalog();
        let base = format!("{parent}_cv_{cluster}");
        let mut name = base.clone();
        let mut attempt = 0_u32;
        while meta.table_exists(&name)? {
            attempt = attempt.saturating_add(1);
            name = format!("{base}_{attempt}");
        }
        self.partition_create_child(
            parent,
            &name,
            &PartitionBound::VectorCluster { cluster_id: cluster },
            txn,
        )?;
        Ok(name)
    }

    /// Route rows of an `INSERT` / `UPDATE` into a `HILBERT` / `ZORDER` table, performing
    /// `R-13` first-batch cut on large initial batches and locking target leaves `SHARED`
    /// in sorted order with layout-version verification (`route_and_lock`).
    pub(crate) fn curve_route(
        &self,
        table: &mut Cow<'_, PartitionedTable>,
        schema: &Schema,
        columns: &mut Vec<String>,
        rows: &mut [Vec<LogicalExpr>],
        evaluator: &sql::Evaluator,
        txn: Option<&storage::Transaction>,
    ) -> Result<Vec<usize>> {
        let dims = table.key.columns.len();
        let mut col_vals = Vec::with_capacity(dims);
        let key_cols = table.key.columns.clone();
        for col in &key_cols {
            col_vals.push(Self::partition_routing_values(schema, col, columns, rows, evaluator)?);
        }
        let mut datums: Vec<Vec<KeyDatum>> = Vec::with_capacity(rows.len());
        for row_idx in 0..rows.len() {
            let mut key = Vec::with_capacity(dims);
            for (c_vals, dt) in col_vals.iter().zip(table.key_types.iter()) {
                let val = c_vals.get(row_idx).unwrap_or(&Value::Null);
                key.push(KeyDatum::from_value(val, dt)?);
            }
            datums.push(key);
        }
        let reload = |table: &mut Cow<'_, PartitionedTable>| -> Result<()> {
            let now = catalog::partitioned_table(&self.storage, &table.name)?
                .ok_or_else(|| Error::internal("a curve-partitioned table disappeared under an INSERT"))?;
            let same = match (&now.curve_layout, &table.curve_layout) {
                (Some(a), Some(b)) => std::sync::Arc::ptr_eq(a, b) && now.partitions.len() == table.partitions.len(),
                _ => false,
            };
            if !same {
                *table = Cow::Owned((*now).clone());
            }
            Ok(())
        };
        if table.partitions.is_empty() {
            self.curve_create_cluster_zero(&table.name, txn)?;
            reload(table)?;
        }
        if self.curve_cut_on_insert(table, &datums)? {
            reload(table)?;
        }
        self.route_and_lock(
            table,
            |table, positions| {
                let mut targets = Vec::with_capacity(datums.len());
                for key in &datums {
                    let target = table
                        .partition_of_curve(key)
                        .and_then(|p| positions.get(p.name.as_str()))
                        .ok_or_else(|| partition::wrong_object(format!("\"{}\" has no curve cluster", table.name)))?;
                    targets.push(*target);
                }
                Ok(targets)
            },
            |table| table.curve_layout.as_ref().map(|c| c.layout.state.version),
            reload,
        )
    }

    /// `R-13`: on the first large `INSERT` batch into a single-cluster curve table,
    /// cut a flat [`CurveGrid`] from the incoming rows so they land directly in `k`
    /// balanced partitions without later moving row-by-row.
    fn curve_cut_on_insert(&self, table: &PartitionedTable, datums: &[Vec<KeyDatum>]) -> Result<bool> {
        let (Some(spec), Some(cached)) = (&table.curve_spec, &table.curve_layout) else {
            return Ok(false);
        };
        if table.partitions.len() != 1 || self.storage.is_branch_active() {
            return Ok(false);
        }
        let batch_len = u64::try_from(datums.len()).unwrap_or(u64::MAX);
        if batch_len <= spec.auto_split_rows / 2 {
            return Ok(false);
        }
        let k = usize::try_from((2 * batch_len).div_ceil(spec.auto_split_rows.max(FEWEST_ROWS_TO_SPLIT)))
            .unwrap_or(64)
            .clamp(2, 64)
            .min(MOST_CLUSTERS);
        if k < 2 {
            return Ok(false);
        }
        let every = datums.len().div_ceil(SPLIT_SAMPLE_CAP).max(1);
        let samples: Vec<(u32, Vec<KeyDatum>)> = datums
            .iter()
            .step_by(every)
            .take(SPLIT_SAMPLE_CAP)
            .map(|row| (0u32, row.clone()))
            .collect();
        let Some((grid, cids, next_id)) = build_grid_from_sample(
            cached.layout.kind,
            usize::from(cached.layout.dims),
            0,
            &samples,
            k,
            cached.layout.state.next_cluster_id.max(1),
            false,
        ) else {
            return Ok(false);
        };
        let _commits_itself = match ddl_journal::current_non_empty() {
            None => Some(ddl_journal::unbound()),
            Some(_) if catalog::is_committed(&self.storage, &table.name)? => return Ok(false),
            Some(_) => None,
        };
        let _soon = ShortWait::at_most(LOCK_WAIT);
        let expected_version = cached.layout.state.version;
        let outcome = layout_epochs::outside_statement(|| -> Result<Option<u64>> {
            let writes = self.storage.layout_epochs().centroid_writes(&table.name);
            let Some(_one) = writes.try_lock_for(self.storage.table_locks().timeout()) else {
                return Ok(None);
            };
            let published = ddl_journal::run_atomic_ddl(&self.storage, || {
                let Some(mut stored) = catalog::curve_layout(&self.storage, &table.name)? else {
                    return Ok(None);
                };
                if stored.state.version != expected_version {
                    return Ok(None);
                }
                let current_parts = catalog::child_list_active(&self.storage, &table.name)?;
                if current_parts.len() != 1 {
                    return Ok(None);
                }
                for &cid in cids.iter().skip(1) {
                    self.curve_create_empty_cluster(&table.name, cid, None)?;
                }
                stored.set_root_grid(grid, &cids, next_id);
                stored.state.rows_arrived(&[0]);
                stored.state.trained_on = batch_len;
                let mut ddl = storage::DdlBatch::new(&self.storage);
                catalog::stage_curve_layout(&table.name, Some(&stored), &mut ddl)?;
                ddl.commit()?.wait_replicated();
                Ok(Some(stored.state.version))
            })?;
            Ok(published)
        });
        match outcome {
            Ok(Some(new_version)) => {
                catalog::forget(&self.storage);
                if let Err(e) = self.curve_was_empty(table, 0, new_version) {
                    tracing::debug!(table = %table.name, error = %e, "cluster 0 will be settled later");
                }
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err(e) => {
                tracing::debug!(table = %table.name, error = %e, "initial batch curve cut deferred");
                Ok(false)
            }
        }
    }

    fn curve_was_empty(&self, table: &PartitionedTable, cluster0: u32, version: u64) -> Result<()> {
        let Some(partition) = table.cluster_partition(cluster0) else {
            return Ok(());
        };
        let unused = || self.storage.current_row_counter_high_water(&partition.name) == 0;
        if !unused() {
            return Ok(());
        }
        drop(self.storage.lock_tables_exclusive(
            MAIN_LEVEL,
            &[&partition.name],
            "initial curve layout cut",
        )?);
        if unused() {
            self.publish_placement(&table.name, |ddl| {
                let Some(mut stored) = catalog::curve_layout(&self.storage, &table.name)? else {
                    return Ok(false);
                };
                if stored.state.version != version {
                    return Ok(false);
                }
                stored.state.unsettled.retain(|c| *c != cluster0);
                catalog::stage_curve_layout(&table.name, Some(&stored), ddl)?;
                Ok(true)
            })?;
        }
        Ok(())
    }

    /// Record newly inserted rows per cluster and arm [`PlacementUpkeep`] (`RS-16`).
    pub(crate) fn curve_rows_added(&self, table: &PartitionedTable, added: &[(u32, u64)]) {
        if self.storage.is_branch_active()
            || self.placement_upkeep.is_command_active(&table.name)
            || self.placement_upkeep.is_cancelled(&table.name)
        {
            return;
        }
        let (Some(spec), Some(cached)) = (&table.curve_spec, &table.curve_layout) else {
            return;
        };
        let known = self.placement_upkeep.has_rows(&table.name);
        let at_most = if known {
            HashMap::new()
        } else {
            table
                .cluster_ids()
                .into_iter()
                .map(|id| {
                    let hw = table
                        .cluster_partition(id)
                        .map_or(0, |p| self.storage.current_row_counter_high_water(&p.name));
                    (id, hw)
                })
                .collect()
        };
        let clusters = table.partitions.len();
        self.placement_upkeep.with(&table.name, |upkeep| {
            if upkeep.rows.is_empty() {
                upkeep.rows = at_most;
            } else {
                for (cluster, rows) in added {
                    let entry = upkeep.rows.entry(*cluster).or_default();
                    *entry = entry.saturating_add(*rows);
                }
            }
            let too_large = |cluster: u32| {
                let limit = spec
                    .auto_split_rows
                    .max(FEWEST_ROWS_TO_SPLIT)
                    .max(upkeep.inseparable.get(&cluster).copied().unwrap_or(0));
                upkeep.rows.get(&cluster).is_some_and(|rows| *rows > limit)
            };
            let split = clusters < MOST_CLUSTERS && added.iter().any(|(c, _)| too_large(*c));
            let settle = upkeep.has_workable_unsettled(cached.layout.state.version, &cached.layout.state.unsettled);
            upkeep.due |= split || settle;
        });
    }

    /// Background 20 ms upkeep step for a `HILBERT` / `ZORDER` table (`R-6`, `RS-16`).
    pub(crate) fn curve_upkeep_step(&self, parent: &str, until: Instant) -> Result<bool> {
        if self.placement_upkeep.is_command_active(parent) || self.placement_upkeep.is_cancelled(parent) {
            return Ok(false);
        }
        let has_workable = {
            let locks = self.storage.table_locks().statement_scope();
            locks.lock_shared(MAIN_LEVEL, parent)?;
            let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
                self.placement_upkeep.forget(parent);
                return Ok(false);
            };
            let Some(cached) = table.curve_layout.as_ref() else {
                return Ok(false);
            };
            let ver = cached.layout.state.version;
            let unsettled = &cached.layout.state.unsettled;
            self.placement_upkeep
                .with(parent, |u| u.has_workable_unsettled(ver, unsettled))
        };
        if has_workable {
            let (_, done) = self.settle_placement(&CurvePlacement, parent, Some(until), None)?;
            if !done {
                return Ok(true);
            }
            // RS-16: if remaining unsettled clusters are stuck, still continue to split others.
            let still_workable = {
                let locks = self.storage.table_locks().statement_scope();
                locks.lock_shared(MAIN_LEVEL, parent)?;
                let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
                    self.placement_upkeep.forget(parent);
                    return Ok(false);
                };
                let Some(cached) = table.curve_layout.as_ref() else {
                    return Ok(false);
                };
                let ver = cached.layout.state.version;
                let unsettled = &cached.layout.state.unsettled;
                self.placement_upkeep
                    .with(parent, |u| u.has_workable_unsettled(ver, unsettled))
            };
            if still_workable {
                return Ok(true);
            }
        }
        let next_split = self.curve_cluster_to_split(parent)?;
        match next_split {
            Some(cluster) => {
                if self.curve_split_slice(parent, cluster, None)? {
                    if Instant::now() < until {
                        let (_, done) = self.settle_placement(&CurvePlacement, parent, Some(until), None)?;
                        return Ok(!done);
                    }
                    return Ok(true);
                }
                Ok(false)
            }
            None => Ok(false),
        }
    }

    fn curve_cluster_to_split(&self, parent: &str) -> Result<Option<u32>> {
        let (_lock, table) = self.verify_table_step(parent, None)?;
        let Some(spec) = &table.curve_spec else {
            return Ok(None);
        };
        if table.partitions.len() >= MOST_CLUSTERS {
            return Ok(None);
        }
        let base_limit = spec.auto_split_rows.max(FEWEST_ROWS_TO_SPLIT);
        for cluster in table.cluster_ids() {
            let (at_most, limit) = self.placement_upkeep.with(parent, |upkeep| {
                (
                    upkeep.rows.get(&cluster).copied().unwrap_or(0),
                    base_limit.max(upkeep.inseparable.get(&cluster).copied().unwrap_or(0)),
                )
            });
            let Some(partition) = table.cluster_partition(cluster).filter(|_| at_most > limit) else {
                continue;
            };
            let rows = self.storage.count_table_rows(&partition.name)? as u64;
            self.placement_upkeep
                .with(parent, |upkeep| upkeep.rows.insert(cluster, rows));
            if rows > limit {
                return Ok(Some(cluster));
            }
        }
        Ok(None)
    }

    fn sample_curve_rows(
        &self,
        table: &PartitionedTable,
        partition: &Partition,
        rows: u64,
        wanted: u64,
    ) -> Result<Vec<Vec<KeyDatum>>> {
        let schema = self.storage.catalog().get_table_schema(&partition.name)?;
        let mut indices = Vec::with_capacity(table.key.columns.len());
        for col in &table.key.columns {
            let idx = schema
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(col))
                .ok_or_else(|| Error::internal(format!("column \"{col}\" does not exist")))?;
            indices.push(idx);
        }
        let mut out = Vec::new();
        let mut err_seen: Option<Error> = None;
        self.storage
            .visit_spread_rows(&partition.name, &schema, rows, wanted, &mut |row| {
                if err_seen.is_some() {
                    return;
                }
                let mut key = Vec::with_capacity(indices.len());
                for (&idx, dt) in indices.iter().zip(table.key_types.iter()) {
                    let val = row.values.get(idx).unwrap_or(&Value::Null);
                    match KeyDatum::from_value(val, dt) {
                        Ok(d) => key.push(d),
                        Err(e) => {
                            err_seen = Some(e);
                            return;
                        }
                    }
                }
                out.push(key);
            })?;
        if let Some(e) = err_seen {
            return Err(e);
        }
        Ok(out)
    }

    /// Incremental `R-6` / `R-8` / `RS-30` split of `cluster`: samples under short `SHARED`
    /// lock, caches the split plan across lock retries, creates `1..=3` empty clusters via
    /// `EmptyClusterCreation`, and publishes under `centroid_writes` + version check.
    #[allow(clippy::option_option)]
    fn curve_split_slice(
        &self,
        parent: &str,
        cluster: u32,
        expected_incarnation: Option<Option<u64>>,
    ) -> Result<bool> {
        let cached_plan = self.placement_upkeep.with(parent, |upkeep| {
            upkeep
                .training
                .take()
                .and_then(|b| b.downcast::<CurveSplitPlan>().ok())
                .map(|b| *b)
        });

        let plan = match cached_plan {
            Some(p) if p.cluster == cluster => p,
            _ => {
                let (_step_lock, table) = self.verify_table_step(parent, expected_incarnation)?;
                let (Some(spec), Some(cached)) = (&table.curve_spec, table.curve_layout.as_ref()) else {
                    return Ok(false);
                };
                let Some(partition) = table.cluster_partition(cluster) else {
                    return Ok(false);
                };
                let budget = MOST_CLUSTERS.saturating_sub(table.partitions.len());
                if budget == 0 {
                    return Ok(false);
                }
                let rows = self.storage.count_table_rows(&partition.name)? as u64;
                let auto_split = spec.auto_split_rows.max(FEWEST_ROWS_TO_SPLIT);
                let target_k = usize::try_from((2 * rows).div_ceil(auto_split))
                    .unwrap_or(64)
                    .clamp(2, 64);
                let k_slice = target_k.min(MAX_SLICE_NEW_CLUSTERS + 1).min(budget + 1);
                if k_slice < 2 {
                    return Ok(false);
                }
                let wanted = u64::try_from((256 * k_slice).clamp(4096, SPLIT_SAMPLE_CAP)).unwrap_or(4096);
                let sample = self.sample_curve_rows(&table, partition, rows, wanted)?;
                let dims = usize::from(cached.layout.dims);
                let mut groups: Vec<(usize, Vec<Vec<KeyDatum>>)> = vec![(0, sample)];
                let mut steps: Vec<(usize, u8, Cut, bool)> = Vec::with_capacity(k_slice - 1);
                let mut axis_cursor = 0usize;

                for step_idx in 0..(k_slice - 1) {
                    let Some((g_pos, _)) = groups
                        .iter()
                        .enumerate()
                        .filter(|(_, (_, g))| g.len() >= 2)
                        .max_by_key(|(_, (_, g))| g.len())
                    else {
                        break;
                    };
                    let (target_vid, group) = groups.swap_remove(g_pos);
                    let pref = u8::try_from((axis_cursor + step_idx) % dims).unwrap_or(0);
                    let Some((axis, cut, keep_left)) = choose_incremental_split(&group, dims, pref) else {
                        groups.push((target_vid, group));
                        break;
                    };
                    axis_cursor = usize::from(axis) + 1;
                    let mut left_rows = Vec::new();
                    let mut right_rows = Vec::new();
                    for row in group {
                        let go_right = row
                            .get(usize::from(axis))
                            .is_some_and(|v| cut.is_at_or_before(v));
                        if go_right {
                            right_rows.push(row);
                        } else {
                            left_rows.push(row);
                        }
                    }
                    let new_vid = steps.len() + 1;
                    steps.push((target_vid, axis, cut, keep_left));
                    if keep_left {
                        groups.push((target_vid, left_rows));
                        groups.push((new_vid, right_rows));
                    } else {
                        groups.push((target_vid, right_rows));
                        groups.push((new_vid, left_rows));
                    }
                }
                if steps.is_empty() {
                    self.placement_upkeep.with(parent, |upkeep| {
                        upkeep.inseparable.insert(cluster, rows.saturating_mul(2));
                    });
                    return Ok(false);
                }
                CurveSplitPlan {
                    cluster,
                    version: cached.layout.state.version,
                    steps,
                }
            }
        };

        // Hold split plan across potential lock retries.
        let keep_on_err = CurveSplitPlan {
            cluster: plan.cluster,
            version: plan.version,
            steps: plan.steps.clone(),
        };
        let res = self.curve_publish_split(parent, &plan, expected_incarnation);
        match res {
            Ok(applied) => {
                if applied {
                    self.placement_upkeep.with(parent, |upkeep| {
                        upkeep.rows.remove(&plan.cluster);
                    });
                }
                Ok(applied)
            }
            Err(e) => {
                if e.is_retryable() {
                    self.placement_upkeep.with(parent, |upkeep| {
                        upkeep.training = Some(Box::new(keep_on_err));
                    });
                }
                Err(e)
            }
        }
    }

    #[allow(clippy::option_option)]
    fn curve_publish_split(
        &self,
        parent: &str,
        plan: &CurveSplitPlan,
        expected_incarnation: Option<Option<u64>>,
    ) -> Result<bool> {
        let (_step_lock, _table) = self.verify_table_step(parent, expected_incarnation)?;
        let writes = self.storage.layout_epochs().centroid_writes(parent);
        let _one = writes
            .try_lock_for(self.storage.table_locks().timeout())
            .ok_or_else(|| Error::table_lock_timeout(parent, "its placement is being changed", Duration::ZERO))?;
        let applied = ddl_journal::run_atomic_ddl(&self.storage, || {
            let Some(mut stored) = catalog::curve_layout(&self.storage, parent)? else {
                return Ok(false);
            };
            if stored.state.version != plan.version {
                return Ok(false);
            }
            let mut virtual_to_cluster = Vec::with_capacity(1 + plan.steps.len());
            virtual_to_cluster.push(plan.cluster);
            let mut next_id = stored.state.next_cluster_id;
            for &(target_vid, axis, ref cut, keep_left) in &plan.steps {
                let target_cid = virtual_to_cluster.get(target_vid).copied().unwrap_or(plan.cluster);
                let new_cid = next_id;
                next_id = next_id.saturating_add(1);
                self.curve_create_empty_cluster(parent, new_cid, None)?;
                if !stored.split_cluster_by_value(target_cid, axis, cut.clone(), new_cid, keep_left) {
                    return Err(Error::concurrent_update(parent));
                }
                virtual_to_cluster.push(new_cid);
            }
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_curve_layout(parent, Some(&stored), &mut ddl)?;
            ddl.commit()?.wait_replicated();
            Ok(true)
        })?;
        if applied {
            catalog::forget(&self.storage);
        }
        Ok(applied)
    }

    /// `R-13`: before `ALTER TABLE t REDISTRIBUTE` moves unrouted rows from `t`'s own
    /// storage into partitions, pre-cut an initial [`CurveGrid`] from those rows.
    pub(crate) fn curve_redistribute_pre_cut(
        &self,
        name: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let Some(table) = catalog::partitioned_table(&self.storage, name)? else {
            return Ok(());
        };
        if table.curve_spec.is_none() {
            return Ok(());
        }
        if table.partitions.is_empty() {
            self.curve_create_cluster_zero(name, txn)?;
        }
        let Some(table) = catalog::partitioned_table(&self.storage, name)? else {
            return Ok(());
        };
        let (Some(spec), Some(cached)) = (&table.curve_spec, table.curve_layout.as_ref()) else {
            return Ok(());
        };
        if table.partitions.len() > 1 || self.storage.is_branch_active() {
            return Ok(());
        }
        let rows = self.storage.count_table_rows(name)? as u64;
        if rows <= spec.auto_split_rows / 2 {
            return Ok(());
        }
        let k = usize::try_from((2 * rows).div_ceil(spec.auto_split_rows.max(FEWEST_ROWS_TO_SPLIT)))
            .unwrap_or(64)
            .clamp(2, 64)
            .min(MOST_CLUSTERS);
        let schema = self.storage.catalog().get_table_schema(name)?;
        let mut indices = Vec::with_capacity(table.key.columns.len());
        for col in &table.key.columns {
            let idx = schema
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(col))
                .ok_or_else(|| Error::internal(format!("column \"{col}\" does not exist")))?;
            indices.push(idx);
        }
        let mut samples: Vec<(u32, Vec<KeyDatum>)> = Vec::new();
        let mut err_seen: Option<Error> = None;
        self.storage.visit_spread_rows(
            name,
            &schema,
            rows,
            u64::try_from(SPLIT_SAMPLE_CAP).unwrap_or(16_384),
            &mut |row| {
                if err_seen.is_some() {
                    return;
                }
                let mut key = Vec::with_capacity(indices.len());
                for (&idx, dt) in indices.iter().zip(table.key_types.iter()) {
                    let val = row.values.get(idx).unwrap_or(&Value::Null);
                    match KeyDatum::from_value(val, dt) {
                        Ok(d) => key.push(d),
                        Err(e) => {
                            err_seen = Some(e);
                            return;
                        }
                    }
                }
                samples.push((0u32, key));
            },
        )?;
        if let Some(e) = err_seen {
            return Err(e);
        }
        let Some((grid, cids, next_id)) = build_grid_from_sample(
            cached.layout.kind,
            usize::from(cached.layout.dims),
            0,
            &samples,
            k,
            cached.layout.state.next_cluster_id.max(1),
            false,
        ) else {
            return Ok(());
        };
        let writes = self.storage.layout_epochs().centroid_writes(name);
        let _one = writes
            .try_lock_for(self.storage.table_locks().timeout())
            .ok_or_else(|| Error::table_lock_timeout(name, "its placement is being changed", Duration::ZERO))?;
        ddl_journal::run_atomic_ddl(&self.storage, || {
            let Some(mut stored) = catalog::curve_layout(&self.storage, name)? else {
                return Ok(());
            };
            for &cid in cids.iter().skip(1) {
                self.curve_create_empty_cluster(name, cid, txn)?;
            }
            stored.set_root_grid(grid, &cids, next_id);
            stored.state.version = stored.state.version.saturating_add(1);
            stored.state.trained_on = rows;
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_curve_layout(name, Some(&stored), &mut ddl)?;
            ddl.commit().map(|_| ())
        })?;
        catalog::forget(&self.storage);
        Ok(())
    }

    fn curve_tables_under(&self, table: &str, depth: usize, out: &mut Vec<String>) -> Result<()> {
        if depth >= 64 {
            return Ok(());
        }
        let Some(found) = catalog::partitioned_table(&self.storage, table)? else {
            return Ok(());
        };
        if matches!(
            found.key.strategy,
            PartitionStrategy::Hilbert | PartitionStrategy::Zorder
        ) {
            out.push(table.to_string());
            return Ok(());
        }
        for partition in &found.partitions {
            self.curve_tables_under(&partition.name, depth + 1, out)?;
        }
        Ok(())
    }

    /// `ALTER TABLE <name> REBALANCE PARTITIONS` for `PARTITION BY HILBERT` / `ZORDER`.
    pub(crate) fn curve_rebalance_command(&self, name: &str) -> Result<u64> {
        if self.storage.is_branch_active() {
            return Err(partition::unsupported(
                "REBALANCE PARTITIONS cannot run on a branch",
            ));
        }
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(name)?;
        }
        let mut tables = Vec::new();
        self.curve_tables_under(name, 0, &mut tables)?;
        if tables.is_empty() {
            return Err(partition::wrong_object(format!(
                "\"{}\" is not partitioned by HILBERT or ZORDER",
                display_name(name)
            )));
        }
        for parent in &tables {
            if let Some(tbl) = catalog::partitioned_table(&self.storage, parent)? {
                if tbl.unrouted_rows {
                    return Err(partition::object_not_in_prerequisite_state(format!(
                        "table \"{}\" still has unrouted rows; run ALTER TABLE {} REDISTRIBUTE first",
                        display_name(parent),
                        display_name(parent),
                    )));
                }
            }
        }
        if !self.storage.list_branches()?.is_empty() {
            self.partition_notice(
                "NOTICE",
                format!(
                    "open branches exist on \"{}\"; rows moved by REBALANCE PARTITIONS may prevent MERGE BRANCH \
                     without a shared unique key",
                    display_name(name)
                ),
            );
        }
        let mut moved = 0_u64;
        for parent in tables {
            let res = self.command_on(&CurvePlacement, &parent, |db, incarnation| {
                db.curve_rebalance_inner(&parent, incarnation)
            });
            match res {
                Ok(n) => moved = moved.saturating_add(n),
                Err(e) => {
                    if is_transient_or_abort(&e) && !e.is_retryable() {
                        self.placement_upkeep.mark_cancelled(&parent);
                    }
                    return Err(e);
                }
            }
        }
        Ok(moved)
    }

    fn curve_rebalance_inner(&self, parent: &str, incarnation: Option<u64>) -> Result<()> {
        let patience = Patience::new(self);
        let (base_version, kind, dims, auto_split_rows, existing_ids, part_list) = {
            let (_lock, tbl) = self.verify_table_step(parent, Some(incarnation))?;
            let (Some(spec), Some(cached)) = (&tbl.curve_spec, tbl.curve_layout.as_ref()) else {
                return Err(partition::wrong_object(format!(
                    "\"{}\" is not partitioned by HILBERT or ZORDER",
                    display_name(parent)
                )));
            };
            let parts: Vec<(u32, String)> = tbl
                .partitions
                .iter()
                .filter_map(|p| match p.bound {
                    PartitionBound::VectorCluster { cluster_id } => Some((cluster_id, p.name.clone())),
                    _ => None,
                })
                .collect();
            (
                cached.layout.state.version,
                cached.layout.kind,
                usize::from(cached.layout.dims),
                spec.auto_split_rows.max(FEWEST_ROWS_TO_SPLIT),
                tbl.cluster_ids(),
                parts,
            )
        };

        let mut counts = Vec::with_capacity(part_list.len());
        let mut total_rows = 0_u64;
        for (cid, pname) in &part_list {
            patience.check()?;
            let (_lock, tbl) = self.verify_table_step(parent, Some(incarnation))?;
            if tbl.curve_layout.as_ref().map(|c| c.layout.state.version) != Some(base_version) {
                return Err(Error::concurrent_update(parent));
            }
            let c = self.storage.count_table_rows(pname)? as u64;
            total_rows = total_rows.saturating_add(c);
            counts.push((*cid, pname.clone(), c));
        }

        let target_k = usize::try_from((2 * total_rows).div_ceil(auto_split_rows))
            .unwrap_or(MOST_CLUSTERS)
            .clamp(1, MOST_CLUSTERS)
            .max(existing_ids.len())
            .min(MOST_CLUSTERS);
        if target_k < 2 || total_rows < 2 {
            return Ok(());
        }

        let mut samples: Vec<(u32, Vec<KeyDatum>)> = Vec::new();
        for (cid, pname, cnt) in &counts {
            if *cnt == 0 {
                continue;
            }
            patience.check()?;
            let (_lock, tbl) = self.verify_table_step(parent, Some(incarnation))?;
            if tbl.curve_layout.as_ref().map(|c| c.layout.state.version) != Some(base_version) {
                return Err(Error::concurrent_update(parent));
            }
            let Some(part) = tbl.cluster_partition(*cid) else {
                continue;
            };
            let share = (REBALANCE_SAMPLE_CAP.saturating_mul(*cnt) / total_rows.max(1)).max(1);
            let rows_s = self.sample_curve_rows(&tbl, part, *cnt, share)?;
            for r in rows_s {
                samples.push((*cid, r));
            }
            let _ = pname;
        }

        let next_start = existing_ids.iter().max().map_or(0, |id| id.saturating_add(1));
        let Some((grid, new_cids, next_id)) =
            build_grid_from_sample(kind, dims, 0, &samples, target_k, next_start, true)
        else {
            return Ok(());
        };
        drop(samples);

        patience.check()?;
        let existing_set: HashSet<u32> = existing_ids.iter().copied().collect();
        let (_lock, _tbl) = self.verify_table_step(parent, Some(incarnation))?;
        let writes = self.storage.layout_epochs().centroid_writes(parent);
        let _one = writes
            .try_lock_for(self.storage.table_locks().timeout())
            .ok_or_else(|| Error::table_lock_timeout(parent, "its placement is being changed", Duration::ZERO))?;
        ddl_journal::run_atomic_ddl(&self.storage, || {
            let Some(mut stored) = catalog::curve_layout(&self.storage, parent)? else {
                return Err(Error::concurrent_update(parent));
            };
            if stored.state.version != base_version {
                return Err(Error::concurrent_update(parent));
            }
            for &cid in &new_cids {
                if !existing_set.contains(&cid) {
                    self.curve_create_empty_cluster(parent, cid, None)?;
                }
            }
            stored.set_root_grid(grid, &new_cids, next_id);
            stored.state.rows_arrived(&existing_ids);
            stored.state.trained_on = total_rows;
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_curve_layout(parent, Some(&stored), &mut ddl)?;
            ddl.commit().map(|_| ())
        })?;
        catalog::forget(&self.storage);
        Ok(())
    }
}
