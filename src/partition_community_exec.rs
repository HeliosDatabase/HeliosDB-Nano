//! Execution, routing, validation, privileges, and `REBALANCE PARTITIONS`
//! orchestration for `PARTITION BY COMMUNITY`.
//!
//! Row sweeping, fencing, per-step locking, and background slice upkeep
//! delegate to the shared [`crate::partition_settle`] engine.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::graph::community::{
    cluster_graph, CommunityAlgorithm, EntityMetadata, GraphBuilder, RawEdge,
};
use crate::partition_exec::{display_name, internal_name};
use crate::partition_settle::{is_transient_or_abort, Patience, PlacementBackend, PlacementSnapshot};
use crate::privileges::access;
use crate::privileges::gate::{Gate, RequiredColumns};
use crate::sql::logical_plan::LogicalExpr;
use crate::sql::partition::{
    self, partition_hash, CommunityPartitionSpec, KeyDatum, ParsedCommunitySpec, PartitionBound,
};
use crate::storage::partition_catalog::{self as catalog, Partition, PartitionKeyRecord, PartitionedTable};
use crate::storage::partition_community::{self, CommunityHead, CommunityRun};
use crate::storage::table_locks::MAIN_LEVEL;
use crate::storage::{self, ddl_journal, layout_epochs};
use crate::{sql, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

const EDGE_COLUMN_PAIR_CANDIDATES: [(&str, &str); 5] = [
    ("from_node", "to_node"),
    ("from_id", "to_id"),
    ("src", "dst"),
    ("source", "target"),
    ("source_id", "target_id"),
];

const CANCEL_CHECK_INTERVAL_ROWS: usize = 1024;

/// Strategy backend plugging `PARTITION BY COMMUNITY` into [`EmbeddedDatabase::settle_placement`].
pub struct CommunityPlacement;

/// Snapshot of a community-partitioned table under one [`CommunityHead`] version.
pub struct CommunitySnapshot<'a> {
    engine: Arc<storage::StorageEngine>,
    table: &'a PartitionedTable,
    head: &'a CommunityHead,
    col_idx: usize,
    col_type: DataType,
    partitions: u32,
}

impl PlacementSnapshot for CommunitySnapshot<'_> {
    fn table(&self) -> &PartitionedTable {
        self.table
    }

    fn version(&self) -> u64 {
        self.head.version
    }

    fn unsettled(&self) -> &[u32] {
        &self.head.unsettled
    }

    fn partition(&self, id: u32) -> Option<&Partition> {
        self.table
            .partitions
            .iter()
            .find(|p| matches!(p.bound, PartitionBound::Community { id: pid } if pid == id))
    }

    fn home(&self, row: &Tuple) -> Result<Option<&Partition>> {
        let val = row.values.get(self.col_idx).unwrap_or(&Value::Null);
        let datum = KeyDatum::from_value(val, &self.col_type)?;
        let pid = partition_community::home_of_datum(&self.engine, self.head, &datum, self.partitions)?;
        Ok(self.partition(pid))
    }

    fn partition_id(&self, partition: &Partition) -> Option<u32> {
        match partition.bound {
            PartitionBound::Community { id } => Some(id),
            _ => None,
        }
    }
}

impl PlacementBackend for CommunityPlacement {
    type Snapshot<'a> = CommunitySnapshot<'a>;

    fn kind_label(&self) -> &'static str {
        "COMMUNITY"
    }

    fn load<'a>(&self, db: &EmbeddedDatabase, table: &'a PartitionedTable) -> Result<Option<Self::Snapshot<'a>>> {
        let (Some(spec), Some(head)) = (&table.community_spec, table.community.as_deref()) else {
            return Ok(None);
        };
        let (col_idx, col_type) = match (
            table.key_indices.first().copied().flatten(),
            table.key_types.first(),
        ) {
            (Some(idx), Some(ty)) => (idx, ty.clone()),
            _ => {
                let schema = db.storage.catalog().get_table_schema(&table.name)?;
                let (idx, col) = schema
                    .columns
                    .iter()
                    .enumerate()
                    .find(|(_, c)| c.name.eq_ignore_ascii_case(&spec.column))
                    .ok_or_else(|| Error::internal(format!("column \"{}\" does not exist", spec.column)))?;
                (idx, col.data_type.clone())
            }
        };
        Ok(Some(CommunitySnapshot {
            engine: Arc::clone(&db.storage),
            table,
            head,
            col_idx,
            col_type,
            partitions: spec.partitions.max(1),
        }))
    }

    fn table_version(&self, table: &PartitionedTable) -> Option<u64> {
        table.community.as_ref().map(|h| h.version)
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
            let mut head = catalog::community_head_uncached(&db.storage, parent)?;
            if head.version != version {
                return Ok(false);
            }
            head.mark_clean(clean, settled_at);
            catalog::stage_community_head(parent, &head, ddl)?;
            Ok(true)
        })
    }

    fn mark_restored_unsettled(&self, db: &EmbeddedDatabase, parent: &str, ids: &[u32]) -> Result<bool> {
        db.publish_placement(parent, |ddl| {
            let mut head = catalog::community_head_uncached(&db.storage, parent)?;
            head.prev_map = None;
            head.prev_partitions = 0;
            head.unsettled.clear();
            head.strays.clear();
            head.mark_strays(ids);
            catalog::stage_community_head(parent, &head, ddl)?;
            Ok(true)
        })
    }

    fn partition_ids(&self, table: &PartitionedTable) -> Vec<u32> {
        let mut ids: Vec<u32> = table
            .partitions
            .iter()
            .filter_map(|p| match p.bound {
                PartitionBound::Community { id } => Some(id),
                _ => None,
            })
            .collect();
        ids.sort_unstable();
        ids
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommunityTypeFamily {
    Int,
    Text,
    Uuid,
}

fn community_type_family(ty: &DataType) -> Option<CommunityTypeFamily> {
    match ty {
        DataType::Int2 | DataType::Int4 | DataType::Int8 => Some(CommunityTypeFamily::Int),
        DataType::Text | DataType::Varchar(_) => Some(CommunityTypeFamily::Text),
        DataType::Uuid => Some(CommunityTypeFamily::Uuid),
        _ => None,
    }
}

fn is_numeric_weight_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Float4 | DataType::Float8 | DataType::Numeric
    )
}

fn value_to_f64(val: &Value) -> Option<f64> {
    match val {
        Value::Null => None,
        Value::Int2(v) => Some(f64::from(*v)),
        Value::Int4(v) => Some(f64::from(*v)),
        Value::Int8(v) => Some(*v as f64),
        Value::Float4(v) => Some(f64::from(*v)),
        Value::Float8(v) => Some(*v),
        Value::Numeric(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn now_unix_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

impl EmbeddedDatabase {
    /// Validate `ParsedCommunitySpec` against `target_schema` and the resolved `edges` table,
    /// enforcing entity/edge type families, 5-pair auto-detection, privileges, and RLS (`design-S.md` §§2, 11).
    pub(crate) fn resolve_community_spec(
        &self,
        target_name: &str,
        target_schema: &Schema,
        parsed: &ParsedCommunitySpec,
    ) -> Result<(String, DataType, CommunityPartitionSpec)> {
        let entity_col = target_schema
            .columns
            .iter()
            .find(|c| c.name == parsed.column)
            .or_else(|| {
                target_schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&parsed.column))
            })
            .ok_or_else(|| {
                Error::sql_state(
                    "42703",
                    format!(
                        "column \"{}\" of relation \"{}\" does not exist",
                        parsed.column,
                        display_name(target_name)
                    ),
                )
            })?;
        let Some(entity_family) = community_type_family(&entity_col.data_type) else {
            return Err(partition::unsupported(format!(
                "PARTITION BY COMMUNITY on column \"{}\" of type {} (supported: INT2, INT4, INT8, TEXT, VARCHAR, UUID)",
                entity_col.name, entity_col.data_type
            )));
        };

        let edges_name = self.partition_planner_name(&parsed.edges);
        let self_edges = edges_name == target_name;
        let meta = self.storage.catalog();

        let edges_schema = if self_edges {
            Cow::Borrowed(target_schema)
        } else {
            if sql::temp_tables::is_temp_key(&edges_name) {
                return Err(partition::unsupported(format!(
                    "PARTITION BY COMMUNITY using temporary table \"{}\"",
                    display_name(&edges_name)
                )));
            }
            if !meta.table_exists(&edges_name)? {
                let is_non_table = self.storage.view_catalog().view_exists(&edges_name)?
                    || self.storage.mv_catalog().view_exists(&edges_name)?
                    || meta.sequence_exists(&edges_name)?;
                if is_non_table {
                    return Err(partition::wrong_object(format!(
                        "edges relation \"{}\" is not a regular table",
                        display_name(&edges_name)
                    )));
                }
                return Err(Error::sql_state(
                    "42P01",
                    format!("relation \"{}\" does not exist", display_name(&edges_name)),
                ));
            }
            Cow::Owned(meta.get_table_schema(&edges_name)?)
        };

        let find_col = |col_name: &str| {
            edges_schema
                .columns
                .iter()
                .find(|c| c.name == col_name)
                .or_else(|| {
                    edges_schema
                        .columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(col_name))
                })
        };

        let (from_col, to_col, weight_col) = match &parsed.explicit_cols {
            Some((from_name, to_name, weight_name)) => {
                let from_c = find_col(from_name).ok_or_else(|| {
                    Error::sql_state(
                        "42703",
                        format!(
                            "column \"{from_name}\" of relation \"{}\" does not exist",
                            display_name(&edges_name)
                        ),
                    )
                })?;
                let to_c = find_col(to_name).ok_or_else(|| {
                    Error::sql_state(
                        "42703",
                        format!(
                            "column \"{to_name}\" of relation \"{}\" does not exist",
                            display_name(&edges_name)
                        ),
                    )
                })?;
                let w_c = match weight_name {
                    Some(wn) => {
                        let wc = find_col(wn).ok_or_else(|| {
                            Error::sql_state(
                                "42703",
                                format!(
                                    "column \"{wn}\" of relation \"{}\" does not exist",
                                    display_name(&edges_name)
                                ),
                            )
                        })?;
                        if !is_numeric_weight_type(&wc.data_type) {
                            return Err(Error::sql_state(
                                "42804",
                                format!(
                                    "edge weight column \"{}\" of \"{}\" must be numeric, got {}",
                                    wc.name,
                                    display_name(&edges_name),
                                    wc.data_type
                                ),
                            ));
                        }
                        Some(wc.name.clone())
                    }
                    None => None,
                };
                (from_c, to_c, w_c)
            }
            None => {
                let mut found: Option<(&crate::Column, &crate::Column)> = None;
                let mut count = 0_usize;
                for &(fc, tc) in &EDGE_COLUMN_PAIR_CANDIDATES {
                    if let (Some(f), Some(t)) = (find_col(fc), find_col(tc)) {
                        found = Some((f, t));
                        count += 1;
                    }
                }
                let Some((from_c, to_c)) = found.filter(|_| count == 1) else {
                    return Err(Error::sql_state(
                        "42703",
                        format!(
                            "cannot determine edge columns of \"{}\": tried (from_node, to_node), \
                             (from_id, to_id), (src, dst), (source, target), (source_id, target_id)",
                            display_name(&edges_name)
                        ),
                    ));
                };
                let w_c = find_col("weight")
                    .filter(|wc| is_numeric_weight_type(&wc.data_type))
                    .map(|wc| wc.name.clone());
                (from_c, to_c, w_c)
            }
        };

        if community_type_family(&from_col.data_type) != Some(entity_family)
            || community_type_family(&to_col.data_type) != Some(entity_family)
        {
            return Err(Error::sql_state(
                "42804",
                format!(
                    "edge columns \"{}\" ({}) and \"{}\" ({}) of \"{}\" must match entity column \"{}\" ({})",
                    from_col.name,
                    from_col.data_type,
                    to_col.name,
                    to_col.data_type,
                    display_name(&edges_name),
                    entity_col.name,
                    entity_col.data_type
                ),
            ));
        }

        if !self_edges {
            if let Some(gate) = Gate::current(&self.storage)? {
                let mut req_cols = vec![from_col.name.clone(), to_col.name.clone()];
                if let Some(w) = &weight_col {
                    req_cols.push(w.clone());
                }
                gate.require_relation(&edges_name, "SELECT", &RequiredColumns::named(req_cols))?;
                gate.require_relation(&edges_name, "REFERENCES", &RequiredColumns::TableWide)?;
            }
            let rls_switched_on = crate::rls::catalog::table_switches(&self.storage)?
                .get(&edges_name)
                .is_some_and(|s| s.enabled);
            if rls_switched_on || Self::storage_rls_select_predicate(&self.storage, &edges_name, None)?.is_some() {
                return Err(partition::unsupported(format!(
                    "row-level security on edges table \"{}\", which \"{}\" uses for PARTITION BY COMMUNITY",
                    display_name(&edges_name),
                    display_name(target_name)
                )));
            }
        }

        Ok((
            entity_col.name.clone(),
            entity_col.data_type.clone(),
            CommunityPartitionSpec {
                column: entity_col.name.clone(),
                partitions: parsed.partitions,
                edges: edges_name,
                from: from_col.name.clone(),
                to: to_col.name.clone(),
                weight: weight_col,
            },
        ))
    }

    /// Create empty partitions `0..spec.partitions` and initialize `meta:partcomm:<parent>`.
    pub(crate) fn community_create_partitions(
        &self,
        parent: &str,
        spec: &CommunityPartitionSpec,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        ddl_journal::run_atomic_ddl(&self.storage, || {
            self.community_create_partition_range(parent, 0, spec.partitions, txn)?;
            self.publish_placement(parent, |ddl| {
                let head = CommunityHead {
                    version: 1,
                    map: 0,
                    prev_map: None,
                    prev_partitions: 0,
                    unsettled: Vec::new(),
                    strays: Vec::new(),
                    settled_at: 0,
                    entities: vec![0_u64; spec.partitions as usize],
                    last: None,
                };
                catalog::stage_community_head(parent, &head, ddl)?;
                Ok(true)
            })
            .map(|_| ())
        })?;
        catalog::forget(&self.storage);
        self.placement_upkeep.forget(parent);
        Ok(())
    }

    fn community_create_partition_range(
        &self,
        parent: &str,
        start: u32,
        end: u32,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let meta = self.storage.catalog();
        for id in start..end {
            let base = format!("{parent}_community_{id}");
            let mut name = base.clone();
            let mut attempt = 0_u32;
            while meta.table_exists(&name)? {
                attempt = attempt.saturating_add(1);
                name = format!("{base}_{attempt}");
            }
            self.partition_create_child(parent, &name, &PartitionBound::Community { id }, txn)?;
        }
        Ok(())
    }

    /// Route rows of an INSERT/UPDATE to `PARTITION BY COMMUNITY` partitions, locking
    /// the target partitions shared and reloading on head version mismatch.
    pub(crate) fn community_route(
        &self,
        table: &mut Cow<'_, PartitionedTable>,
        schema: &Schema,
        columns: &mut Vec<String>,
        rows: &mut [Vec<LogicalExpr>],
        evaluator: &sql::Evaluator,
        txn: Option<&storage::Transaction>,
    ) -> Result<Vec<usize>> {
        let spec = table
            .community_spec
            .clone()
            .ok_or_else(|| Error::internal("COMMUNITY-partitioned table is missing community_spec"))?;
        let values = Self::partition_routing_values(schema, &spec.column, columns, rows, evaluator)?;
        let col_type = table
            .key_types
            .first()
            .cloned()
            .or_else(|| {
                schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&spec.column))
                    .map(|c| c.data_type.clone())
            })
            .ok_or_else(|| Error::internal(format!("column \"{}\" does not exist", spec.column)))?;
        let mut hashes = Vec::with_capacity(values.len());
        for val in &values {
            let datum = KeyDatum::from_value(val, &col_type)?;
            hashes.push(partition_hash(std::slice::from_ref(&datum)));
        }
        let reload = |table: &mut Cow<'_, PartitionedTable>| -> Result<()> {
            let now = catalog::partitioned_table(&self.storage, &table.name)?
                .ok_or_else(|| Error::internal("a community-partitioned table disappeared under an INSERT"))?;
            let same = match (&now.community, &table.community) {
                (Some(a), Some(b)) => std::sync::Arc::ptr_eq(a, b) && now.partitions.len() == table.partitions.len(),
                _ => false,
            };
            if !same {
                *table = Cow::Owned((*now).clone());
            }
            Ok(())
        };
        if table.partitions.is_empty() {
            self.community_create_partitions(&table.name, &spec, txn)?;
            reload(table)?;
        }
        self.route_and_lock(
            table,
            |table, positions| {
                let n = table
                    .community_spec
                    .as_ref()
                    .map_or(table.partitions.len() as u32, |s| s.partitions.max(1));
                let default_head = CommunityHead::default();
                let head = table.community.as_deref().unwrap_or(&default_head);
                let mut by_id: HashMap<u32, usize> = HashMap::with_capacity(table.partitions.len());
                for p in &table.partitions {
                    if let PartitionBound::Community { id } = p.bound {
                        if let Some(&pos) = positions.get(p.name.as_str()) {
                            by_id.insert(id, pos);
                        }
                    }
                }
                let mut cache: HashMap<u64, usize> = HashMap::new();
                let mut targets = Vec::with_capacity(hashes.len());
                for &h in &hashes {
                    let pos = match cache.get(&h).copied() {
                        Some(p) => p,
                        None => {
                            let pid = head.home(&self.storage, h, n)?;
                            let pos = *by_id.get(&pid).ok_or_else(|| {
                                partition::wrong_object(format!(
                                    "\"{}\" has no community partition {pid}",
                                    table.name
                                ))
                            })?;
                            cache.insert(h, pos);
                            pos
                        }
                    };
                    targets.push(pos);
                }
                Ok(targets)
            },
            |table| table.community.as_ref().map(|h| h.version),
            reload,
        )
    }

    /// Notify upkeep after rows land in a `PARTITION BY COMMUNITY` table (`S-10`, `RS-16`).
    pub(crate) fn community_rows_added(&self, table: &PartitionedTable) {
        if self.storage.is_branch_active() {
            return;
        }
        let Some(head) = &table.community else {
            return;
        };
        if head.unsettled.is_empty()
            || self.placement_upkeep.is_command_active(&table.name)
            || self.placement_upkeep.is_cancelled(&table.name)
        {
            return;
        }
        self.placement_upkeep.with(&table.name, |upkeep| {
            if upkeep.has_workable_unsettled(head.version, &head.unsettled) {
                upkeep.due = true;
            }
        });
    }

    /// Background-slice step invoked by `PlacementUpkeep` before an `INSERT` (`S-10` guarded).
    pub(crate) fn community_upkeep_step(&self, parent: &str, until: Instant) -> Result<bool> {
        if self.placement_upkeep.is_command_active(parent) || self.placement_upkeep.is_cancelled(parent) {
            return Ok(false);
        }
        let (_, done) = self.settle_placement(&CommunityPlacement, parent, Some(until), None)?;
        Ok(!done)
    }

    /// `ALTER TABLE <name> REBALANCE PARTITIONS [PARTITIONS <m>] USING LEIDEN | LABEL_PROPAGATION`.
    pub(crate) fn community_rebalance(
        &self,
        name: &str,
        new_partitions: Option<u32>,
        algo: CommunityAlgorithm,
    ) -> Result<u64> {
        let _own = self.storage.table_locks().separate_owner();
        if self.storage.is_branch_active() {
            return Err(partition::unsupported(
                "REBALANCE PARTITIONS cannot run on a branch",
            ));
        }
        let initial_table = catalog::partitioned_table(&self.storage, name)?
            .filter(|t| t.community_spec.is_some())
            .ok_or_else(|| {
                partition::wrong_object(format!(
                    "\"{}\" is not partitioned by COMMUNITY",
                    display_name(name)
                ))
            })?;
        let spec = initial_table
            .community_spec
            .clone()
            .ok_or_else(|| Error::internal("missing community_spec"))?;
        let entity_col_type = initial_table
            .key_types
            .first()
            .cloned()
            .ok_or_else(|| Error::internal("missing community key type"))?;

        if let Some(m) = new_partitions {
            if !(2..=1024).contains(&m) {
                return Err(Error::sql_state("22023", "PARTITIONS must be between 2 and 1024"));
            }
        }
        let target_n = new_partitions.unwrap_or(spec.partitions);

        if let Some(gate) = Gate::current(&self.storage)? {
            gate.require_relation_owner(name)?;
            if spec.edges != name {
                let mut req_cols = vec![spec.from.clone(), spec.to.clone()];
                if let Some(w) = &spec.weight {
                    req_cols.push(w.clone());
                }
                gate.require_relation(&spec.edges, "SELECT", &RequiredColumns::named(req_cols))?;
            }
        }
        let rls_switched_on = crate::rls::catalog::table_switches(&self.storage)?
            .get(&spec.edges)
            .is_some_and(|s| s.enabled);
        if rls_switched_on || Self::storage_rls_select_predicate(&self.storage, &spec.edges, None)?.is_some() {
            return Err(partition::unsupported(format!(
                "row-level security on edges table \"{}\", which \"{}\" uses for PARTITION BY COMMUNITY",
                display_name(&spec.edges),
                display_name(name)
            )));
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

        let _active_cmd = self.placement_upkeep.begin_command(name)?;
        let _reg_guard = self.storage.community_rebalance().begin_rebalance(name, algo.as_str())?;
        let incarnation = self.storage.catalog().main_table_incarnation(name)?;
        let _ = partition_community::community_drop_orphans(&self.storage)?;
        let unrouted_moved = if initial_table.unrouted_rows {
            self.partition_redistribute_unrouted(name, None)?
        } else {
            0
        };

        let outcome = layout_epochs::outside_statement(|| {
            self.community_rebalance_phases(
                name,
                &spec,
                &entity_col_type,
                target_n,
                algo,
                incarnation,
                unrouted_moved,
            )
        });
        if let Err(ref e) = outcome {
            if is_transient_or_abort(e) && !e.is_retryable() {
                self.placement_upkeep.mark_cancelled(name);
            }
        }
        outcome
    }

    fn community_rebalance_phases(
        &self,
        name: &str,
        spec: &CommunityPartitionSpec,
        entity_col_type: &DataType,
        target_n: u32,
        algo: CommunityAlgorithm,
        incarnation: Option<u64>,
        unrouted_moved: u64,
    ) -> Result<u64> {
        let patience = Patience::new(self);
        let (settled_pre, _) = self.settle_placement(&CommunityPlacement, name, None, Some(incarnation))?;
        let pre_moved = unrouted_moved.saturating_add(settled_pre);
        let (base_version, old_map, old_n) = {
            let (_lock, tbl) = self.verify_table_step(name, Some(incarnation))?;
            let head = tbl
                .community
                .as_deref()
                .ok_or_else(|| Error::internal("missing community head"))?;
            let old_n = tbl
                .community_spec
                .as_ref()
                .map_or(tbl.partitions.len() as u32, |s| s.partitions.max(1));
            (head.version, head.map, old_n)
        };

        // Phase 1: reading edges into GraphBuilder (locks released at end of Phase 1).
        self.storage.community_rebalance().update(name, |info| {
            info.phase = "reading";
            info.rows_moved = pre_moved;
        });
        let mem_mb = sql::params::rebalance_memory_mb();
        let mut builder = GraphBuilder::new(mem_mb);
        {
            let mut lock_tables: BTreeSet<String> = BTreeSet::new();
            lock_tables.insert(name.to_string());
            let mut edge_holders = Vec::new();
            if let Some(edges_pt) = catalog::partitioned_table(&self.storage, &spec.edges)? {
                if edges_pt.unrouted_rows {
                    edge_holders.push(spec.edges.clone());
                }
                edge_holders.extend(catalog::leaves(&self.storage, &spec.edges)?);
            } else {
                edge_holders.push(spec.edges.clone());
            }
            for holder in &edge_holders {
                lock_tables.insert(holder.clone());
            }
            let _phase1_locks = self.storage.table_locks().separate_owner();
            let locks = self.storage.table_locks().statement_scope();
            for tbl in &lock_tables {
                locks.lock_shared(MAIN_LEVEL, tbl)?;
            }
            let Some(cur_tbl) = catalog::partitioned_table(&self.storage, name)? else {
                return Err(partition::wrong_object(format!(
                    "table \"{}\" does not exist",
                    display_name(name)
                )));
            };
            if self.storage.catalog().main_table_incarnation(name)? != incarnation {
                return Err(partition::wrong_object(format!(
                    "table \"{}\" was dropped or replaced",
                    display_name(name)
                )));
            }
            if cur_tbl.community.as_ref().map(|h| h.version) != Some(base_version) {
                return Err(Error::concurrent_update(name));
            }

            let mut scanned_edges = 0_usize;
            for holder in &edge_holders {
                if !self.storage.catalog().table_exists(holder)? {
                    continue;
                }
                let es = self.storage.catalog().get_table_schema(holder)?;
                let from_idx = es
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(&spec.from))
                    .ok_or_else(|| {
                        Error::sql_state("42703", format!("column \"{}\" does not exist", spec.from))
                    })?;
                let to_idx = es
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(&spec.to))
                    .ok_or_else(|| {
                        Error::sql_state("42703", format!("column \"{}\" does not exist", spec.to))
                    })?;
                let weight_idx = spec
                    .weight
                    .as_deref()
                    .and_then(|wn| es.columns.iter().position(|c| c.name.eq_ignore_ascii_case(wn)));

                let mut cols = vec![from_idx, to_idx];
                if let Some(wi) = weight_idx {
                    cols.push(wi);
                }
                self.storage.visit_rows_columns(
                    holder,
                    &es,
                    &cols,
                    None,
                    false,
                    &mut |_, vals| {
                        scanned_edges = scanned_edges.wrapping_add(1);
                        if (scanned_edges & (CANCEL_CHECK_INTERVAL_ROWS - 1)) == 0 {
                            patience.check()?;
                            let read_so_far = builder.edges_read();
                            self.storage
                                .community_rebalance()
                                .update(name, |info| info.edges_read = read_so_far);
                        }
                        let v_from = vals.first().unwrap_or(&Value::Null);
                        let v_to = vals.get(1).unwrap_or(&Value::Null);
                        if matches!(v_from, Value::Null) || matches!(v_to, Value::Null) {
                            return Ok(true);
                        }
                        let d_from = KeyDatum::from_value(v_from, entity_col_type)?;
                        let d_to = KeyDatum::from_value(v_to, entity_col_type)?;
                        let from_hash = partition_hash(std::slice::from_ref(&d_from));
                        let to_hash = partition_hash(std::slice::from_ref(&d_to));
                        let weight = if weight_idx.is_some() {
                            vals.get(2).and_then(value_to_f64)
                        } else {
                            None
                        };
                        builder.push_edge(RawEdge {
                            from_hash,
                            to_hash,
                            weight,
                        })?;
                        Ok(true)
                    },
                )?;
            }
        }
        let edges_read = builder.edges_read();
        self.storage
            .community_rebalance()
            .update(name, |info| info.edges_read = edges_read);

        let csr = builder.build_csr(&mut || patience.check())?;
        if csr.is_empty() {
            return Err(Error::sql_state(
                "55000",
                format!(
                    "cannot rebalance \"{}\": edges table \"{}\" has no usable edges",
                    display_name(name),
                    display_name(&spec.edges)
                ),
            ));
        }

        // Phase 2: counting entity rows per partition (per-partition short shared lock).
        self.storage.community_rebalance().update(name, |info| {
            info.phase = "counting";
            info.nodes = csr.node_count() as u64;
            info.edges = csr.edge_count();
        });
        let part_names: Vec<(u32, String)> = {
            let (_lock, tbl) = self.verify_table_step(name, Some(incarnation))?;
            if tbl.community.as_ref().map(|h| h.version) != Some(base_version) {
                return Err(Error::concurrent_update(name));
            }
            tbl.partitions
                .iter()
                .filter_map(|p| match p.bound {
                    PartitionBound::Community { id } => Some((id, p.name.clone())),
                    _ => None,
                })
                .collect()
        };
        let mut node_row_counts = vec![0_u64; csr.node_count()];
        let mut base_load = vec![0_u64; target_n as usize];
        let mut scanned_rows = 0_usize;

        for (pid, pname) in &part_names {
            let (_lock, tbl) = self.verify_table_step(name, Some(incarnation))?;
            if tbl.community.as_ref().map(|h| h.version) != Some(base_version) {
                return Err(Error::concurrent_update(name));
            }
            let ps = self.storage.catalog().get_table_schema(pname)?;
            let col_idx = ps
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(&spec.column))
                .ok_or_else(|| Error::internal(format!("column \"{}\" does not exist", spec.column)))?;
            self.storage.visit_rows_columns(
                pname,
                &ps,
                &[col_idx],
                None,
                false,
                &mut |_, vals| {
                    scanned_rows = scanned_rows.wrapping_add(1);
                    if (scanned_rows & (CANCEL_CHECK_INTERVAL_ROWS - 1)) == 0 {
                        patience.check()?;
                    }
                    let val = vals.first().unwrap_or(&Value::Null);
                    let datum = KeyDatum::from_value(val, entity_col_type)?;
                    let h = partition_hash(std::slice::from_ref(&datum));
                    if let Some(idx) = csr.lookup_node(h) {
                        if let Some(slot) = node_row_counts.get_mut(idx) {
                            *slot = slot.saturating_add(1);
                        }
                    } else if target_n == old_n {
                        if let Some(slot) = base_load.get_mut(*pid as usize) {
                            *slot = slot.saturating_add(1);
                        }
                    } else {
                        let new_home = CommunityHead::hash_home(h, target_n) as usize;
                        if let Some(slot) = base_load.get_mut(new_home) {
                            *slot = slot.saturating_add(1);
                        }
                    }
                    Ok(true)
                },
            )?;
        }

        let head_snapshot = catalog::community_head_uncached(&self.storage, name)?;
        if head_snapshot.version != base_version {
            return Err(Error::concurrent_update(name));
        }
        let mut entities = Vec::with_capacity(csr.node_count());
        for (idx, &h) in csr.node_hashes().iter().enumerate() {
            let old_home = if old_map == 0 {
                None
            } else {
                Some(head_snapshot.home(&self.storage, h, old_n)?)
            };
            let rc = node_row_counts.get(idx).copied().unwrap_or(0);
            entities.push(EntityMetadata {
                hash: h,
                size: rc.saturating_add(1),
                old_home,
            });
        }
        drop(node_row_counts);

        // Phase 3: lock-free clustering.
        self.storage
            .community_rebalance()
            .update(name, |info| info.phase = "clustering");
        partition_community::hit_failpoint_for(self.storage.instance_id(), "phase3_clustering")?;
        let result = cluster_graph(
            &csr,
            algo,
            target_n,
            old_n,
            &entities,
            &base_load,
            &mut || patience.check(),
        )?;
        drop(csr);
        drop(entities);

        // Phase 4: diff & write new external map.
        patience.check()?;
        self.storage
            .community_rebalance()
            .update(name, |info| info.phase = "writing");
        let same_as_current = target_n == old_n
            && (!result.should_publish
                || partition_community::map_equals(&self.storage, old_map, &result.assignments, target_n)?);

        if same_as_current {
            let run = CommunityRun {
                algorithm: algo.as_str().to_string(),
                finished_at: now_unix_micros(),
                nodes: result.nodes,
                edges: result.edges,
                communities: result.communities,
                modularity: result.modularity,
                cut_before: result.cut_before,
                cut_after: result.cut_after,
                rows_moved: 0,
            };
            self.publish_placement(name, |ddl| {
                let mut head = catalog::community_head_uncached(&self.storage, name)?;
                if head.version != base_version {
                    return Err(Error::concurrent_update(name));
                }
                head.last = Some(run);
                catalog::stage_community_head(name, &head, ddl)?;
                Ok(true)
            })?;
            return Ok(pre_moved);
        }

        let (new_map_id, map_guard) = self.storage.community_rebalance().allocate_map_id(&self.storage);
        let stored_entities = partition_community::write_map(
            &self.storage,
            new_map_id,
            &result.assignments,
            target_n,
            || patience.check(),
        )?;
        partition_community::hit_failpoint_for(self.storage.instance_id(), "phase4_writing")?;

        // Phase 5: create extra partitions if growing (`S-29`), then publish head + spec atomically.
        patience.check()?;
        {
            let _alone = self
                .storage
                .lock_tables_exclusive(MAIN_LEVEL, &[name], "REBALANCE PARTITIONS")?;
            let run = CommunityRun {
                algorithm: algo.as_str().to_string(),
                finished_at: now_unix_micros(),
                nodes: result.nodes,
                edges: result.edges,
                communities: result.communities,
                modularity: result.modularity,
                cut_before: result.cut_before,
                cut_after: result.cut_after,
                rows_moved: 0,
            };
            ddl_journal::run_atomic_ddl(&self.storage, || {
                if let Some(expected) = incarnation {
                    if self.storage.catalog().main_table_incarnation(name)? != Some(expected) {
                        return Err(partition::wrong_object(format!(
                            "table \"{}\" was dropped or replaced",
                            display_name(name)
                        )));
                    }
                }
                let initial_head = catalog::community_head_uncached(&self.storage, name)?;
                if initial_head.version != base_version {
                    return Err(Error::concurrent_update(name));
                }
                if target_n > old_n {
                    self.community_create_partition_range(name, old_n, target_n, None)?;
                }
                self.publish_placement(name, |ddl| {
                    let mut head = catalog::community_head_uncached(&self.storage, name)?;
                    if head.version != base_version {
                        return Err(Error::concurrent_update(name));
                    }
                    if target_n != old_n {
                        if let Some(mut key_rec) = catalog::key_record(&self.storage, name)? {
                            if let Some(cspec) = &mut key_rec.community_spec {
                                cspec.partitions = target_n;
                            }
                            catalog::stage_key_record(name, &key_rec, ddl)?;
                        }
                    }
                    head.publish_map(new_map_id, old_n, target_n, stored_entities, run.clone());
                    catalog::stage_community_head(name, &head, ddl)?;
                    Ok(true)
                })?;
                Ok(())
            })?;
        }
        drop(map_guard);
        catalog::forget(&self.storage);
        partition_community::hit_failpoint_for(self.storage.instance_id(), "phase5_published")?;

        // Phase 6: settle misplaced rows across partitions (`RS-2`, `RS-4`, `S-25`, `RS-23`).
        self.storage
            .community_rebalance()
            .update(name, |info| info.phase = "moving");
        let (moved, _) = self.settle_placement(&CommunityPlacement, name, None, Some(incarnation))?;
        let total_moved = pre_moved.saturating_add(moved);
        self.storage
            .community_rebalance()
            .update(name, |info| info.rows_moved = total_moved);

        // Update `rows_moved` in `head.last` and drop shrunk tail partitions if settled (`S-29`, `RS-9`).
        partition_community::hit_failpoint_for(self.storage.instance_id(), "phase7_before_cleanup")?;
        let mut to_drop: Vec<String> = Vec::new();
        {
            let _step_lock = self.verify_table_step(name, Some(incarnation))?;
            self.publish_placement(name, |ddl| {
                let mut head = catalog::community_head_uncached(&self.storage, name)?;
                if let Some(last) = &mut head.last {
                    last.rows_moved = total_moved;
                }
                if head.unsettled.is_empty() && head.prev_map.is_some() {
                    head.prev_map = None;
                    head.prev_partitions = 0;
                    head.strays.clear();
                }
                catalog::stage_community_head(name, &head, ddl)?;
                Ok(true)
            })?;
            if let Some(tbl) = catalog::partitioned_table(&self.storage, name)? {
                if tbl.community.as_ref().is_some_and(|h| h.unsettled.is_empty()) {
                    for p in &tbl.partitions {
                        if let PartitionBound::Community { id } = p.bound {
                            if id >= target_n && self.storage.count_table_rows(&p.name)? == 0 {
                                to_drop.push(p.name.clone());
                            }
                        }
                    }
                }
            }
        }
        if !to_drop.is_empty() {
            self.community_drop_empty_partitions(name, &to_drop)?;
        }
        let _ = partition_community::community_drop_orphans(&self.storage)?;
        Ok(total_moved)
    }

    fn community_drop_empty_partitions(&self, parent: &str, children: &[String]) -> Result<()> {
        for child in children {
            let detached = ddl_journal::run_atomic_ddl(&self.storage, || {
                let mut tables_lock = [parent, child.as_str()];
                tables_lock.sort_unstable();
                let mut ddl = storage::DdlBatch::new(&self.storage);
                let scope = self.storage.table_locks().statement_scope();
                ddl.hold_until_published(scope);
                let guard = self
                    .storage
                    .main_catalog_write(&tables_lock, "REBALANCE PARTITIONS shrink cleanup")?;
                ddl.hold_until_published(guard);
                if self.storage.count_table_rows(child)? > 0 {
                    return Ok(false);
                }
                let ok = catalog::stage_detach(parent, child, &mut ddl)?;
                if ok {
                    ddl.commit()?.wait_replicated();
                }
                Ok(ok)
            })?;
            if detached {
                let _as_the_system = access::act_as(access::Principal::Unrestricted);
                let _internal = crate::partition_exec::InternalPartition::enter();
                let plan = self.partition_internal_plan(&format!("DROP TABLE {}", internal_name(child)))?;
                self.execute_plan_with_params_inner(&plan, &[], None, None, None)?;
            }
        }
        catalog::forget(&self.storage);
        self.invalidate_plan_cache();
        Ok(())
    }
}

/// Parse `PartitionKeyRecord` check helper for `CREATE`/`ALTER TABLE ... PARTITION BY COMMUNITY`.
pub fn build_community_key_record(
    column: String,
    spec: CommunityPartitionSpec,
    hash_mode: partition::PartitionHashMode,
) -> PartitionKeyRecord {
    PartitionKeyRecord {
        key: partition::PartitionKey {
            strategy: partition::PartitionStrategy::Community,
            columns: vec![column.clone()],
            elems: vec![partition::PartitionKeyElem::plain(column)],
        },
        unrouted_rows: false,
        hash_mode,
        auto_spec: None,
        vector_spec: None,
        vector_subpartition: None,
        reference_spec: None,
        curve_spec: None,
        community_spec: Some(spec),
    }
}
