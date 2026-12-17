//! Canonical shard dictionary views (`hdb_shard_identity`, `hdb_shards`,
//! `hdb_shard_keys`, `hdb_shard_tables`, `hdb_shard_moves`, `hdb_shard_rebalancer`).

use std::sync::atomic::Ordering;

use super::guard::slot_for_tuple;
use super::hash::{shard_key_family, SLOT_COUNT};
use super::identity::snapshot_identity;
use super::map::SlotState;
use crate::privileges::gate::Gate;
use crate::sql::dict::context::DictContext;
use crate::standby_posture::format_lsn;
use crate::storage::internal_relations::is_internal_relation;
use crate::storage::partition_catalog;
use crate::storage::shard_catalog::{self, TableShardClass};
use crate::storage::StorageEngine;
use crate::{DataType, Result, Tuple, Value};

/// `(name, description)` entries registered in `src/sql/dict/views.rs`.
pub const SHARD_CUSTOM_VIEWS: &[(&str, &str)] = &[
    (
        "hdb_shard_identity",
        "Cluster, shard, and node identity, authority epoch, writability, and capabilities",
    ),
    (
        "hdb_shards",
        "One row per hash-slot range covering all 16,384 slots on this node",
    ),
    (
        "hdb_shard_keys",
        "One row per declared shard-key column of a sharded user table",
    ),
    (
        "hdb_shard_tables",
        "One row per user table with its sharding class and reference content version",
    ),
    (
        "hdb_shard_moves",
        "Active and historical online slot-range move and drop jobs on this node",
    ),
    (
        "hdb_shard_rebalancer",
        "Automatic shard rebalancer leadership, skew evaluation, and last move status",
    ),
];

/// Schema columns for each `hdb_shard*` dictionary view.
pub fn view_columns(name: &str) -> Option<Vec<(&'static str, DataType)>> {
    let t = DataType::Text;
    let b = DataType::Boolean;
    Some(match name {
        "hdb_shard_identity" => vec![
            ("cluster_id", t.clone()),
            ("shard_id", t.clone()),
            ("node_id", t.clone()),
            ("role", t.clone()),
            ("authority_epoch", DataType::Int8),
            ("writable", b.clone()),
            ("commit_position", t.clone()),
            ("shard_map_version", DataType::Int8),
            ("map_confirmed", b),
            ("capabilities", DataType::Array(Box::new(DataType::Text))),
            ("sync_state", t),
            ("min_acks", DataType::Int4),
        ],
        "hdb_shards" => vec![
            ("shard_id", t.clone()),
            ("first_slot", DataType::Int4),
            ("last_slot", DataType::Int4),
            ("slot_count", DataType::Int4),
            ("state", t.clone()),
            ("shard_map_version", DataType::Int8),
            ("since_position", t.clone()),
            ("since_time", DataType::Int8),
            ("move_id", t),
            ("rows", DataType::Int8),
            ("bytes", DataType::Int8),
        ],
        "hdb_shard_keys" => vec![
            ("table_schema", t.clone()),
            ("table_name", t.clone()),
            ("ordinal", DataType::Int4),
            ("column_name", t.clone()),
            ("data_type", t.clone()),
            ("key_family", t.clone()),
            ("hash", t),
        ],
        "hdb_shard_tables" => vec![
            ("table_schema", t.clone()),
            ("table_name", t.clone()),
            ("class", t.clone()),
            ("shard_key", t.clone()),
            ("content_version", DataType::Int8),
            ("last_write_position", t),
        ],
        "hdb_shard_moves" => vec![
            ("move_id", t.clone()),
            ("side", t.clone()),
            ("first_slot", DataType::Int4),
            ("last_slot", DataType::Int4),
            ("state", t.clone()),
            ("peer_shard_id", t.clone()),
            ("peer_node_id", t.clone()),
            ("peer_address", t.clone()),
            ("peer_epoch", DataType::Int8),
            ("started_at", DataType::Int8),
            ("updated_at", DataType::Int8),
            ("rows_copied", DataType::Int8),
            ("bytes_copied", DataType::Int8),
            ("pending_changes", DataType::Int8),
            ("source_position", t.clone()),
            ("handover_position", t.clone()),
            ("shard_map_version_after", DataType::Int8),
            ("standby_acknowledged", b.clone()),
            ("target_done", b.clone()),
            ("last_error", t.clone()),
            ("freeze_ms", DataType::Int8),
            ("no_server_ms", DataType::Int8),
            ("copy_ms", DataType::Int8),
            ("catchup_ms", DataType::Int8),
            ("handover_ms", DataType::Int8),
            ("abortable", b),
            ("abort_reason", t),
        ],
        "hdb_shard_rebalancer" => vec![
            ("enabled", b.clone()),
            ("is_leader", b),
            ("last_check_at", DataType::Int8),
            ("last_move_id", t.clone()),
            ("planned_source", t.clone()),
            ("planned_target", t.clone()),
            ("planned_range", t.clone()),
            ("status", t.clone()),
            ("last_error", t),
        ],
        _ => return None,
    })
}

/// Produce rows for a `hdb_shard*` view.
pub fn produce_view(name: &str, ctx: &DictContext<'_>) -> Option<Result<Vec<Tuple>>> {
    let storage = ctx.storage();
    Some(match name {
        "hdb_shard_identity" => Ok(produce_identity(storage)),
        "hdb_shards" => produce_shards(storage),
        "hdb_shard_keys" => produce_shard_keys(storage),
        "hdb_shard_tables" => produce_shard_tables(storage),
        "hdb_shard_moves" => produce_shard_moves(storage),
        "hdb_shard_rebalancer" => Ok(produce_shard_rebalancer(storage)),
        _ => return None,
    })
}

fn produce_identity(engine: &StorageEngine) -> Vec<Tuple> {
    let snap = snapshot_identity(engine);
    let caps = snap.capabilities.into_iter().map(Value::String).collect::<Vec<_>>();
    vec![Tuple::new(vec![
        Value::String(snap.cluster_id),
        Value::String(snap.shard_id),
        Value::String(snap.node_id),
        Value::String(snap.role.to_string()),
        Value::Int8(snap.authority_epoch as i64),
        Value::Boolean(snap.writable),
        Value::String(snap.commit_position),
        Value::Int8(snap.shard_map_version as i64),
        Value::Boolean(snap.map_confirmed),
        Value::Array(caps),
        Value::String(snap.sync_state),
        Value::Int4(i32::try_from(snap.min_acks).unwrap_or(i32::MAX)),
    ])]
}

fn produce_shards(engine: &StorageEngine) -> Result<Vec<Tuple>> {
    let st = engine.shard_state();
    if !st.is_sharded_node() {
        return Ok(vec![Tuple::new(vec![
            Value::Null,
            Value::Int4(0),
            Value::Int4(i32::from(SLOT_COUNT - 1)),
            Value::Int4(i32::from(SLOT_COUNT)),
            Value::String("unsharded".to_string()),
            Value::Int8(0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Int8(0),
            Value::Int8(0),
        ])]);
    }

    let local_shard_id = st.identity.read().shard_id.clone();
    let view = st.map.load();
    let covering = view.raw_map.covering_ranges();
    let (slot_rows, slot_bytes) = compute_per_slot_stats(engine)?;

    let mut out = Vec::with_capacity(covering.len());
    for r in covering {
        let shard_id_val = match r.state {
            SlotState::Owned | SlotState::Exporting | SlotState::Handover => Value::String(local_shard_id.clone()),
            SlotState::Absent | SlotState::Importing | SlotState::Retained => r
                .owner_shard_id
                .as_ref()
                .filter(|s| !s.is_empty())
                .map_or(Value::Null, |s| Value::String(s.clone())),
        };
        let since_pos_val = if r.state == SlotState::Absent || (r.since_position == 0 && r.since_time == 0) {
            Value::Null
        } else {
            Value::String(format_lsn(r.since_position))
        };
        let since_time_val = if r.state == SlotState::Absent || r.since_time == 0 {
            Value::Null
        } else {
            Value::Int8(r.since_time)
        };
        let move_val = r.move_id.map_or(Value::Null, |id| Value::String(id.to_string()));

        let mut range_rows = 0i64;
        let mut range_bytes = 0i64;
        if r.state != SlotState::Absent {
            for slot in r.first..=r.last {
                let idx = usize::from(slot);
                range_rows = range_rows.saturating_add(slot_rows.get(idx).copied().unwrap_or(0));
                range_bytes = range_bytes.saturating_add(slot_bytes.get(idx).copied().unwrap_or(0));
            }
        }

        out.push(Tuple::new(vec![
            shard_id_val,
            Value::Int4(i32::from(r.first)),
            Value::Int4(i32::from(r.last)),
            Value::Int4(r.slot_count() as i32),
            Value::String(r.state.as_str().to_string()),
            Value::Int8(view.version as i64),
            since_pos_val,
            since_time_val,
            move_val,
            Value::Int8(range_rows),
            Value::Int8(range_bytes),
        ]));
    }
    Ok(out)
}

fn compute_per_slot_stats(engine: &StorageEngine) -> Result<(Vec<i64>, Vec<i64>)> {
    let mut rows = vec![0i64; usize::from(SLOT_COUNT)];
    let mut bytes = vec![0i64; usize::from(SLOT_COUNT)];
    for table in engine.catalog().list_tables()? {
        if is_internal_relation(&table).is_some() || crate::sql::temp_tables::is_temp_key(&table) {
            continue;
        }
        // Skip partitioned parent roots whose rows live in leaf partitions (unless unrouted_rows).
        if let Some(pt) = partition_catalog::partitioned_table(engine, &table)? {
            if !pt.unrouted_rows {
                continue;
            }
        }
        let TableShardClass::Sharded(info) = shard_catalog::table_shard_class(engine, &table)? else {
            continue;
        };
        let schema = engine.catalog().get_table_schema(&table)?;
        for tuple in engine.scan_table_branch_aware_with_schema(&table, &schema)? {
            if let Ok(slot) = slot_for_tuple(&info, &tuple) {
                let idx = usize::from(slot);
                if let Some(rc) = rows.get_mut(idx) {
                    *rc = rc.saturating_add(1);
                }
                let approx = approx_tuple_bytes(&tuple);
                if let Some(bc) = bytes.get_mut(idx) {
                    *bc = bc.saturating_add(approx);
                }
            }
        }
    }
    Ok((rows, bytes))
}

fn approx_tuple_bytes(tuple: &Tuple) -> i64 {
    let mut total = 16usize;
    for v in &tuple.values {
        total = total.saturating_add(match v {
            Value::Null | Value::ColumnarRef => 1,
            Value::Boolean(_) => 1,
            Value::Int2(_) => 2,
            Value::Int4(_) | Value::Float4(_) | Value::Date(_) => 4,
            Value::Int8(_) | Value::Float8(_) | Value::Timestamp(_) | Value::Time(_) | Value::Interval(_) => 8,
            Value::Uuid(_) => 16,
            Value::String(s) | Value::Json(s) | Value::Numeric(s) => 4 + s.len(),
            Value::Bytes(b) => 4 + b.len(),
            Value::Vector(vec) => 4 + vec.len().saturating_mul(4),
            Value::Array(items) => 4 + items.len().saturating_mul(16),
            Value::DictRef { .. } => 8,
            Value::CasRef { .. } => 32,
            Value::PgScalar(s) => 16 + s.0.to_pg_text().len(),
        });
    }
    total as i64
}

fn split_schema_and_table(full: &str) -> (String, String) {
    match full.split_once('.') {
        Some((s, t)) => (s.to_string(), t.to_string()),
        None => ("public".to_string(), full.to_string()),
    }
}

fn produce_shard_keys(engine: &StorageEngine) -> Result<Vec<Tuple>> {
    let mut tables = engine.catalog().list_tables()?;
    tables.sort();
    let mut out = Vec::new();
    for table in tables {
        if is_internal_relation(&table).is_some() || crate::sql::temp_tables::is_temp_key(&table) {
            continue;
        }
        // Only list root declarations (not inherited child partitions).
        if partition_catalog::parent_of(engine, &table)?.is_some() {
            continue;
        }
        let Some(info) = shard_catalog::shard_key_info(engine, &table)? else {
            continue;
        };
        let (schema_name, rel_name) = split_schema_and_table(&table);
        for (idx, (col_name, col_type)) in info.columns.iter().zip(&info.key_types).enumerate() {
            let family = shard_key_family(col_type).unwrap_or("unknown");
            out.push(Tuple::new(vec![
                Value::String(schema_name.clone()),
                Value::String(rel_name.clone()),
                Value::Int4((idx + 1) as i32),
                Value::String(col_name.clone()),
                Value::String(col_type.to_string().to_ascii_lowercase()),
                Value::String(family.to_string()),
                Value::String(info.hash.clone()),
            ]));
        }
    }
    Ok(out)
}

fn produce_shard_tables(engine: &StorageEngine) -> Result<Vec<Tuple>> {
    let mut tables = engine.catalog().list_tables()?;
    tables.sort();
    let mut out = Vec::new();
    for table in tables {
        if is_internal_relation(&table).is_some() || crate::sql::temp_tables::is_temp_key(&table) {
            continue;
        }
        if partition_catalog::parent_of(engine, &table)?.is_some() {
            continue;
        }
        // Skip materialized-view backing tables if any slip past internal_relations.
        if engine.mv_catalog().view_exists(&table).unwrap_or(false) {
            continue;
        }
        let (schema_name, rel_name) = split_schema_and_table(&table);
        let class = shard_catalog::table_shard_class(engine, &table)?;
        match &class {
            TableShardClass::Sharded(info) => {
                out.push(Tuple::new(vec![
                    Value::String(schema_name),
                    Value::String(rel_name),
                    Value::String("sharded".to_string()),
                    Value::String(info.columns.join(", ")),
                    Value::Null,
                    Value::Null,
                ]));
            }
            TableShardClass::Reference => {
                let refver = shard_catalog::reference_version(engine, &table)?;
                let last_pos = if refver.last_write_position == 0 {
                    Value::Null
                } else {
                    Value::String(format_lsn(refver.last_write_position))
                };
                out.push(Tuple::new(vec![
                    Value::String(schema_name),
                    Value::String(rel_name),
                    Value::String("reference".to_string()),
                    Value::Null,
                    Value::Int8(refver.content_version as i64),
                    last_pos,
                ]));
            }
            TableShardClass::Local => {
                out.push(Tuple::new(vec![
                    Value::String(schema_name),
                    Value::String(rel_name),
                    Value::String("local".to_string()),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ]));
            }
        }
    }
    Ok(out)
}

fn session_can_see_move_sensitive_fields(engine: &StorageEngine) -> bool {
    if let Some((origin, role)) = crate::admin::statement_origin() {
        let superuser = crate::admin::is_builtin_superuser(&role)
            || matches!(engine.catalog().get_role(&role), Ok(Some(record)) if record.rolsuper);
        return crate::admin::is_admin_session(&origin.info(role, superuser));
    }
    Gate::current(engine).ok().flatten().is_none_or(|g| g.is_superuser())
}

fn produce_shard_moves(engine: &StorageEngine) -> Result<Vec<Tuple>> {
    let show_sensitive = session_can_see_move_sensitive_fields(engine);
    super::moves_view_rows(engine, show_sensitive)
}

fn produce_shard_rebalancer(engine: &StorageEngine) -> Vec<Tuple> {
    super::rebalancer_view_rows(engine)
}

/// Default Rebalancer status row when Milestone 3 runtime state has not recorded a check yet.
pub(crate) fn default_rebalancer_rows(engine: &StorageEngine) -> Vec<Tuple> {
    let st = engine.shard_state();
    st.refresh_if_stale(engine);
    let enabled = st.rebalancer_enabled.load(Ordering::Acquire);
    let writable = st.writable.load(Ordering::Acquire);
    let is_sharded = st.is_sharded_node();
    let is_leader = enabled && writable && is_sharded;
    let status = if !enabled {
        "disabled"
    } else if !writable || !is_sharded {
        "standby_or_unsharded"
    } else {
        "idle"
    };
    vec![Tuple::new(vec![
        Value::Boolean(enabled),
        Value::Boolean(is_leader),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::String(status.to_string()),
        Value::Null,
    ])]
}
