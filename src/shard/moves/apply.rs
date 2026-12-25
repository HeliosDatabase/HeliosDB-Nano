//! Schema export/validation/auto-creation, source snapshot chunk scanning,
//! `VERIFY` frozen-range digests, target idempotent row appliers, and
//! `DROP SHARD RANGE` retained-row batch deletion.

use std::collections::BTreeSet;

use rocksdb::ReadOptions;
use serde::{Deserialize, Serialize};

use crate::shard::guard::{slot_for_tuple, ImportOrDropPermit};
use crate::shard::hash::{canonical_bytes, datum_for_column};
use crate::sql::partition::{route_with, xxh64};
use crate::sql::TableConstraints;
use crate::storage::art_manager::ArtIndexManager;
use crate::storage::internal_relations::is_internal_relation;
use crate::storage::partition_catalog::{self, PartitionKeyRecord};
use crate::storage::shard_catalog::{self, ShardKeyInfo, ShardKeyRecord, TableShardClass};
use crate::storage::{DdlBatch, PersistedIndexDefinition, StorageEngine};
use crate::{DataType, Error, Result, Schema, Tuple, Value};

/// Wire description of one sharded table (root or partition child) sent in `NSHRD001` `Schema`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardedTableWireSpec {
    pub table_name: String,
    pub schema: Schema,
    /// Non-empty on the root sharded table; empty on partition children.
    pub shard_key_columns: Vec<String>,
    pub constraints: TableConstraints,
    pub indexes: Vec<(String, PersistedIndexDefinition)>,
    pub partition_record: Option<PartitionKeyRecord>,
    /// `(parent_table_name, bound_sql_text)` when this table is a partition child.
    pub partition_parent: Option<(String, String)>,
}

/// Export all sharded root tables (and their partition descendants in top-down order) from `engine`.
pub fn export_sharded_schemas(engine: &StorageEngine) -> Result<Vec<ShardedTableWireSpec>> {
    let all_tables = engine.catalog().list_tables()?;
    let all_indexes = engine.catalog().list_index_definitions()?;

    // Collect root sharded tables first so parents always precede partition children.
    let mut ordered_names = Vec::new();
    let mut visited = BTreeSet::new();

    for t in &all_tables {
        if is_internal_relation(t).is_some() || crate::sql::temp_tables::is_temp_key(t) {
            continue;
        }
        if partition_catalog::parent_of(engine, t)?.is_some() {
            continue;
        }
        if let TableShardClass::Sharded(_) = shard_catalog::table_shard_class(engine, t)? {
            collect_table_and_descendants(engine, t, &mut ordered_names, &mut visited)?;
        }
    }

    let mut out = Vec::with_capacity(ordered_names.len());
    for name in ordered_names {
        let schema = engine.catalog().get_table_schema(&name)?;
        let constraints = engine.catalog().load_table_constraints(&name)?;
        let shard_key_columns = shard_catalog::key_record(engine, &name)?
            .map(|r| r.columns)
            .unwrap_or_default();
        let partition_record = partition_catalog::partitioned_table(engine, &name)?.map(|pt| PartitionKeyRecord {
            key: pt.key.clone(),
            unrouted_rows: pt.unrouted_rows,
            hash_mode: pt.hash_mode,
            auto_spec: pt.auto_spec.clone(),
            vector_spec: pt.vector_spec.clone(),
            vector_subpartition: pt.vector_subpartition.clone(),
            reference_spec: pt.reference_spec.clone(),
            curve_spec: pt.curve_spec.clone(),
            community_spec: pt.community_spec.clone(),
        });
        let partition_parent = if let Some(parent) = partition_catalog::parent_of(engine, &name)? {
            partition_catalog::bound_text(engine, &name)?.map(|b| (parent, b))
        } else {
            None
        };
        let indexes = all_indexes
            .iter()
            .filter(|(_, def)| def.table_name == name)
            .cloned()
            .collect();
        out.push(ShardedTableWireSpec {
            table_name: name,
            schema,
            shard_key_columns,
            constraints,
            indexes,
            partition_record,
            partition_parent,
        });
    }
    Ok(out)
}

fn collect_table_and_descendants(
    engine: &StorageEngine,
    table: &str,
    out: &mut Vec<String>,
    visited: &mut BTreeSet<String>,
) -> Result<()> {
    if !visited.insert(table.to_string()) {
        return Ok(());
    }
    out.push(table.to_string());
    if let Some(pt) = partition_catalog::partitioned_table(engine, table)? {
        for p in &pt.partitions {
            collect_table_and_descendants(engine, &p.name, out, visited)?;
        }
    }
    Ok(())
}

/// Verify existing sharded tables on target match `specs` (`42P16` on any difference)
/// and auto-create any missing sharded tables, partitions, constraints, and secondary indexes.
pub fn verify_or_create_target_schemas(engine: &StorageEngine, specs: &[ShardedTableWireSpec]) -> Result<()> {
    let mut diffs = Vec::new();
    for spec in specs {
        if engine.catalog().table_exists(&spec.table_name)? {
            let local_schema = engine.catalog().get_table_schema(&spec.table_name)?;
            compare_schemas(&spec.table_name, &spec.schema, &local_schema, &mut diffs);
            if !spec.shard_key_columns.is_empty() {
                let local_sk = shard_catalog::key_record(engine, &spec.table_name)?
                    .map(|r| r.columns)
                    .unwrap_or_default();
                if local_sk != spec.shard_key_columns {
                    diffs.push(format!(
                        "table \"{}\": source shard key ({}) != target shard key ({})",
                        spec.table_name,
                        spec.shard_key_columns.join(", "),
                        local_sk.join(", ")
                    ));
                }
            }
        }
    }
    if !diffs.is_empty() {
        return Err(Error::sql_state(
            "42P16",
            format!(
                "incompatible sharded table definition between source and target: {}",
                diffs.join("; ")
            ),
        ));
    }

    let mut created_any = false;
    for spec in specs {
        if engine.catalog().table_exists(&spec.table_name)? {
            continue;
        }
        created_any = true;
        engine.catalog().create_table(&spec.table_name, spec.schema.clone())?;
        engine
            .catalog()
            .save_table_constraints(&spec.table_name, &spec.constraints)?;
        for (idx_name, idx_def) in &spec.indexes {
            engine.catalog().save_index_definition(idx_name, idx_def)?;
            engine.catalog().register_index_definition(idx_name, idx_def);
        }
        if spec.partition_record.is_some() || !spec.shard_key_columns.is_empty() {
            let mut ddl = DdlBatch::new(engine);
            if let Some(ref pr) = spec.partition_record {
                partition_catalog::stage_key_record(&spec.table_name, pr, &mut ddl)?;
            }
            if !spec.shard_key_columns.is_empty() {
                let sk_rec = ShardKeyRecord::new(spec.shard_key_columns.clone());
                shard_catalog::stage_key_record(&spec.table_name, &sk_rec, &mut ddl)?;
            }
            ddl.commit()?.wait_replicated();
        }
        if let Some((ref parent, ref bound)) = spec.partition_parent {
            let mut ddl = DdlBatch::new(engine);
            partition_catalog::stage_partition(parent, &spec.table_name, bound, &mut ddl)?;
            ddl.commit()?.wait_replicated();
        }
    }

    if created_any {
        partition_catalog::forget(engine);
        shard_catalog::forget(engine);
        engine.bump_schema_generation();
    }
    Ok(())
}

fn compare_schemas(table: &str, src: &Schema, dst: &Schema, diffs: &mut Vec<String>) {
    if src.columns.len() != dst.columns.len() {
        diffs.push(format!(
            "table \"{table}\": column count {} != {}",
            src.columns.len(),
            dst.columns.len()
        ));
        return;
    }
    for (sc, dc) in src.columns.iter().zip(&dst.columns) {
        if sc.name != dc.name
            || sc.data_type != dc.data_type
            || sc.nullable != dc.nullable
            || sc.primary_key != dc.primary_key
        {
            diffs.push(format!(
                "table \"{table}\" column \"{}\": source ({:?}, nullable={}, pk={}) != target (\"{}\", {:?}, nullable={}, pk={})",
                sc.name, sc.data_type, sc.nullable, sc.primary_key, dc.name, dc.data_type, dc.nullable, dc.primary_key
            ));
        }
    }
}

/// Return all physical storage tables (unpartitioned roots + leaf partitions) that store rows of sharded tables.
pub fn sharded_storage_tables(engine: &StorageEngine) -> Result<Vec<(String, std::sync::Arc<ShardKeyInfo>)>> {
    let mut out = Vec::new();
    for table in engine.catalog().list_tables()? {
        if is_internal_relation(&table).is_some() || crate::sql::temp_tables::is_temp_key(&table) {
            continue;
        }
        if let Some(pt) = partition_catalog::partitioned_table(engine, &table)? {
            if !pt.unrouted_rows {
                continue;
            }
        }
        if let TableShardClass::Sharded(info) = shard_catalog::table_shard_class(engine, &table)? {
            out.push((table, info));
        }
    }
    Ok(out)
}

/// Scan up to `max_rows` rows in `table` with `row_id > after_row_id` whose slot falls in
/// `[first_slot..=last_slot]`. Returns `(matching_rows_bincode, last_scanned_row_id, reached_end)`.
pub fn scan_range_copy_batch(
    engine: &StorageEngine,
    table: &str,
    first_slot: u16,
    last_slot: u16,
    after_row_id: u64,
    max_rows: usize,
) -> Result<(Vec<(u64, Vec<u8>)>, u64, bool)> {
    let TableShardClass::Sharded(info) = shard_catalog::table_shard_class(engine, table)? else {
        return Ok((Vec::new(), u64::MAX, true));
    };
    let schema = engine.catalog().get_table_schema(table)?;
    let prefix = format!("data:{table}:").into_bytes();
    let mut upper = prefix.clone();
    if let Some(last) = upper.last_mut() {
        *last = last.saturating_add(1);
    }

    let db = engine.db();
    let mut opts = ReadOptions::default();
    opts.set_total_order_seek(true);
    opts.set_iterate_upper_bound(upper.clone());
    let snap = db.snapshot();
    opts.set_snapshot(&snap);
    let mut iter = db.raw_iterator_opt(opts);
    iter.seek(&prefix);

    // Note: `data:{table}:{row_id}` keys are decimal strings (`data:t:10` sorts before `data:t:2`),
    // so we collect `(row_id, key)` for `row_id > after_row_id`, sort by `row_id`, and take `max_rows`!
    let mut candidate_row_ids: Vec<u64> = Vec::new();
    while iter.valid() {
        let Some(k) = iter.key() else {
            break;
        };
        if !k.starts_with(&prefix) || k >= upper.as_slice() {
            break;
        }
        if let Some(rid) = parse_row_id_suffix(k, prefix.len()) {
            if rid > after_row_id {
                candidate_row_ids.push(rid);
            }
        }
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("copy scan iterator error on \"{table}\": {e}")))?;
    candidate_row_ids.sort_unstable();

    let limit = max_rows.max(1);
    let mut out = Vec::new();
    let mut last_rid = after_row_id;
    let mut idx = 0usize;
    while idx < candidate_row_ids.len() && out.len() < limit {
        let Some(&rid) = candidate_row_ids.get(idx) else {
            break;
        };
        idx += 1;
        last_rid = rid;
        if let Some(tuple) = engine.get_row_by_id(table, rid, &schema)? {
            let slot = slot_for_tuple(&info, &tuple)?;
            if slot >= first_slot && slot <= last_slot {
                let encoded =
                    bincode::serialize(&tuple).map_err(|e| Error::storage(format!("copy tuple serialize: {e}")))?;
                out.push((rid, encoded));
            }
        }
    }
    let reached_end = idx >= candidate_row_ids.len();
    if reached_end {
        last_rid = u64::MAX;
    }
    Ok((out, last_rid, reached_end))
}

/// Compute `(root_table, row_count, pk_xor_xxh64)` across all sharded tables for rows in `[first_slot..=last_slot]`.
pub fn compute_range_verify_digests(
    engine: &StorageEngine,
    first_slot: u16,
    last_slot: u16,
) -> Result<Vec<(String, u64, u64)>> {
    let mut by_root: std::collections::BTreeMap<String, (u64, u64)> = std::collections::BTreeMap::new();
    for (storage_table, info) in sharded_storage_tables(engine)? {
        let entry = by_root.entry(info.root.clone()).or_insert((0, 0));
        let schema = engine.catalog().get_table_schema(&storage_table)?;
        let pk_cols: Vec<(usize, DataType)> = schema
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.primary_key)
            .map(|(i, c)| (i, c.data_type.clone()))
            .collect();
        let rows = engine.scan_table_with_schema(&storage_table, &schema)?;
        for tuple in rows {
            let slot = slot_for_tuple(&info, &tuple)?;
            if slot < first_slot || slot > last_slot {
                continue;
            }
            entry.0 = entry.0.saturating_add(1);
            let mut pk_datums = Vec::with_capacity(pk_cols.len());
            for (col_idx, dt) in &pk_cols {
                let val = tuple.values.get(*col_idx).unwrap_or(&Value::Null);
                if let Ok(d) = datum_for_column(val, dt) {
                    pk_datums.push(d);
                } else {
                    pk_datums.push(crate::sql::partition::KeyDatum::Text(format!("{val:?}")));
                }
            }
            let bytes = canonical_bytes(&pk_datums);
            entry.1 ^= xxh64(&bytes, 0);
        }
    }
    Ok(by_root.into_iter().map(|(t, (c, x))| (t, c, x)).collect())
}

/// Resolve a root or leaf table + tuple to its physical leaf storage table (routing through partitions if partitioned).
pub fn resolve_leaf_for_tuple(engine: &StorageEngine, table: &str, tuple: &Tuple) -> Result<String> {
    let mut current = table.to_string();
    for _ in 0..16 {
        let Some(pt) = partition_catalog::partitioned_table(engine, &current)? else {
            return Ok(current);
        };
        let mut datums = Vec::with_capacity(pt.key_indices.len());
        if pt.is_all_plain_cols {
            for (idx_opt, dt) in pt.key_indices.iter().zip(&pt.key_types) {
                let idx = idx_opt.ok_or_else(|| Error::storage("missing plain partition key column index"))?;
                let val = tuple.values.get(idx).unwrap_or(&Value::Null);
                datums.push(datum_for_column(val, dt)?);
            }
        } else {
            let schema = engine.catalog().get_table_schema(&current)?;
            let evaluator = crate::sql::Evaluator::new(std::sync::Arc::new(schema));
            for (i, (idx_opt, dt)) in pt.key_indices.iter().zip(&pt.key_types).enumerate() {
                let owned_val;
                let val = if let Some(idx) = *idx_opt {
                    tuple.values.get(idx).unwrap_or(&Value::Null)
                } else if let Some(Some(expr)) = pt.key_exprs.get(i) {
                    owned_val = evaluator.evaluate(expr, tuple)?;
                    &owned_val
                } else {
                    return Err(Error::storage("missing partition key expression"));
                };
                datums.push(datum_for_column(val, dt)?);
            }
        }
        let Some(part_idx) = route_with(
            pt.partitions.iter().map(|p| &p.bound),
            &datums,
            &pt.key_types,
            pt.hash_mode,
            &pt.key_collations,
        ) else {
            return Err(Error::sql_state(
                "23514",
                format!("no partition of table \"{current}\" found for imported row"),
            ));
        };
        let Some(part) = pt.partitions.get(part_idx) else {
            return Err(Error::storage("partition route index out of bounds"));
        };
        current = part.name.clone();
    }
    Err(Error::storage("partition hierarchy exceeded maximum depth"))
}

/// List all leaf storage tables of `root_or_leaf`.
pub fn leaf_tables_of(engine: &StorageEngine, table: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    collect_leaves(engine, table, &mut out)?;
    Ok(out)
}

fn collect_leaves(engine: &StorageEngine, table: &str, out: &mut Vec<String>) -> Result<()> {
    if let Some(pt) = partition_catalog::partitioned_table(engine, table)? {
        if pt.unrouted_rows {
            out.push(table.to_string());
        }
        for p in &pt.partitions {
            collect_leaves(engine, &p.name, out)?;
        }
    } else {
        out.push(table.to_string());
    }
    Ok(())
}

/// Look up the live row matching `pk_values` across `table` (or its partition leaves) on `engine`.
pub fn find_live_row_by_pk(
    engine: &StorageEngine,
    table: &str,
    pk_values: &[Value],
) -> Result<Option<(String, u64, Tuple, Schema)>> {
    let art_key = ArtIndexManager::encode_key(pk_values);
    for leaf in leaf_tables_of(engine, table)? {
        if !engine.catalog().table_exists(&leaf)? {
            continue;
        }
        let schema = engine.catalog().get_table_schema(&leaf)?;
        if let Some(row_id) = engine.art_indexes().pk_index_lookup(&leaf, &art_key) {
            if let Some(tuple) = engine.get_row_by_id(&leaf, row_id, &schema)? {
                return Ok(Some((leaf, row_id, tuple, schema)));
            }
        }
    }
    Ok(None)
}

/// Idempotently upsert one `tuple` into `table` (root or leaf) on the target under [`ImportOrDropPermit`].
pub fn apply_imported_upsert(engine: &StorageEngine, table: &str, tuple: Tuple) -> Result<()> {
    let _permit = ImportOrDropPermit::enter();
    let target_leaf = resolve_leaf_for_tuple(engine, table, &tuple)?;
    let schema = engine.catalog().get_table_schema(&target_leaf)?;
    let pk_values: Vec<Value> = schema
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| c.primary_key)
        .filter_map(|(i, _)| tuple.values.get(i).cloned())
        .collect();

    if let Some((existing_leaf, existing_rid, old_tuple, old_schema)) = find_live_row_by_pk(engine, table, &pk_values)?
    {
        if existing_leaf == target_leaf {
            engine.update_tuple_fast(&target_leaf, existing_rid, tuple, &old_tuple, &schema)?;
            return Ok(());
        }
        engine.delete_tuple_fast(&existing_leaf, existing_rid, &old_tuple, &old_schema)?;
    }
    engine.insert_tuple_fast(&target_leaf, tuple, &schema)?;
    Ok(())
}

/// Idempotently delete a row by `pk_values` from `table` (or its partition leaves) on the target under [`ImportOrDropPermit`].
pub fn apply_imported_delete(engine: &StorageEngine, table: &str, pk_values: &[Value]) -> Result<bool> {
    let _permit = ImportOrDropPermit::enter();
    if let Some((existing_leaf, existing_rid, old_tuple, old_schema)) = find_live_row_by_pk(engine, table, pk_values)? {
        engine.delete_tuple_fast(&existing_leaf, existing_rid, &old_tuple, &old_schema)?;
        return Ok(true);
    }
    Ok(false)
}

/// Delete all rows on `engine` whose slot lies in `[first_slot..=last_slot]` in bounded batches
/// under [`ImportOrDropPermit`], maintaining ART indexes and row counters without firing triggers,
/// FK cascades, or change events (`DROP SHARD RANGE` and aborted-import cleanup).
pub fn purge_range_rows(engine: &StorageEngine, first_slot: u16, last_slot: u16, batch_size: usize) -> Result<u64> {
    let _permit = ImportOrDropPermit::enter();
    let mut deleted_total = 0u64;
    let step = batch_size.max(64);

    for (storage_table, info) in sharded_storage_tables(engine)? {
        let schema = engine.catalog().get_table_schema(&storage_table)?;
        let prefix = format!("data:{storage_table}:").into_bytes();
        let mut upper = prefix.clone();
        if let Some(last) = upper.last_mut() {
            *last = last.saturating_add(1);
        }

        let db = engine.db();
        loop {
            let mut opts = ReadOptions::default();
            opts.set_total_order_seek(true);
            opts.set_iterate_upper_bound(upper.clone());
            let mut iter = db.raw_iterator_opt(opts);
            iter.seek(&prefix);

            let mut to_delete: Vec<(u64, Tuple)> = Vec::new();
            while iter.valid() && to_delete.len() < step {
                let Some(k) = iter.key() else {
                    break;
                };
                if !k.starts_with(&prefix) || k >= upper.as_slice() {
                    break;
                }
                if let Some(rid) = parse_row_id_suffix(k, prefix.len()) {
                    if let Some(tuple) = engine.get_row_by_id(&storage_table, rid, &schema)? {
                        let slot = slot_for_tuple(&info, &tuple)?;
                        if slot >= first_slot && slot <= last_slot {
                            to_delete.push((rid, tuple));
                        }
                    }
                }
                iter.next();
            }
            iter.status()
                .map_err(|e| Error::storage(format!("range purge scan error: {e}")))?;
            if to_delete.is_empty() {
                break;
            }
            for (rid, old_tuple) in to_delete {
                engine.delete_tuple_fast(&storage_table, rid, &old_tuple, &schema)?;
                deleted_total = deleted_total.saturating_add(1);
            }
        }
    }

    Ok(deleted_total)
}

fn parse_row_id_suffix(key: &[u8], prefix_len: usize) -> Option<u64> {
    let suffix = key.get(prefix_len..)?;
    std::str::from_utf8(suffix).ok()?.parse::<u64>().ok()
}
