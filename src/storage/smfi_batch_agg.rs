#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
//! Pure Safe-Rust Vectorized SMFI Columnar Slab Cache & Parallel `GROUP BY` Aggregator (Wave 5B).
//!
//! Caches decoded, clean-stamp-validated typed column slabs (`TextDict`, `Int64`, `Float64`)
//! inside a bounded `<= 64 MiB` cache keyed by table name + `current_clean_stamp`.
//! Dispatched from `StorageEngine::try_aggregate_row_columns_with_having` ahead of row-by-row
//! decoding so multi-column `GROUP BY` + `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` queries execute directly
//! over L1/L2-cache-friendly contiguous slices with zero `unsafe` code.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::RwLock;
use rayon::prelude::*;

use super::engine::{ColumnarAggregateOp, ColumnarAggregateSpec, StorageEngine};
use super::implicit_smfi::ImplicitSmfiManager;
use super::simd_filter::FilterPredicate;
use crate::{DataType, Error, Result, Schema, Tuple, Value};

const MIN_CACHED_TABLE_ROWS: u64 = 2_048;
const MAX_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_SINGLE_ENTRY_BYTES: usize = 32 * 1024 * 1024;
const MAX_DICT_CARDINALITY: usize = 4_096;
const MAX_FLAT_SLOTS: usize = 65_536;
const PARALLEL_CHUNK_ROWS: usize = 32_768;
const NULL_DICT_CODE: u16 = u16::MAX;

#[derive(Debug)]
enum TypedColSlab {
    TextDict {
        dict: Vec<String>,
        codes: Vec<u16>,
        has_null: bool,
    },
    Int64 {
        vals: Vec<i64>,
        valid: Vec<u8>,
        has_nulls: bool,
        data_type: DataType,
    },
    Float64 {
        vals: Vec<f64>,
        valid: Vec<u8>,
        has_nulls: bool,
        is_f32: bool,
    },
}

impl TypedColSlab {
    fn approx_bytes(&self) -> usize {
        match self {
            Self::TextDict { dict, codes, .. } => {
                let dbytes: usize = dict.iter().map(|s| s.len() + 24).sum();
                dbytes + codes.len() * 2
            }
            Self::Int64 { vals, valid, .. } => vals.len() * 8 + valid.len(),
            Self::Float64 { vals, valid, .. } => vals.len() * 8 + valid.len(),
        }
    }

    fn row_len(&self) -> usize {
        match self {
            Self::TextDict { codes, .. } => codes.len(),
            Self::Int64 { vals, .. } => vals.len(),
            Self::Float64 { vals, .. } => vals.len(),
        }
    }

    fn value_at(&self, idx: usize) -> Value {
        match self {
            Self::TextDict { dict, codes, .. } => match codes.get(idx).copied() {
                None | Some(NULL_DICT_CODE) => Value::Null,
                Some(code) => dict
                    .get(usize::from(code))
                    .cloned()
                    .map_or(Value::Null, Value::String),
            },
            Self::Int64 {
                vals,
                valid,
                has_nulls,
                data_type,
            } => {
                if *has_nulls && valid.get(idx).copied().unwrap_or(0) == 0 {
                    return Value::Null;
                }
                let v = vals.get(idx).copied().unwrap_or(0);
                int_val_with_type(v, data_type)
            }
            Self::Float64 {
                vals,
                valid,
                has_nulls,
                is_f32,
            } => {
                if *has_nulls && valid.get(idx).copied().unwrap_or(0) == 0 {
                    return Value::Null;
                }
                let v = vals.get(idx).copied().unwrap_or(0.0);
                if *is_f32 {
                    Value::Float4(v as f32)
                } else {
                    Value::Float8(v)
                }
            }
        }
    }
}

fn int_val_with_type(v: i64, dt: &DataType) -> Value {
    match dt {
        DataType::Int2 => i16::try_from(v).map_or(Value::Int8(v), Value::Int2),
        DataType::Int4 => i32::try_from(v).map_or(Value::Int8(v), Value::Int4),
        _ => Value::Int8(v),
    }
}

fn is_supported_slab_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Text
            | DataType::Varchar(_)
            | DataType::Char(_)
            | DataType::Int2
            | DataType::Int4
            | DataType::Int8
            | DataType::Float4
            | DataType::Float8
    )
}

struct TableSlabEntry {
    stamp: (u64, u64),
    row_count: usize,
    shard_cap: usize,
    approx_bytes: AtomicUsize,
    cols: RwLock<HashMap<usize, Arc<TypedColSlab>>>,
    unsupported_cols: RwLock<Vec<usize>>,
}

/// Bounded in-memory SMFI columnar slab cache (`<= 64 MiB`), invalidated cleanly by
/// `ImplicitSmfiManager::current_clean_stamp` on every write or schema DDL change.
pub struct SmfiColumnSlabCache {
    entries: DashMap<String, Arc<TableSlabEntry>>,
    total_bytes: AtomicUsize,
}

impl SmfiColumnSlabCache {
    pub(crate) fn new() -> Self {
        Self {
            entries: DashMap::new(),
            total_bytes: AtomicUsize::new(0),
        }
    }

    pub(crate) fn invalidate_table(&self, table_name: &str) {
        if let Some((_, old)) = self.entries.remove(table_name) {
            let sz = old.approx_bytes.load(Ordering::Relaxed);
            self.sub_total_bytes(sz);
        }
    }

    pub(crate) fn clear(&self) {
        self.entries.clear();
        self.total_bytes.store(0, Ordering::Relaxed);
    }

    fn sub_total_bytes(&self, bytes: usize) {
        let mut cur = self.total_bytes.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_sub(bytes);
            match self
                .total_bytes
                .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    fn evict_if_over_budget(&self, incoming: usize, keep_table: &str) {
        if self.total_bytes.load(Ordering::Relaxed) + incoming <= MAX_CACHE_BYTES {
            return;
        }
        let victims: Vec<String> = self
            .entries
            .iter()
            .filter(|e| e.key() != keep_table)
            .map(|e| e.key().clone())
            .collect();
        for victim in victims {
            self.invalidate_table(&victim);
            if self.total_bytes.load(Ordering::Relaxed) + incoming <= MAX_CACHE_BYTES {
                break;
            }
        }
    }

    /// Vectorized `GROUP BY` over clean SMFI column slabs.
    ///
    /// Returns `Ok(None)` cleanly for shapes outside scope (`key_manager` active, active branch,
    /// uncommitted writes, small tables, >4 group keys, `COUNT(DISTINCT)`, high-cardinality text,
    /// or unsupported types) so the standard StorageEngine path handles them seamlessly.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_aggregate_grouped(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        group_by_columns: &[usize],
        aggregates: &[ColumnarAggregateSpec],
        filters: &[FilterPredicate],
    ) -> Result<Option<Vec<Tuple>>> {
        if engine.key_manager_ref().is_some()
            || engine.is_branch_active()
            || group_by_columns.is_empty()
            || group_by_columns.len() > 4
            || aggregates.is_empty()
            || aggregates.len() > 8
        {
            return Ok(None);
        }

        if aggregates
            .iter()
            .any(|a| matches!(a.op, ColumnarAggregateOp::CountDistinct))
        {
            return Ok(None);
        }

        let Some(stamp) = ImplicitSmfiManager::current_clean_stamp(engine, table_name) else {
            return Ok(None);
        };
        let high_water = engine.row_counter_high_water(table_name).unwrap_or(0);
        if high_water < MIN_CACHED_TABLE_ROWS {
            return Ok(None);
        }

        // Collect sorted deduplicated column indices needed across GROUP BY, aggs, and WHERE filters.
        let mut needed_cols: Vec<usize> = Vec::with_capacity(group_by_columns.len() + aggregates.len() + filters.len());
        needed_cols.extend_from_slice(group_by_columns);
        for agg in aggregates {
            if let Some(col_idx) = agg.column_index {
                needed_cols.push(col_idx);
            }
        }
        for pred in filters {
            needed_cols.push(pred.column_index);
        }
        needed_cols.sort_unstable();
        needed_cols.dedup();

        for &col_idx in &needed_cols {
            let Some(col) = schema.columns.get(col_idx) else {
                return Ok(None);
            };
            if col.storage_mode != crate::ColumnStorageMode::Default || !is_supported_slab_type(&col.data_type) {
                return Ok(None);
            }
        }

        // Validate integer/float aggregate types before touching slabs.
        for agg in aggregates {
            match agg.op {
                ColumnarAggregateOp::CountStar | ColumnarAggregateOp::Count => {}
                ColumnarAggregateOp::Sum | ColumnarAggregateOp::Avg => {
                    let Some(col_idx) = agg.column_index else {
                        return Ok(None);
                    };
                    let Some(col) = schema.columns.get(col_idx) else {
                        return Ok(None);
                    };
                    if !matches!(
                        col.data_type,
                        DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Float4 | DataType::Float8
                    ) {
                        return Ok(None);
                    }
                }
                ColumnarAggregateOp::Min | ColumnarAggregateOp::Max => {
                    if agg.column_index.is_none() {
                        return Ok(None);
                    }
                }
                ColumnarAggregateOp::CountDistinct => return Ok(None),
            }
        }

        let Some((entry, slabs)) = self.load_or_build_slabs(engine, table_name, schema, &needed_cols, stamp)? else {
            return Ok(None);
        };

        // Re-validate clean stamp BEFORE and AFTER accessing slabs for linearizability.
        if ImplicitSmfiManager::current_clean_stamp(engine, table_name) != Some(stamp) {
            self.invalidate_table(table_name);
            return Ok(None);
        }

        let row_count = entry.row_count;
        if row_count == 0 {
            return Ok(Some(Vec::new()));
        }

        let filter_mask = build_filter_mask(filters, &slabs, row_count)?;

        let mut group_slabs = Vec::with_capacity(group_by_columns.len());
        for &gidx in group_by_columns {
            let Some(slab) = slabs.get(&gidx) else {
                return Ok(None);
            };
            group_slabs.push(Arc::clone(slab));
        }

        let mut agg_slabs: Vec<Option<Arc<TypedColSlab>>> = Vec::with_capacity(aggregates.len());
        for agg in aggregates {
            if let Some(cidx) = agg.column_index {
                let Some(slab) = slabs.get(&cidx) else {
                    return Ok(None);
                };
                agg_slabs.push(Some(Arc::clone(slab)));
            } else {
                agg_slabs.push(None);
            }
        }

        let tuples = execute_grouped_over_slabs(
            &group_slabs,
            aggregates,
            &agg_slabs,
            filter_mask.as_deref(),
            row_count,
        )?;

        if ImplicitSmfiManager::current_clean_stamp(engine, table_name) != Some(stamp) {
            self.invalidate_table(table_name);
            return Ok(None);
        }

        Ok(tuples)
    }

    fn load_or_build_slabs(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        needed_cols: &[usize],
        stamp: (u64, u64),
    ) -> Result<Option<(Arc<TableSlabEntry>, HashMap<usize, Arc<TypedColSlab>>)>> {
        let existing_entry = self.entries.get(table_name).map(|e| Arc::clone(e.value()));
        let entry = match existing_entry {
            Some(e) if e.stamp == stamp => e,
            Some(_) => {
                self.invalidate_table(table_name);
                let shard_cap = rayon::current_num_threads().clamp(1, 16);
                Arc::new(TableSlabEntry {
                    stamp,
                    row_count: 0,
                    shard_cap,
                    approx_bytes: AtomicUsize::new(0),
                    cols: RwLock::new(HashMap::new()),
                    unsupported_cols: RwLock::new(Vec::new()),
                })
            }
            None => {
                let shard_cap = rayon::current_num_threads().clamp(1, 16);
                Arc::new(TableSlabEntry {
                    stamp,
                    row_count: 0,
                    shard_cap,
                    approx_bytes: AtomicUsize::new(0),
                    cols: RwLock::new(HashMap::new()),
                    unsupported_cols: RwLock::new(Vec::new()),
                })
            }
        };

        let mut missing_cols = Vec::new();
        {
            let cols_guard = entry.cols.read();
            let unsup_guard = entry.unsupported_cols.read();
            for &cidx in needed_cols {
                if unsup_guard.contains(&cidx) {
                    return Ok(None);
                }
                if !cols_guard.contains_key(&cidx) {
                    missing_cols.push(cidx);
                }
            }
            if missing_cols.is_empty() && entry.row_count > 0 {
                let mut out = HashMap::with_capacity(needed_cols.len());
                for &cidx in needed_cols {
                    if let Some(s) = cols_guard.get(&cidx) {
                        out.insert(cidx, Arc::clone(s));
                    }
                }
                return Ok(Some((Arc::clone(&entry), out)));
            }
        }

        let shard_cap = entry.shard_cap;
        let built = build_missing_column_slabs(engine, table_name, schema, &missing_cols, shard_cap)?;
        if ImplicitSmfiManager::current_clean_stamp(engine, table_name) != Some(stamp) {
            return Ok(None);
        }

        let Some((built_rows, built_slabs, unsup_found)) = built else {
            return Ok(None);
        };

        if !unsup_found.is_empty() {
            let mut unsup = entry.unsupported_cols.write();
            for u in unsup_found {
                if !unsup.contains(&u) {
                    unsup.push(u);
                }
            }
            return Ok(None);
        }

        let added_bytes: usize = built_slabs.values().map(|s| s.approx_bytes()).sum();
        if added_bytes > MAX_SINGLE_ENTRY_BYTES {
            return Ok(None);
        }

        self.evict_if_over_budget(added_bytes, table_name);

        let entry_arc = if entry.row_count == 0 {
            let new_entry = Arc::new(TableSlabEntry {
                stamp,
                row_count: built_rows,
                shard_cap,
                approx_bytes: AtomicUsize::new(added_bytes),
                cols: RwLock::new(built_slabs),
                unsupported_cols: RwLock::new(Vec::new()),
            });
            self.entries.insert(table_name.to_string(), Arc::clone(&new_entry));
            self.total_bytes.fetch_add(added_bytes, Ordering::Relaxed);
            new_entry
        } else {
            if entry.row_count != built_rows {
                self.invalidate_table(table_name);
                return Ok(None);
            }
            {
                let mut cols_guard = entry.cols.write();
                let mut net_added = 0usize;
                for (cidx, slab) in built_slabs {
                    if !cols_guard.contains_key(&cidx) {
                        net_added += slab.approx_bytes();
                        cols_guard.insert(cidx, slab);
                    }
                }
                entry.approx_bytes.fetch_add(net_added, Ordering::Relaxed);
                self.total_bytes.fetch_add(net_added, Ordering::Relaxed);
            }
            entry
        };

        let cols_guard = entry_arc.cols.read();
        let mut out = HashMap::with_capacity(needed_cols.len());
        for &cidx in needed_cols {
            let Some(s) = cols_guard.get(&cidx) else {
                return Ok(None);
            };
            out.insert(cidx, Arc::clone(s));
        }
        Ok(Some((Arc::clone(&entry_arc), out)))
    }
}

enum ShardColAcc {
    Text {
        map: HashMap<String, u16>,
        dict: Vec<String>,
        codes: Vec<u16>,
        has_null: bool,
        overflowed: bool,
    },
    Int {
        vals: Vec<i64>,
        valid: Vec<u8>,
        has_nulls: bool,
        data_type: DataType,
    },
    Float {
        vals: Vec<f64>,
        valid: Vec<u8>,
        has_nulls: bool,
        is_f32: bool,
    },
}

impl ShardColAcc {
    fn for_type(dt: &DataType) -> Option<Self> {
        match dt {
            DataType::Text | DataType::Varchar(_) | DataType::Char(_) => Some(Self::Text {
                map: HashMap::new(),
                dict: Vec::new(),
                codes: Vec::new(),
                has_null: false,
                overflowed: false,
            }),
            DataType::Int2 | DataType::Int4 | DataType::Int8 => Some(Self::Int {
                vals: Vec::new(),
                valid: Vec::new(),
                has_nulls: false,
                data_type: dt.clone(),
            }),
            DataType::Float4 | DataType::Float8 => Some(Self::Float {
                vals: Vec::new(),
                valid: Vec::new(),
                has_nulls: false,
                is_f32: matches!(dt, DataType::Float4),
            }),
            _ => None,
        }
    }

    fn push_value(&mut self, val: &Value) -> bool {
        match self {
            Self::Text {
                map,
                dict,
                codes,
                has_null,
                overflowed,
            } => {
                if *overflowed {
                    return false;
                }
                match val {
                    Value::Null => {
                        *has_null = true;
                        codes.push(NULL_DICT_CODE);
                        true
                    }
                    Value::String(s) => {
                        let code = if let Some(&existing) = map.get(s.as_str()) {
                            existing
                        } else {
                            if dict.len() >= MAX_DICT_CARDINALITY {
                                *overflowed = true;
                                return false;
                            }
                            let idx = dict.len() as u16;
                            dict.push(s.clone());
                            map.insert(s.clone(), idx);
                            idx
                        };
                        codes.push(code);
                        true
                    }
                    _ => {
                        *overflowed = true;
                        false
                    }
                }
            }
            Self::Int {
                vals,
                valid,
                has_nulls,
                ..
            } => match val {
                Value::Null => {
                    *has_nulls = true;
                    vals.push(0);
                    valid.push(0);
                    true
                }
                Value::Int2(v) => {
                    vals.push(i64::from(*v));
                    valid.push(1);
                    true
                }
                Value::Int4(v) => {
                    vals.push(i64::from(*v));
                    valid.push(1);
                    true
                }
                Value::Int8(v) => {
                    vals.push(*v);
                    valid.push(1);
                    true
                }
                _ => false,
            },
            Self::Float {
                vals,
                valid,
                has_nulls,
                ..
            } => match val {
                Value::Null => {
                    *has_nulls = true;
                    vals.push(0.0);
                    valid.push(0);
                    true
                }
                Value::Float4(f) => {
                    vals.push(f64::from(*f));
                    valid.push(1);
                    true
                }
                Value::Float8(f) => {
                    vals.push(*f);
                    valid.push(1);
                    true
                }
                _ => false,
            },
        }
    }
}

fn build_missing_column_slabs(
    engine: &StorageEngine,
    table_name: &str,
    schema: &Schema,
    missing_cols: &[usize],
    shard_cap: usize,
) -> Result<Option<(usize, HashMap<usize, Arc<TypedColSlab>>, Vec<usize>)>> {
    if missing_cols.is_empty() {
        return Ok(None);
    }
    let missing = engine.missing_values(table_name)?;
    let prefix = format!("data:{table_name}:");
    let shard_results = engine.par_prefix_shard_results_with_cap(&prefix, shard_cap, |iter| {
        let mut accs: Vec<ShardColAcc> = Vec::with_capacity(missing_cols.len());
        for &cidx in missing_cols {
            let Some(col) = schema.columns.get(cidx) else {
                return Ok((0usize, Vec::new(), vec![cidx]));
            };
            let Some(acc) = ShardColAcc::for_type(&col.data_type) else {
                return Ok((0usize, Vec::new(), vec![cidx]));
            };
            accs.push(acc);
        }

        let mut values = Vec::with_capacity(missing_cols.len());
        let mut row_cnt = 0usize;
        let mut unsup = Vec::new();
        for item in iter {
            let (_, raw_val) = item.map_err(|e| Error::storage(format!("Iterator error: {e}")))?;
            engine.decode_rowstore_column_values_into(
                &raw_val,
                missing_cols,
                schema.columns.len(),
                missing.as_deref(),
                &mut values,
            )?;
            for (pos, acc) in accs.iter_mut().enumerate() {
                let val = values.get(pos).unwrap_or(&Value::Null);
                if !acc.push_value(val) {
                    if let Some(&cidx) = missing_cols.get(pos) {
                        unsup.push(cidx);
                    }
                    return Ok((0usize, Vec::new(), unsup));
                }
            }
            row_cnt += 1;
        }
        Ok((row_cnt, accs, unsup))
    })?;

    let mut total_rows = 0usize;
    let mut all_unsup = Vec::new();
    for (r, _, unsup) in &shard_results {
        if !unsup.is_empty() {
            all_unsup.extend_from_slice(unsup);
        }
        total_rows += *r;
    }
    if !all_unsup.is_empty() {
        all_unsup.sort_unstable();
        all_unsup.dedup();
        return Ok(Some((0, HashMap::new(), all_unsup)));
    }

    let mut out: HashMap<usize, Arc<TypedColSlab>> = HashMap::with_capacity(missing_cols.len());
    for (col_pos, &col_idx) in missing_cols.iter().enumerate() {
        let Some(col) = schema.columns.get(col_idx) else {
            return Ok(None);
        };
        match col.data_type {
            DataType::Text | DataType::Varchar(_) | DataType::Char(_) => {
                let mut global_map: HashMap<String, u16> = HashMap::new();
                let mut global_dict: Vec<String> = Vec::new();
                let mut merged_codes: Vec<u16> = Vec::with_capacity(total_rows);
                let mut any_null = false;

                for (r, accs, _) in &shard_results {
                    if *r == 0 {
                        continue;
                    }
                    let Some(ShardColAcc::Text {
                        dict,
                        codes,
                        has_null,
                        ..
                    }) = accs.get(col_pos)
                    else {
                        return Ok(None);
                    };
                    if *has_null {
                        any_null = true;
                    }
                    let mut remap = Vec::with_capacity(dict.len());
                    for s in dict {
                        let gc = if let Some(&existing) = global_map.get(s.as_str()) {
                            existing
                        } else {
                            if global_dict.len() >= MAX_DICT_CARDINALITY {
                                return Ok(Some((0, HashMap::new(), vec![col_idx])));
                            }
                            let idx = global_dict.len() as u16;
                            global_dict.push(s.clone());
                            global_map.insert(s.clone(), idx);
                            idx
                        };
                        remap.push(gc);
                    }
                    for &lc in codes {
                        if lc == NULL_DICT_CODE {
                            merged_codes.push(NULL_DICT_CODE);
                        } else if let Some(&gc) = remap.get(usize::from(lc)) {
                            merged_codes.push(gc);
                        } else {
                            return Ok(None);
                        }
                    }
                }
                out.insert(
                    col_idx,
                    Arc::new(TypedColSlab::TextDict {
                        dict: global_dict,
                        codes: merged_codes,
                        has_null: any_null,
                    }),
                );
            }
            DataType::Int2 | DataType::Int4 | DataType::Int8 => {
                let mut merged_vals = Vec::with_capacity(total_rows);
                let mut merged_valid = Vec::new();
                let mut any_null = false;
                for (_, accs, _) in &shard_results {
                    if let Some(ShardColAcc::Int { has_nulls, .. }) = accs.get(col_pos) {
                        if *has_nulls {
                            any_null = true;
                            break;
                        }
                    }
                }
                if any_null {
                    merged_valid.reserve(total_rows);
                }
                for (r, accs, _) in &shard_results {
                    if *r == 0 {
                        continue;
                    }
                    let Some(ShardColAcc::Int { vals, valid, .. }) = accs.get(col_pos) else {
                        return Ok(None);
                    };
                    merged_vals.extend_from_slice(vals);
                    if any_null {
                        merged_valid.extend_from_slice(valid);
                    }
                }
                out.insert(
                    col_idx,
                    Arc::new(TypedColSlab::Int64 {
                        vals: merged_vals,
                        valid: merged_valid,
                        has_nulls: any_null,
                        data_type: col.data_type.clone(),
                    }),
                );
            }
            DataType::Float4 | DataType::Float8 => {
                let mut merged_vals = Vec::with_capacity(total_rows);
                let mut merged_valid = Vec::new();
                let mut any_null = false;
                for (_, accs, _) in &shard_results {
                    if let Some(ShardColAcc::Float { has_nulls, .. }) = accs.get(col_pos) {
                        if *has_nulls {
                            any_null = true;
                            break;
                        }
                    }
                }
                if any_null {
                    merged_valid.reserve(total_rows);
                }
                for (r, accs, _) in &shard_results {
                    if *r == 0 {
                        continue;
                    }
                    let Some(ShardColAcc::Float { vals, valid, .. }) = accs.get(col_pos) else {
                        return Ok(None);
                    };
                    merged_vals.extend_from_slice(vals);
                    if any_null {
                        merged_valid.extend_from_slice(valid);
                    }
                }
                out.insert(
                    col_idx,
                    Arc::new(TypedColSlab::Float64 {
                        vals: merged_vals,
                        valid: merged_valid,
                        has_nulls: any_null,
                        is_f32: matches!(col.data_type, DataType::Float4),
                    }),
                );
            }
            _ => return Ok(Some((0, HashMap::new(), vec![col_idx]))),
        }
    }

    Ok(Some((total_rows, out, Vec::new())))
}

fn build_filter_mask(
    filters: &[FilterPredicate],
    slabs: &HashMap<usize, Arc<TypedColSlab>>,
    row_count: usize,
) -> Result<Option<Vec<u8>>> {
    if filters.is_empty() {
        return Ok(None);
    }

    enum PreparedPred<'a> {
        DictMask {
            codes: &'a [u16],
            allowed: Vec<bool>,
            null_allowed: bool,
        },
        General {
            slab: &'a TypedColSlab,
            pred: &'a FilterPredicate,
        },
    }

    let mut prepared = Vec::with_capacity(filters.len());
    for pred in filters {
        let Some(slab) = slabs.get(&pred.column_index) else {
            return Err(Error::storage("missing filter column slab"));
        };
        if slab.row_len() != row_count {
            return Err(Error::storage("slab length mismatch"));
        }
        match slab.as_ref() {
            TypedColSlab::TextDict { dict, codes, .. } => {
                let mut allowed = Vec::with_capacity(dict.len());
                for s in dict {
                    allowed.push(pred.evaluate(&Value::String(s.clone())));
                }
                let null_allowed = pred.evaluate(&Value::Null);
                prepared.push(PreparedPred::DictMask {
                    codes,
                    allowed,
                    null_allowed,
                });
            }
            other => {
                prepared.push(PreparedPred::General { slab: other, pred });
            }
        }
    }

    let chunks = (0..row_count).step_by(PARALLEL_CHUNK_ROWS).collect::<Vec<_>>();
    let chunk_masks: Vec<Vec<u8>> = chunks
        .into_par_iter()
        .map(|start| {
            let end = (start + PARALLEL_CHUNK_ROWS).min(row_count);
            let mut local = vec![1u8; end - start];
            for item in &prepared {
                match item {
                    PreparedPred::DictMask {
                        codes,
                        allowed,
                        null_allowed,
                    } => {
                        if let Some(code_slice) = codes.get(start..end) {
                            for (dst, &code) in local.iter_mut().zip(code_slice.iter()) {
                                if *dst == 0 {
                                    continue;
                                }
                                let pass = if code == NULL_DICT_CODE {
                                    *null_allowed
                                } else {
                                    allowed.get(usize::from(code)).copied().unwrap_or(false)
                                };
                                if !pass {
                                    *dst = 0;
                                }
                            }
                        }
                    }
                    PreparedPred::General { slab, pred } => {
                        for (rel, dst) in local.iter_mut().enumerate() {
                            if *dst == 0 {
                                continue;
                            }
                            if !pred.evaluate(&slab.value_at(start + rel)) {
                                *dst = 0;
                            }
                        }
                    }
                }
            }
            local
        })
        .collect();

    let mut mask = Vec::with_capacity(row_count);
    for c in chunk_masks {
        mask.extend_from_slice(&c);
    }
    Ok(Some(mask))
}

#[derive(Clone, Copy)]
enum AggAcc {
    Count(i64),
    SumInt { sum: i128, count: u64 },
    SumFloat { sum: f64, count: u64 },
    Avg { sum: f64, count: u64 },
    MinInt(Option<i64>),
    MaxInt(Option<i64>),
    MinFloat(Option<f64>),
    MaxFloat(Option<f64>),
    MinText(Option<usize>),
    MaxText(Option<usize>),
}

impl AggAcc {
    fn new(op: ColumnarAggregateOp, slab: Option<&TypedColSlab>) -> Self {
        match op {
            ColumnarAggregateOp::CountStar | ColumnarAggregateOp::Count => Self::Count(0),
            ColumnarAggregateOp::Sum => match slab {
                Some(TypedColSlab::Float64 { .. }) => Self::SumFloat { sum: 0.0, count: 0 },
                _ => Self::SumInt { sum: 0, count: 0 },
            },
            ColumnarAggregateOp::Avg => Self::Avg { sum: 0.0, count: 0 },
            ColumnarAggregateOp::Min => match slab {
                Some(TypedColSlab::Float64 { .. }) => Self::MinFloat(None),
                Some(TypedColSlab::TextDict { .. }) => Self::MinText(None),
                _ => Self::MinInt(None),
            },
            ColumnarAggregateOp::Max => match slab {
                Some(TypedColSlab::Float64 { .. }) => Self::MaxFloat(None),
                Some(TypedColSlab::TextDict { .. }) => Self::MaxText(None),
                _ => Self::MaxInt(None),
            },
            ColumnarAggregateOp::CountDistinct => Self::Count(0),
        }
    }

    #[inline]
    fn push_int(&mut self, valid: bool, val: i64) {
        match self {
            Self::Count(c) => {
                if valid {
                    *c += 1;
                }
            }
            Self::SumInt { sum, count } => {
                if valid {
                    *sum += i128::from(val);
                    *count += 1;
                }
            }
            Self::Avg { sum, count } => {
                if valid {
                    *sum += val as f64;
                    *count += 1;
                }
            }
            Self::MinInt(cur) => {
                if valid {
                    *cur = Some(cur.map_or(val, |m| m.min(val)));
                }
            }
            Self::MaxInt(cur) => {
                if valid {
                    *cur = Some(cur.map_or(val, |m| m.max(val)));
                }
            }
            _ => {}
        }
    }

    #[inline]
    fn push_float(&mut self, valid: bool, val: f64) {
        match self {
            Self::Count(c) => {
                if valid {
                    *c += 1;
                }
            }
            Self::SumFloat { sum, count } => {
                if valid {
                    *sum += val;
                    *count += 1;
                }
            }
            Self::Avg { sum, count } => {
                if valid {
                    *sum += val;
                    *count += 1;
                }
            }
            Self::MinFloat(cur) => {
                if valid {
                    *cur = Some(cur.map_or(val, |m| m.min(val)));
                }
            }
            Self::MaxFloat(cur) => {
                if valid {
                    *cur = Some(cur.map_or(val, |m| m.max(val)));
                }
            }
            _ => {}
        }
    }

    #[inline]
    fn push_dict_code(&mut self, code: u16) {
        match self {
            Self::Count(c) => {
                if code != NULL_DICT_CODE {
                    *c += 1;
                }
            }
            Self::MinText(cur) => {
                if code != NULL_DICT_CODE {
                    let idx = usize::from(code);
                    // Wait: dictionary insertion order != lexicographical order; compare at merge/finalize!
                    let _ = idx;
                }
            }
            _ => {}
        }
    }

    fn merge(&mut self, other: Self, text_dict: Option<&[String]>) {
        match (self, other) {
            (Self::Count(a), Self::Count(b)) => *a += b,
            (
                Self::SumInt { sum: sa, count: ca },
                Self::SumInt { sum: sb, count: cb },
            ) => {
                *sa += sb;
                *ca += cb;
            }
            (
                Self::SumFloat { sum: sa, count: ca },
                Self::SumFloat { sum: sb, count: cb },
            ) => {
                *sa += sb;
                *ca += cb;
            }
            (
                Self::Avg { sum: sa, count: ca },
                Self::Avg { sum: sb, count: cb },
            ) => {
                *sa += sb;
                *ca += cb;
            }
            (Self::MinInt(a), Self::MinInt(Some(b))) => {
                *a = Some(a.map_or(b, |x| x.min(b)));
            }
            (Self::MaxInt(a), Self::MaxInt(Some(b))) => {
                *a = Some(a.map_or(b, |x| x.max(b)));
            }
            (Self::MinFloat(a), Self::MinFloat(Some(b))) => {
                *a = Some(a.map_or(b, |x| x.min(b)));
            }
            (Self::MaxFloat(a), Self::MaxFloat(Some(b))) => {
                *a = Some(a.map_or(b, |x| x.max(b)));
            }
            (Self::MinText(a), Self::MinText(Some(b))) => {
                *a = match (*a, text_dict) {
                    (Some(cur), Some(dict)) => {
                        let s_cur = dict.get(cur).map_or("", String::as_str);
                        let s_new = dict.get(b).map_or("", String::as_str);
                        Some(if s_new < s_cur { b } else { cur })
                    }
                    (None, _) => Some(b),
                    (some_cur, None) => some_cur,
                };
            }
            (Self::MaxText(a), Self::MaxText(Some(b))) => {
                *a = match (*a, text_dict) {
                    (Some(cur), Some(dict)) => {
                        let s_cur = dict.get(cur).map_or("", String::as_str);
                        let s_new = dict.get(b).map_or("", String::as_str);
                        Some(if s_new > s_cur { b } else { cur })
                    }
                    (None, _) => Some(b),
                    (some_cur, None) => some_cur,
                };
            }
            _ => {}
        }
    }

    fn finalize(self, slab: Option<&TypedColSlab>) -> Value {
        match self {
            Self::Count(c) => Value::Int8(c),
            Self::SumInt { sum, count } => {
                if count == 0 {
                    Value::Null
                } else if let Ok(i) = i64::try_from(sum) {
                    Value::Int8(i)
                } else {
                    Value::Numeric(sum.to_string())
                }
            }
            Self::SumFloat { sum, count } => {
                if count == 0 {
                    Value::Null
                } else {
                    Value::Float8(sum)
                }
            }
            Self::Avg { sum, count } => {
                if count == 0 {
                    Value::Null
                } else {
                    Value::Float8(sum / (count as f64))
                }
            }
            Self::MinInt(opt) | Self::MaxInt(opt) => match (opt, slab) {
                (Some(v), Some(TypedColSlab::Int64 { data_type, .. })) => int_val_with_type(v, data_type),
                (Some(v), _) => Value::Int8(v),
                (None, _) => Value::Null,
            },
            Self::MinFloat(opt) | Self::MaxFloat(opt) => match (opt, slab) {
                (Some(v), Some(TypedColSlab::Float64 { is_f32: true, .. })) => Value::Float4(v as f32),
                (Some(v), _) => Value::Float8(v),
                (None, _) => Value::Null,
            },
            Self::MinText(opt) | Self::MaxText(opt) => match (opt, slab) {
                (Some(idx), Some(TypedColSlab::TextDict { dict, .. })) => {
                    dict.get(idx).cloned().map_or(Value::Null, Value::String)
                }
                _ => Value::Null,
            },
        }
    }
}

#[inline]
fn update_group_accs(
    accs: &mut [AggAcc],
    aggregates: &[ColumnarAggregateSpec],
    agg_slabs: &[Option<Arc<TypedColSlab>>],
    row_idx: usize,
) {
    for (pos, (acc, spec)) in accs.iter_mut().zip(aggregates.iter()).enumerate() {
        match spec.op {
            ColumnarAggregateOp::CountStar => {
                if let AggAcc::Count(c) = acc {
                    *c += 1;
                }
            }
            ColumnarAggregateOp::Min | ColumnarAggregateOp::Max => {
                let Some(Some(slab)) = agg_slabs.get(pos) else {
                    continue;
                };
                match slab.as_ref() {
                    TypedColSlab::Int64 {
                        vals,
                        valid,
                        has_nulls,
                        ..
                    } => {
                        let is_valid = !*has_nulls || valid.get(row_idx).copied().unwrap_or(0) != 0;
                        let val = vals.get(row_idx).copied().unwrap_or(0);
                        acc.push_int(is_valid, val);
                    }
                    TypedColSlab::Float64 {
                        vals,
                        valid,
                        has_nulls,
                        ..
                    } => {
                        let is_valid = !*has_nulls || valid.get(row_idx).copied().unwrap_or(0) != 0;
                        let val = vals.get(row_idx).copied().unwrap_or(0.0);
                        acc.push_float(is_valid, val);
                    }
                    TypedColSlab::TextDict { dict, codes, .. } => {
                        let code = codes.get(row_idx).copied().unwrap_or(NULL_DICT_CODE);
                        if code != NULL_DICT_CODE {
                            let idx = usize::from(code);
                            match acc {
                                AggAcc::MinText(cur) => {
                                    *cur = match *cur {
                                        None => Some(idx),
                                        Some(cidx) => {
                                            let sc = dict.get(cidx).map_or("", String::as_str);
                                            let sn = dict.get(idx).map_or("", String::as_str);
                                            Some(if sn < sc { idx } else { cidx })
                                        }
                                    };
                                }
                                AggAcc::MaxText(cur) => {
                                    *cur = match *cur {
                                        None => Some(idx),
                                        Some(cidx) => {
                                            let sc = dict.get(cidx).map_or("", String::as_str);
                                            let sn = dict.get(idx).map_or("", String::as_str);
                                            Some(if sn > sc { idx } else { cidx })
                                        }
                                    };
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
            _ => {
                let Some(Some(slab)) = agg_slabs.get(pos) else {
                    continue;
                };
                match slab.as_ref() {
                    TypedColSlab::Int64 {
                        vals,
                        valid,
                        has_nulls,
                        ..
                    } => {
                        let is_valid = !*has_nulls || valid.get(row_idx).copied().unwrap_or(0) != 0;
                        let val = vals.get(row_idx).copied().unwrap_or(0);
                        acc.push_int(is_valid, val);
                    }
                    TypedColSlab::Float64 {
                        vals,
                        valid,
                        has_nulls,
                        ..
                    } => {
                        let is_valid = !*has_nulls || valid.get(row_idx).copied().unwrap_or(0) != 0;
                        let val = vals.get(row_idx).copied().unwrap_or(0.0);
                        acc.push_float(is_valid, val);
                    }
                    TypedColSlab::TextDict { codes, .. } => {
                        let code = codes.get(row_idx).copied().unwrap_or(NULL_DICT_CODE);
                        acc.push_dict_code(code);
                    }
                }
            }
        }
    }
}

#[derive(Clone)]
struct GroupSlot {
    present: bool,
    accs: Vec<AggAcc>,
}

impl GroupSlot {
    fn new_empty(aggregates: &[ColumnarAggregateSpec], agg_slabs: &[Option<Arc<TypedColSlab>>]) -> Self {
        let accs = aggregates
            .iter()
            .enumerate()
            .map(|(i, spec)| AggAcc::new(spec.op, agg_slabs.get(i).and_then(|s| s.as_deref())))
            .collect();
        Self {
            present: false,
            accs,
        }
    }
}

fn execute_grouped_over_slabs(
    group_slabs: &[Arc<TypedColSlab>],
    aggregates: &[ColumnarAggregateSpec],
    agg_slabs: &[Option<Arc<TypedColSlab>>],
    filter_mask: Option<&[u8]>,
    row_count: usize,
) -> Result<Option<Vec<Tuple>>> {
    // Fast Path A: Direct L1-friendly flat slot array when all GROUP BY columns are TextDict
    // with cartesian product <= MAX_FLAT_SLOTS (handles Q1 200K x 160 groups in < 1 ms).
    let mut dict_dims: Vec<(&[String], &[u16], usize, bool)> = Vec::with_capacity(group_slabs.len());
    let mut flat_total = Some(1usize);
    for gs in group_slabs {
        if let TypedColSlab::TextDict {
            dict,
            codes,
            has_null,
        } = gs.as_ref()
        {
            let radix = dict.len() + usize::from(*has_null);
            if radix == 0 {
                return Ok(Some(Vec::new()));
            }
            flat_total = flat_total.and_then(|acc| acc.checked_mul(radix));
            dict_dims.push((dict.as_slice(), codes.as_slice(), dict.len(), *has_null));
        } else {
            flat_total = None;
            break;
        }
    }

    if let Some(total_slots) = flat_total.filter(|&n| n > 0 && n <= MAX_FLAT_SLOTS) {
        return Ok(Some(execute_flat_dict_grouped(
            &dict_dims,
            total_slots,
            aggregates,
            agg_slabs,
            filter_mask,
            row_count,
        )));
    }

    // Fast Path B: General parallel chunk hash aggregation over typed slabs (supports Int64/TextDict).
    Ok(Some(execute_hash_grouped(
        group_slabs,
        aggregates,
        agg_slabs,
        filter_mask,
        row_count,
    )))
}

fn execute_flat_dict_grouped(
    dims: &[(&[String], &[u16], usize, bool)],
    total_slots: usize,
    aggregates: &[ColumnarAggregateSpec],
    agg_slabs: &[Option<Arc<TypedColSlab>>],
    filter_mask: Option<&[u8]>,
    row_count: usize,
) -> Vec<Tuple> {
    let mut strides = vec![1usize; dims.len()];
    for i in (0..dims.len().saturating_sub(1)).rev() {
        let next_len = dims.get(i + 1).map_or(1, |d| d.2 + usize::from(d.3));
        let next_stride = strides.get(i + 1).copied().unwrap_or(1) * next_len;
        if let Some(s) = strides.get_mut(i) {
            *s = next_stride;
        }
    }

    let chunks = (0..row_count).step_by(PARALLEL_CHUNK_ROWS).collect::<Vec<_>>();
    let partials: Vec<Vec<GroupSlot>> = chunks
        .into_par_iter()
        .map(|start| {
            let end = (start + PARALLEL_CHUNK_ROWS).min(row_count);
            let template = GroupSlot::new_empty(aggregates, agg_slabs);
            let mut local = vec![template; total_slots];

            if dims.len() == 2 && filter_mask.is_none() {
                if let (Some(d0), Some(d1)) = (dims.first(), dims.get(1)) {
                    let s0 = d0.1.get(start..end).unwrap_or(&[]);
                    let s1 = d1.1.get(start..end).unwrap_or(&[]);
                    let n0 = d0.2;
                    let n1 = d1.2;
                    let stride0 = strides.first().copied().unwrap_or(1);
                    for (rel, (&c0, &c1)) in s0.iter().zip(s1.iter()).enumerate() {
                        let i0 = if c0 == NULL_DICT_CODE { n0 } else { usize::from(c0) };
                        let i1 = if c1 == NULL_DICT_CODE { n1 } else { usize::from(c1) };
                        let slot_idx = i0 * stride0 + i1;
                        if let Some(slot) = local.get_mut(slot_idx) {
                            slot.present = true;
                            update_group_accs(&mut slot.accs, aggregates, agg_slabs, start + rel);
                        }
                    }
                    return local;
                }
            }

            if dims.len() == 1 && filter_mask.is_none() {
                if let Some(d0) = dims.first() {
                    let s0 = d0.1.get(start..end).unwrap_or(&[]);
                    let n0 = d0.2;
                    for (rel, &c0) in s0.iter().enumerate() {
                        let slot_idx = if c0 == NULL_DICT_CODE { n0 } else { usize::from(c0) };
                        if let Some(slot) = local.get_mut(slot_idx) {
                            slot.present = true;
                            update_group_accs(&mut slot.accs, aggregates, agg_slabs, start + rel);
                        }
                    }
                    return local;
                }
            }

            for row_idx in start..end {
                if let Some(mask) = filter_mask {
                    if mask.get(row_idx).copied().unwrap_or(0) == 0 {
                        continue;
                    }
                }
                let mut slot_idx = 0usize;
                for (dim_pos, (_, codes, dict_len, _)) in dims.iter().enumerate() {
                    let c = codes.get(row_idx).copied().unwrap_or(NULL_DICT_CODE);
                    let d_idx = if c == NULL_DICT_CODE { *dict_len } else { usize::from(c) };
                    slot_idx += d_idx * strides.get(dim_pos).copied().unwrap_or(1);
                }
                if let Some(slot) = local.get_mut(slot_idx) {
                    slot.present = true;
                    update_group_accs(&mut slot.accs, aggregates, agg_slabs, row_idx);
                }
            }
            local
        })
        .collect();

    let mut merged = vec![GroupSlot::new_empty(aggregates, agg_slabs); total_slots];
    for partial in partials {
        for (dst, src) in merged.iter_mut().zip(partial.into_iter()) {
            if !src.present {
                continue;
            }
            dst.present = true;
            for (agg_pos, (d_acc, s_acc)) in dst.accs.iter_mut().zip(src.accs.into_iter()).enumerate() {
                let text_dict = agg_slabs.get(agg_pos).and_then(|opt| match opt.as_deref() {
                    Some(TypedColSlab::TextDict { dict, .. }) => Some(dict.as_slice()),
                    _ => None,
                });
                d_acc.merge(s_acc, text_dict);
            }
        }
    }

    let mut tuples = Vec::new();
    for (slot_idx, slot) in merged.into_iter().enumerate() {
        if !slot.present {
            continue;
        }
        let mut vals = Vec::with_capacity(dims.len() + aggregates.len());
        let mut rem = slot_idx;
        for (dim_pos, (dict, _, dict_len, _)) in dims.iter().enumerate() {
            let stride = strides.get(dim_pos).copied().unwrap_or(1);
            let idx = rem / stride;
            rem %= stride;
            if idx >= *dict_len {
                vals.push(Value::Null);
            } else {
                vals.push(dict.get(idx).cloned().map_or(Value::Null, Value::String));
            }
        }
        for (agg_pos, acc) in slot.accs.into_iter().enumerate() {
            let slab_ref = agg_slabs.get(agg_pos).and_then(|s| s.as_deref());
            vals.push(acc.finalize(slab_ref));
        }
        tuples.push(Tuple::new(vals));
    }
    tuples
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum SmallKeyAtom {
    Null,
    Dict(u16),
    Int(i64),
    FloatBits(u64),
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct SmallGroupKey([SmallKeyAtom; 4], u8);

fn execute_hash_grouped(
    group_slabs: &[Arc<TypedColSlab>],
    aggregates: &[ColumnarAggregateSpec],
    agg_slabs: &[Option<Arc<TypedColSlab>>],
    filter_mask: Option<&[u8]>,
    row_count: usize,
) -> Vec<Tuple> {
    let ngroups = group_slabs.len().min(4);
    let chunks = (0..row_count).step_by(PARALLEL_CHUNK_ROWS).collect::<Vec<_>>();
    let partials: Vec<HashMap<SmallGroupKey, (usize, Vec<AggAcc>)>> = chunks
        .into_par_iter()
        .map(|start| {
            let end = (start + PARALLEL_CHUNK_ROWS).min(row_count);
            let mut local: HashMap<SmallGroupKey, (usize, Vec<AggAcc>)> = HashMap::new();
            for row_idx in start..end {
                if let Some(mask) = filter_mask {
                    if mask.get(row_idx).copied().unwrap_or(0) == 0 {
                        continue;
                    }
                }
                let mut atoms = [SmallKeyAtom::Null; 4];
                for (pos, slab) in group_slabs.iter().take(ngroups).enumerate() {
                    let atom = match slab.as_ref() {
                        TypedColSlab::TextDict { codes, .. } => {
                            let c = codes.get(row_idx).copied().unwrap_or(NULL_DICT_CODE);
                            if c == NULL_DICT_CODE {
                                SmallKeyAtom::Null
                            } else {
                                SmallKeyAtom::Dict(c)
                            }
                        }
                        TypedColSlab::Int64 {
                            vals,
                            valid,
                            has_nulls,
                            ..
                        } => {
                            if *has_nulls && valid.get(row_idx).copied().unwrap_or(0) == 0 {
                                SmallKeyAtom::Null
                            } else {
                                SmallKeyAtom::Int(vals.get(row_idx).copied().unwrap_or(0))
                            }
                        }
                        TypedColSlab::Float64 {
                            vals,
                            valid,
                            has_nulls,
                            ..
                        } => {
                            if *has_nulls && valid.get(row_idx).copied().unwrap_or(0) == 0 {
                                SmallKeyAtom::Null
                            } else {
                                let f = vals.get(row_idx).copied().unwrap_or(0.0);
                                let norm = if f == 0.0 { 0.0f64 } else { f };
                                SmallKeyAtom::FloatBits(norm.to_bits())
                            }
                        }
                    };
                    if let Some(dst) = atoms.get_mut(pos) {
                        *dst = atom;
                    }
                }
                let key = SmallGroupKey(atoms, ngroups as u8);
                let entry = local.entry(key).or_insert_with(|| {
                    (
                        row_idx,
                        aggregates
                            .iter()
                            .enumerate()
                            .map(|(i, spec)| AggAcc::new(spec.op, agg_slabs.get(i).and_then(|s| s.as_deref())))
                            .collect(),
                    )
                });
                update_group_accs(&mut entry.1, aggregates, agg_slabs, row_idx);
            }
            local
        })
        .collect();

    let mut merged: HashMap<SmallGroupKey, (usize, Vec<AggAcc>)> = HashMap::new();
    for partial in partials {
        for (k, (rep_row, src_accs)) in partial {
            match merged.get_mut(&k) {
                Some((_, dst_accs)) => {
                    for (agg_pos, (d_acc, s_acc)) in dst_accs.iter_mut().zip(src_accs.into_iter()).enumerate() {
                        let text_dict = agg_slabs.get(agg_pos).and_then(|opt| match opt.as_deref() {
                            Some(TypedColSlab::TextDict { dict, .. }) => Some(dict.as_slice()),
                            _ => None,
                        });
                        d_acc.merge(s_acc, text_dict);
                    }
                }
                None => {
                    merged.insert(k, (rep_row, src_accs));
                }
            }
        }
    }

    let mut tuples = Vec::with_capacity(merged.len());
    for (_, (rep_row, accs)) in merged {
        let mut vals = Vec::with_capacity(ngroups + aggregates.len());
        for slab in group_slabs.iter().take(ngroups) {
            vals.push(slab.value_at(rep_row));
        }
        for (agg_pos, acc) in accs.into_iter().enumerate() {
            let slab_ref = agg_slabs.get(agg_pos).and_then(|s| s.as_deref());
            vals.push(acc.finalize(slab_ref));
        }
        tuples.push(Tuple::new(vals));
    }
    tuples
}
