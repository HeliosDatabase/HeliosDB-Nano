//! Fused index-range + bounded Top-K pushdown (`M5` / windowed `ORDER BY ... LIMIT k`).
//!
//! Avoids cloning full ART keys, scanning/materializing all rows inside a range,
//! and cloning cached `Tuple`s with wide trailing columns (`filler CHAR(84)`).
//! Only the winning `k` rows have their output columns materialized into `Tuple`s.

use std::collections::BinaryHeap;
use std::sync::atomic::Ordering;

use rocksdb::ReadOptions;

use super::art_index::DensePkIntRangeForTopK;
use super::simd_agg::FixedNumericColumnLayout;
use super::{prefix_decode, StorageEngine};
use crate::storage::prefix_decode::DecodedNumericValue;
use crate::{DataType, Result, Schema, Tuple, Value};

#[derive(Clone, Copy, Debug)]
struct RangeTopKItem {
    sort_key: Option<i64>,
    row_id: u64,
    pk_key: Option<i64>,
    asc: bool,
    nulls_first: bool,
}

#[inline]
fn cmp_range_topk_keys(a: Option<i64>, b: Option<i64>, asc: bool, nulls_first: bool) -> std::cmp::Ordering {
    let rank = |v: Option<i64>| -> u8 {
        match (v.is_none(), nulls_first) {
            (true, true) | (false, false) => 0,
            (true, false) | (false, true) => 1,
        }
    };
    rank(a).cmp(&rank(b)).then_with(|| match (a, b) {
        (Some(av), Some(bv)) => {
            if asc {
                av.cmp(&bv)
            } else {
                bv.cmp(&av)
            }
        }
        _ => std::cmp::Ordering::Equal,
    })
}

impl PartialEq for RangeTopKItem {
    fn eq(&self, other: &Self) -> bool {
        self.sort_key == other.sort_key && self.row_id == other.row_id
    }
}

impl Eq for RangeTopKItem {}

impl PartialOrd for RangeTopKItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RangeTopKItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        cmp_range_topk_keys(self.sort_key, other.sort_key, self.asc, self.nulls_first)
            .then_with(|| self.row_id.cmp(&other.row_id))
    }
}

#[inline]
fn write_data_key_into(buf: &mut Vec<u8>, table_name: &str, row_id: u64) {
    buf.clear();
    buf.extend_from_slice(b"data:");
    buf.extend_from_slice(table_name.as_bytes());
    buf.push(b':');
    let mut itoa_buf = itoa::Buffer::new();
    buf.extend_from_slice(itoa_buf.format(row_id).as_bytes());
}

#[inline]
fn int_value_for_type(dt: &DataType, val: i64) -> Option<Value> {
    match dt {
        DataType::Int2 => i16::try_from(val).ok().map(Value::Int2),
        DataType::Int4 => i32::try_from(val).ok().map(Value::Int4),
        DataType::Int8 => Some(Value::Int8(val)),
        _ => None,
    }
}

impl StorageEngine {
    /// Execute a single-column integer Top-K over a bounded ART range (`row_ids`)
    /// using zero-clone `RowCache` probes and a single reusing `DBRawIterator`,
    /// decoding `output_columns` only for the final `k` winners.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn scan_index_range_topk_int_projected_columns(
        &self,
        table_name: &str,
        index_name: &str,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        schema: &Schema,
        output_columns: &[usize],
        sort_column: usize,
        asc: bool,
        nulls_first: Option<bool>,
        k: usize,
    ) -> Result<Option<Vec<Tuple>>> {
        if self.check_table_readable_with_ceiling(table_name)?.is_some() {
            return Ok(None);
        }
        if self.is_branch_active() || k == 0 {
            if k == 0 {
                return Ok(Some(Vec::new()));
            }
            return Ok(None);
        }
        let nulls_first = nulls_first.unwrap_or(!asc);
        let Some(sort_col_meta) = schema.columns.get(sort_column) else {
            return Ok(None);
        };
        if sort_col_meta.storage_mode != crate::ColumnStorageMode::Default
            || !matches!(
                sort_col_meta.data_type,
                DataType::Int2 | DataType::Int4 | DataType::Int8
            )
        {
            return Ok(None);
        }
        let sort_column_type = &sort_col_meta.data_type;
        for &col_idx in output_columns {
            let Some(col) = schema.columns.get(col_idx) else {
                return Ok(None);
            };
            if col.storage_mode != crate::ColumnStorageMode::Default {
                return Ok(None);
            }
        }

        let mut output_decode_columns: Vec<usize> = output_columns
            .iter()
            .copied()
            .filter(|&col| col != sort_column)
            .collect();
        output_decode_columns.sort_unstable();
        output_decode_columns.dedup();

        let mut pk_iter = schema.columns.iter().enumerate().filter(|(_, c)| c.primary_key);
        let single_int_pk = pk_iter.next().and_then(|(idx, col)| {
            (pk_iter.next().is_none() && matches!(col.data_type, DataType::Int2 | DataType::Int4 | DataType::Int8))
                .then_some((idx, col.data_type.clone()))
        });

        let ddl_gen = self.smfi_table_ddl_generation(table_name);
        let registry_epoch_before = self.art_index_manager.registry_epoch();
        let missing = self.missing_values(table_name)?;
        let missing_ref = missing.as_deref();
        // `k` comes from the statement: it bounds the heap, it does not size it.
        let mut heap: BinaryHeap<RangeTopKItem> = BinaryHeap::with_capacity(k.saturating_add(1).min(1024));
        let mut key_buf = Vec::with_capacity(16 + table_name.len() + 20);
        let mut used_smfi_stamp: Option<(u64, u64)> = None;
        let mut used_pk_col: Option<(usize, DataType)> = None;
        let mut used_pk_epoch: Option<(std::sync::Arc<std::sync::atomic::AtomicU64>, u64)> = None;
        let mut used_scanned_index_epoch: Option<(std::sync::Arc<std::sync::atomic::AtomicU64>, u64)> = None;
        let mut used_pre_scan_stamp: Option<(u64, u64)> = None;
        let mut key_from_rows: Option<usize> = None;
        let mut snapshot_opt: Option<rocksdb::SnapshotWithThreadMode<'_, rocksdb::DB>> = None;
        let mut raw_iter: Option<rocksdb::DBRawIteratorWithThreadMode<'_, rocksdb::DB>> = None;

        if let Some((pk_col_idx, ref pk_col_type)) = single_int_pk {
            if let Some(dense_pk_range) = self
                .art_index_manager
                .try_resolve_table_pk_int_range_for_topk(table_name, index_name, lower, upper)
            {
                match dense_pk_range {
                    DensePkIntRangeForTopK::Empty => {
                        if self.smfi_table_ddl_generation(table_name) != ddl_gen
                            || self.art_index_manager.registry_epoch() != registry_epoch_before
                        {
                            return Ok(None);
                        }
                        return Ok(Some(Vec::new()));
                    }
                    DensePkIntRangeForTopK::Affine {
                        start_key,
                        start_row_id,
                        count,
                        built_epoch,
                        epoch_arc,
                    } => {
                        if count == 0 {
                            if self.smfi_table_ddl_generation(table_name) != ddl_gen
                                || self.art_index_manager.registry_epoch() != registry_epoch_before
                                || epoch_arc.load(Ordering::Acquire) != built_epoch
                            {
                                return Ok(None);
                            }
                            return Ok(Some(Vec::new()));
                        }
                        let smfi_decode_columns: Vec<usize> = output_decode_columns
                            .iter()
                            .copied()
                            .filter(|&col| col != pk_col_idx)
                            .collect();
                        if let Some((stamp, acc)) = self.implicit_smfi().get_or_prepare_dense_int_for_topk_with_proj(
                            self,
                            table_name,
                            schema,
                            sort_column,
                            &smfi_decode_columns,
                        ) {
                            if let Some(dense) = acc.dense_int() {
                                let mut any_missing = false;
                                let mut any_bad_pk = false;
                                dense.for_each_int_affine_pk_range(start_row_id, count, |offset, row_id, slot| {
                                    if any_missing || any_bad_pk {
                                        return;
                                    }
                                    let Some(pk_val) =
                                        i64::try_from(offset).ok().and_then(|d| start_key.checked_add(d))
                                    else {
                                        any_bad_pk = true;
                                        return;
                                    };
                                    let sort_key = match slot {
                                        super::implicit_smfi::DenseIntSlot::Int(v) => Some(v),
                                        super::implicit_smfi::DenseIntSlot::Null => None,
                                        super::implicit_smfi::DenseIntSlot::Missing => {
                                            any_missing = true;
                                            return;
                                        }
                                    };
                                    let replace = if heap.len() < k {
                                        true
                                    } else {
                                        heap.peek().is_some_and(|top| {
                                            cmp_range_topk_keys(sort_key, top.sort_key, asc, nulls_first)
                                                == std::cmp::Ordering::Less
                                        })
                                    };
                                    if replace {
                                        if heap.len() >= k {
                                            heap.pop();
                                        }
                                        heap.push(RangeTopKItem {
                                            sort_key,
                                            row_id,
                                            pk_key: Some(pk_val),
                                            asc,
                                            nulls_first,
                                        });
                                    }
                                });
                                if !any_missing
                                    && !any_bad_pk
                                    && epoch_arc.load(Ordering::Acquire) == built_epoch
                                    && super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(self, table_name)
                                        == Some(stamp)
                                {
                                    used_smfi_stamp = Some(stamp);
                                    used_pk_col = Some((pk_col_idx, pk_col_type.clone()));
                                    used_pk_epoch = Some((std::sync::Arc::clone(&epoch_arc), built_epoch));
                                    output_decode_columns = smfi_decode_columns;
                                } else {
                                    heap.clear();
                                }
                            }
                        }
                    }
                    DensePkIntRangeForTopK::Mapped {
                        map,
                        start_key,
                        start_idx,
                        end_idx,
                        epoch_arc,
                    } => {
                        if let Some(row_id_slice) = map.row_ids.get(start_idx..=end_idx) {
                            let smfi_decode_columns: Vec<usize> = output_decode_columns
                                .iter()
                                .copied()
                                .filter(|&col| col != pk_col_idx)
                                .collect();
                            if let Some((stamp, acc)) =
                                self.implicit_smfi().get_or_prepare_dense_int_for_topk_with_proj(
                                    self,
                                    table_name,
                                    schema,
                                    sort_column,
                                    &smfi_decode_columns,
                                )
                            {
                                if let Some(dense) = acc.dense_int() {
                                    let mut any_missing = false;
                                    let mut any_bad_pk = false;
                                    dense.for_each_int_mapped_pk_range(row_id_slice, |offset, row_id, slot| {
                                        if any_missing || any_bad_pk {
                                            return;
                                        }
                                        let Some(pk_val) =
                                            i64::try_from(offset).ok().and_then(|d| start_key.checked_add(d))
                                        else {
                                            any_bad_pk = true;
                                            return;
                                        };
                                        let sort_key = match slot {
                                            super::implicit_smfi::DenseIntSlot::Int(v) => Some(v),
                                            super::implicit_smfi::DenseIntSlot::Null => None,
                                            super::implicit_smfi::DenseIntSlot::Missing => {
                                                any_missing = true;
                                                return;
                                            }
                                        };
                                        let replace = if heap.len() < k {
                                            true
                                        } else {
                                            heap.peek().is_some_and(|top| {
                                                cmp_range_topk_keys(sort_key, top.sort_key, asc, nulls_first)
                                                    == std::cmp::Ordering::Less
                                            })
                                        };
                                        if replace {
                                            if heap.len() >= k {
                                                heap.pop();
                                            }
                                            heap.push(RangeTopKItem {
                                                sort_key,
                                                row_id,
                                                pk_key: Some(pk_val),
                                                asc,
                                                nulls_first,
                                            });
                                        }
                                    });
                                    if !any_missing
                                        && !any_bad_pk
                                        && epoch_arc.load(Ordering::Acquire) == map.built_epoch
                                        && super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(
                                            self, table_name,
                                        ) == Some(stamp)
                                    {
                                        used_smfi_stamp = Some(stamp);
                                        used_pk_col = Some((pk_col_idx, pk_col_type.clone()));
                                        used_pk_epoch = Some((std::sync::Arc::clone(&epoch_arc), map.built_epoch));
                                        output_decode_columns = smfi_decode_columns;
                                    } else {
                                        heap.clear();
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        if used_smfi_stamp.is_none() {
            let Some(before_stamp) = super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(self, table_name)
            else {
                return Ok(None);
            };
            let Some((index_epoch_arc, index_epoch_before, mut row_ids)) = self
                .art_index_manager
                .index_range_scan_row_ids_with_epoch(index_name, lower, upper, true, None)
            else {
                return Ok(None);
            };
            if index_epoch_arc.load(Ordering::Acquire) != index_epoch_before
                || self.art_index_manager.registry_epoch() != registry_epoch_before
                || self.smfi_table_ddl_generation(table_name) != ddl_gen
                || super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(self, table_name)
                    != Some(before_stamp)
            {
                return Ok(None);
            }
            if row_ids.is_empty() {
                return Ok(Some(Vec::new()));
            }
            used_pre_scan_stamp = Some(before_stamp);
            used_scanned_index_epoch = Some((std::sync::Arc::clone(&index_epoch_arc), index_epoch_before));
            if !row_ids.windows(2).all(|w| matches!(w, [a, b] if a < b)) {
                row_ids.sort_unstable();
                row_ids.dedup();
            }

            // The key comes with the range once its map is there. Until then the winners read it
            // from their rows, which is no reason to scan the table and keep the column in memory.
            key_from_rows = single_int_pk
                .as_ref()
                .map(|(pk_col_idx, _)| *pk_col_idx)
                .filter(|pk_col_idx| output_decode_columns.contains(pk_col_idx))
                .filter(|_| self.art_index_manager.pk_range_suits_dense_map(table_name, index_name));
            let wanted_in_memory: Vec<usize> = output_decode_columns
                .iter()
                .copied()
                .filter(|&col| Some(col) != key_from_rows)
                .collect();
            if let Some((stamp, acc)) = self.implicit_smfi().get_or_prepare_dense_int_for_topk_with_proj(
                self,
                table_name,
                schema,
                sort_column,
                &wanted_in_memory,
            ) {
                if let Some(dense) = acc.dense_int() {
                    let mut any_missing = false;
                    dense.for_each_int_fast(&row_ids, |row_id, slot| {
                        if any_missing {
                            return;
                        }
                        let sort_key = match slot {
                            super::implicit_smfi::DenseIntSlot::Int(v) => Some(v),
                            super::implicit_smfi::DenseIntSlot::Null => None,
                            super::implicit_smfi::DenseIntSlot::Missing => {
                                any_missing = true;
                                return;
                            }
                        };
                        let replace = if heap.len() < k {
                            true
                        } else {
                            heap.peek().is_some_and(|top| {
                                cmp_range_topk_keys(sort_key, top.sort_key, asc, nulls_first)
                                    == std::cmp::Ordering::Less
                            })
                        };
                        if replace {
                            if heap.len() >= k {
                                heap.pop();
                            }
                            heap.push(RangeTopKItem {
                                sort_key,
                                row_id,
                                pk_key: None,
                                asc,
                                nulls_first,
                            });
                        }
                    });
                    if !any_missing
                        && stamp == before_stamp
                        && index_epoch_arc.load(Ordering::Acquire) == index_epoch_before
                        && self.art_index_manager.registry_epoch() == registry_epoch_before
                        && self.smfi_table_ddl_generation(table_name) == ddl_gen
                        && super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(self, table_name)
                            == Some(stamp)
                    {
                        used_smfi_stamp = Some(stamp);
                    } else {
                        heap.clear();
                        if index_epoch_arc.load(Ordering::Acquire) != index_epoch_before
                            || self.art_index_manager.registry_epoch() != registry_epoch_before
                            || self.smfi_table_ddl_generation(table_name) != ddl_gen
                            || super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(self, table_name)
                                != Some(before_stamp)
                        {
                            return Ok(None);
                        }
                    }
                }
            }

            if used_smfi_stamp.is_none() {
                let fast_layout = self
                    .key_manager
                    .is_none()
                    .then(|| FixedNumericColumnLayout::for_column(schema, sort_column))
                    .flatten();
                let approx_max_row_id = u64::try_from(
                    self.art_index_manager
                        .pk_index_len(table_name)
                        .unwrap_or(row_ids.last().copied().unwrap_or(0) as usize),
                )
                .unwrap_or(u64::MAX);
                let snapshot = snapshot_opt.insert(self.db.snapshot());
                if index_epoch_arc.load(Ordering::Acquire) != index_epoch_before
                    || self.art_index_manager.registry_epoch() != registry_epoch_before
                    || self.smfi_table_ddl_generation(table_name) != ddl_gen
                    || super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(self, table_name)
                        != Some(before_stamp)
                {
                    return Ok(None);
                }
                let mut prev_missed_row_id: Option<u64> = None;

                for row_id in row_ids {
                    write_data_key_into(&mut key_buf, table_name, row_id);
                    let iter = raw_iter.get_or_insert_with(|| {
                        let mut read_opts = ReadOptions::default();
                        read_opts.set_snapshot(snapshot);
                        self.db.raw_iterator_opt(read_opts)
                    });
                    // Decimal row-id keys (`data:t:100` vs `data:t:1000`) are only adjacent
                    // in RocksDB when `prev_id * 10 > approx_max_row_id` and `prev_id % 10 != 9`.
                    let need_seek = if let Some(prev_id) = prev_missed_row_id {
                        if row_id == prev_id.saturating_add(1)
                            && prev_id.saturating_mul(10) > approx_max_row_id
                            && (prev_id % 10) != 9
                        {
                            iter.next();
                            !iter.valid() || iter.key() != Some(key_buf.as_slice())
                        } else {
                            true
                        }
                    } else {
                        true
                    };
                    if need_seek {
                        iter.seek(&key_buf);
                    }
                    if !iter.valid() || iter.key() != Some(key_buf.as_slice()) {
                        prev_missed_row_id = None;
                        continue;
                    }
                    prev_missed_row_id = Some(row_id);
                    let Some(raw_value) = iter.value() else {
                        return Ok(None);
                    };
                    let stored = self.decode_stored_ref(&key_buf, raw_value)?;
                    let decoded = fast_layout
                        .as_ref()
                        .and_then(|layout| layout.extract(&stored))
                        .or_else(|| {
                            prefix_decode::decode_tuple_numeric_column_value(&stored, sort_column, missing_ref)
                        });
                    let sort_key = match decoded {
                        Some(DecodedNumericValue::Int(v)) => Some(v),
                        Some(DecodedNumericValue::Null) => None,
                        _ => return Ok(None),
                    };

                    let replace = if heap.len() < k {
                        true
                    } else {
                        heap.peek().is_some_and(|top| {
                            cmp_range_topk_keys(sort_key, top.sort_key, asc, nulls_first) == std::cmp::Ordering::Less
                        })
                    };
                    if replace {
                        if heap.len() >= k {
                            heap.pop();
                        }
                        heap.push(RangeTopKItem {
                            sort_key,
                            row_id,
                            pk_key: None,
                            asc,
                            nulls_first,
                        });
                    }
                }
            }
        }

        let winners = heap.into_sorted_vec();
        let mut tuples = Vec::with_capacity(winners.len());
        if output_decode_columns.is_empty() {
            for entry in winners {
                let mut projected = Vec::with_capacity(output_columns.len());
                for &col_idx in output_columns {
                    if col_idx == sort_column {
                        let val = match entry.sort_key {
                            Some(v) => {
                                let Some(val) = int_value_for_type(sort_column_type, v) else {
                                    return Ok(None);
                                };
                                val
                            }
                            None => Value::Null,
                        };
                        projected.push(val);
                    } else if let Some((_, ref pk_dt)) = used_pk_col.as_ref().filter(|(pk_idx, _)| col_idx == *pk_idx) {
                        let Some(pk_val) = entry.pk_key else {
                            return Ok(None);
                        };
                        let Some(val) = int_value_for_type(pk_dt, pk_val) else {
                            return Ok(None);
                        };
                        projected.push(val);
                    } else {
                        return Ok(None);
                    }
                }
                tuples.push(Tuple::with_row_id(projected, entry.row_id));
            }
        } else if !winners.is_empty() {
            let fetched = if used_smfi_stamp.is_some() {
                let winner_ids: Vec<u64> = winners.iter().map(|w| w.row_id).collect();
                self.get_rows_by_ids_projected_batch_uncounted(
                    table_name,
                    &winner_ids,
                    schema,
                    Some(&output_decode_columns),
                    None,
                    None,
                    key_from_rows,
                )?
            } else {
                let Some(snapshot) = snapshot_opt.as_ref() else {
                    return Ok(None);
                };
                let iter = raw_iter.get_or_insert_with(|| {
                    let mut read_opts = ReadOptions::default();
                    read_opts.set_snapshot(snapshot);
                    self.db.raw_iterator_opt(read_opts)
                });
                let mut fetch_order: Vec<usize> = (0..winners.len()).collect();
                fetch_order.sort_unstable_by_key(|&i| winners.get(i).map_or(0, |w| w.row_id));
                let mut rows: Vec<Option<Tuple>> = vec![None; winners.len()];
                for idx in fetch_order {
                    let Some(winner) = winners.get(idx) else {
                        return Ok(None);
                    };
                    let row_id = winner.row_id;
                    write_data_key_into(&mut key_buf, table_name, row_id);
                    iter.seek(&key_buf);
                    if !iter.valid() || iter.key() != Some(key_buf.as_slice()) {
                        return Ok(None);
                    }
                    let Some(raw_value) = iter.value() else {
                        return Ok(None);
                    };
                    let stored = self.decode_stored_ref(&key_buf, raw_value)?;
                    let mut tuple = match prefix_decode::decode_tuple_columns(
                        &stored,
                        &output_decode_columns,
                        schema.columns.len(),
                        missing_ref,
                    ) {
                        Ok(t) => t,
                        Err(_) => {
                            let mut full: Tuple = bincode::deserialize(&stored)
                                .map_err(|e| crate::Error::storage(format!("Failed to deserialize tuple: {e}")))?;
                            self.shape_row(table_name, schema.columns.len(), &mut full)?;
                            full
                        }
                    };
                    tuple.row_id = Some(row_id);
                    if let Some(slot) = rows.get_mut(idx) {
                        *slot = Some(tuple);
                    }
                }
                rows
            };
            for (entry, row_opt) in winners.iter().zip(fetched.into_iter()) {
                let Some(row) = row_opt else {
                    return Ok(None);
                };
                let mut projected = Vec::with_capacity(output_columns.len());
                for &col_idx in output_columns {
                    if col_idx == sort_column {
                        let val = match entry.sort_key {
                            Some(v) => {
                                let Some(val) = int_value_for_type(sort_column_type, v) else {
                                    return Ok(None);
                                };
                                val
                            }
                            None => Value::Null,
                        };
                        projected.push(val);
                    } else if let Some((_, ref pk_dt)) = used_pk_col.as_ref().filter(|(pk_idx, _)| col_idx == *pk_idx) {
                        let Some(pk_val) = entry.pk_key else {
                            return Ok(None);
                        };
                        let Some(val) = int_value_for_type(pk_dt, pk_val) else {
                            return Ok(None);
                        };
                        projected.push(val);
                    } else {
                        let Some(val) = row.values.get(col_idx) else {
                            return Ok(None);
                        };
                        projected.push(val.clone());
                    }
                }
                tuples.push(Tuple::with_row_id(projected, entry.row_id));
            }
        }

        drop(raw_iter);
        drop(snapshot_opt);

        if self.smfi_table_ddl_generation(table_name) != ddl_gen
            || self.art_index_manager.registry_epoch() != registry_epoch_before
            || self.has_uncommitted_writes_for_table(table_name)
            || used_scanned_index_epoch
                .as_ref()
                .is_some_and(|(ep, expected)| ep.load(Ordering::Acquire) != *expected)
            || used_pk_epoch
                .as_ref()
                .is_some_and(|(ep, expected)| ep.load(Ordering::Acquire) != *expected)
        {
            return Ok(None);
        }
        if let Some(stamp) = used_smfi_stamp.or(used_pre_scan_stamp) {
            if super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(self, table_name) != Some(stamp) {
                return Ok(None);
            }
        }

        Ok(Some(tuples))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier};
    use std::time::{Duration, Instant};

    use crate::{Config, EmbeddedDatabase, Value};

    fn value_i64(v: &Value) -> Option<i64> {
        match v {
            Value::Null => None,
            Value::Int2(n) => Some(i64::from(*n)),
            Value::Int4(n) => Some(i64::from(*n)),
            Value::Int8(n) => Some(*n),
            other => panic!("unexpected integer/null value: {other:?}"),
        }
    }

    fn value_str(v: &Value) -> &str {
        match v {
            Value::String(s) => s.as_str(),
            other => panic!("unexpected string value: {other:?}"),
        }
    }

    fn assert_row_untorn_and_in_range(row: &[Value], extra_col: bool) -> Option<i64> {
        let id = value_i64(&row[0]).expect("id must not be null");
        assert!((100..=4500).contains(&id), "id {id} outside range [100, 4500]");
        let score = value_i64(&row[1]);
        let score_str = match score {
            Some(s) => s.to_string(),
            None => "NULL".to_string(),
        };
        let expected_tag = format!("tag_{id}_{score_str}");
        let expected_note = format!("note_{id}_{score_str}");
        assert_eq!(
            value_str(&row[2]),
            expected_tag,
            "K3 range_topk tag/score tear for id={id}, score={score:?}"
        );
        assert_eq!(
            value_str(&row[3]),
            expected_note,
            "K3 range_topk note/score tear for id={id}, score={score:?}"
        );
        if extra_col {
            assert_eq!(value_str(&row[4]), "def");
        }
        score
    }

    fn assert_topk_order(scores: &[Option<i64>], asc: bool, nulls_first: bool) {
        for win in scores.windows(2) {
            let ord = super::cmp_range_topk_keys(win[0], win[1], asc, nulls_first);
            assert_ne!(
                ord,
                std::cmp::Ordering::Greater,
                "out-of-order topk scores: {scores:?} (asc={asc}, nulls_first={nulls_first})"
            );
        }
    }

    fn assert_topk_matches_ground_truth(
        db: &EmbeddedDatabase,
        extra_col: bool,
        asc: bool,
        nulls_first: bool,
        k: usize,
    ) {
        let dir = if asc { "ASC" } else { "DESC" };
        let nulls = if nulls_first { "NULLS FIRST" } else { "NULLS LAST" };
        let cols = if extra_col {
            "id, score, tag, note, extra"
        } else {
            "id, score, tag, note"
        };
        let got_rows = db
            .query(
                &format!(
                    "SELECT {cols} FROM t_topk WHERE id >= 100 AND id <= 4500 \
                     ORDER BY score {dir} {nulls} LIMIT {k}"
                ),
                &[],
            )
            .unwrap();
        let all_rows = db
            .query(
                &format!("SELECT {cols} FROM t_topk WHERE id >= 100 AND id <= 4500"),
                &[],
            )
            .unwrap();

        let mut truth_by_id: HashMap<i64, (Option<i64>, String, String)> = HashMap::with_capacity(all_rows.len());
        let mut expected_scores: Vec<Option<i64>> = Vec::with_capacity(all_rows.len());
        for row in &all_rows {
            let id = value_i64(&row.values[0]).unwrap();
            let score = assert_row_untorn_and_in_range(&row.values, extra_col);
            truth_by_id.insert(
                id,
                (
                    score,
                    value_str(&row.values[2]).to_string(),
                    value_str(&row.values[3]).to_string(),
                ),
            );
            expected_scores.push(score);
        }
        expected_scores.sort_by(|a, b| super::cmp_range_topk_keys(*a, *b, asc, nulls_first));
        expected_scores.truncate(k);

        assert_eq!(got_rows.len(), expected_scores.len(), "result count mismatch");
        let mut got_scores = Vec::with_capacity(got_rows.len());
        for row in &got_rows {
            let id = value_i64(&row.values[0]).unwrap();
            let score = assert_row_untorn_and_in_range(&row.values, extra_col);
            let truth = truth_by_id.get(&id).expect("returned row missing from ground truth");
            assert_eq!(truth.0, score);
            assert_eq!(truth.1, value_str(&row.values[2]));
            assert_eq!(truth.2, value_str(&row.values[3]));
            got_scores.push(score);
        }
        assert_eq!(got_scores, expected_scores, "topk score order mismatch");
    }

    fn populate_topk_table(db: &EmbeddedDatabase, rows: i32) {
        db.execute("CREATE TABLE t_topk (id INT PRIMARY KEY, score INT, tag TEXT, note TEXT)")
            .unwrap();
        let ids: Vec<i32> = (1..=rows).collect();
        for chunk in ids.chunks(500) {
            let values: Vec<String> = chunk
                .iter()
                .map(|&id| {
                    let score = ((id * 37) % 10_000) - 5_000;
                    format!("({id}, {score}, 'tag_{id}_{score}', 'note_{id}_{score}')")
                })
                .collect();
            db.execute(&format!("INSERT INTO t_topk VALUES {}", values.join(", ")))
                .unwrap();
        }
    }

    fn run_concurrent_topk_stress(db: Arc<EmbeddedDatabase>, extra_col: bool, invalidate_smfi: bool, dur: Duration) {
        let stop = Arc::new(AtomicBool::new(false));
        let start_barrier = Arc::new(Barrier::new(4));
        let cols = if extra_col {
            "id, score, tag, note, extra"
        } else {
            "id, score, tag, note"
        };

        let writer_db = Arc::clone(&db);
        let writer_stop = Arc::clone(&stop);
        let writer_barrier = Arc::clone(&start_barrier);
        let writer = std::thread::spawn(move || {
            writer_barrier.wait();
            let mut step = 0_i64;
            let started = Instant::now();
            while !writer_stop.load(Ordering::Relaxed) && started.elapsed() < dur {
                let id = 100 + ((step * 73) % 4401) as i32;
                match step % 15 {
                    13 => {
                        writer_db
                            .execute(&format!("DELETE FROM t_topk WHERE id = {id}"))
                            .unwrap();
                    }
                    14 => {
                        let new_score = -60_000 - step;
                        writer_db
                            .execute(&format!(
                                "INSERT INTO t_topk (id, score, tag, note) VALUES \
                                 ({id}, {new_score}, 'tag_{id}_{new_score}', 'note_{id}_{new_score}') \
                                 ON CONFLICT (id) DO UPDATE SET score = EXCLUDED.score, \
                                 tag = EXCLUDED.tag, note = EXCLUDED.note"
                            ))
                            .unwrap();
                    }
                    _ => {
                        if step % 10 == 0 {
                            writer_db
                                .execute(&format!(
                                    "UPDATE t_topk SET score = NULL, tag = 'tag_{id}_NULL', \
                                     note = 'note_{id}_NULL' WHERE id = {id}"
                                ))
                                .unwrap();
                        } else {
                            let new_score = -50_000 + ((step * 199) % 100_000);
                            writer_db
                                .execute(&format!(
                                    "UPDATE t_topk SET score = {new_score}, tag = 'tag_{id}_{new_score}', \
                                     note = 'note_{id}_{new_score}' WHERE id = {id}"
                                ))
                                .unwrap();
                        }
                    }
                }
                if invalidate_smfi && step % 4 == 0 {
                    writer_db.storage.implicit_smfi().invalidate_table("t_topk");
                }
                if step % 2 == 0 {
                    writer_db.storage.row_cache().invalidate_table("t_topk");
                }
                step += 1;
            }
            writer_stop.store(true, Ordering::Release);
        });

        let mut readers = Vec::with_capacity(3);
        for reader_idx in 0..3 {
            let rdb = Arc::clone(&db);
            let rstop = Arc::clone(&stop);
            let rbarrier = Arc::clone(&start_barrier);
            let q_asc = format!(
                "SELECT {cols} FROM t_topk WHERE id >= 100 AND id <= 4500 \
                 ORDER BY score ASC NULLS LAST LIMIT 7"
            );
            let q_desc = format!(
                "SELECT {cols} FROM t_topk WHERE id >= 100 AND id <= 4500 \
                 ORDER BY score DESC NULLS LAST LIMIT 7"
            );
            readers.push(std::thread::spawn(move || {
                rbarrier.wait();
                let mut iter = reader_idx;
                while !rstop.load(Ordering::Relaxed) {
                    let asc = (iter & 1) == 0;
                    let sql = if asc { &q_asc } else { &q_desc };
                    let rows = rdb.query(sql, &[]).unwrap();
                    let mut scores = Vec::with_capacity(rows.len());
                    for row in &rows {
                        scores.push(assert_row_untorn_and_in_range(&row.values, extra_col));
                    }
                    assert_topk_order(&scores, asc, false);
                    iter += 1;
                }
            }));
        }

        writer.join().unwrap();
        for reader in readers {
            reader.join().unwrap();
        }
    }

    #[test]
    fn k3_concurrent_range_topk_reads_and_writes_never_tear_rows() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        populate_topk_table(&db, 5_000);

        // Warm SMFI & dense map so `used_smfi_stamp.is_some()` + `key_from_rows` is active.
        for _ in 0..3 {
            assert_topk_matches_ground_truth(&db, false, true, false, 7);
            assert_topk_matches_ground_truth(&db, false, false, false, 7);
        }
        assert!(
            super::super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(&db.storage, "t_topk").is_some(),
            "warm table should have a clean SMFI stamp"
        );

        // Verify in-flight mutation fence disables clean stamp while held.
        {
            let _fence = db.storage.row_locks().begin_table_mutation("t_topk");
            assert!(
                super::super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(&db.storage, "t_topk").is_none(),
                "clean stamp must be None while table mutation fence is active"
            );
        }
        assert!(
            super::super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(&db.storage, "t_topk").is_some()
        );

        // Phase 1: Concurrent writes + Range-TopK under warm SMFI regime.
        run_concurrent_topk_stress(Arc::clone(&db), false, false, Duration::from_millis(600));

        // Phase 2: Deterministic fallback (`used_smfi_stamp.is_none()`) with cold and warm row_cache.
        db.execute(
            "UPDATE t_topk SET score = -99999, tag = 'tag_500_-99999', note = 'note_500_-99999' WHERE id = 500",
        )
        .unwrap();
        db.storage.implicit_smfi().invalidate_table("t_topk");
        db.storage.row_cache().invalidate_table("t_topk");
        assert_topk_matches_ground_truth(&db, false, true, false, 7);

        // Warm row_cache via point reads while SMFI remains invalidated, then verify snapshot fallback.
        for id in [500, 501, 502] {
            let _ = db
                .query(&format!("SELECT id, score, tag, note FROM t_topk WHERE id = {id}"), &[])
                .unwrap();
        }
        db.storage.implicit_smfi().invalidate_table("t_topk");
        assert_topk_matches_ground_truth(&db, false, true, false, 7);

        // Phase 3: Concurrent writes + Range-TopK forcing `used_smfi_stamp.is_none()` fallback.
        run_concurrent_topk_stress(Arc::clone(&db), false, true, Duration::from_millis(600));

        // Post-quiescence parity across ordering modes.
        assert_topk_matches_ground_truth(&db, false, true, false, 7);
        assert_topk_matches_ground_truth(&db, false, false, false, 7);
        assert_topk_matches_ground_truth(&db, false, true, true, 7);
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn k3_concurrent_range_topk_encrypted_and_narrow_rows_never_tear() {
        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("tde.key");
        std::fs::write(&key_path, [0x5a_u8; 32]).unwrap();
        let mut cfg = Config::default();
        cfg.storage.path = Some(dir.path().join("db"));
        cfg.storage.memory_only = false;
        cfg.encryption.enabled = true;
        cfg.encryption.key_source = crate::KeySource::File(key_path);

        let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
        populate_topk_table(&db, 5_000);
        // Add a default column so narrow rows exercise `missing_ref` decoding on fallback.
        db.execute("ALTER TABLE t_topk ADD COLUMN extra TEXT DEFAULT 'def'")
            .unwrap();

        assert_topk_matches_ground_truth(&db, true, true, false, 7);
        run_concurrent_topk_stress(Arc::clone(&db), true, false, Duration::from_millis(600));

        assert_topk_matches_ground_truth(&db, true, true, false, 7);
        assert_topk_matches_ground_truth(&db, true, false, false, 7);
    }

    fn assert_sec_row_untorn_and_in_range(row: &[Value]) -> Option<i64> {
        let id = value_i64(&row[0]).expect("id must not be null");
        let sec_col = value_i64(&row[1]).expect("sec_col must not be null");
        assert!(
            (100..=4500).contains(&sec_col),
            "secondary index range_topk leaked out-of-range sec_col={sec_col} for id={id}"
        );
        let score = value_i64(&row[2]);
        let score_str = match score {
            Some(s) => s.to_string(),
            None => "NULL".to_string(),
        };
        let expected_tag = format!("tag_{id}_{sec_col}_{score_str}");
        let expected_note = format!("note_{id}_{sec_col}_{score_str}");
        assert_eq!(
            value_str(&row[3]),
            expected_tag,
            "K3 secondary index range_topk tag tear for id={id}, sec_col={sec_col}, score={score:?}"
        );
        assert_eq!(
            value_str(&row[4]),
            expected_note,
            "K3 secondary index range_topk note tear for id={id}, sec_col={sec_col}, score={score:?}"
        );
        score
    }

    fn assert_sec_topk_matches_ground_truth(db: &EmbeddedDatabase, asc: bool, nulls_first: bool, k: usize) {
        let dir = if asc { "ASC" } else { "DESC" };
        let nulls = if nulls_first { "NULLS FIRST" } else { "NULLS LAST" };
        let got_rows = db
            .query(
                &format!(
                    "SELECT id, sec_col, score, tag, note FROM t_sec_topk \
                     WHERE sec_col >= 100 AND sec_col <= 4500 \
                     ORDER BY score {dir} {nulls} LIMIT {k}"
                ),
                &[],
            )
            .unwrap();
        let all_rows = db
            .query(
                "SELECT id, sec_col, score, tag, note FROM t_sec_topk \
                 WHERE sec_col >= 100 AND sec_col <= 4500",
                &[],
            )
            .unwrap();

        let mut truth_by_id: HashMap<i64, (i64, Option<i64>, String, String)> =
            HashMap::with_capacity(all_rows.len());
        let mut expected_scores: Vec<Option<i64>> = Vec::with_capacity(all_rows.len());
        for row in &all_rows {
            let id = value_i64(&row.values[0]).unwrap();
            let sec_col = value_i64(&row.values[1]).unwrap();
            let score = assert_sec_row_untorn_and_in_range(&row.values);
            truth_by_id.insert(
                id,
                (
                    sec_col,
                    score,
                    value_str(&row.values[3]).to_string(),
                    value_str(&row.values[4]).to_string(),
                ),
            );
            expected_scores.push(score);
        }
        expected_scores.sort_by(|a, b| super::cmp_range_topk_keys(*a, *b, asc, nulls_first));
        expected_scores.truncate(k);

        assert_eq!(got_rows.len(), expected_scores.len(), "secondary topk count mismatch");
        let mut got_scores = Vec::with_capacity(got_rows.len());
        for row in &got_rows {
            let id = value_i64(&row.values[0]).unwrap();
            let sec_col = value_i64(&row.values[1]).unwrap();
            let score = assert_sec_row_untorn_and_in_range(&row.values);
            let truth = truth_by_id
                .get(&id)
                .expect("secondary topk returned row missing from ground truth");
            assert_eq!(truth.0, sec_col);
            assert_eq!(truth.1, score);
            assert_eq!(truth.2, value_str(&row.values[3]));
            assert_eq!(truth.3, value_str(&row.values[4]));
            got_scores.push(score);
        }
        assert_eq!(got_scores, expected_scores, "secondary topk score order mismatch");
    }

    fn populate_sec_topk_table(db: &EmbeddedDatabase, rows: i32) {
        db.execute(
            "CREATE TABLE t_sec_topk (id INT PRIMARY KEY, sec_col INT NOT NULL, score INT, tag TEXT, note TEXT)",
        )
        .unwrap();
        db.execute("CREATE INDEX idx_sec ON t_sec_topk(sec_col)").unwrap();
        let ids: Vec<i32> = (1..=rows).collect();
        for chunk in ids.chunks(500) {
            let values: Vec<String> = chunk
                .iter()
                .map(|&id| {
                    let sec_col = id;
                    let score = ((id * 37) % 10_000) - 5_000;
                    format!("({id}, {sec_col}, {score}, 'tag_{id}_{sec_col}_{score}', 'note_{id}_{sec_col}_{score}')")
                })
                .collect();
            db.execute(&format!("INSERT INTO t_sec_topk VALUES {}", values.join(", ")))
                .unwrap();
        }
    }

    fn run_concurrent_sec_topk_stress(db: Arc<EmbeddedDatabase>, invalidate_smfi: bool, dur: Duration) {
        let stop = Arc::new(AtomicBool::new(false));
        let start_barrier = Arc::new(Barrier::new(4));

        let writer_db = Arc::clone(&db);
        let writer_stop = Arc::clone(&stop);
        let writer_barrier = Arc::clone(&start_barrier);
        let writer = std::thread::spawn(move || {
            writer_barrier.wait();
            let mut step = 0_i64;
            let started = Instant::now();
            while !writer_stop.load(Ordering::Relaxed) && started.elapsed() < dur {
                let id = 100 + ((step * 73) % 4401) as i32;
                match step % 15 {
                    13 => {
                        writer_db
                            .execute(&format!("DELETE FROM t_sec_topk WHERE id = {id}"))
                            .unwrap();
                    }
                    14 => {
                        let sec_col = id;
                        let new_score = -60_000 - step;
                        writer_db
                            .execute(&format!(
                                "INSERT INTO t_sec_topk (id, sec_col, score, tag, note) VALUES \
                                 ({id}, {sec_col}, {new_score}, 'tag_{id}_{sec_col}_{new_score}', 'note_{id}_{sec_col}_{new_score}') \
                                 ON CONFLICT (id) DO UPDATE SET sec_col = EXCLUDED.sec_col, score = EXCLUDED.score, \
                                 tag = EXCLUDED.tag, note = EXCLUDED.note"
                            ))
                            .unwrap();
                    }
                    _ => {
                        if step % 10 == 0 {
                            let sec_col = id;
                            writer_db
                                .execute(&format!(
                                    "UPDATE t_sec_topk SET sec_col = {sec_col}, score = NULL, \
                                     tag = 'tag_{id}_{sec_col}_NULL', note = 'note_{id}_{sec_col}_NULL' WHERE id = {id}"
                                ))
                                .unwrap();
                        } else if step % 3 == 0 {
                            let sec_col = 9_000 + id;
                            let new_score = if step % 6 == 0 { -999_999 } else { 999_999 };
                            writer_db
                                .execute(&format!(
                                    "UPDATE t_sec_topk SET sec_col = {sec_col}, score = {new_score}, \
                                     tag = 'tag_{id}_{sec_col}_{new_score}', note = 'note_{id}_{sec_col}_{new_score}' WHERE id = {id}"
                                ))
                                .unwrap();
                        } else {
                            let sec_col = id;
                            let new_score = -50_000 + ((step * 199) % 100_000);
                            writer_db
                                .execute(&format!(
                                    "UPDATE t_sec_topk SET sec_col = {sec_col}, score = {new_score}, \
                                     tag = 'tag_{id}_{sec_col}_{new_score}', note = 'note_{id}_{sec_col}_{new_score}' WHERE id = {id}"
                                ))
                                .unwrap();
                        }
                    }
                }
                if step % 60 == 30 {
                    writer_db.execute("REINDEX INDEX idx_sec").unwrap();
                }
                if invalidate_smfi && step % 4 == 0 {
                    writer_db.storage.implicit_smfi().invalidate_table("t_sec_topk");
                }
                if step % 2 == 0 {
                    writer_db.storage.row_cache().invalidate_table("t_sec_topk");
                }
                step += 1;
            }
            writer_stop.store(true, Ordering::Release);
        });

        let mut readers = Vec::with_capacity(3);
        let q_asc = "SELECT id, sec_col, score, tag, note FROM t_sec_topk \
                     WHERE sec_col >= 100 AND sec_col <= 4500 \
                     ORDER BY score ASC NULLS LAST LIMIT 7";
        let q_desc = "SELECT id, sec_col, score, tag, note FROM t_sec_topk \
                      WHERE sec_col >= 100 AND sec_col <= 4500 \
                      ORDER BY score DESC NULLS LAST LIMIT 7";
        for reader_idx in 0..3 {
            let rdb = Arc::clone(&db);
            let rstop = Arc::clone(&stop);
            let rbarrier = Arc::clone(&start_barrier);
            readers.push(std::thread::spawn(move || {
                rbarrier.wait();
                let mut iter = reader_idx;
                while !rstop.load(Ordering::Relaxed) {
                    let asc = (iter & 1) == 0;
                    let sql = if asc { q_asc } else { q_desc };
                    let rows = rdb.query(sql, &[]).unwrap();
                    let mut scores = Vec::with_capacity(rows.len());
                    for row in &rows {
                        scores.push(assert_sec_row_untorn_and_in_range(&row.values));
                    }
                    assert_topk_order(&scores, asc, false);
                    iter += 1;
                }
            }));
        }

        writer.join().unwrap();
        for reader in readers {
            reader.join().unwrap();
        }
    }

    #[test]
    fn k3_concurrent_secondary_index_range_topk_never_leaks_or_tears() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        populate_sec_topk_table(&db, 5_000);

        for _ in 0..3 {
            assert_sec_topk_matches_ground_truth(&db, true, false, 7);
            assert_sec_topk_matches_ground_truth(&db, false, false, 7);
        }
        assert!(
            super::super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(&db.storage, "t_sec_topk").is_some(),
            "warm secondary-index table should have a clean SMFI stamp"
        );
        assert!(
            db.storage
                .art_indexes()
                .try_resolve_table_pk_int_range_for_topk("t_sec_topk", "idx_sec", None, None)
                .is_none(),
            "secondary index idx_sec must exercise the index_range_scan_row_ids_with_epoch path"
        );

        // Phase 1: Concurrent writes + REINDEX + Range-TopK under warm SMFI regime.
        run_concurrent_sec_topk_stress(Arc::clone(&db), false, Duration::from_millis(600));

        // Phase 2: Deterministic fallback (`used_smfi_stamp.is_none()`) with cold and warm row_cache.
        db.execute(
            "UPDATE t_sec_topk SET sec_col = 9500, score = -9999999, \
             tag = 'tag_500_9500_-9999999', note = 'note_500_9500_-9999999' WHERE id = 500",
        )
        .unwrap();
        db.execute(
            "UPDATE t_sec_topk SET sec_col = 250, score = -888888, \
             tag = 'tag_501_250_-888888', note = 'note_501_250_-888888' WHERE id = 501",
        )
        .unwrap();
        db.storage.implicit_smfi().invalidate_table("t_sec_topk");
        db.storage.row_cache().invalidate_table("t_sec_topk");
        assert_sec_topk_matches_ground_truth(&db, true, false, 7);

        for id in [500, 501, 502] {
            let _ = db
                .query(
                    &format!("SELECT id, sec_col, score, tag, note FROM t_sec_topk WHERE id = {id}"),
                    &[],
                )
                .unwrap();
        }
        db.storage.implicit_smfi().invalidate_table("t_sec_topk");
        assert_sec_topk_matches_ground_truth(&db, true, false, 7);

        // Phase 3: Concurrent writes + REINDEX + Range-TopK forcing `used_smfi_stamp.is_none()` fallback.
        run_concurrent_sec_topk_stress(Arc::clone(&db), true, Duration::from_millis(600));

        // Post-quiescence parity across ordering modes.
        assert_sec_topk_matches_ground_truth(&db, true, false, 7);
        assert_sec_topk_matches_ground_truth(&db, false, false, 7);
        assert_sec_topk_matches_ground_truth(&db, true, true, 7);
    }

    fn assert_same_col_row_untorn(row: &[Value], min_max: Option<(i64, i64)>) -> i64 {
        let id = value_i64(&row[0]).expect("id must not be null");
        let sec_col = value_i64(&row[1]).expect("sec_col must not be null");
        if let Some((lo, hi)) = min_max {
            assert!(
                (lo..=hi).contains(&sec_col),
                "same-column secondary index Top-K leaked out-of-range sec_col={sec_col} (expected [{lo}, {hi}]) for id={id}"
            );
        }
        let expected_tag = format!("tag_{id}_{sec_col}");
        let expected_note = format!("note_{id}_{sec_col}");
        assert_eq!(
            value_str(&row[2]),
            expected_tag,
            "same-column secondary index Top-K tag tear for id={id}, sec_col={sec_col}"
        );
        assert_eq!(
            value_str(&row[3]),
            expected_note,
            "same-column secondary index Top-K note tear for id={id}, sec_col={sec_col}"
        );
        sec_col
    }

    fn assert_sec_col_order(vals: &[i64], asc: bool) {
        for win in vals.windows(2) {
            if asc {
                assert!(win[0] <= win[1], "mis-ordered ASC sec_col: {vals:?}");
            } else {
                assert!(win[0] >= win[1], "mis-ordered DESC sec_col: {vals:?}");
            }
        }
    }

    fn assert_same_col_topk_matches_ground_truth(
        db: &EmbeddedDatabase,
        ranged: bool,
        asc: bool,
        limit: usize,
        offset: usize,
    ) {
        let dir = if asc { "ASC" } else { "DESC" };
        let where_clause = if ranged {
            " WHERE sec_col >= 100 AND sec_col <= 4500"
        } else {
            ""
        };
        let offset_clause = if offset > 0 {
            format!(" OFFSET {offset}")
        } else {
            String::new()
        };
        let got_rows = db
            .query(
                &format!(
                    "SELECT id, sec_col, tag, note FROM t_same_col_topk{where_clause} \
                     ORDER BY sec_col {dir} LIMIT {limit}{offset_clause}"
                ),
                &[],
            )
            .unwrap();
        let all_rows = db
            .query(
                &format!("SELECT id, sec_col, tag, note FROM t_same_col_topk{where_clause}"),
                &[],
            )
            .unwrap();
        let bounds = ranged.then_some((100_i64, 4500_i64));
        let mut truth_by_id: HashMap<i64, (i64, String, String)> = HashMap::with_capacity(all_rows.len());
        let mut expected_keys: Vec<(i64, i64)> = Vec::with_capacity(all_rows.len());
        for row in &all_rows {
            let id = value_i64(&row.values[0]).unwrap();
            let sec_col = assert_same_col_row_untorn(&row.values, bounds);
            truth_by_id.insert(
                id,
                (
                    sec_col,
                    value_str(&row.values[2]).to_string(),
                    value_str(&row.values[3]).to_string(),
                ),
            );
            expected_keys.push((sec_col, id));
        }
        expected_keys.sort_by(|a, b| if asc { a.0.cmp(&b.0) } else { b.0.cmp(&a.0) });
        let expected_slice: Vec<i64> = expected_keys
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|(sec_col, _)| sec_col)
            .collect();

        assert_eq!(got_rows.len(), expected_slice.len(), "same-col topk count mismatch");
        let mut got_sec_cols = Vec::with_capacity(got_rows.len());
        for row in &got_rows {
            let id = value_i64(&row.values[0]).unwrap();
            let sec_col = assert_same_col_row_untorn(&row.values, bounds);
            let truth = truth_by_id.get(&id).expect("returned row missing from ground truth");
            assert_eq!(truth.0, sec_col);
            assert_eq!(truth.1, value_str(&row.values[2]));
            assert_eq!(truth.2, value_str(&row.values[3]));
            got_sec_cols.push(sec_col);
        }
        assert_eq!(
            got_sec_cols, expected_slice,
            "same-col topk parity mismatch (ranged={ranged}, asc={asc}, limit={limit}, offset={offset})"
        );
    }

    #[test]
    fn k3_concurrent_same_column_secondary_index_topk_never_leaks_or_tears() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE t_same_col_topk (id INT PRIMARY KEY, sec_col INT NOT NULL, tag TEXT, note TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_same_sec ON t_same_col_topk(sec_col)")
            .unwrap();
        let ids: Vec<i32> = (1..=5_000).collect();
        for chunk in ids.chunks(500) {
            let values: Vec<String> = chunk
                .iter()
                .map(|&id| format!("({id}, {id}, 'tag_{id}_{id}', 'note_{id}_{id}')"))
                .collect();
            db.execute(&format!("INSERT INTO t_same_col_topk VALUES {}", values.join(", ")))
                .unwrap();
        }

        // Warm plan_cache so `LIMIT 7` (OFFSET 0) routes via `try_direct_autocommit_indexed_topk`
        // and `LIMIT 7 OFFSET 1` routes via `try_index_ordered_topk`.
        for _ in 0..3 {
            for (ranged, asc, offset) in [
                (true, true, 0),
                (true, false, 0),
                (true, true, 1),
                (true, false, 1),
                (false, true, 0),
                (false, false, 0),
            ] {
                assert_same_col_topk_matches_ground_truth(&db, ranged, asc, 7, offset);
            }
        }

        let stop = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(4));

        let wdb = Arc::clone(&db);
        let wstop = Arc::clone(&stop);
        let wbar = Arc::clone(&barrier);
        let writer = std::thread::spawn(move || {
            wbar.wait();
            let mut step = 0_i64;
            let started = Instant::now();
            while !wstop.load(Ordering::Relaxed) && started.elapsed() < Duration::from_millis(800) {
                let id = match step % 3 {
                    0 => 100 + (step % 15) as i32,
                    1 => 4486 + (step % 15) as i32,
                    _ => 100 + ((step * 73) % 4401) as i32,
                };
                match step % 12 {
                    10 => {
                        wdb.execute(&format!("DELETE FROM t_same_col_topk WHERE id = {id}"))
                            .unwrap();
                    }
                    11 => {
                        wdb.execute(&format!(
                            "INSERT INTO t_same_col_topk (id, sec_col, tag, note) VALUES \
                             ({id}, {id}, 'tag_{id}_{id}', 'note_{id}_{id}') \
                             ON CONFLICT (id) DO UPDATE SET sec_col = EXCLUDED.sec_col, \
                             tag = EXCLUDED.tag, note = EXCLUDED.note"
                        ))
                        .unwrap();
                    }
                    m if m % 3 == 0 => {
                        let out_sec = 9_000 + id;
                        wdb.execute(&format!(
                            "UPDATE t_same_col_topk SET sec_col = {out_sec}, \
                             tag = 'tag_{id}_{out_sec}', note = 'note_{id}_{out_sec}' WHERE id = {id}"
                        ))
                        .unwrap();
                    }
                    m if m % 3 == 1 => {
                        let low_sec = -9_000 - id;
                        wdb.execute(&format!(
                            "UPDATE t_same_col_topk SET sec_col = {low_sec}, \
                             tag = 'tag_{id}_{low_sec}', note = 'note_{id}_{low_sec}' WHERE id = {id}"
                        ))
                        .unwrap();
                    }
                    _ => {
                        wdb.execute(&format!(
                            "UPDATE t_same_col_topk SET sec_col = {id}, \
                             tag = 'tag_{id}_{id}', note = 'note_{id}_{id}' WHERE id = {id}"
                        ))
                        .unwrap();
                    }
                }
                if step % 60 == 30 {
                    wdb.execute("REINDEX INDEX idx_same_sec").unwrap();
                }
                if step % 2 == 0 {
                    wdb.storage.row_cache().invalidate_table("t_same_col_topk");
                }
                step += 1;
            }
            wstop.store(true, Ordering::Release);
        });

        let queries = [
            (
                "SELECT id, sec_col, tag, note FROM t_same_col_topk \
                 WHERE sec_col >= 100 AND sec_col <= 4500 ORDER BY sec_col ASC LIMIT 7",
                Some((100_i64, 4500_i64)),
                true,
            ),
            (
                "SELECT id, sec_col, tag, note FROM t_same_col_topk \
                 WHERE sec_col >= 100 AND sec_col <= 4500 ORDER BY sec_col DESC LIMIT 7",
                Some((100_i64, 4500_i64)),
                false,
            ),
            (
                "SELECT id, sec_col, tag, note FROM t_same_col_topk \
                 WHERE sec_col >= 100 AND sec_col <= 4500 ORDER BY sec_col ASC LIMIT 7 OFFSET 1",
                Some((100_i64, 4500_i64)),
                true,
            ),
            (
                "SELECT id, sec_col, tag, note FROM t_same_col_topk \
                 WHERE sec_col >= 100 AND sec_col <= 4500 ORDER BY sec_col DESC LIMIT 7 OFFSET 1",
                Some((100_i64, 4500_i64)),
                false,
            ),
            (
                "SELECT id, sec_col, tag, note FROM t_same_col_topk ORDER BY sec_col ASC LIMIT 7",
                None,
                true,
            ),
            (
                "SELECT id, sec_col, tag, note FROM t_same_col_topk ORDER BY sec_col DESC LIMIT 7",
                None,
                false,
            ),
        ];

        let mut readers = Vec::with_capacity(3);
        for reader_idx in 0..3 {
            let rdb = Arc::clone(&db);
            let rstop = Arc::clone(&stop);
            let rbar = Arc::clone(&barrier);
            readers.push(std::thread::spawn(move || {
                rbar.wait();
                let mut iter = reader_idx;
                while !rstop.load(Ordering::Relaxed) {
                    let (sql, bounds, asc) = queries[iter % queries.len()];
                    let rows = rdb.query(sql, &[]).unwrap();
                    let mut sec_cols = Vec::with_capacity(rows.len());
                    for row in &rows {
                        sec_cols.push(assert_same_col_row_untorn(&row.values, bounds));
                    }
                    assert_sec_col_order(&sec_cols, asc);
                    iter += 1;
                }
            }));
        }

        writer.join().unwrap();
        for reader in readers {
            reader.join().unwrap();
        }

        // Post-quiescence parity across all modes.
        for (ranged, asc, offset) in [
            (true, true, 0),
            (true, false, 0),
            (true, true, 1),
            (true, false, 1),
            (false, true, 0),
            (false, false, 0),
            (false, true, 1),
            (false, false, 1),
        ] {
            assert_same_col_topk_matches_ground_truth(&db, ranged, asc, 7, offset);
        }
    }

    fn parse_tag_score_and_assert_untorn(id: i64, tag: &str, note: &str, expected_score: Option<i64>) -> i64 {
        let mut parts = tag.split('_');
        assert_eq!(parts.next(), Some("tag"), "unexpected tag format: {tag}");
        let tag_id: i64 = parts.next().unwrap().parse().unwrap();
        let tag_score: i64 = parts.next().unwrap().parse().unwrap();
        let tag_rev: i64 = parts.next().unwrap().parse().unwrap();
        assert!(parts.next().is_none(), "trailing tag segments: {tag}");
        assert_eq!(tag_id, id, "OrderPerm tag id mismatch: id={id}, tag={tag}");
        if let Some(score) = expected_score {
            assert_eq!(
                tag_score, score,
                "OrderPerm score/tag tear: id={id}, score={score}, tag={tag}"
            );
        }
        assert_eq!(
            note,
            format!("note_{id}_{tag_score}_{tag_rev}"),
            "OrderPerm tag/note tear: id={id}, tag={tag}, note={note}"
        );
        tag_score
    }

    fn assert_order_perm_matches_ground_truth(
        db: &EmbeddedDatabase,
        asc: bool,
        offset: usize,
        limit: usize,
        project_mode: u8,
    ) {
        let dir = if asc { "ASC" } else { "DESC" };
        let cols = match project_mode {
            0 => "id, score, tag, note",
            1 => "id, tag, note",
            _ => "score",
        };
        let got_rows = db
            .query(
                &format!("SELECT {cols} FROM t_order_perm ORDER BY score {dir} LIMIT {limit} OFFSET {offset}"),
                &[],
            )
            .unwrap();
        let all_rows = db
            .query("SELECT id, score, tag, note FROM t_order_perm", &[])
            .unwrap();
        let mut expected: Vec<(i64, i64, String, String)> = all_rows
            .iter()
            .map(|r| {
                let id = value_i64(&r.values[0]).unwrap();
                let score = value_i64(&r.values[1]).unwrap();
                let tag = value_str(&r.values[2]).to_string();
                let note = value_str(&r.values[3]).to_string();
                parse_tag_score_and_assert_untorn(id, &tag, &note, Some(score));
                (score, id, tag, note)
            })
            .collect();
        expected.sort_by(|a, b| if asc { a.0.cmp(&b.0) } else { b.0.cmp(&a.0) });
        let expected_scores: Vec<i64> = expected
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|(score, ..)| score)
            .collect();
        assert_eq!(got_rows.len(), expected_scores.len(), "OrderPerm count mismatch");
        let got_scores: Vec<i64> = got_rows
            .iter()
            .map(|r| match project_mode {
                0 => {
                    let id = value_i64(&r.values[0]).unwrap();
                    let score = value_i64(&r.values[1]).unwrap();
                    parse_tag_score_and_assert_untorn(
                        id,
                        value_str(&r.values[2]),
                        value_str(&r.values[3]),
                        Some(score),
                    )
                }
                1 => {
                    let id = value_i64(&r.values[0]).unwrap();
                    parse_tag_score_and_assert_untorn(id, value_str(&r.values[1]), value_str(&r.values[2]), None)
                }
                _ => value_i64(&r.values[0]).unwrap(),
            })
            .collect();
        assert_eq!(
            got_scores, expected_scores,
            "OrderPerm parity mismatch (asc={asc}, offset={offset}, limit={limit}, project_mode={project_mode})"
        );
    }

    #[test]
    fn k3_concurrent_order_perm_non_key_projection_never_tears_or_misorders() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        // No secondary index on `score`, so `ORDER BY score ... LIMIT 5 OFFSET 40` routes
        // directly to `Executor::try_smfi_order_perm_topk` (`force_build = offset >= 32`).
        db.execute("CREATE TABLE t_order_perm (id INT PRIMARY KEY, score INT NOT NULL, tag TEXT, note TEXT)")
            .unwrap();
        let values: Vec<String> = (1..=500)
            .map(|id| {
                let score = id * 10;
                format!("({id}, {score}, 'tag_{id}_{score}_0', 'note_{id}_{score}_0')")
            })
            .collect();
        db.execute(&format!("INSERT INTO t_order_perm VALUES {}", values.join(", ")))
            .unwrap();

        let schema = db.storage.catalog().get_table_schema("t_order_perm").unwrap();
        for mode in [0_u8, 1, 2] {
            assert_order_perm_matches_ground_truth(&db, true, 40, 5, mode);
            assert_order_perm_matches_ground_truth(&db, false, 40, 5, mode);
        }
        assert!(
            db.storage
                .implicit_smfi()
                .get_or_build_order_perm(&db.storage, "t_order_perm", &schema, 1, None, false)
                .unwrap()
                .is_some(),
            "OrderPerm slice for t_order_perm(score) must be warm"
        );

        // Verify in-flight mutation fence disables clean stamp while OrderPerm queries fall back cleanly.
        {
            let _fence = db.storage.row_locks().begin_table_mutation("t_order_perm");
            assert!(
                super::super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(&db.storage, "t_order_perm")
                    .is_none()
            );
            assert_order_perm_matches_ground_truth(&db, true, 40, 5, 0);
            assert_order_perm_matches_ground_truth(&db, false, 40, 5, 0);
        }

        let stop = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(4));

        let wdb = Arc::clone(&db);
        let wstop = Arc::clone(&stop);
        let wbar = Arc::clone(&barrier);
        let writer = std::thread::spawn(move || {
            wbar.wait();
            let mut step = 1_i64;
            let started = Instant::now();
            while !wstop.load(Ordering::Relaxed) && started.elapsed() < Duration::from_millis(800) {
                // Target rows inside both ASC [40..45] (ids 41..45) and DESC [40..45] (ids 456..460).
                let id = if step % 2 == 0 {
                    38 + (step % 11) as i32
                } else {
                    453 + (step % 11) as i32
                };
                let new_score = match step % 4 {
                    0 => 900_000 + step,
                    1 => -900_000 - step,
                    _ => i64::from(id) * 10,
                };
                wdb.execute(&format!(
                    "UPDATE t_order_perm SET score = {new_score}, \
                     tag = 'tag_{id}_{new_score}_{step}', note = 'note_{id}_{new_score}_{step}' WHERE id = {id}"
                ))
                .unwrap();
                if step % 2 == 0 {
                    wdb.storage.row_cache().invalidate_table("t_order_perm");
                }
                step += 1;
            }
            wstop.store(true, Ordering::Release);
        });

        let queries = [
            (
                "SELECT id, score, tag, note FROM t_order_perm ORDER BY score ASC LIMIT 5 OFFSET 40",
                true,
                0_u8,
            ),
            (
                "SELECT id, score, tag, note FROM t_order_perm ORDER BY score DESC LIMIT 5 OFFSET 40",
                false,
                0_u8,
            ),
            (
                "SELECT id, tag, note FROM t_order_perm ORDER BY score ASC LIMIT 5 OFFSET 40",
                true,
                1_u8,
            ),
            (
                "SELECT id, tag, note FROM t_order_perm ORDER BY score DESC LIMIT 5 OFFSET 40",
                false,
                1_u8,
            ),
            (
                "SELECT score FROM t_order_perm ORDER BY score ASC LIMIT 5 OFFSET 40",
                true,
                2_u8,
            ),
        ];

        let mut readers = Vec::with_capacity(3);
        for reader_idx in 0..3 {
            let rdb = Arc::clone(&db);
            let rstop = Arc::clone(&stop);
            let rbar = Arc::clone(&barrier);
            readers.push(std::thread::spawn(move || {
                rbar.wait();
                let mut iter = reader_idx;
                while !rstop.load(Ordering::Relaxed) {
                    let (sql, asc, mode) = queries[iter % queries.len()];
                    let rows = rdb.query(sql, &[]).unwrap();
                    assert_eq!(rows.len(), 5, "OrderPerm LIMIT 5 OFFSET 40 must always return 5 rows");
                    let scores: Vec<i64> = rows
                        .iter()
                        .map(|r| match mode {
                            0 => {
                                let id = value_i64(&r.values[0]).unwrap();
                                let score = value_i64(&r.values[1]).unwrap();
                                parse_tag_score_and_assert_untorn(
                                    id,
                                    value_str(&r.values[2]),
                                    value_str(&r.values[3]),
                                    Some(score),
                                )
                            }
                            1 => {
                                let id = value_i64(&r.values[0]).unwrap();
                                parse_tag_score_and_assert_untorn(
                                    id,
                                    value_str(&r.values[1]),
                                    value_str(&r.values[2]),
                                    None,
                                )
                            }
                            _ => value_i64(&r.values[0]).unwrap(),
                        })
                        .collect();
                    assert_sec_col_order(&scores, asc);
                    iter += 1;
                }
            }));
        }

        writer.join().unwrap();
        for reader in readers {
            reader.join().unwrap();
        }

        // Post-quiescence parity across offsets & projection modes.
        for (asc, offset) in [(true, 0), (false, 0), (true, 40), (false, 40), (true, 498), (false, 498)] {
            for mode in [0_u8, 1, 2] {
                assert_order_perm_matches_ground_truth(&db, asc, offset, 5, mode);
            }
        }
    }
}
