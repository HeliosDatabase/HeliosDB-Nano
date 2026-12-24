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

enum CachedSortInt {
    Null,
    Int(i64),
}

#[inline]
fn extract_cached_int(val: Option<&Value>) -> Option<CachedSortInt> {
    match val {
        Some(Value::Null) => Some(CachedSortInt::Null),
        Some(Value::Int2(v)) => Some(CachedSortInt::Int(i64::from(*v))),
        Some(Value::Int4(v)) => Some(CachedSortInt::Int(i64::from(*v))),
        Some(Value::Int8(v)) => Some(CachedSortInt::Int(*v)),
        _ => None,
    }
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

        let missing = self.missing_values(table_name)?;
        let missing_ref = missing.as_deref();
        // `k` comes from the statement: it bounds the heap, it does not size it.
        let mut heap: BinaryHeap<RangeTopKItem> = BinaryHeap::with_capacity(k.saturating_add(1).min(1024));
        let mut key_buf = Vec::with_capacity(16 + table_name.len() + 20);
        let mut used_smfi_stamp: Option<(u64, u64)> = None;
        let mut used_pk_col: Option<(usize, DataType)> = None;

        if let Some((pk_col_idx, ref pk_col_type)) = single_int_pk {
            if let Some(dense_pk_range) = self
                .art_index_manager
                .try_resolve_table_pk_int_range_for_topk(table_name, index_name, lower, upper)
            {
                match dense_pk_range {
                    DensePkIntRangeForTopK::Empty => return Ok(Some(Vec::new())),
                    DensePkIntRangeForTopK::Affine {
                        start_key,
                        start_row_id,
                        count,
                        built_epoch,
                        epoch_arc,
                    } => {
                        if count == 0 {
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
            let mut row_ids = self
                .art_index_manager
                .index_range_scan_row_ids(index_name, lower, upper, true, None);
            if row_ids.is_empty() {
                return Ok(Some(Vec::new()));
            }
            if !row_ids.windows(2).all(|w| matches!(w, [a, b] if a < b)) {
                row_ids.sort_unstable();
                row_ids.dedup();
            }

            if let Some((stamp, acc)) = self.implicit_smfi().get_or_prepare_dense_int_for_topk_with_proj(
                self,
                table_name,
                schema,
                sort_column,
                &output_decode_columns,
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
                        && super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(self, table_name)
                            == Some(stamp)
                    {
                        used_smfi_stamp = Some(stamp);
                    } else {
                        heap.clear();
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
                let snapshot = self.db.snapshot();
                let mut raw_iter: Option<rocksdb::DBRawIteratorWithThreadMode<'_, rocksdb::DB>> = None;
                let mut prev_missed_row_id: Option<u64> = None;

                for row_id in row_ids {
                    let sort_key = if let Some(cached) = self.row_cache.get_arc(table_name, row_id) {
                        let shaped = self.shaped_row_arc(table_name, schema.columns.len(), cached)?;
                        match extract_cached_int(shaped.values.get(sort_column)) {
                            Some(CachedSortInt::Null) => None,
                            Some(CachedSortInt::Int(v)) => Some(v),
                            None => return Ok(None),
                        }
                    } else {
                        write_data_key_into(&mut key_buf, table_name, row_id);
                        let iter = raw_iter.get_or_insert_with(|| {
                            let mut read_opts = ReadOptions::default();
                            read_opts.set_snapshot(&snapshot);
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
                        match decoded {
                            Some(DecodedNumericValue::Int(v)) => Some(v),
                            Some(DecodedNumericValue::Null) => None,
                            _ => return Ok(None),
                        }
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
            let winner_ids: Vec<u64> = winners.iter().map(|w| w.row_id).collect();
            let fetched = self.get_rows_by_ids_projected_batch_with_const(
                table_name,
                &winner_ids,
                schema,
                Some(&output_decode_columns),
                None,
                None,
            )?;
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

        if let Some(stamp) = used_smfi_stamp {
            if super::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(self, table_name) != Some(stamp) {
                return Ok(None);
            }
        }

        Ok(Some(tuples))
    }
}
