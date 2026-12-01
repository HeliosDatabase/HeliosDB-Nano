//! Fused index-range + bounded Top-K pushdown (`M5` / windowed `ORDER BY ... LIMIT k`).
//!
//! Avoids cloning full ART keys, scanning/materializing all rows inside a range,
//! and cloning cached `Tuple`s with wide trailing columns (`filler CHAR(84)`).
//! Only the winning `k` rows have their output columns materialized into `Tuple`s.

use std::collections::BinaryHeap;

use rocksdb::ReadOptions;

use super::simd_agg::FixedNumericColumnLayout;
use super::{prefix_decode, StorageEngine};
use crate::storage::prefix_decode::DecodedNumericValue;
use crate::{DataType, Error, Result, Schema, Tuple, Value};

#[derive(Clone, Copy, Debug)]
struct RangeTopKItem {
    sort_key: i64,
    row_id: u64,
    asc: bool,
}

impl RangeTopKItem {
    #[inline]
    fn ord_vs(&self, other_key: i64) -> std::cmp::Ordering {
        if self.asc {
            self.sort_key.cmp(&other_key)
        } else {
            other_key.cmp(&self.sort_key)
        }
    }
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
        self.ord_vs(other.sort_key).then_with(|| self.row_id.cmp(&other.row_id))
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
fn extract_cached_int(val: Option<&Value>) -> Option<i64> {
    match val {
        Some(Value::Int2(v)) => Some(i64::from(*v)),
        Some(Value::Int4(v)) => Some(i64::from(*v)),
        Some(Value::Int8(v)) => Some(*v),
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
        k: usize,
    ) -> Result<Option<Vec<Tuple>>> {
        if self.is_branch_active() || k == 0 {
            if k == 0 {
                return Ok(Some(Vec::new()));
            }
            return Ok(None);
        }
        let Some(sort_col_meta) = schema.columns.get(sort_column) else {
            return Ok(None);
        };
        if sort_col_meta.nullable
            || sort_col_meta.storage_mode != crate::ColumnStorageMode::Default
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

        let mut row_ids = self
            .art_index_manager
            .index_range_scan_row_ids(index_name, lower, upper, true, None);
        if row_ids.is_empty() {
            return Ok(Some(Vec::new()));
        }
        row_ids.sort_unstable();
        row_ids.dedup();

        let missing = self.missing_values(table_name)?;
        let missing_ref = missing.as_deref();
        let fast_layout = self
            .key_manager
            .is_none()
            .then(|| FixedNumericColumnLayout::for_column(schema, sort_column))
            .flatten();

        let mut heap: BinaryHeap<RangeTopKItem> = BinaryHeap::with_capacity(k.saturating_add(1));
        let snapshot = self.db.snapshot();
        let mut raw_iter: Option<rocksdb::DBRawIteratorWithThreadMode<'_, rocksdb::DB>> = None;
        let mut key_buf = Vec::with_capacity(16 + table_name.len() + 20);
        let mut prev_missed_row_id: Option<u64> = None;

        for row_id in row_ids {
            let sort_key = if let Some(cached) = self.row_cache.get_arc(table_name, row_id) {
                let Some(v) = extract_cached_int(cached.values.get(sort_column)) else {
                    return Ok(None);
                };
                v
            } else {
                write_data_key_into(&mut key_buf, table_name, row_id);
                let iter = raw_iter.get_or_insert_with(|| {
                    let mut read_opts = ReadOptions::default();
                    read_opts.set_snapshot(&snapshot);
                    self.db.raw_iterator_opt(read_opts)
                });
                let need_seek = if let Some(prev_id) = prev_missed_row_id {
                    if row_id == prev_id.saturating_add(1) {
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
                    // Concurrent delete or unindexed row: decline gracefully to generic path.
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
                    .or_else(|| prefix_decode::decode_tuple_numeric_column_value(&stored, sort_column, missing_ref));
                match decoded {
                    Some(DecodedNumericValue::Int(v)) => v,
                    _ => return Ok(None),
                }
            };

            let replace = if heap.len() < k {
                true
            } else {
                heap.peek().is_some_and(|top| {
                    if asc {
                        sort_key < top.sort_key
                    } else {
                        sort_key > top.sort_key
                    }
                })
            };
            if replace {
                if heap.len() >= k {
                    heap.pop();
                }
                heap.push(RangeTopKItem { sort_key, row_id, asc });
            }
        }
        drop(raw_iter);

        let winners = heap.into_sorted_vec();
        let mut tuples = Vec::with_capacity(winners.len());
        for entry in winners {
            let decoded_row = if output_decode_columns.is_empty() {
                None
            } else if let Some(cached) = self.row_cache.get_arc(table_name, entry.row_id) {
                let mut vals = Vec::with_capacity(output_decode_columns.len());
                for &col_idx in &output_decode_columns {
                    let Some(v) = cached.values.get(col_idx) else {
                        return Ok(None);
                    };
                    vals.push(v.clone());
                }
                Some(vals)
            } else {
                write_data_key_into(&mut key_buf, table_name, entry.row_id);
                let Some(raw) = self
                    .db
                    .get_pinned(&key_buf)
                    .map_err(|e| Error::storage(format!("RocksDB get failed: {e}")))?
                else {
                    return Ok(None);
                };
                Some(self.decode_rowstore_column_values(
                    &raw,
                    &output_decode_columns,
                    schema.columns.len(),
                    missing_ref,
                )?)
            };

            let mut projected = Vec::with_capacity(output_columns.len());
            for &col_idx in output_columns {
                if col_idx == sort_column {
                    let Some(val) = int_value_for_type(sort_column_type, entry.sort_key) else {
                        return Ok(None);
                    };
                    projected.push(val);
                } else {
                    let Ok(pos) = output_decode_columns.binary_search(&col_idx) else {
                        return Ok(None);
                    };
                    let Some(val) = decoded_row.as_ref().and_then(|vals| vals.get(pos)) else {
                        return Ok(None);
                    };
                    projected.push(val.clone());
                }
            }
            tuples.push(Tuple::with_row_id(projected, entry.row_id));
        }

        Ok(Some(tuples))
    }
}
