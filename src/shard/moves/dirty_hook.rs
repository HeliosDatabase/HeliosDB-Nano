//! `WriteGate` dirty-key hook (`designs/shard-node.md` §12.4).
//!
//! Active ONLY while `ShardMapView::any_exporting_or_handover` is true.
//! Appends `shard:dirty:{move_id}:{seq:020}` records into the SAME `WriteBatch`
//! for every main-branch `data:{table}:{row}` write or delete whose old or new
//! image falls in an `exporting` or `handover` slot range.

use std::sync::atomic::Ordering;

use rocksdb::{WriteBatch, WriteBatchIterator, DB};

use super::records::{dirty_record_key, DirtyEntry};
use crate::shard::guard::slot_for_key_values;
use crate::shard::map::SlotState;
use crate::storage::shard_catalog::{self, TableShardClass};
use crate::storage::StorageEngine;
use crate::{Result, Value};

struct DataRowTouch {
    key: Box<[u8]>,
    new_value: Option<Box<[u8]>>,
}

struct TouchCollector(Vec<DataRowTouch>);

impl WriteBatchIterator for TouchCollector {
    fn put(&mut self, key: Box<[u8]>, value: Box<[u8]>) {
        if key.starts_with(b"data:") {
            self.0.push(DataRowTouch {
                key,
                new_value: Some(value),
            });
        }
    }

    fn delete(&mut self, key: Box<[u8]>) {
        if key.starts_with(b"data:") {
            self.0.push(DataRowTouch { key, new_value: None });
        }
    }
}

/// Inspect `batch` before `WriteGate` applies it and append `shard:dirty:{move_id}:{seq:020}`
/// entries for any sharded-table row whose pre-image or post-image maps to an exporting range.
pub fn append_dirty_keys_to_batch(engine: &StorageEngine, db: &DB, batch: &mut WriteBatch) -> Result<()> {
    let map_view = engine.shard_state().map.load();
    if !map_view.any_exporting_or_handover {
        return Ok(());
    }

    let mut collector = TouchCollector(Vec::new());
    batch.iterate(&mut collector);
    if collector.0.is_empty() {
        return Ok(());
    }

    let shard_state = engine.shard_state();

    for touch in collector.0 {
        let Some(table) = parse_main_data_table(&touch.key) else {
            continue;
        };
        let TableShardClass::Sharded(info) = shard_catalog::table_shard_class(engine, table)? else {
            continue;
        };
        let schema = engine.catalog().get_table_schema(table)?;
        let pk_indices: Vec<usize> = schema
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.primary_key)
            .map(|(i, _)| i)
            .collect();
        if pk_indices.is_empty() {
            continue;
        }

        // Combined decode indices: shard key columns + PK columns.
        let mut old_move_and_pk: Option<(uuid::Uuid, Vec<Value>)> = None;
        if let Some(old_raw) = db.get(&touch.key)? {
            if let Ok((slot, pk_vals)) =
                decode_slot_and_pk(engine, &old_raw, &info, &pk_indices, schema.columns.len(), table)
            {
                if let Some(r) = map_view.range_for_slot(slot) {
                    if matches!(r.state, SlotState::Exporting | SlotState::Handover) {
                        if let Some(mid) = r.move_id {
                            old_move_and_pk = Some((mid, pk_vals));
                        }
                    }
                }
            }
        }

        let mut new_move_and_pk: Option<(uuid::Uuid, Vec<Value>)> = None;
        if let Some(ref new_raw) = touch.new_value {
            if let Ok((slot, pk_vals)) =
                decode_slot_and_pk(engine, new_raw, &info, &pk_indices, schema.columns.len(), table)
            {
                if let Some(r) = map_view.range_for_slot(slot) {
                    if matches!(r.state, SlotState::Exporting | SlotState::Handover) {
                        if let Some(mid) = r.move_id {
                            new_move_and_pk = Some((mid, pk_vals));
                        }
                    }
                }
            }
        }

        if let Some((mid, old_pk)) = old_move_and_pk {
            let same_as_new = new_move_and_pk
                .as_ref()
                .is_some_and(|(nmid, npk)| *nmid == mid && *npk == old_pk);
            let seq = shard_state.dirty_seq.fetch_add(1, Ordering::AcqRel).saturating_add(1);
            let entry = DirtyEntry {
                table: info.root.clone(),
                pk_values: old_pk,
            };
            batch.put(dirty_record_key(mid, seq), entry.encode()?);
            if same_as_new {
                continue;
            }
        }

        if let Some((mid, new_pk)) = new_move_and_pk {
            let seq = shard_state.dirty_seq.fetch_add(1, Ordering::AcqRel).saturating_add(1);
            let entry = DirtyEntry {
                table: info.root.clone(),
                pk_values: new_pk,
            };
            batch.put(dirty_record_key(mid, seq), entry.encode()?);
        }
    }

    Ok(())
}

fn decode_slot_and_pk(
    engine: &StorageEngine,
    raw_val: &[u8],
    info: &shard_catalog::ShardKeyInfo,
    pk_indices: &[usize],
    total_cols: usize,
    table: &str,
) -> Result<(u16, Vec<Value>)> {
    let sk_vals = engine.decode_rowstore_key_columns_for_shard(raw_val, &info.key_indices, total_cols, table)?;
    let slot = slot_for_key_values(info, &sk_vals)?;
    let pk_vals = engine.decode_rowstore_key_columns_for_shard(raw_val, pk_indices, total_cols, table)?;
    Ok((slot, pk_vals))
}

fn parse_main_data_table(key: &[u8]) -> Option<&str> {
    let rest = key.strip_prefix(b"data:")?;
    let s = std::str::from_utf8(rest).ok()?;
    let pos = s.rfind(':')?;
    let table = s.get(..pos)?;
    let row_part = s.get(pos + 1..)?;
    if table.is_empty() || row_part.is_empty() || !row_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(table)
}
