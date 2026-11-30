//! Durable online slot-range move records (`shard:move:{id}`) and source dirty-row
//! delta logs (`shard:dirty:{id}:{seq:020}`), both classified as `KeyClass::ShardMove`.

use std::collections::BTreeMap;

use rocksdb::{ReadOptions, WriteBatch, WriteOptions, DB};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::standby_posture::format_lsn;
use crate::storage::StorageEngine;
use crate::{Error, Result, Tuple, Value};

/// Prefix of durable move records (`shard:move:{move_id}`).
pub const MOVE_RECORD_PREFIX: &[u8] = b"shard:move:";

/// Prefix of source dirty-row delta records (`shard:dirty:{move_id}:{seq:020}`).
pub const DIRTY_RECORD_PREFIX: &[u8] = b"shard:dirty:";

const RECORD_VERSION_BYTE: u8 = 1;

/// Side of a move or range-cleanup job on this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MoveSide {
    Source,
    Target,
    Drop,
}

impl MoveSide {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Target => "target",
            Self::Drop => "drop",
        }
    }
}

/// Lifecycle state of a move or drop job (`designs/shard-node.md` §14.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MoveState {
    // Target states
    Copying,
    CatchingUp,
    Prepared,
    Done,
    Failed,
    // Source states
    Exporting,
    Handover,
    Exported,
    // Shared terminal state
    Aborted,
    // Drop job states
    Dropping,
    Dropped,
}

impl MoveState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Copying => "copying",
            Self::CatchingUp => "catching_up",
            Self::Prepared => "prepared",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Exporting => "exporting",
            Self::Handover => "handover",
            Self::Exported => "exported",
            Self::Aborted => "aborted",
            Self::Dropping => "dropping",
            Self::Dropped => "dropped",
        }
    }

    pub const fn is_active(self) -> bool {
        matches!(
            self,
            Self::Copying
                | Self::CatchingUp
                | Self::Prepared
                | Self::Failed
                | Self::Exporting
                | Self::Handover
                | Self::Dropping
        )
    }

    pub const fn is_abortable(self) -> bool {
        matches!(
            self,
            Self::Copying | Self::CatchingUp | Self::Failed | Self::Exporting | Self::Handover
        )
    }
}

/// Durable JSON record stored under `shard:move:{move_id}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MoveRecord {
    pub move_id: Uuid,
    pub side: MoveSide,
    pub first_slot: u16,
    pub last_slot: u16,
    pub state: MoveState,
    #[serde(default)]
    pub peer_shard_id: Option<String>,
    #[serde(default)]
    pub peer_node_id: Option<String>,
    #[serde(default)]
    pub peer_addresses: Vec<String>,
    #[serde(default)]
    pub peer_epoch: Option<u64>,
    pub started_at: i64,
    pub updated_at: i64,
    #[serde(default)]
    pub rows_copied: u64,
    #[serde(default)]
    pub bytes_copied: u64,
    #[serde(default)]
    pub pending_changes_cached: u64,
    #[serde(default)]
    pub source_position: Option<u64>,
    #[serde(default)]
    pub handover_position: Option<u64>,
    #[serde(default)]
    pub shard_map_version_after: Option<u64>,
    #[serde(default)]
    pub standby_acknowledged: bool,
    #[serde(default)]
    pub target_done: bool,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub freeze_ms: Option<i64>,
    #[serde(default)]
    pub no_server_ms: Option<i64>,
    #[serde(default)]
    pub copy_ms: Option<i64>,
    #[serde(default)]
    pub catchup_ms: Option<i64>,
    #[serde(default)]
    pub handover_ms: Option<i64>,
    #[serde(default)]
    pub abort_reason: Option<String>,
    /// Per-table last copied `row_id` cursor on target (`u64::MAX` means table copy completed).
    #[serde(default)]
    pub table_cursors: BTreeMap<String, u64>,
    /// Highest `shard:dirty:` sequence durably applied and acknowledged on target.
    #[serde(default)]
    pub acked_dirty_seq: u64,
}

impl MoveRecord {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let json = serde_json::to_vec(self).map_err(|e| Error::storage(format!("move record encode error: {e}")))?;
        let mut out = Vec::with_capacity(1 + json.len());
        out.push(RECORD_VERSION_BYTE);
        out.extend_from_slice(&json);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let Some((&ver, body)) = bytes.split_first() else {
            return Err(Error::storage("move record is empty"));
        };
        if ver != RECORD_VERSION_BYTE {
            return Err(Error::storage(format!("unsupported move record version {ver}")));
        }
        serde_json::from_slice(body).map_err(|e| Error::storage(format!("move record decode error: {e}")))
    }
}

/// One changed row's primary-key entry stored under `shard:dirty:{move_id}:{seq:020}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirtyEntry {
    pub table: String,
    pub pk_values: Vec<Value>,
}

impl DirtyEntry {
    pub fn encode(&self) -> Result<Vec<u8>> {
        bincode::serialize(self).map_err(|e| Error::storage(format!("dirty entry encode error: {e}")))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        bincode::deserialize(bytes).map_err(|e| Error::storage(format!("dirty entry decode error: {e}")))
    }
}

/// Build `shard:move:{move_id}` key bytes.
pub fn move_record_key(move_id: Uuid) -> Vec<u8> {
    let mut k = Vec::with_capacity(MOVE_RECORD_PREFIX.len() + 36);
    k.extend_from_slice(MOVE_RECORD_PREFIX);
    k.extend_from_slice(move_id.to_string().as_bytes());
    k
}

/// Build `shard:dirty:{move_id}:{seq:020}` key bytes.
pub fn dirty_record_key(move_id: Uuid, seq: u64) -> Vec<u8> {
    let suffix = format!("{move_id}:{seq:020}");
    let mut k = Vec::with_capacity(DIRTY_RECORD_PREFIX.len() + suffix.len());
    k.extend_from_slice(DIRTY_RECORD_PREFIX);
    k.extend_from_slice(suffix.as_bytes());
    k
}

/// Prefix `shard:dirty:{move_id}:` for scanning one move's dirty log.
pub fn dirty_move_prefix(move_id: Uuid) -> Vec<u8> {
    let suffix = format!("{move_id}:");
    let mut k = Vec::with_capacity(DIRTY_RECORD_PREFIX.len() + suffix.len());
    k.extend_from_slice(DIRTY_RECORD_PREFIX);
    k.extend_from_slice(suffix.as_bytes());
    k
}

fn prefix_upper_bound(prefix: &[u8]) -> Vec<u8> {
    let mut ub = prefix.to_vec();
    for b in ub.iter_mut().rev() {
        if *b < u8::MAX {
            *b += 1;
            return ub;
        }
    }
    ub.push(0);
    ub
}

/// Read one `MoveRecord` by `move_id`.
pub fn read_move_record(db: &DB, move_id: Uuid) -> Result<Option<MoveRecord>> {
    let key = move_record_key(move_id);
    match db
        .get(&key)
        .map_err(|e| Error::storage(format!("move record read failed: {e}")))?
    {
        Some(bytes) => MoveRecord::decode(&bytes).map(Some),
        None => Ok(None),
    }
}

/// Persist `rec` durably via `WriteGate`.
pub fn write_move_record(engine: &StorageEngine, rec: &MoveRecord) -> Result<()> {
    let key = move_record_key(rec.move_id);
    let val = rec.encode()?;
    let mut opts = WriteOptions::default();
    if !engine.is_in_memory() {
        opts.set_sync(true);
    }
    engine.write_gate().put(engine.db().as_ref(), &key, &val, Some(&opts))
}

/// Enumerate all `MoveRecord` entries on `db`, sorted by `(started_at, move_id)`.
pub fn list_move_records(db: &DB) -> Result<Vec<MoveRecord>> {
    let mut opts = ReadOptions::default();
    opts.set_total_order_seek(true);
    let upper = prefix_upper_bound(MOVE_RECORD_PREFIX);
    opts.set_iterate_upper_bound(upper.clone());
    let mut iter = db.raw_iterator_opt(opts);
    iter.seek(MOVE_RECORD_PREFIX);
    let mut out = Vec::new();
    while iter.valid() {
        let Some(k) = iter.key() else {
            break;
        };
        if !k.starts_with(MOVE_RECORD_PREFIX) || k >= upper.as_slice() {
            break;
        }
        if let Some(v) = iter.value() {
            out.push(MoveRecord::decode(v)?);
        }
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("move record scan error: {e}")))?;
    out.sort_by(|a, b| a.started_at.cmp(&b.started_at).then_with(|| a.move_id.cmp(&b.move_id)));
    Ok(out)
}

/// Return the highest sequence number currently stored under `shard:dirty:*` (for seeding `dirty_seq` at open).
pub fn max_dirty_sequence_in_db(db: &DB) -> Result<u64> {
    let mut opts = ReadOptions::default();
    opts.set_total_order_seek(true);
    let upper = prefix_upper_bound(DIRTY_RECORD_PREFIX);
    opts.set_iterate_upper_bound(upper.clone());
    let mut iter = db.raw_iterator_opt(opts);
    iter.seek(DIRTY_RECORD_PREFIX);
    let mut max_seq = 0u64;
    while iter.valid() {
        let Some(k) = iter.key() else {
            break;
        };
        if !k.starts_with(DIRTY_RECORD_PREFIX) || k >= upper.as_slice() {
            break;
        }
        if let Some(seq) = parse_dirty_seq(k) {
            max_seq = max_seq.max(seq);
        }
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("dirty record scan error: {e}")))?;
    Ok(max_seq)
}

pub fn parse_dirty_seq(key: &[u8]) -> Option<u64> {
    let rest = key.strip_prefix(DIRTY_RECORD_PREFIX)?;
    let s = std::str::from_utf8(rest).ok()?;
    let (_, seq_str) = s.rsplit_once(':')?;
    seq_str.parse::<u64>().ok()
}

/// Count unacknowledged `shard:dirty:{move_id}:*` entries on `db`.
pub fn count_dirty_records(db: &DB, move_id: Uuid) -> Result<u64> {
    let prefix = dirty_move_prefix(move_id);
    let upper = prefix_upper_bound(&prefix);
    let mut opts = ReadOptions::default();
    opts.set_total_order_seek(true);
    opts.set_iterate_upper_bound(upper.clone());
    let mut iter = db.raw_iterator_opt(opts);
    iter.seek(&prefix);
    let mut count = 0u64;
    while iter.valid() {
        let Some(k) = iter.key() else {
            break;
        };
        if !k.starts_with(&prefix) || k >= upper.as_slice() {
            break;
        }
        count = count.saturating_add(1);
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("dirty count scan error: {e}")))?;
    Ok(count)
}

/// Read up to `limit` dirty entries (`seq > after_seq`) for `move_id`, plus total remaining count.
pub fn scan_dirty_records(
    db: &DB,
    move_id: Uuid,
    after_seq: u64,
    limit: usize,
) -> Result<(Vec<(u64, DirtyEntry)>, u64)> {
    let start_key = dirty_record_key(move_id, after_seq.saturating_add(1));
    let prefix = dirty_move_prefix(move_id);
    let upper = prefix_upper_bound(&prefix);
    let mut opts = ReadOptions::default();
    opts.set_total_order_seek(true);
    opts.set_iterate_upper_bound(upper.clone());
    let mut iter = db.raw_iterator_opt(opts);
    iter.seek(&start_key);
    let mut batch = Vec::new();
    let mut remaining_after_batch = 0u64;
    while iter.valid() {
        let Some(k) = iter.key() else {
            break;
        };
        if !k.starts_with(&prefix) || k >= upper.as_slice() {
            break;
        }
        if batch.len() < limit {
            if let (Some(seq), Some(val)) = (parse_dirty_seq(k), iter.value()) {
                let opened = crate::storage::tde::open_db_ref(db, k, val)?;
                batch.push((seq, DirtyEntry::decode(&opened)?));
            }
        } else {
            remaining_after_batch = remaining_after_batch.saturating_add(1);
        }
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("dirty scan error: {e}")))?;
    Ok((batch, remaining_after_batch))
}

/// Delete all `shard:dirty:{move_id}:{seq}` keys with `seq <= through_seq` via `WriteGate`.
pub fn delete_dirty_records_through(engine: &StorageEngine, move_id: Uuid, through_seq: u64) -> Result<u64> {
    if through_seq == 0 {
        return Ok(0);
    }
    let prefix = dirty_move_prefix(move_id);
    let end_inclusive = dirty_record_key(move_id, through_seq);
    let upper = prefix_upper_bound(&prefix);
    let db = engine.db();
    let mut opts = ReadOptions::default();
    opts.set_total_order_seek(true);
    opts.set_iterate_upper_bound(upper.clone());
    let mut iter = db.raw_iterator_opt(opts);
    iter.seek(&prefix);
    let mut keys = Vec::new();
    while iter.valid() {
        let Some(k) = iter.key() else {
            break;
        };
        if !k.starts_with(&prefix) || k > end_inclusive.as_slice() {
            break;
        }
        keys.push(k.to_vec());
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("dirty delete scan error: {e}")))?;
    if keys.is_empty() {
        return Ok(0);
    }
    let count = keys.len() as u64;
    let mut batch = WriteBatch::default();
    for k in keys {
        batch.delete(k);
    }
    engine.write_gate().write(engine.db().as_ref(), batch, None)?;
    Ok(count)
}

/// Collect all `shard:dirty:{move_id}:*` keys (for atomic abort cleanup).
pub fn collect_all_dirty_keys(db: &DB, move_id: Uuid) -> Result<Vec<Vec<u8>>> {
    let prefix = dirty_move_prefix(move_id);
    let upper = prefix_upper_bound(&prefix);
    let mut opts = ReadOptions::default();
    opts.set_total_order_seek(true);
    opts.set_iterate_upper_bound(upper.clone());
    let mut iter = db.raw_iterator_opt(opts);
    iter.seek(&prefix);
    let mut keys = Vec::new();
    while iter.valid() {
        let Some(k) = iter.key() else {
            break;
        };
        if !k.starts_with(&prefix) || k >= upper.as_slice() {
            break;
        }
        keys.push(k.to_vec());
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("dirty collect scan error: {e}")))?;
    Ok(keys)
}

/// Produce rows for `hdb_shard_moves` (`src/shard/views.rs` 27-column schema).
pub fn moves_view_rows(engine: &StorageEngine, show_sensitive: bool) -> Result<Vec<Tuple>> {
    let records = list_move_records(engine.db().as_ref())?;
    let mut out = Vec::with_capacity(records.len());
    for r in records {
        let pending = match r.side {
            MoveSide::Source if matches!(r.state, MoveState::Exporting | MoveState::Handover) => {
                count_dirty_records(engine.db().as_ref(), r.move_id)?
            }
            _ => r.pending_changes_cached,
        };
        let peer_addr = if show_sensitive && !r.peer_addresses.is_empty() {
            Value::String(r.peer_addresses.join(","))
        } else {
            Value::Null
        };
        let last_err = if show_sensitive {
            r.last_error.map_or(Value::Null, Value::String)
        } else {
            Value::Null
        };
        out.push(Tuple::new(vec![
            Value::String(r.move_id.to_string()),
            Value::String(r.side.as_str().to_string()),
            Value::Int4(i32::from(r.first_slot)),
            Value::Int4(i32::from(r.last_slot)),
            Value::String(r.state.as_str().to_string()),
            r.peer_shard_id.map_or(Value::Null, Value::String),
            r.peer_node_id.map_or(Value::Null, Value::String),
            peer_addr,
            r.peer_epoch.map_or(Value::Null, |e| Value::Int8(e as i64)),
            Value::Int8(r.started_at),
            Value::Int8(r.updated_at),
            Value::Int8(r.rows_copied as i64),
            Value::Int8(r.bytes_copied as i64),
            Value::Int8(pending as i64),
            r.source_position.map_or(Value::Null, |p| Value::String(format_lsn(p))),
            r.handover_position
                .map_or(Value::Null, |p| Value::String(format_lsn(p))),
            r.shard_map_version_after.map_or(Value::Null, |v| Value::Int8(v as i64)),
            Value::Boolean(r.standby_acknowledged),
            Value::Boolean(r.target_done),
            last_err,
            r.freeze_ms.map_or(Value::Null, Value::Int8),
            r.no_server_ms.map_or(Value::Null, Value::Int8),
            r.copy_ms.map_or(Value::Null, Value::Int8),
            r.catchup_ms.map_or(Value::Null, Value::Int8),
            r.handover_ms.map_or(Value::Null, Value::Int8),
            Value::Boolean(r.state.is_abortable()),
            r.abort_reason.map_or(Value::Null, Value::String),
        ]));
    }
    Ok(out)
}
