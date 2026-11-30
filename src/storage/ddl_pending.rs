//! Crash-safe pending build markers (`meta:ddl_pending:`) for multi-group derived index
//! builds (`designs/ddl-txn.md` §3.1).
//!
//! Persistent vector index creation writes graph batches ahead of the owning `DdlBatch`
//! that publishes `meta:index:<name>`. Recording `meta:ddl_pending:<name>` first — and
//! deleting it inside the `DdlBatch` — lets reopen sweep any orphan `hnsw:<name>:*` or
//! `__vidx:*` keys left behind by an interrupted build.

use rocksdb::{Direction, IteratorMode, WriteBatch};
use serde::{Deserialize, Serialize};

use super::ddl_batch;
use super::engine::StorageEngine;
use super::time_travel::bounded_read_options;
use crate::{Error, Result};

/// Prefix of every pending multi-group DDL build intent.
pub const DDL_PENDING_PREFIX: &str = "meta:ddl_pending:";

const PENDING_CLEANUP_CHUNK_KEYS: usize = 2_000;

/// Durable record of a multi-group derived build in flight.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PendingDdlBuild {
    VectorIndexBuild { index_name: String, table_name: String },
}

/// Key for a pending build record.
pub fn pending_key(id: &str) -> Vec<u8> {
    format!("{DDL_PENDING_PREFIX}{id}").into_bytes()
}

/// Write a pending-build intent before populating persistent vector index storage,
/// returning the pending record key so the caller can stage `ddl.delete(&key)` in `DdlBatch`.
pub fn record_vector_index_pending(engine: &StorageEngine, index_name: &str, table_name: &str) -> Result<Vec<u8>> {
    let key = pending_key(index_name);
    let record = PendingDdlBuild::VectorIndexBuild {
        index_name: index_name.to_string(),
        table_name: table_name.to_string(),
    };
    let encoded = bincode::serialize(&record)
        .map_err(|e| Error::storage(format!("failed to serialize pending DDL record: {e}")))?;
    let _allowed =
        ddl_batch::allow_side_write("persistent vector index pending-build marker written before graph batches");
    engine.put(&key, &encoded)?;
    super::crash_point::hit("hnsw_pending", index_name);
    Ok(key)
}

/// Reclaim any unfinished multi-group DDL builds left behind by a prior crash.
pub fn sweep_pending_ddl_builds(engine: &StorageEngine) -> Result<usize> {
    if engine.is_physical_standby() || engine.physical_snapshot_mode() {
        return Ok(0);
    }

    let entries = engine.meta_blobs_with_prefix(DDL_PENDING_PREFIX)?;
    if entries.is_empty() {
        return Ok(0);
    }

    let mut reclaimed = 0usize;
    for (suffix, bytes) in entries {
        let full_key = format!("{DDL_PENDING_PREFIX}{suffix}").into_bytes();
        let record: PendingDdlBuild = match bincode::deserialize(&bytes) {
            Ok(rec) => rec,
            Err(e) => {
                tracing::warn!("removing unreadable pending DDL build record '{DDL_PENDING_PREFIX}{suffix}': {e}");
                engine.delete(&full_key)?;
                continue;
            }
        };

        match record {
            PendingDdlBuild::VectorIndexBuild { index_name, .. } => {
                let index_def_key = format!("meta:index:{index_name}").into_bytes();
                let def_exists = engine.get(&index_def_key)?.is_some();
                if !def_exists {
                    let vidx_prefix = format!("__vidx:{index_name}:");
                    delete_prefix_chunked(engine, vidx_prefix.as_bytes())?;
                    engine.delete(&format!("vecsnap:{index_name}").into_bytes())?;
                    engine.delete(&format!("vecsnapv:{index_name}").into_bytes())?;
                    reclaimed += 1;
                }
                engine.delete(&full_key)?;
            }
        }
    }

    Ok(reclaimed)
}

fn delete_prefix_chunked(engine: &StorageEngine, prefix: &[u8]) -> Result<()> {
    loop {
        let db = engine.db();
        let iter = db.iterator_opt(
            IteratorMode::From(prefix, Direction::Forward),
            bounded_read_options(prefix),
        );
        let mut batch = WriteBatch::default();
        let mut count = 0usize;
        for item in iter {
            let (k, _) = item.map_err(|e| Error::storage(format!("pending DDL sweep scan failed: {e}")))?;
            if !k.starts_with(prefix) {
                break;
            }
            batch.delete(&k);
            count += 1;
            if count >= PENDING_CLEANUP_CHUNK_KEYS {
                break;
            }
        }
        drop(db);
        if count == 0 {
            break;
        }
        engine.write_batch_direct(batch)?;
        if count < PENDING_CLEANUP_CHUNK_KEYS {
            break;
        }
    }
    Ok(())
}
