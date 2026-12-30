#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
//! Direct `rocksdb::SstFileWriter` bulk `COPY` engine (Wave 5C).
//!
//! Serializes and sorts large `COPY FROM STDIN` batches (`>= 16_384` rows) across all cores
//! with `rayon` directly into a temporary RocksDB SST file (LZ4-compressed), then ingests it
//! in O(1) via `ingest_external_file_opts(set_move_files = true)` on the database filesystem.
//! Companion `vmeta:` copy markers, row counters, and `snapshot:` records ride a tiny durable
//! `WriteBatch` through `WriteGate` BEFORE ingest so any preceding `TRUNCATE` tombstones carry
//! strictly lower sequence numbers and crash recovery stays atomic.

use std::path::{Path, PathBuf};

use rayon::prelude::*;

use crate::{Error, Result, Tuple};

/// Minimum batch size that routes through direct SST file generation instead of WAL WriteBatch.
pub const SST_BULK_COPY_MIN_ROWS: usize = 16_384;

/// RAII guard for a staged external `.sst` file on the DB filesystem.
#[derive(Debug)]
pub struct SstTempFile {
    pub path: PathBuf,
    armed: bool,
}

impl SstTempFile {
    pub fn new(stage_dir: &Path) -> Self {
        let name = format!("hdb_bulk_{}.sst", uuid::Uuid::new_v4());
        Self {
            path: stage_dir.join(name),
            armed: true,
        }
    }

    pub fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for SstTempFile {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Staged in-transaction bulk `COPY` waiting for `COMMIT` SST ingestion.
///
/// Keeps `(key, bincode_value)` pairs until commit/rollback purely so any intra-transaction
/// `SELECT`, `UPDATE`, `DELETE`, `SAVEPOINT`, or fallback WAL mode can lazily materialize rows
/// into `Transaction::insert_log` with identical MVCC/read-your-own-writes semantics.
/// When streaming autocommit `COPY` cannot encounter intra-txn reads/savepoints and does not
/// require commit-time materialization, `rows_kv` is omitted and `row_count` tracks the count.
#[derive(Debug)]
pub struct PendingSstCopy {
    pub table_name: String,
    pub sst_file: SstTempFile,
    pub first_row_id: u64,
    pub last_row_id: u64,
    pub row_count: usize,
    pub rows_kv: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Serialize `prepared` rows in parallel, sort by RocksDB `data:<table>:<id>` key, and write
/// a sorted external `.sst` file into `stage_dir` using `compression`.
pub fn build_sorted_table_sst(
    stage_dir: &Path,
    table_name: &str,
    prepared: &[(u64, Tuple)],
    compression: crate::config::CompressionType,
    row_format_v2: bool,
    keep_rows_kv: bool,
) -> Result<(SstTempFile, Vec<(Vec<u8>, Vec<u8>)>, u64, u64)> {
    if prepared.is_empty() {
        return Err(Error::storage("Cannot build empty bulk SST file"));
    }

    let prefix = format!("data:{table_name}:");
    let prefix_bytes = prefix.as_bytes();
    let mut first_row_id = u64::MAX;
    let mut last_row_id = 0_u64;
    for (rid, _) in prepared {
        first_row_id = first_row_id.min(*rid);
        last_row_id = last_row_id.max(*rid);
    }

    let mut rows_kv: Vec<(Vec<u8>, Vec<u8>)> = prepared
        .par_iter()
        .map(|(row_id, tuple)| {
            let mut itoa_buf = itoa::Buffer::new();
            let id_str = itoa_buf.format(*row_id);
            let mut key = Vec::with_capacity(prefix_bytes.len() + id_str.len());
            key.extend_from_slice(prefix_bytes);
            key.extend_from_slice(id_str.as_bytes());
            let val = super::row_format_v2::encode_row_for_storage(tuple, row_format_v2)?;
            Ok((key, val))
        })
        .collect::<Result<Vec<_>>>()?;

    rows_kv.par_sort_unstable_by(|a, b| a.0.cmp(&b.0));

    let sst_file = SstTempFile::new(stage_dir);
    let mut opts = rocksdb::Options::default();
    let db_compression = match compression {
        crate::config::CompressionType::None => rocksdb::DBCompressionType::None,
        crate::config::CompressionType::Lz4 => rocksdb::DBCompressionType::Lz4,
        crate::config::CompressionType::Zstd => rocksdb::DBCompressionType::Zstd,
    };
    opts.set_compression_type(db_compression);
    opts.set_prefix_extractor(rocksdb::SliceTransform::create_fixed_prefix(5));
    opts.set_block_based_table_factory(&super::StorageEngine::build_oltp_block_options(None));
    let mut writer = rocksdb::SstFileWriter::create(&opts);
    writer
        .open(&sst_file.path)
        .map_err(|e| Error::storage(format!("Failed to open SstFileWriter: {e}")))?;

    let wv = crate::write_volume::enabled();
    let mut wv_bytes = 0u64;
    for (k, v) in &rows_kv {
        writer
            .put(k, v)
            .map_err(|e| Error::storage(format!("Failed to write SST entry: {e}")))?;
        if wv {
            crate::write_volume::add_row();
            wv_bytes += (k.len() + v.len()) as u64;
        }
    }
    if wv {
        crate::write_volume::add(crate::write_volume::Category::Data, wv_bytes);
    }

    writer
        .finish()
        .map_err(|e| Error::storage(format!("Failed to finish SST file: {e}")))?;

    let retained_kv = if keep_rows_kv { rows_kv } else { Vec::new() };
    Ok((sst_file, retained_kv, first_row_id, last_row_id))
}

/// Move and ingest a completed external `.sst` file into RocksDB atomically.
pub fn ingest_sst_file(db: &rocksdb::DB, sst_file: &mut SstTempFile) -> Result<()> {
    let mut opts = rocksdb::IngestExternalFileOptions::default();
    opts.set_move_files(true);
    opts.set_snapshot_consistency(true);
    opts.set_allow_global_seqno(true);
    opts.set_allow_blocking_flush(true);
    db.ingest_external_file_opts(&opts, vec![&sst_file.path])
        .map_err(|e| Error::storage(format!("Failed to ingest SST file: {e}")))?;
    sst_file.disarm();
    Ok(())
}
