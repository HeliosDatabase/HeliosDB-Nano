#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
//! Direct `rocksdb::SstFileWriter` bulk `COPY` engine (Wave 5C).
//!
//! Serializes and sorts large `COPY FROM STDIN` batches (`>= 16_384` rows) across all cores
//! with `rayon` directly into a temporary RocksDB SST file (LZ4-compressed), then ingests it
//! in O(1) via durable `pending_sst:` intent records written in the SAME `WriteBatch` as
//! companion `vmeta:` copy markers, row counters, and `snapshot:` records.
//!
//! Crash safety protocol:
//! 1. Build and fsync the sorted `.sst` file + staging directory entry on disk.
//! 2. Write `pending_sst:<id>` alongside metadata (`counter:`, `vmeta:`, `snapshot:`,
//!    `delete(art_snapshot_marker_key)`) in ONE `WriteBatch`, disarming `SstTempFile`
//!    BEFORE submitting the batch so no drop/error can delete a referenced `.sst` file.
//! 3. Ingest via a hardlink sibling (`<staged>.ingest`, `set_move_files(true)`) or
//!    copy-fallback (`set_move_files(false)`) so `<staged>` remains untouched until
//!    step 4 succeeds.
//! 4. Durably delete `pending_sst:<id>`, and ONLY THEN unlink `<staged>`.
//! 5. On startup, `recover_pending_sst_ingests` finishes any remaining `pending_sst:*`
//!    entries idempotently (even across repeated crashes during recovery), fails loudly
//!    if a referenced `.sst` file is missing, and sweeps unreferenced `hdb_bulk_*` files.

use std::path::{Path, PathBuf};

use rayon::prelude::*;

use crate::{Error, Result, Tuple};

/// Minimum batch size that routes through direct SST file generation instead of WAL WriteBatch.
pub const SST_BULK_COPY_MIN_ROWS: usize = 16_384;

/// Durable prefix for in-flight external SST bulk COPY intent records.
pub const PENDING_SST_PREFIX: &[u8] = b"pending_sst:";

/// Durable intent record written in the SAME `WriteBatch` as bulk COPY metadata
/// (`counter:`, `vmeta:`, `snapshot:`) before ingesting the external `.sst` file.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PendingSstIntent {
    pub id: String,
    pub filename: String,
    pub table_name: String,
    pub first_row_id: u64,
    pub last_row_id: u64,
    pub commit_ts: Option<u64>,
}

/// Build the RocksDB key for a `PendingSstIntent`.
pub fn pending_sst_key(id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(PENDING_SST_PREFIX.len() + id.len());
    key.extend_from_slice(PENDING_SST_PREFIX);
    key.extend_from_slice(id.as_bytes());
    key
}

/// Prefix for staged external `.sst` files written by `v5.3.1`–`v5.6.0`.
/// Never deleted automatically by `v5.6.1+`, because an unreferenced file may
/// be the only surviving copy of rows from an interrupted bulk `COPY`.
pub const LEGACY_BULK_SST_PREFIX: &str = "hdb_bulk_";

/// Prefix for staged external `.sst` files written by `v5.6.1+`.
/// Disjoint from [`LEGACY_BULK_SST_PREFIX`] so unreferenced `v5.6.1+` leftovers
/// (written with `pending_sst:` intents) can be swept safely without touching
/// legacy files from older releases.
pub const STAGED_BULK_SST_PREFIX: &str = "hdb_copy_sst_";

/// RAII guard for a staged external `.sst` file on the DB filesystem.
#[derive(Debug)]
pub struct SstTempFile {
    pub path: PathBuf,
    armed: bool,
}

impl SstTempFile {
    pub fn new(stage_dir: &Path) -> Self {
        let name = format!("{STAGED_BULK_SST_PREFIX}{}.sst", uuid::Uuid::new_v4());
        Self {
            path: stage_dir.join(name),
            armed: true,
        }
    }

    pub fn disarm(&mut self) {
        self.armed = false;
    }

    pub fn file_name_string(&self) -> Result<String> {
        let name = self
            .path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| Error::storage(format!("Invalid staged SST path: {}", self.path.display())))?;
        Ok(name.to_string())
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
#[derive(Debug)]
pub struct PendingSstCopy {
    pub table_name: String,
    pub sst_file: SstTempFile,
    pub first_row_id: u64,
    pub last_row_id: u64,
    pub rows_kv: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Sync a completed `.sst` file and its parent directory so recovery always finds it after a crash.
pub fn sync_sst_file_and_dir(path: &Path) -> Result<()> {
    let file = std::fs::File::open(path)
        .map_err(|e| Error::storage(format!("Failed to open staged SST for fsync {}: {e}", path.display())))?;
    file.sync_all()
        .map_err(|e| Error::storage(format!("Failed to fsync staged SST {}: {e}", path.display())))?;
    drop(file);
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        let dir = std::fs::File::open(parent).map_err(|e| {
            Error::storage(format!(
                "Failed to open SST staging dir for fsync {}: {e}",
                parent.display()
            ))
        })?;
        dir.sync_all().map_err(|e| {
            Error::storage(format!(
                "Failed to fsync SST staging dir {}: {e}",
                parent.display()
            ))
        })?;
    }
    Ok(())
}

fn ingest_sibling_path(staged_path: &Path) -> PathBuf {
    let mut name = staged_path.file_name().unwrap_or_default().to_os_string();
    name.push(".ingest");
    staged_path.with_file_name(name)
}

/// Serialize `prepared` rows in parallel, sort by RocksDB `data:<table>:<id>` key, and write
/// a sorted LZ4-compressed external `.sst` file into `stage_dir`.
pub fn build_sorted_table_sst(
    stage_dir: &Path,
    table_name: &str,
    prepared: &[(u64, Tuple)],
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
            let val = bincode::serialize(tuple)
                .map_err(|e| Error::storage(format!("Failed to serialize tuple for SST: {e}")))?;
            Ok((key, val))
        })
        .collect::<Result<Vec<_>>>()?;

    rows_kv.par_sort_unstable_by(|a, b| a.0.cmp(&b.0));

    let sst_file = SstTempFile::new(stage_dir);
    let mut opts = rocksdb::Options::default();
    opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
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

    Ok((sst_file, rows_kv, first_row_id, last_row_id))
}

/// Prepare a `PendingSstIntent` and its RocksDB key + serialized bytes.
pub fn encode_pending_sst_intent(
    sst_file: &SstTempFile,
    table_name: &str,
    first_row_id: u64,
    last_row_id: u64,
    commit_ts: Option<u64>,
) -> Result<(Vec<u8>, Vec<u8>)> {
    let id = uuid::Uuid::new_v4().to_string();
    let filename = sst_file.file_name_string()?;
    let intent = PendingSstIntent {
        id: id.clone(),
        filename,
        table_name: table_name.to_string(),
        first_row_id,
        last_row_id,
        commit_ts,
    };
    let key = pending_sst_key(&id);
    let val = serde_json::to_vec(&intent)
        .map_err(|e| Error::storage(format!("Failed to encode pending SST intent: {e}")))?;
    Ok((key, val))
}

/// Ingest a staged `.sst` file into RocksDB while keeping `staged_path` completely untouched
/// so startup recovery can idempotently re-ingest if the process crashes before clearing
/// the `pending_sst:` intent record.
pub fn ingest_pending_sst_durable(db: &rocksdb::DB, staged_path: &Path) -> Result<()> {
    let ingest_path = ingest_sibling_path(staged_path);
    let _ = std::fs::remove_file(&ingest_path);

    let mut opts = rocksdb::IngestExternalFileOptions::default();
    opts.set_snapshot_consistency(true);
    opts.set_allow_global_seqno(true);
    opts.set_allow_blocking_flush(true);

    match std::fs::hard_link(staged_path, &ingest_path) {
        Ok(()) => {
            opts.set_move_files(true);
            let res = db
                .ingest_external_file_opts(&opts, vec![&ingest_path])
                .map_err(|e| Error::storage(format!("Failed to ingest SST file: {e}")));
            if res.is_err() {
                let _ = std::fs::remove_file(&ingest_path);
            }
            res
        }
        Err(_) => {
            opts.set_move_files(false);
            db.ingest_external_file_opts(&opts, vec![staged_path])
                .map_err(|e| Error::storage(format!("Failed to ingest SST file (copy fallback): {e}")))
        }
    }
}

/// Remove a staged `.sst` file and any leftover `.ingest` sibling (ignoring `NotFound`).
pub fn remove_staged_sst_files(staged_path: &Path) {
    let _ = std::fs::remove_file(ingest_sibling_path(staged_path));
    let _ = std::fs::remove_file(staged_path);
}

/// Durably delete all `pending_sst:*` intent keys FIRST, and ONLY after that write succeeds,
/// unlink the staged `.sst` files (and any `.ingest` siblings).
pub fn complete_pending_sst_cleanup(
    db: &rocksdb::DB,
    gate: &super::WriteGate,
    intent_keys: &[Vec<u8>],
    staged_paths: &[PathBuf],
    durable_sync: bool,
    memory_write_opts: Option<&rocksdb::WriteOptions>,
) -> Result<()> {
    if !intent_keys.is_empty() {
        let mut clear_batch = rocksdb::WriteBatch::default();
        for key in intent_keys {
            clear_batch.delete(key);
        }
        let mut sync_opts = rocksdb::WriteOptions::default();
        sync_opts.set_sync(true);
        let opts = if let Some(m) = memory_write_opts {
            Some(m)
        } else if durable_sync {
            Some(&sync_opts)
        } else {
            None
        };
        gate.write(db, clear_batch, opts)?;
    }
    #[cfg(test)]
    fault_hooks::run(fault_hooks::Site::AfterClearBeforeUnlink)?;
    for path in staged_paths {
        remove_staged_sst_files(path);
    }
    Ok(())
}

fn validate_intent_filename(filename: &str) -> Result<()> {
    let valid_prefix =
        filename.starts_with(STAGED_BULK_SST_PREFIX) || filename.starts_with(LEGACY_BULK_SST_PREFIX);
    if filename.is_empty()
        || !valid_prefix
        || !Path::new(filename)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
        || filename.contains('/')
        || filename.contains('\\')
        || filename.contains("..")
    {
        return Err(Error::storage(format!(
            "Invalid staged SST filename in pending_sst intent: '{filename}'"
        )));
    }
    Ok(())
}

fn collect_pending_sst_entries(db: &rocksdb::DB) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut read_opts = rocksdb::ReadOptions::default();
    read_opts.set_total_order_seek(true);
    let mut entries = Vec::new();
    let iter = db.iterator_opt(
        rocksdb::IteratorMode::From(PENDING_SST_PREFIX, rocksdb::Direction::Forward),
        read_opts,
    );
    for item in iter {
        let (k, v) = item.map_err(|e| Error::storage(format!("Failed to scan pending_sst intents: {e}")))?;
        if !k.starts_with(PENDING_SST_PREFIX) {
            break;
        }
        entries.push((k.to_vec(), v.to_vec()));
    }
    Ok(entries)
}

/// Refuse read-only / physical-snapshot opens if unrecovered `pending_sst:*` intents exist.
pub fn ensure_no_pending_sst_ingests(db: &rocksdb::DB) -> Result<()> {
    let entries = collect_pending_sst_entries(db)?;
    if !entries.is_empty() {
        return Err(Error::storage(format!(
            "Database has {} unrecovered pending bulk COPY SST file(s); open read-write first to complete recovery",
            entries.len()
        )));
    }
    Ok(())
}

/// Inspect a preserved legacy `hdb_bulk_*.sst` file in a disposable tempdir without
/// modifying or moving the original file. Returns `(table_names, row_count)`.
pub fn inspect_legacy_bulk_sst(path: &Path) -> Result<(String, usize)> {
    let scratch = tempfile::Builder::new()
        .prefix("hdb-legacy-sst-inspect-")
        .tempdir()
        .map_err(|e| Error::storage(format!("Failed to create temp dir to inspect legacy SST: {e}")))?;
    let scratch_sst = scratch.path().join("inspect.sst");
    std::fs::copy(path, &scratch_sst)
        .map_err(|e| Error::storage(format!("Failed to copy legacy SST {}: {e}", path.display())))?;
    let scratch_db_dir = scratch.path().join("db");
    let mut opts = rocksdb::Options::default();
    opts.create_if_missing(true);
    let rdb = rocksdb::DB::open(&opts, &scratch_db_dir)
        .map_err(|e| Error::storage(format!("Failed to open temp DB to inspect legacy SST: {e}")))?;
    let mut ingest_opts = rocksdb::IngestExternalFileOptions::default();
    ingest_opts.set_move_files(false);
    rdb.ingest_external_file_opts(&ingest_opts, vec![scratch_sst])
        .map_err(|e| Error::storage(format!("Failed to read legacy SST {}: {e}", path.display())))?;

    let mut read_opts = rocksdb::ReadOptions::default();
    read_opts.set_total_order_seek(true);
    let mut rows = 0usize;
    let mut tables = std::collections::BTreeSet::new();
    for item in rdb.iterator_opt(rocksdb::IteratorMode::Start, read_opts) {
        let (k, _) =
            item.map_err(|e| Error::storage(format!("Failed to iterate legacy SST {}: {e}", path.display())))?;
        rows += 1;
        if let Ok(key_str) = std::str::from_utf8(&k) {
            if let Some(rest) = key_str.strip_prefix("data:") {
                if let Some((tbl, _rid)) = rest.rsplit_once(':') {
                    tables.insert(tbl.to_string());
                }
            }
        }
    }
    let table_desc = if tables.is_empty() {
        "unknown".to_string()
    } else {
        tables.into_iter().collect::<Vec<_>>().join(",")
    };
    Ok((table_desc, rows))
}

/// Detect and warn about any preserved legacy `hdb_bulk_*.sst` files from `v5.3.1`–`v5.6.0`.
/// Never deletes, moves, or auto-ingests them.
pub fn report_legacy_bulk_sst_files(stage_dir: &Path) -> Vec<(PathBuf, Option<(String, usize)>)> {
    let mut found = Vec::new();
    let Ok(rd) = std::fs::read_dir(stage_dir) else {
        return found;
    };
    let mut paths: Vec<PathBuf> = rd
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if name_str.starts_with(LEGACY_BULK_SST_PREFIX) && name_str.ends_with(".sst") {
                Some(entry.path())
            } else {
                None
            }
        })
        .collect();
    paths.sort();

    for path in paths {
        match inspect_legacy_bulk_sst(&path) {
            Ok((table_name, row_count)) => {
                tracing::warn!(
                    "Legacy bulk COPY SST file '{}' from HeliosDB-Nano v5.3.1-v5.6.0 found \
                     (table='{}', rows={}); kept untouched and NOT auto-ingested. \
                     Keep a backup of the data directory and verify table '{}' before reloading; \
                     contact support@heliosdb.com for recovery assistance.",
                    path.display(),
                    table_name,
                    row_count,
                    table_name,
                );
                found.push((path, Some((table_name, row_count))));
            }
            Err(e) => {
                tracing::warn!(
                    "Legacy bulk COPY SST file '{}' from HeliosDB-Nano v5.3.1-v5.6.0 found \
                     (unreadable/incomplete SST, rows=0: {}); kept untouched and NOT auto-ingested. \
                     Keep a backup of the data directory before reloading; \
                     contact support@heliosdb.com for assistance.",
                    path.display(),
                    e,
                );
                found.push((path, None));
            }
        }
    }
    found
}

/// Complete any pending external SST bulk COPY ingests left by a crash or I/O error,
/// sweep unreferenced `v5.6.1+` (`hdb_copy_sst_*.sst` / `.ingest`) leftovers, and warn
/// about (without deleting or auto-ingesting) any legacy `v5.3.1`–`v5.6.0` `hdb_bulk_*.sst` files.
pub fn recover_pending_sst_ingests(db: &rocksdb::DB, stage_dir: &Path, gate: &super::WriteGate) -> Result<usize> {
    let entries = collect_pending_sst_entries(db)?;
    let mut recovered = 0usize;
    for (key, val) in entries {
        let intent: PendingSstIntent = serde_json::from_slice(&val)
            .map_err(|e| Error::storage(format!("Corrupt pending_sst intent record: {e}")))?;
        validate_intent_filename(&intent.filename)?;
        let staged_path = stage_dir.join(&intent.filename);
        if !staged_path.exists() {
            return Err(Error::storage(format!(
                "Missing staged SST file '{}' for pending bulk COPY recovery on table '{}'",
                staged_path.display(),
                intent.table_name
            )));
        }
        gate.checkpoint_redo_before_ingest(db)?;
        ingest_pending_sst_durable(db, &staged_path)?;
        #[cfg(test)]
        fault_hooks::run(fault_hooks::Site::RecoveryAfterIngestBeforeClear)?;

        let mut clear_batch = rocksdb::WriteBatch::default();
        clear_batch.delete(&key);
        clear_batch.delete(super::index_snapshot::art_snapshot_marker_key(&intent.table_name));
        let mut sync_opts = rocksdb::WriteOptions::default();
        sync_opts.set_sync(true);
        gate.write(db, clear_batch, Some(&sync_opts))?;
        #[cfg(test)]
        fault_hooks::run(fault_hooks::Site::RecoveryAfterClearBeforeUnlink)?;

        remove_staged_sst_files(&staged_path);
        recovered += 1;
    }

    // Sweep unreferenced v5.6.1+ staged files only when zero pending_sst:* records remain.
    // Never delete legacy `hdb_bulk_*.sst` files from v5.3.1-v5.6.0.
    if collect_pending_sst_entries(db)?.is_empty() {
        if let Ok(rd) = std::fs::read_dir(stage_dir) {
            for entry in rd.flatten() {
                let name = entry.file_name();
                let name_str = name.to_string_lossy();
                if name_str.starts_with(STAGED_BULK_SST_PREFIX)
                    && (name_str.ends_with(".sst") || name_str.ends_with(".sst.ingest"))
                {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
    }

    report_legacy_bulk_sst_files(stage_dir);

    Ok(recovered)
}

#[cfg(test)]
pub mod fault_hooks {
    use std::cell::RefCell;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Site {
        BeforeBatchWrite,
        AfterBatchBeforeIngest,
        AfterIngestBeforeClear,
        AfterClearBeforeUnlink,
        RecoveryAfterIngestBeforeClear,
        RecoveryAfterClearBeforeUnlink,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Action {
        Abort,
        Error(&'static str),
    }

    thread_local! {
        static ARMED: RefCell<Option<(Site, Action)>> = const { RefCell::new(None) };
    }

    pub fn arm(site: Site, action: Action) {
        ARMED.with(|cell| {
            *cell.borrow_mut() = Some((site, action));
        });
    }

    pub fn clear() {
        ARMED.with(|cell| {
            *cell.borrow_mut() = None;
        });
    }

    pub fn run(site: Site) -> crate::Result<()> {
        let action = ARMED.with(|cell| {
            let mut slot = cell.borrow_mut();
            if slot.as_ref().is_some_and(|(s, _)| *s == site) {
                slot.take().map(|(_, a)| a)
            } else {
                None
            }
        });
        match action {
            Some(Action::Abort) => {
                eprintln!("[sst_fault_hook:{site:?}] ABORT");
                std::process::abort();
            }
            Some(Action::Error(msg)) => Err(crate::Error::storage(msg)),
            None => Ok(()),
        }
    }
}
