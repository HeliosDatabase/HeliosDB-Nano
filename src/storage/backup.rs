//! Online server-side `BACKUP DATABASE` and `RESTORE DATABASE`, `[backup] directory`
//! path confinement, physical RocksDB checkpoints with SHA-256 manifests, live
//! progress (`hdb_backup_progress`), durable history (`hdb_backups`), and cron
//! scheduled backups with `keep_last` / `keep_days` retention.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tracing::{info, warn};

use super::dump::{
    CompressionType, DatabaseInterface, DumpEncryptionSecret, DumpExtraOptions, DumpManager, NewFile, RestoreExisting,
    RestoreOptions,
};
use super::engine::StorageEngine;
use super::tde;
use super::time_travel::bounded_read_options;
use crate::crypto::KeyManager;
use crate::{EmbeddedDatabase, Error, Result};

/// Prefix of durable backup history records in RocksDB (`meta:backup:{id:06}`).
pub const BACKUP_RECORD_PREFIX: &[u8] = b"meta:backup:";

static NEXT_BACKUP_ID: AtomicU64 = AtomicU64::new(1);

/// Live in-flight backup entry exposed through `hdb_backup_progress`.
#[derive(Debug, Clone)]
pub struct BackupProgressEntry {
    pub engine_id: usize,
    pub backup_id: u64,
    pub format: String,
    pub path: String,
    pub phase: String,
    pub bytes_written: u64,
    pub tables_done: u64,
    pub tables_total: u64,
    pub started_at_secs: u64,
    pub cancelled: Arc<AtomicBool>,
}

static IN_FLIGHT_BACKUPS: LazyLock<RwLock<BTreeMap<u64, BackupProgressEntry>>> =
    LazyLock::new(|| RwLock::new(BTreeMap::new()));

/// Durable record persisted under `meta:backup:{id:06}` and exposed via `hdb_backups`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupHistoryRecord {
    pub backup_id: u64,
    pub started_at_secs: u64,
    pub finished_at_secs: u64,
    pub format: String,
    pub path: String,
    pub status: String,
    pub bytes: u64,
    pub wal_lsn: u64,
    pub encrypted: bool,
    pub scheduled: bool,
    pub error: Option<String>,
}

/// File entry inside a physical checkpoint's `backup_manifest.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PhysicalBackupFileDigest {
    pub relative_path: String,
    pub size_bytes: u64,
    pub sha256: String,
}

/// `backup_manifest.json` written inside every physical checkpoint directory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PhysicalBackupManifest {
    pub format_version: u32,
    pub algorithm: String,
    pub created_at_secs: u64,
    pub wal_lsn: u64,
    pub encrypted: bool,
    /// Fingerprint of the key-encryption key an encrypted copy opens with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kek_fingerprint: Option<String>,
    pub files: Vec<PhysicalBackupFileDigest>,
    pub total_sha256: String,
}

/// Options parsed from `BACKUP DATABASE TO '<path>' [WITH (...)]`.
#[derive(Debug, Clone)]
pub struct OnlineBackupOptions {
    pub format: String,
    pub compression: Option<String>,
    pub with_branches: bool,
    pub history_since: Option<u64>,
    pub with_settings: bool,
    pub refresh_mvs_on_restore: bool,
    pub encrypt: Option<bool>,
    pub allow_plaintext: bool,
    pub passphrase: Option<String>,
    pub scheduled: bool,
    pub external_cancel: Option<Arc<AtomicBool>>,
}

impl Default for OnlineBackupOptions {
    fn default() -> Self {
        Self {
            format: "logical".to_string(),
            compression: None,
            with_branches: false,
            history_since: None,
            with_settings: false,
            refresh_mvs_on_restore: false,
            encrypt: None,
            allow_plaintext: false,
            passphrase: None,
            scheduled: false,
            external_cancel: None,
        }
    }
}

/// Options parsed from `RESTORE DATABASE FROM '<path>' [WITH (...)]`.
#[derive(Debug, Clone, Default)]
pub struct OnlineRestoreOptions {
    pub as_branch: Option<String>,
    pub passphrase: Option<String>,
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn engine_key(storage: &StorageEngine) -> usize {
    std::ptr::from_ref(storage.db().as_ref()) as usize
}

/// Return active in-flight backups for `storage` (`hdb_backup_progress`).
pub fn active_backup_progress(storage: &StorageEngine) -> Vec<BackupProgressEntry> {
    let eid = engine_key(storage);
    IN_FLIGHT_BACKUPS
        .read()
        .values()
        .filter(|e| e.engine_id == eid)
        .cloned()
        .collect()
}

/// Request cancellation of an active backup on `storage` (`None` = cancel all in-flight backups on `storage`).
pub fn cancel_active_backup(storage: &StorageEngine, backup_id: Option<u64>) -> usize {
    let eid = engine_key(storage);
    let guard = IN_FLIGHT_BACKUPS.read();
    let mut count = 0usize;
    for entry in guard.values() {
        if entry.engine_id == eid && backup_id.is_none_or(|id| id == entry.backup_id) {
            entry.cancelled.store(true, Ordering::SeqCst);
            count += 1;
        }
    }
    count
}

/// List all durable backup history records (`hdb_backups`).
pub fn list_backup_history(storage: &StorageEngine) -> Result<Vec<BackupHistoryRecord>> {
    let db = storage.db();
    let mut out = Vec::new();
    let mut opts = bounded_read_options(BACKUP_RECORD_PREFIX);
    opts.fill_cache(false);
    opts.set_readahead_size(2 * 1024 * 1024);
    let mut iter = db.raw_iterator_opt(opts);
    iter.seek(BACKUP_RECORD_PREFIX);
    while iter.valid() {
        let Some(k) = iter.key() else { break };
        if !k.starts_with(BACKUP_RECORD_PREFIX) {
            break;
        }
        let Some(raw_v) = iter.value() else { break };
        let plain = tde::open(storage.key_manager_ref(), raw_v)?;
        if let Ok(rec) = serde_json::from_slice::<BackupHistoryRecord>(&plain) {
            out.push(rec);
        }
        iter.next();
    }
    iter.status()
        .map_err(|e| Error::storage(format!("backup history scan failed: {e}")))?;
    out.sort_by_key(|r| r.backup_id);
    Ok(out)
}

fn persist_backup_history(storage: &StorageEngine, rec: &BackupHistoryRecord) -> Result<()> {
    let key = format!("meta:backup:{:06}", rec.backup_id).into_bytes();
    let bytes = serde_json::to_vec(rec).map_err(|e| Error::storage(format!("backup history serialize failed: {e}")))?;
    storage.put(&key, &bytes)
}

fn next_backup_id_for(storage: &StorageEngine) -> u64 {
    let existing_max = list_backup_history(storage)
        .ok()
        .and_then(|v| v.last().map(|r| r.backup_id))
        .unwrap_or(0);
    loop {
        let cur = NEXT_BACKUP_ID.load(Ordering::Relaxed);
        let next = cur.max(existing_max + 1);
        if NEXT_BACKUP_ID
            .compare_exchange(cur, next + 1, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
        {
            return next;
        }
    }
}

/// Resolve `[backup] directory` (`config.dump.dump_dir`), creating and canonicalizing it.
pub fn backup_base_directory(storage: &StorageEngine) -> Result<PathBuf> {
    let configured = PathBuf::from(&storage.config().dump.dump_dir);
    let resolved = if configured.is_absolute() {
        configured
    } else if let Some(data_dir) = storage.data_dir() {
        data_dir.join(configured)
    } else {
        std::env::temp_dir().join("heliosdb-nano-backups").join(configured)
    };
    fs::create_dir_all(&resolved)
        .map_err(|e| Error::storage(format!("cannot create [backup] directory {}: {e}", resolved.display())))?;
    fs::canonicalize(&resolved).map_err(|e| {
        Error::storage(format!(
            "cannot canonicalize [backup] directory {}: {e}",
            resolved.display()
        ))
    })
}

/// Resolve `raw_path` strictly inside `[backup] directory`, refusing `..` traversal,
/// paths outside `[backup] directory`, and any symlink escaping `[backup] directory`.
pub fn resolve_confined_backup_path(
    storage: &StorageEngine,
    raw_path: &str,
    must_exist: bool,
) -> Result<(PathBuf, PathBuf)> {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() {
        return Err(Error::query_execution("backup path cannot be empty"));
    }
    let req = Path::new(trimmed);
    for comp in req.components() {
        if matches!(comp, Component::ParentDir) {
            return Err(Error::query_execution(format!(
                "backup path '{}' refused: '..' parent traversal is not allowed outside [backup] directory",
                trimmed
            )));
        }
    }

    let base_canon = backup_base_directory(storage)?;
    let candidate = if req.is_absolute() {
        req.to_path_buf()
    } else {
        base_canon.join(req)
    };

    // Walk every existing prefix component to ensure no symlink escapes `base_canon`.
    let mut walk = PathBuf::new();
    for comp in candidate.components() {
        walk.push(comp.as_os_str());
        if walk.starts_with(&base_canon) || base_canon.starts_with(&walk) {
            if let Ok(meta) = fs::symlink_metadata(&walk) {
                if meta.file_type().is_symlink() {
                    let target_canon = fs::canonicalize(&walk).map_err(|e| {
                        Error::query_execution(format!("backup path '{}' has unreadable symlink: {e}", trimmed))
                    })?;
                    if !target_canon.starts_with(&base_canon) {
                        return Err(Error::query_execution(format!(
                            "backup path '{}' refused: symlink escapes confined [backup] directory {}",
                            trimmed,
                            base_canon.display()
                        )));
                    }
                }
            }
        }
    }

    let parent = candidate
        .parent()
        .ok_or_else(|| Error::query_execution(format!("invalid backup path '{}'", trimmed)))?;
    if !must_exist && !parent.starts_with(&base_canon) {
        return Err(Error::query_execution(format!(
            "backup path '{}' is outside confined [backup] directory {}",
            trimmed,
            base_canon.display()
        )));
    }
    if !parent.exists() {
        if must_exist {
            return Err(Error::query_execution(format!(
                "backup file '{}' does not exist",
                trimmed
            )));
        }
        fs::create_dir_all(parent).map_err(|e| Error::storage(format!("cannot create backup subdirectory: {e}")))?;
    }
    let parent_canon = fs::canonicalize(parent)
        .map_err(|e| Error::query_execution(format!("invalid backup parent directory: {e}")))?;
    if !parent_canon.starts_with(&base_canon) {
        return Err(Error::query_execution(format!(
            "backup path '{}' is outside confined [backup] directory {}",
            trimmed,
            base_canon.display()
        )));
    }
    let file_name = candidate
        .file_name()
        .ok_or_else(|| Error::query_execution(format!("backup path '{}' must name a file or directory", trimmed)))?;
    let final_path = parent_canon.join(file_name);
    if let Ok(meta) = fs::symlink_metadata(&final_path) {
        if meta.file_type().is_symlink() {
            let final_canon = fs::canonicalize(&final_path)
                .map_err(|e| Error::query_execution(format!("broken symlink at '{}': {e}", trimmed)))?;
            if !final_canon.starts_with(&base_canon) {
                return Err(Error::query_execution(format!(
                    "backup path '{}' refused: symlink escapes confined [backup] directory {}",
                    trimmed,
                    base_canon.display()
                )));
            }
        }
    }
    if must_exist && !final_path.exists() {
        return Err(Error::query_execution(format!(
            "backup '{}' does not exist inside [backup] directory",
            trimmed
        )));
    }
    Ok((base_canon, final_path))
}

/// Run an online logical or physical backup on `db` while clients continue reading and writing.
pub fn execute_online_backup(
    db: &EmbeddedDatabase,
    raw_path: &str,
    opts: &OnlineBackupOptions,
) -> Result<BackupHistoryRecord> {
    let (_, target_path) = resolve_confined_backup_path(&db.storage, raw_path, false)?;
    let fmt = opts.format.trim().to_ascii_lowercase();
    if fmt != "logical" && fmt != "physical" {
        return Err(Error::config(format!(
            "BACKUP DATABASE format must be 'logical' or 'physical', got '{}'",
            opts.format
        )));
    }

    let db_encrypted = db.storage.key_manager_ref().is_some();
    if db_encrypted && opts.encrypt == Some(false) && !opts.allow_plaintext {
        return Err(Error::config(
            "refusing unencrypted backup of an encrypted database without allow_plaintext = true",
        ));
    }

    let backup_id = next_backup_id_for(&db.storage);
    let started_at = now_secs();
    let cancel_flag = opts
        .external_cancel
        .clone()
        .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
    let tables_total = db.storage.catalog().list_tables().map(|t| t.len() as u64).unwrap_or(0);

    IN_FLIGHT_BACKUPS.write().insert(
        backup_id,
        BackupProgressEntry {
            engine_id: engine_key(&db.storage),
            backup_id,
            format: fmt.clone(),
            path: target_path.display().to_string(),
            phase: "initializing".to_string(),
            bytes_written: 0,
            tables_done: 0,
            tables_total,
            started_at_secs: started_at,
            cancelled: Arc::clone(&cancel_flag),
        },
    );

    let update_phase = |phase: &str, bytes: u64, tables_done: u64| {
        if let Some(entry) = IN_FLIGHT_BACKUPS.write().get_mut(&backup_id) {
            entry.phase = phase.to_string();
            entry.bytes_written = bytes;
            entry.tables_done = tables_done;
        }
    };

    let check_cancelled = || -> Result<()> {
        if cancel_flag.load(Ordering::SeqCst) {
            return Err(Error::query_execution("BACKUP DATABASE cancelled by operator"));
        }
        Ok(())
    };

    // A failed backup removes what it made itself, never a backup that already had the name.
    let copied = AtomicBool::new(false);
    let outcome: Result<(u64, u64, bool)> = (|| {
        check_cancelled()?;
        let wal_lsn = db.storage.current_wal_lsn();
        let max_bytes = db.storage.config().dump.max_dump_size_mb.saturating_mul(1024 * 1024);

        if fmt == "logical" {
            update_phase("dumping_snapshot", 0, 0);
            let comp_name = opts
                .compression
                .as_deref()
                .unwrap_or(&db.storage.config().dump.compression);
            let comp = CompressionType::from_str(comp_name)?;
            let mgr = DumpManager::new(
                target_path.parent().unwrap_or_else(|| Path::new(".")).to_path_buf(),
                comp,
            );
            let extra = DumpExtraOptions {
                with_settings: opts.with_settings,
                with_branches: opts.with_branches,
                history_since: opts.history_since,
                refresh_mvs_on_restore: opts.refresh_mvs_on_restore,
                encrypt: opts.encrypt,
                allow_plaintext: opts.allow_plaintext,
                no_roles: false,
                secret: opts.passphrase.clone().map(DumpEncryptionSecret::Passphrase),
            };
            let new = NewFile::beside(&target_path);
            let meta = mgr.create_full_dump_v4(new.path(), db, None, &[], false, &extra)?;
            check_cancelled()?;
            if max_bytes > 0 && meta.compressed_size > max_bytes {
                return Err(Error::storage(format!(
                    "backup size {} bytes exceeds configured max_dump_size_mb ({} MB)",
                    meta.compressed_size,
                    db.storage.config().dump.max_dump_size_mb
                )));
            }
            new.put_in_place(&target_path)
                .map_err(|e| Error::storage(format!("cannot write the backup {}: {e}", target_path.display())))?;
            let is_enc = db_encrypted && opts.encrypt != Some(false) || opts.passphrase.is_some();
            update_phase("completed", meta.compressed_size, tables_total);
            Ok((meta.compressed_size, wal_lsn, is_enc))
        } else {
            // Physical checkpoint backup
            if db.storage.is_in_memory() {
                return Err(Error::config(
                    "physical BACKUP DATABASE requires an on-disk database directory",
                ));
            }
            if target_path.exists() {
                return Err(Error::query_execution(format!(
                    "physical backup destination '{}' already exists",
                    target_path.display()
                )));
            }
            update_phase("creating_checkpoint", 0, 0);
            let raw_db = db.storage.db();
            let cp = rocksdb::checkpoint::Checkpoint::new(raw_db.as_ref())
                .map_err(|e| Error::storage(format!("failed to initialize RocksDB checkpoint: {e}")))?;
            cp.create_checkpoint(&target_path)
                .map_err(|e| Error::storage(format!("failed to create physical checkpoint: {e}")))?;
            copied.store(true, Ordering::SeqCst);
            check_cancelled()?;

            // Copy `IDENTITY` and `heliosdb.auto.conf` if present on the source data directory.
            if let Some(src_dir) = db.storage.data_dir() {
                for extra_file in ["IDENTITY", crate::runtime_config::AUTO_CONF_FILE] {
                    let p = src_dir.join(extra_file);
                    if p.is_file() {
                        let _ = fs::copy(&p, target_path.join(extra_file));
                    }
                }
            }

            // The copy carries its keyring; make sure it opens with the key in use now.
            let kek_fingerprint = match db.storage.key_manager_ref() {
                Some(km) => {
                    let current = KeyManager::from_key(&km.kek());
                    StorageEngine::unlock_directory(&target_path, db.storage.config(), &current)?;
                    Some(current.kek_fingerprint())
                }
                None => None,
            };

            update_phase("computing_manifest", 0, tables_total);
            let manifest = write_physical_manifest(&target_path, wal_lsn, kek_fingerprint)?;
            let total_bytes: u64 = manifest.files.iter().map(|f| f.size_bytes).sum();
            if max_bytes > 0 && total_bytes > max_bytes {
                return Err(Error::storage(format!(
                    "physical backup size {} bytes exceeds configured max_dump_size_mb ({} MB)",
                    total_bytes,
                    db.storage.config().dump.max_dump_size_mb
                )));
            }
            check_cancelled()?;
            update_phase("completed", total_bytes, tables_total);
            Ok((total_bytes, wal_lsn, db_encrypted))
        }
    })();

    IN_FLIGHT_BACKUPS.write().remove(&backup_id);

    let finished_at = now_secs();
    match outcome {
        Ok((bytes, wal_lsn, encrypted)) => {
            let rec = BackupHistoryRecord {
                backup_id,
                started_at_secs: started_at,
                finished_at_secs: finished_at,
                format: fmt,
                path: target_path.display().to_string(),
                status: "completed".to_string(),
                bytes,
                wal_lsn,
                encrypted,
                scheduled: opts.scheduled,
                error: None,
            };
            let _ = persist_backup_history(&db.storage, &rec);
            Ok(rec)
        }
        Err(err) => {
            if copied.load(Ordering::SeqCst) {
                let _ = fs::remove_dir_all(&target_path);
            }
            let rec = BackupHistoryRecord {
                backup_id,
                started_at_secs: started_at,
                finished_at_secs: finished_at,
                format: fmt,
                path: target_path.display().to_string(),
                status: if cancel_flag.load(Ordering::SeqCst) {
                    "cancelled".to_string()
                } else {
                    "failed".to_string()
                },
                bytes: 0,
                wal_lsn: db.storage.current_wal_lsn(),
                encrypted: false,
                scheduled: opts.scheduled,
                error: Some(err.to_string()),
            };
            let _ = persist_backup_history(&db.storage, &rec);
            Err(err)
        }
    }
}

fn write_physical_manifest(
    dir: &Path,
    wal_lsn: u64,
    kek_fingerprint: Option<String>,
) -> Result<PhysicalBackupManifest> {
    let mut files = Vec::new();
    collect_dir_digests(dir, dir, &mut files)?;
    files.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    let mut total = Sha256::new();
    for f in &files {
        total.update(f.relative_path.as_bytes());
        total.update(b":");
        total.update(f.sha256.as_bytes());
        total.update(b"\n");
    }
    let manifest = PhysicalBackupManifest {
        format_version: 1,
        algorithm: "SHA-256".to_string(),
        created_at_secs: now_secs(),
        wal_lsn,
        encrypted: kek_fingerprint.is_some(),
        kek_fingerprint,
        files,
        total_sha256: hex_encode(total.finalize().as_slice()),
    };
    let json = serde_json::to_vec_pretty(&manifest)
        .map_err(|e| Error::storage(format!("failed to serialize physical manifest: {e}")))?;
    fs::write(dir.join("backup_manifest.json"), json)
        .map_err(|e| Error::storage(format!("failed to write physical manifest: {e}")))?;
    Ok(manifest)
}

/// Verify every file in a physical checkpoint backup against its `backup_manifest.json`.
pub fn verify_physical_backup(dir: &Path) -> Result<PhysicalBackupManifest> {
    let mpath = dir.join("backup_manifest.json");
    let raw = fs::read(&mpath).map_err(|e| {
        Error::storage(format!(
            "physical backup verification failed: cannot read {}: {e}",
            mpath.display()
        ))
    })?;
    let manifest: PhysicalBackupManifest = serde_json::from_slice(&raw)
        .map_err(|e| Error::storage(format!("physical backup verification failed: corrupt manifest: {e}")))?;
    let mut total = Sha256::new();
    for entry in &manifest.files {
        let fpath = dir.join(&entry.relative_path);
        let meta = fs::metadata(&fpath).map_err(|e| {
            Error::storage(format!(
                "physical backup verification failed: missing file '{}': {e}",
                entry.relative_path
            ))
        })?;
        if meta.len() != entry.size_bytes {
            return Err(Error::storage(format!(
                "physical backup verification failed: file '{}' truncated/altered (expected {} bytes, got {})",
                entry.relative_path,
                entry.size_bytes,
                meta.len()
            )));
        }
        let digest = sha256_file(&fpath)?;
        if !digest.eq_ignore_ascii_case(&entry.sha256) {
            return Err(Error::storage(format!(
                "physical backup verification failed: SHA-256 mismatch in '{}'",
                entry.relative_path
            )));
        }
        total.update(entry.relative_path.as_bytes());
        total.update(b":");
        total.update(digest.as_bytes());
        total.update(b"\n");
    }
    let calc_total = hex_encode(total.finalize().as_slice());
    if !calc_total.eq_ignore_ascii_case(&manifest.total_sha256) {
        return Err(Error::storage(
            "physical backup verification failed: total SHA-256 manifest digest mismatch",
        ));
    }
    Ok(manifest)
}

fn collect_dir_digests(root: &Path, cur: &Path, out: &mut Vec<PhysicalBackupFileDigest>) -> Result<()> {
    for entry in fs::read_dir(cur).map_err(|e| Error::storage(format!("checkpoint dir scan failed: {e}")))? {
        let entry = entry.map_err(|e| Error::storage(format!("checkpoint entry error: {e}")))?;
        let p = entry.path();
        if p.file_name().is_some_and(|n| n == "backup_manifest.json") {
            continue;
        }
        let meta = fs::metadata(&p).map_err(|e| Error::storage(format!("checkpoint metadata error: {e}")))?;
        if meta.is_dir() {
            collect_dir_digests(root, &p, out)?;
        } else if meta.is_file() {
            let rel = p.strip_prefix(root).unwrap_or(&p).to_string_lossy().replace('\\', "/");
            let sha256 = sha256_file(&p)?;
            out.push(PhysicalBackupFileDigest {
                relative_path: rel,
                size_bytes: meta.len(),
                sha256,
            });
        }
    }
    Ok(())
}

fn sha256_file(path: &Path) -> Result<String> {
    let mut f = fs::File::open(path).map_err(|e| Error::storage(format!("cannot open {}: {e}", path.display())))?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = f
            .read(&mut buf)
            .map_err(|e| Error::storage(format!("read error on {}: {e}", path.display())))?;
        if n == 0 {
            break;
        }
        if let Some(slice) = buf.get(..n) {
            h.update(slice);
        }
    }
    Ok(hex_encode(h.finalize().as_slice()))
}

fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Online `RESTORE DATABASE FROM '<path>' WITH (as_branch = '<branch>')`: restores a logical
/// or physical backup into a new isolated branch on a running server without overwriting `main`.
pub fn execute_online_restore(
    db: &EmbeddedDatabase,
    raw_path: &str,
    opts: &OnlineRestoreOptions,
) -> Result<(String, u64)> {
    let Some(branch_name) = opts.as_branch.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return Err(Error::query_execution(
            "RESTORE DATABASE on a running server refuses to overwrite live main data; \
             specify WITH (as_branch = '<branch_name>') or run offline `heliosdb-nano restore --target <dir>`",
        ));
    };
    let (base_canon, source_path) = resolve_confined_backup_path(&db.storage, raw_path, true)?;

    // Stage into a temporary EmbeddedDatabase inside `base_canon` so verification & schema/row
    // decoding never touch live `main`, then copy the restored tables into `branch_name`.
    let stage_dir = base_canon.join(format!(
        ".restore-stage-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    struct DirGuard(PathBuf);
    impl Drop for DirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let _guard = DirGuard(stage_dir.clone());

    let staged_db = if source_path.is_dir() {
        verify_physical_backup(&source_path)?;
        copy_dir_recursive(&source_path, &stage_dir)?;
        let mut cfg = db.storage.config().clone();
        cfg.storage.memory_only = false;
        cfg.storage.path = Some(stage_dir.clone());
        // The configuration still names the key this server started with; a rotation since then changed
        // the active KEK in memory, and the startup key file may already have been removed.
        if let Some(km) = db.storage.key_manager_ref() {
            let stage_km = Arc::new(KeyManager::from_key(&km.kek()));
            match EmbeddedDatabase::with_config_and_key_manager(cfg.clone(), Some(stage_km)) {
                Ok(staged) => staged,
                Err(Error::Encryption(_)) => EmbeddedDatabase::with_config(cfg)?,
                Err(e) => return Err(e),
            }
        } else {
            EmbeddedDatabase::with_config(cfg)?
        }
    } else {
        fs::create_dir_all(&stage_dir)
            .map_err(|e| Error::storage(format!("cannot create restore staging dir: {e}")))?;
        let mut cfg = db.storage.config().clone();
        cfg.storage.memory_only = false;
        cfg.storage.path = Some(stage_dir.clone());
        // If passphrase was supplied for an encrypted dump onto an unencrypted server, open staging unencrypted.
        let stage_km = if opts.passphrase.is_some() {
            cfg.encryption.enabled = false;
            None
        } else {
            db.storage
                .key_manager_ref()
                .map(|km| Arc::new(KeyManager::from_key(&km.kek())))
        };
        let mut staged = EmbeddedDatabase::with_config_and_key_manager(cfg, stage_km)?;
        let mgr = DumpManager::new(stage_dir.clone(), CompressionType::Zstd);
        // This server's keys, not those of the staging database.
        let secret = match &opts.passphrase {
            Some(passphrase) => Some(DumpEncryptionSecret::Passphrase(passphrase.clone())),
            None => db.backup_keys().map(DumpEncryptionSecret::Keyring),
        };
        mgr.restore_from_dump_with_secret(&source_path, &mut staged, secret.as_ref())?;
        staged
    };

    // Create the new branch on `db` and populate every user table from `staged_db` onto `branch_name`.
    let qbranch = crate::storage::dump::sql_text::quote_ident(branch_name);
    db.execute(&format!("CREATE DATABASE BRANCH {qbranch} FROM main"))?;

    let mut restored_rows = 0u64;
    let tables = staged_db.storage.catalog().list_tables()?;
    for table in tables {
        if crate::storage::internal_relations::is_internal_relation(&table).is_some() {
            continue;
        }
        let schema = staged_db.storage.catalog().get_table_schema(&table)?;
        let rows = staged_db.storage.scan_table_with_schema(&table, &schema)?;
        let main_exists = db.storage.catalog().main_table_exists(&table)?;
        db.with_request_branch_scope(branch_name, || -> Result<()> {
            if main_exists {
                let qtable = crate::storage::dump::sql_text::quote_table_name(&table);
                db.execute(&format!("DELETE FROM {qtable}"))?;
            } else {
                crate::serial_columns::copy_missing_sequences(
                    &staged_db.storage.catalog(),
                    &db.storage.catalog(),
                    &schema,
                )?;
                let ddl = crate::storage::dump::sql_text::table_ddl(&table, &schema, &Default::default())?;
                db.execute(&ddl)?;
            }
            if let Some(view) = db.storage.branch_view()? {
                let _allowed = crate::storage::table_locks::allow_unlocked_row_writes(
                    "restore database into fresh isolated branch",
                );
                for (idx, row) in rows.iter().enumerate() {
                    let rid = row.row_id.unwrap_or((idx + 1) as u64);
                    view.put(None, &table, rid, row)?;
                    restored_rows += 1;
                }
            }
            Ok(())
        })?;
    }

    let _ = RestoreOptions {
        input_path: source_path,
        target: None,
        tables: None,
        verify: true,
        verbose: false,
        connection: None,
        validate_constraints: true,
        exclude_tables: Vec::new(),
        schema_only: false,
        data_only: false,
        existing: RestoreExisting::Refuse,
    };

    Ok((branch_name.to_string(), restored_rows))
}

/// Offline restore of a verified physical checkpoint backup directory into `target_dir`.
/// Preserves any existing `NANO-NODE.json` in `target_dir` (never copies `NANO-NODE.json`
/// from `source_dir`) and marks any restored `shard:map` unconfirmed per Section 7.5.
/// A `target_dir` that already holds a database is refused: its files would mix with the copy's.
pub fn restore_physical_backup_to_dir(source_dir: &Path, target_dir: &Path) -> Result<()> {
    if StorageEngine::is_existing_store(target_dir)? {
        return Err(Error::storage(format!(
            "{} already holds a database: restore a physical backup into another directory, or move that one away first",
            target_dir.display()
        )));
    }
    verify_physical_backup(source_dir)?;
    copy_dir_recursive(source_dir, target_dir)?;
    let opts = rocksdb::Options::default();
    let raw_db = rocksdb::DB::open(&opts, target_dir)
        .map_err(|e| Error::storage(format!("open restored checkpoint {}: {e}", target_dir.display())))?;
    crate::shard::map::mark_unconfirmed_db(&raw_db)?;
    Ok(())
}

/// The fingerprint of the key-encryption key the physical backup in `dir` opens with, when its manifest
/// names one.
pub(crate) fn physical_backup_key(dir: &Path) -> Option<String> {
    let manifest = fs::read(dir.join("backup_manifest.json")).ok()?;
    serde_json::from_slice::<PhysicalBackupManifest>(&manifest)
        .ok()?
        .kek_fingerprint
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<()> {
    fs::create_dir_all(dst).map_err(|e| Error::storage(format!("mkdir {} failed: {e}", dst.display())))?;
    for entry in fs::read_dir(src).map_err(|e| Error::storage(format!("readdir {} failed: {e}", src.display())))? {
        let entry = entry.map_err(|e| Error::storage(format!("dirent error: {e}")))?;
        let p = entry.path();
        if p.file_name().is_some_and(|n| {
            n == "backup_manifest.json"
                || n.to_string_lossy()
                    .eq_ignore_ascii_case(crate::shard::identity::NODE_IDENTITY_FILE)
        }) {
            continue;
        }
        let target = dst.join(entry.file_name());
        let meta = fs::metadata(&p).map_err(|e| Error::storage(format!("stat error: {e}")))?;
        if meta.is_dir() {
            copy_dir_recursive(&p, &target)?;
        } else if meta.is_file() {
            fs::copy(&p, &target).map_err(|e| Error::storage(format!("copy error: {e}")))?;
        }
    }
    Ok(())
}

/// Read a chunk of a confined backup file as lowercase hex (for `dump --connection` streaming).
pub fn read_confined_backup_chunk_hex(
    storage: &StorageEngine,
    name: &str,
    offset: u64,
    limit: usize,
) -> Result<String> {
    let (_, path) = resolve_confined_backup_path(storage, name, true)?;
    let mut f = fs::File::open(&path).map_err(|e| Error::storage(format!("cannot open backup chunk: {e}")))?;
    let file_len = f
        .metadata()
        .map_err(|e| Error::storage(format!("cannot stat backup file: {e}")))?
        .len();
    if offset >= file_len {
        return Ok(String::new());
    }
    f.seek(SeekFrom::Start(offset))
        .map_err(|e| Error::storage(format!("seek failed: {e}")))?;
    let to_read = ((file_len - offset) as usize).min(limit.clamp(1, 2 * 1024 * 1024));
    let mut buf = vec![0u8; to_read];
    f.read_exact(&mut buf)
        .map_err(|e| Error::storage(format!("chunk read failed: {e}")))?;
    Ok(hex_encode(&buf))
}

/// Write or append a hex-encoded chunk into a confined staging file inside `[backup] directory`
/// (for `restore --connection` streaming).
pub fn write_confined_backup_chunk_hex(
    storage: &StorageEngine,
    name: &str,
    hex_data: &str,
    append: bool,
) -> Result<u64> {
    let (_, path) = resolve_confined_backup_path(storage, name, false)?;
    let bytes = hex_decode(hex_data)?;
    let mut f = if append {
        fs::OpenOptions::new().create(true).append(true).open(&path)
    } else {
        fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)
    }
    .map_err(|e| Error::storage(format!("cannot open staging backup file: {e}")))?;
    f.write_all(&bytes)
        .map_err(|e| Error::storage(format!("staging write failed: {e}")))?;
    f.flush()
        .map_err(|e| Error::storage(format!("staging flush failed: {e}")))?;
    Ok(bytes.len() as u64)
}

/// Delete a temporary confined backup staging file inside `[backup] directory`.
pub fn delete_confined_backup_file(storage: &StorageEngine, name: &str) -> Result<()> {
    let (_, path) = resolve_confined_backup_path(storage, name, false)?;
    if path.is_file() {
        let _ = fs::remove_file(&path);
    } else if path.is_dir() {
        let _ = fs::remove_dir_all(&path);
    }
    Ok(())
}

fn hex_decode(hex: &str) -> Result<Vec<u8>> {
    let trimmed = hex.trim();
    if !trimmed.len().is_multiple_of(2) {
        return Err(Error::query_execution("invalid hex payload length"));
    }
    let mut out = Vec::with_capacity(trimmed.len() / 2);
    let bytes = trimmed.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let s = trimmed
            .get(i..i + 2)
            .ok_or_else(|| Error::query_execution("invalid hex slice"))?;
        let b = u8::from_str_radix(s, 16).map_err(|_| Error::query_execution("invalid hex byte"))?;
        out.push(b);
        i += 2;
    }
    Ok(out)
}

/// Background scheduled backup worker (`start --dump-schedule` / `[backup] schedule`).
pub struct BackupScheduler {
    shutdown: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl BackupScheduler {
    /// Start the backup scheduler when `schedule_override` is `Some` or
    /// `(config.dump.auto_dump_enabled && !config.dump.schedule.is_empty())`.
    pub fn maybe_start(db: Arc<EmbeddedDatabase>, schedule_override: Option<&str>) -> Result<Option<Self>> {
        let cfg = &db.storage.config().dump;
        let sched_raw = match schedule_override {
            Some(s) => s.trim().to_string(),
            None if cfg.auto_dump_enabled && !cfg.schedule.trim().is_empty() => cfg.schedule.trim().to_string(),
            None => return Ok(None),
        };
        let schedule = parse_schedule(&sched_raw)?;
        let nominal_interval = schedule.nominal_interval()?;
        let keep_last = cfg.keep_dumps;
        let keep_days = cfg.keep_days;
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_clone = Arc::clone(&shutdown);

        let handle = std::thread::Builder::new()
            .name("backup-scheduler".into())
            .spawn(move || {
                info!(
                    schedule = %sched_raw,
                    nominal_interval_ms = nominal_interval.as_millis() as u64,
                    keep_last,
                    keep_days,
                    "scheduled backup worker started"
                );
                let step = Duration::from_millis(50);
                loop {
                    let wait_for = schedule.wait_duration_from(chrono::Utc::now());
                    let deadline = std::time::Instant::now() + wait_for;
                    loop {
                        if shutdown_clone.load(Ordering::Relaxed) {
                            return;
                        }
                        let now = std::time::Instant::now();
                        if now >= deadline {
                            break;
                        }
                        let nap = step.min(deadline.saturating_duration_since(now));
                        std::thread::sleep(nap);
                    }
                    if shutdown_clone.load(Ordering::Relaxed) {
                        return;
                    }
                    let ts_ms = chrono::Utc::now().timestamp_millis();
                    let fname = format!("scheduled-{ts_ms}.heliodump");
                    let opts = OnlineBackupOptions {
                        scheduled: true,
                        ..OnlineBackupOptions::default()
                    };
                    match execute_online_backup(&db, &fname, &opts) {
                        Ok(rec) => {
                            info!(
                                backup_id = rec.backup_id,
                                path = %rec.path,
                                bytes = rec.bytes,
                                "scheduled backup completed"
                            );
                            if let Err(e) = enforce_scheduled_retention(&db.storage, keep_last, keep_days) {
                                warn!("scheduled backup retention cleanup failed: {e}");
                            }
                        }
                        Err(err) => {
                            warn!("scheduled backup failed: {err}");
                        }
                    }
                }
            })
            .map_err(|e| Error::storage(format!("failed to spawn backup scheduler thread: {e}")))?;

        Ok(Some(Self {
            shutdown,
            handle: Some(handle),
        }))
    }

    pub fn stop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for BackupScheduler {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Enforce `keep_last` (`keep_dumps`) and `keep_days` retention on `scheduled-*.heliodump` files.
pub fn enforce_scheduled_retention(storage: &StorageEngine, keep_last: usize, keep_days: u64) -> Result<usize> {
    let base = backup_base_directory(storage)?;
    let mut entries: Vec<(SystemTime, PathBuf)> = Vec::new();
    for item in fs::read_dir(&base).map_err(|e| Error::storage(format!("retention scan failed: {e}")))? {
        let Ok(entry) = item else { continue };
        let p = entry.path();
        let Some(name) = p.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.starts_with("scheduled-") || !name.ends_with(".heliodump") {
            continue;
        }
        let mtime = entry
            .metadata()
            .ok()
            .and_then(|m| m.modified().ok())
            .unwrap_or(UNIX_EPOCH);
        entries.push((mtime, p));
    }
    // Newest first.
    entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));

    let now = SystemTime::now();
    let max_age = (keep_days > 0).then(|| Duration::from_secs(keep_days.saturating_mul(86_400)));
    let mut removed = 0usize;

    for (idx, (mtime, path)) in entries.iter().enumerate() {
        let over_count = keep_last > 0 && idx >= keep_last;
        let over_age = max_age.is_some_and(|limit| now.duration_since(*mtime).unwrap_or(Duration::ZERO) > limit);
        if over_count || over_age {
            if fs::remove_file(path).is_ok() {
                removed += 1;
            }
        }
    }
    Ok(removed)
}

/// Parsed 5-field UTC cron schedule (`min hour dom mon dow`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronSchedule {
    minutes: [bool; 60],
    hours: [bool; 24],
    dom: [bool; 32],
    dom_wildcard: bool,
    months: [bool; 13],
    dow: [bool; 7],
    dow_wildcard: bool,
}

impl CronSchedule {
    /// Parse a 5-field cron expression (`min hour dom mon dow`), supporting
    /// `*`, `N`, `*/S`, `A-B`, `A-B/S`, and comma lists `A,B`.
    pub fn parse(expr: &str) -> Result<Self> {
        let fields: Vec<&str> = expr.split_whitespace().collect();
        if fields.len() != 5 {
            return Err(Error::config(format!(
                "invalid backup cron schedule '{expr}': expected 5 fields (min hour dom mon dow) or '@every <duration>'"
            )));
        }
        let min_f = fields.first().copied().unwrap_or("");
        let hour_f = fields.get(1).copied().unwrap_or("");
        let dom_f = fields.get(2).copied().unwrap_or("");
        let mon_f = fields.get(3).copied().unwrap_or("");
        let dow_f = fields.get(4).copied().unwrap_or("");

        let mut minutes = [false; 60];
        parse_cron_field(min_f, 0, 59, false, expr, &mut minutes)?;
        let mut hours = [false; 24];
        parse_cron_field(hour_f, 0, 23, false, expr, &mut hours)?;
        let mut dom = [false; 32];
        let dom_wildcard = parse_cron_field(dom_f, 1, 31, false, expr, &mut dom)?;
        let mut months = [false; 13];
        parse_cron_field(mon_f, 1, 12, false, expr, &mut months)?;
        let mut dow = [false; 7];
        let dow_wildcard = parse_cron_field(dow_f, 0, 7, true, expr, &mut dow)?;

        let sched = Self {
            minutes,
            hours,
            dom,
            dom_wildcard,
            months,
            dow,
            dow_wildcard,
        };
        // Reject impossible dates (e.g. Feb 31) at parse time.
        let _ = sched.next_run_after(chrono::Utc::now())?;
        Ok(sched)
    }

    /// Compute the next UTC timestamp matching this schedule strictly after `after`.
    pub fn next_run_after(&self, after: chrono::DateTime<chrono::Utc>) -> Result<chrono::DateTime<chrono::Utc>> {
        use chrono::{Datelike, NaiveDate, Timelike};

        let start = after
            .with_second(0)
            .and_then(|dt| dt.with_nanosecond(0))
            .unwrap_or(after)
            + chrono::Duration::minutes(1);

        let mut date: NaiveDate = start.date_naive();
        let start_hour = start.hour() as usize;
        let start_minute = start.minute() as usize;

        // Search up to 8 years (covers leap-year Feb 29 schedules).
        for day_offset in 0..(366 * 8) {
            let month = date.month() as usize;
            let day = date.day() as usize;
            let weekday = date.weekday().num_days_from_sunday() as usize;

            let month_ok = self.months.get(month).copied().unwrap_or(false);
            let dom_ok = self.dom.get(day).copied().unwrap_or(false);
            let dow_ok = self.dow.get(weekday).copied().unwrap_or(false);
            let day_matches = if self.dom_wildcard && self.dow_wildcard {
                true
            } else if self.dom_wildcard {
                dow_ok
            } else if self.dow_wildcard {
                dom_ok
            } else {
                dom_ok || dow_ok
            };

            if month_ok && day_matches {
                let first_hour = if day_offset == 0 { start_hour } else { 0 };
                for h in first_hour..24 {
                    if !self.hours.get(h).copied().unwrap_or(false) {
                        continue;
                    }
                    let first_min = if day_offset == 0 && h == start_hour {
                        start_minute
                    } else {
                        0
                    };
                    for m in first_min..60 {
                        if self.minutes.get(m).copied().unwrap_or(false) {
                            if let Some(naive) = date.and_hms_opt(h as u32, m as u32, 0) {
                                return Ok(chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(
                                    naive,
                                    chrono::Utc,
                                ));
                            }
                        }
                    }
                }
            }

            date = date
                .succ_opt()
                .ok_or_else(|| Error::config("cron schedule date overflow"))?;
        }

        Err(Error::config("backup cron schedule has no valid occurrence within 8 years"))
    }
}

fn parse_cron_field(
    field: &str,
    min_val: usize,
    max_val: usize,
    is_dow: bool,
    full_expr: &str,
    out: &mut [bool],
) -> Result<bool> {
    if field.is_empty() {
        return Err(Error::config(format!(
            "empty field in backup cron schedule '{full_expr}'"
        )));
    }
    let mut is_wildcard = false;
    for part in field.split(',') {
        if part.is_empty() {
            return Err(Error::config(format!(
                "invalid field '{field}' in backup cron schedule '{full_expr}'"
            )));
        }
        let (range_part, step) = if let Some((lhs, rhs)) = part.split_once('/') {
            let s = rhs.parse::<usize>().map_err(|_| {
                Error::config(format!(
                    "invalid step '{part}' in backup cron schedule '{full_expr}'"
                ))
            })?;
            if s == 0 {
                return Err(Error::config(format!(
                    "step cannot be 0 in backup cron schedule '{full_expr}'"
                )));
            }
            (lhs, s)
        } else {
            (part, 1)
        };

        let (start, end) = if range_part == "*" {
            if step == 1 && !field.contains(',') {
                is_wildcard = true;
            }
            (min_val, max_val)
        } else if let Some((lo_str, hi_str)) = range_part.split_once('-') {
            let lo = lo_str.parse::<usize>().map_err(|_| {
                Error::config(format!(
                    "invalid field '{field}' in backup cron schedule '{full_expr}'"
                ))
            })?;
            let hi = hi_str.parse::<usize>().map_err(|_| {
                Error::config(format!(
                    "invalid field '{field}' in backup cron schedule '{full_expr}'"
                ))
            })?;
            if lo < min_val || hi > max_val || lo > hi {
                return Err(Error::config(format!(
                    "out-of-range '{part}' in backup cron schedule '{full_expr}'"
                )));
            }
            (lo, hi)
        } else {
            let val = range_part.parse::<usize>().map_err(|_| {
                Error::config(format!(
                    "invalid field '{field}' in backup cron schedule '{full_expr}'"
                ))
            })?;
            if val < min_val || val > max_val {
                return Err(Error::config(format!(
                    "out-of-range '{part}' in backup cron schedule '{full_expr}'"
                )));
            }
            if part.contains('/') {
                (val, max_val)
            } else {
                (val, val)
            }
        };

        let mut v = start;
        while v <= end {
            let idx = if is_dow && v == 7 { 0 } else { v };
            if let Some(slot) = out.get_mut(idx) {
                *slot = true;
            }
            v = v.saturating_add(step);
        }
    }
    Ok(is_wildcard)
}

#[derive(Debug, Clone)]
enum ParsedSchedule {
    Interval(Duration),
    Cron(CronSchedule),
}

impl ParsedSchedule {
    fn wait_duration_from(&self, now: chrono::DateTime<chrono::Utc>) -> Duration {
        match self {
            Self::Interval(d) => *d,
            Self::Cron(cron) => cron
                .next_run_after(now)
                .ok()
                .and_then(|next| (next - now).to_std().ok())
                .unwrap_or(Duration::from_secs(60)),
        }
    }

    fn nominal_interval(&self) -> Result<Duration> {
        match self {
            Self::Interval(d) => Ok(*d),
            Self::Cron(cron) => {
                let first = cron.next_run_after(chrono::Utc::now())?;
                let second = cron.next_run_after(first)?;
                Ok((second - first).to_std().unwrap_or(Duration::from_secs(60)))
            }
        }
    }
}

fn parse_schedule(raw: &str) -> Result<ParsedSchedule> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(Error::config("backup schedule cannot be empty"));
    }
    if let Some(rest) = s.strip_prefix("@every ") {
        let t = rest.trim();
        if let Some(ms) = t.strip_suffix("ms") {
            let n = ms
                .trim()
                .parse::<u64>()
                .map_err(|_| Error::config(format!("invalid @every schedule '{s}'")))?;
            return Ok(ParsedSchedule::Interval(Duration::from_millis(n.max(50))));
        }
        let secs = crate::config::parse_retention_duration_secs(t)?;
        return Ok(ParsedSchedule::Interval(Duration::from_secs(secs.max(1))));
    }
    let normalized = match s.to_ascii_lowercase().as_str() {
        "@minutely" => "* * * * *",
        "@hourly" => "0 * * * *",
        "@daily" | "@midnight" => "0 0 * * *",
        "@weekly" => "0 0 * * 0",
        "@monthly" => "0 0 1 * *",
        _ => s,
    };
    Ok(ParsedSchedule::Cron(CronSchedule::parse(normalized)?))
}

/// Parse `@every <duration>`, `@minutely`, `@hourly`, `@daily`, `@weekly`, `@monthly`,
/// or a standard 5-field UTC cron expression into its repeat cadence `Duration`.
pub fn parse_schedule_interval(raw: &str) -> Result<Duration> {
    parse_schedule(raw)?.nominal_interval()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod cron_tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn cron_parser_honors_cadences_ranges_and_lists() {
        let anchor = chrono::Utc.with_ymd_and_hms(2026, 3, 15, 10, 14, 20).unwrap();

        let hourly = CronSchedule::parse("0 * * * *").unwrap();
        let next_h = hourly.next_run_after(anchor).unwrap();
        assert_eq!(next_h, chrono::Utc.with_ymd_and_hms(2026, 3, 15, 11, 0, 0).unwrap());
        let next_h2 = hourly.next_run_after(next_h).unwrap();
        assert_eq!(next_h2 - next_h, chrono::Duration::hours(1));

        let q15 = CronSchedule::parse("*/15 * * * *").unwrap();
        let next_q = q15.next_run_after(anchor).unwrap();
        assert_eq!(next_q, chrono::Utc.with_ymd_and_hms(2026, 3, 15, 10, 15, 0).unwrap());
        let next_q2 = q15.next_run_after(next_q).unwrap();
        assert_eq!(next_q2 - next_q, chrono::Duration::minutes(15));

        let range_list = CronSchedule::parse("5,20 9-11 * * 1-5").unwrap();
        // 2026-03-15 is Sunday; next weekday is Monday 2026-03-16 at 09:05 UTC.
        let next_rl = range_list.next_run_after(anchor).unwrap();
        assert_eq!(next_rl, chrono::Utc.with_ymd_and_hms(2026, 3, 16, 9, 5, 0).unwrap());

        let sunday = CronSchedule::parse("30 2 * * 0").unwrap();
        let next_sun = sunday.next_run_after(anchor).unwrap();
        assert_eq!(next_sun, chrono::Utc.with_ymd_and_hms(2026, 3, 22, 2, 30, 0).unwrap());

        assert_eq!(parse_schedule_interval("0 * * * *").unwrap(), Duration::from_secs(3600));
        assert_eq!(parse_schedule_interval("*/15 * * * *").unwrap(), Duration::from_secs(900));
        assert_eq!(parse_schedule_interval("@hourly").unwrap(), Duration::from_secs(3600));
        assert!(CronSchedule::parse("60 * * * *").is_err());
        assert!(CronSchedule::parse("*/0 * * * *").is_err());
        assert!(CronSchedule::parse("0 0 31 2 *").is_err());
    }
}
