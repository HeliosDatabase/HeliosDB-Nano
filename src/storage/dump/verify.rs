//! Verification of a binary dump file before anything is restored from it.
//!
//! Checks, all read-only:
//!
//! 1. **Authenticated Encryption (if `HBAK0001`).** Chunked AES-256-GCM tags
//!    are verified before any inner bytes are parsed.
//! 2. **Header CRC32.** Recomputed over the recorded file length with the 8 KB
//!    header region zeroed.
//! 3. **Section Walk & v4 SHA-256 Manifest (`MANI`).** Every section is walked
//!    by its length fields and hashed with SHA-256; on v4 files carrying a
//!    `MANI` section, every section's SHA-256 and `total_sha256` are compared
//!    and any altered or truncated section is named explicitly.

use super::format::{DumpManifest, DumpSectionDigest};
use super::manager::{DumpEncryptionSecret, DumpMetadata, DumpType};
use super::DUMP_MAGIC_NUMBER;
use crate::{Error, Result};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::Path;

/// Size of the metadata region reserved after magic and version.
const HEADER_REGION: u64 = 8192;
/// Offset of that region (magic 8 + version 4).
const HEADER_OFFSET: u64 = 12;

/// What a verified dump holds, as far as a restore needs to know up front.
#[derive(Debug, Clone, Default)]
pub struct DumpLayout {
    /// The format version stamped in the file.
    pub version: u32,
    /// Table names of the `TABL` sections, in file order, without duplicates.
    pub tables: Vec<String>,
    /// Whether the header carried a checksum (and/or SHA-256 manifest) that was compared.
    pub checksum_verified: bool,
    /// Whether the v4 SHA-256 `MANI` manifest was present and verified.
    pub manifest_verified: bool,
}

fn refused(what: impl std::fmt::Display) -> Error {
    Error::storage(format!("dump verification failed: {}", what))
}

/// Verify `path` (unsealed dump file). If `path` is `HBAK0001`-encrypted, refuses naming that a key is required.
pub fn verify_dump_file(path: &Path) -> Result<DumpLayout> {
    verify_dump_file_with_secret(path, None)
}

/// Verify `path`, decrypting into a temporary file first when `path` is `HBAK0001`-sealed.
pub fn verify_dump_file_with_secret(path: &Path, secret: Option<&DumpEncryptionSecret>) -> Result<DumpLayout> {
    if is_sealed_backup(path)? {
        let Some(secret) = secret else {
            return Err(refused(
                "backup file is encrypted (HBAK0001); supply the database encryption key or passphrase",
            ));
        };
        let temp_guard = decrypt_to_temp(path, secret)?;
        return verify_unsealed_dump_file(&temp_guard.path);
    }
    verify_unsealed_dump_file(path)
}

pub(crate) struct TempDecryptedFile {
    pub path: std::path::PathBuf,
}

impl Drop for TempDecryptedFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub(crate) fn is_sealed_backup(path: &Path) -> Result<bool> {
    let mut f = File::open(path).map_err(|e| refused(format!("cannot open {}: {}", path.display(), e)))?;
    let mut head = [0u8; 8];
    let n = f
        .read(&mut head)
        .map_err(|e| refused(format!("cannot read {}: {}", path.display(), e)))?;
    Ok(crate::crypto::envelope::is_encrypted_backup_file(
        head.get(..n).unwrap_or_default(),
    ))
}

pub(crate) fn decrypt_to_temp(path: &Path, secret: &DumpEncryptionSecret) -> Result<TempDecryptedFile> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let temp_name = format!(".heliodump-dec-{}-{}.tmp", std::process::id(), uuid::Uuid::new_v4());
    let temp_path = parent.join(temp_name);
    let mut reader = BufReader::new(
        File::open(path).map_err(|e| refused(format!("cannot open encrypted backup {}: {}", path.display(), e)))?,
    );
    let mut writer = std::io::BufWriter::new(
        File::create(&temp_path)
            .map_err(|e| refused(format!("cannot create temporary buffer {}: {}", temp_path.display(), e)))?,
    );
    let guard = TempDecryptedFile { path: temp_path };
    match secret {
        DumpEncryptionSecret::Dek(dek) => {
            crate::crypto::envelope::decrypt_backup_stream_with_key(&mut reader, &mut writer, dek)
                .map_err(|e| refused(format!("authenticated backup decryption failed: {e}")))?;
        }
        DumpEncryptionSecret::Passphrase(pass) => {
            crate::crypto::envelope::decrypt_backup_stream_with_passphrase(&mut reader, &mut writer, pass.as_bytes())
                .map_err(|e| refused(format!("passphrase backup decryption failed: {e}")))?;
        }
    }
    use std::io::Write as _;
    writer
        .flush()
        .map_err(|e| refused(format!("flush error during backup verification: {e}")))?;
    drop(writer);
    Ok(guard)
}

fn verify_unsealed_dump_file(path: &Path) -> Result<DumpLayout> {
    verify_unsealed_dump_file_with_ordinals(path).map(|(layout, _)| layout)
}

/// Verify an already-unsealed dump file and return both its `DumpLayout` and the
/// ordinal (`0..`) of the latest `TABL` section for each table name.
pub(crate) fn verify_unsealed_dump_file_with_ordinals(path: &Path) -> Result<(DumpLayout, HashMap<String, usize>)> {
    let file_len = std::fs::metadata(path)
        .map_err(|e| refused(format!("cannot read {}: {}", path.display(), e)))?
        .len();
    let header = read_header(path);
    let checksum_verified = if let Some(meta) = header
        .as_ref()
        .filter(|m| m.dump_type == DumpType::Full && !m.checksum.is_empty() && m.compressed_size > 0)
    {
        if file_len < meta.compressed_size {
            // Walk first to name the truncated section if possible.
            let section_note = walk_and_verify_manifest(path, file_len)
                .err()
                .map(|e| format!(" ({e})"))
                .unwrap_or_default();
            return Err(refused(format!(
                "file truncated: {} bytes, the header records {}{}",
                file_len, meta.compressed_size, section_note
            )));
        }
        let actual = checksum_of_prefix(path, meta.compressed_size)?;
        if !actual.eq_ignore_ascii_case(&meta.checksum) {
            let at = walk_and_verify_manifest(path, file_len)
                .err()
                .map(|e| format!(" ({e})"))
                .unwrap_or_default();
            return Err(refused(format!(
                "CRC32 checksum mismatch: header records {}, file has {}{}",
                meta.checksum, actual, at
            )));
        }
        true
    } else {
        false
    };
    let (version, tables, manifest_verified, latest_table_ordinal) = walk_and_verify_manifest(path, file_len)?;
    Ok((
        DumpLayout {
            version,
            tables,
            checksum_verified: checksum_verified || manifest_verified,
            manifest_verified,
        },
        latest_table_ordinal,
    ))
}

fn read_header(path: &Path) -> Option<DumpMetadata> {
    let mut reader = BufReader::new(File::open(path).ok()?);
    reader.seek(SeekFrom::Start(HEADER_OFFSET)).ok()?;
    let mut len_bytes = [0u8; 4];
    reader.read_exact(&mut len_bytes).ok()?;
    let len = u32::from_le_bytes(len_bytes) as usize;
    if len == 0 || len as u64 > HEADER_REGION - 4 {
        return None;
    }
    let mut json = vec![0u8; len];
    reader.read_exact(&mut json).ok()?;
    serde_json::from_slice(&json).ok()
}

fn checksum_of_prefix(path: &Path, len: u64) -> Result<String> {
    let file = File::open(path).map_err(|e| refused(format!("cannot open {}: {}", path.display(), e)))?;
    let mut reader = BufReader::new(file).take(len);
    let mut hasher = crc32fast::Hasher::new();
    let mut buffer = vec![0u8; 64 * 1024];
    let mut pos = 0u64;
    let zero_start = HEADER_OFFSET;
    let zero_end = HEADER_OFFSET + HEADER_REGION;
    loop {
        let n = reader
            .read(&mut buffer)
            .map_err(|e| refused(format!("read error at byte {}: {}", pos, e)))?;
        if n == 0 {
            break;
        }
        let chunk = buffer.get_mut(..n).unwrap_or_default();
        for (i, byte) in chunk.iter_mut().enumerate() {
            let at = pos + i as u64;
            if at >= zero_start && at < zero_end {
                *byte = 0;
            }
        }
        hasher.update(chunk);
        pos += n as u64;
    }
    Ok(format!("{:08x}", hasher.finalize()))
}

struct Walker {
    reader: BufReader<File>,
    pos: u64,
    len: u64,
    section_hasher: Option<Sha256>,
    total_hasher: Sha256,
}

impl Walker {
    fn begin_section(&mut self, marker: &[u8; 4]) {
        let mut h = Sha256::new();
        h.update(marker);
        self.total_hasher.update(marker);
        self.section_hasher = Some(h);
    }

    fn finish_section(&mut self, marker: &str, name: String, start_offset: u64) -> DumpSectionDigest {
        let sha256 = self
            .section_hasher
            .take()
            .map(|h| hex_sha256(h.finalize().as_slice()))
            .unwrap_or_default();
        DumpSectionDigest {
            marker: marker.to_string(),
            name,
            offset: start_offset,
            length: self.pos.saturating_sub(start_offset),
            sha256,
        }
    }

    fn read_u32(&mut self, what: &str) -> Result<u32> {
        let mut b = [0u8; 4];
        self.read_into(&mut b, what)?;
        Ok(u32::from_le_bytes(b))
    }

    fn read_into(&mut self, buf: &mut [u8], what: &str) -> Result<()> {
        if self.pos + buf.len() as u64 > self.len {
            return Err(refused(format!("truncated in {} at byte {}", what, self.pos)));
        }
        self.reader
            .read_exact(buf)
            .map_err(|e| refused(format!("{} at byte {}: {}", what, self.pos, e)))?;
        if let Some(h) = &mut self.section_hasher {
            h.update(&*buf);
            self.total_hasher.update(&*buf);
        }
        self.pos += buf.len() as u64;
        Ok(())
    }

    fn hash_bytes(&mut self, n: u64, what: &str) -> Result<()> {
        if self.pos + n > self.len {
            return Err(refused(format!(
                "truncated in {} at byte {} ({} bytes declared, {} left)",
                what,
                self.pos,
                n,
                self.len - self.pos
            )));
        }
        let mut rem = n;
        let mut buf = [0u8; 16 * 1024];
        while rem > 0 {
            let step = (rem as usize).min(buf.len());
            let dst = buf.get_mut(..step).unwrap_or_default();
            self.reader
                .read_exact(dst)
                .map_err(|e| refused(format!("{} at byte {}: {}", what, self.pos, e)))?;
            if let Some(h) = &mut self.section_hasher {
                h.update(&*dst);
                self.total_hasher.update(&*dst);
            }
            self.pos += step as u64;
            rem -= step as u64;
        }
        Ok(())
    }

    fn skip_raw(&mut self, n: u64, what: &str) -> Result<()> {
        if self.pos + n > self.len {
            return Err(refused(format!(
                "truncated in {} at byte {} ({} bytes declared, {} left)",
                what,
                self.pos,
                n,
                self.len - self.pos
            )));
        }
        self.reader
            .seek_relative(n as i64)
            .map_err(|e| refused(format!("{} at byte {}: {}", what, self.pos, e)))?;
        self.pos += n;
        Ok(())
    }

    fn hash_blob(&mut self, what: &str) -> Result<()> {
        let n = self.read_u32(what)?;
        self.hash_bytes(u64::from(n), what)
    }
}

pub(crate) fn hex_sha256(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Compute a `DumpManifest` over an already-written unsealed dump file right before `MANI`/`ENDD`.
pub(crate) fn compute_manifest_for_prefix(path: &Path, end_pos: u64) -> Result<DumpManifest> {
    let (_, _, computed, total_sha256, _) = walk_sections_raw(path, end_pos, true)?;
    Ok(DumpManifest {
        algorithm: "SHA-256".to_string(),
        sections: computed,
        total_sha256,
    })
}

fn walk_and_verify_manifest(path: &Path, len: u64) -> Result<(u32, Vec<String>, bool, HashMap<String, usize>)> {
    let (version, tables, _, _, latest_table_ordinal) = walk_sections_raw(path, len, false)?;
    // Check if `MANI` was verified inside `walk_sections_raw` (for v4 full dumps).
    let manifest_verified = version >= 4 && read_header(path).is_some_and(|h| h.dump_type == DumpType::Full);
    Ok((version, tables, manifest_verified, latest_table_ordinal))
}

fn walk_sections_raw(
    path: &Path,
    len: u64,
    building_manifest: bool,
) -> Result<(u32, Vec<String>, Vec<DumpSectionDigest>, String, HashMap<String, usize>)> {
    let file = File::open(path).map_err(|e| refused(format!("cannot open {}: {}", path.display(), e)))?;
    let mut w = Walker {
        reader: BufReader::with_capacity(256 * 1024, file),
        pos: 0,
        len,
        section_hasher: None,
        total_hasher: Sha256::new(),
    };
    let mut magic = [0u8; 8];
    w.read_into(&mut magic, "file header")?;
    if &magic != DUMP_MAGIC_NUMBER {
        return Err(refused("not a dump file (bad magic bytes)"));
    }
    let version = w.read_u32("file header")?;
    if version == 0 || version > super::DUMP_VERSION {
        return Err(refused(format!("unsupported dump version {}", version)));
    }
    w.skip_raw(HEADER_REGION, "metadata header")?;
    // Reset total_hasher after the header so `total_sha256` covers the section body cleanly.
    w.total_hasher = Sha256::new();

    let mut tables: Vec<String> = Vec::new();
    let mut latest_table_ordinal: HashMap<String, usize> = HashMap::new();
    let mut tabl_count: usize = 0;
    let mut digests: Vec<DumpSectionDigest> = Vec::new();
    let mut recorded_manifest: Option<DumpManifest> = None;
    let mut incremental = false;

    loop {
        if w.pos == w.len {
            if incremental || building_manifest {
                break;
            }
            return Err(refused("file truncated: no end-of-dump marker"));
        }
        let section_start = w.pos;
        let mut marker = [0u8; 4];
        w.read_into(&mut marker, "section marker")?;
        match &marker {
            b"ENDD" => break,
            b"INCR" => {
                incremental = true;
                continue;
            }
            b"MANI" => {
                let total_so_far = hex_sha256(w.total_hasher.clone().finalize().as_slice());
                let manifest_len = w.read_u32("manifest section")?;
                if u64::from(manifest_len) > w.len - w.pos {
                    return Err(refused(format!("truncated in manifest section at byte {}", w.pos)));
                }
                let mut mbytes = vec![0u8; manifest_len as usize];
                w.read_into(&mut mbytes, "manifest section")?;
                if version >= 4 {
                    let parsed: DumpManifest = serde_json::from_slice(&mbytes)
                        .map_err(|e| refused(format!("corrupt SHA-256 manifest section: {e}")))?;
                    if parsed.sections.len() != digests.len() {
                        return Err(refused(format!(
                            "SHA-256 manifest section count mismatch: manifest lists {}, file has {}",
                            parsed.sections.len(),
                            digests.len()
                        )));
                    }
                    for (expected, actual) in parsed.sections.iter().zip(digests.iter()) {
                        if !expected.sha256.eq_ignore_ascii_case(&actual.sha256) || expected.length != actual.length {
                            return Err(refused(format!(
                                "SHA-256 mismatch in {}: manifest records {}, file has {}",
                                actual.name, expected.sha256, actual.sha256
                            )));
                        }
                    }
                    if !parsed.total_sha256.eq_ignore_ascii_case(&total_so_far) {
                        return Err(refused(format!(
                            "SHA-256 manifest total mismatch: manifest records {}, file has {}",
                            parsed.total_sha256, total_so_far
                        )));
                    }
                    recorded_manifest = Some(parsed);
                }
            }
            b"SCHM" if version >= 3 => {
                w.begin_section(&marker);
                w.hash_blob("schema objects section")?;
                digests.push(w.finish_section("SCHM", "schema objects section".to_string(), section_start));
            }
            b"TRGS" if version >= 3 => {
                w.begin_section(&marker);
                w.hash_blob("triggers section")?;
                digests.push(w.finish_section("TRGS", "triggers section".to_string(), section_start));
            }
            b"PART" if version >= 3 => {
                w.begin_section(&marker);
                w.hash_blob("partitions section")?;
                digests.push(w.finish_section("PART", "partitions section".to_string(), section_start));
            }
            b"SHRD" => {
                w.begin_section(&marker);
                w.hash_blob("shard declarations section")?;
                digests.push(w.finish_section("SHRD", "shard declarations section".to_string(), section_start));
            }
            b"OBJS" => {
                w.begin_section(&marker);
                w.hash_blob("extended objects section")?;
                digests.push(w.finish_section("OBJS", "extended objects section".to_string(), section_start));
            }
            b"TABL" => {
                let ordinal = tabl_count;
                tabl_count += 1;
                w.begin_section(&marker);
                let name_len = w.read_u32("table section name")?;
                if u64::from(name_len) > w.len - w.pos {
                    return Err(refused(format!(
                        "table section name at byte {} runs past the end",
                        w.pos
                    )));
                }
                let mut name = vec![0u8; name_len as usize];
                w.read_into(&mut name, "table section name")?;
                let name = String::from_utf8(name)
                    .map_err(|_| refused(format!("table section name at byte {} is not UTF-8", w.pos)))?;
                let section = format!("table section '{}'", name);
                w.hash_blob(&section)?; // schema
                w.hash_blob(&section)?; // indexes
                if version >= 2 {
                    w.hash_blob(&section)?; // constraints
                }
                w.hash_bytes(8, &section)?; // row count
                loop {
                    let batch = w.read_u32(&section)?;
                    if batch == 0 {
                        break;
                    }
                    w.hash_bytes(u64::from(batch), &section)?;
                }
                digests.push(w.finish_section("TABL", section, section_start));
                latest_table_ordinal.insert(name.clone(), ordinal);
                if !tables.contains(&name) {
                    tables.push(name);
                }
            }
            other => {
                return Err(refused(format!(
                    "unknown section marker {:?} at byte {}",
                    String::from_utf8_lossy(other),
                    w.pos - 4
                )));
            }
        }
    }

    if !building_manifest && !incremental && version >= 4 && recorded_manifest.is_none() {
        return Err(refused("missing SHA-256 manifest section (MANI) in v4 dump"));
    }
    let total_sha256 = hex_sha256(w.total_hasher.finalize().as_slice());
    Ok((version, tables, digests, total_sha256, latest_table_ordinal))
}
