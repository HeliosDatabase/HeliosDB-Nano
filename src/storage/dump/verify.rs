//! Verification of a binary dump file before anything is restored from it.
//!
//! Two checks, both read-only:
//!
//! 1. **Checksum.** A full dump's header records a CRC32 (IEEE, the `crc32fast`
//!    crate) of the file as it was written, computed while the 8 KB header
//!    region was still zero. The check recomputes it the same way over the
//!    length the header records. A shorter file is reported as truncated, a
//!    different value as altered. An incremental dump has no filled-in header,
//!    so it gets the structural walk only; sections appended to a full dump
//!    after it was written are outside the recorded length and are likewise
//!    covered by the walk only.
//! 2. **Structure.** Every section is walked by its length fields without
//!    decompressing anything: a length that runs past the end of the file, an
//!    unknown marker or a missing end marker is refused with the section named.

use super::manager::{DumpMetadata, DumpType};
use super::DUMP_MAGIC_NUMBER;
use crate::{Error, Result};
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
    /// Whether the header carried a checksum that was compared.
    pub checksum_verified: bool,
}

fn refused(what: impl std::fmt::Display) -> Error {
    Error::storage(format!("dump verification failed: {}", what))
}

/// Verify `path` (checksum and structure) and report its layout.
pub fn verify_dump_file(path: &Path) -> Result<DumpLayout> {
    let file_len = std::fs::metadata(path)
        .map_err(|e| refused(format!("cannot read {}: {}", path.display(), e)))?
        .len();
    let header = read_header(path);
    let mut checksum_verified = false;
    if let Some(meta) = header
        .as_ref()
        .filter(|m| m.dump_type == DumpType::Full && !m.checksum.is_empty() && m.compressed_size > 0)
    {
        if file_len < meta.compressed_size {
            return Err(refused(format!(
                "file truncated: {} bytes, the header records {}",
                file_len, meta.compressed_size
            )));
        }
        let actual = checksum_of_prefix(path, meta.compressed_size)?;
        if !actual.eq_ignore_ascii_case(&meta.checksum) {
            // Name the section when the walk can find the damage; otherwise
            // report the file-level checksum.
            let at = walk(path, file_len)
                .err()
                .map(|e| format!(" ({})", e))
                .unwrap_or_default();
            return Err(refused(format!(
                "CRC32 checksum mismatch: header records {}, file has {}{}",
                meta.checksum, actual, at
            )));
        }
        checksum_verified = true;
    }
    let (version, tables) = walk(path, file_len)?;
    Ok(DumpLayout {
        version,
        tables,
        checksum_verified,
    })
}

/// The filled-in header of a full dump, or `None` (incremental, v1 without one).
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

/// CRC32 of the first `len` bytes with the header region read as zeros, which is
/// what the writer hashed.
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
}

impl Walker {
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
        self.pos += buf.len() as u64;
        Ok(())
    }

    fn skip(&mut self, n: u64, what: &str) -> Result<()> {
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

    fn skip_blob(&mut self, what: &str) -> Result<()> {
        let n = self.read_u32(what)?;
        self.skip(u64::from(n), what)
    }
}

/// Walk every section by its length fields. Returns the version and table names.
fn walk(path: &Path, len: u64) -> Result<(u32, Vec<String>)> {
    let file = File::open(path).map_err(|e| refused(format!("cannot open {}: {}", path.display(), e)))?;
    let mut w = Walker {
        reader: BufReader::with_capacity(256 * 1024, file),
        pos: 0,
        len,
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
    w.skip(HEADER_REGION, "metadata header")?;
    let mut tables: Vec<String> = Vec::new();
    let mut incremental = false;
    loop {
        if w.pos == w.len {
            // An incremental dump is written without an end marker.
            if incremental {
                break;
            }
            return Err(refused("file truncated: no end-of-dump marker"));
        }
        let mut marker = [0u8; 4];
        w.read_into(&mut marker, "section marker")?;
        match &marker {
            b"ENDD" => break,
            b"INCR" => {
                incremental = true;
                continue;
            }
            b"SCHM" if version >= 3 => w.skip_blob("schema objects section")?,
            b"TRGS" if version >= 3 => w.skip_blob("triggers section")?,
            // The partitioned tables of a dump (one length-prefixed blob, as
            // SCHM is): written by a build that has them, walked here so its
            // files are not refused as damaged before the restore reads them.
            b"PART" if version >= 3 => w.skip_blob("partitions section")?,
            b"TABL" => {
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
                w.skip_blob(&section)?; // schema
                w.skip_blob(&section)?; // indexes
                if version >= 2 {
                    w.skip_blob(&section)?; // constraints
                }
                w.skip(8, &section)?; // row count
                loop {
                    let batch = w.read_u32(&section)?;
                    if batch == 0 {
                        break;
                    }
                    w.skip(u64::from(batch), &section)?;
                }
                if !tables.contains(&name) {
                    tables.push(name);
                }
            }
            other => {
                return Err(refused(format!(
                    "unknown section marker {:?} at byte {}",
                    String::from_utf8_lossy(other),
                    w.pos - 4
                )))
            }
        }
    }
    Ok((version, tables))
}
