//! Durable index snapshots (R4.2).
//!
//! ART trees and standard HNSW graphs are memory-only structures that were
//! historically rebuilt from a full table scan on every open (94.5s for the
//! 678k x 768-dim incident dataset). This module defines the on-disk snapshot
//! format that lets a reopen skip that rebuild entirely.
//!
//! # Design: checkpoint snapshots with crash-invalidated validity markers
//!
//! Two artifact kinds are persisted, each with a *validity marker* written in
//! the same RocksDB `WriteBatch`:
//!
//! - **ART entries** — `idxsnap:{table}` holds every `(encoded_key, row_ids)`
//!   pair of every ART index registered on the table ([`ArtTableSnapshot`]),
//!   `idxsnapv:{table}` is its marker.
//! - **HNSW graphs** — the graph itself is dumped through `hnsw_rs`'s
//!   `file_dump` into `{data_dir}/hnsw_snapshots/{basename}.hnsw.{graph,data}`,
//!   and `vecsnap:{index}` holds the row-id mappings + construction params
//!   ([`VectorGraphSidecar`]); `vecsnapv:{index}` is its marker.
//!
//! # Checkpoint moments (chosen + documented)
//!
//! Snapshots are written at **clean shutdown** (`EmbeddedDatabase` drop/close
//! with no open transaction) and on the explicit
//! `StorageEngine::persist_index_snapshots()` checkpoint API. They are *not*
//! written per-mutation: the DML hot path stays untouched except for one
//! relaxed atomic load.
//!
//! # Crash correctness (no WAL-tail replay needed)
//!
//! The invariant is: *a validity marker exists if and only if the snapshot
//! exactly matches the index-relevant on-disk state*. It is maintained by
//! deleting all markers (durably, via RocksDB delete) on the **first**
//! index-mutating operation after a checkpoint — the index managers carry a
//! `snapshot_clean` flag and an invalidation hook wired by the engine. Index
//! registration at open also counts as a mutation, so markers are effectively
//! consumed by the open that reads them.
//!
//! Consequently:
//! - clean shutdown → reopen: markers valid, snapshot loaded, **no scan**;
//! - crash after post-checkpoint mutations: markers already deleted before
//!   the first mutation hit the data keyspace → next open falls back to the
//!   full scan rebuild (the pre-R4.2 behaviour, always correct);
//! - crash before any mutation: snapshot still matches state, loading it is
//!   correct whether or not the marker survived.
//!
//! This trades "fast open after a crash" (rare) for zero hot-path overhead
//! and no logical-WAL coupling; WAL-tail replay into the index layer can be
//! layered on later without changing the format.
//!
//! # HNSW graph dump files (Sprinter 746342a0bfbb)
//!
//! - **Names.** Each checkpoint dumps a graph under a fresh basename,
//!   `{stable index id:016x}-{generation:016x}` ([`graph_dump_basename`]): never
//!   the index name, whose filesystem-safe form was lossy (`a.b` and `a_b` both
//!   became `a_b` and shared one dump). The sidecar records the basename.
//! - **Atomic switch.** The dump is written into a staging directory, fsynced
//!   and renamed into [`HNSW_SNAPSHOT_DIR`]; then the sidecar and its marker are
//!   written in ONE RocksDB batch; then the previous dump's files are removed.
//!   A crash at any point leaves either the old sidecar with its files or the
//!   new one with its files.
//! - **Unchanged indexes are not dumped again.** An index that has not changed
//!   since the dump its sidecar describes (or since the reload from it) keeps
//!   that dump; the checkpoint only re-arms its marker, which the first
//!   mutation of ANY vector index deletes.
//! - **Sweep at open.** Every dump file no valid sidecar references, and every
//!   leftover staging directory, is deleted ([`sweep_graph_dumps`]).
//! - **At-rest encryption.** hnsw_rs reads and writes plaintext files only, so
//!   an encrypted store writes NO graph dump: its HNSW indexes are rebuilt
//!   from the sealed rows at every open (open time grows with index size; each
//!   rebuild is logged with its duration), and dump files an unencrypted run
//!   left behind (and their sidecars) are deleted at the first encrypted open.
//!   Deleting unlinks them; it does not erase their bytes from free disk blocks.
//!
//! # Versioning / migration
//!
//! [`ArtTableSnapshot::key_encoding_version`] records the ART key encoding the
//! entries were produced with ([`ART_KEY_ENCODING_VERSION`], v2 = the R4.4
//! order-preserving encoding: sign-flipped big-endian integers, total-order
//! floats, escaped composite separators). A snapshot whose versions do not
//! match the running binary is ignored and the table is rebuilt from rows —
//! pre-R4.2 data directories simply have no snapshots and migrate by
//! rebuilding once, exactly as every open did before.

use serde::{Deserialize, Serialize};

/// Snapshot container format version (v2 adds WAL/redo sequence + CRC32C framing).
pub const INDEX_SNAPSHOT_FORMAT_VERSION: u32 = 2;

/// Fixed-header magic for `SnapshotMarkerV2` (`idxsnapv:` / `vecsnapv:`).
pub const SNAPSHOT_MARKER_V2_MAGIC: [u8; 4] = *b"ISNV";
/// Encoded byte length of `SnapshotMarkerV2`.
pub const SNAPSHOT_MARKER_V2_LEN: usize = 44;

const CRC32C_POLY: u32 = 0x82F6_3B78;

const fn crc32c_entry(byte: u32) -> u32 {
    let mut crc = byte;
    let mut bit = 0;
    while bit < 8 {
        if (crc & 1) != 0 {
            crc = (crc >> 1) ^ CRC32C_POLY;
        } else {
            crc >>= 1;
        }
        bit += 1;
    }
    crc
}

macro_rules! crc32c_table_256 {
    ($($base:expr),* $(,)?) => {
        [
            crc32c_entry(0), crc32c_entry(1), crc32c_entry(2), crc32c_entry(3),
            crc32c_entry(4), crc32c_entry(5), crc32c_entry(6), crc32c_entry(7),
            crc32c_entry(8), crc32c_entry(9), crc32c_entry(10), crc32c_entry(11),
            crc32c_entry(12), crc32c_entry(13), crc32c_entry(14), crc32c_entry(15),
            $(
                crc32c_entry($base),
                crc32c_entry($base + 1),
                crc32c_entry($base + 2),
                crc32c_entry($base + 3),
                crc32c_entry($base + 4),
                crc32c_entry($base + 5),
                crc32c_entry($base + 6),
                crc32c_entry($base + 7),
                crc32c_entry($base + 8),
                crc32c_entry($base + 9),
                crc32c_entry($base + 10),
                crc32c_entry($base + 11),
                crc32c_entry($base + 12),
                crc32c_entry($base + 13),
                crc32c_entry($base + 14),
                crc32c_entry($base + 15)
            ),*
        ]
    };
}

const fn build_crc32c_table() -> [u32; 256] {
    crc32c_table_256!(16, 32, 48, 64, 80, 96, 112, 128, 144, 160, 176, 192, 208, 224, 240)
}

static CRC32C_TABLE: [u32; 256] = build_crc32c_table();

/// Pure-Rust Castagnoli CRC32C checksum (RFC 3720 / iSCSI polynomial `0x82F63B78`).
#[inline]
pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        let idx = ((crc ^ u32::from(b)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32C_TABLE.get(idx).copied().unwrap_or(0);
    }
    !crc
}

/// ART key encoding version the snapshot entries were written with.
///
/// v1: raw `to_be_bytes` integers (not order-preserving for negatives).
/// v2: order-preserving encoding (R4.4) — sign-flipped big-endian integers,
///     total-order floats, `0x00 -> 0x00 0xFF` escaping inside composite
///     string/byte values.
/// v3: the v2 encoding, bumped in 4.41.1 to retire v2 snapshots. Earlier trees
///     dropped the row ids of keys that end at an inner node whenever that node
///     was resized, so a v2 snapshot can be missing entries; it is ignored and
///     the table's indexes are rebuilt from rows once.
/// v4: order-preserving, scale-normalized `NUMERIC` key encoding (`6 == 6.00`,
///     `-0.00 == 0`, signed base-10 exponent + digit mantissa).
/// v5: the v4 encoding, bumped in 5.5.1 to retire v4 snapshots. The key of an entry
///     that other keys continue after more than ten shared bytes was written cut
///     short, so the index lost that value at the next open; the indexes are rebuilt
///     from rows once.
pub const ART_KEY_ENCODING_VERSION: u32 = 5;

/// RocksDB key prefixes for snapshot blobs and their validity markers.
pub const ART_SNAPSHOT_PREFIX: &str = "idxsnap:";
pub const ART_SNAPSHOT_MARKER_PREFIX: &str = "idxsnapv:";
pub const VEC_SNAPSHOT_PREFIX: &str = "vecsnap:";
pub const VEC_SNAPSHOT_MARKER_PREFIX: &str = "vecsnapv:";

/// Subdirectory of the data dir holding `hnsw_rs` graph dumps.
pub const HNSW_SNAPSHOT_DIR: &str = "hnsw_snapshots";
/// The two files of one graph dump: `{basename}{suffix}`.
pub const HNSW_GRAPH_SUFFIX: &str = crate::vector::hnsw_index::GRAPH_FILE_SUFFIX;
pub const HNSW_DATA_SUFFIX: &str = crate::vector::hnsw_index::DATA_FILE_SUFFIX;

/// Sprinter 746342a0bfbb: the basename of one checkpoint's dump of the index
/// whose stable id is `index_id`. `generation` makes it unique per checkpoint,
/// so a new dump never overwrites the files the current sidecar references.
pub fn graph_dump_basename(index_id: u64, generation: u64) -> String {
    format!("{index_id:016x}-{generation:016x}")
}

/// Whether both files of the dump `basename` are present in `dir`.
pub fn graph_dump_files_present(dir: &std::path::Path, basename: &str) -> bool {
    [HNSW_GRAPH_SUFFIX, HNSW_DATA_SUFFIX]
        .iter()
        .all(|suffix| dir.join(format!("{basename}{suffix}")).is_file())
}

/// Remove both files of the dump `basename` from `dir`; a missing file is fine.
pub fn remove_graph_dump(dir: &std::path::Path, basename: &str) -> std::io::Result<()> {
    for suffix in [HNSW_GRAPH_SUFFIX, HNSW_DATA_SUFFIX] {
        match std::fs::remove_file(dir.join(format!("{basename}{suffix}"))) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Sprinter 746342a0bfbb: delete from `dir` every graph dump file whose
/// basename is not in `keep`, and every leftover dump staging directory.
/// Anything else in `dir` is left alone. Returns how many entries were
/// removed; a failure to remove one is warned and the sweep goes on.
pub fn sweep_graph_dumps(dir: &std::path::Path, keep: &std::collections::HashSet<&str>) -> u64 {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return 0,
        Err(e) => {
            tracing::warn!("HNSW snapshot sweep: cannot list {}: {}", dir.display(), e);
            return 0;
        }
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let (is_dir, is_file) = match entry.file_type() {
            Ok(file_type) => (file_type.is_dir(), file_type.is_file()),
            Err(_) => continue,
        };
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let result = if is_dir && name.starts_with(crate::vector::hnsw_index::DUMP_STAGING_PREFIX) {
            std::fs::remove_dir_all(&path)
        } else {
            let basename = name
                .strip_suffix(HNSW_GRAPH_SUFFIX)
                .or_else(|| name.strip_suffix(HNSW_DATA_SUFFIX));
            match basename {
                Some(basename) if is_file && !keep.contains(basename) => std::fs::remove_file(&path),
                _ => continue,
            }
        };
        match result {
            Ok(()) => removed += 1,
            Err(e) => tracing::warn!("HNSW snapshot sweep: cannot remove {}: {}", path.display(), e),
        }
    }
    removed
}

/// SHA-256 of one graph dump file (spec P2.2: recorded in the sidecar, so a
/// dump that is not the one the sidecar describes — another checkpoint's,
/// a truncated or missing one — is never loaded).
pub fn dump_file_digest(path: &std::path::Path) -> std::io::Result<[u8; 32]> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut hash = Sha256::new();
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hash.update(buffer.get(..count).unwrap_or_default());
    }
    Ok(hash.finalize().into())
}

pub fn art_snapshot_key(table: &str) -> Vec<u8> {
    format!("{ART_SNAPSHOT_PREFIX}{table}").into_bytes()
}

pub fn art_snapshot_marker_key(table: &str) -> Vec<u8> {
    format!("{ART_SNAPSHOT_MARKER_PREFIX}{table}").into_bytes()
}

pub fn vec_snapshot_key(index: &str) -> Vec<u8> {
    format!("{VEC_SNAPSHOT_PREFIX}{index}").into_bytes()
}

pub fn vec_snapshot_marker_key(index: &str) -> Vec<u8> {
    format!("{VEC_SNAPSHOT_MARKER_PREFIX}{index}").into_bytes()
}

/// Legacy v1 validity marker payload (retained for compatibility).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotMarker {
    pub format_version: u32,
    pub key_encoding_version: u32,
    /// Unix seconds at checkpoint time (diagnostics only).
    pub checkpointed_at_secs: u64,
}

impl SnapshotMarker {
    pub fn current() -> Self {
        Self {
            format_version: INDEX_SNAPSHOT_FORMAT_VERSION,
            key_encoding_version: ART_KEY_ENCODING_VERSION,
            checkpointed_at_secs: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
        }
    }

    pub fn matches_current(&self) -> bool {
        self.format_version == INDEX_SNAPSHOT_FORMAT_VERSION && self.key_encoding_version == ART_KEY_ENCODING_VERSION
    }

    /// Marker check for HNSW graph snapshots. The ART key encoding does not
    /// apply to them, so retiring ART snapshots must not force a graph rebuild.
    pub fn matches_current_format(&self) -> bool {
        self.format_version == INDEX_SNAPSHOT_FORMAT_VERSION
    }
}

/// Checksummed, WAL-sequence-stamped v2 validity marker (`idxsnapv:` / `vecsnapv:`).
///
/// Layout (44 bytes little-endian):
/// - `0..4`:   `magic` (`b"ISNV"`)
/// - `4..8`:   `format_version` (`u32`)
/// - `8..12`:  `key_encoding_version` (`u32`)
/// - `12..20`: `checkpoint_wal_seq` (`u64`)
/// - `20..28`: `checkpoint_redo_seq` (`u64`)
/// - `28..36`: `checkpointed_at_secs` (`u64`)
/// - `36..40`: `blob_crc32c` (`u32`)
/// - `40..44`: `header_crc32c` (`u32` over bytes `0..40`)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMarkerV2 {
    pub magic: [u8; 4],
    pub format_version: u32,
    pub key_encoding_version: u32,
    pub checkpoint_wal_seq: u64,
    pub checkpoint_redo_seq: u64,
    pub checkpointed_at_secs: u64,
    pub blob_crc32c: u32,
    pub header_crc32c: u32,
}

impl SnapshotMarkerV2 {
    pub fn new(checkpoint_wal_seq: u64, checkpoint_redo_seq: u64, blob_crc32c: u32) -> Self {
        let checkpointed_at_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let mut marker = Self {
            magic: SNAPSHOT_MARKER_V2_MAGIC,
            format_version: INDEX_SNAPSHOT_FORMAT_VERSION,
            key_encoding_version: ART_KEY_ENCODING_VERSION,
            checkpoint_wal_seq,
            checkpoint_redo_seq,
            checkpointed_at_secs,
            blob_crc32c,
            header_crc32c: 0,
        };
        let encoded = marker.encode_without_header_crc();
        marker.header_crc32c = crc32c(encoded.get(..40).unwrap_or_default());
        marker
    }

    fn encode_without_header_crc(&self) -> [u8; SNAPSHOT_MARKER_V2_LEN] {
        let mut buf = [0u8; SNAPSHOT_MARKER_V2_LEN];
        if let Some(dst) = buf.get_mut(0..4) {
            dst.copy_from_slice(&self.magic);
        }
        if let Some(dst) = buf.get_mut(4..8) {
            dst.copy_from_slice(&self.format_version.to_le_bytes());
        }
        if let Some(dst) = buf.get_mut(8..12) {
            dst.copy_from_slice(&self.key_encoding_version.to_le_bytes());
        }
        if let Some(dst) = buf.get_mut(12..20) {
            dst.copy_from_slice(&self.checkpoint_wal_seq.to_le_bytes());
        }
        if let Some(dst) = buf.get_mut(20..28) {
            dst.copy_from_slice(&self.checkpoint_redo_seq.to_le_bytes());
        }
        if let Some(dst) = buf.get_mut(28..36) {
            dst.copy_from_slice(&self.checkpointed_at_secs.to_le_bytes());
        }
        if let Some(dst) = buf.get_mut(36..40) {
            dst.copy_from_slice(&self.blob_crc32c.to_le_bytes());
        }
        if let Some(dst) = buf.get_mut(40..44) {
            dst.copy_from_slice(&self.header_crc32c.to_le_bytes());
        }
        buf
    }

    pub fn encode(&self) -> [u8; SNAPSHOT_MARKER_V2_LEN] {
        let mut out = self.encode_without_header_crc();
        let hdr_crc = crc32c(out.get(..40).unwrap_or_default());
        if let Some(dst) = out.get_mut(40..44) {
            dst.copy_from_slice(&hdr_crc.to_le_bytes());
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != SNAPSHOT_MARKER_V2_LEN {
            return None;
        }
        let magic: [u8; 4] = bytes.get(0..4)?.try_into().ok()?;
        if magic != SNAPSHOT_MARKER_V2_MAGIC {
            return None;
        }
        let header_crc32c = u32::from_le_bytes(bytes.get(40..44)?.try_into().ok()?);
        if crc32c(bytes.get(0..40)?) != header_crc32c {
            return None;
        }
        Some(Self {
            magic,
            format_version: u32::from_le_bytes(bytes.get(4..8)?.try_into().ok()?),
            key_encoding_version: u32::from_le_bytes(bytes.get(8..12)?.try_into().ok()?),
            checkpoint_wal_seq: u64::from_le_bytes(bytes.get(12..20)?.try_into().ok()?),
            checkpoint_redo_seq: u64::from_le_bytes(bytes.get(20..28)?.try_into().ok()?),
            checkpointed_at_secs: u64::from_le_bytes(bytes.get(28..36)?.try_into().ok()?),
            blob_crc32c: u32::from_le_bytes(bytes.get(36..40)?.try_into().ok()?),
            header_crc32c,
        })
    }

    pub fn matches_art(&self) -> bool {
        self.format_version == INDEX_SNAPSHOT_FORMAT_VERSION && self.key_encoding_version == ART_KEY_ENCODING_VERSION
    }

    pub fn matches_vector(&self) -> bool {
        self.format_version == INDEX_SNAPSHOT_FORMAT_VERSION
    }

    pub fn validate_blob(&self, blob: &[u8]) -> bool {
        crc32c(blob) == self.blob_crc32c
    }
}

/// One ART index's serialized entries: `(encoded key, row ids)` pairs in
/// iteration order. Multi-value (non-unique) keys carry all row ids.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtIndexSnapshot {
    pub name: String,
    pub table: String,
    pub columns: Vec<String>,
    /// `ArtIndexType` tag: 0 = PrimaryKey, 1 = ForeignKey, 2 = Unique, 3 = Manual.
    pub index_type: u8,
    pub entries: Vec<(Vec<u8>, Vec<u64>)>,
}

/// All ART indexes of one table, snapshotted together so the open path can
/// take a single load-or-scan decision per table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtTableSnapshot {
    pub format_version: u32,
    pub key_encoding_version: u32,
    pub indexes: Vec<ArtIndexSnapshot>,
}

/// Sidecar for a dumped standard HNSW graph: everything needed to
/// reconstruct the in-memory wrapper around the reloaded `hnsw_rs` graph.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorGraphSidecar {
    pub format_version: u32,
    pub index_name: String,
    pub table_name: String,
    pub column_name: String,
    pub dimension: usize,
    /// "l2" | "cosine" | "ip"
    pub metric: String,
    pub m: usize,
    pub ef_construction: usize,
    /// Graph dump basename inside [`HNSW_SNAPSHOT_DIR`].
    pub basename: String,
    /// hnsw-internal id -> row id (physical, tombstones included).
    pub id_mapping: Vec<u64>,
    /// Live `(row_id, hnsw_id)` pairs (tombstones excluded).
    pub reverse_mapping: Vec<(u64, u64)>,
    /// Spec P2.2 (plan §D5): SHA-256 of `{basename}.hnsw.graph` and
    /// `{basename}.hnsw.data` as dumped. Hydration refuses a dump whose files
    /// are missing or differ and rebuilds the index from rows instead: the
    /// dump files live outside RocksDB, so nothing else ties them to this
    /// sidecar. (A sidecar written before this field fails to decode and is
    /// rebuilt from rows too.)
    pub graph_sha256: [u8; 32],
    pub data_sha256: [u8; 32],
}

/// What `persist_index_snapshots` wrote (diagnostics / tests).
#[derive(Debug, Clone, Default)]
pub struct IndexSnapshotPersistReport {
    /// False when persistence was skipped entirely (in-memory engine).
    pub persisted: bool,
    pub art_tables: u64,
    pub art_entries: u64,
    pub vector_graphs: u64,
    /// Vector indexes that could not be dumped (left unmarked → rebuilt on open).
    pub vector_dump_failures: u64,
    /// Sprinter 746342a0bfbb: indexes unchanged since the dump their sidecar
    /// describes — that dump was kept and only its marker re-armed.
    pub vector_unchanged: u64,
    /// Standard indexes deliberately not dumped: an empty graph (hnsw_rs cannot
    /// dump one; it rebuilds from no rows), or every index of an encrypted
    /// store (see the module docs).
    pub vector_skipped: u64,
    pub elapsed_ms: f64,
}

/// How the last open populated the in-memory indexes (diagnostics / tests).
#[derive(Debug, Clone, Default)]
pub struct IndexOpenReport {
    pub tables_total: u64,
    /// Tables whose ART indexes were loaded from a snapshot (no row scan).
    pub tables_from_snapshot: u64,
    /// Tables rebuilt by scanning rows (no/invalid/mismatched snapshot).
    pub tables_scanned: u64,
    /// Rows replayed through `on_insert` on the scan path.
    pub rows_scanned: u64,
    /// `(key, row_id)` entries bulk-loaded from snapshots.
    pub entries_loaded: u64,
    /// HNSW indexes reloaded from a graph dump (no rebuild).
    pub vector_reloaded: u64,
    /// HNSW indexes rebuilt from a table scan.
    pub vector_rebuilt: u64,
    /// Persistent (RocksDB-backed) vector indexes reopened in place.
    pub vector_reopened_persistent: u64,
    /// Vector indexes that failed to rebuild/reload and are now degraded.
    pub vector_degraded: u64,
    /// Sprinter 746342a0bfbb: graph dump files and staging directories in
    /// `hnsw_snapshots/` that no valid sidecar referenced, deleted at open.
    pub vector_dump_files_swept: u64,
    /// N-L02: WAL-tail row updates replayed incrementally atop snapshots.
    pub wal_tail_rows_replayed: u64,
    /// N-L02: tables forced to full scan due to a WAL gap or corrupt CRC.
    pub wal_gap_fallbacks: u64,
    pub elapsed_ms: f64,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn names(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    /// The sweep removes unreferenced dump files and staging directories and
    /// nothing else.
    #[test]
    fn the_sweep_removes_only_unreferenced_dumps_and_staging_directories() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "kept.hnsw.graph",
            "kept.hnsw.data",
            "stale.hnsw.graph",
            "stale.hnsw.data",
            "idx_d_docs_emb-4242.hnsw.data",
            "notes.txt",
        ] {
            std::fs::write(dir.path().join(name), b"x").unwrap();
        }
        let staging = dir
            .path()
            .join(format!("{}kept-1-2-0", crate::vector::hnsw_index::DUMP_STAGING_PREFIX));
        std::fs::create_dir(&staging).unwrap();
        std::fs::write(staging.join("kept.hnsw.graph"), b"partial").unwrap();
        // A directory that merely looks like a dump file is not a dump.
        std::fs::create_dir(dir.path().join("odd.hnsw.graph")).unwrap();

        let keep: std::collections::HashSet<&str> = ["kept"].into_iter().collect();
        assert_eq!(sweep_graph_dumps(dir.path(), &keep), 4);
        assert_eq!(
            names(dir.path()),
            vec!["kept.hnsw.data", "kept.hnsw.graph", "notes.txt", "odd.hnsw.graph"]
        );
        assert_eq!(sweep_graph_dumps(&dir.path().join("absent"), &keep), 0);
    }

    #[test]
    fn dump_basenames_are_unique_per_index_and_checkpoint_and_removable() {
        let a = graph_dump_basename(0xABCD, 1);
        assert_eq!(a, "000000000000abcd-0000000000000001");
        assert_ne!(a, graph_dump_basename(0xABCD, 2));
        assert_ne!(a, graph_dump_basename(0xABCE, 1));

        let dir = tempfile::tempdir().unwrap();
        assert!(!graph_dump_files_present(dir.path(), &a));
        std::fs::write(dir.path().join(format!("{a}{HNSW_GRAPH_SUFFIX}")), b"g").unwrap();
        assert!(!graph_dump_files_present(dir.path(), &a), "one file is not a dump");
        std::fs::write(dir.path().join(format!("{a}{HNSW_DATA_SUFFIX}")), b"d").unwrap();
        assert!(graph_dump_files_present(dir.path(), &a));
        remove_graph_dump(dir.path(), &a).unwrap();
        assert!(names(dir.path()).is_empty());
        remove_graph_dump(dir.path(), &a).expect("removing an absent dump is fine");
    }

    #[test]
    fn crc32c_matches_rfc3720_test_vector() {
        assert_eq!(crc32c(b""), 0x0000_0000);
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn snapshot_marker_v2_roundtrip_and_corruption_detection() {
        let blob = b"snapshot-payload-bytes";
        let marker = SnapshotMarkerV2::new(42, 1024, crc32c(blob));
        assert!(marker.matches_art());
        assert!(marker.matches_vector());
        assert!(marker.validate_blob(blob));
        assert!(!marker.validate_blob(b"snapshot-payload-corrupt"));

        let encoded = marker.encode();
        assert_eq!(encoded.len(), SNAPSHOT_MARKER_V2_LEN);
        let decoded = SnapshotMarkerV2::decode(&encoded).expect("valid v2 marker");
        assert_eq!(decoded, marker);

        let mut bad_header = encoded;
        bad_header[14] ^= 0xFF;
        assert!(SnapshotMarkerV2::decode(&bad_header).is_none());

        let mut bad_magic = encoded;
        bad_magic[0] = b'X';
        assert!(SnapshotMarkerV2::decode(&bad_magic).is_none());
    }
}
