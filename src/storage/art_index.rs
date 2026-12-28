//! ART (Adaptive Radix Tree) Index Implementation
//!
//! A high-performance in-memory index structure with O(k) lookup time
//! where k is the key length. ART indexes are automatically created for:
//! - Primary Keys (PKs)
//! - Foreign Keys (FKs)
//! - Unique Columns
//!
//! Features:
//! - Adaptive node sizes (4, 16, 48, 256 children)
//! - Path compression for common prefixes
//! - O(k) lookup, insert, delete where k = key length
//! - Memory-efficient for sparse keyspaces
//! - Range and prefix scan support

use super::art_node::*;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Type of ART index
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ArtIndexType {
    /// Primary key index (auto-created, enforces uniqueness, NOT NULL)
    PrimaryKey,
    /// Foreign key index (auto-created, for FK lookups)
    ForeignKey,
    /// Unique constraint index (auto-created, enforces uniqueness, allows NULL)
    Unique,
    /// Manually created index via CREATE INDEX
    Manual,
}

impl fmt::Display for ArtIndexType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ArtIndexType::PrimaryKey => write!(f, "PRIMARY KEY"),
            ArtIndexType::ForeignKey => write!(f, "FOREIGN KEY"),
            ArtIndexType::Unique => write!(f, "UNIQUE"),
            ArtIndexType::Manual => write!(f, "MANUAL"),
        }
    }
}

/// Error types for ART index operations
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArtIndexError {
    /// Duplicate key in unique index
    DuplicateKey(String),
    /// Key not found
    KeyNotFound,
    /// Referenced key not found (FK violation)
    ForeignKeyViolation(String),
    /// Null value in primary key
    NullPrimaryKey,
    /// Index already exists
    IndexAlreadyExists(String),
    /// Index not found
    IndexNotFound(String),
    /// Internal error
    Internal(String),
}

impl fmt::Display for ArtIndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ArtIndexError::DuplicateKey(key) => write!(f, "Duplicate key: {}", key),
            ArtIndexError::KeyNotFound => write!(f, "Key not found"),
            ArtIndexError::ForeignKeyViolation(msg) => write!(f, "Foreign key violation: {}", msg),
            ArtIndexError::NullPrimaryKey => write!(f, "NULL value not allowed in primary key"),
            ArtIndexError::IndexAlreadyExists(name) => write!(f, "Index '{}' already exists", name),
            ArtIndexError::IndexNotFound(name) => write!(f, "Index '{}' not found", name),
            ArtIndexError::Internal(msg) => write!(f, "Internal error: {}", msg),
        }
    }
}

impl std::error::Error for ArtIndexError {}

/// Result type for ART operations
pub type ArtResult<T> = Result<T, ArtIndexError>;

/// Statistics for an ART index
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ArtIndexStats {
    /// Total number of keys in the index
    pub key_count: u64,
    /// Number of Node4 nodes
    pub node4_count: u64,
    /// Number of Node16 nodes
    pub node16_count: u64,
    /// Number of Node48 nodes
    pub node48_count: u64,
    /// Number of Node256 nodes
    pub node256_count: u64,
    /// Number of leaf nodes
    pub leaf_count: u64,
    /// Estimated memory usage in bytes
    pub memory_bytes: u64,
    /// Number of lookups performed
    pub lookup_count: u64,
    /// Number of inserts performed
    pub insert_count: u64,
    /// Number of deletes performed
    pub delete_count: u64,
}

enum ArtScanFrame<'a> {
    Node(&'a ArtNode, Vec<u8>),
    InnerValues(Vec<u8>, &'a [RowId]),
}

#[derive(Debug, Clone)]
struct DenseIntStats {
    key_width: usize,
    len: usize,
    min: i64,
    max: i64,
    dense: bool,
    valid: bool,
}

impl DenseIntStats {
    fn new(key_width: usize, value: i64) -> Self {
        Self {
            key_width,
            len: 1,
            min: value,
            max: value,
            dense: true,
            valid: true,
        }
    }

    fn insert(&mut self, key_width: usize, value: i64) {
        if !self.valid || self.key_width != key_width {
            self.valid = false;
            return;
        }
        self.len += 1;
        self.min = self.min.min(value);
        self.max = self.max.max(value);
        self.dense = self.is_contiguous();
    }

    fn delete(&mut self, value: i64) {
        if !self.valid || self.len == 0 {
            self.valid = false;
            return;
        }
        if self.len == 1 {
            self.len = 0;
            self.dense = true;
            self.min = 0;
            self.max = 0;
            return;
        }

        self.len -= 1;
        if self.dense {
            if value == self.min {
                self.min = self.min.saturating_add(1);
            } else if value == self.max {
                self.max = self.max.saturating_sub(1);
            } else {
                self.dense = false;
            }
        } else {
            // Without storing every key, deleting from a sparse set can make
            // min/max stale. Keep the stat present but force the exact fallback.
            self.valid = false;
        }
    }

    fn is_contiguous(&self) -> bool {
        if !self.valid {
            return false;
        }
        let span = i128::from(self.max) - i128::from(self.min) + 1;
        span >= 0 && span == self.len as i128
    }

    fn count_range(&self, key_width: usize, lower: Option<(i64, bool)>, upper: Option<(i64, bool)>) -> Option<usize> {
        if !self.valid || !self.dense || self.len == 0 || self.key_width != key_width {
            return None;
        }

        let mut lo = i128::from(self.min);
        let mut hi = i128::from(self.max);
        if let Some((bound, inclusive)) = lower {
            let bound = i128::from(bound) + if inclusive { 0 } else { 1 };
            lo = lo.max(bound);
        }
        if let Some((bound, inclusive)) = upper {
            let bound = i128::from(bound) - if inclusive { 0 } else { 1 };
            hi = hi.min(bound);
        }

        if lo > hi {
            return Some(0);
        }
        usize::try_from(hi - lo + 1).ok()
    }
}

impl ArtIndexStats {
    /// Total number of internal nodes
    pub fn total_nodes(&self) -> u64 {
        self.node4_count + self.node16_count + self.node48_count + self.node256_count
    }
}

/// Dense O(1) row-ID lookup table for contiguous/near-contiguous single-column
/// integer primary keys, validated against the ART's monotonic `mutation_epoch`.
#[derive(Debug)]
pub struct DenseIntRowMap {
    pub built_epoch: u64,
    pub key_width: usize,
    pub min_key: i64,
    pub max_key: i64,
    pub affine_base_row_id: Option<RowId>,
    pub row_ids: Box<[RowId]>,
}

impl DenseIntRowMap {
    #[inline]
    pub fn get(&self, key: i64) -> Option<RowId> {
        if key < self.min_key || key > self.max_key {
            return None;
        }
        let off = i128::from(key) - i128::from(self.min_key);
        let idx_u64 = u64::try_from(off).ok()?;
        if let Some(base) = self.affine_base_row_id {
            return base.checked_add(idx_u64).filter(|&r| r != 0);
        }
        let idx = usize::try_from(idx_u64).ok()?;
        self.row_ids.get(idx).copied().filter(|&r| r != 0)
    }
}

/// Test surface: what the calling thread spent on walking trees to build dense maps.
#[cfg(test)]
pub(crate) mod dense_map_work {
    use std::cell::Cell;

    thread_local! {
        static WALKS: Cell<u64> = const { Cell::new(0) };
        static ENTRIES: Cell<u64> = const { Cell::new(0) };
    }

    pub(super) fn note_walk() {
        WALKS.set(WALKS.get() + 1);
    }

    pub(super) fn note_entry() {
        ENTRIES.set(ENTRIES.get() + 1);
    }

    /// `(walks, entries visited)` since the last call.
    pub(crate) fn take() -> (u64, u64) {
        (WALKS.take(), ENTRIES.take())
    }
}

/// Lookups that come before a dense map on any table, however small.
const DENSE_MAP_WARMUP_LOOKUPS: u64 = 16;

/// Tree entries that a rebuild of the dense map may visit for each lookup made since the
/// last write. A walk takes 15 to 35 ns per entry, so at worst, with a write after every
/// rebuild, it adds one or two microseconds to each lookup.
const DENSE_MAP_ENTRIES_PER_LOOKUP: u64 = 64;

/// Who asks for the dense map. It takes a walk of the whole tree and lasts until the next
/// write, so a rebuild waits until the reads since that write have cost about as much.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DenseMapDemand {
    /// A point lookup.
    Lookup,
    /// A range, Top-K or OFFSET query. The entries it steps over in the tree when there is
    /// no map count towards one ([`AdaptiveRadixTree::credit_dense_map`]).
    Range,
    /// ANALYZE, which reads the table anyway.
    Now,
}

#[derive(Debug, Default)]
enum DenseMapCacheState {
    #[default]
    Empty,
    /// One reader builds the map of `epoch`; the others use the tree meanwhile.
    Building {
        epoch: u64,
    },
    Ready {
        epoch: u64,
        map: Arc<DenseIntRowMap>,
    },
    /// These keys have no dense map. `walked`: it took a walk to find out, so the verdict
    /// stands until a good part of the keys has changed, not only until the next write.
    Ineligible {
        epoch: u64,
        walked: bool,
    },
}

/// The outer bounds of a single-column integer key set that a dense map can cover.
#[derive(Debug, Clone, Copy)]
struct DenseKeySpan {
    key_width: usize,
    min_key: i64,
    max_key: i64,
    min_key_row_id: RowId,
    len: usize,
}

/// Adaptive Radix Tree Index
#[derive(Debug)]
pub struct AdaptiveRadixTree {
    /// Root node of the tree
    root: Option<ArtNode>,
    /// Index name
    name: String,
    /// Table this index belongs to
    table: String,
    /// Columns covered by this index
    columns: Vec<String>,
    /// Type of index
    index_type: ArtIndexType,
    /// Number of keys in the tree
    size: u64,
    /// Statistics
    stats: ArtIndexStats,
    /// Exact O(1) range-count metadata for dense single-column integer PKs.
    dense_int_stats: Option<DenseIntStats>,
    /// Monotonic epoch bumped whenever any mutation runs on this tree.
    mutation_epoch: Arc<AtomicU64>,
    /// Lazily materialized dense array for hot single-column integer PK lookups.
    dense_row_map: Arc<parking_lot::RwLock<DenseMapCacheState>>,
    /// Tree entries that reads without a dense map have paid for since the last write.
    dense_map_credit: AtomicU64,
    /// Number of keys at the last walk for a dense map; 0 before the first.
    dense_map_walked_len: AtomicU64,
}

impl Clone for AdaptiveRadixTree {
    fn clone(&self) -> Self {
        Self {
            root: self.root.clone(),
            name: self.name.clone(),
            table: self.table.clone(),
            columns: self.columns.clone(),
            index_type: self.index_type,
            size: self.size,
            stats: self.stats.clone(),
            dense_int_stats: self.dense_int_stats.clone(),
            mutation_epoch: Arc::new(AtomicU64::new(1)),
            dense_row_map: Arc::new(parking_lot::RwLock::new(DenseMapCacheState::Empty)),
            dense_map_credit: AtomicU64::new(0),
            dense_map_walked_len: AtomicU64::new(0),
        }
    }
}

/// Result of resolving a contiguous single-column integer PK range `[lower, upper]` to row IDs.
pub enum PkIntRangeRowIds {
    Empty,
    Contiguous {
        start_row_id: RowId,
        end_row_id: RowId,
    },
    DenseMapSlice {
        map: Arc<DenseIntRowMap>,
        start_idx: usize,
        end_idx: usize,
        has_holes: bool,
    },
    RowIds(Vec<RowId>),
}

/// Zero-copy PK-range descriptor for integer Range-TopK (`M5`) scans when the target
/// index is a dense single-column integer PK backed by `DenseIntRowMap`.
pub enum DensePkIntRangeForTopK {
    Empty,
    Affine {
        start_key: i64,
        start_row_id: RowId,
        count: usize,
        built_epoch: u64,
        epoch_arc: Arc<AtomicU64>,
    },
    Mapped {
        map: Arc<DenseIntRowMap>,
        start_key: i64,
        start_idx: usize,
        end_idx: usize,
        epoch_arc: Arc<AtomicU64>,
    },
}

#[allow(clippy::indexing_slicing)] // SAFETY: key[depth] access bounded by depth < key.len() checks; node child access bounded by node type invariants
impl AdaptiveRadixTree {
    /// Create a new ART index
    pub fn new(name: &str, table: &str, columns: Vec<String>, index_type: ArtIndexType) -> Self {
        Self {
            root: None,
            name: name.to_string(),
            table: table.to_string(),
            columns,
            index_type,
            size: 0,
            stats: ArtIndexStats::default(),
            dense_int_stats: None,
            mutation_epoch: Arc::new(AtomicU64::new(1)),
            dense_row_map: Arc::new(parking_lot::RwLock::new(DenseMapCacheState::Empty)),
            dense_map_credit: AtomicU64::new(0),
            dense_map_walked_len: AtomicU64::new(0),
        }
    }

    /// Get the index name
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Get the table name
    pub fn table(&self) -> &str {
        &self.table
    }

    /// Get the columns
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// Get the index type
    pub fn index_type(&self) -> ArtIndexType {
        self.index_type
    }

    /// Rename this index (for table rename operations)
    pub fn rename(&mut self, new_table: String, new_name: String) {
        self.bump_mutation_epoch();
        self.table = new_table;
        self.name = new_name;
    }

    /// Repoint this index's column list after `ALTER TABLE … RENAME COLUMN`
    /// (sprinter 0f258ed23d13). Returns `true` when something changed.
    ///
    /// The TREE CONTENTS are deliberately untouched, and that is sound: an ART
    /// key is the encoded concatenation of VALUES
    /// ([`ArtIndexManager::encode_key`]), never of column names, so a rename is
    /// pure metadata. What it is NOT is optional — every probe resolves
    /// `entry.columns` against the CURRENT schema by exact name
    /// (`Schema::get_column_index`), so an index still naming the old column
    /// resolves to `None` and `check_unique_constraints_tuple` SKIPS it: the
    /// UNIQUE stops being enforced the instant the column is renamed, in the
    /// very same process.
    pub fn rename_column(&mut self, old: &str, new: &str) -> bool {
        let mut changed = false;
        for col in self.columns.iter_mut() {
            if col.eq_ignore_ascii_case(old) {
                *col = new.to_string();
                changed = true;
            }
        }
        if changed {
            self.bump_mutation_epoch();
        }
        changed
    }

    #[inline]
    fn decode_signed_be_int(key: &[u8]) -> Option<i64> {
        match key.len() {
            2 => {
                let u = u16::from_be_bytes([*key.first()?, *key.get(1)?]);
                Some(i64::from((u ^ 0x8000) as i16))
            }
            4 => {
                let u = u32::from_be_bytes([*key.first()?, *key.get(1)?, *key.get(2)?, *key.get(3)?]);
                Some(i64::from((u ^ 0x8000_0000) as i32))
            }
            8 => {
                let u = u64::from_be_bytes([
                    *key.first()?,
                    *key.get(1)?,
                    *key.get(2)?,
                    *key.get(3)?,
                    *key.get(4)?,
                    *key.get(5)?,
                    *key.get(6)?,
                    *key.get(7)?,
                ]);
                Some((u ^ 0x8000_0000_0000_0000) as i64)
            }
            _ => None,
        }
    }

    /// Stack-allocated zero-heap-allocation traversal of single-column integer PK entries
    /// (key width in `{2, 4, 8}`, single `RowId != 0` per key).
    fn visit_single_int_pk_entries<F>(&self, key_width: &mut usize, mut visit: F) -> bool
    where
        F: FnMut(i64, RowId) -> bool,
    {
        #[cfg(test)]
        dense_map_work::note_walk();
        let Some(root) = &self.root else {
            return self.size == 0;
        };
        let mut stack: Vec<(&ArtNode, [u8; 8], u8)> = Vec::with_capacity(64);
        stack.push((root, [0u8; 8], 0));
        while let Some((node, mut pfx, plen)) = stack.pop() {
            match node {
                ArtNode::Leaf(leaf) => {
                    if !leaf.extra.is_empty() || leaf.primary == 0 {
                        return false;
                    }
                    let kw = leaf.key.len();
                    if *key_width == 0 {
                        if !matches!(kw, 2 | 4 | 8) {
                            return false;
                        }
                        *key_width = kw;
                    } else if kw != *key_width {
                        return false;
                    }
                    let Some(iv) = Self::decode_signed_be_int(&leaf.key) else {
                        return false;
                    };
                    #[cfg(test)]
                    dense_map_work::note_entry();
                    if !visit(iv, leaf.primary) {
                        return false;
                    }
                }
                other => {
                    let hdr = other.header();
                    let node_pfx_len = hdr.prefix_len as usize;
                    let start = plen as usize;
                    let Some(end) = start.checked_add(node_pfx_len) else {
                        return false;
                    };
                    if end > 8 {
                        return false;
                    }
                    let inline = hdr.get_prefix();
                    if inline.len() < node_pfx_len {
                        return false;
                    }
                    if let Some(dst) = pfx.get_mut(start..end) {
                        dst.copy_from_slice(&inline[..node_pfx_len]);
                    } else {
                        return false;
                    }
                    if !hdr.values.is_empty() {
                        if hdr.values.len() != 1 {
                            return false;
                        }
                        let Some(&rid) = hdr.values.first() else {
                            return false;
                        };
                        if rid == 0 {
                            return false;
                        }
                        if *key_width == 0 {
                            if !matches!(end, 2 | 4 | 8) {
                                return false;
                            }
                            *key_width = end;
                        } else if end != *key_width {
                            return false;
                        }
                        let Some(key_slice) = pfx.get(..end) else {
                            return false;
                        };
                        let Some(iv) = Self::decode_signed_be_int(key_slice) else {
                            return false;
                        };
                        #[cfg(test)]
                        dense_map_work::note_entry();
                        if !visit(iv, rid) {
                            return false;
                        }
                    }
                    if other.num_children() > 0 {
                        if end >= 8 {
                            return false;
                        }
                        let next_len = (end + 1) as u8;
                        other.visit_children(|edge, child| {
                            let mut child_pfx = pfx;
                            if let Some(slot) = child_pfx.get_mut(end) {
                                *slot = edge;
                            }
                            stack.push((child, child_pfx, next_len));
                        });
                    }
                }
            }
        }
        true
    }

    /// Whether this index can have a dense map at all, before looking at its keys.
    #[inline]
    fn may_have_dense_int_map(&self) -> bool {
        self.index_type == ArtIndexType::PrimaryKey && self.columns.len() == 1 && (8..=2_000_000).contains(&self.size)
    }

    /// The span of the keys, read off the two ends of the tree, or `None` when they are
    /// not integers or lie too far apart for a dense map.
    fn dense_key_span(&self) -> Option<DenseKeySpan> {
        let (min_bytes, min_key_row_id) = self.range_scan(None, None, Some(1)).into_iter().next()?;
        let (max_bytes, _) = self.range_scan_rev(None, None, Some(1)).into_iter().next()?;
        if min_bytes.len() != max_bytes.len() {
            return None;
        }
        let min_key = Self::decode_signed_be_int(&min_bytes)?;
        let max_key = Self::decode_signed_be_int(&max_bytes)?;
        let len = u64::try_from(i128::from(max_key) - i128::from(min_key) + 1).ok()?;
        let budget = self.size.saturating_mul(8).max(4_096);
        if len < self.size || len > 4_194_304 || len > budget {
            return None;
        }
        Some(DenseKeySpan {
            key_width: min_bytes.len(),
            min_key,
            max_key,
            min_key_row_id,
            len: usize::try_from(len).ok()?,
        })
    }

    fn build_dense_int_map(&self, cur_ep: u64, span: DenseKeySpan) -> Option<Arc<DenseIntRowMap>> {
        let DenseKeySpan {
            key_width,
            min_key,
            max_key,
            min_key_row_id,
            len,
        } = span;
        let last_offset = u64::try_from(len).ok()?.checked_sub(1)?;
        // Keys without a gap whose row ids follow them need no array. The walk that checks
        // this ends at the first row id that does not follow.
        if u64::try_from(len).ok()? == self.size
            && min_key_row_id != 0
            && min_key_row_id.checked_add(last_offset).is_some()
        {
            let delta = i128::from(min_key_row_id) - i128::from(min_key);
            let mut width = 0usize;
            let mut count = 0u64;
            let affine = self.visit_single_int_pk_entries(&mut width, |iv, row_id| {
                count += 1;
                i128::from(row_id) - i128::from(iv) == delta
            });
            if affine && count == self.size && width == key_width {
                return (self.mutation_epoch.load(Ordering::Acquire) == cur_ep).then(|| {
                    Arc::new(DenseIntRowMap {
                        built_epoch: cur_ep,
                        key_width,
                        min_key,
                        max_key,
                        affine_base_row_id: Some(min_key_row_id),
                        row_ids: Box::new([]),
                    })
                });
            }
        }
        let mut row_ids = vec![0u64; len].into_boxed_slice();
        let mut width = 0usize;
        let mut count = 0u64;
        if !self.visit_single_int_pk_entries(&mut width, |iv, row_id| {
            let Some(idx) = usize::try_from(i128::from(iv) - i128::from(min_key)).ok() else {
                return false;
            };
            let Some(slot) = row_ids.get_mut(idx) else {
                return false;
            };
            if *slot != 0 {
                return false;
            }
            *slot = row_id;
            count += 1;
            true
        }) {
            return None;
        }
        if width != key_width || count != self.size || self.mutation_epoch.load(Ordering::Acquire) != cur_ep {
            return None;
        }
        Some(Arc::new(DenseIntRowMap {
            built_epoch: cur_ep,
            key_width,
            min_key,
            max_key,
            affine_base_row_id: None,
            row_ids,
        }))
    }

    /// The dense map for a point lookup, once enough lookups have been made to pay for it.
    pub fn lookup_or_build_dense_int_map(&self) -> Option<(Arc<AtomicU64>, Arc<DenseIntRowMap>)> {
        self.dense_int_map_for(DenseMapDemand::Lookup)
    }

    /// Build or fetch the dense map whatever it costs (`ANALYZE`).
    pub fn lookup_or_build_dense_int_map_eager(&self) -> Option<(Arc<AtomicU64>, Arc<DenseIntRowMap>)> {
        self.dense_int_map_for(DenseMapDemand::Now)
    }

    /// What `state` says about `cur_ep`: a map, `Some(None)` for no map, or `None` when
    /// nobody has looked yet.
    #[allow(clippy::option_option)]
    fn settled_dense_int_map(&self, state: &DenseMapCacheState, cur_ep: u64) -> Option<Option<Arc<DenseIntRowMap>>> {
        match state {
            DenseMapCacheState::Ready { epoch, map } if *epoch == cur_ep => Some(Some(Arc::clone(map))),
            DenseMapCacheState::Building { epoch } if *epoch == cur_ep => Some(None),
            DenseMapCacheState::Ineligible { epoch, walked } => {
                let changed = cur_ep.saturating_sub(*epoch);
                (changed == 0 || (*walked && changed < self.size / 2)).then_some(None)
            }
            _ => None,
        }
    }

    /// Whether the reads made since the last write pay for a walk of the tree.
    fn dense_map_is_due(&self, demand: DenseMapDemand) -> bool {
        // A new table, or one that has doubled: its own inserts pay for the walk, and a
        // table that is loaded and then only read has its map from the start.
        let grown = || self.size / 2 >= self.dense_map_walked_len.load(Ordering::Relaxed);
        match demand {
            DenseMapDemand::Lookup => {
                let credit = self
                    .dense_map_credit
                    .fetch_add(DENSE_MAP_ENTRIES_PER_LOOKUP, Ordering::Relaxed)
                    .saturating_add(DENSE_MAP_ENTRIES_PER_LOOKUP);
                credit >= DENSE_MAP_WARMUP_LOOKUPS * DENSE_MAP_ENTRIES_PER_LOOKUP && (credit >= self.size || grown())
            }
            DenseMapDemand::Range => self.dense_map_credit.load(Ordering::Relaxed) >= self.size || grown(),
            DenseMapDemand::Now => true,
        }
    }

    /// Count `entries` read from the tree in key order for want of a dense map.
    #[inline]
    fn credit_dense_map(&self, entries: usize) {
        if self.may_have_dense_int_map() {
            self.dense_map_credit.fetch_add(
                (entries as u64).saturating_add(DENSE_MAP_ENTRIES_PER_LOOKUP),
                Ordering::Relaxed,
            );
        }
    }

    /// The dense map if it is there and current, without asking for one.
    fn ready_dense_int_map(&self) -> Option<(Arc<AtomicU64>, Arc<DenseIntRowMap>)> {
        if !self.may_have_dense_int_map() {
            return None;
        }
        let cur_ep = self.mutation_epoch.load(Ordering::Acquire);
        match &*self.dense_row_map.read() {
            DenseMapCacheState::Ready { epoch, map } if *epoch == cur_ep => {
                Some((Arc::clone(&self.mutation_epoch), Arc::clone(map)))
            }
            _ => None,
        }
    }

    /// Free the map of an earlier epoch. No reader can use it any more, and on a table that
    /// keeps being written the map that would replace it may never be built.
    fn release_outdated_dense_map(&self, cur_ep: u64) {
        let outdated = match self.dense_row_map.try_write() {
            Some(mut state) if matches!(&*state, DenseMapCacheState::Ready { epoch, .. } if *epoch != cur_ep) => {
                std::mem::take(&mut *state)
            }
            _ => return,
        };
        // Up to 32 MB, freed after the lock.
        drop(outdated);
    }

    /// Whether the keys can have a dense map, be it there or not.
    pub(crate) fn suits_dense_int_map(&self) -> bool {
        self.may_have_dense_int_map() && self.dense_key_span().is_some()
    }

    fn dense_int_map_for(&self, demand: DenseMapDemand) -> Option<(Arc<AtomicU64>, Arc<DenseIntRowMap>)> {
        if !self.may_have_dense_int_map() {
            return None;
        }
        let cur_ep = self.mutation_epoch.load(Ordering::Acquire);
        let (settled, outdated) = {
            let state = self.dense_row_map.read();
            let outdated = matches!(&*state, DenseMapCacheState::Ready { epoch, .. } if *epoch != cur_ep);
            (self.settled_dense_int_map(&state, cur_ep), outdated)
        };
        if let Some(verdict) = settled {
            return verdict.map(|map| (Arc::clone(&self.mutation_epoch), map));
        }
        if !self.dense_map_is_due(demand) {
            if outdated {
                self.release_outdated_dense_map(cur_ep);
            }
            return None;
        }
        {
            let mut state = self.dense_row_map.write();
            if let Some(verdict) = self.settled_dense_int_map(&state, cur_ep) {
                return verdict.map(|map| (Arc::clone(&self.mutation_epoch), map));
            }
            *state = DenseMapCacheState::Building { epoch: cur_ep };
        }
        let span = self.dense_key_span();
        let map = span.and_then(|span| {
            self.dense_map_walked_len.store(self.size, Ordering::Relaxed);
            self.build_dense_int_map(cur_ep, span)
        });
        *self.dense_row_map.write() = match &map {
            Some(map) => DenseMapCacheState::Ready {
                epoch: cur_ep,
                map: Arc::clone(map),
            },
            None => DenseMapCacheState::Ineligible {
                epoch: cur_ep,
                walked: span.is_some(),
            },
        };
        map.map(|map| (Arc::clone(&self.mutation_epoch), map))
    }

    /// Get the number of keys
    pub fn len(&self) -> u64 {
        self.size
    }

    /// Check if the index is empty
    pub fn is_empty(&self) -> bool {
        self.size == 0
    }

    /// Get statistics
    pub fn stats(&self) -> &ArtIndexStats {
        &self.stats
    }

    /// Record a single-column integer primary-key insert for O(1) dense range counts.
    pub fn record_dense_int_insert(&mut self, key_width: usize, value: i64) {
        self.dense_int_stats
            .as_mut()
            .map(|stats| stats.insert(key_width, value))
            .unwrap_or_else(|| self.dense_int_stats = Some(DenseIntStats::new(key_width, value)));
    }

    /// Record a single-column integer primary-key delete.
    pub fn record_dense_int_delete(&mut self, value: i64) {
        if let Some(stats) = self.dense_int_stats.as_mut() {
            stats.delete(value);
            if stats.len == 0 {
                self.dense_int_stats = None;
            }
        }
    }

    /// Count a range from dense integer PK metadata, if the table remains contiguous.
    pub fn dense_int_count(
        &self,
        key_width: usize,
        lower: Option<(i64, bool)>,
        upper: Option<(i64, bool)>,
    ) -> Option<usize> {
        self.dense_int_stats
            .as_ref()
            .and_then(|stats| stats.count_range(key_width, lower, upper))
    }

    /// Key width when dense integer PK metadata is valid, contiguous, and matches `self.size`.
    pub fn dense_int_width(&self) -> Option<usize> {
        self.dense_int_stats
            .as_ref()
            .filter(|stats| stats.valid && stats.dense && stats.len > 0 && stats.len as u64 == self.size)
            .map(|stats| stats.key_width)
    }

    /// Insert a key-value pair
    ///
    /// For PK and UNIQUE indexes, fails if key already exists.
    /// For FK and Manual indexes, allows duplicates (updates value).
    pub fn insert(&mut self, key: &[u8], value: RowId) -> ArtResult<()> {
        self.stats.insert_count += 1;

        if key.is_empty() {
            if self.index_type == ArtIndexType::PrimaryKey {
                return Err(ArtIndexError::NullPrimaryKey);
            }
            // Allow empty keys for other index types
        }

        // Check for duplicates in PK and UNIQUE indexes
        if matches!(self.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique) {
            if self.contains(key) {
                return Err(ArtIndexError::DuplicateKey(format!(
                    "Key already exists in {} index",
                    self.index_type
                )));
            }
        }

        self.bump_mutation_epoch();

        // Perform the insert
        if self.root.is_none() {
            // Empty tree - create leaf
            self.root = Some(ArtNode::Leaf(LeafNode::new(key.to_vec(), value)));
            self.size = 1;
            self.stats.key_count = 1;
            self.stats.leaf_count = 1;
            return Ok(());
        }

        self.insert_into_tree(key, value)?;
        self.size += 1;
        self.stats.key_count = self.size;
        Ok(())
    }

    /// Insert into a tree that has a root.
    ///
    /// Here and wherever else a key is followed, the way down is a loop: a key
    /// that continues another one is a level below it, so the keys decide how
    /// deep the tree is, and texts that continue each other make thousands of
    /// levels.
    fn insert_into_tree(&mut self, key: &[u8], value: RowId) -> ArtResult<()> {
        let mut root = self
            .root
            .take()
            .ok_or_else(|| ArtIndexError::Internal("Missing root node during insert".to_string()))?;
        let inserted = self.insert_below(&mut root, key, value);
        self.root = Some(root);
        inserted
    }

    /// Find the node below `root` that `key` belongs in, and insert it there.
    fn insert_below(&mut self, root: &mut ArtNode, key: &[u8], value: RowId) -> ArtResult<()> {
        let mut node = root;
        let mut depth = 0usize;
        while !node.is_leaf() {
            let prefix_len = node.header().prefix_len as usize;

            // Check prefix match. Long compressed prefixes store only the first
            // MAX_PREFIX_LEN bytes in the node header, so compare the hidden tail
            // against a descendant leaf before deciding that the full prefix
            // matched. Otherwise keys with a long shared prefix can be routed to
            // the wrong child and falsely collide in UNIQUE indexes.
            let mismatch_pos = Self::prefix_mismatch_pos(node, key, depth);

            // Prefix mismatch - need to split
            if mismatch_pos < prefix_len {
                return self.split_node(node, key, value, depth, mismatch_pos);
            }

            // Full prefix match - continue to child
            depth += prefix_len;
            let Some(&next_byte) = key.get(depth) else {
                // Key exhausted at inner node - store value here
                if self.index_type == ArtIndexType::PrimaryKey || self.index_type == ArtIndexType::Unique {
                    if !node.header().values.is_empty() {
                        return Err(ArtIndexError::DuplicateKey(format!(
                            "Key already exists in {} index '{}'",
                            if self.index_type == ArtIndexType::PrimaryKey {
                                "primary key"
                            } else {
                                "unique"
                            },
                            self.name
                        )));
                    }
                }
                node.header_mut().values.push(value);
                return Ok(());
            };

            if node.get_child(next_byte).is_none() {
                self.add_leaf(node, next_byte, LeafNode::new(key.to_vec(), value));
                return Ok(());
            }
            node = node
                .get_child_mut(next_byte)
                .ok_or_else(|| ArtIndexError::Internal("Inconsistent child".to_string()))?;
            depth += 1;
        }
        self.insert_at_leaf(node, key, value, depth)
    }

    /// Insert at a leaf that the way of `key` ends at, `depth` bytes into it.
    fn insert_at_leaf(&mut self, node: &mut ArtNode, key: &[u8], value: RowId, depth: usize) -> ArtResult<()> {
        let ArtNode::Leaf(leaf) = node else {
            return Err(ArtIndexError::Internal("Expected a leaf".to_string()));
        };
        // Same key - add value to multi-value leaf (for non-unique indexes)
        if leaf.matches(key) {
            leaf.push_value(value);
            return Ok(());
        }

        // Different key - create a new inner node
        // Take ownership of key and values (avoids clone since leaf is being replaced)
        let existing_key = std::mem::take(&mut leaf.key);
        let (primary, extra) = leaf.take_values();

        // Find the common prefix length
        let mut prefix_len = 0;
        while depth + prefix_len < key.len()
            && depth + prefix_len < existing_key.len()
            && key[depth + prefix_len] == existing_key[depth + prefix_len]
        {
            prefix_len += 1;
        }

        // Create new Node4 with common prefix
        let prefix = if prefix_len > 0 {
            &key[depth..depth + prefix_len]
        } else {
            &[]
        };
        let mut new_node = Node4::with_prefix(prefix);

        // Add both leaves as children (or store value at node if key exhausted)
        let new_depth = depth + prefix_len;
        if new_depth < existing_key.len() {
            let child_byte = existing_key[new_depth];
            let existing_leaf = ArtNode::Leaf(LeafNode::from_values(existing_key, primary, extra));
            new_node.add_child(child_byte, existing_leaf);
        } else {
            // Existing key ends at this node - store all values here. That
            // leaf is gone: its key is a prefix of the new one.
            new_node.header.values.push(primary);
            new_node.header.values.extend(extra);
            self.stats.leaf_count -= 1;
        }
        if new_depth < key.len() {
            let new_leaf = ArtNode::Leaf(LeafNode::new(key.to_vec(), value));
            new_node.add_child(key[new_depth], new_leaf);
            self.stats.leaf_count += 1;
        } else {
            // New key ends at this node - add value here, in no leaf
            new_node.header.values.push(value);
        }

        self.stats.node4_count += 1;
        *node = ArtNode::Node4(Box::new(new_node));
        Ok(())
    }

    /// Add a leaf to an inner node, growing the node if necessary
    fn add_leaf(&mut self, node: &mut ArtNode, byte: u8, leaf: LeafNode) {
        let new_leaf = ArtNode::Leaf(leaf);
        self.stats.leaf_count += 1;
        let grown = match node {
            ArtNode::Node4(n) if n.is_full() => {
                let mut grown = std::mem::take(&mut **n).grow();
                self.stats.node4_count -= 1;
                self.stats.node16_count += 1;
                grown.add_child(byte, new_leaf);
                ArtNode::Node16(Box::new(grown))
            }
            ArtNode::Node16(n) if n.is_full() => {
                let mut grown = std::mem::take(&mut **n).grow();
                self.stats.node16_count -= 1;
                self.stats.node48_count += 1;
                grown.add_child(byte, new_leaf);
                ArtNode::Node48(Box::new(grown))
            }
            ArtNode::Node48(n) if n.is_full() => {
                let mut grown = std::mem::take(&mut **n).grow();
                self.stats.node48_count -= 1;
                self.stats.node256_count += 1;
                grown.add_child(byte, new_leaf);
                ArtNode::Node256(Box::new(grown))
            }
            ArtNode::Node4(n) => {
                n.add_child(byte, new_leaf);
                return;
            }
            ArtNode::Node16(n) => {
                n.add_child(byte, new_leaf);
                return;
            }
            ArtNode::Node48(n) => {
                n.add_child(byte, new_leaf);
                return;
            }
            ArtNode::Node256(n) => {
                n.add_child(byte, new_leaf);
                return;
            }
            ArtNode::Leaf(_) => unreachable!("only inner nodes get a leaf"),
        };
        *node = grown;
    }

    /// Split a node when prefix doesn't match
    fn split_node(
        &mut self,
        node: &mut ArtNode,
        key: &[u8],
        value: RowId,
        depth: usize,
        mismatch_pos: usize,
    ) -> ArtResult<()> {
        let header = node.header();
        let old_prefix_len = header.prefix_len as usize;
        let old_stored_prefix = header.get_prefix().to_vec();
        let representative_key = Self::first_leaf_key(node).map(<[u8]>::to_vec);

        // Create new parent node with common prefix
        let common_prefix = key
            .get(depth..depth + mismatch_pos)
            .ok_or_else(|| ArtIndexError::Internal("Invalid ART split prefix range".to_string()))?;
        let mut new_parent = Node4::with_prefix(common_prefix);

        // Update the old node's prefix
        let remaining_prefix = Self::prefix_bytes_for_split(
            depth,
            mismatch_pos + 1,
            old_prefix_len,
            &old_stored_prefix,
            representative_key.as_deref(),
        )?;
        let old_key =
            Self::prefix_byte_for_split(depth, mismatch_pos, &old_stored_prefix, representative_key.as_deref())?;
        node.header_mut().set_prefix(&remaining_prefix);

        // Add old node as child
        new_parent.add_child(old_key, std::mem::replace(node, Self::no_node()));

        // Add new key - check if key is exhausted (one key is prefix of another)
        let new_key_pos = depth + mismatch_pos;
        if new_key_pos < key.len() {
            // Key has more bytes - add as leaf child
            let new_key = key[new_key_pos];
            let new_leaf = ArtNode::Leaf(LeafNode::new(key.to_vec(), value));
            new_parent.add_child(new_key, new_leaf);
            self.stats.leaf_count += 1;
        } else {
            // Key exhausted at this node - store value in header
            new_parent.header.values.push(value);
        }

        self.stats.node4_count += 1;

        *node = ArtNode::Node4(Box::new(new_parent));
        Ok(())
    }

    /// Stands in for a node while it is moved.
    fn no_node() -> ArtNode {
        ArtNode::Leaf(LeafNode::new(Vec::new(), 0))
    }

    fn first_leaf_key(mut node: &ArtNode) -> Option<&[u8]> {
        loop {
            match node {
                ArtNode::Leaf(leaf) => return Some(&leaf.key),
                inner => node = inner.first_child()?,
            }
        }
    }

    fn prefix_mismatch_pos(node: &ArtNode, key: &[u8], depth: usize) -> usize {
        let header = node.header();
        let prefix_len = header.prefix_len as usize;
        let prefix = header.get_prefix();

        let mut mismatch_pos = 0;
        while mismatch_pos < prefix.len()
            && depth + mismatch_pos < key.len()
            && prefix[mismatch_pos] == key[depth + mismatch_pos]
        {
            mismatch_pos += 1;
        }

        if mismatch_pos < prefix.len() || mismatch_pos >= prefix_len {
            return mismatch_pos;
        }

        let Some(representative_key) = Self::first_leaf_key(node) else {
            return mismatch_pos;
        };

        while mismatch_pos < prefix_len
            && depth + mismatch_pos < key.len()
            && depth + mismatch_pos < representative_key.len()
            && representative_key[depth + mismatch_pos] == key[depth + mismatch_pos]
        {
            mismatch_pos += 1;
        }

        mismatch_pos
    }

    fn prefix_byte_for_split(
        depth: usize,
        prefix_pos: usize,
        stored_prefix: &[u8],
        representative_key: Option<&[u8]>,
    ) -> ArtResult<u8> {
        if let Some(byte) = stored_prefix.get(prefix_pos) {
            return Ok(*byte);
        }
        representative_key
            .and_then(|key| key.get(depth + prefix_pos))
            .copied()
            .ok_or_else(|| ArtIndexError::Internal("Cannot recover hidden ART prefix byte".to_string()))
    }

    fn prefix_bytes_for_split(
        depth: usize,
        start_prefix_pos: usize,
        old_prefix_len: usize,
        stored_prefix: &[u8],
        representative_key: Option<&[u8]>,
    ) -> ArtResult<Vec<u8>> {
        let mut bytes = Vec::with_capacity(old_prefix_len.saturating_sub(start_prefix_pos));
        for pos in start_prefix_pos..old_prefix_len {
            bytes.push(Self::prefix_byte_for_split(
                depth,
                pos,
                stored_prefix,
                representative_key,
            )?);
        }
        Ok(bytes)
    }

    /// Get the value for a key
    pub fn get(&self, key: &[u8]) -> Option<RowId> {
        match self.node_of_key(key)? {
            ArtNode::Leaf(leaf) => Some(leaf.value()),
            // Key exhausted at inner node - return first stored value if any
            inner => inner.header().values.first().copied(),
        }
    }

    /// The node that `key` ends at: its leaf, or the inner node that has the
    /// values of a key which other keys continue.
    fn node_of_key(&self, key: &[u8]) -> Option<&ArtNode> {
        let mut node = self.root.as_ref()?;
        let mut depth = 0usize;
        loop {
            if let ArtNode::Leaf(leaf) = node {
                return leaf.matches(key).then_some(node);
            }
            let prefix_len = node.header().prefix_len as usize;
            if Self::prefix_mismatch_pos(node, key, depth) < prefix_len {
                return None;
            }
            depth += prefix_len;
            let Some(&next_byte) = key.get(depth) else {
                return Some(node);
            };
            node = node.get_child(next_byte)?;
            depth += 1;
        }
    }

    /// Get all values for a key (for non-unique indexes with multiple row IDs)
    pub fn get_all(&self, key: &[u8]) -> Vec<RowId> {
        match self.node_of_key(key) {
            None => Vec::new(),
            Some(ArtNode::Leaf(leaf)) => leaf.all_values(),
            Some(inner) => inner.header().values.clone(),
        }
    }

    /// Check if a key exists in the index
    pub fn contains(&self, key: &[u8]) -> bool {
        self.get(key).is_some()
    }

    /// Remove a key from the index
    pub fn remove(&mut self, key: &[u8]) -> ArtResult<Option<RowId>> {
        self.stats.delete_count += 1;

        if self.root.is_none() {
            return Ok(None);
        }

        self.bump_mutation_epoch();

        let removed = self.remove_from_tree(key, None);
        if let Some((_, count)) = removed {
            self.size -= count;
            self.stats.key_count = self.size;
        }

        Ok(removed.map(|(first_value, _)| first_value))
    }

    /// Remove `key` from the tree: `only` this row id of it, or all of them.
    /// Answers the first row id that went, and how many did.
    fn remove_from_tree(&mut self, key: &[u8], only: Option<RowId>) -> Option<(RowId, u64)> {
        let mut root = self.root.take();
        let removed = self.remove_below(&mut root, key, only);
        self.root = root;
        removed
    }

    fn remove_below(&mut self, root: &mut Option<ArtNode>, key: &[u8], only: Option<RowId>) -> Option<(RowId, u64)> {
        let mut node = root.as_mut()?;
        let mut depth = 0usize;
        let mut nodes_above = 0usize;
        // The last node on the way that has more than what is below it on the
        // way: how many nodes are above it, and the bytes of `key` up to its child.
        let mut stays: Option<(usize, usize)> = None;
        while !node.is_leaf() {
            let prefix_len = node.header().prefix_len as usize;
            if Self::prefix_mismatch_pos(node, key, depth) < prefix_len {
                return None;
            }
            depth += prefix_len;
            let Some(&next_byte) = key.get(depth) else {
                // Key exhausted at inner node, which has other keys below it and stays
                let values = &mut node.header_mut().values;
                let Some(row_id) = only else {
                    let removed = std::mem::take(values);
                    return removed.first().map(|first| (*first, removed.len() as u64));
                };
                let position = values.iter().position(|&value| value == row_id)?;
                values.swap_remove(position);
                return Some((row_id, 1));
            };
            let header = node.header();
            if header.num_children > 1 || !header.values.is_empty() {
                stays = Some((nodes_above, depth));
            }
            node = node.get_child_mut(next_byte)?;
            nodes_above += 1;
            depth += 1;
        }

        let leaf = node.as_leaf_mut()?;
        if !leaf.matches(key) {
            return None;
        }
        let gone = match only {
            None => (leaf.value(), leaf.values_count() as u64),
            Some(row_id) => match leaf.remove_value(row_id) {
                (false, _) => return None,
                (true, false) => return Some((row_id, 1)),
                (true, true) => (row_id, 1),
            },
        };

        // No values left - the leaf goes, and with it the nodes above it that
        // have nothing else.
        let branch = match stays {
            None => root.take(),
            Some((nodes_above, end)) => {
                let key_prefix = key.get(..end)?;
                let last_byte = *key.get(end)?;
                let mut node = root.as_mut()?;
                let mut depth = 0usize;
                for _ in 0..nodes_above {
                    depth += node.header().prefix_len as usize;
                    node = node.get_child_mut(*key.get(depth)?)?;
                    depth += 1;
                }
                let branch = node.remove_child(last_byte);
                let rest = std::mem::replace(node, Self::no_node());
                if let Some(rest) = self.normalize_after_remove(rest, key_prefix) {
                    *node = rest;
                }
                branch
            }
        };
        self.forget_branch(branch.as_ref());
        Some(gone)
    }

    /// Take the nodes of a removed branch, which ends in one leaf, out of the
    /// statistics.
    fn forget_branch(&mut self, mut branch: Option<&ArtNode>) {
        while let Some(node) = branch {
            match node {
                ArtNode::Node4(_) => self.stats.node4_count -= 1,
                ArtNode::Node16(_) => self.stats.node16_count -= 1,
                ArtNode::Node48(_) => self.stats.node48_count -= 1,
                ArtNode::Node256(_) => self.stats.node256_count -= 1,
                // Here and not in `remove`: a key that is a prefix of another
                // lives in its inner node's values, not in a leaf, so counting
                // every removed key as a leaf ran the count below zero (it
                // panicked a debug build, and wrapped in release).
                ArtNode::Leaf(_) => self.stats.leaf_count -= 1,
            }
            branch = node.first_child();
        }
    }

    /// Bump the monotonic mutation epoch once (for batched mutations under one lock).
    /// The dense map of the old epoch is stale, and reads made before count no more
    /// towards the next one: only a table left alone for a while is worth a map.
    #[inline]
    pub fn bump_mutation_epoch(&self) {
        self.mutation_epoch.fetch_add(1, Ordering::AcqRel);
        self.dense_map_credit.store(0, Ordering::Relaxed);
    }

    /// Snapshot the tree's monotonic `mutation_epoch` handle and current value.
    #[inline]
    pub(crate) fn mutation_epoch_snapshot(&self) -> (Arc<AtomicU64>, u64) {
        (
            Arc::clone(&self.mutation_epoch),
            self.mutation_epoch.load(Ordering::Acquire),
        )
    }

    /// Remove a `row_id` from a multi-value leaf or inner node in place without taking ownership
    /// of the tree nodes. Returns `Some(removed)` when handled in place, or `None` when the
    /// sole remaining entry needs structural normalization/cleanup via `remove_from_tree`.
    fn try_remove_from_multi_leaf_in_place(&mut self, key: &[u8], row_id: RowId) -> Option<bool> {
        let mut cur = self.root.as_mut()?;
        let mut depth = 0usize;
        loop {
            if matches!(cur, ArtNode::Leaf(_)) {
                if let ArtNode::Leaf(leaf) = cur {
                    if !leaf.matches(key) {
                        return Some(false);
                    }
                    if !leaf.extra.is_empty() {
                        let (removed, _empty) = leaf.remove_value(row_id);
                        return Some(removed);
                    }
                    return if leaf.primary != row_id { Some(false) } else { None };
                }
                return None;
            }
            let prefix_len = cur.try_header()?.prefix_len as usize;
            if Self::prefix_mismatch_pos(cur, key, depth) < prefix_len {
                return Some(false);
            }
            let new_depth = depth + prefix_len;
            if new_depth >= key.len() {
                let header = cur.try_header_mut()?;
                let pos = header.values.iter().position(|&v| v == row_id);
                let Some(pos) = pos else {
                    return Some(false);
                };
                if header.values.len() >= 2 {
                    header.values.swap_remove(pos);
                    return Some(true);
                }
                return None;
            }
            let Some(&next_byte) = key.get(new_depth) else {
                return Some(false);
            };
            let Some(child) = cur.get_child_mut(next_byte) else {
                return Some(false);
            };
            cur = child;
            depth = new_depth + 1;
        }
    }

    /// Append a `row_id` into an already-present leaf or inner-node value list in place without
    /// rebuilding ancestors. Only valid for non-unique indexes.
    fn try_insert_into_existing_leaf_in_place(&mut self, key: &[u8], value: RowId) -> bool {
        if matches!(self.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique) {
            return false;
        }
        let Some(mut cur) = self.root.as_mut() else {
            return false;
        };
        let mut depth = 0usize;
        loop {
            if matches!(cur, ArtNode::Leaf(_)) {
                if let ArtNode::Leaf(leaf) = cur {
                    if leaf.matches(key) {
                        leaf.push_value(value);
                        return true;
                    }
                }
                return false;
            }
            let Some(header) = cur.try_header() else {
                return false;
            };
            let prefix_len = header.prefix_len as usize;
            if Self::prefix_mismatch_pos(cur, key, depth) < prefix_len {
                return false;
            }
            let new_depth = depth + prefix_len;
            if new_depth >= key.len() {
                if let Some(header_mut) = cur.try_header_mut() {
                    header_mut.values.push(value);
                    return true;
                }
                return false;
            }
            let Some(&next_byte) = key.get(new_depth) else {
                return false;
            };
            let Some(child) = cur.get_child_mut(next_byte) else {
                return false;
            };
            cur = child;
            depth = new_depth + 1;
        }
    }

    /// Move a non-unique `row_id` entry from `old_key` to `new_key` without bumping `mutation_epoch`
    /// on every call (caller must have bumped `mutation_epoch` under the tree lock).
    pub fn reposition_non_unique_value_no_epoch(
        &mut self,
        old_key: &[u8],
        new_key: &[u8],
        row_id: RowId,
    ) -> ArtResult<()> {
        if old_key == new_key {
            return Ok(());
        }
        self.stats.delete_count += 1;
        if self.root.is_some() {
            let removed = match self.try_remove_from_multi_leaf_in_place(old_key, row_id) {
                Some(r) => r,
                None => self.remove_from_tree(old_key, Some(row_id)).is_some(),
            };
            if removed {
                self.size -= 1;
                self.stats.key_count = self.size;
            }
        }

        if matches!(self.index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique) {
            return self.insert(new_key, row_id);
        }
        self.stats.insert_count += 1;
        if self.root.is_none() {
            self.root = Some(ArtNode::Leaf(LeafNode::new(new_key.to_vec(), row_id)));
            self.size = 1;
            self.stats.key_count = 1;
            self.stats.leaf_count = 1;
            return Ok(());
        }
        if !self.try_insert_into_existing_leaf_in_place(new_key, row_id) {
            self.insert_into_tree(new_key, row_id)?;
        }
        self.size += 1;
        self.stats.key_count = self.size;
        Ok(())
    }

    /// Move a non-unique `row_id` entry from `old_key` to `new_key`, bumping `mutation_epoch` once.
    pub fn reposition_non_unique_value(&mut self, old_key: &[u8], new_key: &[u8], row_id: RowId) -> ArtResult<()> {
        if old_key == new_key {
            return Ok(());
        }
        self.bump_mutation_epoch();
        self.reposition_non_unique_value_no_epoch(old_key, new_key, row_id)
    }

    /// Remove a specific row_id value for a key (for non-unique indexes)
    /// Only removes the leaf/node if no values remain
    pub fn remove_value(&mut self, key: &[u8], row_id: RowId) -> ArtResult<bool> {
        self.stats.delete_count += 1;

        if self.root.is_none() {
            return Ok(false);
        }

        self.bump_mutation_epoch();

        let removed = self.remove_from_tree(key, Some(row_id)).is_some();

        if removed {
            self.size -= 1;
            self.stats.key_count = self.size;
        }

        Ok(removed)
    }

    /// A childless inner node cannot recover a compressed prefix's hidden tail
    /// from a descendant leaf. Drop it when empty, or keep its terminal values
    /// in a full-key leaf. `key_prefix` is the matched path to this node, before
    /// the child byte used by the deletion, so no prefix reconstruction can fail
    /// after the mutation. Nodes with children must retain their terminal values.
    fn normalize_after_remove(&mut self, mut node: ArtNode, key_prefix: &[u8]) -> Option<ArtNode> {
        if node.header().num_children != 0 {
            return Some(self.maybe_shrink_node(node));
        }

        let mut values = std::mem::take(&mut node.header_mut().values).into_iter();
        match node {
            ArtNode::Node4(_) => self.stats.node4_count -= 1,
            ArtNode::Node16(_) => self.stats.node16_count -= 1,
            ArtNode::Node48(_) => self.stats.node48_count -= 1,
            ArtNode::Node256(_) => self.stats.node256_count -= 1,
            ArtNode::Leaf(_) => unreachable!("only inner nodes are normalized after removal"),
        }
        values.next().map(|first| {
            self.stats.leaf_count += 1;
            ArtNode::Leaf(LeafNode::from_values(key_prefix.to_vec(), first, values.collect()))
        })
    }

    /// Shrink a node if it has too few children
    fn maybe_shrink_node(&mut self, node: ArtNode) -> ArtNode {
        match node {
            ArtNode::Node16(n) if n.should_shrink() => {
                self.stats.node16_count -= 1;
                self.stats.node4_count += 1;
                ArtNode::Node4(Box::new(n.shrink()))
            }
            ArtNode::Node48(n) if n.should_shrink() => {
                self.stats.node48_count -= 1;
                self.stats.node16_count += 1;
                ArtNode::Node16(Box::new(n.shrink()))
            }
            ArtNode::Node256(n) if n.should_shrink() => {
                self.stats.node256_count -= 1;
                self.stats.node48_count += 1;
                ArtNode::Node48(Box::new(n.shrink()))
            }
            other => other,
        }
    }

    /// Iterate over all key-value pairs in order
    pub fn iter(&self) -> ArtIterator<'_> {
        ArtIterator::new(self)
    }

    /// Range scan from start (inclusive) to end (exclusive).
    ///
    /// R4.4: now a tree-guided bounded scan (subtree pruning) instead of a
    /// full-tree iteration + filter — O(log n + k) instead of O(n).
    pub fn range(&self, start: &[u8], end: &[u8]) -> impl Iterator<Item = (Vec<u8>, RowId)> {
        self.range_scan(Some((start, true)), Some((end, false)), None)
            .into_iter()
    }

    /// Prefix scan - find all keys with the given prefix
    pub fn prefix_scan<'a>(&'a self, prefix: &'a [u8]) -> impl Iterator<Item = (Vec<u8>, RowId)> + 'a {
        self.iter().filter(move |(k, _)| k.starts_with(prefix))
    }

    /// R4.4: ordered, bounded range scan.
    ///
    /// Returns `(key, row_id)` pairs in ascending key order, restricted to
    /// `lower`/`upper` (each `(bound, inclusive)`, `None` = unbounded), with
    /// an optional result cap. Subtrees that cannot intersect the bounds are
    /// pruned at descent time, so cost is O(log n + k) rather than the full
    /// tree walk `range()` used to do. Encoding v2 keys are order-preserving
    /// per column type, so key order here equals value order.
    pub fn range_scan(
        &self,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        limit: Option<usize>,
    ) -> Vec<(Vec<u8>, RowId)> {
        self.range_scan_dir(lower, upper, true, limit)
    }

    /// Reverse (`DESC`) bounded range scan over encoded ART keys.
    pub fn range_scan_rev(
        &self,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        limit: Option<usize>,
    ) -> Vec<(Vec<u8>, RowId)> {
        self.range_scan_dir(lower, upper, false, limit)
    }

    /// Bounded directional (`ascending = true` ASC / `false` DESC) ART range scan.
    pub fn range_scan_dir(
        &self,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        ascending: bool,
        limit: Option<usize>,
    ) -> Vec<(Vec<u8>, RowId)> {
        let mut out = Vec::new();
        self.scan_dir_inner(lower, upper, ascending, limit, true, |key, row_id| {
            out.push((key.to_vec(), row_id));
        });
        out
    }

    fn try_range_scan_dense_int_row_ids(
        &self,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        ascending: bool,
        limit: Option<usize>,
        offset: usize,
    ) -> Option<Vec<RowId>> {
        let (ep_arc, map) = if offset >= 32 || (limit.is_none() && self.size >= 4_096) {
            self.dense_int_map_for(DenseMapDemand::Range)?
        } else {
            // Too short a scan to ask for a map, but one that exists serves it as well.
            self.ready_dense_int_map()?
        };

        let mut lo = map.min_key;
        if let Some((k, inclusive)) = lower {
            if k.len() != map.key_width {
                return None;
            }
            let bound = Self::decode_signed_be_int(k)?;
            let eff = if inclusive {
                bound
            } else {
                let Some(next) = bound.checked_add(1) else {
                    return (ep_arc.load(Ordering::Acquire) == map.built_epoch).then(Vec::new);
                };
                next
            };
            lo = lo.max(eff);
        }
        let mut hi = map.max_key;
        if let Some((k, inclusive)) = upper {
            if k.len() != map.key_width {
                return None;
            }
            let bound = Self::decode_signed_be_int(k)?;
            let eff = if inclusive {
                bound
            } else {
                let Some(prev) = bound.checked_sub(1) else {
                    return (ep_arc.load(Ordering::Acquire) == map.built_epoch).then(Vec::new);
                };
                prev
            };
            hi = hi.min(eff);
        }

        if lo > hi {
            return (ep_arc.load(Ordering::Acquire) == map.built_epoch).then(Vec::new);
        }
        let start_u64 = u64::try_from(i128::from(lo) - i128::from(map.min_key)).ok()?;
        let end_u64 = u64::try_from(i128::from(hi) - i128::from(map.min_key)).ok()?;
        let total = usize::try_from(end_u64.checked_sub(start_u64)?.checked_add(1)?).ok()?;
        if let Some(base) = map.affine_base_row_id {
            if offset >= total {
                return (ep_arc.load(Ordering::Acquire) == map.built_epoch).then(Vec::new);
            }
            let avail = total - offset;
            let count = limit.map_or(avail, |l| l.min(avail));
            let offset_u64 = u64::try_from(offset).ok()?;
            let mut out = Vec::with_capacity(count);
            if ascending {
                let first = base.checked_add(start_u64)?.checked_add(offset_u64)?;
                for step in 0..count {
                    let step_u64 = u64::try_from(step).ok()?;
                    out.push(first.checked_add(step_u64)?);
                }
            } else {
                let last = base.checked_add(end_u64)?.checked_sub(offset_u64)?;
                for step in 0..count {
                    let step_u64 = u64::try_from(step).ok()?;
                    out.push(last.checked_sub(step_u64)?);
                }
            }
            if ep_arc.load(Ordering::Acquire) != map.built_epoch {
                return None;
            }
            return Some(out);
        }
        let start_idx = usize::try_from(start_u64).ok()?;
        let end_idx = usize::try_from(end_u64).ok()?;
        let slice = map.row_ids.get(start_idx..=end_idx)?;
        let no_holes_in_table = u64::try_from(map.row_ids.len()).ok() == Some(self.size);
        let cap = limit.map_or_else(|| slice.len().min(65_536), |l| l.min(slice.len()));
        let mut out = Vec::with_capacity(cap);
        if no_holes_in_table {
            if offset >= slice.len() {
                return (ep_arc.load(Ordering::Acquire) == map.built_epoch).then(Vec::new);
            }
            let take = limit.map_or(slice.len() - offset, |l| l.min(slice.len() - offset));
            if ascending {
                if let Some(win) = slice.get(offset..offset + take) {
                    out.extend_from_slice(win);
                }
            } else {
                let hi_end = slice.len() - offset;
                let lo_start = hi_end - take;
                if let Some(win) = slice.get(lo_start..hi_end) {
                    out.extend(win.iter().rev().copied());
                }
            }
        } else {
            let mut skipped = 0usize;
            if ascending {
                for &rid in slice {
                    if rid != 0 {
                        if skipped < offset {
                            skipped += 1;
                            continue;
                        }
                        out.push(rid);
                        if limit.is_some_and(|l| out.len() >= l) {
                            break;
                        }
                    }
                }
            } else {
                for &rid in slice.iter().rev() {
                    if rid != 0 {
                        if skipped < offset {
                            skipped += 1;
                            continue;
                        }
                        out.push(rid);
                        if limit.is_some_and(|l| out.len() >= l) {
                            break;
                        }
                    }
                }
            }
        }
        if ep_arc.load(Ordering::Acquire) != map.built_epoch {
            return None;
        }
        Some(out)
    }

    /// Resolve all live `RowId`s in `[lower, upper]` (both inclusive) for a single-column integer
    /// primary-key index, returning an `O(1)` contiguous span whenever `affine_base_row_id` holds.
    pub fn resolve_pk_int_range_row_ids(&self, lower: Option<&[u8]>, upper: Option<&[u8]>) -> Option<PkIntRangeRowIds> {
        if let Some((ep_arc, map)) = self.dense_int_map_for(DenseMapDemand::Range) {
            let mut lo = map.min_key;
            if let Some(k) = lower {
                if k.len() == map.key_width {
                    if let Some(bound) = Self::decode_signed_be_int(k) {
                        lo = lo.max(bound);
                    }
                }
            }
            let mut hi = map.max_key;
            if let Some(k) = upper {
                if k.len() == map.key_width {
                    if let Some(bound) = Self::decode_signed_be_int(k) {
                        hi = hi.min(bound);
                    }
                }
            }
            if lo > hi {
                if ep_arc.load(Ordering::Acquire) == map.built_epoch {
                    return Some(PkIntRangeRowIds::Empty);
                }
                return None;
            }
            let start_u64 = u64::try_from(i128::from(lo) - i128::from(map.min_key)).ok();
            let end_u64 = u64::try_from(i128::from(hi) - i128::from(map.min_key)).ok();
            if let (Some(base), Some(su), Some(eu)) = (map.affine_base_row_id, start_u64, end_u64) {
                if let (Some(start_row_id), Some(end_row_id)) = (base.checked_add(su), base.checked_add(eu)) {
                    if ep_arc.load(Ordering::Acquire) == map.built_epoch {
                        return Some(PkIntRangeRowIds::Contiguous {
                            start_row_id,
                            end_row_id,
                        });
                    }
                    return None;
                }
            }
            if let (Some(su), Some(eu)) = (start_u64, end_u64) {
                if let (Ok(si), Ok(ei)) = (usize::try_from(su), usize::try_from(eu)) {
                    if si <= ei && ei < map.row_ids.len() {
                        let has_holes = u64::try_from(map.row_ids.len()).ok() != Some(self.size);
                        if ep_arc.load(Ordering::Acquire) == map.built_epoch {
                            return Some(PkIntRangeRowIds::DenseMapSlice {
                                map,
                                start_idx: si,
                                end_idx: ei,
                                has_holes,
                            });
                        }
                        return None;
                    }
                }
            }
        }
        let ids = self.range_scan_row_ids(lower.map(|k| (k, true)), upper.map(|k| (k, true)), true, None);
        Some(if ids.is_empty() {
            PkIntRangeRowIds::Empty
        } else {
            PkIntRangeRowIds::RowIds(ids)
        })
    }

    /// Resolve a general (inclusive or exclusive) integer PK range for Range-TopK (`M5`)
    /// directly from `DenseIntRowMap` with zero ART traversal or `Vec<RowId>` allocations.
    pub fn try_resolve_dense_pk_int_range_for_topk(
        &self,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
    ) -> Option<DensePkIntRangeForTopK> {
        let (ep_arc, map) = self.dense_int_map_for(DenseMapDemand::Range)?;
        let mut lo = map.min_key;
        if let Some((k, inclusive)) = lower {
            if k.len() != map.key_width {
                return None;
            }
            let bound = Self::decode_signed_be_int(k)?;
            let eff = if inclusive {
                bound
            } else {
                match bound.checked_add(1) {
                    Some(next) => next,
                    None => {
                        return (ep_arc.load(Ordering::Acquire) == map.built_epoch)
                            .then_some(DensePkIntRangeForTopK::Empty);
                    }
                }
            };
            lo = lo.max(eff);
        }
        let mut hi = map.max_key;
        if let Some((k, inclusive)) = upper {
            if k.len() != map.key_width {
                return None;
            }
            let bound = Self::decode_signed_be_int(k)?;
            let eff = if inclusive {
                bound
            } else {
                match bound.checked_sub(1) {
                    Some(prev) => prev,
                    None => {
                        return (ep_arc.load(Ordering::Acquire) == map.built_epoch)
                            .then_some(DensePkIntRangeForTopK::Empty);
                    }
                }
            };
            hi = hi.min(eff);
        }
        if lo > hi {
            return (ep_arc.load(Ordering::Acquire) == map.built_epoch).then_some(DensePkIntRangeForTopK::Empty);
        }
        let start_u64 = u64::try_from(i128::from(lo) - i128::from(map.min_key)).ok()?;
        let end_u64 = u64::try_from(i128::from(hi) - i128::from(map.min_key)).ok()?;
        let si = usize::try_from(start_u64).ok()?;
        let ei = usize::try_from(end_u64).ok()?;
        if si > ei {
            return None;
        }
        if let Some(base) = map.affine_base_row_id {
            let count = ei.checked_sub(si)?.checked_add(1)?;
            let start_row_id = base.checked_add(start_u64)?;
            let built_epoch = map.built_epoch;
            if ep_arc.load(Ordering::Acquire) == built_epoch {
                return Some(DensePkIntRangeForTopK::Affine {
                    start_key: lo,
                    start_row_id,
                    count,
                    built_epoch,
                    epoch_arc: ep_arc,
                });
            }
            return None;
        }
        if ei >= map.row_ids.len() {
            return None;
        }
        if ep_arc.load(Ordering::Acquire) == map.built_epoch {
            return Some(DensePkIntRangeForTopK::Mapped {
                map,
                start_key: lo,
                start_idx: si,
                end_idx: ei,
                epoch_arc: ep_arc,
            });
        }
        None
    }

    /// Zero-key-clone directional ART range scan returning only `RowId`s.
    pub fn range_scan_row_ids(
        &self,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        ascending: bool,
        limit: Option<usize>,
    ) -> Vec<RowId> {
        if let Some(ids) = self.try_range_scan_dense_int_row_ids(lower, upper, ascending, limit, 0) {
            return ids;
        }
        let mut out = match limit {
            Some(cap) => Vec::with_capacity(cap.min(256)),
            None => Vec::new(),
        };
        self.scan_dir_inner(lower, upper, ascending, limit, false, |_, row_id| {
            out.push(row_id);
        });
        self.credit_dense_map(out.len());
        out
    }

    /// Zero-key-clone directional ART range scan skipping `offset` matching entries and returning at most `limit` `RowId`s.
    pub fn range_scan_row_ids_offset_limit(
        &self,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        ascending: bool,
        offset: usize,
        limit: usize,
    ) -> Vec<RowId> {
        if limit == 0 {
            return Vec::new();
        }
        if let Some(ids) = self.try_range_scan_dense_int_row_ids(lower, upper, ascending, Some(limit), offset) {
            return ids;
        }
        let mut out = Vec::with_capacity(limit.min(256));
        let mut skipped = 0usize;
        let cap = offset.saturating_add(limit);
        self.scan_dir_inner(lower, upper, ascending, Some(cap), false, |_, row_id| {
            if skipped < offset {
                skipped += 1;
            } else {
                out.push(row_id);
            }
        });
        self.credit_dense_map(skipped.saturating_add(out.len()));
        out
    }

    fn extend_full_node_prefix(node: &ArtNode, key_buf: &mut Vec<u8>) {
        let header = node.header();
        let full_len = header.prefix_len as usize;
        if full_len == 0 {
            return;
        }
        let inline = header.get_prefix();
        if inline.len() >= full_len {
            key_buf.extend_from_slice(inline);
            return;
        }
        let depth = key_buf.len();
        if let Some(rep) = Self::first_leaf_key(node) {
            if let Some(slice) = rep.get(depth..depth.saturating_add(full_len)) {
                key_buf.extend_from_slice(slice);
                return;
            }
        }
        key_buf.extend_from_slice(inline);
    }

    fn push_art_child<'a>(
        stack: &mut Vec<ArtScanFrame<'a>>,
        parent_key: &[u8],
        byte: u8,
        child: &'a ArtNode,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
    ) {
        let mut child_key = Vec::with_capacity(parent_key.len() + 1);
        child_key.extend_from_slice(parent_key);
        child_key.push(byte);
        if Self::prefix_may_intersect(&child_key, lower, upper) {
            stack.push(ArtScanFrame::Node(child, child_key));
        }
    }

    /// Fast zero-key, zero-comparison interior subtree traversal once `(lo_tight, hi_tight)`
    /// are both `false` and the caller only needs `RowId`s (`range_scan_row_ids`).
    fn emit_unbounded_row_ids<F>(
        node: &ArtNode,
        ascending: bool,
        cap: usize,
        emitted: &mut usize,
        depth: usize,
        emit: &mut F,
    ) where
        F: FnMut(&[u8], RowId),
    {
        if *emitted >= cap {
            return;
        }
        if let ArtNode::Leaf(leaf) = node {
            if ascending {
                for v in leaf.values_iter() {
                    emit(&[], v);
                    *emitted += 1;
                    if *emitted >= cap {
                        return;
                    }
                }
            } else {
                for &v in leaf.extra.iter().rev().chain(std::iter::once(&leaf.primary)) {
                    emit(&[], v);
                    *emitted += 1;
                    if *emitted >= cap {
                        return;
                    }
                }
            }
            return;
        }

        if depth >= 48 {
            enum RawFrame<'a> {
                Node(&'a ArtNode),
                Values(&'a [RowId]),
            }
            let mut stack: Vec<RawFrame<'_>> = Vec::with_capacity(32);
            stack.push(RawFrame::Node(node));
            while let Some(frame) = stack.pop() {
                if *emitted >= cap {
                    break;
                }
                match frame {
                    RawFrame::Values(vals) => {
                        if ascending {
                            for &v in vals {
                                emit(&[], v);
                                *emitted += 1;
                                if *emitted >= cap {
                                    break;
                                }
                            }
                        } else {
                            for &v in vals.iter().rev() {
                                emit(&[], v);
                                *emitted += 1;
                                if *emitted >= cap {
                                    break;
                                }
                            }
                        }
                    }
                    RawFrame::Node(cur) => match cur {
                        ArtNode::Leaf(leaf) => {
                            if ascending {
                                for v in leaf.values_iter() {
                                    emit(&[], v);
                                    *emitted += 1;
                                    if *emitted >= cap {
                                        break;
                                    }
                                }
                            } else {
                                for &v in leaf.extra.iter().rev().chain(std::iter::once(&leaf.primary)) {
                                    emit(&[], v);
                                    *emitted += 1;
                                    if *emitted >= cap {
                                        break;
                                    }
                                }
                            }
                        }
                        other => {
                            let hdr = other.header();
                            if !ascending && !hdr.values.is_empty() {
                                stack.push(RawFrame::Values(&hdr.values));
                            }
                            match other {
                                ArtNode::Node4(n) => {
                                    let mut small: [Option<(u8, &ArtNode)>; 4] = [None; 4];
                                    let mut len = 0usize;
                                    for (b, c) in n.iter_children() {
                                        if let Some(slot) = small.get_mut(len) {
                                            *slot = Some((b, c));
                                            len += 1;
                                        }
                                    }
                                    if let Some(used) = small.get_mut(..len) {
                                        used.sort_unstable_by_key(|item| item.map_or(0, |(b, _)| b));
                                        if ascending {
                                            for item in used.iter().rev().flatten() {
                                                stack.push(RawFrame::Node(item.1));
                                            }
                                        } else {
                                            for item in used.iter().flatten() {
                                                stack.push(RawFrame::Node(item.1));
                                            }
                                        }
                                    }
                                }
                                ArtNode::Node16(n) => {
                                    let mut small: [Option<(u8, &ArtNode)>; 16] = [None; 16];
                                    let mut len = 0usize;
                                    for (b, c) in n.iter_children() {
                                        if let Some(slot) = small.get_mut(len) {
                                            *slot = Some((b, c));
                                            len += 1;
                                        }
                                    }
                                    if let Some(used) = small.get_mut(..len) {
                                        used.sort_unstable_by_key(|item| item.map_or(0, |(b, _)| b));
                                        if ascending {
                                            for item in used.iter().rev().flatten() {
                                                stack.push(RawFrame::Node(item.1));
                                            }
                                        } else {
                                            for item in used.iter().flatten() {
                                                stack.push(RawFrame::Node(item.1));
                                            }
                                        }
                                    }
                                }
                                ArtNode::Node48(n) => {
                                    if ascending {
                                        for key in (0..256u16).rev() {
                                            if let Some(child) = n.get_child(key as u8) {
                                                stack.push(RawFrame::Node(child));
                                            }
                                        }
                                    } else {
                                        for (_, child) in n.iter_children() {
                                            stack.push(RawFrame::Node(child));
                                        }
                                    }
                                }
                                ArtNode::Node256(n) => {
                                    if ascending {
                                        for key in (0..256u16).rev() {
                                            if let Some(child) = n.get_child(key as u8) {
                                                stack.push(RawFrame::Node(child));
                                            }
                                        }
                                    } else {
                                        for (_, child) in n.iter_children() {
                                            stack.push(RawFrame::Node(child));
                                        }
                                    }
                                }
                                ArtNode::Leaf(_) => {}
                            }
                            if ascending && !hdr.values.is_empty() {
                                stack.push(RawFrame::Values(&hdr.values));
                            }
                        }
                    },
                }
            }
            return;
        }

        let header = node.header();
        if ascending && !header.values.is_empty() {
            for &v in &header.values {
                emit(&[], v);
                *emitted += 1;
                if *emitted >= cap {
                    return;
                }
            }
        }

        match node {
            ArtNode::Node4(n) => {
                let mut small: [Option<(u8, &ArtNode)>; 4] = [None; 4];
                let mut len = 0usize;
                for (b, c) in n.iter_children() {
                    if let Some(slot) = small.get_mut(len) {
                        *slot = Some((b, c));
                        len += 1;
                    }
                }
                if let Some(used) = small.get_mut(..len) {
                    used.sort_unstable_by_key(|item| item.map_or(0, |(b, _)| b));
                    if ascending {
                        for &(_, c) in used.iter().flatten() {
                            Self::emit_unbounded_row_ids(c, ascending, cap, emitted, depth + 1, emit);
                            if *emitted >= cap {
                                return;
                            }
                        }
                    } else {
                        for &(_, c) in used.iter().rev().flatten() {
                            Self::emit_unbounded_row_ids(c, ascending, cap, emitted, depth + 1, emit);
                            if *emitted >= cap {
                                return;
                            }
                        }
                    }
                }
            }
            ArtNode::Node16(n) => {
                let mut small: [Option<(u8, &ArtNode)>; 16] = [None; 16];
                let mut len = 0usize;
                for (b, c) in n.iter_children() {
                    if let Some(slot) = small.get_mut(len) {
                        *slot = Some((b, c));
                        len += 1;
                    }
                }
                if let Some(used) = small.get_mut(..len) {
                    used.sort_unstable_by_key(|item| item.map_or(0, |(b, _)| b));
                    if ascending {
                        for &(_, c) in used.iter().flatten() {
                            Self::emit_unbounded_row_ids(c, ascending, cap, emitted, depth + 1, emit);
                            if *emitted >= cap {
                                return;
                            }
                        }
                    } else {
                        for &(_, c) in used.iter().rev().flatten() {
                            Self::emit_unbounded_row_ids(c, ascending, cap, emitted, depth + 1, emit);
                            if *emitted >= cap {
                                return;
                            }
                        }
                    }
                }
            }
            ArtNode::Node48(n) => {
                if ascending {
                    for key in 0..256u16 {
                        if let Some(child) = n.get_child(key as u8) {
                            Self::emit_unbounded_row_ids(child, ascending, cap, emitted, depth + 1, emit);
                            if *emitted >= cap {
                                return;
                            }
                        }
                    }
                } else {
                    for key in (0..256u16).rev() {
                        if let Some(child) = n.get_child(key as u8) {
                            Self::emit_unbounded_row_ids(child, ascending, cap, emitted, depth + 1, emit);
                            if *emitted >= cap {
                                return;
                            }
                        }
                    }
                }
            }
            ArtNode::Node256(n) => {
                if ascending {
                    for key in 0..256u16 {
                        if let Some(child) = n.get_child(key as u8) {
                            Self::emit_unbounded_row_ids(child, ascending, cap, emitted, depth + 1, emit);
                            if *emitted >= cap {
                                return;
                            }
                        }
                    }
                } else {
                    for key in (0..256u16).rev() {
                        if let Some(child) = n.get_child(key as u8) {
                            Self::emit_unbounded_row_ids(child, ascending, cap, emitted, depth + 1, emit);
                            if *emitted >= cap {
                                return;
                            }
                        }
                    }
                }
            }
            ArtNode::Leaf(_) => {}
        }

        if !ascending && !header.values.is_empty() && *emitted < cap {
            for &v in header.values.iter().rev() {
                emit(&[], v);
                *emitted += 1;
                if *emitted >= cap {
                    break;
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_node_lazy<F>(
        node: &ArtNode,
        key_buf: &mut Vec<u8>,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        lo_tight: bool,
        hi_tight: bool,
        need_key: bool,
        ascending: bool,
        cap: usize,
        emitted: &mut usize,
        depth: usize,
        emit: &mut F,
    ) where
        F: FnMut(&[u8], RowId),
    {
        if *emitted >= cap {
            return;
        }
        if !lo_tight && !hi_tight && !need_key {
            Self::emit_unbounded_row_ids(node, ascending, cap, emitted, depth, emit);
            return;
        }
        let lo_eff = lo_tight.then_some(lower).flatten();
        let hi_eff = hi_tight.then_some(upper).flatten();
        if let ArtNode::Leaf(leaf) = node {
            if (!lo_tight && !hi_tight) || Self::key_in_range(&leaf.key, lo_eff, hi_eff) {
                if ascending {
                    for v in leaf.values_iter() {
                        emit(&leaf.key, v);
                        *emitted += 1;
                        if *emitted >= cap {
                            return;
                        }
                    }
                } else {
                    for &v in leaf.extra.iter().rev().chain(std::iter::once(&leaf.primary)) {
                        emit(&leaf.key, v);
                        *emitted += 1;
                        if *emitted >= cap {
                            return;
                        }
                    }
                }
            }
            return;
        }

        if depth >= 48 {
            Self::scan_subtree_stack(node, key_buf, lo_eff, hi_eff, ascending, cap, emitted, emit);
            return;
        }

        let base_len = key_buf.len();
        Self::extend_full_node_prefix(node, key_buf);
        if (lo_tight || hi_tight) && !Self::prefix_may_intersect(key_buf, lo_eff, hi_eff) {
            key_buf.truncate(base_len);
            return;
        }

        let header = node.header();
        let emit_inner =
            !header.values.is_empty() && ((!lo_tight && !hi_tight) || Self::key_in_range(key_buf, lo_eff, hi_eff));
        if ascending && emit_inner {
            for &v in &header.values {
                emit(key_buf, v);
                *emitted += 1;
                if *emitted >= cap {
                    key_buf.truncate(base_len);
                    return;
                }
            }
        }

        let after_prefix_len = key_buf.len();
        let (lo_tight_after, min_byte) = if let Some((lo_k, _)) = lo_eff {
            let cmp_len = after_prefix_len.min(lo_k.len());
            let prefix_gt = key_buf
                .get(..cmp_len)
                .zip(lo_k.get(..cmp_len))
                .is_some_and(|(a, b)| a > b);
            if prefix_gt || after_prefix_len >= lo_k.len() {
                (false, 0u8)
            } else {
                (true, lo_k.get(after_prefix_len).copied().unwrap_or(0))
            }
        } else {
            (false, 0u8)
        };
        let (hi_tight_after, max_byte, can_visit_children) = if let Some((hi_k, _)) = hi_eff {
            let cmp_len = after_prefix_len.min(hi_k.len());
            let prefix_lt = key_buf
                .get(..cmp_len)
                .zip(hi_k.get(..cmp_len))
                .is_some_and(|(a, b)| a < b);
            if prefix_lt {
                (false, 255u8, true)
            } else if after_prefix_len >= hi_k.len() {
                (false, 0u8, false)
            } else {
                (true, hi_k.get(after_prefix_len).copied().unwrap_or(255), true)
            }
        } else {
            (false, 255u8, true)
        };

        if can_visit_children && min_byte <= max_byte {
            let mut visit_child = |byte: u8, child: &ArtNode, key_buf: &mut Vec<u8>, emitted: &mut usize| -> bool {
                let child_lo = lo_tight_after && byte == min_byte;
                let child_hi = hi_tight_after && byte == max_byte;
                if !child_lo && !child_hi && !need_key {
                    Self::emit_unbounded_row_ids(child, ascending, cap, emitted, depth + 1, emit);
                    return *emitted >= cap;
                }
                key_buf.push(byte);
                if (!child_lo && !child_hi)
                    || Self::prefix_may_intersect(
                        key_buf,
                        child_lo.then_some(lower).flatten(),
                        child_hi.then_some(upper).flatten(),
                    )
                {
                    Self::scan_node_lazy(
                        child,
                        key_buf,
                        lower,
                        upper,
                        child_lo,
                        child_hi,
                        need_key,
                        ascending,
                        cap,
                        emitted,
                        depth + 1,
                        emit,
                    );
                }
                key_buf.truncate(after_prefix_len);
                *emitted >= cap
            };

            match node {
                ArtNode::Node4(n) => {
                    let mut small: [Option<(u8, &ArtNode)>; 4] = [None; 4];
                    let mut len = 0usize;
                    for (b, c) in n.iter_children() {
                        if b >= min_byte && b <= max_byte {
                            if let Some(slot) = small.get_mut(len) {
                                *slot = Some((b, c));
                                len += 1;
                            }
                        }
                    }
                    if let Some(used) = small.get_mut(..len) {
                        used.sort_unstable_by_key(|item| item.map_or(0, |(b, _)| b));
                        if ascending {
                            for &(b, c) in used.iter().flatten() {
                                if visit_child(b, c, key_buf, emitted) {
                                    key_buf.truncate(base_len);
                                    return;
                                }
                            }
                        } else {
                            for &(b, c) in used.iter().rev().flatten() {
                                if visit_child(b, c, key_buf, emitted) {
                                    key_buf.truncate(base_len);
                                    return;
                                }
                            }
                        }
                    }
                }
                ArtNode::Node16(n) => {
                    let mut small: [Option<(u8, &ArtNode)>; 16] = [None; 16];
                    let mut len = 0usize;
                    for (b, c) in n.iter_children() {
                        if b >= min_byte && b <= max_byte {
                            if let Some(slot) = small.get_mut(len) {
                                *slot = Some((b, c));
                                len += 1;
                            }
                        }
                    }
                    if let Some(used) = small.get_mut(..len) {
                        used.sort_unstable_by_key(|item| item.map_or(0, |(b, _)| b));
                        if ascending {
                            for &(b, c) in used.iter().flatten() {
                                if visit_child(b, c, key_buf, emitted) {
                                    key_buf.truncate(base_len);
                                    return;
                                }
                            }
                        } else {
                            for &(b, c) in used.iter().rev().flatten() {
                                if visit_child(b, c, key_buf, emitted) {
                                    key_buf.truncate(base_len);
                                    return;
                                }
                            }
                        }
                    }
                }
                ArtNode::Node48(n) => {
                    if ascending {
                        for key in (min_byte as u16)..=(max_byte as u16) {
                            if let Some(child) = n.get_child(key as u8) {
                                if visit_child(key as u8, child, key_buf, emitted) {
                                    key_buf.truncate(base_len);
                                    return;
                                }
                            }
                        }
                    } else {
                        for key in ((min_byte as u16)..=(max_byte as u16)).rev() {
                            if let Some(child) = n.get_child(key as u8) {
                                if visit_child(key as u8, child, key_buf, emitted) {
                                    key_buf.truncate(base_len);
                                    return;
                                }
                            }
                        }
                    }
                }
                ArtNode::Node256(n) => {
                    if ascending {
                        for key in (min_byte as u16)..=(max_byte as u16) {
                            if let Some(child) = n.get_child(key as u8) {
                                if visit_child(key as u8, child, key_buf, emitted) {
                                    key_buf.truncate(base_len);
                                    return;
                                }
                            }
                        }
                    } else {
                        for key in ((min_byte as u16)..=(max_byte as u16)).rev() {
                            if let Some(child) = n.get_child(key as u8) {
                                if visit_child(key as u8, child, key_buf, emitted) {
                                    key_buf.truncate(base_len);
                                    return;
                                }
                            }
                        }
                    }
                }
                ArtNode::Leaf(_) => {}
            }
        }

        if !ascending && emit_inner && *emitted < cap {
            for &v in header.values.iter().rev() {
                emit(key_buf, v);
                *emitted += 1;
                if *emitted >= cap {
                    break;
                }
            }
        }
        key_buf.truncate(base_len);
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_subtree_stack<F>(
        start_node: &ArtNode,
        initial_prefix: &[u8],
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        ascending: bool,
        cap: usize,
        emitted: &mut usize,
        emit: &mut F,
    ) where
        F: FnMut(&[u8], RowId),
    {
        let mut stack: Vec<ArtScanFrame<'_>> = Vec::with_capacity(32);
        stack.push(ArtScanFrame::Node(start_node, initial_prefix.to_vec()));

        while let Some(frame) = stack.pop() {
            if *emitted >= cap {
                break;
            }
            match frame {
                ArtScanFrame::InnerValues(node_key, values) => {
                    for &v in values.iter().rev() {
                        emit(&node_key, v);
                        *emitted += 1;
                        if *emitted >= cap {
                            return;
                        }
                    }
                }
                ArtScanFrame::Node(node, mut node_key) => {
                    if let ArtNode::Leaf(leaf) = node {
                        if Self::key_in_range(&leaf.key, lower, upper) {
                            if ascending {
                                for v in leaf.values_iter() {
                                    emit(&leaf.key, v);
                                    *emitted += 1;
                                    if *emitted >= cap {
                                        return;
                                    }
                                }
                            } else {
                                for &v in leaf.extra.iter().rev().chain(std::iter::once(&leaf.primary)) {
                                    emit(&leaf.key, v);
                                    *emitted += 1;
                                    if *emitted >= cap {
                                        return;
                                    }
                                }
                            }
                        }
                        continue;
                    }

                    Self::extend_full_node_prefix(node, &mut node_key);
                    if !Self::prefix_may_intersect(&node_key, lower, upper) {
                        continue;
                    }

                    let header = node.header();
                    let emit_inner = !header.values.is_empty() && Self::key_in_range(&node_key, lower, upper);
                    if ascending {
                        if emit_inner {
                            for &v in &header.values {
                                emit(&node_key, v);
                                *emitted += 1;
                                if *emitted >= cap {
                                    return;
                                }
                            }
                        }
                    } else if emit_inner {
                        stack.push(ArtScanFrame::InnerValues(node_key.clone(), &header.values));
                    }

                    match node {
                        ArtNode::Node4(n) => {
                            let mut small: [Option<(u8, &ArtNode)>; 4] = [None; 4];
                            let mut len = 0usize;
                            for (b, c) in n.iter_children() {
                                if let Some(slot) = small.get_mut(len) {
                                    *slot = Some((b, c));
                                    len += 1;
                                }
                            }
                            if let Some(used) = small.get_mut(..len) {
                                used.sort_unstable_by_key(|item| item.map_or(0, |(b, _)| b));
                                if ascending {
                                    for item in used.iter().rev().flatten() {
                                        Self::push_art_child(&mut stack, &node_key, item.0, item.1, lower, upper);
                                    }
                                } else {
                                    for item in used.iter().flatten() {
                                        Self::push_art_child(&mut stack, &node_key, item.0, item.1, lower, upper);
                                    }
                                }
                            }
                        }
                        ArtNode::Node16(n) => {
                            let mut small: [Option<(u8, &ArtNode)>; 16] = [None; 16];
                            let mut len = 0usize;
                            for (b, c) in n.iter_children() {
                                if let Some(slot) = small.get_mut(len) {
                                    *slot = Some((b, c));
                                    len += 1;
                                }
                            }
                            if let Some(used) = small.get_mut(..len) {
                                used.sort_unstable_by_key(|item| item.map_or(0, |(b, _)| b));
                                if ascending {
                                    for item in used.iter().rev().flatten() {
                                        Self::push_art_child(&mut stack, &node_key, item.0, item.1, lower, upper);
                                    }
                                } else {
                                    for item in used.iter().flatten() {
                                        Self::push_art_child(&mut stack, &node_key, item.0, item.1, lower, upper);
                                    }
                                }
                            }
                        }
                        ArtNode::Node48(n) => {
                            if ascending {
                                for key in (0..256u16).rev() {
                                    if let Some(child) = n.get_child(key as u8) {
                                        Self::push_art_child(&mut stack, &node_key, key as u8, child, lower, upper);
                                    }
                                }
                            } else {
                                for (byte, child) in n.iter_children() {
                                    Self::push_art_child(&mut stack, &node_key, byte, child, lower, upper);
                                }
                            }
                        }
                        ArtNode::Node256(n) => {
                            if ascending {
                                for key in (0..256u16).rev() {
                                    if let Some(child) = n.get_child(key as u8) {
                                        Self::push_art_child(&mut stack, &node_key, key as u8, child, lower, upper);
                                    }
                                }
                            } else {
                                for (byte, child) in n.iter_children() {
                                    Self::push_art_child(&mut stack, &node_key, byte, child, lower, upper);
                                }
                            }
                        }
                        ArtNode::Leaf(_) => {}
                    }
                }
            }
        }
    }

    fn scan_dir_inner<F>(
        &self,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
        ascending: bool,
        limit: Option<usize>,
        need_key: bool,
        mut emit: F,
    ) where
        F: FnMut(&[u8], RowId),
    {
        let Some(root) = &self.root else {
            return;
        };
        let cap = limit.unwrap_or(usize::MAX);
        if cap == 0 {
            return;
        }
        let mut emitted = 0usize;
        let mut key_buf = Vec::with_capacity(if need_key || lower.is_some() || upper.is_some() {
            32
        } else {
            0
        });
        Self::scan_node_lazy(
            root,
            &mut key_buf,
            lower,
            upper,
            lower.is_some(),
            upper.is_some(),
            need_key,
            ascending,
            cap,
            &mut emitted,
            0,
            &mut emit,
        );
    }

    /// Exact bound check for a complete key.
    fn key_in_range(key: &[u8], lower: Option<(&[u8], bool)>, upper: Option<(&[u8], bool)>) -> bool {
        if let Some((bound, inclusive)) = lower {
            match key.cmp(bound) {
                std::cmp::Ordering::Less => return false,
                std::cmp::Ordering::Equal if !inclusive => return false,
                _ => {}
            }
        }
        if let Some((bound, inclusive)) = upper {
            match key.cmp(bound) {
                std::cmp::Ordering::Greater => return false,
                std::cmp::Ordering::Equal if !inclusive => return false,
                _ => {}
            }
        }
        true
    }

    /// Conservative subtree pruning test: every key in the subtree starts
    /// with `prefix`, so the subtree's smallest possible key is `prefix`
    /// itself and its keys are unbounded above within that prefix. Returns
    /// false only when NO key with this prefix can satisfy the bounds; exact
    /// per-key filtering still happens in [`Self::key_in_range`].
    fn prefix_may_intersect(prefix: &[u8], lower: Option<(&[u8], bool)>, upper: Option<(&[u8], bool)>) -> bool {
        if let Some((bound, _)) = lower {
            let m = prefix.len().min(bound.len());
            // If the prefix is already byte-wise below the bound's prefix,
            // every extension stays below the bound.
            #[allow(clippy::indexing_slicing)] // SAFETY: m = min(lengths)
            if prefix[..m] < bound[..m] {
                return false;
            }
        }
        if let Some((bound, inclusive)) = upper {
            let m = prefix.len().min(bound.len());
            #[allow(clippy::indexing_slicing)] // SAFETY: m = min(lengths)
            match prefix[..m].cmp(&bound[..m]) {
                std::cmp::Ordering::Greater => return false,
                std::cmp::Ordering::Equal => {
                    // prefix extends past (or equals) the bound: prefix >= bound.
                    if prefix.len() > bound.len() || (prefix.len() == bound.len() && !inclusive) {
                        return false;
                    }
                }
                std::cmp::Ordering::Less => {}
            }
        }
        true
    }

    /// Clear all entries from the index
    pub fn clear(&mut self) {
        self.bump_mutation_epoch();
        self.root = None;
        self.size = 0;
        self.stats = ArtIndexStats::default();
        self.dense_int_stats = None;
        self.dense_map_walked_len.store(0, Ordering::Relaxed);
    }

    /// Aggregate a complete single-column `Int2`/`Int4`/`Int8` (encoding v2) ART tree in RAM,
    /// returning `(total_rows, non_null_rows, sum_i128, min_i64, max_i64)`.
    /// Returns `None` if `int_width` is unsupported, any key deviates from v2/NULL `[0x00]` encoding,
    /// or `i128` accumulation overflows.
    pub fn aggregate_v2_int_keys(&self, int_width: usize) -> Option<(u64, i64, i128, Option<i64>, Option<i64>)> {
        if !matches!(int_width, 2 | 4 | 8) {
            return None;
        }
        let Some(root) = &self.root else {
            return (self.size == 0).then_some((0, 0, 0, None, None));
        };

        let mut total_rows = 0u64;
        let mut non_null = 0i64;
        let mut sum_i128 = 0i128;
        let mut min_i64: Option<i64> = None;
        let mut max_i64: Option<i64> = None;

        let mut stack: Vec<(&ArtNode, [u8; 8], u8)> = Vec::with_capacity(64);
        stack.push((root, [0u8; 8], 0));

        while let Some((node, mut pfx, plen)) = stack.pop() {
            match node {
                ArtNode::Leaf(leaf) => {
                    let cnt = u64::try_from(leaf.values_count()).ok()?;
                    total_rows = total_rows.checked_add(cnt)?;
                    if leaf.key.as_slice() != [0u8] {
                        let val = decode_v2_int_key(&leaf.key, int_width)?;
                        let cnt_i64 = i64::try_from(cnt).ok()?;
                        non_null = non_null.checked_add(cnt_i64)?;
                        sum_i128 = sum_i128.checked_add(i128::from(val).checked_mul(i128::from(cnt))?)?;
                        min_i64 = Some(min_i64.map_or(val, |m| m.min(val)));
                        max_i64 = Some(max_i64.map_or(val, |m| m.max(val)));
                    }
                }
                other => {
                    let hdr = other.header();
                    let node_pfx_len = hdr.prefix_len as usize;
                    let start = plen as usize;
                    let end = start.checked_add(node_pfx_len)?;
                    if end > 8 {
                        return None;
                    }
                    let inline = hdr.get_prefix();
                    if inline.len() < node_pfx_len {
                        return None;
                    }
                    if let Some(dst) = pfx.get_mut(start..end) {
                        dst.copy_from_slice(&inline[..node_pfx_len]);
                    } else {
                        return None;
                    }
                    if !hdr.values.is_empty() {
                        let key = pfx.get(..end)?;
                        let cnt = u64::try_from(hdr.values.len()).ok()?;
                        total_rows = total_rows.checked_add(cnt)?;
                        if key != [0u8] {
                            let val = decode_v2_int_key(key, int_width)?;
                            let cnt_i64 = i64::try_from(cnt).ok()?;
                            non_null = non_null.checked_add(cnt_i64)?;
                            sum_i128 = sum_i128.checked_add(i128::from(val).checked_mul(i128::from(cnt))?)?;
                            min_i64 = Some(min_i64.map_or(val, |m| m.min(val)));
                            max_i64 = Some(max_i64.map_or(val, |m| m.max(val)));
                        }
                    }
                    if other.num_children() > 0 && end >= 8 {
                        return None;
                    }
                    let next_len = (end + 1) as u8;
                    other.visit_children(|edge, child| {
                        let mut child_pfx = pfx;
                        if let Some(slot) = child_pfx.get_mut(end) {
                            *slot = edge;
                        }
                        stack.push((child, child_pfx, next_len));
                    });
                }
            }
        }

        if total_rows != self.size {
            return None;
        }
        Some((total_rows, non_null, sum_i128, min_i64, max_i64))
    }
}

/// Decode a sign-flipped big-endian integer key (encoding v2 for `Int2`/`Int4`/`Int8`).
pub(crate) fn decode_v2_int_key(key: &[u8], width: usize) -> Option<i64> {
    match (width, key) {
        (2, &[b0, b1]) => Some(i64::from((u16::from_be_bytes([b0, b1]) ^ 0x8000) as i16)),
        (4, &[b0, b1, b2, b3]) => Some(i64::from((u32::from_be_bytes([b0, b1, b2, b3]) ^ 0x8000_0000) as i32)),
        (8, &[b0, b1, b2, b3, b4, b5, b6, b7]) => {
            Some((u64::from_be_bytes([b0, b1, b2, b3, b4, b5, b6, b7]) ^ 0x8000_0000_0000_0000) as i64)
        }
        _ => None,
    }
}

/// Iterator over ART key-value pairs
pub struct ArtIterator<'a> {
    /// Stack of nodes to visit (node, key_prefix)
    stack: VecDeque<(&'a ArtNode, Vec<u8>)>,
    /// Pending values to yield (from multi-value leaves or inner nodes)
    pending_values: VecDeque<(Vec<u8>, RowId)>,
}

impl<'a> ArtIterator<'a> {
    fn new(tree: &'a AdaptiveRadixTree) -> Self {
        let mut stack = VecDeque::new();
        if let Some(root) = &tree.root {
            stack.push_back((root, Vec::new()));
        }
        Self {
            stack,
            pending_values: VecDeque::new(),
        }
    }
}

#[allow(clippy::indexing_slicing)] // SAFETY: node child indexing bounded by node type invariants
impl Iterator for ArtIterator<'_> {
    type Item = (Vec<u8>, RowId);

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(item) = self.pending_values.pop_front() {
            return Some(item);
        }

        while let Some((node, key_prefix)) = self.stack.pop_front() {
            match node {
                ArtNode::Leaf(leaf) => {
                    // Fast path: single value (common case for unique indexes)
                    if leaf.values_count() == 1 {
                        return Some((leaf.key.clone(), leaf.value()));
                    }
                    // Multi-value: queue all values
                    for v in leaf.values_iter() {
                        self.pending_values.push_back((leaf.key.clone(), v));
                    }
                    if let Some(item) = self.pending_values.pop_front() {
                        return Some(item);
                    }
                }
                ArtNode::Node4(n) => {
                    let mut node_key = key_prefix.clone();
                    AdaptiveRadixTree::extend_full_node_prefix(node, &mut node_key);

                    if let Some(&value) = n.header.values.first() {
                        if n.header.values.len() == 1 {
                            self.pending_values.push_back((node_key.clone(), value));
                        } else {
                            for &v in &n.header.values {
                                self.pending_values.push_back((node_key.clone(), v));
                            }
                        }
                    }

                    // R4.4: Node4 stores children in insertion order — sort
                    // by key byte so iteration yields ascending key order.
                    let mut children: Vec<_> = n.iter_children().collect();
                    children.sort_unstable_by_key(|(byte, _)| *byte);
                    for (byte, child) in children.into_iter().rev() {
                        let mut child_key = node_key.clone();
                        child_key.push(byte);
                        self.stack.push_front((child, child_key));
                    }

                    if let Some(item) = self.pending_values.pop_front() {
                        return Some(item);
                    }
                }
                ArtNode::Node16(n) => {
                    let mut node_key = key_prefix.clone();
                    AdaptiveRadixTree::extend_full_node_prefix(node, &mut node_key);

                    for &v in &n.header.values {
                        self.pending_values.push_back((node_key.clone(), v));
                    }

                    // R4.4: Node16 stores children in insertion order — sort
                    // by key byte so iteration yields ascending key order.
                    let mut children: Vec<_> = n.iter_children().collect();
                    children.sort_unstable_by_key(|(byte, _)| *byte);
                    for (byte, child) in children.into_iter().rev() {
                        let mut child_key = node_key.clone();
                        child_key.push(byte);
                        self.stack.push_front((child, child_key));
                    }

                    if let Some(item) = self.pending_values.pop_front() {
                        return Some(item);
                    }
                }
                ArtNode::Node48(n) => {
                    let mut node_key = key_prefix.clone();
                    AdaptiveRadixTree::extend_full_node_prefix(node, &mut node_key);

                    for &v in &n.header.values {
                        self.pending_values.push_back((node_key.clone(), v));
                    }

                    let children: Vec<_> = n.iter_children().collect();
                    for (byte, child) in children.into_iter().rev() {
                        let mut child_key = node_key.clone();
                        child_key.push(byte);
                        self.stack.push_front((child, child_key));
                    }

                    if let Some(item) = self.pending_values.pop_front() {
                        return Some(item);
                    }
                }
                ArtNode::Node256(n) => {
                    let mut node_key = key_prefix.clone();
                    AdaptiveRadixTree::extend_full_node_prefix(node, &mut node_key);

                    for &v in &n.header.values {
                        self.pending_values.push_back((node_key.clone(), v));
                    }

                    let children: Vec<_> = n.iter_children().collect();
                    for (byte, child) in children.into_iter().rev() {
                        let mut child_key = node_key.clone();
                        child_key.push(byte);
                        self.stack.push_front((child, child_key));
                    }

                    if let Some(item) = self.pending_values.pop_front() {
                        return Some(item);
                    }
                }
            }
        }
        None
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn leaves_in(node: &ArtNode) -> u64 {
        let children: Vec<&ArtNode> = match node {
            ArtNode::Leaf(_) => return 1,
            ArtNode::Node4(n) => n.iter_children().map(|(_, child)| child).collect(),
            ArtNode::Node16(n) => n.iter_children().map(|(_, child)| child).collect(),
            ArtNode::Node48(n) => n.iter_children().map(|(_, child)| child).collect(),
            ArtNode::Node256(n) => n.iter_children().map(|(_, child)| child).collect(),
        };
        children.into_iter().map(leaves_in).sum()
    }

    /// `leaf_count` says how many leaf nodes the tree has, so it matches a walk of
    /// the tree after every step. A key that is a prefix of another (`a1` of `a10`)
    /// is stored in an inner node's values, in no leaf, in every order of arrival;
    /// removing one used to subtract a leaf that was never counted, and the count
    /// went below zero (seen as a panic in a debug build during a key swap).
    #[test]
    fn the_leaf_count_is_the_leaves_when_a_key_is_a_prefix_of_another() {
        for keys in [
            vec!["a10", "a11", "a1"],
            vec!["a1", "a10", "a11"],
            vec!["a10", "a1", "a11"],
            vec!["abcdefghijklmnop1", "abcdefghijklmnop2", "abc"],
            vec!["a", "ab", "abc", "abcd"],
            vec!["abcd", "abc", "ab", "a"],
        ] {
            for index_type in [ArtIndexType::Unique, ArtIndexType::Manual] {
                let mut tree = AdaptiveRadixTree::new("idx", "t", vec!["k".to_string()], index_type);
                let walked = |tree: &AdaptiveRadixTree| tree.root.as_ref().map_or(0, leaves_in);
                for (row, key) in keys.iter().enumerate() {
                    tree.insert(key.as_bytes(), row as u64).unwrap();
                    assert_eq!(tree.stats().leaf_count, walked(&tree), "{keys:?}: inserted {key}");
                }
                // In both directions, by whole key and by row.
                for (row, key) in keys.iter().enumerate() {
                    assert_eq!(tree.get(key.as_bytes()), Some(row as u64), "{keys:?}");
                    if row % 2 == 0 {
                        assert_eq!(tree.remove(key.as_bytes()).unwrap(), Some(row as u64), "{keys:?}");
                    } else {
                        assert!(tree.remove_value(key.as_bytes(), row as u64).unwrap(), "{keys:?}");
                    }
                    assert_eq!(tree.stats().leaf_count, walked(&tree), "{keys:?}: removed {key}");
                    assert_eq!(tree.get(key.as_bytes()), None, "{keys:?}");
                }
                assert_eq!(tree.stats().leaf_count, 0, "{keys:?}");
            }
        }
    }

    #[test]
    fn test_basic_insert_get() {
        let mut tree = AdaptiveRadixTree::new("test_idx", "test_table", vec!["id".to_string()], ArtIndexType::Manual);

        tree.insert(b"hello", 1).unwrap();
        tree.insert(b"world", 2).unwrap();
        tree.insert(b"helios", 3).unwrap();

        assert_eq!(tree.get(b"hello"), Some(1));
        assert_eq!(tree.get(b"world"), Some(2));
        assert_eq!(tree.get(b"helios"), Some(3));
        assert_eq!(tree.get(b"notfound"), None);
    }

    #[test]
    fn test_primary_key_uniqueness() {
        let mut tree = AdaptiveRadixTree::new("pk_idx", "users", vec!["id".to_string()], ArtIndexType::PrimaryKey);

        tree.insert(b"user1", 1).unwrap();

        // Duplicate should fail
        let result = tree.insert(b"user1", 2);
        assert!(matches!(result, Err(ArtIndexError::DuplicateKey(_))));
    }

    #[test]
    fn test_unique_constraint() {
        let mut tree = AdaptiveRadixTree::new("email_idx", "users", vec!["email".to_string()], ArtIndexType::Unique);

        tree.insert(b"alice@example.com", 1).unwrap();

        // Duplicate should fail
        let result = tree.insert(b"alice@example.com", 2);
        assert!(matches!(result, Err(ArtIndexError::DuplicateKey(_))));

        // Different key should succeed
        tree.insert(b"bob@example.com", 2).unwrap();
    }

    #[test]
    fn test_remove() {
        let mut tree = AdaptiveRadixTree::new("test_idx", "test_table", vec!["id".to_string()], ArtIndexType::Manual);

        tree.insert(b"key1", 1).unwrap();
        tree.insert(b"key2", 2).unwrap();
        tree.insert(b"key3", 3).unwrap();

        assert_eq!(tree.len(), 3);

        let removed = tree.remove(b"key2").unwrap();
        assert_eq!(removed, Some(2));
        assert_eq!(tree.len(), 2);
        assert_eq!(tree.get(b"key2"), None);

        // Remove non-existent key
        let removed = tree.remove(b"notfound").unwrap();
        assert_eq!(removed, None);
    }

    #[test]
    fn test_iteration() {
        let mut tree = AdaptiveRadixTree::new("test_idx", "test_table", vec!["id".to_string()], ArtIndexType::Manual);

        tree.insert(b"c", 3).unwrap();
        tree.insert(b"a", 1).unwrap();
        tree.insert(b"b", 2).unwrap();

        let mut results: Vec<_> = tree.iter().collect();
        results.sort_by_key(|(k, _)| k.clone());

        assert_eq!(results.len(), 3);
        assert_eq!(results[0], (b"a".to_vec(), 1));
        assert_eq!(results[1], (b"b".to_vec(), 2));
        assert_eq!(results[2], (b"c".to_vec(), 3));
    }

    #[test]
    fn test_prefix_scan() {
        let mut tree = AdaptiveRadixTree::new("test_idx", "test_table", vec!["path".to_string()], ArtIndexType::Manual);

        tree.insert(b"/users/alice", 1).unwrap();
        tree.insert(b"/users/bob", 2).unwrap();
        tree.insert(b"/posts/1", 3).unwrap();
        tree.insert(b"/posts/2", 4).unwrap();

        let users: Vec<_> = tree.prefix_scan(b"/users/").collect();
        assert_eq!(users.len(), 2);

        let posts: Vec<_> = tree.prefix_scan(b"/posts/").collect();
        assert_eq!(posts.len(), 2);
    }

    #[test]
    fn test_range_scan() {
        let mut tree = AdaptiveRadixTree::new("test_idx", "test_table", vec!["id".to_string()], ArtIndexType::Manual);

        tree.insert(b"a", 1).unwrap();
        tree.insert(b"b", 2).unwrap();
        tree.insert(b"c", 3).unwrap();
        tree.insert(b"d", 4).unwrap();
        tree.insert(b"e", 5).unwrap();

        let range: Vec<_> = tree.range(b"b", b"e").collect();
        assert_eq!(range.len(), 3); // b, c, d
    }

    #[test]
    fn test_many_keys() {
        let mut tree = AdaptiveRadixTree::new("test_idx", "test_table", vec!["id".to_string()], ArtIndexType::Manual);

        // Insert 1000 keys
        for i in 0..1000u64 {
            let key = format!("key_{:06}", i);
            tree.insert(key.as_bytes(), i).unwrap();
        }

        assert_eq!(tree.len(), 1000);

        // Verify all keys exist
        for i in 0..1000u64 {
            let key = format!("key_{:06}", i);
            assert_eq!(tree.get(key.as_bytes()), Some(i));
        }
    }

    #[test]
    fn test_node_growth() {
        let mut tree = AdaptiveRadixTree::new("test_idx", "test_table", vec!["id".to_string()], ArtIndexType::Manual);

        // Insert enough keys to trigger node growth
        // Start with single character keys to force growth
        for i in 0..100u8 {
            let key = [i];
            tree.insert(&key, i as u64).unwrap();
        }

        assert_eq!(tree.len(), 100);
        assert!(tree.stats().node256_count > 0 || tree.stats().node48_count > 0);
    }

    #[test]
    fn test_prefix_key() {
        // Test case where one key is a prefix of another
        let mut tree = AdaptiveRadixTree::new("test_idx", "test_table", vec!["path".to_string()], ArtIndexType::Manual);

        // Insert longer key first
        tree.insert(b"/users/admin", 1).unwrap();
        // Insert prefix key (shorter)
        tree.insert(b"/users", 2).unwrap();
        // Insert even shorter prefix
        tree.insert(b"/", 3).unwrap();

        // All keys should be retrievable
        assert_eq!(tree.get(b"/users/admin"), Some(1));
        assert_eq!(tree.get(b"/users"), Some(2));
        assert_eq!(tree.get(b"/"), Some(3));
        assert_eq!(tree.len(), 3);

        // Iterate should return all values
        let items: Vec<_> = tree.iter().collect();
        assert_eq!(items.len(), 3);

        // Remove prefix key
        assert_eq!(tree.remove(b"/users").unwrap(), Some(2));
        assert_eq!(tree.get(b"/users"), None);
        assert_eq!(tree.get(b"/users/admin"), Some(1)); // Longer key still works
    }

    #[test]
    fn test_prefix_key_reverse_order() {
        // Test inserting prefix first, then longer key
        let mut tree = AdaptiveRadixTree::new("test_idx", "test_table", vec!["path".to_string()], ArtIndexType::Manual);

        tree.insert(b"/api", 1).unwrap();
        tree.insert(b"/api/v1", 2).unwrap();
        tree.insert(b"/api/v1/users", 3).unwrap();

        assert_eq!(tree.get(b"/api"), Some(1));
        assert_eq!(tree.get(b"/api/v1"), Some(2));
        assert_eq!(tree.get(b"/api/v1/users"), Some(3));
        assert_eq!(tree.len(), 3);
    }

    #[test]
    fn test_multi_value_insert() {
        // Non-unique (Manual) index should support multiple row_ids per key
        let mut tree = AdaptiveRadixTree::new("idx", "orders", vec!["user_id".to_string()], ArtIndexType::Manual);

        // Insert same key with different row_ids
        tree.insert(b"user42", 100).unwrap();
        tree.insert(b"user42", 200).unwrap();
        tree.insert(b"user42", 300).unwrap();

        // get() returns first value
        assert_eq!(tree.get(b"user42"), Some(100));

        // get_all() returns all values
        let all = tree.get_all(b"user42");
        assert_eq!(all.len(), 3);
        assert!(all.contains(&100));
        assert!(all.contains(&200));
        assert!(all.contains(&300));

        // len() counts total entries
        assert_eq!(tree.len(), 3);
    }

    #[test]
    fn test_multi_value_remove_specific() {
        let mut tree = AdaptiveRadixTree::new("idx", "orders", vec!["user_id".to_string()], ArtIndexType::Manual);

        tree.insert(b"user42", 100).unwrap();
        tree.insert(b"user42", 200).unwrap();
        tree.insert(b"user42", 300).unwrap();

        // Remove specific row_id
        assert!(tree.remove_value(b"user42", 200).unwrap());

        let all = tree.get_all(b"user42");
        assert_eq!(all.len(), 2);
        assert!(all.contains(&100));
        assert!(!all.contains(&200));
        assert!(all.contains(&300));
        assert_eq!(tree.len(), 2);

        // Remove non-existent row_id
        assert!(!tree.remove_value(b"user42", 999).unwrap());

        // Remove remaining values
        assert!(tree.remove_value(b"user42", 100).unwrap());
        assert!(tree.remove_value(b"user42", 300).unwrap());

        assert_eq!(tree.get(b"user42"), None);
        assert_eq!(tree.len(), 0);
    }

    #[test]
    fn test_multi_value_iteration() {
        let mut tree = AdaptiveRadixTree::new("idx", "orders", vec!["user_id".to_string()], ArtIndexType::Manual);

        tree.insert(b"key_a", 1).unwrap();
        tree.insert(b"key_a", 2).unwrap();
        tree.insert(b"key_b", 3).unwrap();
        tree.insert(b"key_b", 4).unwrap();
        tree.insert(b"key_b", 5).unwrap();

        let results: Vec<_> = tree.iter().collect();
        assert_eq!(results.len(), 5);

        // All key_a values present
        let key_a_vals: Vec<_> = results.iter().filter(|(k, _)| k == b"key_a").map(|(_, v)| *v).collect();
        assert_eq!(key_a_vals.len(), 2);
        assert!(key_a_vals.contains(&1));
        assert!(key_a_vals.contains(&2));

        // All key_b values present
        let key_b_vals: Vec<_> = results.iter().filter(|(k, _)| k == b"key_b").map(|(_, v)| *v).collect();
        assert_eq!(key_b_vals.len(), 3);
    }

    #[test]
    fn test_multi_value_fk_index() {
        // Simulate FK index behavior
        let mut tree = AdaptiveRadixTree::new("idx", "orders", vec!["user_id".to_string()], ArtIndexType::ForeignKey);

        // Multiple orders for same user
        tree.insert(b"\x00\x00\x00\x2a", 1).unwrap(); // user_id=42, row 1
        tree.insert(b"\x00\x00\x00\x2a", 2).unwrap(); // user_id=42, row 2
        tree.insert(b"\x00\x00\x00\x2a", 3).unwrap(); // user_id=42, row 3
        tree.insert(b"\x00\x00\x00\x01", 4).unwrap(); // user_id=1, row 4

        // All 4 entries stored
        assert_eq!(tree.len(), 4);

        // Lookup by key
        let user42_orders = tree.get_all(b"\x00\x00\x00\x2a");
        assert_eq!(user42_orders.len(), 3);

        let user1_orders = tree.get_all(b"\x00\x00\x00\x01");
        assert_eq!(user1_orders.len(), 1);

        // Remove specific order
        tree.remove_value(b"\x00\x00\x00\x2a", 2).unwrap();
        let user42_orders = tree.get_all(b"\x00\x00\x00\x2a");
        assert_eq!(user42_orders.len(), 2);
        assert_eq!(tree.len(), 3);
    }

    /// A key that is a prefix of other keys keeps its row ids in the inner node
    /// where it ends. Growing that node (4 -> 16 -> 48 -> 256 children) and
    /// shrinking it back used to drop them: the key was no longer found, and a
    /// PRIMARY KEY / UNIQUE index accepted it a second time.
    #[test]
    fn prefix_key_survives_every_node_resize() {
        // 94 one-byte extensions take the node holding `k-1` through every size.
        let suffixes: Vec<u8> = (b'!'..=b'~').collect();
        for index_type in [ArtIndexType::PrimaryKey, ArtIndexType::Unique, ArtIndexType::Manual] {
            let mut tree = AdaptiveRadixTree::new("t_k", "t", vec!["k".to_string()], index_type);
            tree.insert(b"k-1", 1).unwrap();
            for (i, s) in suffixes.iter().enumerate() {
                tree.insert(&[b'k', b'-', b'1', *s], 100 + i as RowId).unwrap();
                assert_eq!(
                    tree.get(b"k-1"),
                    Some(1),
                    "{index_type:?}: lost after {} extensions",
                    i + 1
                );
            }
            if index_type != ArtIndexType::Manual {
                assert!(
                    matches!(tree.insert(b"k-1", 2), Err(ArtIndexError::DuplicateKey(_))),
                    "{index_type:?}: duplicate accepted"
                );
            }
            for (i, s) in suffixes.iter().enumerate() {
                assert_eq!(tree.remove(&[b'k', b'-', b'1', *s]).unwrap(), Some(100 + i as RowId));
                assert_eq!(
                    tree.get(b"k-1"),
                    Some(1),
                    "{index_type:?}: lost after {} removals",
                    i + 1
                );
            }
            assert_eq!(tree.len(), 1);
        }
    }

    fn assert_node_statistics(tree: &AdaptiveRadixTree) {
        fn count(node: &ArtNode, totals: &mut [u64; 5]) {
            let children: Vec<&ArtNode> = match node {
                ArtNode::Node4(n) => {
                    totals[0] += 1;
                    n.iter_children().map(|(_, child)| child).collect()
                }
                ArtNode::Node16(n) => {
                    totals[1] += 1;
                    n.iter_children().map(|(_, child)| child).collect()
                }
                ArtNode::Node48(n) => {
                    totals[2] += 1;
                    n.iter_children().map(|(_, child)| child).collect()
                }
                ArtNode::Node256(n) => {
                    totals[3] += 1;
                    n.iter_children().map(|(_, child)| child).collect()
                }
                ArtNode::Leaf(_) => {
                    totals[4] += 1;
                    return;
                }
            };
            for child in children {
                count(child, totals);
            }
        }
        let mut totals = [0; 5];
        if let Some(root) = &tree.root {
            count(root, &mut totals);
        }
        let stats = tree.stats();
        assert_eq!(
            totals,
            [
                stats.node4_count,
                stats.node16_count,
                stats.node48_count,
                stats.node256_count,
                stats.leaf_count
            ]
        );
        assert_eq!(stats.key_count, tree.len());
        assert_eq!(tree.iter().count() as u64, tree.len());
    }

    /// Every key here continues the one before, which makes one level of the tree
    /// for each. Inserting, looking up, scanning, removing and dropping such a
    /// tree must not need stack for its levels.
    #[test]
    fn keys_that_continue_each_other_need_no_stack() {
        const KEYS: usize = 3_000;
        std::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(|| {
                let text = vec![b'a'; KEYS];
                for index_type in [ArtIndexType::Unique, ArtIndexType::Manual] {
                    let mut tree = AdaptiveRadixTree::new("idx", "t", vec!["k".to_string()], index_type);
                    for len in 1..=KEYS {
                        tree.insert(&text[..len], len as RowId).unwrap();
                    }
                    assert_eq!(tree.len(), KEYS as u64);
                    assert_eq!(tree.stats().leaf_count, 1);
                    assert_eq!(tree.stats().node4_count, KEYS as u64 - 1);
                    assert_eq!(tree.get(&text), Some(KEYS as RowId));
                    assert_eq!(tree.get_all(&text[..KEYS / 2]), vec![KEYS as RowId / 2]);
                    assert_eq!(tree.range_scan_row_ids(None, None, true, None).len(), KEYS);
                    // The longest by key and by row id, then one from the middle.
                    assert_eq!(tree.remove(&text).unwrap(), Some(KEYS as RowId));
                    assert!(tree.remove_value(&text[..KEYS - 1], KEYS as RowId - 1).unwrap());
                    assert_eq!(tree.remove(&text[..KEYS / 2]).unwrap(), Some(KEYS as RowId / 2));
                    assert_eq!(tree.get(&text[..KEYS / 2]), None);
                    assert_eq!(tree.get(&text[..KEYS - 2]), Some(KEYS as RowId - 2));
                    assert_eq!(tree.len(), KEYS as u64 - 3);
                    drop(tree);
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// The tree against an ordered map over keys that share prefixes of every
    /// length, are prefixes of each other, and come and go in mixed order.
    #[test]
    fn mixed_inserts_and_removals_match_an_ordered_map() {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        let mut tree = AdaptiveRadixTree::new("idx", "t", vec!["k".to_string()], ArtIndexType::Manual);
        let mut expected: std::collections::BTreeMap<Vec<u8>, Vec<RowId>> = std::collections::BTreeMap::new();
        for step in 0..6_000u64 {
            let mut key = b"a-prefix-longer-than-a-header"[..next(30) as usize].to_vec();
            for _ in 0..next(3) {
                key.push(next(60) as u8);
            }
            match next(5) {
                0..=2 => {
                    tree.insert(&key, step).unwrap();
                    expected.entry(key.clone()).or_default().push(step);
                }
                3 => {
                    let gone = expected.remove(&key).unwrap_or_default();
                    let first = tree.remove(&key).unwrap();
                    assert_eq!(first.is_some(), !gone.is_empty(), "step {step}");
                    if let Some(row_id) = first {
                        assert!(gone.contains(&row_id), "step {step}");
                    }
                }
                _ => {
                    let row_id = expected.get(&key).and_then(|rows| rows.last().copied());
                    assert_eq!(
                        tree.remove_value(&key, row_id.unwrap_or(step)).unwrap(),
                        row_id.is_some(),
                        "step {step}"
                    );
                    if let Some(rows) = expected.get_mut(&key) {
                        rows.pop();
                        if rows.is_empty() {
                            expected.remove(&key);
                        }
                    }
                }
            }
            let mut found = tree.get_all(&key);
            found.sort_unstable();
            assert_eq!(found, expected.get(&key).cloned().unwrap_or_default(), "step {step}");
            if step % 100 == 0 {
                assert_node_statistics(&tree);
            }
        }
        assert_node_statistics(&tree);
        for (key, rows) in &expected {
            let mut found = tree.get_all(key);
            found.sort_unstable();
            assert_eq!(&found, rows, "{key:?}");
        }
        for key in expected.keys() {
            assert!(tree.remove(key).unwrap().is_some(), "{key:?}");
        }
        assert!(tree.root.is_none());
        assert_node_statistics(&tree);
    }

    /// Insert, get, remove and every way to go over the keys, against an ordered map:
    /// keys from two letters behind a few long beginnings, so that most of them
    /// continue others and long runs are shared, and nodes of every size.
    #[test]
    fn prefix_heavy_keys_match_an_ordered_map_in_every_operation() {
        const BEGINNINGS: [&[u8]; 4] = [
            b"",
            b"https://example.org/catalogue/",
            b"https://example.org/catalogue/items/2026/",
            b"\0\0\0\0\0\0\0\0\0\0\0\0",
        ];
        for (seed, index_type) in [
            (0x9E37_79B9_7F4A_7C15_u64, ArtIndexType::PrimaryKey),
            (0xD1B5_4A32_D192_ED03_u64, ArtIndexType::Unique),
            (0x94D0_49BB_1331_11EB_u64, ArtIndexType::Manual),
        ] {
            let mut state = seed;
            let mut next = |below: usize| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state % below as u64) as usize
            };
            let mut tree = AdaptiveRadixTree::new("idx", "t", vec!["k".to_string()], index_type);
            let mut expected: std::collections::BTreeMap<Vec<u8>, RowId> = std::collections::BTreeMap::new();
            for step in 0..12_000usize {
                // Grow for a while, then shrink, so that nodes change in both directions.
                let grow = (step / 2_000) % 2 == 0;
                let mut key = BEGINNINGS[next(BEGINNINGS.len())].to_vec();
                if next(4) == 0 {
                    // One of many children of the same node.
                    key.push(next(256) as u8);
                }
                for _ in 0..next(12) {
                    key.push(b"ab"[next(2)]);
                }
                // Mostly a key that is there, when one is to be removed.
                if !grow && next(4) != 0 {
                    if let Some((there, _)) = expected.range(key.clone()..).next() {
                        key = there.clone();
                    }
                }
                if key.is_empty() && index_type == ArtIndexType::PrimaryKey {
                    key.push(b'a');
                }
                let row_id = step as RowId + 1;
                let inserts_of_ten = if grow { 8 } else { 2 };
                if next(10) < inserts_of_ten {
                    if expected.contains_key(&key) {
                        if index_type != ArtIndexType::Manual {
                            assert!(
                                matches!(tree.insert(&key, row_id), Err(ArtIndexError::DuplicateKey(_))),
                                "step {step}"
                            );
                        }
                    } else {
                        tree.insert(&key, row_id).unwrap();
                        expected.insert(key.clone(), row_id);
                    }
                } else if next(2) == 0 {
                    assert_eq!(tree.remove(&key).unwrap(), expected.remove(&key), "step {step}");
                } else {
                    let there = expected.get(&key).copied();
                    assert!(!tree.remove_value(&key, RowId::MAX).unwrap(), "step {step}");
                    assert_eq!(
                        tree.remove_value(&key, there.unwrap_or(row_id)).unwrap(),
                        there.is_some(),
                        "step {step}"
                    );
                    expected.remove(&key);
                }
                assert_eq!(tree.get(&key), expected.get(&key).copied(), "step {step}");
                assert_eq!(tree.len(), expected.len() as u64, "step {step}");

                if step % 250 == 249 {
                    assert_node_statistics(&tree);
                    let all: Vec<(Vec<u8>, RowId)> = expected.iter().map(|(key, id)| (key.clone(), *id)).collect();
                    assert_eq!(tree.iter().collect::<Vec<_>>(), all, "step {step}");
                    assert_eq!(tree.range_scan(None, None, None), all, "step {step}");
                    let mut ids: Vec<RowId> = all.iter().map(|(_, id)| *id).collect();
                    assert_eq!(tree.range_scan_row_ids(None, None, true, None), ids, "step {step}");
                    ids.reverse();
                    assert_eq!(tree.range_scan_row_ids(None, None, false, None), ids, "step {step}");
                    let from = BEGINNINGS[2];
                    let to = key.as_slice().max(from);
                    let part: Vec<(Vec<u8>, RowId)> = expected
                        .range(from.to_vec()..to.to_vec())
                        .map(|(key, id)| (key.clone(), *id))
                        .collect();
                    assert_eq!(tree.range(from, to).collect::<Vec<_>>(), part, "step {step}");
                    for (key, id) in &expected {
                        assert_eq!(tree.get(key), Some(*id), "step {step}: {key:?}");
                    }
                }
            }
            for (key, id) in std::mem::take(&mut expected) {
                assert_eq!(tree.remove(&key).unwrap(), Some(id), "{key:?}");
            }
            assert!(tree.root.is_none());
            assert_node_statistics(&tree);
        }
    }

    #[test]
    fn test_delete_all_long_prefix_unique_keys_then_reinsert() {
        for index_type in [ArtIndexType::PrimaryKey, ArtIndexType::Unique] {
            let mut tree = AdaptiveRadixTree::new("id", "draft", vec!["id".into()], index_type);
            let keys = [
                b"d8810000-0000-4000-8000-000000000010",
                b"d8810000-0000-4000-8000-000000000011",
            ];
            for (i, key) in keys.iter().enumerate() {
                tree.insert(*key, i as RowId + 1).unwrap();
            }
            for (i, key) in keys.iter().enumerate() {
                assert_eq!(tree.remove(*key).unwrap(), Some(i as RowId + 1));
                assert_node_statistics(&tree);
            }
            assert!(tree.root.is_none());
            assert!(tree.is_empty());
            tree.insert(b"a-new-random-id", 3).unwrap();
            assert_eq!(tree.get(b"a-new-random-id"), Some(3));
            assert!(matches!(
                tree.insert(b"a-new-random-id", 4),
                Err(ArtIndexError::DuplicateKey(_))
            ));
            assert_node_statistics(&tree);
        }
    }

    #[test]
    fn test_delete_all_long_prefix_multi_values_then_reinsert() {
        for index_type in [ArtIndexType::Manual, ArtIndexType::ForeignKey] {
            let mut tree = AdaptiveRadixTree::new("recipient", "draft", vec!["recipientId".into()], index_type);
            let keys = [b"envelope-shared-prefix-012345-a", b"envelope-shared-prefix-012345-b"];
            for (i, key) in keys.iter().enumerate() {
                tree.insert(*key, i as RowId * 10).unwrap();
                tree.insert(*key, i as RowId * 10 + 1).unwrap();
            }
            assert!(!tree.remove_value(keys[0], 999).unwrap());
            for (i, key) in keys.iter().enumerate() {
                assert!(tree.remove_value(*key, i as RowId * 10).unwrap());
                assert_eq!(tree.get_all(*key), vec![i as RowId * 10 + 1]);
                assert!(tree.remove_value(*key, i as RowId * 10 + 1).unwrap());
                assert_node_statistics(&tree);
            }
            assert!(tree.root.is_none());
            tree.insert(b"different-envelope-and-recipient", 50).unwrap();
            tree.insert(b"different-envelope-and-recipient", 51).unwrap();
            assert_eq!(tree.get_all(b"different-envelope-and-recipient"), vec![50, 51]);
            assert_node_statistics(&tree);
        }
    }

    #[test]
    fn test_empty_long_prefix_subtree_is_pruned_without_losing_sibling() {
        for remove_specific in [false, true] {
            let mut tree = AdaptiveRadixTree::new("id", "draft", vec!["id".into()], ArtIndexType::Manual);
            let keys = [b"a-long-shared-subtree-prefix-0", b"a-long-shared-subtree-prefix-1"];
            tree.insert(b"unrelated-survivor", 99).unwrap();
            for (i, key) in keys.iter().enumerate() {
                tree.insert(*key, i as RowId).unwrap();
            }
            for (i, key) in keys.iter().enumerate() {
                if remove_specific {
                    assert!(tree.remove_value(*key, i as RowId).unwrap());
                } else {
                    assert_eq!(tree.remove(*key).unwrap(), Some(i as RowId));
                }
                assert_eq!(tree.get(b"unrelated-survivor"), Some(99));
                assert_node_statistics(&tree);
            }
            tree.insert(b"a-long-shared-subtree-replacement", 100).unwrap();
            assert_eq!(tree.get(b"a-long-shared-subtree-replacement"), Some(100));
            assert_eq!(tree.get(b"unrelated-survivor"), Some(99));
            assert_eq!(tree.len(), 2);
            assert_node_statistics(&tree);
        }
    }

    #[test]
    fn test_childless_long_prefix_terminal_values_become_full_key_leaf() {
        for remove_specific in [false, true] {
            let mut tree = AdaptiveRadixTree::new("path", "draft", vec!["path".into()], ArtIndexType::Manual);
            let prefix = b"long-terminal-key-over-header-capacity";
            let child = b"long-terminal-key-over-header-capacity/child";
            tree.insert(prefix, 1).unwrap();
            tree.insert(prefix, 2).unwrap();
            tree.insert(child, 3).unwrap();
            assert_node_statistics(&tree);
            if remove_specific {
                assert!(tree.remove_value(child, 3).unwrap());
            } else {
                assert_eq!(tree.remove(child).unwrap(), Some(3));
            }
            assert!(matches!(tree.root, Some(ArtNode::Leaf(_))));
            assert_eq!(tree.get_all(prefix), vec![1, 2]);
            assert_eq!(
                tree.iter().collect::<Vec<_>>(),
                vec![(prefix.to_vec(), 1), (prefix.to_vec(), 2)]
            );
            assert_node_statistics(&tree);
            tree.insert(b"long-terminal-key-over-header-different", 4).unwrap();
            assert_eq!(tree.get_all(prefix), vec![1, 2]);
            assert_eq!(tree.get(b"long-terminal-key-over-header-different"), Some(4));
            assert_node_statistics(&tree);
        }
    }

    #[test]
    fn test_terminal_value_removal_keeps_children_and_correct_counts() {
        for remove_specific in [false, true] {
            let mut tree = AdaptiveRadixTree::new("path", "draft", vec!["path".into()], ArtIndexType::Manual);
            let prefix = b"long-terminal-key-over-header-capacity";
            let child = b"long-terminal-key-over-header-capacity/child";
            tree.insert(prefix, 1).unwrap();
            tree.insert(prefix, 2).unwrap();
            tree.insert(child, 3).unwrap();
            if remove_specific {
                assert!(tree.remove_value(prefix, 1).unwrap());
                assert_eq!(tree.get_all(prefix), vec![2]);
                assert!(tree.remove_value(prefix, 2).unwrap());
            } else {
                assert_eq!(tree.remove(prefix).unwrap(), Some(1));
            }
            assert_eq!(tree.get_all(prefix), Vec::<RowId>::new());
            assert_eq!(tree.get(child), Some(3));
            assert_node_statistics(&tree);
            if remove_specific {
                assert!(tree.remove_value(child, 3).unwrap());
            } else {
                assert_eq!(tree.remove(child).unwrap(), Some(3));
            }
            assert!(tree.root.is_none());
            assert_node_statistics(&tree);
        }
    }

    #[test]
    fn test_repeated_clear_reinsert_after_every_node_size() {
        for remove_specific in [false, true] {
            let mut tree = AdaptiveRadixTree::new("id", "draft", vec!["id".into()], ArtIndexType::Manual);
            for round in 0..3 {
                let keys: Vec<_> = (0..100u8)
                    .map(|n| [b"shared-compressed-prefix-".as_slice(), &[n]].concat())
                    .collect();
                for (i, key) in keys.iter().enumerate() {
                    tree.insert(key, i as RowId).unwrap();
                }
                assert_node_statistics(&tree);
                for (i, key) in keys.iter().enumerate() {
                    if remove_specific {
                        assert!(tree.remove_value(key, i as RowId).unwrap());
                    } else {
                        assert_eq!(tree.remove(key).unwrap(), Some(i as RowId));
                    }
                    assert_node_statistics(&tree);
                }
                assert!(tree.root.is_none(), "round {round}");
                tree.insert(b"different-key-after-clear", 999).unwrap();
                assert_eq!(tree.get(b"different-key-after-clear"), Some(999));
                assert_eq!(tree.remove(b"different-key-after-clear").unwrap(), Some(999));
                assert_node_statistics(&tree);
            }
        }
    }

    fn int_key(v: i32) -> [u8; 4] {
        ((v as u32) ^ 0x8000_0000).to_be_bytes()
    }

    /// The index of `id INT PRIMARY KEY` over `(id, row id)` pairs.
    fn int_pk(rows: impl IntoIterator<Item = (i32, RowId)>) -> AdaptiveRadixTree {
        let mut tree = AdaptiveRadixTree::new("t_pkey", "t", vec!["id".into()], ArtIndexType::PrimaryKey);
        for (id, row_id) in rows {
            tree.insert(&int_key(id), row_id).unwrap();
        }
        tree
    }

    /// A point lookup, by the map when there is one and by the tree otherwise.
    fn look_up(tree: &AdaptiveRadixTree, id: i32) -> Option<RowId> {
        match tree.lookup_or_build_dense_int_map() {
            Some((_, map)) => map.get(i64::from(id)),
            None => tree.get(&int_key(id)),
        }
    }

    fn range_row_ids(tree: &AdaptiveRadixTree, lo: i32, hi: i32) -> Vec<RowId> {
        match tree
            .resolve_pk_int_range_row_ids(Some(&int_key(lo)), Some(&int_key(hi)))
            .unwrap()
        {
            PkIntRangeRowIds::Empty => Vec::new(),
            PkIntRangeRowIds::Contiguous {
                start_row_id,
                end_row_id,
            } => (start_row_id..=end_row_id).collect(),
            PkIntRangeRowIds::DenseMapSlice {
                map,
                start_idx,
                end_idx,
                ..
            } => map.row_ids[start_idx..=end_idx]
                .iter()
                .copied()
                .filter(|&r| r != 0)
                .collect(),
            PkIntRangeRowIds::RowIds(ids) => ids,
        }
    }

    /// The rows a Top-K over `lo..=hi` looks at, with the caller's fallback when there is no map.
    fn topk_row_ids(tree: &AdaptiveRadixTree, lo: i32, hi: i32) -> Vec<RowId> {
        let (lo, hi) = (int_key(lo), int_key(hi));
        let (lower, upper) = (Some((lo.as_slice(), true)), Some((hi.as_slice(), true)));
        match tree.try_resolve_dense_pk_int_range_for_topk(lower, upper) {
            Some(DensePkIntRangeForTopK::Empty) => Vec::new(),
            Some(DensePkIntRangeForTopK::Affine {
                start_row_id, count, ..
            }) => (start_row_id..start_row_id + count as u64).collect(),
            Some(DensePkIntRangeForTopK::Mapped {
                map,
                start_idx,
                end_idx,
                ..
            }) => map.row_ids[start_idx..=end_idx]
                .iter()
                .copied()
                .filter(|&r| r != 0)
                .collect(),
            None => tree.range_scan_row_ids(lower, upper, true, None),
        }
    }

    /// 95 % lookups, 5 % appends: the map cannot live long enough to pay for itself, so
    /// whatever the table size, at most the first one is built.
    #[test]
    fn lookups_between_appends_do_not_rebuild_the_dense_map() {
        for (rows, step) in [(20_000, 1), (20_000, 2), (100_000, 2)] {
            let mut tree = int_pk((1..=rows).map(|i| (i * step, i as RowId)));
            dense_map_work::take();
            for round in 1..=300 {
                let i = rows + round;
                tree.insert(&int_key(i * step), i as RowId).unwrap();
                for n in 0..19 {
                    let j = 1 + (round * 7_919 + n * 104_729) % i;
                    assert_eq!(look_up(&tree, j * step), Some(j as RowId));
                }
            }
            let (walks, _) = dense_map_work::take();
            assert!(walks <= 2, "{rows} rows, step {step}: {walks} walks for 300 appends");
        }
    }

    /// Keys too far apart for a map never get one, and finding that out takes no walk.
    #[test]
    fn sparse_keys_cost_no_walk() {
        let mut tree = int_pk((1..=20_000).map(|i| (i * 1_000, i as RowId)));
        dense_map_work::take();
        for round in 1..=50 {
            let i = 20_000 + round;
            tree.insert(&int_key(i * 1_000), i as RowId).unwrap();
            for n in 0..40 {
                let j = 1 + (round * 7_919 + n * 104_729) % i;
                assert_eq!(look_up(&tree, j * 1_000), Some(j as RowId));
            }
            assert_eq!(range_row_ids(&tree, 1_000, 5_500), vec![1, 2, 3, 4, 5]);
            assert_eq!(topk_row_ids(&tree, 1_500, 3_000), vec![2, 3]);
            let page = tree.range_scan_row_ids_offset_limit(None, None, true, 50, 2);
            assert_eq!(page, vec![51, 52]);
        }
        assert_eq!(dense_map_work::take(), (0, 0));
    }

    /// Keys of mixed length show only in a walk that they have no map. That holds for the
    /// next writes too, until about half of the keys may be others.
    #[test]
    fn keys_found_unsuitable_by_a_walk_are_not_walked_after_every_write() {
        let mut tree = AdaptiveRadixTree::new("t_pkey", "t", vec!["code".into()], ArtIndexType::PrimaryKey);
        // Between the first and the last key, and the others with gaps: the two ends of the
        // tree do not give it away.
        tree.insert(b"CCCC", 1).unwrap();
        for i in 0..2_000_u16 {
            tree.insert(&(0x4100 + i * 2).to_be_bytes(), RowId::from(i) + 2)
                .unwrap();
        }
        dense_map_work::take();
        for i in 2_000..2_900_u16 {
            tree.insert(&(0x4100 + i * 2).to_be_bytes(), RowId::from(i) + 2)
                .unwrap();
            for _ in 0..40 {
                assert!(tree.lookup_or_build_dense_int_map().is_none());
            }
            assert_eq!(tree.range_scan_row_ids(None, None, true, Some(2)), vec![2, 3]);
        }
        let (walks, _) = dense_map_work::take();
        assert_eq!(walks, 1);

        tree.remove(b"CCCC").unwrap();
        for i in 2_900..6_000_u16 {
            tree.insert(&(0x4100 + i * 2).to_be_bytes(), RowId::from(i) + 2)
                .unwrap();
        }
        assert!((0..200).any(|_| tree.lookup_or_build_dense_int_map().is_some()));
    }

    /// While one reader builds the map the others read the tree. They neither wait nor
    /// build one of their own.
    #[test]
    fn readers_use_the_tree_while_another_builds_the_map() {
        let mut tree = int_pk((1..=2_000).map(|i| (i, i as RowId)));
        let epoch = tree.mutation_epoch.load(Ordering::Acquire);
        *tree.dense_row_map.write() = DenseMapCacheState::Building { epoch };
        dense_map_work::take();
        for i in 1..=2_000 {
            assert_eq!(look_up(&tree, i), Some(i as RowId));
        }
        assert_eq!(range_row_ids(&tree, 5, 9), vec![5, 6, 7, 8, 9]);
        assert_eq!(dense_map_work::take(), (0, 0));
        // A builder that never finished holds up nobody after the next write.
        tree.insert(&int_key(2_001), 2_001).unwrap();
        assert!((0..100).any(|_| tree.lookup_or_build_dense_int_map().is_some()));
    }

    /// One range, Top-K or deep OFFSET query after each write reads its rows from the
    /// tree: a map for that one query would cost a walk of the whole table.
    #[test]
    fn one_ordered_query_after_each_write_does_not_rebuild_the_dense_map() {
        type Query = fn(&AdaptiveRadixTree, i32) -> Vec<RowId>;
        let queries: [(&str, Query); 5] = [
            ("range", |tree, _| range_row_ids(tree, 101, 110)),
            ("wide range", |tree, rows| range_row_ids(tree, 1, rows)),
            ("top-k", |tree, _| topk_row_ids(tree, 101, 110)),
            ("offset", |tree, _| {
                tree.range_scan_row_ids_offset_limit(None, None, true, 100, 10)
            }),
            ("deep offset", |tree, rows| {
                tree.range_scan_row_ids_offset_limit(None, None, true, rows as usize - 10, 10)
            }),
        ];
        for (name, query) in queries {
            let mut tree = int_pk((1..=20_000).map(|i| (i, i as RowId)));
            dense_map_work::take();
            for i in 20_001..=20_100 {
                tree.insert(&int_key(i), i as RowId).unwrap();
                let got = query(&tree, i);
                let want: Vec<RowId> = match name {
                    "wide range" => (1..=i as RowId).collect(),
                    "deep offset" => (i as RowId - 9..=i as RowId).collect(),
                    _ => (101..=110).collect(),
                };
                assert_eq!(got, want, "{name}");
            }
            let (walks, _) = dense_map_work::take();
            assert!(walks <= 2, "{name}: {walks} walks for 100 writes");
        }
    }

    /// A table nobody writes to has its map after 16 lookups, or at the first ordered
    /// query, and keeps it.
    #[test]
    fn a_table_that_is_only_read_gets_its_map_at_once() {
        for rows in [1_000, 20_000] {
            let tree = int_pk((1..=rows).map(|i| (i, i as RowId)));
            dense_map_work::take();
            for _ in 0..15 {
                assert!(tree.lookup_or_build_dense_int_map().is_none());
            }
            assert!(tree.lookup_or_build_dense_int_map().is_some());
            for i in 1..=rows {
                assert_eq!(look_up(&tree, i), Some(i as RowId));
            }
            assert_eq!(dense_map_work::take(), (1, rows as u64), "{rows} rows");

            for first_query in 0..3 {
                let tree = int_pk((1..=rows).map(|i| (i, i as RowId)));
                dense_map_work::take();
                for _ in 0..100 {
                    match first_query {
                        0 => assert!(matches!(
                            tree.resolve_pk_int_range_row_ids(Some(&int_key(5)), Some(&int_key(9))),
                            Some(PkIntRangeRowIds::Contiguous {
                                start_row_id: 5,
                                end_row_id: 9
                            })
                        )),
                        1 => assert!(matches!(
                            tree.try_resolve_dense_pk_int_range_for_topk(None, None),
                            Some(DensePkIntRangeForTopK::Affine { .. })
                        )),
                        _ => assert_eq!(
                            tree.range_scan_row_ids_offset_limit(None, None, true, 900, 2),
                            vec![901, 902]
                        ),
                    }
                }
                assert_eq!(
                    dense_map_work::take(),
                    (1, rows as u64),
                    "{rows} rows, query {first_query}"
                );
            }
        }
    }

    /// A map that a write made useless is not kept until the next one is due, which may be
    /// never. A map in use stays.
    #[test]
    fn an_outdated_dense_map_does_not_stay_in_memory() {
        let queries: [fn(&AdaptiveRadixTree); 2] = [
            |tree| assert_eq!(look_up(tree, 7), Some(7)),
            |tree| assert_eq!(range_row_ids(tree, 7, 8), vec![7, 8]),
        ];
        for query in queries {
            let mut tree = int_pk((1..=5_000).map(|i| (i, i as RowId)));
            let map = Arc::downgrade(&tree.lookup_or_build_dense_int_map_eager().unwrap().1);
            query(&tree);
            assert!(map.upgrade().is_some());
            tree.insert(&int_key(5_001), 5_001).unwrap();
            query(&tree);
            assert!(map.upgrade().is_none());
        }
    }

    /// Once the writes stop the map comes back, after lookups or rows worth one walk.
    #[test]
    fn the_dense_map_comes_back_when_the_writes_stop() {
        let rows = 20_000;
        let mut tree = int_pk((1..=rows).map(|i| (i * 2, i as RowId)));
        for i in rows + 1..=rows + 20 {
            tree.insert(&int_key(i * 2), i as RowId).unwrap();
            for id in 1..=20 {
                assert_eq!(look_up(&tree, id * 2), Some(id as RowId));
            }
        }
        dense_map_work::take();
        let lookups = (1..=rows)
            .find(|_| tree.lookup_or_build_dense_int_map().is_some())
            .unwrap();
        assert!(lookups <= rows / 64 + 1, "{lookups} lookups");

        tree.insert(&int_key(1), 900_000).unwrap();
        let queries = (1..=rows)
            .find(|_| {
                let ids = tree.resolve_pk_int_range_row_ids(Some(&int_key(2)), Some(&int_key(2_000)));
                matches!(ids, Some(PkIntRangeRowIds::DenseMapSlice { .. }))
            })
            .unwrap();
        assert!(queries <= rows / 1_000 + 1, "{queries} ranges of 1,000 rows");
        let (_, entries) = dense_map_work::take();
        assert!(entries <= 2 * 2 * (rows as u64 + 21), "{entries} entries for two maps");
    }

    /// Whatever mix of maps and tree walks answers them, lookups, ranges and OFFSET
    /// return what a plain scan of the same rows returns.
    #[test]
    fn mixed_writes_and_reads_match_a_plain_scan() {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut random = move |below: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % below
        };
        // Dense, with gaps, and too sparse for a map.
        for step in [1, 3, 5_000] {
            let mut plain: std::collections::BTreeMap<i32, RowId> =
                (1..=5_000).map(|i| (i * step, i as RowId)).collect();
            let mut tree = int_pk(plain.iter().map(|(&id, &row_id)| (id, row_id)));
            let mut next_row_id = 5_001;
            for op in 0..6_000 {
                let id = (1 + random(5_200) as i32) * step;
                let hi = id + random(400) as i32 * step;
                let between = |lo: i32, hi: i32| plain.range(lo..=hi).map(|(_, &r)| r).collect::<Vec<_>>();
                // Runs of reads between the writes, so that maps are built, used and dropped.
                let writes = (op / 500) % 2 == 1;
                match random(if writes { 10 } else { 7 }) {
                    0..=2 => assert_eq!(look_up(&tree, id), plain.get(&id).copied(), "step {step}, id {id}"),
                    3 => assert_eq!(
                        range_row_ids(&tree, id, hi),
                        between(id, hi),
                        "step {step}, {id}..={hi}"
                    ),
                    4 => assert_eq!(topk_row_ids(&tree, id, hi), between(id, hi), "step {step}, {id}..={hi}"),
                    n @ (5 | 6) => {
                        let (offset, limit) = (random(5_500) as usize, 1 + random(50) as usize);
                        let got = tree.range_scan_row_ids_offset_limit(None, None, n == 5, offset, limit);
                        let want: Vec<RowId> = if n == 5 {
                            plain.values().copied().skip(offset).take(limit).collect()
                        } else {
                            plain.values().rev().copied().skip(offset).take(limit).collect()
                        };
                        assert_eq!(got, want, "step {step}, offset {offset}, limit {limit}");
                    }
                    7 | 8 => {
                        if !plain.contains_key(&id) {
                            tree.insert(&int_key(id), next_row_id).unwrap();
                            plain.insert(id, next_row_id);
                            next_row_id += 1;
                        }
                    }
                    _ => assert_eq!(tree.remove(&int_key(id)).unwrap(), plain.remove(&id)),
                }
            }
        }
    }
}
