//! Self-Maintaining Implicit Storage Accelerator (SMFI 3.0).
//!
//! Adaptive, cardinality-aware, unbounded-scale implicit storage engine that
//! selects and morphs per-column storage accelerators on the fly with zero DDL:
//!
//! 1. **Lock-Free Workload & Cardinality Learner**: Tracks per-column equality,
//!    `IN`-list, range, Top-K sort, PK/index point-projection hotness, and
//!    write-churn ratios alongside HyperLogLog / exact distinct & NULL counts.
//! 2. **Unbounded Sparse 1,024-Row Zone Maps & NULL-Group Bitmaps (`ZoneBloomOnly`)**:
//!    Sparse `BTreeMap<u64, CompactBlockZone>` keyed by `block_id = row_id / 1024`
//!    storing compact 128-byte liveness bitmaps (`[u64; 16]`), compressed NULL-group
//!    bitmaps (`NullGroupBits`: 0 bytes when no NULLs or all-NULL), `min`/`max`, and
//!    Kirsch-Mitzenmacher Bloom filters — zero `Vec<u64>` row-id lists and zero
//!    row-count or block-count caps.
//! 3. **Low-Cardinality Value-Group & NULL-Group Bitmaps (`LowCardGroupedBitmap`)**:
//!    Uses the same compact chunked bitmap grouping as NULL-grouping to group
//!    repeated low-cardinality column values (`distinct <= 256` or `<= 2%` ratio),
//!    answering `=`, `IN`, `IS NULL`, `IS NOT NULL`, and range predicates via
//!    direct bitmap operations with >50x lower memory than per-row storage.
//! 4. **Selective Hash Micro-Directory (`SelectiveHashDirectory`)**:
//!    Automatically materialized when equality/`IN` queries heat up on selective
//!    high-cardinality columns, and demoted on the fly under heavy write churn.
//! 5. **64-Stripe Paged Typed Scalar Column Slices (`PagedTypedColumnSlice`)**:
//!    Sparse 4,096-row typed pages (`Int2`/`Int4`/`Int8`/`Float4`/`Float8`/`Boolean`/
//!    `Date`/`Time`/`Timestamp`/`Uuid`) with bit-packed presence & NULL-group bitmaps
//!    (0 value-buffer bytes for all-NULL pages). Updated in-place in `O(1)` (~20 ns)
//!    across 32+ concurrent writers with zero full-column cloning, accelerating
//!    1M+ row PK point-lookups (`pgbench -S`), mixed 80/20 (`M12`), `M4-DESC`, and `M5`.
//! 6. **On-The-Fly Tier Morphing**: Dynamically promotes or demotes between
//!    `ZoneBloomOnly`, `LowCardGroupedBitmap`, `SelectiveHashDirectory`, and
//!    `PagedTypedColumnSlice` when cardinality or read/write workload shifts.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};

use super::columnar_zone_summary::HyperLogLog;
use super::predicate_pushdown::{AnalyzedPredicate, PredicateOp};
use super::{ArtIndexManager, StorageEngine};
use crate::sql::explain_storage::{BloomFilterEffectiveness, BloomFilterReport, ZoneMapEffectiveness, ZoneMapReport};
use crate::storage::prefix_decode::DecodedNumericValue;
use crate::storage::simd_agg::FixedNumericColumnLayout;
use crate::{ColumnStorageMode, DataType, Result, Schema, Tuple, Value};

/// Number of `row_id` slots grouped into one micro-block zone / bitmap chunk.
pub const SMFI_MICRO_BLOCK_ROWS: u64 = 1024;
const BLOCK_WORDS: usize = 16; // 16 * 64 = 1024 bits

/// Number of `row_id` slots per typed scalar projection page (`4,096` rows).
const SCALAR_PAGE_ROWS: u64 = 4096;
const SCALAR_PAGE_WORDS: usize = 64; // 64 * 64 = 4096 bits
const SCALAR_STRIPES: usize = 64;
const DENSE_PAGE_SNAP_LIMIT: usize = 4096;

static NEXT_SMFI_ID: AtomicU64 = AtomicU64::new(1);

/// Maximum tables holding materialized implicit accelerators simultaneously.
const MAX_ACCELERATED_TABLES: usize = 1024;

/// Maximum accelerated columns per table.
const MAX_ACCELERATED_COLS_PER_TABLE: usize = 16;

/// Low-cardinality value-group threshold (exact distinct count).
const LOW_CARD_MAX_DISTINCT: usize = 256;
/// Hysteresis ceiling before an active `LowCardGroupedBitmap` morphs on live inserts.
const LOW_CARD_MORPH_CEILING: usize = 512;
/// Extended low-cardinality ceiling when distinct ratio <= 2% (`distinct * 50 <= rows`).
const LOW_CARD_RATIO_MAX_DISTINCT: usize = 4_096;

/// Soft entry budget for a single column's high-cardinality hash point directory
/// (~16.7M row entries; beyond this, SMFI smoothly uses unbounded `ZoneBloomOnly`).
const MAX_HASH_DIR_ROW_ENTRIES: usize = 16_777_216;

/// Minimum `RowCache` misses on a table before auto-building `PagedTypedColumnSlice`
/// for PK / index point projections (`pgbench -S` / `M12` / `M4-DESC`).
const POINT_PROJ_WARMUP_MISSES: u64 = 16;

/// Rows that a further scan for the same column may read for each lookup that missed it.
/// A row read in a scan costs a fraction of a lookup, so this keeps scans a minor cost.
const POINT_PROJ_ROWS_PER_MISS: u64 = 16;

/// Keys written to the database for one changed row: the row, its history, the table's counter.
const KEYS_PER_CHANGED_ROW: u64 = 4;

/// Verdicts kept about scans that built nothing. Forgetting one costs a scan.
const MAX_FRUITLESS_BUILDS: usize = 4_096;

/// Adaptive index tier selected for an SMFI-managed column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SmfiIndexTier {
    /// No materialized accelerator yet (learning phase).
    Learning = 0,
    /// Unbounded sparse 1,024-row ZoneMaps + NULL-group bitmaps + table/block Bloom.
    ZoneBloomOnly = 1,
    /// Low-cardinality value-group + NULL-group compressed bitmaps (`<= 256` or `<= 2%` distinct).
    LowCardGroupedBitmap = 2,
    /// High-cardinality selective equality `Value -> CompressedRowBitmap / Vec<u64>` directory.
    SelectiveHashDirectory = 3,
    /// 64-stripe 4,096-row paged typed column slice (with optional filter tier).
    PagedTypedColumnSlice = 4,
}

impl SmfiIndexTier {
    #[inline]
    pub fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::ZoneBloomOnly,
            2 => Self::LowCardGroupedBitmap,
            3 => Self::SelectiveHashDirectory,
            4 => Self::PagedTypedColumnSlice,
            _ => Self::Learning,
        }
    }

    #[inline]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Learning => "LEARNING",
            Self::ZoneBloomOnly => "ZONE_BLOOM_ONLY",
            Self::LowCardGroupedBitmap => "LOW_CARD_GROUPED_BITMAP",
            Self::SelectiveHashDirectory => "SELECTIVE_HASH_DIR",
            Self::PagedTypedColumnSlice => "PAGED_COLUMN_SLICE",
        }
    }
}

/// Lock-free / interior-sync Kirsch-Mitzenmacher Bloom filter.
#[derive(Debug, Clone)]
pub struct CompactBloom {
    words: Vec<u64>,
    num_bits: usize,
    num_hashes: u32,
}

impl CompactBloom {
    /// Allocate a ~1% FPR Bloom filter for `expected_items`.
    pub fn with_capacity(expected_items: usize) -> Self {
        let n = expected_items.clamp(64, 33_554_432);
        let raw_bits = n.saturating_mul(10).max(512);
        let num_words = raw_bits.div_ceil(64);
        let num_bits = num_words.saturating_mul(64);
        Self {
            words: vec![0u64; num_words],
            num_bits,
            num_hashes: 7,
        }
    }

    #[inline]
    fn hash_pair(bytes: &[u8]) -> (u64, u64) {
        let mut h1 = DefaultHasher::new();
        0x9E37_79B9_7F4A_7C15_u64.hash(&mut h1);
        bytes.hash(&mut h1);
        let a = h1.finish();

        let mut h2 = DefaultHasher::new();
        0xBF58_476D_1CE4_E5B9_u64.hash(&mut h2);
        bytes.hash(&mut h2);
        let b = h2.finish() | 1;
        (a, b)
    }

    /// Insert a canonical key byte slice.
    #[inline]
    pub fn insert_bytes(&mut self, key: &[u8]) {
        if self.num_bits == 0 || self.words.is_empty() {
            return;
        }
        let (h1, h2) = Self::hash_pair(key);
        let m = self.num_bits as u64;
        for i in 0..self.num_hashes {
            let bit = (h1.wrapping_add(u64::from(i).wrapping_mul(h2)) % m) as usize;
            let word_idx = bit >> 6;
            let mask = 1u64 << (bit & 63);
            if let Some(w) = self.words.get_mut(word_idx) {
                *w |= mask;
            }
        }
    }

    /// Return `false` when `key` is guaranteed absent, `true` if possibly present.
    #[inline]
    pub fn might_contain_bytes(&self, key: &[u8]) -> bool {
        if self.num_bits == 0 || self.words.is_empty() {
            return true;
        }
        let (h1, h2) = Self::hash_pair(key);
        let m = self.num_bits as u64;
        for i in 0..self.num_hashes {
            let bit = (h1.wrapping_add(u64::from(i).wrapping_mul(h2)) % m) as usize;
            let word_idx = bit >> 6;
            let mask = 1u64 << (bit & 63);
            let present = self.words.get(word_idx).is_some_and(|w| (*w & mask) != 0);
            if !present {
                return false;
            }
        }
        true
    }
}

/// Encode a `Value` into a type-normalized byte key where cross-width SQL
/// equal values (`Int2(5)`, `Int4(5)`, `Int8(5)`, `-0.0` vs `0.0`) map to
/// identical bytes. Returns `None` for types whose SQL equality cannot be
/// canonicalized safely without full collation/decimal evaluation.
#[inline]
pub fn canonical_smfi_key(val: &Value) -> Option<Vec<u8>> {
    match val {
        Value::Null => None,
        Value::Int2(v) => Some(ArtIndexManager::encode_key_from_values(std::iter::once(&Value::Int8(
            i64::from(*v),
        )))),
        Value::Int4(v) => Some(ArtIndexManager::encode_key_from_values(std::iter::once(&Value::Int8(
            i64::from(*v),
        )))),
        Value::Int8(_)
        | Value::Boolean(_)
        | Value::String(_)
        | Value::Bytes(_)
        | Value::Uuid(_)
        | Value::Date(_)
        | Value::Time(_)
        | Value::Timestamp(_) => Some(ArtIndexManager::encode_key_from_values(std::iter::once(val))),
        Value::Float4(f) => {
            if f.is_nan() {
                None
            } else {
                let norm = if *f == 0.0 { 0.0 } else { f64::from(*f) };
                Some(ArtIndexManager::encode_key_from_values(std::iter::once(
                    &Value::Float8(norm),
                )))
            }
        }
        Value::Float8(f) => {
            if f.is_nan() {
                None
            } else {
                let norm = if *f == 0.0 { 0.0 } else { *f };
                Some(ArtIndexManager::encode_key_from_values(std::iter::once(
                    &Value::Float8(norm),
                )))
            }
        }
        _ => None,
    }
}

#[inline]
fn value_has_nan(val: &Value) -> bool {
    matches!(val, Value::Float4(f) if f.is_nan()) || matches!(val, Value::Float8(f) if f.is_nan())
}

#[inline]
fn cmp_pg_f64(a: f64, b: f64) -> std::cmp::Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal),
    }
}

#[inline]
fn compare_smfi_values(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Value::Int2(x), Value::Int2(y)) => Some(x.cmp(y)),
        (Value::Int4(x), Value::Int4(y)) => Some(x.cmp(y)),
        (Value::Int8(x), Value::Int8(y)) => Some(x.cmp(y)),
        (Value::Int2(x), Value::Int4(y)) => Some(i64::from(*x).cmp(&i64::from(*y))),
        (Value::Int4(x), Value::Int2(y)) => Some(i64::from(*x).cmp(&i64::from(*y))),
        (Value::Int2(x), Value::Int8(y)) => Some(i64::from(*x).cmp(y)),
        (Value::Int8(x), Value::Int2(y)) => Some(x.cmp(&i64::from(*y))),
        (Value::Int4(x), Value::Int8(y)) => Some(i64::from(*x).cmp(y)),
        (Value::Int8(x), Value::Int4(y)) => Some(x.cmp(&i64::from(*y))),
        (Value::Float8(x), Value::Float8(y)) => Some(cmp_pg_f64(*x, *y)),
        (Value::Float4(x), Value::Float4(y)) => Some(cmp_pg_f64(f64::from(*x), f64::from(*y))),
        (Value::Float4(x), Value::Float8(y)) => Some(cmp_pg_f64(f64::from(*x), *y)),
        (Value::Float8(x), Value::Float4(y)) => Some(cmp_pg_f64(*x, f64::from(*y))),
        (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
        (Value::Boolean(x), Value::Boolean(y)) => Some(x.cmp(y)),
        (Value::Date(x), Value::Date(y)) => Some(x.cmp(y)),
        (Value::Time(x), Value::Time(y)) => Some(x.cmp(y)),
        (Value::Timestamp(x), Value::Timestamp(y)) => Some(x.cmp(y)),
        (Value::Uuid(x), Value::Uuid(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// Compressed 1,024-row chunk inside a [`CompressedRowBitmap`] (used identically
/// for NULL grouping and low-cardinality distinct-value grouping).
#[derive(Debug, Clone)]
enum BitmapChunk {
    /// Single `row_id` offset (`0..1024`) — 2 bytes, zero heap allocation!
    Singleton(u16),
    /// Full 1,024-bit block (`[u64; 16]`, 128 bytes) when `>= 2` bits are set.
    Bits(Box<[u64; BLOCK_WORDS]>),
    /// All 1,024 bits in this block are set (1-byte run-length encoding!).
    AllOnes,
}

impl BitmapChunk {
    #[inline]
    fn insert(&mut self, bit: u16) -> bool {
        let b = (bit & 1023) as usize;
        match self {
            Self::AllOnes => false,
            Self::Singleton(existing) => {
                if *existing == (b as u16) {
                    return false;
                }
                let mut words = Box::new([0u64; BLOCK_WORDS]);
                let e = *existing as usize;
                if let Some(w) = words.get_mut(e >> 6) {
                    *w |= 1u64 << (e & 63);
                }
                if let Some(w) = words.get_mut(b >> 6) {
                    *w |= 1u64 << (b & 63);
                }
                *self = Self::Bits(words);
                true
            }
            Self::Bits(words) => {
                let word_idx = b >> 6;
                let mask = 1u64 << (b & 63);
                let Some(w) = words.get_mut(word_idx) else {
                    return false;
                };
                if (*w & mask) != 0 {
                    return false;
                }
                *w |= mask;
                if words.iter().all(|&x| x == u64::MAX) {
                    *self = Self::AllOnes;
                }
                true
            }
        }
    }

    #[inline]
    fn remove(&mut self, bit: u16) -> (bool, bool) {
        let b = (bit & 1023) as usize;
        match self {
            Self::Singleton(existing) => {
                if *existing == (b as u16) {
                    (true, true)
                } else {
                    (false, false)
                }
            }
            Self::AllOnes => {
                let mut words = Box::new([u64::MAX; BLOCK_WORDS]);
                if let Some(w) = words.get_mut(b >> 6) {
                    *w &= !(1u64 << (b & 63));
                }
                *self = Self::Bits(words);
                (true, false)
            }
            Self::Bits(words) => {
                let word_idx = b >> 6;
                let mask = 1u64 << (b & 63);
                let Some(w) = words.get_mut(word_idx) else {
                    return (false, false);
                };
                if (*w & mask) == 0 {
                    return (false, false);
                }
                *w &= !mask;
                let empty = words.iter().all(|&x| x == 0);
                (true, empty)
            }
        }
    }

    #[inline]
    fn append_to(&self, block_id: u64, out: &mut Vec<u64>) {
        let base = block_id.saturating_mul(SMFI_MICRO_BLOCK_ROWS);
        match self {
            Self::Singleton(off) => out.push(base.saturating_add(u64::from(*off))),
            Self::AllOnes => {
                out.reserve(SMFI_MICRO_BLOCK_ROWS as usize);
                for off in 0..SMFI_MICRO_BLOCK_ROWS {
                    out.push(base.saturating_add(off));
                }
            }
            Self::Bits(words) => {
                for (wi, &word_val) in words.iter().enumerate() {
                    let mut w = word_val;
                    let word_base = base.saturating_add((wi as u64) * 64);
                    while w != 0 {
                        let tz = u64::from(w.trailing_zeros());
                        out.push(word_base.saturating_add(tz));
                        w &= w - 1;
                    }
                }
            }
        }
    }

    #[inline]
    fn append_up_to(&self, block_id: u64, limit: usize, out: &mut Vec<u64>) {
        if out.len() >= limit {
            return;
        }
        let rem = limit - out.len();
        let base = block_id.saturating_mul(SMFI_MICRO_BLOCK_ROWS);
        match self {
            Self::Singleton(off) => out.push(base.saturating_add(u64::from(*off))),
            Self::AllOnes => {
                let take = rem.min(SMFI_MICRO_BLOCK_ROWS as usize);
                out.reserve(take);
                for off in 0..(take as u64) {
                    out.push(base.saturating_add(off));
                }
            }
            Self::Bits(words) => {
                for (wi, &word_val) in words.iter().enumerate() {
                    let mut w = word_val;
                    let word_base = base.saturating_add((wi as u64) * 64);
                    while w != 0 {
                        let tz = u64::from(w.trailing_zeros());
                        out.push(word_base.saturating_add(tz));
                        if out.len() >= limit {
                            return;
                        }
                        w &= w - 1;
                    }
                }
            }
        }
    }

    #[inline]
    fn intersect_sorted_block(&self, block_id: u64, sorted_ids: &[u64], out: &mut Vec<u64>) {
        match self {
            Self::AllOnes => out.extend_from_slice(sorted_ids),
            Self::Singleton(off) => {
                let target = block_id
                    .saturating_mul(SMFI_MICRO_BLOCK_ROWS)
                    .saturating_add(u64::from(*off));
                if sorted_ids.binary_search(&target).is_ok() {
                    out.push(target);
                }
            }
            Self::Bits(words) => {
                for &rid in sorted_ids {
                    let off = (rid % SMFI_MICRO_BLOCK_ROWS) as usize;
                    if words.get(off >> 6).is_some_and(|w| (*w & (1u64 << (off & 63))) != 0) {
                        out.push(rid);
                    }
                }
            }
        }
    }
}

/// Unbounded sparse Roaring-style row-id bitmap used identically to group
/// `NULL` rows (`null_group`) and low-cardinality distinct values (`value_groups`).
#[derive(Debug, Clone, Default)]
pub struct CompressedRowBitmap {
    chunks: BTreeMap<u64, BitmapChunk>,
    cardinality: u64,
}

impl CompressedRowBitmap {
    #[inline]
    pub fn insert(&mut self, row_id: u64) {
        let block_id = row_id / SMFI_MICRO_BLOCK_ROWS;
        let bit = (row_id % SMFI_MICRO_BLOCK_ROWS) as u16;
        match self.chunks.get_mut(&block_id) {
            Some(chunk) => {
                if chunk.insert(bit) {
                    self.cardinality = self.cardinality.saturating_add(1);
                }
            }
            None => {
                self.chunks.insert(block_id, BitmapChunk::Singleton(bit));
                self.cardinality = self.cardinality.saturating_add(1);
            }
        }
    }

    #[inline]
    pub fn remove(&mut self, row_id: u64) {
        let block_id = row_id / SMFI_MICRO_BLOCK_ROWS;
        let bit = (row_id % SMFI_MICRO_BLOCK_ROWS) as u16;
        let drop_chunk = if let Some(chunk) = self.chunks.get_mut(&block_id) {
            let (removed, empty) = chunk.remove(bit);
            if removed {
                self.cardinality = self.cardinality.saturating_sub(1);
            }
            empty
        } else {
            false
        };
        if drop_chunk {
            self.chunks.remove(&block_id);
        }
    }

    #[inline]
    pub fn len(&self) -> u64 {
        self.cardinality
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.cardinality == 0
    }

    pub fn to_vec(&self) -> Vec<u64> {
        let cap = usize::try_from(self.cardinality).unwrap_or(1024).min(4_194_304);
        let mut out = Vec::with_capacity(cap);
        for (&block_id, chunk) in &self.chunks {
            chunk.append_to(block_id, &mut out);
        }
        out
    }

    pub fn extend_vec(&self, out: &mut Vec<u64>) {
        for (&block_id, chunk) in &self.chunks {
            chunk.append_to(block_id, out);
        }
    }

    pub fn to_vec_limited(&self, max_rows: Option<usize>) -> Vec<u64> {
        let Some(limit) = max_rows else {
            return self.to_vec();
        };
        if limit == 0 || self.is_empty() {
            return Vec::new();
        }
        let cap = usize::try_from(self.cardinality)
            .unwrap_or(limit)
            .min(limit)
            .min(4_194_304);
        let mut out = Vec::with_capacity(cap);
        self.extend_vec_limited(&mut out, limit);
        out
    }

    pub fn extend_vec_limited(&self, out: &mut Vec<u64>, limit: usize) {
        if out.len() >= limit {
            return;
        }
        for (&block_id, chunk) in &self.chunks {
            chunk.append_up_to(block_id, limit, out);
            if out.len() >= limit {
                break;
            }
        }
    }

    /// Intersect sorted `sorted_ids` directly against compressed bitmap chunks
    /// without decompressing non-overlapping blocks.
    pub fn intersect_sorted_slice(&self, sorted_ids: &[u64]) -> Vec<u64> {
        if self.is_empty() || sorted_ids.is_empty() {
            return Vec::new();
        }
        let (Some(&first_id), Some(&last_id)) = (sorted_ids.first(), sorted_ids.last()) else {
            return Vec::new();
        };
        let first_block = first_id / SMFI_MICRO_BLOCK_ROWS;
        let last_block = last_id / SMFI_MICRO_BLOCK_ROWS;
        let est_blocks = last_block.saturating_sub(first_block).saturating_add(1);
        let mut out = Vec::new();

        if (self.chunks.len() as u64) < est_blocks && self.cardinality < sorted_ids.len() as u64 {
            let mut rest = sorted_ids;
            for (&block_id, chunk) in self.chunks.range(first_block..=last_block) {
                let block_start = block_id.saturating_mul(SMFI_MICRO_BLOCK_ROWS);
                let block_end = block_start.saturating_add(SMFI_MICRO_BLOCK_ROWS);
                let skip = rest.partition_point(|&id| id < block_start);
                let Some(after_start) = rest.get(skip..) else {
                    break;
                };
                if after_start.is_empty() {
                    break;
                }
                let len = after_start.partition_point(|&id| id < block_end);
                if len > 0 {
                    if let Some(sub) = after_start.get(..len) {
                        chunk.intersect_sorted_block(block_id, sub, &mut out);
                    }
                }
                let Some(rem) = after_start.get(len..) else {
                    break;
                };
                rest = rem;
            }
        } else {
            let mut rest = sorted_ids;
            while let Some(&first) = rest.first() {
                let block_id = first / SMFI_MICRO_BLOCK_ROWS;
                let block_end = block_id.saturating_add(1).saturating_mul(SMFI_MICRO_BLOCK_ROWS);
                let len = rest.partition_point(|&id| id < block_end).max(1);
                if let (Some(chunk), Some(sub)) = (self.chunks.get(&block_id), rest.get(..len)) {
                    chunk.intersect_sorted_block(block_id, sub, &mut out);
                }
                let Some(rem) = rest.get(len..) else {
                    break;
                };
                rest = rem;
            }
        }
        out
    }
}

/// Compact per-block NULL grouping inside a 1,024-row [`CompactBlockZone`]:
/// 0 heap bytes when a block has no NULLs or is 100% NULL!
#[derive(Debug, Clone, Default)]
enum NullGroupBits {
    #[default]
    None,
    AllLiveAreNull,
    Bits(Box<[u64; BLOCK_WORDS]>),
}

/// Unbounded sparse 1,024-row micro-block zone summary (`block_id = row_id / 1024`).
/// Stores zero `Vec<u64>` row-id arrays — live rows are encoded in 128 bytes (`live_bits`).
#[derive(Debug, Clone)]
pub struct CompactBlockZone {
    live_bits: [u64; BLOCK_WORDS],
    live_count: u16,
    null_count: u16,
    null_group: NullGroupBits,
    pub min_val: Option<Value>,
    pub max_val: Option<Value>,
    pub block_bloom: Option<CompactBloom>,
}

impl Default for CompactBlockZone {
    fn default() -> Self {
        Self {
            live_bits: [0u64; BLOCK_WORDS],
            live_count: 0,
            null_count: 0,
            null_group: NullGroupBits::None,
            min_val: None,
            max_val: None,
            block_bloom: None,
        }
    }
}

impl CompactBlockZone {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.live_count == 0
    }

    #[inline]
    fn has_null(&self) -> bool {
        self.null_count > 0
    }

    #[inline]
    fn has_non_null(&self) -> bool {
        self.live_count > self.null_count
    }

    fn observe_upsert(&mut self, row_id: u64, val: &Value) {
        let off = (row_id % SMFI_MICRO_BLOCK_ROWS) as usize;
        let wi = off >> 6;
        let mask = 1u64 << (off & 63);
        let was_live = self.live_bits.get(wi).is_some_and(|w| (*w & mask) != 0);
        if !was_live {
            if let Some(w) = self.live_bits.get_mut(wi) {
                *w |= mask;
            }
            self.live_count = self.live_count.saturating_add(1);
        }

        let was_null = if was_live {
            match &self.null_group {
                NullGroupBits::None => false,
                NullGroupBits::AllLiveAreNull => true,
                NullGroupBits::Bits(bits) => bits.get(wi).is_some_and(|w| (*w & mask) != 0),
            }
        } else {
            false
        };

        let is_null = matches!(val, Value::Null);
        match (was_null, is_null) {
            (false, true) => {
                self.null_count = self.null_count.saturating_add(1);
                if self.null_count == self.live_count {
                    self.null_group = NullGroupBits::AllLiveAreNull;
                } else {
                    if !matches!(self.null_group, NullGroupBits::Bits(_)) {
                        self.null_group = NullGroupBits::Bits(Box::new([0u64; BLOCK_WORDS]));
                    }
                    if let NullGroupBits::Bits(bits) = &mut self.null_group {
                        if let Some(w) = bits.get_mut(wi) {
                            *w |= mask;
                        }
                    }
                }
            }
            (true, false) => {
                self.null_count = self.null_count.saturating_sub(1);
                if self.null_count == 0 {
                    self.null_group = NullGroupBits::None;
                } else if matches!(self.null_group, NullGroupBits::AllLiveAreNull) {
                    let mut boxed = Box::new(self.live_bits);
                    if let Some(w) = boxed.get_mut(wi) {
                        *w &= !mask;
                    }
                    self.null_group = NullGroupBits::Bits(boxed);
                } else if let NullGroupBits::Bits(bits) = &mut self.null_group {
                    if let Some(w) = bits.get_mut(wi) {
                        *w &= !mask;
                    }
                }
            }
            (false, false) => {
                if matches!(self.null_group, NullGroupBits::AllLiveAreNull) {
                    // Previously all live rows were NULL, and we just inserted a non-NULL row.
                    let mut boxed = Box::new(self.live_bits);
                    if let Some(w) = boxed.get_mut(wi) {
                        *w &= !mask;
                    }
                    self.null_group = NullGroupBits::Bits(boxed);
                }
            }
            (true, true) => {}
        }

        if !is_null {
            match &self.min_val {
                None => self.min_val = Some(val.clone()),
                Some(cur) => {
                    if compare_smfi_values(val, cur) == Some(std::cmp::Ordering::Less) {
                        self.min_val = Some(val.clone());
                    }
                }
            }
            match &self.max_val {
                None => self.max_val = Some(val.clone()),
                Some(cur) => {
                    if compare_smfi_values(val, cur) == Some(std::cmp::Ordering::Greater) {
                        self.max_val = Some(val.clone());
                    }
                }
            }
            if let Some(key) = canonical_smfi_key(val) {
                let bloom = self
                    .block_bloom
                    .get_or_insert_with(|| CompactBloom::with_capacity(SMFI_MICRO_BLOCK_ROWS as usize));
                bloom.insert_bytes(&key);
            }
        }
    }

    fn observe_delete(&mut self, row_id: u64) {
        let off = (row_id % SMFI_MICRO_BLOCK_ROWS) as usize;
        let wi = off >> 6;
        let mask = 1u64 << (off & 63);
        let was_live = self.live_bits.get(wi).is_some_and(|w| (*w & mask) != 0);
        if !was_live {
            return;
        }
        if let Some(w) = self.live_bits.get_mut(wi) {
            *w &= !mask;
        }
        self.live_count = self.live_count.saturating_sub(1);
        let was_null = match &mut self.null_group {
            NullGroupBits::None => false,
            NullGroupBits::AllLiveAreNull => true,
            NullGroupBits::Bits(bits) => {
                let had = bits.get(wi).is_some_and(|w| (*w & mask) != 0);
                if let Some(w) = bits.get_mut(wi) {
                    *w &= !mask;
                }
                had
            }
        };
        if was_null {
            self.null_count = self.null_count.saturating_sub(1);
        }
        if self.null_count == 0 {
            self.null_group = NullGroupBits::None;
        } else if self.null_count == self.live_count {
            self.null_group = NullGroupBits::AllLiveAreNull;
        }
    }

    #[inline]
    fn append_live_row_ids(&self, block_id: u64, pred_op: PredicateOp, out: &mut Vec<u64>) {
        let base = block_id.saturating_mul(SMFI_MICRO_BLOCK_ROWS);
        for wi in 0..BLOCK_WORDS {
            let live_w = self.live_bits.get(wi).copied().unwrap_or(0);
            if live_w == 0 {
                continue;
            }
            let null_w = match &self.null_group {
                NullGroupBits::None => 0u64,
                NullGroupBits::AllLiveAreNull => live_w,
                NullGroupBits::Bits(bits) => bits.get(wi).copied().unwrap_or(0) & live_w,
            };
            let mut target_w = match pred_op {
                PredicateOp::IsNull => null_w,
                PredicateOp::IsNotNull
                | PredicateOp::Eq
                | PredicateOp::In
                | PredicateOp::Gt
                | PredicateOp::GtEq
                | PredicateOp::Lt
                | PredicateOp::LtEq
                | PredicateOp::Between => live_w & !null_w,
                PredicateOp::NotEq | PredicateOp::Like => live_w,
            };
            let word_base = base.saturating_add((wi as u64) * 64);
            while target_w != 0 {
                let tz = u64::from(target_w.trailing_zeros());
                out.push(word_base.saturating_add(tz));
                target_w &= target_w - 1;
            }
        }
    }

    fn may_match_predicate(&self, pred: &AnalyzedPredicate) -> bool {
        if self.is_empty() {
            return false;
        }
        match pred.op {
            PredicateOp::IsNull => self.has_null(),
            PredicateOp::IsNotNull => self.has_non_null(),
            PredicateOp::Eq => {
                if !self.has_non_null() {
                    return false;
                }
                if let (Some(lo), Some(hi)) = (&self.min_val, &self.max_val) {
                    if compare_smfi_values(&pred.value, lo) == Some(std::cmp::Ordering::Less)
                        || compare_smfi_values(&pred.value, hi) == Some(std::cmp::Ordering::Greater)
                    {
                        return false;
                    }
                }
                if let (Some(bloom), Some(key)) = (&self.block_bloom, canonical_smfi_key(&pred.value)) {
                    if !bloom.might_contain_bytes(&key) {
                        return false;
                    }
                }
                true
            }
            PredicateOp::In => {
                if !self.has_non_null() || pred.value_list.is_empty() {
                    return false;
                }
                pred.value_list.iter().any(|item| {
                    if matches!(item, Value::Null) {
                        return false;
                    }
                    if let (Some(lo), Some(hi)) = (&self.min_val, &self.max_val) {
                        if compare_smfi_values(item, lo) == Some(std::cmp::Ordering::Less)
                            || compare_smfi_values(item, hi) == Some(std::cmp::Ordering::Greater)
                        {
                            return false;
                        }
                    }
                    if let (Some(bloom), Some(key)) = (&self.block_bloom, canonical_smfi_key(item)) {
                        return bloom.might_contain_bytes(&key);
                    }
                    true
                })
            }
            PredicateOp::Gt => {
                if !self.has_non_null() {
                    return false;
                }
                match &self.max_val {
                    Some(hi) => !matches!(
                        compare_smfi_values(hi, &pred.value),
                        Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                    ),
                    None => true,
                }
            }
            PredicateOp::GtEq => {
                if !self.has_non_null() {
                    return false;
                }
                match &self.max_val {
                    Some(hi) => compare_smfi_values(hi, &pred.value) != Some(std::cmp::Ordering::Less),
                    None => true,
                }
            }
            PredicateOp::Lt => {
                if !self.has_non_null() {
                    return false;
                }
                match &self.min_val {
                    Some(lo) => !matches!(
                        compare_smfi_values(lo, &pred.value),
                        Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                    ),
                    None => true,
                }
            }
            PredicateOp::LtEq => {
                if !self.has_non_null() {
                    return false;
                }
                match &self.min_val {
                    Some(lo) => compare_smfi_values(lo, &pred.value) != Some(std::cmp::Ordering::Greater),
                    None => true,
                }
            }
            PredicateOp::Between => {
                if !self.has_non_null() {
                    return false;
                }
                let Some(high) = &pred.value2 else {
                    return true;
                };
                if let Some(hi) = &self.max_val {
                    if compare_smfi_values(hi, &pred.value) == Some(std::cmp::Ordering::Less) {
                        return false;
                    }
                }
                if let Some(lo) = &self.min_val {
                    if compare_smfi_values(lo, high) == Some(std::cmp::Ordering::Greater) {
                        return false;
                    }
                }
                true
            }
            PredicateOp::NotEq | PredicateOp::Like => true,
        }
    }
}

/// Low-cardinality value-group + NULL-group bitmap index (`LowCardGroupedBitmap`).
#[derive(Debug, Clone, Default)]
pub struct LowCardValueGroups {
    pub null_group: CompressedRowBitmap,
    pub value_groups: HashMap<Vec<u8>, (Value, CompressedRowBitmap)>,
}

impl LowCardValueGroups {
    fn plan_predicate(&self, pred: &AnalyzedPredicate) -> Option<SmfiScanPlan> {
        match pred.op {
            PredicateOp::IsNull => {
                if self.null_group.is_empty() {
                    Some(SmfiScanPlan::Empty)
                } else {
                    Some(SmfiScanPlan::CandidateRowIds(self.null_group.to_vec()))
                }
            }
            PredicateOp::IsNotNull => {
                let mut out = Vec::new();
                for (_, bmp) in self.value_groups.values() {
                    bmp.extend_vec(&mut out);
                }
                if out.is_empty() {
                    Some(SmfiScanPlan::Empty)
                } else {
                    out.sort_unstable();
                    out.dedup();
                    Some(SmfiScanPlan::CandidateRowIds(out))
                }
            }
            PredicateOp::Eq => {
                let key = canonical_smfi_key(&pred.value)?;
                match self.value_groups.get(&key) {
                    Some((_, bmp)) if !bmp.is_empty() => Some(SmfiScanPlan::CandidateRowIds(bmp.to_vec())),
                    _ => Some(SmfiScanPlan::Empty),
                }
            }
            PredicateOp::In => {
                let mut out = Vec::new();
                for item in &pred.value_list {
                    if matches!(item, Value::Null) {
                        continue;
                    }
                    let key = canonical_smfi_key(item)?;
                    if let Some((_, bmp)) = self.value_groups.get(&key) {
                        bmp.extend_vec(&mut out);
                    }
                }
                if out.is_empty() {
                    Some(SmfiScanPlan::Empty)
                } else {
                    out.sort_unstable();
                    out.dedup();
                    Some(SmfiScanPlan::CandidateRowIds(out))
                }
            }
            PredicateOp::Gt | PredicateOp::GtEq | PredicateOp::Lt | PredicateOp::LtEq | PredicateOp::Between => {
                let mut out = Vec::new();
                for (rep_val, bmp) in self.value_groups.values() {
                    if bmp.is_empty() {
                        continue;
                    }
                    let matches_group = match pred.op {
                        PredicateOp::Gt => {
                            compare_smfi_values(rep_val, &pred.value) == Some(std::cmp::Ordering::Greater)
                        }
                        PredicateOp::GtEq => matches!(
                            compare_smfi_values(rep_val, &pred.value),
                            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                        ),
                        PredicateOp::Lt => compare_smfi_values(rep_val, &pred.value) == Some(std::cmp::Ordering::Less),
                        PredicateOp::LtEq => matches!(
                            compare_smfi_values(rep_val, &pred.value),
                            Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                        ),
                        PredicateOp::Between => {
                            let Some(hi) = &pred.value2 else {
                                return None;
                            };
                            matches!(
                                compare_smfi_values(rep_val, &pred.value),
                                Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                            ) && matches!(
                                compare_smfi_values(rep_val, hi),
                                Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                            )
                        }
                        _ => false,
                    };
                    if matches_group {
                        bmp.extend_vec(&mut out);
                    }
                }
                if out.is_empty() {
                    Some(SmfiScanPlan::Empty)
                } else {
                    out.sort_unstable();
                    out.dedup();
                    Some(SmfiScanPlan::CandidateRowIds(out))
                }
            }
            PredicateOp::NotEq | PredicateOp::Like => None,
        }
    }
}

/// Lookup outcome from [`PagedScalarColumn::get_int`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DenseIntSlot {
    /// `row_id` is absent or untracked.
    Missing,
    /// `row_id` is present and holds SQL `NULL`.
    Null,
    /// `row_id` is present and holds non-NULL integer `i64`.
    Int(i64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScalarKind {
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Boolean,
    Date,
    Time,
    Timestamp,
    Uuid,
}

impl ScalarKind {
    #[inline]
    fn from_data_type(dt: &DataType) -> Option<Self> {
        match dt {
            DataType::Int2 => Some(Self::Int2),
            DataType::Int4 => Some(Self::Int4),
            DataType::Int8 => Some(Self::Int8),
            DataType::Float4 => Some(Self::Float4),
            DataType::Float8 => Some(Self::Float8),
            DataType::Boolean => Some(Self::Boolean),
            DataType::Date => Some(Self::Date),
            DataType::Time => Some(Self::Time),
            DataType::Timestamp | DataType::Timestamptz => Some(Self::Timestamp),
            DataType::Uuid => Some(Self::Uuid),
            _ => None,
        }
    }

    #[inline]
    fn encode_u64(self, val: &Value) -> Option<u64> {
        use chrono::{Datelike, Timelike};
        match (self, val) {
            (Self::Int2, Value::Int2(v)) => Some(i64::from(*v) as u64),
            (Self::Int2, Value::Int4(v)) => i16::try_from(*v).ok().map(|x| i64::from(x) as u64),
            (Self::Int2, Value::Int8(v)) => i16::try_from(*v).ok().map(|x| i64::from(x) as u64),
            (Self::Int4, Value::Int4(v)) => Some(i64::from(*v) as u64),
            (Self::Int4, Value::Int2(v)) => Some(i64::from(*v) as u64),
            (Self::Int4, Value::Int8(v)) => i32::try_from(*v).ok().map(|x| i64::from(x) as u64),
            (Self::Int8, Value::Int8(v)) => Some(*v as u64),
            (Self::Int8, Value::Int4(v)) => Some(i64::from(*v) as u64),
            (Self::Int8, Value::Int2(v)) => Some(i64::from(*v) as u64),
            (Self::Float4, Value::Float4(f)) => Some(u64::from(f.to_bits())),
            (Self::Float8, Value::Float8(f)) => Some(f.to_bits()),
            (Self::Boolean, Value::Boolean(b)) => Some(u64::from(*b)),
            (Self::Date, Value::Date(d)) => Some(i64::from(d.num_days_from_ce()) as u64),
            (Self::Time, Value::Time(t)) => {
                Some((u64::from(t.num_seconds_from_midnight()) << 32) | u64::from(t.nanosecond()))
            }
            _ => None,
        }
    }

    #[inline]
    fn decode_u64(self, raw: u64) -> Value {
        match self {
            Self::Int2 => Value::Int2((raw as i64) as i16),
            Self::Int4 => Value::Int4((raw as i64) as i32),
            Self::Int8 => Value::Int8(raw as i64),
            Self::Float4 => Value::Float4(f32::from_bits(raw as u32)),
            Self::Float8 => Value::Float8(f64::from_bits(raw)),
            Self::Boolean => Value::Boolean(raw != 0),
            Self::Date => {
                chrono::NaiveDate::from_num_days_from_ce_opt((raw as i64) as i32).map_or(Value::Null, Value::Date)
            }
            Self::Time => {
                chrono::NaiveTime::from_num_seconds_from_midnight_opt((raw >> 32) as u32, (raw & 0xFFFF_FFFF) as u32)
                    .map_or(Value::Null, Value::Time)
            }
            Self::Timestamp | Self::Uuid => Value::Null,
        }
    }

    #[inline]
    fn encode_u128(self, val: &Value) -> Option<u128> {
        match (self, val) {
            (Self::Uuid, Value::Uuid(u)) => Some(u.as_u128()),
            (Self::Timestamp, Value::Timestamp(ts)) => {
                let secs = ts.timestamp() as u64;
                let nsecs = ts.timestamp_subsec_nanos();
                Some((u128::from(secs) << 32) | u128::from(nsecs))
            }
            _ => None,
        }
    }

    #[inline]
    fn decode_u128(self, raw: u128) -> Value {
        match self {
            Self::Uuid => Value::Uuid(uuid::Uuid::from_u128(raw)),
            Self::Timestamp => {
                let secs = ((raw >> 32) as u64) as i64;
                let nsecs = (raw & 0xFFFF_FFFF) as u32;
                chrono::DateTime::from_timestamp(secs, nsecs).map_or(Value::Null, Value::Timestamp)
            }
            _ => Value::Null,
        }
    }
}

#[derive(Debug)]
enum ScalarPagePayload {
    /// All present rows on this page are SQL `NULL` — 0 value-buffer bytes allocated!
    AllNull,
    Words64(Box<[AtomicU64]>),
    Words128(RwLock<Box<[u128]>>),
}

#[derive(Debug)]
struct ScalarPage {
    present_bits: Box<[AtomicU64; SCALAR_PAGE_WORDS]>,
    null_bits: Box<[AtomicU64; SCALAR_PAGE_WORDS]>,
    all_present_non_null: AtomicBool,
    payload: ScalarPagePayload,
}

#[inline]
fn empty_page_bitmap() -> Box<[AtomicU64; SCALAR_PAGE_WORDS]> {
    Box::new(std::array::from_fn(|_| AtomicU64::new(0)))
}

#[inline]
fn clone_atomic_bitmap(src: &[AtomicU64; SCALAR_PAGE_WORDS]) -> Box<[AtomicU64; SCALAR_PAGE_WORDS]> {
    Box::new(std::array::from_fn(|i| {
        AtomicU64::new(src.get(i).map_or(0, |w| w.load(Ordering::Acquire)))
    }))
}

#[inline]
fn zero_atomic_words64() -> Box<[AtomicU64]> {
    let mut vec = Vec::with_capacity(SCALAR_PAGE_ROWS as usize);
    vec.resize_with(SCALAR_PAGE_ROWS as usize, || AtomicU64::new(0));
    vec.into_boxed_slice()
}

impl ScalarPage {
    fn new_all_null() -> Self {
        Self {
            present_bits: empty_page_bitmap(),
            null_bits: empty_page_bitmap(),
            all_present_non_null: AtomicBool::new(false),
            payload: ScalarPagePayload::AllNull,
        }
    }

    fn new_words64(slot: usize, raw: u64) -> Self {
        let arr = zero_atomic_words64();
        if let Some(cell) = arr.get(slot) {
            cell.store(raw, Ordering::Relaxed);
        }
        let present_bits = empty_page_bitmap();
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if let Some(p) = present_bits.get(wi) {
            p.store(mask, Ordering::Relaxed);
        }
        Self {
            present_bits,
            null_bits: empty_page_bitmap(),
            all_present_non_null: AtomicBool::new(false),
            payload: ScalarPagePayload::Words64(arr),
        }
    }

    fn new_words128(slot: usize, raw: u128) -> Self {
        let mut arr = vec![0u128; SCALAR_PAGE_ROWS as usize].into_boxed_slice();
        if let Some(cell) = arr.get_mut(slot) {
            *cell = raw;
        }
        let present_bits = empty_page_bitmap();
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if let Some(p) = present_bits.get(wi) {
            p.store(mask, Ordering::Relaxed);
        }
        Self {
            present_bits,
            null_bits: empty_page_bitmap(),
            all_present_non_null: AtomicBool::new(false),
            payload: ScalarPagePayload::Words128(RwLock::new(arr)),
        }
    }

    /// Copy-on-upgrade from `AllNull` (or mismatched payload) to `Words64` without mutating any
    /// existing `Arc<ScalarPage>` seen by lock-free `dense_pages` readers.
    fn clone_upgraded_words64(&self, slot: usize, raw: u64) -> Self {
        let present_bits = clone_atomic_bitmap(&self.present_bits);
        let null_bits = clone_atomic_bitmap(&self.null_bits);
        let arr = zero_atomic_words64();
        if let ScalarPagePayload::Words64(existing) = &self.payload {
            for (dst, src) in arr.iter().zip(existing.iter()) {
                dst.store(src.load(Ordering::Acquire), Ordering::Relaxed);
            }
        }
        if let Some(cell) = arr.get(slot) {
            cell.store(raw, Ordering::Relaxed);
        }
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if let Some(p) = present_bits.get(wi) {
            p.fetch_or(mask, Ordering::Release);
        }
        if let Some(n) = null_bits.get(wi) {
            n.fetch_and(!mask, Ordering::Release);
        }
        Self {
            present_bits,
            null_bits,
            all_present_non_null: AtomicBool::new(false),
            payload: ScalarPagePayload::Words64(arr),
        }
    }

    fn clone_upgraded_words128(&self, slot: usize, raw: u128) -> Self {
        let present_bits = clone_atomic_bitmap(&self.present_bits);
        let null_bits = clone_atomic_bitmap(&self.null_bits);
        let mut arr = match &self.payload {
            ScalarPagePayload::Words128(existing) => existing.read().clone(),
            _ => vec![0u128; SCALAR_PAGE_ROWS as usize].into_boxed_slice(),
        };
        if let Some(cell) = arr.get_mut(slot) {
            *cell = raw;
        }
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if let Some(p) = present_bits.get(wi) {
            p.fetch_or(mask, Ordering::Release);
        }
        if let Some(n) = null_bits.get(wi) {
            n.fetch_and(!mask, Ordering::Release);
        }
        Self {
            present_bits,
            null_bits,
            all_present_non_null: AtomicBool::new(false),
            payload: ScalarPagePayload::Words128(RwLock::new(arr)),
        }
    }

    #[inline]
    fn set_null_atomic(&self, slot: usize) {
        self.all_present_non_null.store(false, Ordering::Release);
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if let Some(n) = self.null_bits.get(wi) {
            n.fetch_or(mask, Ordering::Release);
        }
        if let Some(p) = self.present_bits.get(wi) {
            p.fetch_or(mask, Ordering::Release);
        }
    }

    #[inline]
    fn try_set_u64_atomic(&self, slot: usize, raw: u64) -> bool {
        let ScalarPagePayload::Words64(arr) = &self.payload else {
            return false;
        };
        if let Some(cell) = arr.get(slot) {
            cell.store(raw, Ordering::Release);
        }
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if let Some(n) = self.null_bits.get(wi) {
            n.fetch_and(!mask, Ordering::Release);
        }
        if let Some(p) = self.present_bits.get(wi) {
            p.fetch_or(mask, Ordering::Release);
        }
        true
    }

    #[inline]
    fn try_set_u128_atomic(&self, slot: usize, raw: u128) -> bool {
        let ScalarPagePayload::Words128(arr_lock) = &self.payload else {
            return false;
        };
        {
            let mut arr = arr_lock.write();
            if let Some(cell) = arr.get_mut(slot) {
                *cell = raw;
            }
        }
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if let Some(n) = self.null_bits.get(wi) {
            n.fetch_and(!mask, Ordering::Release);
        }
        if let Some(p) = self.present_bits.get(wi) {
            p.fetch_or(mask, Ordering::Release);
        }
        true
    }

    #[inline]
    fn clear_atomic(&self, slot: usize) {
        self.all_present_non_null.store(false, Ordering::Release);
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if let Some(p) = self.present_bits.get(wi) {
            p.fetch_and(!mask, Ordering::Release);
        }
        if let Some(n) = self.null_bits.get(wi) {
            n.fetch_and(!mask, Ordering::Release);
        }
    }

    #[inline]
    fn read_int_atomic(&self, slot: usize) -> DenseIntSlot {
        if self.all_present_non_null.load(Ordering::Acquire) {
            if let ScalarPagePayload::Words64(arr) = &self.payload {
                return arr.get(slot).map_or(DenseIntSlot::Missing, |cell| {
                    DenseIntSlot::Int(cell.load(Ordering::Acquire) as i64)
                });
            }
        }
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if self
            .present_bits
            .get(wi)
            .is_none_or(|w| (w.load(Ordering::Acquire) & mask) == 0)
        {
            return DenseIntSlot::Missing;
        }
        if self
            .null_bits
            .get(wi)
            .is_some_and(|w| (w.load(Ordering::Acquire) & mask) != 0)
        {
            return DenseIntSlot::Null;
        }
        match &self.payload {
            ScalarPagePayload::AllNull => DenseIntSlot::Null,
            ScalarPagePayload::Words64(arr) => arr.get(slot).map_or(DenseIntSlot::Missing, |cell| {
                DenseIntSlot::Int(cell.load(Ordering::Acquire) as i64)
            }),
            _ => DenseIntSlot::Missing,
        }
    }

    #[inline]
    fn read_value_atomic(&self, slot: usize, kind: ScalarKind) -> Option<Value> {
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if self
            .present_bits
            .get(wi)
            .is_none_or(|w| (w.load(Ordering::Acquire) & mask) == 0)
        {
            return None;
        }
        if self
            .null_bits
            .get(wi)
            .is_some_and(|w| (w.load(Ordering::Acquire) & mask) != 0)
        {
            return Some(Value::Null);
        }
        match &self.payload {
            ScalarPagePayload::AllNull => Some(Value::Null),
            ScalarPagePayload::Words64(arr) => arr.get(slot).map(|cell| kind.decode_u64(cell.load(Ordering::Acquire))),
            ScalarPagePayload::Words128(arr_lock) => arr_lock.read().get(slot).map(|&raw| kind.decode_u128(raw)),
        }
    }
}

type DensePagesSnap = (u64, Arc<Vec<Option<Arc<ScalarPage>>>>);

/// 64-stripe sparse paged scalar column store (`PagedTypedColumnSlice`).
/// Unbounded `row_id` range, zero-copy in-place concurrent updates (`O(1)` per row),
/// and NULL-grouped page allocation (all-NULL pages allocate 0 value bytes).
#[derive(Debug)]
pub struct PagedScalarColumn {
    kind: ScalarKind,
    stripes: Box<[RwLock<HashMap<u64, Arc<ScalarPage>>>]>,
    page_count: AtomicU64,
    page_epoch: AtomicU64,
    has_oversized_page: AtomicBool,
    dense_pages: RwLock<DensePagesSnap>,
}

impl PagedScalarColumn {
    fn new(kind: ScalarKind) -> Self {
        let stripes: Vec<RwLock<HashMap<u64, Arc<ScalarPage>>>> =
            (0..SCALAR_STRIPES).map(|_| RwLock::new(HashMap::new())).collect();
        Self {
            kind,
            stripes: stripes.into_boxed_slice(),
            page_count: AtomicU64::new(0),
            page_epoch: AtomicU64::new(1),
            has_oversized_page: AtomicBool::new(false),
            dense_pages: RwLock::new((0, Arc::new(Vec::new()))),
        }
    }

    #[inline]
    fn stripe_of(&self, page_id: u64) -> Option<&RwLock<HashMap<u64, Arc<ScalarPage>>>> {
        self.stripes.get((page_id as usize) & (SCALAR_STRIPES - 1))
    }

    #[inline]
    fn note_structural_page_change(&self, page_id: u64) {
        if page_id >= DENSE_PAGE_SNAP_LIMIT as u64 {
            self.has_oversized_page.store(true, Ordering::Release);
        }
        self.page_epoch.fetch_add(1, Ordering::AcqRel);
    }

    #[inline]
    pub fn upsert_value(&self, row_id: u64, val: &Value) -> bool {
        let page_id = row_id / SCALAR_PAGE_ROWS;
        let slot = (row_id % SCALAR_PAGE_ROWS) as usize;
        let Some(stripe) = self.stripe_of(page_id) else {
            return false;
        };
        if matches!(val, Value::Null) {
            {
                let map = stripe.read();
                if let Some(page) = map.get(&page_id) {
                    page.set_null_atomic(slot);
                    return true;
                }
            }
            let mut map = stripe.write();
            if let Some(page) = map.get(&page_id) {
                page.set_null_atomic(slot);
                return true;
            }
            let page = Arc::new(ScalarPage::new_all_null());
            page.set_null_atomic(slot);
            map.insert(page_id, page);
            self.page_count.fetch_add(1, Ordering::Relaxed);
            self.note_structural_page_change(page_id);
            return true;
        }
        if matches!(self.kind, ScalarKind::Uuid | ScalarKind::Timestamp) {
            let Some(raw) = self.kind.encode_u128(val) else {
                return false;
            };
            {
                let map = stripe.read();
                if let Some(page) = map.get(&page_id) {
                    if page.try_set_u128_atomic(slot, raw) {
                        return true;
                    }
                }
            }
            let mut map = stripe.write();
            let is_new = match map.get(&page_id) {
                Some(existing) if existing.try_set_u128_atomic(slot, raw) => return true,
                Some(existing) => {
                    let upgraded = Arc::new(existing.clone_upgraded_words128(slot, raw));
                    map.insert(page_id, upgraded);
                    false
                }
                None => {
                    map.insert(page_id, Arc::new(ScalarPage::new_words128(slot, raw)));
                    true
                }
            };
            if is_new {
                self.page_count.fetch_add(1, Ordering::Relaxed);
            }
            self.note_structural_page_change(page_id);
            return true;
        }
        let Some(raw) = self.kind.encode_u64(val) else {
            return false;
        };
        {
            let map = stripe.read();
            if let Some(page) = map.get(&page_id) {
                if page.try_set_u64_atomic(slot, raw) {
                    return true;
                }
            }
        }
        let mut map = stripe.write();
        let is_new = match map.get(&page_id) {
            Some(existing) if existing.try_set_u64_atomic(slot, raw) => return true,
            Some(existing) => {
                let upgraded = Arc::new(existing.clone_upgraded_words64(slot, raw));
                map.insert(page_id, upgraded);
                false
            }
            None => {
                map.insert(page_id, Arc::new(ScalarPage::new_words64(slot, raw)));
                true
            }
        };
        if is_new {
            self.page_count.fetch_add(1, Ordering::Relaxed);
        }
        self.note_structural_page_change(page_id);
        true
    }

    #[inline]
    pub fn upsert_int_fast(&self, row_id: u64, val: i64) -> bool {
        if !matches!(self.kind, ScalarKind::Int2 | ScalarKind::Int4 | ScalarKind::Int8) {
            return false;
        }
        let page_id = row_id / SCALAR_PAGE_ROWS;
        let slot = (row_id % SCALAR_PAGE_ROWS) as usize;
        let Some(stripe) = self.stripe_of(page_id) else {
            return false;
        };
        let raw = val as u64;
        {
            let map = stripe.read();
            if let Some(page) = map.get(&page_id) {
                if page.try_set_u64_atomic(slot, raw) {
                    return true;
                }
            }
        }
        let mut map = stripe.write();
        let is_new = match map.get(&page_id) {
            Some(existing) if existing.try_set_u64_atomic(slot, raw) => return true,
            Some(existing) => {
                let upgraded = Arc::new(existing.clone_upgraded_words64(slot, raw));
                map.insert(page_id, upgraded);
                false
            }
            None => {
                map.insert(page_id, Arc::new(ScalarPage::new_words64(slot, raw)));
                true
            }
        };
        if is_new {
            self.page_count.fetch_add(1, Ordering::Relaxed);
        }
        self.note_structural_page_change(page_id);
        true
    }

    #[inline]
    pub fn delete_row(&self, row_id: u64) {
        let page_id = row_id / SCALAR_PAGE_ROWS;
        let slot = (row_id % SCALAR_PAGE_ROWS) as usize;
        if let Some(stripe) = self.stripe_of(page_id) {
            let map = stripe.read();
            if let Some(page) = map.get(&page_id) {
                page.clear_atomic(slot);
            }
        }
    }

    /// Alias of [`Self::get_int`] for Range-TopK callers.
    #[inline]
    pub fn get(&self, row_id: u64) -> DenseIntSlot {
        self.get_int(row_id)
    }

    /// Look up `row_id` as an integer for `M5` Range-TopK (`DenseIntSlot`).
    #[inline]
    pub fn get_int(&self, row_id: u64) -> DenseIntSlot {
        let page_id = row_id / SCALAR_PAGE_ROWS;
        let slot = (row_id % SCALAR_PAGE_ROWS) as usize;
        let Some(stripe) = self.stripe_of(page_id) else {
            return DenseIntSlot::Missing;
        };
        let map = stripe.read();
        let Some(page) = map.get(&page_id) else {
            return DenseIntSlot::Missing;
        };
        page.read_int_atomic(slot)
    }

    /// Scan `row_ids` using one `shared_dense_pages_for_epoch` snapshot (`O(1)` slice indexing
    /// with zero per-row `RwLock` or `HashMap` probes when `page_id < DENSE_PAGE_SNAP_LIMIT`).
    #[inline]
    pub fn for_each_int_fast(&self, row_ids: &[u64], mut visit: impl FnMut(u64, DenseIntSlot)) {
        if let Some((_, pages)) = self.shared_dense_pages_for_epoch(0) {
            for &row_id in row_ids {
                let page_id = row_id / SCALAR_PAGE_ROWS;
                let slot = (row_id % SCALAR_PAGE_ROWS) as usize;
                let val = usize::try_from(page_id)
                    .ok()
                    .and_then(|idx| pages.get(idx))
                    .and_then(Option::as_ref)
                    .map_or(DenseIntSlot::Missing, |page| page.read_int_atomic(slot));
                visit(row_id, val);
            }
            return;
        }
        for &row_id in row_ids {
            visit(row_id, self.get_int(row_id));
        }
    }

    /// Scan a contiguous affine PK `row_id` span (`start_row_id .. start_row_id + count`)
    /// with a single page snapshot (`O(1)` per row) and emit `(offset, row_id, DenseIntSlot)`.
    #[inline]
    pub fn for_each_int_affine_pk_range(
        &self,
        start_row_id: u64,
        count: usize,
        mut visit: impl FnMut(usize, u64, DenseIntSlot),
    ) {
        if count == 0 {
            return;
        }
        if let Some((_, pages)) = self.shared_dense_pages_for_epoch(self.page_epoch.load(Ordering::Acquire)) {
            let mut offset = 0usize;
            while offset < count {
                let cur_rid = start_row_id + offset as u64;
                let page_id = cur_rid / SCALAR_PAGE_ROWS;
                let start_slot = (cur_rid % SCALAR_PAGE_ROWS) as usize;
                let page_rem = (SCALAR_PAGE_ROWS as usize) - start_slot;
                let take = page_rem.min(count - offset);
                let page_opt = usize::try_from(page_id)
                    .ok()
                    .and_then(|idx| pages.get(idx))
                    .and_then(Option::as_ref);
                match page_opt {
                    Some(page) => {
                        for local in 0..take {
                            let slot = start_slot + local;
                            visit(offset + local, cur_rid + local as u64, page.read_int_atomic(slot));
                        }
                    }
                    None => {
                        for local in 0..take {
                            visit(offset + local, cur_rid + local as u64, DenseIntSlot::Missing);
                        }
                    }
                }
                offset += take;
            }
            return;
        }
        for offset in 0..count {
            let rid = start_row_id + offset as u64;
            visit(offset, rid, self.get_int(rid));
        }
    }

    /// Scan an explicit mapped slice of `row_ids` (skipping holes `rid == 0`) with a single
    /// page snapshot and emit `(offset_from_start, row_id, DenseIntSlot)`.
    #[inline]
    pub fn for_each_int_mapped_pk_range(&self, row_ids: &[u64], mut visit: impl FnMut(usize, u64, DenseIntSlot)) {
        if row_ids.is_empty() {
            return;
        }
        if let Some((_, pages)) = self.shared_dense_pages_for_epoch(self.page_epoch.load(Ordering::Acquire)) {
            let mut last_page: Option<(usize, &ScalarPage)> = None;
            for (offset, &row_id) in row_ids.iter().enumerate() {
                if row_id == 0 {
                    continue;
                }
                let Ok(page_idx) = usize::try_from(row_id / SCALAR_PAGE_ROWS) else {
                    visit(offset, row_id, DenseIntSlot::Missing);
                    continue;
                };
                let slot = (row_id % SCALAR_PAGE_ROWS) as usize;
                let page_opt = match last_page {
                    Some((cached_idx, page)) if cached_idx == page_idx => Some(page),
                    _ => pages.get(page_idx).and_then(Option::as_deref).map(|p| {
                        last_page = Some((page_idx, p));
                        p
                    }),
                };
                let val = page_opt.map_or(DenseIntSlot::Missing, |page| page.read_int_atomic(slot));
                visit(offset, row_id, val);
            }
            return;
        }
        for (offset, &row_id) in row_ids.iter().enumerate() {
            if row_id == 0 {
                continue;
            }
            visit(offset, row_id, self.get_int(row_id));
        }
    }

    /// Seal any completely filled non-NULL `Words64` page so subsequent `read_int_atomic`
    /// probes skip bitmap checks and go straight to the value array.
    pub fn seal_full_non_null_pages(&self) {
        for stripe in self.stripes.iter() {
            let map = stripe.read();
            for page in map.values() {
                if let ScalarPagePayload::Words64(_) = &page.payload {
                    let full = page.present_bits.iter().all(|w| w.load(Ordering::Acquire) == u64::MAX)
                        && page.null_bits.iter().all(|w| w.load(Ordering::Acquire) == 0);
                    if full {
                        page.all_present_non_null.store(true, Ordering::Release);
                    }
                }
            }
        }
    }

    /// Look up `row_id` as a typed SQL `Value` (`None` when `row_id` is absent/untracked).
    #[inline]
    pub fn get_value(&self, row_id: u64) -> Option<Value> {
        let page_id = row_id / SCALAR_PAGE_ROWS;
        let slot = (row_id % SCALAR_PAGE_ROWS) as usize;
        let stripe = self.stripe_of(page_id)?;
        let map = stripe.read();
        let page = map.get(&page_id)?;
        page.read_value_atomic(slot, self.kind)
    }

    fn shared_dense_pages_for_epoch(&self, _cur_epoch: u64) -> Option<DensePagesSnap> {
        if self.has_oversized_page.load(Ordering::Acquire) {
            return None;
        }
        {
            let guard = self.dense_pages.read();
            let target = self.page_epoch.load(Ordering::Acquire);
            if guard.0 == target && guard.0 != 0 {
                return Some((guard.0, Arc::clone(&guard.1)));
            }
        }
        let mut guard = self.dense_pages.write();
        if self.has_oversized_page.load(Ordering::Acquire) {
            return None;
        }
        let target_epoch = self.page_epoch.load(Ordering::Acquire);
        if guard.0 == target_epoch && guard.0 != 0 {
            return Some((guard.0, Arc::clone(&guard.1)));
        }
        let mut entries: Vec<(usize, Arc<ScalarPage>)> = Vec::new();
        let mut max_page_idx: Option<usize> = None;
        for stripe in self.stripes.iter() {
            let map = stripe.read();
            for (&pid, page) in map.iter() {
                let Ok(idx) = usize::try_from(pid) else {
                    self.has_oversized_page.store(true, Ordering::Release);
                    return None;
                };
                if idx >= DENSE_PAGE_SNAP_LIMIT {
                    self.has_oversized_page.store(true, Ordering::Release);
                    return None;
                }
                max_page_idx = Some(max_page_idx.map_or(idx, |m| m.max(idx)));
                entries.push((idx, Arc::clone(page)));
            }
        }
        let after_epoch = self.page_epoch.load(Ordering::Acquire);
        if after_epoch != target_epoch {
            return None;
        }
        let dense_vec = match max_page_idx {
            None => Vec::new(),
            Some(max_idx) => {
                let mut v = vec![None; max_idx + 1];
                for (idx, page) in entries {
                    if let Some(slot) = v.get_mut(idx) {
                        *slot = Some(page);
                    }
                }
                v
            }
        };
        let arc = Arc::new(dense_vec);
        *guard = (after_epoch, Arc::clone(&arc));
        Some((after_epoch, arc))
    }

    /// Lock-free steady-state lookup using a thread-local `DensePagesSnap` when `page_id < DENSE_PAGE_SNAP_LIMIT`.
    #[inline]
    fn get_value_with_snap(&self, row_id: u64, snap_slot: &mut Option<DensePagesSnap>) -> Option<Value> {
        let page_id = row_id / SCALAR_PAGE_ROWS;
        let Ok(page_idx) = usize::try_from(page_id) else {
            return self.get_value(row_id);
        };
        if page_idx >= DENSE_PAGE_SNAP_LIMIT || self.has_oversized_page.load(Ordering::Acquire) {
            return self.get_value(row_id);
        }
        let cur_epoch = self.page_epoch.load(Ordering::Acquire);
        let snap = match snap_slot {
            Some((ep, arc)) if *ep == cur_epoch => arc,
            _ => match self.shared_dense_pages_for_epoch(cur_epoch) {
                Some(refreshed) => {
                    *snap_slot = Some(refreshed);
                    match snap_slot.as_ref() {
                        Some((_, arc)) => arc,
                        None => return self.get_value(row_id),
                    }
                }
                None => return self.get_value(row_id),
            },
        };
        let page = snap.get(page_idx).and_then(Option::as_ref)?;
        page.read_value_atomic((row_id % SCALAR_PAGE_ROWS) as usize, self.kind)
    }

    #[inline]
    pub fn pages(&self) -> u64 {
        self.page_count.load(Ordering::Relaxed)
    }

    /// Aggregate all present rows across every stripe in this `PagedScalarColumn`
    /// when `self.kind` is an integer column (`Int2`/`Int4`/`Int8`).
    /// Returns `(present_rows, non_null_rows, sum_i128, min_i64, max_i64)`.
    pub fn aggregate_int_pages(&self) -> Option<(u64, u64, i128, Option<i64>, Option<i64>)> {
        if !matches!(self.kind, ScalarKind::Int2 | ScalarKind::Int4 | ScalarKind::Int8) {
            return None;
        }
        let mut present_rows = 0u64;
        let mut non_null = 0u64;
        let mut sum_i128 = 0i128;
        let mut min_i64: Option<i64> = None;
        let mut max_i64: Option<i64> = None;

        for stripe in self.stripes.iter() {
            let map = stripe.read();
            for page in map.values() {
                for wi in 0..SCALAR_PAGE_WORDS {
                    let p = page.present_bits.get(wi).map_or(0, |w| w.load(Ordering::Acquire));
                    if p == 0 {
                        continue;
                    }
                    let n = page.null_bits.get(wi).map_or(0, |w| w.load(Ordering::Acquire)) & p;
                    present_rows = present_rows.checked_add(u64::from(p.count_ones()))?;
                    let mut valid = p & !n;
                    if valid == 0 {
                        continue;
                    }
                    let ScalarPagePayload::Words64(ref arr) = page.payload else {
                        return None;
                    };
                    non_null = non_null.checked_add(u64::from(valid.count_ones()))?;
                    let base = wi * 64;
                    if valid == u64::MAX {
                        let chunk = arr.get(base..base + 64)?;
                        for cell in chunk {
                            let v = cell.load(Ordering::Acquire) as i64;
                            sum_i128 = sum_i128.checked_add(i128::from(v))?;
                            min_i64 = Some(min_i64.map_or(v, |m| m.min(v)));
                            max_i64 = Some(max_i64.map_or(v, |m| m.max(v)));
                        }
                    } else {
                        while valid != 0 {
                            let bit = valid.trailing_zeros() as usize;
                            valid &= valid - 1;
                            let v = arr.get(base + bit)?.load(Ordering::Acquire) as i64;
                            sum_i128 = sum_i128.checked_add(i128::from(v))?;
                            min_i64 = Some(min_i64.map_or(v, |m| m.min(v)));
                            max_i64 = Some(max_i64.map_or(v, |m| m.max(v)));
                        }
                    }
                }
            }
        }

        Some((present_rows, non_null, sum_i128, min_i64, max_i64))
    }

    #[inline]
    fn accumulate_scalar_page_word_range(
        page: &ScalarPage,
        first_wi: usize,
        last_wi: usize,
        first_slot: usize,
        last_slot: usize,
        present_rows: &mut u64,
        non_null: &mut u64,
        sum_i128: &mut i128,
        min_i64: &mut Option<i64>,
        max_i64: &mut Option<i64>,
    ) -> Option<()> {
        let words64 = match &page.payload {
            ScalarPagePayload::AllNull => None,
            ScalarPagePayload::Words64(arr) => Some(arr),
            ScalarPagePayload::Words128(_) => return None,
        };
        for wi in first_wi..=last_wi {
            let lo_bit = if wi == first_wi { first_slot & 63 } else { 0 };
            let hi_bit = if wi == last_wi { last_slot & 63 } else { 63 };
            let lo_mask = u64::MAX << lo_bit;
            let hi_mask = if hi_bit == 63 {
                u64::MAX
            } else {
                (1u64 << (hi_bit + 1)) - 1
            };
            let mask = lo_mask & hi_mask;

            let p = page.present_bits.get(wi).map_or(0, |w| w.load(Ordering::Acquire)) & mask;
            if p == 0 {
                continue;
            }
            let n = page.null_bits.get(wi).map_or(0, |w| w.load(Ordering::Acquire)) & p;
            *present_rows = present_rows.checked_add(u64::from(p.count_ones()))?;
            let mut valid = p & !n;
            if valid == 0 {
                continue;
            }
            let arr = words64?;
            *non_null = non_null.checked_add(u64::from(valid.count_ones()))?;
            let base = wi * 64;
            if valid == u64::MAX {
                let chunk = arr.get(base..base + 64)?;
                for cell in chunk {
                    let v = cell.load(Ordering::Acquire) as i64;
                    *sum_i128 = sum_i128.checked_add(i128::from(v))?;
                    *min_i64 = Some(min_i64.map_or(v, |m| m.min(v)));
                    *max_i64 = Some(max_i64.map_or(v, |m| m.max(v)));
                }
            } else {
                while valid != 0 {
                    let bit = valid.trailing_zeros() as usize;
                    valid &= valid - 1;
                    let v = arr.get(base + bit)?.load(Ordering::Acquire) as i64;
                    *sum_i128 = sum_i128.checked_add(i128::from(v))?;
                    *min_i64 = Some(min_i64.map_or(v, |m| m.min(v)));
                    *max_i64 = Some(max_i64.map_or(v, |m| m.max(v)));
                }
            }
        }
        Some(())
    }

    /// Aggregate a contiguous inclusive `[start_row_id, end_row_id]` span directly across
    /// `ScalarPage` bitmaps and 64-bit integer arrays with zero RocksDB reads or allocations.
    pub fn aggregate_int_contiguous_row_ids(
        &self,
        start_row_id: u64,
        end_row_id: u64,
    ) -> Option<(u64, u64, i128, Option<i64>, Option<i64>)> {
        if !matches!(self.kind, ScalarKind::Int2 | ScalarKind::Int4 | ScalarKind::Int8) {
            return None;
        }
        if start_row_id > end_row_id {
            return Some((0, 0, 0, None, None));
        }
        let first_page = start_row_id / SCALAR_PAGE_ROWS;
        let last_page = end_row_id / SCALAR_PAGE_ROWS;
        let last_page_idx = usize::try_from(last_page).ok()?;
        let dense_snap = (!self.has_oversized_page.load(Ordering::Acquire) && last_page_idx < DENSE_PAGE_SNAP_LIMIT)
            .then(|| self.shared_dense_pages_for_epoch(self.page_epoch.load(Ordering::Acquire)))
            .flatten();

        let mut present_rows = 0u64;
        let mut non_null = 0u64;
        let mut sum_i128 = 0i128;
        let mut min_i64: Option<i64> = None;
        let mut max_i64: Option<i64> = None;

        for page_id in first_page..=last_page {
            let first_slot = if page_id == first_page {
                (start_row_id % SCALAR_PAGE_ROWS) as usize
            } else {
                0
            };
            let last_slot = if page_id == last_page {
                (end_row_id % SCALAR_PAGE_ROWS) as usize
            } else {
                SCALAR_PAGE_ROWS as usize - 1
            };
            let first_wi = first_slot >> 6;
            let last_wi = last_slot >> 6;

            if let Some((_, ref pages)) = dense_snap {
                let Some(Some(page)) = pages.get(page_id as usize) else {
                    continue;
                };
                Self::accumulate_scalar_page_word_range(
                    page,
                    first_wi,
                    last_wi,
                    first_slot,
                    last_slot,
                    &mut present_rows,
                    &mut non_null,
                    &mut sum_i128,
                    &mut min_i64,
                    &mut max_i64,
                )?;
            } else {
                let stripe = self.stripe_of(page_id)?;
                let map = stripe.read();
                let Some(page) = map.get(&page_id) else {
                    continue;
                };
                Self::accumulate_scalar_page_word_range(
                    page,
                    first_wi,
                    last_wi,
                    first_slot,
                    last_slot,
                    &mut present_rows,
                    &mut non_null,
                    &mut sum_i128,
                    &mut min_i64,
                    &mut max_i64,
                )?;
            }
        }
        Some((present_rows, non_null, sum_i128, min_i64, max_i64))
    }

    /// Aggregate an explicit list of `row_ids` from this integer `PagedScalarColumn`.
    pub fn aggregate_int_selected_row_ids(
        &self,
        row_ids: &[u64],
    ) -> Option<(u64, u64, i128, Option<i64>, Option<i64>)> {
        let (expected, present, non_null, sum_i128, min_i64, max_i64) =
            self.aggregate_int_dense_map_slice(row_ids, false)?;
        if present != expected {
            return None;
        }
        Some((present, non_null, sum_i128, min_i64, max_i64))
    }

    /// Aggregate a slice from [`DenseIntRowMap`] (`has_holes` skips zero `row_id` slots),
    /// returning `(expected_rows, present_rows, non_null, sum_i128, min_i64, max_i64)`.
    /// Uses an L2-resident selection bitmap + sequential `ScalarPage` sweep when `row_ids.len() >= 4_096`
    /// to eliminate random DRAM cache misses and `Value` boxing on non-affine bulk tables.
    pub fn aggregate_int_dense_map_slice(
        &self,
        row_ids: &[u64],
        has_holes: bool,
    ) -> Option<(u64, u64, u64, i128, Option<i64>, Option<i64>)> {
        if !matches!(self.kind, ScalarKind::Int2 | ScalarKind::Int4 | ScalarKind::Int8) {
            return None;
        }
        if row_ids.is_empty() {
            return Some((0, 0, 0, 0, None, None));
        }
        if row_ids.len() >= 4_096 && !self.has_oversized_page.load(Ordering::Acquire) {
            if let Some((_, pages)) = self.shared_dense_pages_for_epoch(self.page_epoch.load(Ordering::Acquire)) {
                let total_words = pages.len().checked_mul(SCALAR_PAGE_WORDS)?;
                if total_words > 0 && total_words <= DENSE_PAGE_SNAP_LIMIT * SCALAR_PAGE_WORDS {
                    let mut sel_bits = vec![0u64; total_words];
                    let mut expected_rows = 0u64;
                    let mut min_page = usize::MAX;
                    let mut max_page = 0usize;
                    let mut ok_bitmap = true;
                    for &rid in row_ids {
                        if rid == 0 {
                            if has_holes {
                                continue;
                            }
                            return None;
                        }
                        let Some(wi) = usize::try_from(rid >> 6).ok() else {
                            ok_bitmap = false;
                            break;
                        };
                        let Some(slot_word) = sel_bits.get_mut(wi) else {
                            ok_bitmap = false;
                            break;
                        };
                        let bit = 1u64 << (rid & 63);
                        if (*slot_word & bit) != 0 {
                            ok_bitmap = false;
                            break;
                        }
                        *slot_word |= bit;
                        expected_rows += 1;
                        let pid = wi >> 6;
                        if pid < min_page {
                            min_page = pid;
                        }
                        if pid > max_page {
                            max_page = pid;
                        }
                    }
                    if ok_bitmap {
                        if expected_rows == 0 {
                            return Some((0, 0, 0, 0, None, None));
                        }
                        let mut present_rows = 0u64;
                        let mut non_null = 0u64;
                        let mut sum_i128 = 0i128;
                        let mut min_i64: Option<i64> = None;
                        let mut max_i64: Option<i64> = None;
                        for pid in min_page..=max_page {
                            let page_base = pid * SCALAR_PAGE_WORDS;
                            let mut page_opt: Option<&ScalarPage> = None;
                            for wi in 0..SCALAR_PAGE_WORDS {
                                let mask = *sel_bits.get(page_base + wi)?;
                                if mask == 0 {
                                    continue;
                                }
                                let page = match page_opt {
                                    Some(p) => p,
                                    None => {
                                        let p = pages.get(pid).and_then(Option::as_ref)?.as_ref();
                                        page_opt = Some(p);
                                        p
                                    }
                                };
                                let p = page.present_bits.get(wi)?.load(Ordering::Acquire) & mask;
                                if p != mask {
                                    return None;
                                }
                                let n = page.null_bits.get(wi)?.load(Ordering::Acquire) & mask;
                                present_rows = present_rows.checked_add(u64::from(mask.count_ones()))?;
                                let mut valid = mask & !n;
                                if valid == 0 {
                                    continue;
                                }
                                let ScalarPagePayload::Words64(arr) = &page.payload else {
                                    return None;
                                };
                                non_null = non_null.checked_add(u64::from(valid.count_ones()))?;
                                let base = wi * 64;
                                if valid == u64::MAX {
                                    let chunk = arr.get(base..base + 64)?;
                                    for cell in chunk {
                                        let v = cell.load(Ordering::Acquire) as i64;
                                        sum_i128 = sum_i128.checked_add(i128::from(v))?;
                                        min_i64 = Some(min_i64.map_or(v, |m| m.min(v)));
                                        max_i64 = Some(max_i64.map_or(v, |m| m.max(v)));
                                    }
                                } else {
                                    while valid != 0 {
                                        let bit = valid.trailing_zeros() as usize;
                                        valid &= valid - 1;
                                        let v = arr.get(base + bit)?.load(Ordering::Acquire) as i64;
                                        sum_i128 = sum_i128.checked_add(i128::from(v))?;
                                        min_i64 = Some(min_i64.map_or(v, |m| m.min(v)));
                                        max_i64 = Some(max_i64.map_or(v, |m| m.max(v)));
                                    }
                                }
                            }
                        }
                        return Some((expected_rows, present_rows, non_null, sum_i128, min_i64, max_i64));
                    }
                }
            }
        }
        let snap = (!self.has_oversized_page.load(Ordering::Acquire))
            .then(|| self.shared_dense_pages_for_epoch(self.page_epoch.load(Ordering::Acquire)))
            .flatten();
        let mut expected_rows = 0u64;
        let mut present_rows = 0u64;
        let mut non_null = 0u64;
        let mut sum_i128 = 0i128;
        let mut min_i64: Option<i64> = None;
        let mut max_i64: Option<i64> = None;
        for &rid in row_ids {
            if rid == 0 {
                if has_holes {
                    continue;
                }
                return None;
            }
            expected_rows += 1;
            let slot_val = if let Some((_, ref pages)) = snap {
                let page_id = rid / SCALAR_PAGE_ROWS;
                let slot = (rid % SCALAR_PAGE_ROWS) as usize;
                usize::try_from(page_id)
                    .ok()
                    .and_then(|idx| pages.get(idx))
                    .and_then(Option::as_ref)
                    .map_or(DenseIntSlot::Missing, |page| page.read_int_atomic(slot))
            } else {
                self.get_int(rid)
            };
            match slot_val {
                DenseIntSlot::Missing => return None,
                DenseIntSlot::Null => {
                    present_rows += 1;
                }
                DenseIntSlot::Int(v) => {
                    present_rows += 1;
                    non_null += 1;
                    sum_i128 = sum_i128.checked_add(i128::from(v))?;
                    min_i64 = Some(min_i64.map_or(v, |m| m.min(v)));
                    max_i64 = Some(max_i64.map_or(v, |m| m.max(v)));
                }
            }
        }
        Some((expected_rows, present_rows, non_null, sum_i128, min_i64, max_i64))
    }
}

const DICT_MAX_DISTINCT: usize = 254;

#[derive(Debug, Clone)]
struct DictPage {
    present_bits: [u64; SCALAR_PAGE_WORDS],
    null_bits: [u64; SCALAR_PAGE_WORDS],
    codes: Option<Box<[u8]>>,
}

impl DictPage {
    fn new() -> Self {
        Self {
            present_bits: [0u64; SCALAR_PAGE_WORDS],
            null_bits: [0u64; SCALAR_PAGE_WORDS],
            codes: None,
        }
    }

    #[inline]
    fn set_null(&mut self, slot: usize) {
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if let Some(p) = self.present_bits.get_mut(wi) {
            *p |= mask;
        }
        if let Some(n) = self.null_bits.get_mut(wi) {
            *n |= mask;
        }
    }

    #[inline]
    fn set_code(&mut self, slot: usize, code: u8) {
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        let arr = self
            .codes
            .get_or_insert_with(|| vec![0u8; SCALAR_PAGE_ROWS as usize].into_boxed_slice());
        if let Some(cell) = arr.get_mut(slot) {
            *cell = code;
        }
        if let Some(p) = self.present_bits.get_mut(wi) {
            *p |= mask;
        }
        if let Some(n) = self.null_bits.get_mut(wi) {
            *n &= !mask;
        }
    }

    #[inline]
    fn clear(&mut self, slot: usize) {
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        if let Some(p) = self.present_bits.get_mut(wi) {
            *p &= !mask;
        }
        if let Some(n) = self.null_bits.get_mut(wi) {
            *n &= !mask;
        }
    }
}

/// 64-stripe sparse dictionary-coded column store for low-cardinality strings (`<= 254` distinct).
#[derive(Debug)]
pub struct PagedDictColumn {
    stripes: Box<[RwLock<HashMap<u64, DictPage>>]>,
    dict: RwLock<Vec<Value>>,
    rev: RwLock<HashMap<String, u8>>,
    overflowed: AtomicBool,
    page_count: AtomicU64,
}

impl PagedDictColumn {
    fn new() -> Self {
        let stripes: Vec<RwLock<HashMap<u64, DictPage>>> =
            (0..SCALAR_STRIPES).map(|_| RwLock::new(HashMap::new())).collect();
        Self {
            stripes: stripes.into_boxed_slice(),
            dict: RwLock::new(Vec::new()),
            rev: RwLock::new(HashMap::new()),
            overflowed: AtomicBool::new(false),
            page_count: AtomicU64::new(0),
        }
    }

    #[inline]
    fn stripe_of(&self, page_id: u64) -> Option<&RwLock<HashMap<u64, DictPage>>> {
        self.stripes.get((page_id as usize) & (SCALAR_STRIPES - 1))
    }

    fn intern(&self, val: &Value) -> Option<u8> {
        let Value::String(s) = val else {
            return None;
        };
        if self.overflowed.load(Ordering::Acquire) {
            return None;
        }
        if let Some(&code) = self.rev.read().get(s.as_str()) {
            return Some(code);
        }
        let mut rev = self.rev.write();
        if let Some(&code) = rev.get(s.as_str()) {
            return Some(code);
        }
        let mut dict = self.dict.write();
        if dict.len() >= DICT_MAX_DISTINCT {
            self.overflowed.store(true, Ordering::Release);
            return None;
        }
        let code = dict.len() as u8;
        dict.push(val.clone());
        rev.insert(s.clone(), code);
        Some(code)
    }

    fn upsert_value(&self, row_id: u64, val: &Value) -> bool {
        let page_id = row_id / SCALAR_PAGE_ROWS;
        let slot = (row_id % SCALAR_PAGE_ROWS) as usize;
        let Some(stripe) = self.stripe_of(page_id) else {
            return false;
        };
        match val {
            Value::Null => {
                let mut map = stripe.write();
                let page = map.entry(page_id).or_insert_with(|| {
                    self.page_count.fetch_add(1, Ordering::Relaxed);
                    DictPage::new()
                });
                page.set_null(slot);
                true
            }
            Value::String(_) => {
                let Some(code) = self.intern(val) else {
                    return false;
                };
                let mut map = stripe.write();
                let page = map.entry(page_id).or_insert_with(|| {
                    self.page_count.fetch_add(1, Ordering::Relaxed);
                    DictPage::new()
                });
                page.set_code(slot, code);
                true
            }
            _ => false,
        }
    }

    fn delete_row(&self, row_id: u64) {
        let page_id = row_id / SCALAR_PAGE_ROWS;
        let slot = (row_id % SCALAR_PAGE_ROWS) as usize;
        let Some(stripe) = self.stripe_of(page_id) else {
            return;
        };
        let mut map = stripe.write();
        if let Some(page) = map.get_mut(&page_id) {
            page.clear(slot);
        }
    }

    #[inline]
    pub fn get_value(&self, row_id: u64) -> Option<Value> {
        let page_id = row_id / SCALAR_PAGE_ROWS;
        let slot = (row_id % SCALAR_PAGE_ROWS) as usize;
        let wi = slot >> 6;
        let mask = 1u64 << (slot & 63);
        let stripe = self.stripe_of(page_id)?;
        let map = stripe.read();
        let page = map.get(&page_id)?;
        if page.present_bits.get(wi).is_none_or(|w| (*w & mask) == 0) {
            return None;
        }
        if page.null_bits.get(wi).is_some_and(|w| (*w & mask) != 0) {
            return Some(Value::Null);
        }
        let code = page.codes.as_ref()?.get(slot).copied()?;
        self.dict.read().get(code as usize).cloned()
    }
}

/// Filter-side index structure owned under a per-column `RwLock` (separate from
/// the 64-stripe `PagedScalarColumn` so point-projection reads/updates never
/// contend with filter structures).
#[derive(Debug)]
struct ColumnFilterState {
    table_bloom: CompactBloom,
    blocks: BTreeMap<u64, CompactBlockZone>,
    low_card: Option<LowCardValueGroups>,
    point_index: Option<HashMap<Vec<u8>, Vec<u64>>>,
    hll: HyperLogLog,
    live_rows: u64,
    null_rows: u64,
    mutations_since_build: u64,
}

/// Materialized implicit storage accelerator for one `(table, column)`.
pub struct ImplicitColumnAccel {
    pub column_name: String,
    pub column_index: usize,
    tier: AtomicU8,
    has_filter: AtomicBool,
    filter: RwLock<Option<ColumnFilterState>>,
    pub dense_scalar: Option<Arc<PagedScalarColumn>>,
    pub paged_dict: Option<Arc<PagedDictColumn>>,
    stats: Arc<ColumnWorkloadStats>,
}

impl ImplicitColumnAccel {
    #[inline]
    pub fn tier(&self) -> SmfiIndexTier {
        SmfiIndexTier::from_u8(self.tier.load(Ordering::Acquire))
    }

    /// Backwards-compatible accessor for `M5` Range-TopK (`DenseIntSlot`).
    #[inline]
    pub fn dense_int(&self) -> Option<&PagedScalarColumn> {
        self.dense_scalar.as_deref()
    }

    /// Project a single value from either `PagedScalarColumn` or `PagedDictColumn`.
    #[inline]
    pub fn get_projected_value(&self, row_id: u64) -> Option<Value> {
        if let Some(slice) = &self.dense_scalar {
            return slice.get_value(row_id);
        }
        self.paged_dict.as_ref().and_then(|d| d.get_value(row_id))
    }

    /// True when this column holds a RAM projection slice (`PagedScalarColumn` or `PagedDictColumn`).
    #[inline]
    pub fn has_projected_slice(&self) -> bool {
        self.dense_scalar.is_some() || self.paged_dict.is_some()
    }
}

/// Per-table linearizability & hotness state.
struct TableSmfiState {
    schema_gen: AtomicU64,
    base_untracked_epoch: AtomicU64,
    base_row_counter: AtomicU64,
    tracked_inserts: AtomicU64,
    invalidated: AtomicBool,
    row_cache_misses: AtomicU64,
    building: AtomicBool,
    table_hash: u64,
    row_lock_hash: u64,
    cached_counter_epoch: AtomicU64,
    cached_r_cnt: AtomicU64,
    counter_refresh_lock: Mutex<()>,
    columns: RwLock<HashMap<String, Arc<ImplicitColumnAccel>>>,
    col_by_idx: RwLock<Vec<Option<Arc<ImplicitColumnAccel>>>>,
    col_by_idx_snap: RwLock<Arc<Vec<Option<Arc<ImplicitColumnAccel>>>>>,
    col_snap_epoch: AtomicU64,
}

impl TableSmfiState {
    fn new(
        table_name: &str,
        schema_gen: u64,
        untracked_epoch: u64,
        counter_epoch: u64,
        row_counter: u64,
        width: usize,
    ) -> Self {
        let initial_cols = vec![None; width];
        Self {
            schema_gen: AtomicU64::new(schema_gen),
            base_untracked_epoch: AtomicU64::new(untracked_epoch),
            base_row_counter: AtomicU64::new(row_counter),
            tracked_inserts: AtomicU64::new(0),
            invalidated: AtomicBool::new(false),
            row_cache_misses: AtomicU64::new(0),
            building: AtomicBool::new(false),
            table_hash: super::write_gate::WriteGate::counter_table_hash(table_name),
            row_lock_hash: super::row_locks::table_hash(table_name),
            cached_counter_epoch: AtomicU64::new(counter_epoch),
            cached_r_cnt: AtomicU64::new(row_counter),
            counter_refresh_lock: Mutex::new(()),
            columns: RwLock::new(HashMap::new()),
            col_by_idx: RwLock::new(initial_cols.clone()),
            col_by_idx_snap: RwLock::new(Arc::new(initial_cols)),
            col_snap_epoch: AtomicU64::new(1),
        }
    }

    #[inline]
    fn matches_engine_for_point_pk(&self, engine: &StorageEngine) -> bool {
        !self.invalidated.load(Ordering::Acquire)
            && self.schema_gen.load(Ordering::Acquire) == engine.smfi_table_ddl_generation_by_hash(self.table_hash)
            && self.base_untracked_epoch.load(Ordering::Acquire)
                == engine.row_locks().untracked_table_epoch_by_hash(self.row_lock_hash)
    }

    #[inline]
    fn matches_engine(&self, engine: &StorageEngine, table_name: &str) -> bool {
        if self.invalidated.load(Ordering::Acquire) {
            return false;
        }
        let s_gen = engine.smfi_table_ddl_generation_by_hash(self.table_hash);
        if self.schema_gen.load(Ordering::Acquire) != s_gen {
            return false;
        }
        let u_ep = engine.row_locks().untracked_table_epoch_by_hash(self.row_lock_hash);
        if self.base_untracked_epoch.load(Ordering::Acquire) != u_ep {
            return false;
        }
        let cur_ce = engine.counter_change_epoch_by_hash(self.table_hash);
        let r_cnt = if cur_ce == self.cached_counter_epoch.load(Ordering::Acquire) {
            self.cached_r_cnt.load(Ordering::Acquire)
        } else {
            let _refresh = self.counter_refresh_lock.lock();
            let ce1 = engine.counter_change_epoch_by_hash(self.table_hash);
            if ce1 == self.cached_counter_epoch.load(Ordering::Acquire) {
                self.cached_r_cnt.load(Ordering::Acquire)
            } else {
                let fresh = engine.row_counter_high_water(table_name).unwrap_or(0);
                let ce2 = engine.counter_change_epoch_by_hash(self.table_hash);
                if ce2 == ce1 {
                    self.cached_r_cnt.store(fresh, Ordering::Release);
                    self.cached_counter_epoch.store(ce1, Ordering::Release);
                }
                fresh
            }
        };
        let expected_r_cnt = self
            .base_row_counter
            .load(Ordering::Acquire)
            .saturating_add(self.tracked_inserts.load(Ordering::Acquire));
        expected_r_cnt == r_cnt && !self.invalidated.load(Ordering::Acquire)
    }
}

/// Per-`(table, column)` lock-free workload & hit counters.
#[derive(Debug, Default)]
struct ColumnWorkloadStats {
    eq_queries: AtomicU64,
    range_queries: AtomicU64,
    topk_queries: AtomicU64,
    point_proj_queries: AtomicU64,
    bloom_lookups: AtomicU64,
    bloom_short_circuits: AtomicU64,
    point_hits: AtomicU64,
    blocks_evaluated: AtomicU64,
    blocks_skipped: AtomicU64,
    dense_topk_hits: AtomicU64,
    point_proj_hits: AtomicU64,
    tier_transitions: AtomicU64,
}

/// Diagnostic snapshot row exposed to `pg_stat_smfi` (15 columns, preserved verbatim).
#[derive(Debug, Clone)]
pub struct SmfiColumnStatSnapshot {
    pub table_name: String,
    pub column_name: String,
    pub eq_queries: u64,
    pub range_queries: u64,
    pub topk_queries: u64,
    pub has_bloom: bool,
    pub has_zone_map: bool,
    pub has_point_index: bool,
    pub has_dense_int: bool,
    pub micro_blocks: u64,
    pub bloom_short_circuits: u64,
    pub point_hits: u64,
    pub blocks_evaluated: u64,
    pub blocks_skipped: u64,
    pub dense_topk_hits: u64,
}

/// Extended adaptive tier telemetry exposed to `pg_stat_smfi_tiers` and `EXPLAIN (STORAGE)`.
#[derive(Debug, Clone)]
pub struct SmfiTierSnapshot {
    pub table_name: String,
    pub column_name: String,
    pub index_tier: &'static str,
    pub distinct_estimate: u64,
    pub null_grouped_rows: u64,
    pub value_groups: u64,
    pub paged_chunks: u64,
    pub point_proj_hits: u64,
    pub tier_transitions: u64,
}

/// Result of consulting SMFI before scanning RocksDB.
pub enum SmfiScanPlan {
    /// Bloom filter, Low-Card Value Group, or Zone Map proved 0 rows can match.
    Empty,
    /// Exact or block-pruned sorted `row_id` candidate list ready for targeted fetch.
    CandidateRowIds(Vec<u64>),
}

#[derive(Clone)]
struct CleanDecodedIntSlice {
    stamp: (u64, u64),
    columns: Vec<usize>,
    rows: Arc<Vec<[Option<i64>; 4]>>,
}

struct IntAggSliceCache {
    observations: AtomicU64,
    slice: RwLock<Option<CleanDecodedIntSlice>>,
}

/// Epoch-validated live `RowId` snapshot for O(1) unordered `LIMIT/OFFSET` jumps on non-PK tables.
#[derive(Clone)]
struct LiveRowIdsCache {
    stamp: (u64, u64),
    row_ids: Arc<Vec<u64>>,
}

/// Pre-sorted fixed-integer entry for O(1) deep `ORDER BY ... OFFSET` and O(log N) tuple keyset seeks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct OrderPermEntry {
    pub(crate) key0: i64,
    pub(crate) key1: i64,
    pub(crate) row_id: u64,
}

#[derive(Clone)]
struct CleanOrderPermSlice {
    stamp: (u64, u64),
    entries: Arc<Vec<OrderPermEntry>>,
}

struct OrderPermSliceCache {
    observations: AtomicU64,
    slice: RwLock<Option<CleanOrderPermSlice>>,
}

const MAX_ORDER_PERM_ROWS: u64 = 250_000;
const MAX_LIVE_ROW_IDS_CACHE_ROWS: u64 = 500_000;
const MAX_NUMERIC_AGG_CACHE_TABLES: usize = 128;

/// Exact integer column summary over either a whole table or a single shard segment.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct NumericColSummary {
    pub non_null: u64,
    pub sum_i128: i128,
    pub min_i64: Option<i64>,
    pub max_i64: Option<i64>,
}

impl NumericColSummary {
    #[inline]
    pub fn record(&mut self, value: i64) {
        self.non_null = self.non_null.saturating_add(1);
        self.sum_i128 = self.sum_i128.saturating_add(i128::from(value));
        self.min_i64 = Some(match self.min_i64 {
            Some(prev) => prev.min(value),
            None => value,
        });
        self.max_i64 = Some(match self.max_i64 {
            Some(prev) => prev.max(value),
            None => value,
        });
    }

    pub fn merge_from(&mut self, other: &Self) {
        self.non_null = self.non_null.saturating_add(other.non_null);
        self.sum_i128 = self.sum_i128.saturating_add(other.sum_i128);
        if let Some(omin) = other.min_i64 {
            self.min_i64 = Some(match self.min_i64 {
                Some(prev) => prev.min(omin),
                None => omin,
            });
        }
        if let Some(omax) = other.max_i64 {
            self.max_i64 = Some(match self.max_i64 {
                Some(prev) => prev.max(omax),
                None => omax,
            });
        }
    }
}

/// Per-shard RocksDB `[start_key, end_key)` zone map for integer columns.
#[derive(Clone, Debug)]
pub(crate) struct SegmentZoneMap {
    pub start_key: Vec<u8>,
    pub end_key: Vec<u8>,
    pub row_count: u64,
    pub col_stats: HashMap<usize, NumericColSummary>,
}

/// Equi-width logical integer PK bucket summary (`512` buckets max) for `O(1)`
/// folding + boundary-only ART range lookups across non-monotonic RocksDB key order.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PkValueBucket {
    pub row_count: u64,
    pub non_null: u64,
    pub sum_i128: i128,
    pub min_i64: Option<i64>,
    pub max_i64: Option<i64>,
}

impl PkValueBucket {
    #[inline]
    pub fn record_row(&mut self, agg_val: Option<i64>) {
        self.row_count = self.row_count.saturating_add(1);
        if let Some(value) = agg_val {
            self.non_null = self.non_null.saturating_add(1);
            self.sum_i128 = self.sum_i128.saturating_add(i128::from(value));
            self.min_i64 = Some(self.min_i64.map_or(value, |prev| prev.min(value)));
            self.max_i64 = Some(self.max_i64.map_or(value, |prev| prev.max(value)));
        }
    }

    pub fn merge_from(&mut self, other: &Self) {
        self.row_count = self.row_count.saturating_add(other.row_count);
        self.non_null = self.non_null.saturating_add(other.non_null);
        self.sum_i128 = self.sum_i128.saturating_add(other.sum_i128);
        if let Some(omin) = other.min_i64 {
            self.min_i64 = Some(self.min_i64.map_or(omin, |prev| prev.min(omin)));
        }
        if let Some(omax) = other.max_i64 {
            self.max_i64 = Some(self.max_i64.map_or(omax, |prev| prev.max(omax)));
        }
    }
}

/// Table-wide logical PK bucket partition map (`pk_min..=pk_max` split into `<= 512` buckets).
#[derive(Clone, Debug)]
pub(crate) struct PkValueBuckets {
    pub pk_min: i64,
    pub pk_max: i64,
    pub bucket_width: u64,
    pub buckets: Vec<PkValueBucket>,
}

impl PkValueBuckets {
    pub const NUM_BUCKETS: usize = 512;

    pub fn new(pk_min: i64, pk_max: i64) -> Option<Self> {
        if pk_min > pk_max {
            return None;
        }
        let span = (i128::from(pk_max) - i128::from(pk_min)).saturating_add(1);
        let target = Self::NUM_BUCKETS as i128;
        let width_i128 = ((span + target - 1) / target).max(1);
        let bucket_width = u64::try_from(width_i128).ok()?;
        let count_u128 = ((span as u128).saturating_add(u128::from(bucket_width) - 1)) / u128::from(bucket_width);
        let count = usize::try_from(count_u128).ok()?.clamp(1, Self::NUM_BUCKETS);
        Some(Self {
            pk_min,
            pk_max,
            bucket_width,
            buckets: vec![PkValueBucket::default(); count],
        })
    }

    #[inline]
    pub fn record(&mut self, pk_val: i64, agg_val: Option<i64>) -> bool {
        if pk_val < self.pk_min || pk_val > self.pk_max {
            return false;
        }
        let offset = (i128::from(pk_val) - i128::from(self.pk_min)) as u128;
        let idx = (offset / u128::from(self.bucket_width)) as usize;
        let Some(bucket) = self.buckets.get_mut(idx) else {
            return false;
        };
        bucket.record_row(agg_val);
        true
    }

    #[inline]
    pub fn bucket_bounds(&self, idx: usize) -> (i64, i64) {
        let lo_128 = i128::from(self.pk_min) + i128::from(idx as u64) * i128::from(self.bucket_width);
        let hi_128 = (lo_128 + i128::from(self.bucket_width) - 1).min(i128::from(self.pk_max));
        (lo_128 as i64, hi_128 as i64)
    }

    pub fn merge_from(&mut self, other: &Self) -> bool {
        if self.pk_min != other.pk_min
            || self.pk_max != other.pk_max
            || self.bucket_width != other.bucket_width
            || self.buckets.len() != other.buckets.len()
        {
            return false;
        }
        for (dst, src) in self.buckets.iter_mut().zip(&other.buckets) {
            dst.merge_from(src);
        }
        true
    }
}

/// Epoch-validated numeric aggregate & zone-map cache for uncached `M3` / range scans.
#[derive(Clone, Debug)]
pub(crate) struct TableNumericAggCache {
    pub stamp: (u64, u64),
    pub row_count: u64,
    pub cols: HashMap<usize, NumericColSummary>,
    pub segments: Vec<SegmentZoneMap>,
    pub pk_buckets: HashMap<usize, PkValueBuckets>,
}

struct TlsSmfiProjEntry {
    smfi_id: u64,
    table_name: String,
    table_state: Arc<TableSmfiState>,
    col_snap_epoch: u64,
    col_by_idx: Arc<Vec<Option<Arc<ImplicitColumnAccel>>>>,
    scalar_snaps: Vec<Option<DensePagesSnap>>,
    local_hits: Vec<u8>,
}

thread_local! {
    static TLS_SMFI_PROJ: RefCell<Vec<TlsSmfiProjEntry>> = const { RefCell::new(Vec::new()) };
}

/// Self-Maintaining Implicit Storage Accelerator manager attached to `StorageEngine`.
pub struct ImplicitSmfiManager {
    smfi_id: u64,
    workload: DashMap<(String, String), Arc<ColumnWorkloadStats>>,
    /// Internal workload counters for projection-only columns (only surfaced to
    /// `workload` if materialized as non-PK user accelerators).
    proj_misses: DashMap<(String, usize), ProjectionDemand>,
    /// Scans that found a table unsuitable for what they were to build.
    fruitless: DashMap<(String, BuildKind), Verdict>,
    tables: DashMap<String, Arc<TableSmfiState>>,
    int_agg_slices: DashMap<String, IntAggSliceCache>,
    live_row_ids_slices: DashMap<String, LiveRowIdsCache>,
    order_slices: DashMap<(String, usize, usize), OrderPermSliceCache>,
    numeric_agg_cache: DashMap<String, Arc<TableNumericAggCache>>,
    active_table_count: AtomicUsize,
    table_bloom: AtomicU64,
    dir_lock: Mutex<()>,
}

impl Default for ImplicitSmfiManager {
    fn default() -> Self {
        Self::new()
    }
}

#[inline]
fn smfi_value_matches_col_type(col_type: &DataType, val: &Value) -> bool {
    match col_type {
        DataType::Int2 | DataType::Int4 | DataType::Int8 => {
            matches!(val, Value::Int2(_) | Value::Int4(_) | Value::Int8(_))
        }
        DataType::Float4 | DataType::Float8 => {
            matches!(val, Value::Float4(f) if !f.is_nan()) || matches!(val, Value::Float8(f) if !f.is_nan())
        }
        DataType::Boolean => matches!(val, Value::Boolean(_)),
        // `Char(n)` (`bpchar`) ignores trailing spaces under SQL `=`, so exclude it from exact byte hashing.
        DataType::Text | DataType::Varchar(_) => matches!(val, Value::String(_)),
        DataType::Date => matches!(val, Value::Date(_)),
        DataType::Time => matches!(val, Value::Time(_)),
        DataType::Timestamp | DataType::Timestamptz => matches!(val, Value::Timestamp(_)),
        DataType::Uuid => matches!(val, Value::Uuid(_)),
        _ => false,
    }
}

#[inline]
fn smfi_predicate_type_compatible(col_type: &DataType, pred: &AnalyzedPredicate) -> bool {
    match pred.op {
        PredicateOp::IsNull | PredicateOp::IsNotNull => !matches!(col_type, DataType::Char(_)),
        PredicateOp::In => pred
            .value_list
            .iter()
            .all(|v| matches!(v, Value::Null) || smfi_value_matches_col_type(col_type, v)),
        PredicateOp::Between => {
            smfi_value_matches_col_type(col_type, &pred.value)
                && pred
                    .value2
                    .as_ref()
                    .is_some_and(|u| smfi_value_matches_col_type(col_type, u))
        }
        PredicateOp::Eq | PredicateOp::Gt | PredicateOp::GtEq | PredicateOp::Lt | PredicateOp::LtEq => {
            smfi_value_matches_col_type(col_type, &pred.value)
        }
        PredicateOp::NotEq | PredicateOp::Like => false,
    }
}

#[inline]
fn is_low_cardinality(distinct: usize, non_null_rows: usize) -> bool {
    if distinct <= LOW_CARD_MAX_DISTINCT {
        return true;
    }
    distinct <= LOW_CARD_RATIO_MAX_DISTINCT && distinct.saturating_mul(50) <= non_null_rows
}

/// Test surface: the table scans the calling thread made to build accelerators.
#[cfg(test)]
pub(crate) mod scan_work {
    use std::cell::Cell;

    thread_local! {
        static SCANS: Cell<u64> = const { Cell::new(0) };
        static ROWS: Cell<u64> = const { Cell::new(0) };
    }

    pub(super) fn note_scan() {
        SCANS.set(SCANS.get() + 1);
    }

    pub(super) fn note_row() {
        ROWS.set(ROWS.get() + 1);
    }

    /// `(scans, rows read)` since the last call.
    pub fn take() -> (u64, u64) {
        (SCANS.take(), ROWS.take())
    }
}

/// Lookups that did not find a column in memory since the last scan made to put it there.
#[derive(Debug, Default)]
struct ProjectionDemand {
    misses: AtomicU64,
    scanned: AtomicBool,
}

impl ProjectionDemand {
    /// Count `misses` more. True for the caller whose miss makes them enough for a scan of
    /// `rows` rows: a fixed few for the first scan, and in proportion to the table for the
    /// next ones, which are needed when a write dropped what the last one had built.
    fn note(&self, misses: u64, rows: u64) -> bool {
        let due = if self.scanned.load(Ordering::Relaxed) {
            (rows / POINT_PROJ_ROWS_PER_MISS).max(POINT_PROJ_WARMUP_MISSES)
        } else {
            POINT_PROJ_WARMUP_MISSES
        };
        let total = self.misses.fetch_add(misses, Ordering::Relaxed).saturating_add(misses);
        let claimed = total >= due && self.misses.swap(0, Ordering::Relaxed) >= due;
        if claimed {
            self.scanned.store(true, Ordering::Relaxed);
        }
        claimed
    }
}

/// What a table scan is for. A scan that finds its table unsuitable is remembered by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum BuildKind {
    /// The values of a column in memory (`PagedScalarColumn`, `PagedDictColumn`).
    Slice(usize),
    /// Any filter on a column.
    Filter(usize),
    /// Value bitmaps or a hash directory, for equality on a column.
    Equality(usize),
    /// The rows sorted by one or two columns.
    OrderPerm(usize, usize),
    LiveRowIds,
}

/// How far a table had come when a scan of it built nothing.
#[derive(Debug, Clone, Copy)]
struct TableMark {
    ddl_generation: u64,
    commits: u64,
    row_ids: u64,
    rows: u64,
    sequence: u64,
}

impl TableMark {
    fn of(engine: &StorageEngine, table_name: &str) -> Self {
        let row_ids = engine.row_counter_high_water(table_name).unwrap_or(0);
        Self {
            ddl_generation: engine.smfi_table_ddl_generation(table_name),
            commits: engine.row_locks().table_epoch(table_name),
            row_ids,
            rows: engine
                .art_indexes()
                .pk_index_len(table_name)
                .map_or(row_ids, |n| n as u64),
            sequence: engine.db().latest_sequence_number(),
        }
    }

    /// Whether about half of the rows may have changed since, or the table was altered or
    /// replaced. A table counts its commits and the row ids it hands out, but not the rows
    /// that a large UPDATE changes. Those show in the keys written to the database beyond
    /// what the counted rows take. Keys written for other tables are among them, which can
    /// only bring the next scan forward.
    fn is_outdated(&self, now: &Self) -> bool {
        if now.ddl_generation != self.ddl_generation {
            return true;
        }
        let commits = now.commits.saturating_sub(self.commits);
        let counted = commits
            .max(now.row_ids.abs_diff(self.row_ids))
            .max(now.rows.abs_diff(self.rows));
        let uncounted = if commits == 0 {
            0
        } else {
            now.sequence
                .saturating_sub(self.sequence)
                .saturating_sub(counted.saturating_mul(KEYS_PER_CHANGED_ROW))
        };
        counted.max(uncounted) >= (self.rows / 2).max(1)
    }
}

/// Why a scan built nothing.
#[derive(Debug, Clone, Copy)]
struct Verdict {
    /// The table when the scan began.
    mark: TableMark,
    /// The row that was in the way, if it took no more than one: a NULL in a sort column, a
    /// NaN. The verdict falls with it, however little else has changed.
    row: Option<u64>,
    /// Sequence number of the database when `row` was last known to be in the way.
    row_seen_at: u64,
}

impl BuildKind {
    /// Whether row `row_id`, which kept this from being built, still does.
    fn is_blocked_by(self, engine: &StorageEngine, table_name: &str, row_id: u64) -> Result<bool> {
        let key = format!("data:{table_name}:{row_id}");
        let db = engine.db();
        let Some(raw) = db
            .get_pinned(key.as_bytes())
            .map_err(|e| crate::Error::storage(format!("SMFI row check error: {e}")))?
        else {
            return Ok(false);
        };
        let stored = engine.decode_stored_ref(key.as_bytes(), &raw)?;
        let missing = engine.missing_values(table_name)?;
        let value = |col| super::prefix_decode::decode_tuple_numeric_column_value(&stored, col, missing.as_deref());
        let sorts = |col| matches!(value(col), Some(DecodedNumericValue::Int(_)));
        Ok(match self {
            Self::OrderPerm(first, second) => !(sorts(first) && (second == usize::MAX || sorts(second))),
            Self::Slice(col) | Self::Filter(col) | Self::Equality(col) => {
                matches!(value(col), Some(DecodedNumericValue::Float(f)) if f.is_nan())
            }
            Self::LiveRowIds => false,
        })
    }
}

#[derive(Clone)]
struct BuildTarget {
    col_idx: usize,
    col_name: String,
    want_filter: bool,
    want_point_dir: bool,
    want_scalar_slice: bool,
    want_dict_slice: bool,
}

impl ImplicitSmfiManager {
    pub fn new() -> Self {
        Self {
            smfi_id: NEXT_SMFI_ID.fetch_add(1, Ordering::Relaxed),
            workload: DashMap::new(),
            proj_misses: DashMap::new(),
            fruitless: DashMap::new(),
            tables: DashMap::new(),
            int_agg_slices: DashMap::new(),
            live_row_ids_slices: DashMap::new(),
            order_slices: DashMap::new(),
            numeric_agg_cache: DashMap::new(),
            active_table_count: AtomicUsize::new(0),
            table_bloom: AtomicU64::new(0),
            dir_lock: Mutex::new(()),
        }
    }

    /// Remember that a scan of `table_name`, begun at `mark`, could not build `kind`, and the
    /// `row` that was in the way if it was a single one.
    fn note_fruitless(&self, table_name: &str, kind: BuildKind, mark: TableMark, row: Option<u64>) {
        if self.fruitless.len() >= MAX_FRUITLESS_BUILDS {
            self.fruitless.clear();
        }
        let verdict = Verdict {
            mark,
            row,
            row_seen_at: mark.sequence,
        };
        self.fruitless.insert((table_name.to_string(), kind), verdict);
    }

    /// Whether an earlier scan could not build `kind` and the table is still much the same.
    fn is_fruitless(&self, engine: &StorageEngine, table_name: &str, kind: BuildKind) -> bool {
        let key = (table_name.to_string(), kind);
        let Some(verdict) = self.fruitless.get(&key).map(|verdict| *verdict) else {
            return false;
        };
        let now = TableMark::of(engine, table_name);
        if verdict.mark.is_outdated(&now) {
            self.fruitless.remove(&key);
            return false;
        }
        // Nothing was written since the row was last looked at, or no row is to blame.
        let Some(row) = verdict.row.filter(|_| verdict.row_seen_at != now.sequence) else {
            return true;
        };
        if kind.is_blocked_by(engine, table_name, row).unwrap_or(true) {
            if let Some(mut latest) = self.fruitless.get_mut(&key) {
                if latest.row == verdict.row {
                    latest.row_seen_at = now.sequence;
                }
            }
            return true;
        }
        self.fruitless.remove(&key);
        false
    }

    /// Start over with `table_name`: forget what earlier scans could not build and which
    /// columns they were for. `ANALYZE` does this, after changes too small to show by
    /// themselves that a scan is worth another try.
    pub fn forget_fruitless_scans(&self, table_name: &str) {
        self.fruitless.retain(|(table, _), _| table != table_name);
        self.proj_misses.retain(|(table, _), _| table != table_name);
    }

    #[inline]
    fn table_bloom_bit(table_name: &str) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in table_name.as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        1u64 << ((h ^ (h >> 32)) & 63)
    }

    #[inline]
    fn may_have_table(&self, table_name: &str) -> bool {
        self.active_table_count.load(Ordering::Acquire) > 0
            && (self.table_bloom.load(Ordering::Acquire) & Self::table_bloom_bit(table_name)) != 0
    }

    fn refresh_table_directory_locked(&self) {
        let mut mask = 0u64;
        let mut count = 0usize;
        for entry in &self.tables {
            mask |= Self::table_bloom_bit(entry.key());
            count += 1;
        }
        if count == 0 {
            self.active_table_count.store(0, Ordering::SeqCst);
            self.table_bloom.store(0, Ordering::SeqCst);
        } else {
            self.table_bloom.store(mask, Ordering::SeqCst);
            self.active_table_count.store(count, Ordering::SeqCst);
        }
    }

    pub(crate) fn note_int_agg_observation(&self, table_name: &str) -> u64 {
        if let Some(entry) = self.int_agg_slices.get(table_name) {
            return entry.observations.fetch_add(1, Ordering::Relaxed).saturating_add(1);
        }
        let entry = self
            .int_agg_slices
            .entry(table_name.to_string())
            .or_insert_with(|| IntAggSliceCache {
                observations: AtomicU64::new(0),
                slice: RwLock::new(None),
            });
        entry.observations.fetch_add(1, Ordering::Relaxed).saturating_add(1)
    }

    pub(crate) fn get_clean_int_agg_slice(
        &self,
        table_name: &str,
        stamp: (u64, u64),
        columns: &[usize],
    ) -> Option<Arc<Vec<[Option<i64>; 4]>>> {
        let entry = self.int_agg_slices.get(table_name)?;
        let guard = entry.slice.read();
        let cached = guard.as_ref()?;
        if cached.stamp == stamp && cached.columns.as_slice() == columns {
            Some(Arc::clone(&cached.rows))
        } else {
            None
        }
    }

    pub(crate) fn put_clean_int_agg_slice(
        &self,
        table_name: &str,
        stamp: (u64, u64),
        columns: Vec<usize>,
        rows: Arc<Vec<[Option<i64>; 4]>>,
    ) {
        if let Some(entry) = self.int_agg_slices.get(table_name) {
            *entry.slice.write() = Some(CleanDecodedIntSlice { stamp, columns, rows });
            return;
        }
        let entry = self
            .int_agg_slices
            .entry(table_name.to_string())
            .or_insert_with(|| IntAggSliceCache {
                observations: AtomicU64::new(1),
                slice: RwLock::new(None),
            });
        *entry.slice.write() = Some(CleanDecodedIntSlice { stamp, columns, rows });
    }

    pub(crate) fn lookup_numeric_agg_cache(
        &self,
        engine: &StorageEngine,
        table_name: &str,
    ) -> Option<((u64, u64), Arc<TableNumericAggCache>)> {
        let stamp = Self::current_clean_stamp(engine, table_name)?;
        let entry = Arc::clone(self.numeric_agg_cache.get(table_name)?.value());
        if entry.stamp != stamp || Self::current_clean_stamp(engine, table_name) != Some(stamp) {
            return None;
        }
        Some((stamp, entry))
    }

    pub(crate) fn store_numeric_agg_cache(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        pre_stamp: (u64, u64),
        mut incoming: TableNumericAggCache,
    ) {
        if incoming.stamp != pre_stamp || Self::current_clean_stamp(engine, table_name) != Some(pre_stamp) {
            return;
        }
        if self.numeric_agg_cache.len() >= MAX_NUMERIC_AGG_CACHE_TABLES
            && !self.numeric_agg_cache.contains_key(table_name)
        {
            self.numeric_agg_cache.clear();
        }
        if let Some(existing_ref) = self.numeric_agg_cache.get(table_name) {
            let existing = existing_ref.value();
            if existing.stamp == pre_stamp
                && existing.row_count == incoming.row_count
                && existing.segments.len() == incoming.segments.len()
                && existing
                    .segments
                    .iter()
                    .zip(&incoming.segments)
                    .all(|(a, b)| a.start_key == b.start_key && a.end_key == b.end_key && a.row_count == b.row_count)
            {
                for (&col_idx, &summary) in &existing.cols {
                    incoming.cols.entry(col_idx).or_insert(summary);
                }
                for (seg_in, seg_ex) in incoming.segments.iter_mut().zip(&existing.segments) {
                    for (&col_idx, &summary) in &seg_ex.col_stats {
                        seg_in.col_stats.entry(col_idx).or_insert(summary);
                    }
                }
                for (&col_idx, buckets) in &existing.pk_buckets {
                    incoming.pk_buckets.entry(col_idx).or_insert_with(|| buckets.clone());
                }
            } else if existing.stamp == pre_stamp && existing.row_count == incoming.row_count {
                if incoming.segments.is_empty() && !existing.segments.is_empty() {
                    incoming.segments = existing.segments.clone();
                }
                for (&col_idx, buckets) in &existing.pk_buckets {
                    incoming.pk_buckets.entry(col_idx).or_insert_with(|| buckets.clone());
                }
            }
        }
        if Self::current_clean_stamp(engine, table_name) == Some(pre_stamp) {
            self.numeric_agg_cache
                .insert(table_name.to_string(), Arc::new(incoming));
        }
    }

    /// Answer an unfiltered integer column aggregate directly from an in-RAM,
    /// incrementally maintained [`PagedScalarColumn`] when clean and complete.
    pub(crate) fn try_aggregate_from_dense_scalar(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        col_name: &str,
    ) -> Option<((u64, u64), u64, NumericColSummary)> {
        if engine.key_manager_ref().is_some() || !self.may_have_table(table_name) {
            return None;
        }
        let stamp = Self::current_clean_stamp(engine, table_name)?;
        let table_entry = Arc::clone(self.tables.get(table_name)?.value());
        if !table_entry.matches_engine(engine, table_name) {
            return None;
        }
        let dense_scalar = {
            let guard = table_entry.columns.read();
            let acc = guard.get(col_name)?;
            Arc::clone(acc.dense_scalar.as_ref()?)
        };
        let (present_rows, non_null, sum_i128, min_i64, max_i64) = dense_scalar.aggregate_int_pages()?;
        if let Some(pk_len) = engine.art_indexes().pk_index_len(table_name) {
            if u64::try_from(pk_len).ok() != Some(present_rows) {
                return None;
            }
        }
        if !table_entry.matches_engine(engine, table_name)
            || Self::current_clean_stamp(engine, table_name) != Some(stamp)
        {
            return None;
        }
        Some((
            stamp,
            present_rows,
            NumericColSummary {
                non_null,
                sum_i128,
                min_i64,
                max_i64,
            },
        ))
    }

    /// Answer an integer PK-range-filtered aggregate directly from an in-RAM, incrementally
    /// maintained [`PagedScalarColumn`] combined with [`ArtIndexManager::pk_index_int_range_resolved`].
    pub(crate) fn try_aggregate_dense_scalar_pk_range(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        col_name: &str,
        pk_type: &DataType,
        q_lo: i64,
        q_hi: i64,
    ) -> Option<((u64, u64), u64, NumericColSummary)> {
        if engine.key_manager_ref().is_some() || !self.may_have_table(table_name) {
            return None;
        }
        let stamp = Self::current_clean_stamp(engine, table_name)?;
        let table_entry = Arc::clone(self.tables.get(table_name)?.value());
        if !table_entry.matches_engine(engine, table_name) {
            return None;
        }
        let dense_scalar = {
            let guard = table_entry.columns.read();
            let acc = guard.get(col_name)?;
            Arc::clone(acc.dense_scalar.as_ref()?)
        };
        let resolved = engine
            .art_indexes()
            .pk_index_int_range_resolved(table_name, pk_type, q_lo, q_hi)?;
        let (expected_count, (present_rows, non_null, sum_i128, min_i64, max_i64)) = match resolved {
            super::art_index::PkIntRangeRowIds::Empty => (0, (0, 0, 0, None, None)),
            super::art_index::PkIntRangeRowIds::Contiguous {
                start_row_id,
                end_row_id,
            } => {
                let count = end_row_id.checked_sub(start_row_id)?.checked_add(1)?;
                (
                    count,
                    dense_scalar.aggregate_int_contiguous_row_ids(start_row_id, end_row_id)?,
                )
            }
            super::art_index::PkIntRangeRowIds::DenseMapSlice {
                map,
                start_idx,
                end_idx,
                has_holes,
            } => {
                let slice = map.row_ids.get(start_idx..=end_idx)?;
                let (exp, pres, nn, s, mn, mx) = dense_scalar.aggregate_int_dense_map_slice(slice, has_holes)?;
                (exp, (pres, nn, s, mn, mx))
            }
            super::art_index::PkIntRangeRowIds::RowIds(ids) => {
                let count = ids.len() as u64;
                (count, dense_scalar.aggregate_int_selected_row_ids(&ids)?)
            }
        };
        if present_rows != expected_count {
            return None;
        }
        if !table_entry.matches_engine(engine, table_name)
            || Self::current_clean_stamp(engine, table_name) != Some(stamp)
        {
            return None;
        }
        Some((
            stamp,
            present_rows,
            NumericColSummary {
                non_null,
                sum_i128,
                min_i64,
                max_i64,
            },
        ))
    }

    /// Pre-warm lock-free in-memory `PagedScalarColumn` slices for up to 4 non-PK
    /// integer columns on `table_name` so subsequent cold and post-OLTP
    /// `COUNT(*)` / `SUM` / `AVG` / `MIN` / `MAX` aggregates (and PK-range scans) stay sub-millisecond.
    pub fn warm_int_scalar_slices_for_table(&self, engine: &StorageEngine, table_name: &str, schema: &Schema) {
        if engine.key_manager_ref().is_some() || Self::current_clean_stamp(engine, table_name).is_none() {
            return;
        }
        let Some(pk_len) = engine.art_indexes().pk_index_len(table_name) else {
            return;
        };
        if pk_len == 0 || pk_len > 2_000_000 {
            return;
        }
        let pk_cols: Vec<String> = engine.art_indexes().pk_index_columns(table_name).unwrap_or_default();
        let existing_table = self
            .tables
            .get(table_name)
            .filter(|t| t.matches_engine(engine, table_name))
            .map(|t| Arc::clone(t.value()));
        let mut targets: Vec<BuildTarget> = Vec::new();
        for (col_idx, col) in schema.columns.iter().enumerate() {
            if col.primary_key
                || pk_cols.iter().any(|c| c == &col.name)
                || col.storage_mode != ColumnStorageMode::Default
                || !matches!(col.data_type, DataType::Int2 | DataType::Int4 | DataType::Int8)
            {
                continue;
            }
            let already_has_scalar = existing_table.as_ref().is_some_and(|t| {
                t.columns
                    .read()
                    .get(&col.name)
                    .is_some_and(|acc| acc.dense_scalar.is_some())
            });
            if already_has_scalar {
                continue;
            }
            targets.push(BuildTarget {
                col_idx,
                col_name: col.name.clone(),
                want_filter: false,
                want_point_dir: false,
                want_scalar_slice: true,
                want_dict_slice: false,
            });
            if targets.len() >= 4 {
                break;
            }
        }
        if !targets.is_empty() {
            let _ = self.build_columns_for_table(engine, table_name, schema, &targets);
        }
        engine.art_indexes().warm_pk_dense_int_map(table_name);
    }

    fn stats_for(&self, table: &str, col: &str) -> Arc<ColumnWorkloadStats> {
        let key = (table.to_string(), col.to_string());
        if let Some(existing) = self.workload.get(&key) {
            return Arc::clone(existing.value());
        }
        Arc::clone(
            self.workload
                .entry(key)
                .or_insert_with(|| Arc::new(ColumnWorkloadStats::default()))
                .value(),
        )
    }

    /// Current linearizable stamp `(schema_generation, mutation_fingerprint)` when no
    /// uncommitted writes or branches are active on `table_name`.
    #[inline]
    pub fn current_clean_stamp(engine: &StorageEngine, table_name: &str) -> Option<(u64, u64)> {
        let cardinality_ep = engine.cardinality_read_epoch(table_name)?;
        if engine.is_branch_active()
            || engine.has_uncommitted_writes_for_table(table_name)
            || engine.row_locks().has_in_flight_mutation(table_name)
            || super::ddl_journal::current_non_empty().is_some_and(|j| j.touched_table(table_name))
        {
            return None;
        }
        let table_hash = super::write_gate::WriteGate::counter_table_hash(table_name);
        let schema_gen = engine.smfi_table_ddl_generation_by_hash(table_hash);
        let table_ep = engine.row_locks().table_epoch(table_name);
        let untracked_ep = engine.row_locks().untracked_table_epoch(table_name);
        let counter_ep = engine.counter_change_epoch_by_hash(table_hash);
        let row_cnt = engine.row_counter_high_water(table_name).unwrap_or(0);
        if engine.has_uncommitted_writes_for_table(table_name) || engine.row_locks().has_in_flight_mutation(table_name)
        {
            return None;
        }
        let fingerprint = table_ep
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .wrapping_add(untracked_ep.wrapping_mul(0xBF58_476D_1CE4_E5B9))
            .wrapping_add(cardinality_ep.wrapping_mul(0x94D0_49BB_1331_11EB))
            .wrapping_add(counter_ep.wrapping_mul(0x517C_C1B7_2722_0A95))
            .wrapping_add(row_cnt);
        Some((schema_gen, fingerprint))
    }

    /// Return an epoch-validated live `RowId` snapshot for O(1) deep `LIMIT/OFFSET` jumps.
    pub(crate) fn get_or_build_live_row_ids(
        &self,
        engine: &StorageEngine,
        table_name: &str,
    ) -> Result<Option<Arc<Vec<u64>>>> {
        if engine.key_manager_ref().is_some() {
            return Ok(None);
        }
        let Some(stamp) = Self::current_clean_stamp(engine, table_name) else {
            return Ok(None);
        };
        if let Some(cached) = self.live_row_ids_slices.get(table_name) {
            if cached.stamp == stamp {
                return Ok(Some(Arc::clone(&cached.row_ids)));
            }
        }
        let row_cnt = engine.row_counter_high_water(table_name).unwrap_or(0);
        if row_cnt > MAX_LIVE_ROW_IDS_CACHE_ROWS || self.is_fruitless(engine, table_name, BuildKind::LiveRowIds) {
            return Ok(None);
        }
        let mark = TableMark::of(engine, table_name);
        let prefix = format!("data:{}:", table_name);
        let prefix_bytes = prefix.as_bytes();
        #[cfg(test)]
        scan_work::note_scan();
        let mut iter = engine.raw_prefix_iterator_for_smfi(prefix_bytes);
        let mut row_ids = Vec::with_capacity(usize::try_from(row_cnt.min(65_536)).unwrap_or(1024));
        while iter.valid() {
            #[cfg(test)]
            scan_work::note_row();
            let Some(key) = iter.key() else {
                break;
            };
            if !key.starts_with(prefix_bytes) {
                break;
            }
            let Some(row_id_bytes) = key.get(prefix_bytes.len()..) else {
                iter.next();
                continue;
            };
            if let Some(row_id) = parse_ascii_u64(row_id_bytes) {
                if u64::try_from(row_ids.len()).unwrap_or(u64::MAX) >= MAX_LIVE_ROW_IDS_CACHE_ROWS {
                    self.note_fruitless(table_name, BuildKind::LiveRowIds, mark, None);
                    return Ok(None);
                }
                row_ids.push(row_id);
            }
            iter.next();
        }
        iter.status()
            .map_err(|e| crate::Error::storage(format!("SMFI live row-id scan error: {e}")))?;
        if Self::current_clean_stamp(engine, table_name) != Some(stamp) {
            return Ok(None);
        }
        let arc = Arc::new(row_ids);
        self.live_row_ids_slices.insert(
            table_name.to_string(),
            LiveRowIdsCache {
                stamp,
                row_ids: Arc::clone(&arc),
            },
        );
        Ok(Some(arc))
    }

    /// Return a cached or freshly built epoch-validated sorted `(col0, col1, row_id)` permutation
    /// for non-null fixed integer columns (`Int2`/`Int4`/`Int8`), accelerating deep `OFFSET` and
    /// tuple-keyset pagination to `O(1)` / `O(log N)`.
    pub(crate) fn get_or_build_order_perm(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        col0: usize,
        col1: Option<usize>,
        force_build: bool,
    ) -> Result<Option<Arc<Vec<OrderPermEntry>>>> {
        if engine.key_manager_ref().is_some() {
            return Ok(None);
        }
        let is_eligible_col = |idx: usize| -> bool {
            schema.columns.get(idx).is_some_and(|c| {
                c.storage_mode == ColumnStorageMode::Default
                    && matches!(c.data_type, DataType::Int2 | DataType::Int4 | DataType::Int8)
            })
        };
        if !is_eligible_col(col0) || col1.is_some_and(|c1| !is_eligible_col(c1)) {
            return Ok(None);
        }
        let Some(stamp) = Self::current_clean_stamp(engine, table_name) else {
            return Ok(None);
        };
        let key = (table_name.to_string(), col0, col1.unwrap_or(usize::MAX));
        if let Some(entry) = self.order_slices.get(&key) {
            {
                let guard = entry.slice.read();
                if let Some(cached) = guard.as_ref() {
                    if cached.stamp == stamp {
                        return Ok(Some(Arc::clone(&cached.entries)));
                    }
                }
            }
            let obs = entry.observations.fetch_add(1, Ordering::Relaxed).saturating_add(1);
            if !force_build && obs < 2 {
                return Ok(None);
            }
        } else {
            let inserted = self
                .order_slices
                .entry(key.clone())
                .or_insert_with(|| OrderPermSliceCache {
                    observations: AtomicU64::new(0),
                    slice: RwLock::new(None),
                });
            let obs = inserted.observations.fetch_add(1, Ordering::Relaxed).saturating_add(1);
            if !force_build && obs < 2 {
                return Ok(None);
            }
        }

        let row_cnt = engine.row_counter_high_water(table_name).unwrap_or(0);
        let kind = BuildKind::OrderPerm(key.1, key.2);
        if row_cnt > MAX_ORDER_PERM_ROWS || self.is_fruitless(engine, table_name, kind) {
            return Ok(None);
        }
        let mark = TableMark::of(engine, table_name);
        // A NULL (in `row`) or a row too many: the next query need not read up to it again.
        let unsuitable = |row: Option<u64>| {
            self.note_fruitless(table_name, kind, mark, row);
            Ok(None)
        };

        let missing = engine.missing_values(table_name)?;
        let missing_ref = missing.as_deref();
        let (cols_sorted, pos0, pos1): (Vec<usize>, usize, Option<usize>) = match col1 {
            None => (vec![col0], 0, None),
            Some(c1) if c1 == col0 => (vec![col0], 0, Some(0)),
            Some(c1) if col0 < c1 => (vec![col0, c1], 0, Some(1)),
            Some(c1) => (vec![c1, col0], 1, Some(0)),
        };

        let prefix = format!("data:{}:", table_name);
        let prefix_bytes = prefix.as_bytes();
        #[cfg(test)]
        scan_work::note_scan();
        let mut iter = engine.raw_prefix_iterator_for_smfi(prefix_bytes);
        let mut decoded = Vec::with_capacity(cols_sorted.len());
        let mut entries = Vec::with_capacity(usize::try_from(row_cnt.min(65_536)).unwrap_or(1024));
        while iter.valid() {
            #[cfg(test)]
            scan_work::note_row();
            let Some(raw_key) = iter.key() else {
                break;
            };
            if !raw_key.starts_with(prefix_bytes) {
                break;
            }
            let Some(row_id_bytes) = raw_key.get(prefix_bytes.len()..) else {
                iter.next();
                continue;
            };
            let Some(row_id) = parse_ascii_u64(row_id_bytes) else {
                iter.next();
                continue;
            };
            let Some(raw_val) = iter.value() else {
                iter.next();
                continue;
            };
            let stored = engine.decode_stored_ref(raw_key, raw_val)?;
            if super::prefix_decode::decode_tuple_numeric_column_values_into(
                &stored,
                &cols_sorted,
                missing_ref,
                &mut decoded,
            )
            .is_none()
            {
                return unsuitable(Some(row_id));
            }
            let Some(DecodedNumericValue::Int(k0)) = decoded.get(pos0).copied() else {
                return unsuitable(Some(row_id));
            };
            let k1 = match pos1 {
                Some(p1) => {
                    let Some(DecodedNumericValue::Int(v1)) = decoded.get(p1).copied() else {
                        return unsuitable(Some(row_id));
                    };
                    v1
                }
                None => 0,
            };
            if u64::try_from(entries.len()).unwrap_or(u64::MAX) >= MAX_ORDER_PERM_ROWS {
                return unsuitable(None);
            }
            entries.push(OrderPermEntry {
                key0: k0,
                key1: k1,
                row_id,
            });
            iter.next();
        }
        iter.status()
            .map_err(|e| crate::Error::storage(format!("SMFI order-perm scan error: {e}")))?;

        if Self::current_clean_stamp(engine, table_name) != Some(stamp) {
            return Ok(None);
        }

        entries.sort_unstable();
        let arc = Arc::new(entries);
        if let Some(cache_entry) = self.order_slices.get(&key) {
            *cache_entry.slice.write() = Some(CleanOrderPermSlice {
                stamp,
                entries: Arc::clone(&arc),
            });
        }
        Ok(Some(arc))
    }

    /// Record workload observations on unindexed predicates and adaptively materialize
    /// or morph (`ZoneBloomOnly` <-> `LowCardGroupedBitmap` <-> `SelectiveHashDirectory`)
    /// column accelerators once hot (`>= 2` scans).
    pub fn observe_and_maybe_prepare_scan(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        predicates: &[AnalyzedPredicate],
    ) {
        if predicates.is_empty() || engine.key_manager_ref().is_some() {
            return;
        }
        if Self::current_clean_stamp(engine, table_name).is_none() {
            return;
        }

        let table_valid = self
            .tables
            .get(table_name)
            .filter(|t| t.matches_engine(engine, table_name))
            .map(|t| Arc::clone(t.value()));

        let mut targets: Vec<BuildTarget> = Vec::new();
        for pred in predicates {
            let Some(col) = schema.columns.get(pred.column_index) else {
                continue;
            };
            if col.storage_mode != ColumnStorageMode::Default {
                continue;
            }
            if engine.art_indexes().find_column_index(table_name, &col.name).is_some() {
                continue;
            }
            let stats = self.stats_for(table_name, &col.name);
            let (eq_cnt, range_cnt) = match pred.op {
                PredicateOp::Eq | PredicateOp::In => (
                    stats.eq_queries.fetch_add(1, Ordering::Relaxed) + 1,
                    stats.range_queries.load(Ordering::Relaxed),
                ),
                PredicateOp::Gt
                | PredicateOp::GtEq
                | PredicateOp::Lt
                | PredicateOp::LtEq
                | PredicateOp::Between
                | PredicateOp::IsNull
                | PredicateOp::IsNotNull => (
                    stats.eq_queries.load(Ordering::Relaxed),
                    stats.range_queries.fetch_add(1, Ordering::Relaxed) + 1,
                ),
                PredicateOp::NotEq | PredicateOp::Like => continue,
            };

            let total_hits = eq_cnt.saturating_add(range_cnt);
            if total_hits < 2 {
                continue;
            }
            // Adaptive hotness rule:
            // - Scans 2..3 build `ZoneBloomOnly` (which auto-promotes immediately to
            //   `LowCardGroupedBitmap` if cardinality is low!).
            // - At `eq_cnt >= 2` (selective equality workload), build point directory
            //   for high-cardinality columns too (and re-promote if previously shed).
            let want_point = eq_cnt >= 2;
            let want_scalar = ScalarKind::from_data_type(&col.data_type).is_some()
                && (range_cnt >= 4 || stats.topk_queries.load(Ordering::Relaxed) >= 1);

            let mut existing_scalar = false;
            let mut has_filter = false;
            let mut has_eq_accel = false;
            if let Some(t) = &table_valid {
                let guard = t.columns.read();
                if let Some(acc) = guard.get(&col.name) {
                    existing_scalar = acc.dense_scalar.is_some();
                    if acc.has_filter.load(Ordering::Acquire) {
                        if let Some(f) = acc.filter.read().as_ref() {
                            has_filter = true;
                            has_eq_accel = f.low_card.is_some()
                                || f.point_index.is_some()
                                || f.live_rows as usize > MAX_HASH_DIR_ROW_ENTRIES;
                        }
                    }
                }
            }
            let up_to_date = |want_point: bool, want_scalar: bool| {
                has_filter && (!want_point || has_eq_accel) && (!want_scalar || existing_scalar)
            };
            if up_to_date(want_point, want_scalar) {
                continue;
            }
            // Something is missing, but it may be what an earlier scan could not build.
            if self.is_fruitless(engine, table_name, BuildKind::Filter(pred.column_index)) {
                continue;
            }
            let want_point = want_point
                && (has_eq_accel || !self.is_fruitless(engine, table_name, BuildKind::Equality(pred.column_index)));
            let want_scalar = want_scalar
                && (existing_scalar || !self.is_fruitless(engine, table_name, BuildKind::Slice(pred.column_index)));

            if !up_to_date(want_point, want_scalar) && !targets.iter().any(|b| b.col_idx == pred.column_index) {
                targets.push(BuildTarget {
                    col_idx: pred.column_index,
                    col_name: col.name.clone(),
                    want_filter: true,
                    want_point_dir: want_point,
                    want_scalar_slice: want_scalar || existing_scalar,
                    want_dict_slice: false,
                });
            }
        }

        if !targets.is_empty() {
            let _ = self.build_columns_for_table(engine, table_name, schema, &targets);
        }
    }

    /// Try to answer or prune an unindexed scan *before* reading RocksDB rows.
    /// Caller MUST re-verify `current_clean_stamp(engine, table_name) == Some(stamp)`
    /// after fetching candidate rows so concurrent writers can never cause a torn read.
    pub fn try_plan_scan(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        predicates: &[AnalyzedPredicate],
    ) -> Option<((u64, u64), SmfiScanPlan)> {
        if predicates.is_empty() {
            return None;
        }
        let stamp = Self::current_clean_stamp(engine, table_name)?;
        if !predicates.iter().all(|p| {
            schema
                .columns
                .get(p.column_index)
                .is_some_and(|c| smfi_predicate_type_compatible(&c.data_type, p))
        }) {
            return None;
        }
        let table_entry = self.tables.get(table_name)?;
        if !table_entry.matches_engine(engine, table_name) {
            return None;
        }
        let cols_guard = table_entry.columns.read();

        let mut best_candidates: Option<Vec<u64>> = None;

        for pred in predicates {
            let Some(col_meta) = schema.columns.get(pred.column_index) else {
                continue;
            };
            if !smfi_predicate_type_compatible(&col_meta.data_type, pred) {
                continue;
            }
            let Some(acc) = cols_guard.get(&pred.column_name) else {
                continue;
            };
            if acc.column_index != pred.column_index || !acc.has_filter.load(Ordering::Acquire) {
                continue;
            }
            let f_guard = acc.filter.read();
            let Some(f) = f_guard.as_ref() else {
                continue;
            };
            let stats = self.stats_for(table_name, &pred.column_name);

            // 1. Table-level Bloom negative fast-out (< 1 µs, 0 RocksDB reads).
            if pred.op == PredicateOp::Eq {
                if let Some(key) = canonical_smfi_key(&pred.value) {
                    stats.bloom_lookups.fetch_add(1, Ordering::Relaxed);
                    if !f.table_bloom.might_contain_bytes(&key) {
                        stats.bloom_short_circuits.fetch_add(1, Ordering::Relaxed);
                        return Some((stamp, SmfiScanPlan::Empty));
                    }
                }
            } else if pred.op == PredicateOp::In && !pred.value_list.is_empty() {
                let mut any_might_match = false;
                let mut all_canonical = true;
                for item in &pred.value_list {
                    if matches!(item, Value::Null) {
                        continue;
                    }
                    if let Some(k) = canonical_smfi_key(item) {
                        stats.bloom_lookups.fetch_add(1, Ordering::Relaxed);
                        if f.table_bloom.might_contain_bytes(&k) {
                            any_might_match = true;
                        }
                    } else {
                        all_canonical = false;
                        break;
                    }
                }
                if all_canonical && !any_might_match {
                    stats.bloom_short_circuits.fetch_add(1, Ordering::Relaxed);
                    return Some((stamp, SmfiScanPlan::Empty));
                }
            }

            // 2. Low-Cardinality Value-Group + NULL-Group Bitmap Tier (`LowCardGroupedBitmap`).
            if let Some(low_card) = &f.low_card {
                if let Some(plan) = low_card.plan_predicate(pred) {
                    stats.point_hits.fetch_add(1, Ordering::Relaxed);
                    match plan {
                        SmfiScanPlan::Empty => return Some((stamp, SmfiScanPlan::Empty)),
                        SmfiScanPlan::CandidateRowIds(ids) => {
                            best_candidates = Some(match best_candidates {
                                None => ids,
                                Some(prev) => intersect_sorted(&prev, &ids),
                            });
                            if best_candidates.as_ref().is_some_and(Vec::is_empty) {
                                return Some((stamp, SmfiScanPlan::Empty));
                            }
                            continue;
                        }
                    }
                }
            }

            // 3. High-Cardinality Selective Hash Directory (`SelectiveHashDirectory`).
            if pred.op == PredicateOp::Eq {
                if let (Some(point_map), Some(key)) = (&f.point_index, canonical_smfi_key(&pred.value)) {
                    stats.point_hits.fetch_add(1, Ordering::Relaxed);
                    match point_map.get(&key) {
                        Some(ids) if !ids.is_empty() => {
                            best_candidates = Some(match best_candidates {
                                None => ids.clone(),
                                Some(prev) => intersect_sorted(&prev, ids),
                            });
                            if best_candidates.as_ref().is_some_and(Vec::is_empty) {
                                return Some((stamp, SmfiScanPlan::Empty));
                            }
                            continue;
                        }
                        _ => return Some((stamp, SmfiScanPlan::Empty)),
                    }
                }
            } else if pred.op == PredicateOp::In && !pred.value_list.is_empty() {
                if let Some(point_map) = &f.point_index {
                    let mut keys = Vec::with_capacity(pred.value_list.len());
                    let mut all_canonical = true;
                    for item in &pred.value_list {
                        if matches!(item, Value::Null) {
                            continue;
                        }
                        if let Some(k) = canonical_smfi_key(item) {
                            keys.push(k);
                        } else {
                            all_canonical = false;
                            break;
                        }
                    }
                    if all_canonical {
                        stats.point_hits.fetch_add(1, Ordering::Relaxed);
                        let mut union_ids = Vec::new();
                        for k in &keys {
                            if let Some(ids) = point_map.get(k) {
                                union_ids.extend_from_slice(ids);
                            }
                        }
                        if union_ids.is_empty() {
                            return Some((stamp, SmfiScanPlan::Empty));
                        }
                        union_ids.sort_unstable();
                        union_ids.dedup();
                        best_candidates = Some(match best_candidates {
                            None => union_ids,
                            Some(prev) => intersect_sorted(&prev, &union_ids),
                        });
                        if best_candidates.as_ref().is_some_and(Vec::is_empty) {
                            return Some((stamp, SmfiScanPlan::Empty));
                        }
                        continue;
                    }
                }
            }

            // 4. Unbounded Sparse 1,024-Row Micro-Block ZoneMap + NULL-Group + Block-Bloom Pruning.
            if matches!(
                pred.op,
                PredicateOp::Eq
                    | PredicateOp::In
                    | PredicateOp::Gt
                    | PredicateOp::GtEq
                    | PredicateOp::Lt
                    | PredicateOp::LtEq
                    | PredicateOp::Between
                    | PredicateOp::IsNull
                    | PredicateOp::IsNotNull
            ) && !f.blocks.is_empty()
            {
                let mut total_non_empty = 0u64;
                let mut skipped = 0u64;
                let mut matching_blocks: Vec<(&u64, &CompactBlockZone)> = Vec::new();
                for (blk_id, block) in &f.blocks {
                    if block.is_empty() {
                        continue;
                    }
                    total_non_empty += 1;
                    if block.may_match_predicate(pred) {
                        matching_blocks.push((blk_id, block));
                    } else {
                        skipped += 1;
                    }
                }
                stats.blocks_evaluated.fetch_add(total_non_empty, Ordering::Relaxed);
                stats.blocks_skipped.fetch_add(skipped, Ordering::Relaxed);
                if matching_blocks.is_empty() {
                    return Some((stamp, SmfiScanPlan::Empty));
                }
                if total_non_empty >= 2 && skipped.saturating_mul(2) >= total_non_empty {
                    let mut matching_ids = Vec::new();
                    for (&blk_id, block) in matching_blocks {
                        block.append_live_row_ids(blk_id, pred.op, &mut matching_ids);
                    }
                    if matching_ids.is_empty() {
                        return Some((stamp, SmfiScanPlan::Empty));
                    }
                    best_candidates = Some(match best_candidates {
                        None => matching_ids,
                        Some(prev) => intersect_sorted(&prev, &matching_ids),
                    });
                    if best_candidates.as_ref().is_some_and(Vec::is_empty) {
                        return Some((stamp, SmfiScanPlan::Empty));
                    }
                }
            }
        }

        if !table_entry.matches_engine(engine, table_name) {
            return None;
        }
        best_candidates.map(|ids| (stamp, SmfiScanPlan::CandidateRowIds(ids)))
    }

    /// Obtain or build a `PagedScalarColumn` (`PagedTypedColumnSlice`) for `M5` Range-TopK queries,
    /// also warming RAM scalar projection slices for any extra output columns in `extra_proj_columns`
    /// so Top-K winners resolve without RocksDB SST reads.
    pub fn get_or_prepare_dense_int_for_topk(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        sort_column: usize,
    ) -> Option<((u64, u64), Arc<ImplicitColumnAccel>)> {
        self.get_or_prepare_dense_int_for_topk_with_proj(engine, table_name, schema, sort_column, &[])
    }

    pub fn get_or_prepare_dense_int_for_topk_with_proj(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        sort_column: usize,
        extra_proj_columns: &[usize],
    ) -> Option<((u64, u64), Arc<ImplicitColumnAccel>)> {
        if engine.key_manager_ref().is_some() {
            return None;
        }
        let col = schema.columns.get(sort_column)?;
        if col.storage_mode != ColumnStorageMode::Default
            || !matches!(col.data_type, DataType::Int2 | DataType::Int4 | DataType::Int8)
        {
            return None;
        }
        let stamp = Self::current_clean_stamp(engine, table_name)?;
        let stats = self.stats_for(table_name, &col.name);
        let topk_count = stats.topk_queries.fetch_add(1, Ordering::Relaxed) + 1;
        let approx_rows = engine
            .art_indexes()
            .pk_index_len(table_name)
            .or_else(|| engine.row_counter_high_water(table_name).map(|n| n as usize))
            .unwrap_or(0);
        let proj_columns = if approx_rows >= 4_096 { extra_proj_columns } else { &[] };

        let mut sort_ready: Option<Arc<ImplicitColumnAccel>> = None;
        let mut missing_targets: Vec<BuildTarget> = Vec::new();
        let existing_clean = self
            .tables
            .get(table_name)
            .filter(|t| t.matches_engine(engine, table_name));
        if let Some(ref t) = existing_clean {
            let guard = t.columns.read();
            if let Some(acc) = guard.get(&col.name) {
                if acc.dense_scalar.is_some() {
                    sort_ready = Some(Arc::clone(acc));
                }
            }
            for &proj_idx in proj_columns {
                if proj_idx == sort_column {
                    continue;
                }
                let Some(pcol) = schema.columns.get(proj_idx) else {
                    continue;
                };
                if pcol.storage_mode != ColumnStorageMode::Default
                    || ScalarKind::from_data_type(&pcol.data_type).is_none()
                {
                    continue;
                }
                let has_slice = guard.get(&pcol.name).is_some_and(|a| a.dense_scalar.is_some());
                if !has_slice && !self.is_fruitless(engine, table_name, BuildKind::Slice(proj_idx)) {
                    missing_targets.push(BuildTarget {
                        col_idx: proj_idx,
                        col_name: pcol.name.clone(),
                        want_filter: false,
                        want_point_dir: false,
                        want_scalar_slice: true,
                        want_dict_slice: false,
                    });
                }
            }
        } else {
            for &proj_idx in proj_columns {
                if proj_idx == sort_column {
                    continue;
                }
                let Some(pcol) = schema.columns.get(proj_idx) else {
                    continue;
                };
                if pcol.storage_mode != ColumnStorageMode::Default
                    || ScalarKind::from_data_type(&pcol.data_type).is_none()
                    || self.is_fruitless(engine, table_name, BuildKind::Slice(proj_idx))
                {
                    continue;
                }
                missing_targets.push(BuildTarget {
                    col_idx: proj_idx,
                    col_name: pcol.name.clone(),
                    want_filter: false,
                    want_point_dir: false,
                    want_scalar_slice: true,
                    want_dict_slice: false,
                });
            }
        }
        drop(existing_clean);

        if let Some(acc) = sort_ready.as_ref().filter(|_| missing_targets.is_empty()) {
            stats.dense_topk_hits.fetch_add(1, Ordering::Relaxed);
            return Some((stamp, Arc::clone(acc)));
        }

        if topk_count < 2 && approx_rows < 4_096 {
            return None;
        }

        if sort_ready.is_none() {
            if self.is_fruitless(engine, table_name, BuildKind::Slice(sort_column)) {
                return None;
            }
            missing_targets.push(BuildTarget {
                col_idx: sort_column,
                col_name: col.name.clone(),
                want_filter: false,
                want_point_dir: false,
                want_scalar_slice: true,
                want_dict_slice: false,
            });
        }
        self.build_columns_for_table(engine, table_name, schema, &missing_targets)
            .ok()?;

        let fresh_stamp = Self::current_clean_stamp(engine, table_name)?;
        let t = self.tables.get(table_name)?;
        if !t.matches_engine(engine, table_name) {
            return None;
        }
        let guard = t.columns.read();
        let acc = guard.get(&col.name)?;
        if acc.dense_scalar.is_some() {
            stats.dense_topk_hits.fetch_add(1, Ordering::Relaxed);
            Some((fresh_stamp, Arc::clone(acc)))
        } else {
            None
        }
    }

    /// Try to project requested columns `output_indices` for `row_id` directly from
    /// SMFI's `PagedTypedColumnSlice` (supplying `known_pk` when `idx == pk_col_idx`!).
    ///
    /// Called on PK point-lookups (`pgbench -S`, `M12`) BEFORE touching RocksDB SSTs
    /// when `RowCache` misses. Automatically learns hot projected scalar columns after
    /// `POINT_PROJ_WARMUP_MISSES` misses on large tables (`> RowCache` capacity).
    fn project_pk_row_with_entry(
        engine: &StorageEngine,
        table_name: &str,
        entry: &mut TlsSmfiProjEntry,
        row_id: u64,
        pk_col_idx: usize,
        pk_value: &Value,
        output_indices: &[usize],
        out_vals: &mut Vec<Value>,
    ) -> bool {
        let cur_col_ep = entry.table_state.col_snap_epoch.load(Ordering::Acquire);
        if entry.col_snap_epoch != cur_col_ep {
            let snap = Arc::clone(&entry.table_state.col_by_idx_snap.read());
            let width = snap.len();
            entry.col_by_idx = snap;
            entry.col_snap_epoch = cur_col_ep;
            entry.scalar_snaps = vec![None; width];
            entry.local_hits = vec![0; width];
        }

        out_vals.clear();
        out_vals.reserve(output_indices.len());
        let ok = (|| -> Option<()> {
            for &col_idx in output_indices {
                if col_idx == pk_col_idx {
                    out_vals.push(pk_value.clone());
                    continue;
                }
                let acc = entry.col_by_idx.get(col_idx)?.as_ref()?;
                let val = if let Some(slice) = &acc.dense_scalar {
                    match entry.scalar_snaps.get_mut(col_idx) {
                        Some(snap_slot) => slice.get_value_with_snap(row_id, snap_slot)?,
                        None => slice.get_value(row_id)?,
                    }
                } else {
                    acc.paged_dict.as_ref()?.get_value(row_id)?
                };
                out_vals.push(val);
            }
            Some(())
        })()
        .is_some();

        if !ok
            || !entry.table_state.matches_engine_for_point_pk(engine)
            || engine.has_uncommitted_pk_removals_for_table(table_name)
        {
            out_vals.clear();
            return false;
        }

        for &col_idx in output_indices {
            if col_idx == pk_col_idx {
                continue;
            }
            if let Some(Some(acc)) = entry.col_by_idx.get(col_idx) {
                if acc.stats.point_proj_hits.load(Ordering::Relaxed) < 64 {
                    acc.stats.point_proj_hits.fetch_add(1, Ordering::Relaxed);
                } else if let Some(lh) = entry.local_hits.get_mut(col_idx) {
                    *lh = lh.saturating_add(1);
                    if *lh >= 64 {
                        acc.stats.point_proj_hits.fetch_add(u64::from(*lh), Ordering::Relaxed);
                        *lh = 0;
                    }
                }
            }
        }

        true
    }

    /// Project scalar/dictionary SMFI columns directly into a caller-supplied `Vec<Value>`,
    /// returning `true` when every projected column was satisfied without touching RocksDB.
    #[allow(clippy::too_many_arguments)]
    pub fn try_project_pk_row_into(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        _schema: &Schema,
        row_id: u64,
        pk_col_idx: usize,
        pk_value: &Value,
        output_indices: &[usize],
        out_vals: &mut Vec<Value>,
    ) -> bool {
        if engine.key_manager_ref().is_some() || engine.is_branch_active() || !self.may_have_table(table_name) {
            return false;
        }
        if output_indices.is_empty() {
            return false;
        }
        // If only the PK column itself is projected (`SELECT aid FROM ... WHERE aid = $1`),
        // we still need storage / SMFI presence confirmation unless another column is read.
        let non_pk_needed = output_indices.iter().any(|&idx| idx != pk_col_idx);
        if !non_pk_needed {
            return false;
        }

        // Fast path: 4-slot thread-local projection snapshot avoiding DashMap & stripe locks.
        let smfi_id = self.smfi_id;
        enum TlsProbe {
            Done(bool),
            NeedTableLookup,
        }
        let tls_probe = TLS_SMFI_PROJ.with(|cell| {
            let mut entries = cell.borrow_mut();
            let Some(pos) = entries
                .iter()
                .position(|e| e.smfi_id == smfi_id && e.table_name == table_name)
            else {
                return TlsProbe::NeedTableLookup;
            };
            if pos != 0 {
                entries.swap(0, pos);
            }
            let Some(entry) = entries.first_mut() else {
                return TlsProbe::NeedTableLookup;
            };
            let ok = Self::project_pk_row_with_entry(
                engine,
                table_name,
                entry,
                row_id,
                pk_col_idx,
                pk_value,
                output_indices,
                out_vals,
            );
            if !ok && !entry.table_state.matches_engine_for_point_pk(engine) {
                entries.remove(0);
                return TlsProbe::NeedTableLookup;
            }
            TlsProbe::Done(ok)
        });

        match tls_probe {
            TlsProbe::Done(res) => return res,
            TlsProbe::NeedTableLookup => {}
        }

        let Some(entry_ref) = self.tables.get(table_name) else {
            return false;
        };
        let t = Arc::clone(entry_ref.value());
        drop(entry_ref);
        if !t.matches_engine_for_point_pk(engine) {
            return false;
        }
        let col_snap_epoch = t.col_snap_epoch.load(Ordering::Acquire);
        let col_by_idx = Arc::clone(&t.col_by_idx_snap.read());
        let width = col_by_idx.len();
        let mut new_entry = TlsSmfiProjEntry {
            smfi_id,
            table_name: table_name.to_string(),
            table_state: t,
            col_snap_epoch,
            col_by_idx,
            scalar_snaps: vec![None; width],
            local_hits: vec![0; width],
        };
        let ok = Self::project_pk_row_with_entry(
            engine,
            table_name,
            &mut new_entry,
            row_id,
            pk_col_idx,
            pk_value,
            output_indices,
            out_vals,
        );
        TLS_SMFI_PROJ.with(|cell| {
            let mut entries = cell.borrow_mut();
            entries.retain(|e| !(e.smfi_id == smfi_id && e.table_name == table_name));
            if entries.len() >= 4 {
                entries.pop();
            }
            entries.insert(0, new_entry);
        });
        ok
    }

    #[allow(clippy::too_many_arguments)]
    pub fn try_project_pk_row(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        row_id: u64,
        pk_col_idx: usize,
        pk_value: &Value,
        output_indices: &[usize],
    ) -> Option<Tuple> {
        let mut values = Vec::new();
        self.try_project_pk_row_into(
            engine,
            table_name,
            schema,
            row_id,
            pk_col_idx,
            pk_value,
            output_indices,
            &mut values,
        )
        .then_some(Tuple {
            values,
            row_id: Some(row_id),
            branch_id: None,
        })
    }

    /// Record a `RowCache` miss on a projected scalar/dict read (`pgbench -S` / `M12` / `M4-DESC`)
    /// and materialize `PagedScalarColumn` / `PagedDictColumn` once the column is proven hot (`>= 16` misses).
    pub fn observe_projected_cache_miss(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        pk_col_idx: Option<usize>,
        projected_indices: &[usize],
    ) {
        self.observe_projected_cache_misses(engine, table_name, schema, pk_col_idx, projected_indices, 1);
    }

    /// Record `miss_count` `RowCache` misses across `projected_indices`, immediately
    /// triggering RAM projection slice build once cumulative misses reach `16`, or a number
    /// in proportion to the table when it was scanned for the column before.
    pub fn observe_projected_cache_misses(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        pk_col_idx: Option<usize>,
        projected_indices: &[usize],
        miss_count: usize,
    ) {
        if miss_count == 0
            || engine.key_manager_ref().is_some()
            || engine.is_branch_active()
            || engine.has_uncommitted_writes_for_table(table_name)
        {
            return;
        }
        // Only build implicit projection slices on tables larger than small test fixtures
        // (`>= 4,096` rows, where `RowCache` cannot hold the entire working set).
        let approx_rows = engine
            .art_indexes()
            .pk_index_len(table_name)
            .or_else(|| engine.row_counter_high_water(table_name).map(|n| n as usize))
            .unwrap_or(0);
        if approx_rows < 4_096 {
            return;
        }

        let delta = miss_count as u64;
        let mut targets = Vec::new();
        for &col_idx in projected_indices {
            if Some(col_idx) == pk_col_idx {
                continue;
            }
            let Some(col) = schema.columns.get(col_idx) else {
                continue;
            };
            if col.storage_mode != ColumnStorageMode::Default {
                continue;
            }
            let is_scalar = ScalarKind::from_data_type(&col.data_type).is_some();
            let is_dict_eligible = !is_scalar && matches!(col.data_type, DataType::Text | DataType::Varchar(_));
            if !is_scalar && !is_dict_eligible {
                continue;
            }
            let key = (table_name.to_string(), col_idx);
            let due = match self.proj_misses.get(&key) {
                Some(demand) => demand.note(delta, approx_rows as u64),
                None => self.proj_misses.entry(key).or_default().note(delta, approx_rows as u64),
            };
            if !due {
                continue;
            }
            let already_built = self.tables.get(table_name).is_some_and(|t| {
                t.matches_engine(engine, table_name)
                    && t.col_by_idx
                        .read()
                        .get(col_idx)
                        .and_then(Option::as_ref)
                        .is_some_and(|acc| acc.has_projected_slice())
            });
            if !already_built && !self.is_fruitless(engine, table_name, BuildKind::Slice(col_idx)) {
                let st = self.stats_for(table_name, &col.name);
                st.point_proj_queries.fetch_add(delta, Ordering::Relaxed);
                targets.push(BuildTarget {
                    col_idx,
                    col_name: col.name.clone(),
                    want_filter: false,
                    want_point_dir: false,
                    want_scalar_slice: is_scalar,
                    want_dict_slice: is_dict_eligible,
                });
            }
        }

        if targets.is_empty() {
            return;
        }
        if matches!(
            self.build_columns_for_table(engine, table_name, schema, &targets),
            Ok(false)
        ) {
            // It did not come to a scan (another one is running, a transaction is open): ask
            // again soon.
            for target in targets {
                if let Some(demand) = self.proj_misses.get(&(table_name.to_string(), target.col_idx)) {
                    demand.scanned.store(false, Ordering::Relaxed);
                }
            }
        }
    }

    /// Batched projection helper acquiring `tables.get` and `col_by_idx.read()` ONCE
    /// per batch instead of once per row (`M4-DESC` / `SMFI Low-Card LIMIT 20`).
    /// Unfilled entries `(pos, rid)` are appended to `misses`.
    #[allow(clippy::too_many_arguments)]
    pub fn try_project_rows_batch(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        pending: &[(usize, u64)],
        needed_columns: &[usize],
        known_col: Option<&(usize, &[Value])>,
        known_const: Option<&(usize, Value)>,
        results: &mut [Option<Tuple>],
        misses: &mut Vec<(usize, u64)>,
    ) {
        if pending.is_empty() {
            return;
        }
        if !self.may_have_table(table_name)
            || engine.key_manager_ref().is_some()
            || engine.is_branch_active()
            || engine.has_uncommitted_writes_for_table(table_name)
        {
            misses.extend_from_slice(pending);
            return;
        }
        let Some(t) = self.tables.get(table_name) else {
            misses.extend_from_slice(pending);
            return;
        };
        if !t.matches_engine(engine, table_name) {
            misses.extend_from_slice(pending);
            return;
        }

        let width = schema.columns.len();
        let by_idx = t.col_by_idx.read();
        let mut col_slices: Vec<(usize, Option<&ImplicitColumnAccel>)> = Vec::with_capacity(needed_columns.len());
        let mut read_any_slice = false;
        let mut all_resolvable = true;
        for &col_idx in needed_columns {
            if known_const.is_some_and(|(k_idx, _)| *k_idx == col_idx)
                || known_col.is_some_and(|(k_idx, _)| *k_idx == col_idx)
            {
                col_slices.push((col_idx, None));
                continue;
            }
            let Some(Some(acc)) = by_idx.get(col_idx) else {
                all_resolvable = false;
                break;
            };
            if !acc.has_projected_slice() {
                all_resolvable = false;
                break;
            }
            read_any_slice = true;
            col_slices.push((col_idx, Some(acc.as_ref())));
        }

        if !all_resolvable || !read_any_slice {
            drop(by_idx);
            misses.extend_from_slice(pending);
            return;
        }

        let mut filled_positions: Vec<usize> = Vec::with_capacity(pending.len());
        for &(pos, rid) in pending {
            let mut values = vec![Value::Null; width];
            let mut row_ok = true;
            for &(col_idx, acc_opt) in &col_slices {
                if let Some((_, val)) = known_const.filter(|(k_idx, _)| *k_idx == col_idx) {
                    if let Some(slot) = values.get_mut(col_idx) {
                        *slot = val.clone();
                    }
                    continue;
                }
                if let Some((_, vals)) = known_col.filter(|(k_idx, _)| *k_idx == col_idx) {
                    if let Some(val) = vals.get(pos) {
                        if let Some(slot) = values.get_mut(col_idx) {
                            *slot = val.clone();
                        }
                        continue;
                    }
                }
                let Some(val) = acc_opt.and_then(|acc| acc.get_projected_value(rid)) else {
                    row_ok = false;
                    break;
                };
                if let Some(slot) = values.get_mut(col_idx) {
                    *slot = val;
                }
            }
            if row_ok {
                if let Some(slot) = results.get_mut(pos) {
                    *slot = Some(Tuple {
                        values,
                        row_id: Some(rid),
                        branch_id: None,
                    });
                    filled_positions.push(pos);
                }
            } else {
                misses.push((pos, rid));
            }
        }
        if !t.matches_engine(engine, table_name) || engine.has_uncommitted_writes_for_table(table_name) {
            drop(by_idx);
            for pos in filled_positions {
                if let Some(slot) = results.get_mut(pos) {
                    *slot = None;
                }
            }
            misses.clear();
            misses.extend_from_slice(pending);
        } else {
            if !filled_positions.is_empty() {
                let hits = filled_positions.len() as u64;
                for &(_, acc_opt) in &col_slices {
                    if let Some(acc) = acc_opt {
                        acc.stats.point_proj_hits.fetch_add(hits, Ordering::Relaxed);
                    }
                }
            }
            drop(by_idx);
        }
    }

    /// Project a full-width `Tuple` (unrequested slots padded with `Value::Null`,
    /// matching `ScanDecodeHint::Columns`) for `row_id` if all `needed_columns`
    /// (excluding an optional known `(known_col_idx, known_val)` from an ART key!)
    /// are resident in SMFI `PagedTypedColumnSlice`.
    pub fn try_project_row_subset(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        row_id: u64,
        needed_columns: &[usize],
        known_col: Option<(usize, Value)>,
    ) -> Option<Tuple> {
        if !self.may_have_table(table_name)
            || engine.key_manager_ref().is_some()
            || engine.is_branch_active()
            || engine.has_uncommitted_writes_for_table(table_name)
        {
            return None;
        }
        let t = self.tables.get(table_name)?;
        if !t.matches_engine(engine, table_name) {
            return None;
        }
        let width = schema.columns.len();
        let by_idx = t.col_by_idx.read();
        let mut values = vec![Value::Null; width];
        let mut read_any_slice = false;
        for &col_idx in needed_columns {
            if let Some((k_idx, ref k_val)) = known_col {
                if col_idx == k_idx {
                    if let Some(slot) = values.get_mut(col_idx) {
                        *slot = k_val.clone();
                    }
                    continue;
                }
            }
            let acc = by_idx.get(col_idx)?.as_ref()?;
            let val = acc.get_projected_value(row_id)?;
            if let Some(slot) = values.get_mut(col_idx) {
                *slot = val;
            }
            read_any_slice = true;
        }
        drop(by_idx);
        if !read_any_slice {
            return None;
        }
        if !t.matches_engine(engine, table_name) || engine.has_uncommitted_writes_for_table(table_name) {
            return None;
        }
        Some(Tuple {
            values,
            row_id: Some(row_id),
            branch_id: None,
        })
    }

    /// Fast `O(1)` check whether `table_name` currently holds any materialized SMFI accelerators.
    #[inline]
    pub fn has_table(&self, table_name: &str) -> bool {
        if !self.may_have_table(table_name) {
            return false;
        }
        let smfi_id = self.smfi_id;
        let tls_hit = TLS_SMFI_PROJ.with(|cell| {
            let entries = cell.borrow();
            entries.iter().any(|e| {
                e.smfi_id == smfi_id && e.table_name == table_name && !e.table_state.invalidated.load(Ordering::Relaxed)
            })
        });
        tls_hit || self.tables.contains_key(table_name)
    }

    /// Check whether `table_name` holds clean, up-to-date SMFI accelerators matching `engine`.
    #[inline]
    pub fn has_synced_table_state(&self, engine: &StorageEngine, table_name: &str) -> bool {
        if !self.may_have_table(table_name) {
            return false;
        }
        self.tables
            .get(table_name)
            .is_some_and(|t| t.matches_engine(engine, table_name))
    }

    #[allow(clippy::too_many_arguments)]
    fn maintain_updated_column_accel(
        &self,
        table_name: &str,
        table_entry: &TableSmfiState,
        acc: &ImplicitColumnAccel,
        row_id: u64,
        old_val: Option<&Value>,
        val: &Value,
        is_insert: bool,
    ) -> bool {
        if value_has_nan(val) {
            table_entry.invalidated.store(true, Ordering::Release);
            return false;
        }
        // 1. Update 64-stripe `PagedScalarColumn` / `PagedDictColumn` in-place (zero Vec cloning!).
        if let Some(slice) = &acc.dense_scalar {
            if !slice.upsert_value(row_id, val) {
                table_entry.invalidated.store(true, Ordering::Release);
                return false;
            }
        }
        if let Some(dict) = &acc.paged_dict {
            if !dict.upsert_value(row_id, val) {
                table_entry.invalidated.store(true, Ordering::Release);
                return false;
            }
        }
        // 2. Update filter structures (`CompactBlockZone`, `LowCardGroupedBitmap`, `SelectiveHashDirectory`),
        //    including on-the-fly tier morphing when cardinality or write-churn shifts!
        if acc.has_filter.load(Ordering::Acquire) {
            let mut f_guard = acc.filter.write();
            if let Some(f) = f_guard.as_mut() {
                f.mutations_since_build = f.mutations_since_build.saturating_add(1);
                if is_insert {
                    f.live_rows = f.live_rows.saturating_add(1);
                    if matches!(val, Value::Null) {
                        f.null_rows = f.null_rows.saturating_add(1);
                    }
                } else if let Some(ov) = old_val {
                    match (matches!(ov, Value::Null), matches!(val, Value::Null)) {
                        (false, true) => f.null_rows = f.null_rows.saturating_add(1),
                        (true, false) => f.null_rows = f.null_rows.saturating_sub(1),
                        _ => {}
                    }
                }
                if !matches!(val, Value::Null) {
                    f.hll.add(val);
                }
                if let Some(key) = canonical_smfi_key(val) {
                    f.table_bloom.insert_bytes(&key);
                }
                let block_id = row_id / SMFI_MICRO_BLOCK_ROWS;
                f.blocks.entry(block_id).or_default().observe_upsert(row_id, val);

                // Low-cardinality grouped bitmap maintenance + on-the-fly morph if cardinality explodes!
                let mut morphed = false;
                if let Some(lc) = &mut f.low_card {
                    if !is_insert {
                        match old_val {
                            Some(Value::Null) => lc.null_group.remove(row_id),
                            Some(ov) => {
                                if let Some(ok) = canonical_smfi_key(ov) {
                                    let empty = if let Some((_, bmp)) = lc.value_groups.get_mut(&ok) {
                                        bmp.remove(row_id);
                                        bmp.is_empty()
                                    } else {
                                        false
                                    };
                                    if empty {
                                        lc.value_groups.remove(&ok);
                                    }
                                } else {
                                    f.low_card = None;
                                    morphed = true;
                                }
                            }
                            None => {
                                f.low_card = None;
                                morphed = true;
                            }
                        }
                    }
                    if let Some(lc_inner) = &mut f.low_card {
                        if matches!(val, Value::Null) {
                            lc_inner.null_group.insert(row_id);
                        } else if let Some(nk) = canonical_smfi_key(val) {
                            let entry = lc_inner
                                .value_groups
                                .entry(nk)
                                .or_insert_with(|| (val.clone(), CompressedRowBitmap::default()));
                            entry.1.insert(row_id);
                            let non_null = f.live_rows.saturating_sub(f.null_rows) as usize;
                            if lc_inner.value_groups.len() > LOW_CARD_MORPH_CEILING
                                && !is_low_cardinality(lc_inner.value_groups.len(), non_null)
                            {
                                // Cardinality grew past low-cardinality regime: morph on the fly!
                                f.low_card = None;
                                morphed = true;
                            }
                        } else {
                            f.low_card = None;
                            morphed = true;
                        }
                    }
                }

                // Selective hash directory maintenance + write-churn shedding!
                if let Some(pm) = &mut f.point_index {
                    let st = self.stats_for(table_name, &acc.column_name);
                    let eq_q = st.eq_queries.load(Ordering::Relaxed);
                    if f.mutations_since_build > 512 && f.mutations_since_build > eq_q.saturating_mul(32) {
                        // Heavy write churn with rare equality queries: shed hash directory to ZoneBloomOnly!
                        f.point_index = None;
                        morphed = true;
                    } else if !is_insert && old_val.is_none() {
                        f.point_index = None;
                        morphed = true;
                    } else {
                        if let Some(ov) = old_val {
                            if let Some(ok) = canonical_smfi_key(ov) {
                                let remove_key = if let Some(bucket) = pm.get_mut(&ok) {
                                    if let Ok(pos) = bucket.binary_search(&row_id) {
                                        bucket.remove(pos);
                                    }
                                    bucket.is_empty()
                                } else {
                                    false
                                };
                                if remove_key {
                                    pm.remove(&ok);
                                }
                            }
                        }
                        if let Some(nk) = canonical_smfi_key(val) {
                            let bucket = pm.entry(nk).or_default();
                            if let Err(pos) = bucket.binary_search(&row_id) {
                                bucket.insert(pos, row_id);
                            }
                        } else if !matches!(val, Value::Null) {
                            f.point_index = None;
                            morphed = true;
                        }
                    }
                }

                if morphed {
                    let new_tier = if acc.has_projected_slice() {
                        SmfiIndexTier::PagedTypedColumnSlice
                    } else {
                        SmfiIndexTier::ZoneBloomOnly
                    };
                    acc.tier.store(new_tier as u8, Ordering::Release);
                    let st = self.stats_for(table_name, &acc.column_name);
                    st.tier_transitions.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        true
    }

    /// Return `true` when `table_name` currently holds an active column filter (`Bloom`/`ZoneMap`/etc.).
    #[inline]
    pub fn table_has_any_filter(&self, table_name: &str) -> bool {
        if !self.may_have_table(table_name) {
            return false;
        }
        self.tables.get(table_name).is_some_and(|t| {
            !t.invalidated.load(Ordering::Acquire)
                && t.columns
                    .read()
                    .values()
                    .any(|acc| acc.has_filter.load(Ordering::Acquire))
        })
    }

    /// Incrementally maintain active SMFI accelerators for a single scalar `Int4`/`Int8` column
    /// updated in-place by the combiner / async autocommit binary-patch path.
    #[allow(clippy::too_many_arguments)]
    pub fn on_fast_scalar_int_mutation(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        row_id: u64,
        col_idx: usize,
        is_int4: bool,
        old_val: i64,
        new_val: i64,
    ) -> bool {
        self.on_fast_scalar_int_mutation_opt(engine, table_name, row_id, col_idx, is_int4, Some(old_val), new_val)
    }

    /// In-place `PagedScalarColumn` update for projection-only (`!has_filter`) SMFI tables
    /// when `old_val` was not captured (e.g. non-escrow / mixed-batch transaction updates).
    pub fn on_fast_scalar_int_upsert_no_old(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        row_id: u64,
        col_idx: usize,
        is_int4: bool,
        new_val: i64,
    ) -> bool {
        self.on_fast_scalar_int_mutation_opt(engine, table_name, row_id, col_idx, is_int4, None, new_val)
    }

    #[allow(clippy::too_many_arguments)]
    fn on_fast_scalar_int_mutation_opt(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        row_id: u64,
        col_idx: usize,
        is_int4: bool,
        old_val: Option<i64>,
        new_val: i64,
    ) -> bool {
        if !self.may_have_table(table_name) {
            return false;
        }
        enum TlsMutOutcome {
            Done(bool),
            MissOrComplex,
        }
        let smfi_id = self.smfi_id;
        let tls_res = TLS_SMFI_PROJ.with(|cell| {
            let mut entries = cell.borrow_mut();
            let Some(pos) = entries
                .iter()
                .position(|e| e.smfi_id == smfi_id && e.table_name == table_name)
            else {
                return TlsMutOutcome::MissOrComplex;
            };
            if pos != 0 {
                entries.swap(0, pos);
            }
            let Some(entry) = entries.first_mut() else {
                return TlsMutOutcome::MissOrComplex;
            };
            if entry.table_state.invalidated.load(Ordering::Acquire)
                || entry.table_state.schema_gen.load(Ordering::Acquire)
                    != engine.smfi_table_ddl_generation_by_hash(entry.table_state.table_hash)
                || entry.table_state.base_untracked_epoch.load(Ordering::Acquire)
                    != engine.row_locks().untracked_table_epoch(table_name)
            {
                entry.table_state.invalidated.store(true, Ordering::Release);
                entries.remove(0);
                return TlsMutOutcome::MissOrComplex;
            }
            let cur_col_ep = entry.table_state.col_snap_epoch.load(Ordering::Acquire);
            if entry.col_snap_epoch != cur_col_ep {
                let snap = Arc::clone(&entry.table_state.col_by_idx_snap.read());
                let width = snap.len();
                entry.col_by_idx = snap;
                entry.col_snap_epoch = cur_col_ep;
                entry.scalar_snaps = vec![None; width];
                entry.local_hits = vec![0; width];
            }
            if entry.col_by_idx.iter().all(Option::is_none) {
                return TlsMutOutcome::Done(false);
            }
            if old_val == Some(new_val) {
                return TlsMutOutcome::Done(true);
            }
            let Some(Some(acc)) = entry.col_by_idx.get(col_idx) else {
                return TlsMutOutcome::Done(true);
            };
            if !acc.has_filter.load(Ordering::Acquire) && acc.paged_dict.is_none() {
                if acc
                    .dense_scalar
                    .as_ref()
                    .is_some_and(|s| s.upsert_int_fast(row_id, new_val))
                {
                    return TlsMutOutcome::Done(true);
                }
                entry.table_state.invalidated.store(true, Ordering::Release);
                entries.remove(0);
                return TlsMutOutcome::Done(false);
            }
            TlsMutOutcome::MissOrComplex
        });
        if let TlsMutOutcome::Done(ok) = tls_res {
            return ok;
        }

        let Some(table_entry_ref) = self.tables.get(table_name) else {
            return false;
        };
        let table_entry = Arc::clone(table_entry_ref.value());
        drop(table_entry_ref);
        if table_entry.invalidated.load(Ordering::Acquire)
            || table_entry.schema_gen.load(Ordering::Acquire)
                != engine.smfi_table_ddl_generation_by_hash(table_entry.table_hash)
            || table_entry.base_untracked_epoch.load(Ordering::Acquire)
                != engine.row_locks().untracked_table_epoch(table_name)
        {
            table_entry.invalidated.store(true, Ordering::Release);
            return false;
        }

        let col_snap_epoch = table_entry.col_snap_epoch.load(Ordering::Acquire);
        let by_idx = Arc::clone(&table_entry.col_by_idx_snap.read());
        if by_idx.iter().all(Option::is_none) {
            return false;
        }
        let width = by_idx.len();
        TLS_SMFI_PROJ.with(|cell| {
            let mut entries = cell.borrow_mut();
            entries.retain(|e| !(e.smfi_id == smfi_id && e.table_name == table_name));
            if entries.len() >= 4 {
                entries.pop();
            }
            entries.insert(
                0,
                TlsSmfiProjEntry {
                    smfi_id,
                    table_name: table_name.to_string(),
                    table_state: Arc::clone(&table_entry),
                    col_snap_epoch,
                    col_by_idx: Arc::clone(&by_idx),
                    scalar_snaps: vec![None; width],
                    local_hits: vec![0; width],
                },
            );
        });
        if old_val == Some(new_val) {
            return true;
        }
        let Some(Some(acc)) = by_idx.get(col_idx) else {
            return true;
        };

        if !acc.has_filter.load(Ordering::Acquire) && acc.paged_dict.is_none() {
            if acc
                .dense_scalar
                .as_ref()
                .is_some_and(|s| s.upsert_int_fast(row_id, new_val))
            {
                return true;
            }
            table_entry.invalidated.store(true, Ordering::Release);
            return false;
        }

        let Some(old_v_raw) = old_val else {
            return false;
        };
        let old_v = if is_int4 {
            Value::Int4(old_v_raw as i32)
        } else {
            Value::Int8(old_v_raw)
        };
        let new_v = if is_int4 {
            Value::Int4(new_val as i32)
        } else {
            Value::Int8(new_val)
        };
        self.maintain_updated_column_accel(table_name, &table_entry, acc, row_id, Some(&old_v), &new_v, false)
    }

    /// Incrementally maintain active SMFI structures in-place on fast `UPDATE` / `DELETE` / `INSERT`.
    /// Returns `true` when every active column on `table_name` was updated cleanly in-place
    /// (allowing the caller to use `note_rows_changed_smfi_tracked` so concurrent `c=32`
    /// writers never invalidate each other!).
    pub fn on_fast_row_mutation(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        row_id: u64,
        old_tuple: Option<&Tuple>,
        new_tuple: Option<&Tuple>,
        is_insert: bool,
    ) -> bool {
        if !self.may_have_table(table_name) {
            return false;
        }
        let Some(table_entry) = self.tables.get(table_name) else {
            return false;
        };
        if table_entry.invalidated.load(Ordering::Acquire)
            || table_entry.schema_gen.load(Ordering::Acquire)
                != engine.smfi_table_ddl_generation_by_hash(table_entry.table_hash)
            || table_entry.base_untracked_epoch.load(Ordering::Acquire)
                != engine.row_locks().untracked_table_epoch(table_name)
        {
            table_entry.invalidated.store(true, Ordering::Release);
            return false;
        }

        let cols_guard = table_entry.columns.read();
        if cols_guard.is_empty() {
            return false;
        }

        for acc in cols_guard.values() {
            match new_tuple {
                Some(tuple) => {
                    let Some(val) = tuple.values.get(acc.column_index) else {
                        table_entry.invalidated.store(true, Ordering::Release);
                        return false;
                    };
                    let old_val = old_tuple.and_then(|o| o.values.get(acc.column_index));
                    if !is_insert && old_val == Some(val) {
                        continue;
                    }
                    if !self.maintain_updated_column_accel(
                        table_name,
                        &table_entry,
                        acc,
                        row_id,
                        old_val,
                        val,
                        is_insert,
                    ) {
                        return false;
                    }
                }
                None => {
                    // Row delete
                    if let Some(slice) = &acc.dense_scalar {
                        slice.delete_row(row_id);
                    }
                    if let Some(dict) = &acc.paged_dict {
                        dict.delete_row(row_id);
                    }
                    if acc.has_filter.load(Ordering::Acquire) {
                        let mut f_guard = acc.filter.write();
                        if let Some(f) = f_guard.as_mut() {
                            f.mutations_since_build = f.mutations_since_build.saturating_add(1);
                            f.live_rows = f.live_rows.saturating_sub(1);
                            let block_id = row_id / SMFI_MICRO_BLOCK_ROWS;
                            let empty_blk = if let Some(blk) = f.blocks.get_mut(&block_id) {
                                blk.observe_delete(row_id);
                                blk.is_empty()
                            } else {
                                false
                            };
                            if empty_blk {
                                f.blocks.remove(&block_id);
                            }
                            let mut morphed = false;
                            if f.low_card.is_some() {
                                if let Some(ov) = old_tuple.and_then(|o| o.values.get(acc.column_index)) {
                                    if let Some(lc) = &mut f.low_card {
                                        if matches!(ov, Value::Null) {
                                            lc.null_group.remove(row_id);
                                        } else if let Some(ok) = canonical_smfi_key(ov) {
                                            let empty = if let Some((_, bmp)) = lc.value_groups.get_mut(&ok) {
                                                bmp.remove(row_id);
                                                bmp.is_empty()
                                            } else {
                                                false
                                            };
                                            if empty {
                                                lc.value_groups.remove(&ok);
                                            }
                                        } else {
                                            f.low_card = None;
                                            morphed = true;
                                        }
                                    }
                                } else {
                                    f.low_card = None;
                                    morphed = true;
                                }
                            }
                            if f.point_index.is_some() {
                                f.point_index = None;
                                morphed = true;
                            }
                            if morphed {
                                let new_tier = if acc.has_projected_slice() {
                                    SmfiIndexTier::PagedTypedColumnSlice
                                } else {
                                    SmfiIndexTier::ZoneBloomOnly
                                };
                                acc.tier.store(new_tier as u8, Ordering::Release);
                                let st = self.stats_for(table_name, &acc.column_name);
                                st.tier_transitions.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
            }
        }

        if is_insert {
            table_entry.tracked_inserts.fetch_add(1, Ordering::AcqRel);
        }
        true
    }

    /// Clear cached accelerators for `table_name` (e.g. on `DROP TABLE`, `TRUNCATE`, `COPY`, or failed write).
    pub fn invalidate_table(&self, table_name: &str) {
        let _dir_guard = self.dir_lock.lock();
        if let Some(entry) = self.tables.get(table_name) {
            entry.invalidated.store(true, Ordering::Release);
        }
        if self.tables.remove(table_name).is_some() {
            self.refresh_table_directory_locked();
        }
        drop(_dir_guard);
        self.int_agg_slices.remove(table_name);
        self.live_row_ids_slices.remove(table_name);
        self.order_slices.retain(|(tbl, _, _), _| tbl != table_name);
        self.numeric_agg_cache.remove(table_name);
    }

    /// Build requested column accelerators in a single sequential pass over `data:{table}:`.
    /// Returns whether it came to that pass. What the pass shows to be out of reach for a
    /// column is kept in `fruitless`, for callers to look up before they ask again.
    fn build_columns_for_table(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        targets: &[BuildTarget],
    ) -> Result<bool> {
        if engine.key_manager_ref().is_some()
            || targets.is_empty()
            || engine.is_branch_active()
            || engine.has_uncommitted_writes_for_table(table_name)
        {
            return Ok(false);
        }
        if self.active_table_count.load(Ordering::Acquire) >= MAX_ACCELERATED_TABLES {
            let _dir_guard = self.dir_lock.lock();
            if self.tables.len() >= MAX_ACCELERATED_TABLES && !self.tables.contains_key(table_name) {
                self.tables.retain(|k, t| {
                    let keep = !t.invalidated.load(Ordering::Acquire) && t.matches_engine(engine, k);
                    if !keep {
                        t.invalidated.store(true, Ordering::Release);
                    }
                    keep
                });
                self.refresh_table_directory_locked();
                if self.active_table_count.load(Ordering::Relaxed) >= MAX_ACCELERATED_TABLES {
                    return Ok(false);
                }
            }
        }

        let table_hash = super::write_gate::WriteGate::counter_table_hash(table_name);
        let schema_gen_before = engine.smfi_table_ddl_generation_by_hash(table_hash);
        let total_ep_before = engine.row_locks().table_epoch(table_name);
        let untracked_ep_before = engine.row_locks().untracked_table_epoch(table_name);
        let counter_ep_before = engine.counter_change_epoch_by_hash(table_hash);
        let row_cnt_before = engine.row_counter_high_water(table_name).unwrap_or(0);
        let mark = TableMark::of(engine, table_name);

        // Prevent thundering-herd duplicate builds when 32 clients cross the warmup threshold simultaneously!
        let existing_table = self.tables.get(table_name).map(|e| Arc::clone(e.value()));
        if let Some(ref tbl) = existing_table {
            if tbl
                .building
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return Ok(false);
            }
        }
        struct BuildReset(Option<Arc<TableSmfiState>>);
        impl Drop for BuildReset {
            fn drop(&mut self) {
                if let Some(ref t) = self.0 {
                    t.building.store(false, Ordering::Release);
                }
            }
        }
        let _reset = BuildReset(existing_table.clone());

        // A table keeps so many columns and no more: do not read it for one that has no place.
        let full = existing_table
            .as_ref()
            .filter(|t| t.matches_engine(engine, table_name))
            .is_some_and(|t| {
                let cols = t.columns.read();
                cols.len() >= MAX_ACCELERATED_COLS_PER_TABLE && !targets.iter().any(|b| cols.contains_key(&b.col_name))
            });
        if full {
            return Ok(false);
        }

        let approx_rows = engine.art_indexes().pk_index_len(table_name).unwrap_or(4_096);
        let missing = engine.missing_values(table_name)?;
        let missing_ref = missing.as_deref();

        struct ColBuilder {
            target: BuildTarget,
            fast_int: Option<FixedNumericColumnLayout>,
            scalar_kind: Option<ScalarKind>,
            /// The first row with a NaN, which rules out everything for the column.
            nan_row: Option<u64>,
            table_bloom: CompactBloom,
            blocks: BTreeMap<u64, CompactBlockZone>,
            hll: HyperLogLog,
            low_card: Option<LowCardValueGroups>,
            point_map: Option<HashMap<Vec<u8>, Vec<u64>>>,
            dense_scalar: Option<Arc<PagedScalarColumn>>,
            paged_dict: Option<Arc<PagedDictColumn>>,
            max_bucket_len: usize,
            row_count: usize,
            null_count: usize,
        }
        impl ColBuilder {
            /// The values were wanted in memory and do not fit there.
            fn lost_slice(&self) -> bool {
                (self.target.want_scalar_slice || self.target.want_dict_slice)
                    && self.dense_scalar.is_none()
                    && self.paged_dict.is_none()
            }

            /// Nothing is left to build for the column.
            fn is_spent(&self) -> bool {
                self.nan_row.is_some() || (!self.target.want_filter && self.lost_slice())
            }
        }

        let mut col_indices: Vec<usize> = targets.iter().map(|t| t.col_idx).collect();
        col_indices.sort_unstable();
        col_indices.dedup();

        let all_fast_int = (1..=4).contains(&targets.len())
            && targets.iter().all(|t| {
                !t.want_point_dir
                    && matches!(
                        schema.columns.get(t.col_idx).map(|c| &c.data_type),
                        Some(DataType::Int2 | DataType::Int4 | DataType::Int8)
                    )
            });

        let mut builders: Vec<ColBuilder> = Vec::with_capacity(targets.len());
        for t in targets {
            let Some(col_meta) = schema.columns.get(t.col_idx) else {
                continue;
            };
            let scalar_kind = ScalarKind::from_data_type(&col_meta.data_type);
            let is_dict_eligible =
                t.want_dict_slice && matches!(col_meta.data_type, DataType::Text | DataType::Varchar(_));
            builders.push(ColBuilder {
                target: t.clone(),
                fast_int: FixedNumericColumnLayout::for_column(schema, t.col_idx),
                scalar_kind,
                nan_row: None,
                table_bloom: if t.want_filter {
                    CompactBloom::with_capacity(approx_rows.max(256))
                } else {
                    CompactBloom::with_capacity(64)
                },
                blocks: BTreeMap::new(),
                hll: HyperLogLog::new(10),
                low_card: t.want_filter.then(LowCardValueGroups::default),
                point_map: (t.want_filter && t.want_point_dir && approx_rows <= MAX_HASH_DIR_ROW_ENTRIES)
                    .then(|| HashMap::with_capacity(approx_rows.min(65_536))),
                dense_scalar: (t.want_scalar_slice)
                    .then(|| scalar_kind.map(|k| Arc::new(PagedScalarColumn::new(k))))
                    .flatten(),
                paged_dict: is_dict_eligible.then(|| Arc::new(PagedDictColumn::new())),
                max_bucket_len: 0,
                row_count: 0,
                null_count: 0,
            });
        }
        if builders.is_empty() {
            return Ok(false);
        }

        let prefix_str = format!("data:{table_name}:");
        let prefix = prefix_str.as_bytes();
        #[cfg(test)]
        scan_work::note_scan();
        let mut iter = engine.raw_prefix_iterator_for_smfi(prefix);
        while iter.valid() {
            #[cfg(test)]
            scan_work::note_row();
            let Some(key) = iter.key() else {
                break;
            };
            if !key.starts_with(prefix) {
                break;
            }
            let Some(row_id_bytes) = key.get(prefix.len()..) else {
                iter.next();
                continue;
            };
            let Some(row_id) = parse_ascii_u64(row_id_bytes) else {
                iter.next();
                continue;
            };
            let Some(raw_val) = iter.value() else {
                iter.next();
                continue;
            };

            let mut handled_fast = false;
            if all_fast_int {
                let mut fast_vals = [DecodedNumericValue::Null; 4];
                let mut all_ok = true;
                for (i, b) in builders.iter().enumerate() {
                    let extracted = b.fast_int.as_ref().and_then(|l| l.extract(raw_val)).or_else(|| {
                        super::prefix_decode::decode_tuple_numeric_column_value(raw_val, b.target.col_idx, missing_ref)
                    });
                    match (extracted, fast_vals.get_mut(i)) {
                        (Some(v @ (DecodedNumericValue::Int(_) | DecodedNumericValue::Null)), Some(slot)) => {
                            *slot = v;
                        }
                        _ => {
                            all_ok = false;
                            break;
                        }
                    }
                }
                if all_ok {
                    handled_fast = true;
                    for (b, &decoded_val) in builders.iter_mut().zip(fast_vals.iter()) {
                        match decoded_val {
                            DecodedNumericValue::Int(v) => {
                                b.row_count += 1;
                                if let Some(slice) = &b.dense_scalar {
                                    let _ = slice.upsert_int_fast(row_id, v);
                                }
                                if b.target.want_filter {
                                    let val_obj = Value::Int8(v);
                                    b.hll.add(&val_obj);
                                    if let Some(k) = canonical_smfi_key(&val_obj) {
                                        b.table_bloom.insert_bytes(&k);
                                        if let Some(lc) = &mut b.low_card {
                                            let entry = lc
                                                .value_groups
                                                .entry(k)
                                                .or_insert_with(|| (val_obj.clone(), CompressedRowBitmap::default()));
                                            entry.1.insert(row_id);
                                            if lc.value_groups.len() > LOW_CARD_RATIO_MAX_DISTINCT {
                                                b.low_card = None;
                                            }
                                        }
                                    }
                                    let block_id = row_id / SMFI_MICRO_BLOCK_ROWS;
                                    b.blocks.entry(block_id).or_default().observe_upsert(row_id, &val_obj);
                                }
                            }
                            DecodedNumericValue::Null => {
                                b.row_count += 1;
                                b.null_count += 1;
                                if let Some(slice) = &b.dense_scalar {
                                    let _ = slice.upsert_value(row_id, &Value::Null);
                                }
                                if b.target.want_filter {
                                    if let Some(lc) = &mut b.low_card {
                                        lc.null_group.insert(row_id);
                                    }
                                    let block_id = row_id / SMFI_MICRO_BLOCK_ROWS;
                                    b.blocks
                                        .entry(block_id)
                                        .or_default()
                                        .observe_upsert(row_id, &Value::Null);
                                }
                            }
                            DecodedNumericValue::Float(_) => {}
                        }
                    }
                }
            }
            if !handled_fast {
                let decoded =
                    engine.decode_rowstore_column_values(raw_val, &col_indices, schema.columns.len(), missing_ref)?;
                for b in &mut builders {
                    let Ok(pos) = col_indices.binary_search(&b.target.col_idx) else {
                        continue;
                    };
                    let Some(val) = decoded.get(pos) else {
                        continue;
                    };
                    if value_has_nan(val) {
                        b.nan_row.get_or_insert(row_id);
                        b.low_card = None;
                        b.point_map = None;
                        b.blocks.clear();
                        continue;
                    }
                    b.row_count += 1;
                    if matches!(val, Value::Null) {
                        b.null_count += 1;
                    }
                    if let Some(slice) = &b.dense_scalar {
                        if !slice.upsert_value(row_id, val) {
                            b.dense_scalar = None;
                        }
                    }
                    if let Some(dict) = &b.paged_dict {
                        if !dict.upsert_value(row_id, val) {
                            b.paged_dict = None;
                        }
                    }
                    if !b.target.want_filter {
                        continue;
                    }
                    if matches!(val, Value::Null) {
                        if let Some(lc) = &mut b.low_card {
                            lc.null_group.insert(row_id);
                        }
                    } else {
                        b.hll.add(val);
                        if let Some(k) = canonical_smfi_key(val) {
                            b.table_bloom.insert_bytes(&k);
                            if let Some(lc) = &mut b.low_card {
                                let entry = lc
                                    .value_groups
                                    .entry(k.clone())
                                    .or_insert_with(|| (val.clone(), CompressedRowBitmap::default()));
                                entry.1.insert(row_id);
                                if lc.value_groups.len() > LOW_CARD_RATIO_MAX_DISTINCT {
                                    b.low_card = None;
                                }
                            }
                            if let Some(pm) = &mut b.point_map {
                                if b.row_count <= MAX_HASH_DIR_ROW_ENTRIES {
                                    let bucket = pm.entry(k).or_default();
                                    bucket.push(row_id);
                                    if bucket.len() > b.max_bucket_len {
                                        b.max_bucket_len = bucket.len();
                                    }
                                } else {
                                    b.point_map = None;
                                }
                            }
                        } else {
                            b.low_card = None;
                            b.point_map = None;
                        }
                    }
                    let block_id = row_id / SMFI_MICRO_BLOCK_ROWS;
                    b.blocks.entry(block_id).or_default().observe_upsert(row_id, val);
                }
                if builders.iter().all(ColBuilder::is_spent) {
                    break;
                }
            }

            iter.next();
        }
        drop(iter);

        // True of the rows read, whatever has been written meanwhile.
        for b in &builders {
            if b.nan_row.is_some() {
                self.note_fruitless(table_name, BuildKind::Filter(b.target.col_idx), mark, b.nan_row);
            }
            if b.nan_row.is_some() || b.lost_slice() {
                self.note_fruitless(table_name, BuildKind::Slice(b.target.col_idx), mark, b.nan_row);
            }
        }

        // Verify zero concurrent mutations touched `table_name` while we scanned!
        if engine.is_branch_active()
            || engine.has_uncommitted_writes_for_table(table_name)
            || engine.smfi_table_ddl_generation_by_hash(table_hash) != schema_gen_before
            || engine.row_locks().table_epoch(table_name) != total_ep_before
            || engine.row_locks().untracked_table_epoch(table_name) != untracked_ep_before
            || engine.counter_change_epoch_by_hash(table_hash) != counter_ep_before
            || engine.row_counter_high_water(table_name).unwrap_or(0) != row_cnt_before
        {
            return Ok(true);
        }

        // Preserve any already-materialized columns on `table_name` when `table_state` is still clean!
        let table_state = match existing_table.filter(|t| t.matches_engine(engine, table_name)) {
            Some(clean_existing) => clean_existing,
            None if builders.iter().all(ColBuilder::is_spent) => return Ok(true),
            None => {
                let fresh = Arc::new(TableSmfiState::new(
                    table_name,
                    schema_gen_before,
                    untracked_ep_before,
                    counter_ep_before,
                    row_cnt_before,
                    schema.columns.len(),
                ));
                {
                    let _dir_guard = self.dir_lock.lock();
                    self.table_bloom
                        .fetch_or(Self::table_bloom_bit(table_name), Ordering::SeqCst);
                    self.active_table_count.fetch_add(1, Ordering::SeqCst);
                    if let Some(old) = self.tables.insert(table_name.to_string(), Arc::clone(&fresh)) {
                        old.invalidated.store(true, Ordering::Release);
                        self.active_table_count.fetch_sub(1, Ordering::SeqCst);
                    }
                }
                fresh
            }
        };

        let mut cols_guard = table_state.columns.write();
        let mut idx_guard = table_state.col_by_idx.write();
        if idx_guard.len() < schema.columns.len() {
            idx_guard.resize(schema.columns.len(), None);
        }

        for b in builders {
            if b.nan_row.is_some() {
                cols_guard.remove(&b.target.col_name);
                if let Some(slot) = idx_guard.get_mut(b.target.col_idx) {
                    *slot = None;
                }
                continue;
            }
            if b.is_spent() {
                continue;
            }
            if cols_guard.len() >= MAX_ACCELERATED_COLS_PER_TABLE && !cols_guard.contains_key(&b.target.col_name) {
                continue;
            }

            let prev_acc = cols_guard.get(&b.target.col_name).cloned();
            let prev_tier = prev_acc.as_ref().map(|a| a.tier());

            let non_null_rows = b.row_count.saturating_sub(b.null_count);
            let keep_low_card = b
                .low_card
                .as_ref()
                .is_some_and(|lc| is_low_cardinality(lc.value_groups.len(), non_null_rows));
            let low_card = if keep_low_card { b.low_card } else { None };

            // Only build `SelectiveHashDirectory` when NOT already covered by `LowCardGroupedBitmap`
            // and equality lookups are genuinely selective (`max_bucket_len <= 64` or `<= 10%` of rows).
            let keep_point = low_card.is_none()
                && b.point_map.as_ref().is_some_and(|_| {
                    b.row_count > 0 && (b.max_bucket_len <= 64 || b.max_bucket_len.saturating_mul(10) <= b.row_count)
                });
            let point_index = if keep_point {
                if let Some(mut pm) = b.point_map {
                    for ids in pm.values_mut() {
                        ids.sort_unstable();
                    }
                    Some(pm)
                } else {
                    None
                }
            } else {
                None
            };

            if b.target.want_point_dir && low_card.is_none() && point_index.is_none() {
                self.note_fruitless(table_name, BuildKind::Equality(b.target.col_idx), mark, None);
            }

            let merged_scalar = b
                .dense_scalar
                .inspect(|s| s.seal_full_non_null_pages())
                .or_else(|| prev_acc.as_ref().and_then(|p| p.dense_scalar.clone()));
            let merged_dict = b
                .paged_dict
                .or_else(|| prev_acc.as_ref().and_then(|p| p.paged_dict.clone()));
            let has_proj_slice = merged_scalar.is_some() || merged_dict.is_some();

            let filter_state = if b.target.want_filter {
                Some(ColumnFilterState {
                    table_bloom: b.table_bloom,
                    blocks: b.blocks,
                    low_card,
                    point_index,
                    hll: b.hll,
                    live_rows: b.row_count as u64,
                    null_rows: b.null_count as u64,
                    mutations_since_build: 0,
                })
            } else {
                prev_acc.as_ref().and_then(|p| {
                    p.filter.read().as_ref().map(|pf| ColumnFilterState {
                        table_bloom: pf.table_bloom.clone(),
                        blocks: pf.blocks.clone(),
                        low_card: pf.low_card.clone(),
                        point_index: pf.point_index.clone(),
                        hll: pf.hll.clone(),
                        live_rows: pf.live_rows,
                        null_rows: pf.null_rows,
                        mutations_since_build: pf.mutations_since_build,
                    })
                })
            };

            let selected_tier = if let Some(ref f) = filter_state {
                if f.low_card.is_some() {
                    SmfiIndexTier::LowCardGroupedBitmap
                } else if f.point_index.is_some() {
                    SmfiIndexTier::SelectiveHashDirectory
                } else if has_proj_slice {
                    SmfiIndexTier::PagedTypedColumnSlice
                } else {
                    SmfiIndexTier::ZoneBloomOnly
                }
            } else if has_proj_slice {
                SmfiIndexTier::PagedTypedColumnSlice
            } else {
                SmfiIndexTier::Learning
            };

            if let Some(pt) = prev_tier {
                if pt != SmfiIndexTier::Learning && pt != selected_tier {
                    let st = self.stats_for(table_name, &b.target.col_name);
                    st.tier_transitions.fetch_add(1, Ordering::Relaxed);
                }
            }

            let has_filter = filter_state.is_some();
            let stats = self.stats_for(table_name, &b.target.col_name);
            let accel = Arc::new(ImplicitColumnAccel {
                column_name: b.target.col_name.clone(),
                column_index: b.target.col_idx,
                tier: AtomicU8::new(selected_tier as u8),
                has_filter: AtomicBool::new(has_filter),
                filter: RwLock::new(filter_state),
                dense_scalar: merged_scalar,
                paged_dict: merged_dict,
                stats,
            });

            if let Some(slot) = idx_guard.get_mut(b.target.col_idx) {
                *slot = Some(Arc::clone(&accel));
            }
            cols_guard.insert(b.target.col_name, accel);
        }

        *table_state.col_by_idx_snap.write() = Arc::new(idx_guard.clone());
        table_state.col_snap_epoch.fetch_add(1, Ordering::Release);

        Ok(true)
    }

    /// Build a `BloomFilterReport` for `EXPLAIN (STORAGE)` from active SMFI Bloom filters.
    pub fn bloom_report(&self, table_name: &str) -> Option<BloomFilterReport> {
        let entry = self.tables.get(table_name)?;
        if entry.invalidated.load(Ordering::Acquire) {
            return None;
        }
        let guard = entry.columns.read();
        let mut any_bloom = false;
        let mut lookups = 0u64;
        let mut short_circuits = 0u64;
        for col in guard.values() {
            if col.has_filter.load(Ordering::Acquire) {
                any_bloom = true;
                if let Some(st) = self.workload.get(&(table_name.to_string(), col.column_name.clone())) {
                    lookups = lookups.saturating_add(st.bloom_lookups.load(Ordering::Relaxed));
                    short_circuits = short_circuits.saturating_add(st.bloom_short_circuits.load(Ordering::Relaxed));
                }
            }
        }
        if !any_bloom {
            return None;
        }
        Some(BloomFilterReport {
            enabled: true,
            target_fpr: 0.01,
            actual_fpr: (lookups > 0).then_some(0.01),
            fill_ratio: 0.5,
            lookups,
            true_negatives: short_circuits,
            false_positives: 0,
            effectiveness: BloomFilterEffectiveness::Excellent,
        })
    }

    /// Build a `ZoneMapReport` for `EXPLAIN (STORAGE)` from active SMFI micro-blocks.
    pub fn zone_map_report(&self, table_name: &str) -> Option<ZoneMapReport> {
        let entry = self.tables.get(table_name)?;
        if entry.invalidated.load(Ordering::Acquire) {
            return None;
        }
        let guard = entry.columns.read();
        if guard.is_empty() {
            return None;
        }
        let mut total_blocks = 0u64;
        let mut any_filter = false;
        let mut evaluated = 0u64;
        let mut skipped = 0u64;
        for col in guard.values() {
            if let Some(f) = col.filter.read().as_ref() {
                any_filter = true;
                let non_empty = f.blocks.values().filter(|b| !b.is_empty()).count() as u64;
                total_blocks = total_blocks.max(non_empty);
            }
            if let Some(st) = self.workload.get(&(table_name.to_string(), col.column_name.clone())) {
                evaluated = evaluated.saturating_add(st.blocks_evaluated.load(Ordering::Relaxed));
                skipped = skipped.saturating_add(st.blocks_skipped.load(Ordering::Relaxed));
            }
        }
        if !any_filter {
            return None;
        }
        let scanned = evaluated.saturating_sub(skipped);
        let skip_ratio = if evaluated > 0 {
            skipped as f64 / evaluated as f64
        } else {
            0.0
        };
        let effectiveness = if evaluated == 0 {
            ZoneMapEffectiveness::Unknown
        } else {
            ZoneMapEffectiveness::from_skip_ratio(skip_ratio)
        };
        Some(ZoneMapReport {
            enabled: true,
            total_blocks,
            blocks_skipped: skipped,
            blocks_scanned: scanned,
            skip_ratio,
            predicate_evaluations: evaluated,
            effectiveness,
        })
    }

    /// Collect diagnostic snapshots across all tracked `(table, column)` pairs for `pg_stat_smfi`.
    pub fn stats_snapshot(&self, engine: &StorageEngine) -> Vec<SmfiColumnStatSnapshot> {
        let mut out = Vec::with_capacity(self.workload.len());
        for item in &self.workload {
            let (table_name, column_name) = item.key();
            let st = item.value();
            let (has_bloom, has_zone_map, has_point_index, has_dense_int, micro_blocks) = self
                .tables
                .get(table_name)
                .filter(|t| t.matches_engine(engine, table_name))
                .and_then(|t| {
                    let g = t.columns.read();
                    g.get(column_name).map(|acc| {
                        let (hb, hz, hp, mb) = match acc.filter.read().as_ref() {
                            Some(f) => {
                                let non_empty = f.blocks.values().filter(|b| !b.is_empty()).count() as u64;
                                let eq_idx = f.low_card.is_some() || f.point_index.is_some();
                                (true, non_empty > 0, eq_idx, non_empty)
                            }
                            None => (false, false, false, 0),
                        };
                        (hb, hz, hp, acc.dense_scalar.is_some(), mb)
                    })
                })
                .unwrap_or((false, false, false, false, 0));
            out.push(SmfiColumnStatSnapshot {
                table_name: table_name.clone(),
                column_name: column_name.clone(),
                eq_queries: st.eq_queries.load(Ordering::Relaxed),
                range_queries: st.range_queries.load(Ordering::Relaxed),
                topk_queries: st.topk_queries.load(Ordering::Relaxed),
                has_bloom,
                has_zone_map,
                has_point_index,
                has_dense_int,
                micro_blocks,
                bloom_short_circuits: st.bloom_short_circuits.load(Ordering::Relaxed),
                point_hits: st.point_hits.load(Ordering::Relaxed),
                blocks_evaluated: st.blocks_evaluated.load(Ordering::Relaxed),
                blocks_skipped: st.blocks_skipped.load(Ordering::Relaxed),
                dense_topk_hits: st.dense_topk_hits.load(Ordering::Relaxed),
            });
        }
        out.sort_by(|a, b| {
            a.table_name
                .cmp(&b.table_name)
                .then_with(|| a.column_name.cmp(&b.column_name))
        });
        out
    }

    /// Collect adaptive tier, cardinality, NULL-group, value-group, and transition snapshots
    /// for `pg_stat_smfi_tiers` and `EXPLAIN (STORAGE)`.
    pub fn tier_snapshots(&self) -> Vec<SmfiTierSnapshot> {
        let mut out = Vec::with_capacity(self.workload.len());
        for item in &self.workload {
            let (table_name, column_name) = item.key();
            let st = item.value();
            let (tier_str, distinct_est, null_grouped, val_groups, paged_chunks) = self
                .tables
                .get(table_name)
                .filter(|t| !t.invalidated.load(Ordering::Acquire))
                .and_then(|t| {
                    let g = t.columns.read();
                    g.get(column_name).map(|acc| {
                        let tier_s = acc.tier().as_str();
                        let pages = acc.dense_scalar.as_ref().map_or(0, |s| s.pages());
                        let (dist, nulls, vgs) = match acc.filter.read().as_ref() {
                            Some(f) => {
                                let (exact_d, ng, vg) = match &f.low_card {
                                    Some(lc) => (
                                        lc.value_groups.len() as u64,
                                        lc.null_group.len(),
                                        lc.value_groups.len() as u64,
                                    ),
                                    None => (f.hll.estimate(), f.null_rows, 0),
                                };
                                (exact_d, ng, vg)
                            }
                            None => (0, 0, 0),
                        };
                        (tier_s, dist, nulls, vgs, pages)
                    })
                })
                .unwrap_or((SmfiIndexTier::Learning.as_str(), 0, 0, 0, 0));
            out.push(SmfiTierSnapshot {
                table_name: table_name.clone(),
                column_name: column_name.clone(),
                index_tier: tier_str,
                distinct_estimate: distinct_est,
                null_grouped_rows: null_grouped,
                value_groups: val_groups,
                paged_chunks,
                point_proj_hits: st.point_proj_hits.load(Ordering::Relaxed),
                tier_transitions: st.tier_transitions.load(Ordering::Relaxed),
            });
        }
        out.sort_by(|a, b| {
            a.table_name
                .cmp(&b.table_name)
                .then_with(|| a.column_name.cmp(&b.column_name))
        });
        out
    }

    /// Return active SMFI tier descriptions for `table_name` (used by `EXPLAIN (STORAGE)`).
    pub fn table_tier_indexes(&self, table_name: &str) -> Vec<(String, String, u64)> {
        let Some(entry) = self.tables.get(table_name) else {
            return Vec::new();
        };
        if entry.invalidated.load(Ordering::Acquire) {
            return Vec::new();
        }
        let guard = entry.columns.read();
        let mut out = Vec::with_capacity(guard.len());
        for acc in guard.values() {
            let tier = acc.tier();
            if tier != SmfiIndexTier::Learning {
                let card = acc.filter.read().as_ref().map_or(0, |f| {
                    f.low_card
                        .as_ref()
                        .map_or_else(|| f.hll.estimate(), |lc| lc.value_groups.len() as u64)
                });
                out.push((acc.column_name.clone(), format!("SMFI_{}", tier.as_str()), card));
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }
}

impl LowCardValueGroups {
    fn matching_bitmaps_for_predicate(&self, pred: &AnalyzedPredicate) -> Option<Vec<&CompressedRowBitmap>> {
        let mut out = Vec::new();
        match pred.op {
            PredicateOp::IsNull => {
                if !self.null_group.is_empty() {
                    out.push(&self.null_group);
                }
                Some(out)
            }
            PredicateOp::IsNotNull => {
                for (_, bm) in self.value_groups.values() {
                    if !bm.is_empty() {
                        out.push(bm);
                    }
                }
                Some(out)
            }
            PredicateOp::Eq => {
                let key = canonical_smfi_key(&pred.value)?;
                if let Some((_, bm)) = self.value_groups.get(&key) {
                    if !bm.is_empty() {
                        out.push(bm);
                    }
                }
                Some(out)
            }
            PredicateOp::In => {
                let mut seen: Vec<&[u8]> = Vec::new();
                for v in &pred.value_list {
                    if matches!(v, Value::Null) {
                        continue;
                    }
                    let key = canonical_smfi_key(v)?;
                    if let Some((stored_key, (_, bm))) = self.value_groups.get_key_value(&key) {
                        if !bm.is_empty() && !seen.contains(&stored_key.as_slice()) {
                            seen.push(stored_key.as_slice());
                            out.push(bm);
                        }
                    }
                }
                Some(out)
            }
            PredicateOp::Lt | PredicateOp::LtEq | PredicateOp::Gt | PredicateOp::GtEq => {
                for (val, bm) in self.value_groups.values() {
                    if bm.is_empty() {
                        continue;
                    }
                    let ord = compare_smfi_values(val, &pred.value)?;
                    let matched = match pred.op {
                        PredicateOp::Lt => ord == std::cmp::Ordering::Less,
                        PredicateOp::LtEq => ord != std::cmp::Ordering::Greater,
                        PredicateOp::Gt => ord == std::cmp::Ordering::Greater,
                        PredicateOp::GtEq => ord != std::cmp::Ordering::Less,
                        _ => false,
                    };
                    if matched {
                        out.push(bm);
                    }
                }
                Some(out)
            }
            PredicateOp::Between => {
                let hi = pred.value2.as_ref()?;
                for (val, bm) in self.value_groups.values() {
                    if bm.is_empty() {
                        continue;
                    }
                    let ord_lo = compare_smfi_values(val, &pred.value)?;
                    let ord_hi = compare_smfi_values(val, hi)?;
                    if ord_lo != std::cmp::Ordering::Less && ord_hi != std::cmp::Ordering::Greater {
                        out.push(bm);
                    }
                }
                Some(out)
            }
            PredicateOp::NotEq | PredicateOp::Like => None,
        }
    }

    fn matching_bitmaps_for_disjunction(&self, preds: &[AnalyzedPredicate]) -> Option<Vec<&CompressedRowBitmap>> {
        let mut out: Vec<&CompressedRowBitmap> = Vec::new();
        for pred in preds {
            let bms = self.matching_bitmaps_for_predicate(pred)?;
            for bm in bms {
                // Value groups and `null_group` are pairwise disjoint; pointer dedup
                // keeps overlapping OR branches (e.g. `c = 1 OR c IN (1, 2)`) exact.
                if !out.iter().any(|existing| std::ptr::eq(*existing, bm)) {
                    out.push(bm);
                }
            }
        }
        Some(out)
    }
}

enum ExactColumnMatches<'a> {
    Empty,
    Bitmaps(Vec<&'a CompressedRowBitmap>),
    SortedSlices(Vec<&'a [u64]>),
}

impl ExactColumnMatches<'_> {
    #[inline]
    fn exact_count(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::Bitmaps(bms) => bms.iter().map(|bm| bm.len()).sum(),
            Self::SortedSlices(slices) => slices.iter().map(|s| s.len() as u64).sum(),
        }
    }

    fn to_scan_plan(&self, max_rows: Option<usize>) -> SmfiScanPlan {
        if max_rows == Some(0) {
            return SmfiScanPlan::Empty;
        }
        match self {
            Self::Empty => SmfiScanPlan::Empty,
            Self::Bitmaps(bms) => {
                if bms.is_empty() {
                    return SmfiScanPlan::Empty;
                }
                if let [only] = bms.as_slice() {
                    let ids = only.to_vec_limited(max_rows);
                    return if ids.is_empty() {
                        SmfiScanPlan::Empty
                    } else {
                        SmfiScanPlan::CandidateRowIds(ids)
                    };
                }
                let mut ids = if let Some(limit) = max_rows {
                    let mut buf = Vec::with_capacity(limit.min(4096));
                    for bm in bms {
                        bm.extend_vec_limited(&mut buf, limit);
                        if buf.len() >= limit {
                            break;
                        }
                    }
                    buf
                } else {
                    let cap = usize::try_from(self.exact_count()).unwrap_or(1024).min(4_194_304);
                    let mut buf = Vec::with_capacity(cap);
                    for bm in bms {
                        bm.extend_vec(&mut buf);
                    }
                    buf
                };
                if ids.is_empty() {
                    SmfiScanPlan::Empty
                } else {
                    ids.sort_unstable();
                    SmfiScanPlan::CandidateRowIds(ids)
                }
            }
            Self::SortedSlices(slices) => {
                if slices.is_empty() {
                    return SmfiScanPlan::Empty;
                }
                if let [src] = slices.as_slice() {
                    let take = max_rows.map_or(src.len(), |cap| src.len().min(cap));
                    return match src.get(..take) {
                        Some(sub) if !sub.is_empty() => SmfiScanPlan::CandidateRowIds(sub.to_vec()),
                        _ => SmfiScanPlan::Empty,
                    };
                }
                let mut ids = if let Some(limit) = max_rows {
                    let mut buf = Vec::with_capacity(limit.min(4096));
                    for &sl in slices {
                        let rem = limit.saturating_sub(buf.len());
                        if rem == 0 {
                            break;
                        }
                        if let Some(sub) = sl.get(..sl.len().min(rem)) {
                            buf.extend_from_slice(sub);
                        }
                    }
                    buf
                } else {
                    let cap = usize::try_from(self.exact_count()).unwrap_or(1024).min(4_194_304);
                    let mut buf = Vec::with_capacity(cap);
                    for &sl in slices {
                        buf.extend_from_slice(sl);
                    }
                    buf
                };
                if ids.is_empty() {
                    SmfiScanPlan::Empty
                } else {
                    ids.sort_unstable();
                    SmfiScanPlan::CandidateRowIds(ids)
                }
            }
        }
    }

    fn intersect_sorted(&self, sorted_ids: &[u64]) -> Vec<u64> {
        if sorted_ids.is_empty() {
            return Vec::new();
        }
        match self {
            Self::Empty => Vec::new(),
            Self::Bitmaps(bms) => {
                if bms.is_empty() {
                    Vec::new()
                } else if let [only] = bms.as_slice() {
                    only.intersect_sorted_slice(sorted_ids)
                } else {
                    let mut out = Vec::new();
                    for bm in bms {
                        out.extend(bm.intersect_sorted_slice(sorted_ids));
                    }
                    out.sort_unstable();
                    out
                }
            }
            Self::SortedSlices(slices) => {
                if slices.is_empty() {
                    Vec::new()
                } else if let [only] = slices.as_slice() {
                    intersect_sorted(sorted_ids, only)
                } else {
                    let mut out = Vec::new();
                    for &sl in slices {
                        out.extend(intersect_sorted(sorted_ids, sl));
                    }
                    out.sort_unstable();
                    out
                }
            }
        }
    }
}

impl ColumnFilterState {
    fn point_index_slices<'a>(
        &'a self,
        pi: &'a HashMap<Vec<u8>, Vec<u64>>,
        pred: &AnalyzedPredicate,
    ) -> Option<ExactColumnMatches<'a>> {
        match pred.op {
            PredicateOp::Eq => {
                let key = canonical_smfi_key(&pred.value)?;
                match pi.get(&key) {
                    Some(ids) if !ids.is_empty() => Some(ExactColumnMatches::SortedSlices(vec![ids.as_slice()])),
                    _ => Some(ExactColumnMatches::Empty),
                }
            }
            PredicateOp::In => {
                let mut seen: Vec<&'a [u8]> = Vec::new();
                let mut slices: Vec<&'a [u64]> = Vec::new();
                for v in &pred.value_list {
                    if matches!(v, Value::Null) {
                        continue;
                    }
                    let key = canonical_smfi_key(v)?;
                    if let Some((stored_key, ids)) = pi.get_key_value(&key) {
                        if !ids.is_empty() && !seen.contains(&stored_key.as_slice()) {
                            seen.push(stored_key.as_slice());
                            slices.push(ids.as_slice());
                        }
                    }
                }
                if slices.is_empty() {
                    Some(ExactColumnMatches::Empty)
                } else {
                    Some(ExactColumnMatches::SortedSlices(slices))
                }
            }
            _ => None,
        }
    }

    fn bloom_proves_empty(&self, pred: &AnalyzedPredicate, stats: &ColumnWorkloadStats) -> bool {
        match pred.op {
            PredicateOp::Eq => {
                if let Some(k) = canonical_smfi_key(&pred.value) {
                    stats.bloom_lookups.fetch_add(1, Ordering::Relaxed);
                    if !self.table_bloom.might_contain_bytes(&k) {
                        stats.bloom_short_circuits.fetch_add(1, Ordering::Relaxed);
                        return true;
                    }
                }
                false
            }
            PredicateOp::In if !pred.value_list.is_empty() => {
                for v in &pred.value_list {
                    if matches!(v, Value::Null) {
                        continue;
                    }
                    let Some(k) = canonical_smfi_key(v) else {
                        return false;
                    };
                    stats.bloom_lookups.fetch_add(1, Ordering::Relaxed);
                    if self.table_bloom.might_contain_bytes(&k) {
                        return false;
                    }
                }
                stats.bloom_short_circuits.fetch_add(1, Ordering::Relaxed);
                true
            }
            _ => false,
        }
    }

    fn matching_exact(&self, pred: &AnalyzedPredicate, stats: &ColumnWorkloadStats) -> Option<ExactColumnMatches<'_>> {
        if matches!(pred.op, PredicateOp::Eq | PredicateOp::In) && self.bloom_proves_empty(pred, stats) {
            return Some(ExactColumnMatches::Empty);
        }
        if pred.op == PredicateOp::IsNull {
            if self.null_rows == 0 {
                return Some(ExactColumnMatches::Empty);
            }
            return self.low_card.as_ref().and_then(|lc| {
                let res = lc.matching_bitmaps_for_predicate(pred).map(|bms| {
                    if bms.is_empty() {
                        ExactColumnMatches::Empty
                    } else {
                        ExactColumnMatches::Bitmaps(bms)
                    }
                });
                if res.is_some() {
                    stats.point_hits.fetch_add(1, Ordering::Relaxed);
                }
                res
            });
        }
        if let Some(lc) = &self.low_card {
            let res = lc.matching_bitmaps_for_predicate(pred).map(|bms| {
                if bms.is_empty() {
                    ExactColumnMatches::Empty
                } else {
                    ExactColumnMatches::Bitmaps(bms)
                }
            });
            if res.is_some() {
                stats.point_hits.fetch_add(1, Ordering::Relaxed);
            }
            return res;
        }
        if matches!(pred.op, PredicateOp::Eq | PredicateOp::In) {
            if let Some(pi) = &self.point_index {
                let res = self.point_index_slices(pi, pred);
                if res.is_some() {
                    stats.point_hits.fetch_add(1, Ordering::Relaxed);
                }
                return res;
            }
        }
        None
    }

    fn matching_exact_disjunction(
        &self,
        preds: &[AnalyzedPredicate],
        stats: &ColumnWorkloadStats,
    ) -> Option<ExactColumnMatches<'_>> {
        if preds.is_empty() {
            return None;
        }
        if let Some(lc) = &self.low_card {
            let res = lc.matching_bitmaps_for_disjunction(preds).map(|bms| {
                if bms.is_empty() {
                    ExactColumnMatches::Empty
                } else {
                    ExactColumnMatches::Bitmaps(bms)
                }
            });
            if res.is_some() {
                stats.point_hits.fetch_add(1, Ordering::Relaxed);
            }
            return res;
        }
        if let Some(pi) = &self.point_index {
            let mut seen: Vec<&[u8]> = Vec::new();
            let mut slices: Vec<&[u64]> = Vec::new();
            for pred in preds {
                if pred.op == PredicateOp::IsNull && self.null_rows == 0 {
                    continue;
                }
                match pred.op {
                    PredicateOp::Eq => {
                        let key = canonical_smfi_key(&pred.value)?;
                        stats.bloom_lookups.fetch_add(1, Ordering::Relaxed);
                        if self.table_bloom.might_contain_bytes(&key) {
                            if let Some((stored_key, ids)) = pi.get_key_value(&key) {
                                if !ids.is_empty() && !seen.contains(&stored_key.as_slice()) {
                                    seen.push(stored_key.as_slice());
                                    slices.push(ids.as_slice());
                                }
                            }
                        }
                    }
                    PredicateOp::In => {
                        for v in &pred.value_list {
                            if matches!(v, Value::Null) {
                                continue;
                            }
                            let key = canonical_smfi_key(v)?;
                            stats.bloom_lookups.fetch_add(1, Ordering::Relaxed);
                            if self.table_bloom.might_contain_bytes(&key) {
                                if let Some((stored_key, ids)) = pi.get_key_value(&key) {
                                    if !ids.is_empty() && !seen.contains(&stored_key.as_slice()) {
                                        seen.push(stored_key.as_slice());
                                        slices.push(ids.as_slice());
                                    }
                                }
                            }
                        }
                    }
                    _ => return None,
                }
            }
            stats.point_hits.fetch_add(1, Ordering::Relaxed);
            return Some(if slices.is_empty() {
                ExactColumnMatches::Empty
            } else {
                ExactColumnMatches::SortedSlices(slices)
            });
        }
        if preds
            .iter()
            .all(|p| matches!(p.op, PredicateOp::Eq | PredicateOp::In) && self.bloom_proves_empty(p, stats))
        {
            return Some(ExactColumnMatches::Empty);
        }
        None
    }
}

enum ExactConjunctSet<'a> {
    Empty,
    AllExact(Vec<ExactColumnMatches<'a>>),
    Partial,
}

impl ImplicitSmfiManager {
    fn validate_clean_predicates(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        predicates: &[AnalyzedPredicate],
    ) -> Option<((u64, u64), Arc<TableSmfiState>)> {
        if predicates.is_empty() || engine.key_manager_ref().is_some() {
            return None;
        }
        if !predicates.iter().all(|p| {
            schema
                .columns
                .get(p.column_index)
                .is_some_and(|c| smfi_predicate_type_compatible(&c.data_type, p))
        }) {
            return None;
        }
        let stamp = Self::current_clean_stamp(engine, table_name)?;
        let table_entry = self.tables.get(table_name)?;
        if !table_entry.matches_engine(engine, table_name) {
            return None;
        }
        Some((stamp, Arc::clone(table_entry.value())))
    }

    fn with_exact_conjuncts<R>(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        predicates: &[AnalyzedPredicate],
        f_apply: impl FnOnce(ExactConjunctSet<'_>) -> Option<R>,
    ) -> Option<((u64, u64), R)> {
        let (stamp, table_entry) = self.validate_clean_predicates(engine, table_name, schema, predicates)?;
        let cols_guard = table_entry.columns.read();
        let mut col_entries = Vec::with_capacity(predicates.len());
        let mut all_present = true;
        for pred in predicates {
            let Some(col) = schema.columns.get(pred.column_index) else {
                all_present = false;
                break;
            };
            let Some(acc) = cols_guard.get(&col.name) else {
                all_present = false;
                continue;
            };
            if !acc.has_filter.load(Ordering::Acquire) {
                all_present = false;
                continue;
            }
            col_entries.push((acc.filter.read(), Arc::clone(&acc.stats), pred));
        }

        let set = if !all_present && col_entries.is_empty() {
            ExactConjunctSet::Partial
        } else {
            let mut exact_matches = Vec::with_capacity(col_entries.len());
            let mut proved_empty = false;
            let mut missing_exact = !all_present;
            for (guard, stats, pred) in &col_entries {
                let Some(filter_state) = guard.as_ref() else {
                    missing_exact = true;
                    continue;
                };
                match filter_state.matching_exact(pred, stats) {
                    Some(ExactColumnMatches::Empty) => {
                        proved_empty = true;
                        break;
                    }
                    Some(m) => exact_matches.push(m),
                    None => missing_exact = true,
                }
            }
            if proved_empty {
                ExactConjunctSet::Empty
            } else if !missing_exact && exact_matches.len() == predicates.len() {
                ExactConjunctSet::AllExact(exact_matches)
            } else {
                ExactConjunctSet::Partial
            }
        };

        let result = f_apply(set)?;
        if !table_entry.matches_engine(engine, table_name)
            || Self::current_clean_stamp(engine, table_name) != Some(stamp)
        {
            return None;
        }
        Some((stamp, result))
    }

    fn intersect_exact_matches(mut matches: Vec<ExactColumnMatches<'_>>, max_rows: Option<usize>) -> SmfiScanPlan {
        if matches.is_empty() {
            return SmfiScanPlan::Empty;
        }
        if let [only] = matches.as_slice() {
            return only.to_scan_plan(max_rows);
        }
        matches.sort_by_key(ExactColumnMatches::exact_count);
        let Some((first, rest)) = matches.split_first() else {
            return SmfiScanPlan::Empty;
        };
        let SmfiScanPlan::CandidateRowIds(mut ids) = first.to_scan_plan(None) else {
            return SmfiScanPlan::Empty;
        };
        for m in rest {
            ids = m.intersect_sorted(&ids);
            if ids.is_empty() {
                return SmfiScanPlan::Empty;
            }
        }
        if let Some(cap) = max_rows {
            ids.truncate(cap);
        }
        if ids.is_empty() {
            SmfiScanPlan::Empty
        } else {
            SmfiScanPlan::CandidateRowIds(ids)
        }
    }

    /// Exact ungrouped `COUNT(*)` via SMFI `LowCardGroupedBitmap` / `SelectiveHashDirectory` / Bloom.
    pub fn try_exact_count(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        predicates: &[AnalyzedPredicate],
    ) -> Option<((u64, u64), u64)> {
        // Fast path for a single `IS NOT NULL` predicate using tracked row/null counts.
        if let [only_pred] = predicates {
            if only_pred.op == PredicateOp::IsNotNull {
                let (stamp, table_entry) = self.validate_clean_predicates(engine, table_name, schema, predicates)?;
                let col = schema.columns.get(only_pred.column_index)?;
                let cols_guard = table_entry.columns.read();
                let acc = cols_guard.get(&col.name)?;
                if acc.has_filter.load(Ordering::Acquire) {
                    let f_guard = acc.filter.read();
                    if let Some(f) = f_guard.as_ref() {
                        let cnt = f.live_rows.saturating_sub(f.null_rows);
                        if table_entry.matches_engine(engine, table_name)
                            && Self::current_clean_stamp(engine, table_name) == Some(stamp)
                        {
                            return Some((stamp, cnt));
                        }
                        return None;
                    }
                }
            }
        }

        self.with_exact_conjuncts(engine, table_name, schema, predicates, |set| match set {
            ExactConjunctSet::Empty => Some(0),
            ExactConjunctSet::AllExact(matches) => {
                if let [only_match] = matches.as_slice() {
                    Some(only_match.exact_count())
                } else {
                    Some(match Self::intersect_exact_matches(matches, None) {
                        SmfiScanPlan::Empty => 0,
                        SmfiScanPlan::CandidateRowIds(ids) => ids.len() as u64,
                    })
                }
            }
            ExactConjunctSet::Partial => None,
        })
    }

    /// Exact ungrouped `COUNT(*)` for a single-column `OR` disjunction (e.g. `col = v OR col IS NULL`).
    pub fn try_exact_or_count(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        predicates: &[AnalyzedPredicate],
    ) -> Option<((u64, u64), u64)> {
        let col_idx = predicates.first()?.column_index;
        if predicates.iter().any(|p| p.column_index != col_idx) {
            return None;
        }
        let (stamp, table_entry) = self.validate_clean_predicates(engine, table_name, schema, predicates)?;
        let col = schema.columns.get(col_idx)?;
        let cols_guard = table_entry.columns.read();
        let acc = cols_guard.get(&col.name)?;
        if !acc.has_filter.load(Ordering::Acquire) {
            return None;
        }
        let f_guard = acc.filter.read();
        let f = f_guard.as_ref()?;
        let cnt = f.matching_exact_disjunction(predicates, &acc.stats)?.exact_count();
        if !table_entry.matches_engine(engine, table_name)
            || Self::current_clean_stamp(engine, table_name) != Some(stamp)
        {
            return None;
        }
        Some((stamp, cnt))
    }

    /// Plan an unindexed scan with optional `LIMIT` truncation (only applied when all
    /// predicates are resolved by exact SMFI tiers). Returns `(stamp, plan, all_exact)`.
    pub fn try_plan_scan_limited(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        predicates: &[AnalyzedPredicate],
        max_rows: Option<usize>,
    ) -> Option<((u64, u64), SmfiScanPlan, bool)> {
        if let Some((stamp, plan)) =
            self.with_exact_conjuncts(engine, table_name, schema, predicates, |set| match set {
                ExactConjunctSet::Empty => Some(SmfiScanPlan::Empty),
                ExactConjunctSet::AllExact(matches) => Some(Self::intersect_exact_matches(matches, max_rows)),
                ExactConjunctSet::Partial => None,
            })
        {
            return Some((stamp, plan, true));
        }
        self.try_plan_scan(engine, table_name, schema, predicates)
            .map(|(stamp, plan)| (stamp, plan, false))
    }

    /// Plan a single-column `OR` scan with optional `LIMIT` truncation via `LowCardGroupedBitmap` / `SelectiveHashDirectory`.
    pub fn try_plan_or_scan_limited(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        predicates: &[AnalyzedPredicate],
        max_rows: Option<usize>,
    ) -> Option<((u64, u64), SmfiScanPlan)> {
        let col_idx = predicates.first()?.column_index;
        if predicates.iter().any(|p| p.column_index != col_idx) {
            return None;
        }
        let (stamp, table_entry) = self.validate_clean_predicates(engine, table_name, schema, predicates)?;
        let col = schema.columns.get(col_idx)?;
        let cols_guard = table_entry.columns.read();
        let acc = cols_guard.get(&col.name)?;
        if !acc.has_filter.load(Ordering::Acquire) {
            return None;
        }
        let f_guard = acc.filter.read();
        let f = f_guard.as_ref()?;
        let plan = f
            .matching_exact_disjunction(predicates, &acc.stats)?
            .to_scan_plan(max_rows);
        if !table_entry.matches_engine(engine, table_name)
            || Self::current_clean_stamp(engine, table_name) != Some(stamp)
        {
            return None;
        }
        Some((stamp, plan))
    }

    /// Prune sorted ART range-lookup `row_id`s through SMFI residual predicates *before* fetching
    /// rows from RocksDB. Returns `Some((stamp, pruned_ids, all_exact))`.
    pub fn try_prune_sorted_candidates(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        predicates: &[AnalyzedPredicate],
        sorted_row_ids: &[u64],
    ) -> Option<((u64, u64), Vec<u64>, bool)> {
        let (stamp, table_entry) = self.validate_clean_predicates(engine, table_name, schema, predicates)?;
        if sorted_row_ids.is_empty() {
            return Some((stamp, Vec::new(), true));
        }
        let cols_guard = table_entry.columns.read();
        let mut current_ids: Cow<'_, [u64]> = Cow::Borrowed(sorted_row_ids);
        let mut all_exact = true;
        let mut any_pruned = false;

        for pred in predicates {
            let Some(col) = schema.columns.get(pred.column_index) else {
                all_exact = false;
                continue;
            };
            let Some(acc) = cols_guard.get(&col.name) else {
                all_exact = false;
                continue;
            };
            if !acc.has_filter.load(Ordering::Acquire) {
                all_exact = false;
                continue;
            }
            let f_guard = acc.filter.read();
            let Some(f) = f_guard.as_ref() else {
                all_exact = false;
                continue;
            };
            match f.matching_exact(pred, &acc.stats) {
                Some(ExactColumnMatches::Empty) => {
                    if !table_entry.matches_engine(engine, table_name)
                        || Self::current_clean_stamp(engine, table_name) != Some(stamp)
                    {
                        return None;
                    }
                    return Some((stamp, Vec::new(), true));
                }
                Some(exact) => {
                    any_pruned = true;
                    let next = exact.intersect_sorted(current_ids.as_ref());
                    if next.is_empty() {
                        if !table_entry.matches_engine(engine, table_name)
                            || Self::current_clean_stamp(engine, table_name) != Some(stamp)
                        {
                            return None;
                        }
                        return Some((stamp, Vec::new(), true));
                    }
                    current_ids = Cow::Owned(next);
                }
                None => {
                    all_exact = false;
                }
            }
        }

        if !any_pruned {
            return None;
        }
        if !table_entry.matches_engine(engine, table_name)
            || Self::current_clean_stamp(engine, table_name) != Some(stamp)
        {
            return None;
        }
        Some((stamp, current_ids.into_owned(), all_exact))
    }
}

#[inline]
fn parse_ascii_u64(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() || bytes.len() > 20 {
        return None;
    }
    let mut acc = 0u64;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    Some(acc)
}

fn intersect_sorted(a: &[u64], b: &[u64]) -> Vec<u64> {
    let mut out = Vec::with_capacity(a.len().min(b.len()));
    let mut i = 0usize;
    let mut j = 0usize;
    while let (Some(&av), Some(&bv)) = (a.get(i), b.get(j)) {
        match av.cmp(&bv) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(av);
                i += 1;
                j += 1;
            }
        }
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::super::art_index::dense_map_work;
    use super::*;
    use crate::EmbeddedDatabase;

    /// `t(id INT PRIMARY KEY, <column>)` with ids `1..=rows` and `value(id)` as SQL text.
    fn table(rows: i32, column: &str, value: impl Fn(i32) -> String) -> EmbeddedDatabase {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        create(&db, rows, column, value);
        db
    }

    fn create(db: &EmbeddedDatabase, rows: i32, column: &str, value: impl Fn(i32) -> String) {
        db.execute(&format!("CREATE TABLE t (id INT PRIMARY KEY, {column})"))
            .unwrap();
        insert(db, 1, rows, value);
        scan_work::take();
        dense_map_work::take();
    }

    fn insert(db: &EmbeddedDatabase, from: i32, to: i32, value: impl Fn(i32) -> String) {
        let ids: Vec<i32> = (from..=to).collect();
        for chunk in ids.chunks(1_000) {
            let rows: Vec<String> = chunk.iter().map(|&id| format!("({id}, {})", value(id))).collect();
            db.execute(&format!("INSERT INTO t VALUES {}", rows.join(", ")))
                .unwrap();
        }
    }

    fn select(db: &EmbeddedDatabase, column: &str, id: i32) -> Value {
        let rows = db
            .query(&format!("SELECT {column} FROM t WHERE id = {id}"), &[])
            .unwrap();
        assert_eq!(rows.len(), 1, "id {id}");
        rows[0].values[0].clone()
    }

    fn has_slice(db: &EmbeddedDatabase, column: &str) -> bool {
        let smfi = db.storage.implicit_smfi();
        smfi.tables.get("t").is_some_and(|t| {
            t.matches_engine_for_point_pk(&db.storage)
                && t.columns.read().get(column).is_some_and(|c| c.has_projected_slice())
        })
    }

    fn email(id: i32) -> String {
        format!("user{id}@example.com")
    }

    fn quoted_email(id: i32) -> String {
        format!("'{}'", email(id))
    }

    /// A text column with too many values for a dictionary: the lookups after the first
    /// attempt know that, instead of reading the table again to find it out.
    #[test]
    fn a_text_column_with_many_values_is_tried_once() {
        let db = table(5_000, "email TEXT", quoted_email);
        for n in 0..200 {
            let id = 1 + (n * 37) % 5_000;
            assert_eq!(select(&db, "email", id), Value::String(email(id)));
        }
        let (scans, _) = scan_work::take();
        assert_eq!(scans, 1, "200 lookups");
    }

    /// 95 % lookups, 5 % inserts by key on 20,000 rows, for a text column with many
    /// values: neither the column nor the key map is built over and over.
    #[test]
    fn lookups_between_inserts_do_not_read_the_whole_table() {
        let db = table(20_000, "email TEXT", quoted_email);
        for round in 1..=25 {
            let last = 20_000 + round;
            db.execute(&format!("INSERT INTO t VALUES ({last}, {})", quoted_email(last)))
                .unwrap();
            for n in 0..19 {
                let id = if n == 0 {
                    last
                } else {
                    1 + (round * 7_919 + n * 1_009) % last
                };
                assert_eq!(select(&db, "email", id), Value::String(email(id)));
            }
        }
        let (scans, _) = scan_work::take();
        assert!(scans <= 1, "{scans} table scans for 25 inserts");
        let (walks, _) = dense_map_work::take();
        assert!(walks <= 2, "{walks} index walks for 25 inserts");
    }

    /// A few changed rows leave the verdict standing. Once the whole column has a handful
    /// of values it gets its dictionary, which then answers.
    #[test]
    fn a_text_column_gets_its_dictionary_once_its_values_are_few() {
        let db = table(5_000, "email TEXT", quoted_email);
        for id in 1..=100 {
            select(&db, "email", id);
        }
        scan_work::take();
        for id in 1..=100 {
            db.execute(&format!("UPDATE t SET email = 'changed' WHERE id = {id}"))
                .unwrap();
            for id in id..id + 10 {
                select(&db, "email", id);
            }
        }
        for round in 0..8 {
            let from = 5_001 + round * 100;
            insert(&db, from, from + 99, quoted_email);
            for id in from..from + 100 {
                select(&db, "email", id);
            }
        }
        assert_eq!(scan_work::take(), (0, 0), "after 100 updates and 16 % more rows");
        assert!(!has_slice(&db, "email"));

        db.execute("UPDATE t SET email = 'group' || (id % 7)").unwrap();
        for id in 1..=1_000 {
            assert_eq!(select(&db, "email", id), Value::String(format!("group{}", id % 7)));
        }
        assert_eq!(scan_work::take().0, 1);
        assert!(has_slice(&db, "email"));
    }

    /// DDL starts over: the new rows may be nothing like the old ones.
    #[test]
    fn a_replaced_table_is_tried_again() {
        let db = table(5_000, "email TEXT", quoted_email);
        let few = |id: i32| format!("'group{}'", id % 7);
        let look_up = |id: i32| assert_eq!(select(&db, "email", id), Value::String(format!("group{}", id % 7)));
        for id in 1..=100 {
            select(&db, "email", id);
        }
        db.execute("DROP TABLE t").unwrap();
        create(&db, 5_000, "email TEXT", few);
        (1..=1_000).for_each(look_up);
        assert!(has_slice(&db, "email"), "after DROP and CREATE");

        db.execute("TRUNCATE TABLE t").unwrap();
        insert(&db, 1, 5_000, quoted_email);
        for id in 1..=1_000 {
            assert_eq!(select(&db, "email", id), Value::String(email(id)));
        }
        assert!(!has_slice(&db, "email"));
        db.execute("TRUNCATE TABLE t").unwrap();
        insert(&db, 1, 5_000, few);
        (1..=1_000).for_each(look_up);
        assert!(has_slice(&db, "email"), "after TRUNCATE");
    }

    /// NaN keeps a float column out of memory: found out once, not at every lookup.
    #[test]
    fn a_float_column_with_a_nan_is_tried_once() {
        let db = table(5_000, "f FLOAT8", |id| {
            if id == 4_000 {
                "'NaN'::float8".to_string()
            } else {
                format!("{id}.5")
            }
        });
        for id in 1..=200 {
            assert_eq!(select(&db, "f", id), Value::Float8(f64::from(id) + 0.5));
        }
        assert_eq!(scan_work::take().0, 1);
    }

    /// The same column among the output of a Top-K query, which reads it from the rows.
    #[test]
    fn a_top_k_query_does_not_scan_for_a_column_with_a_nan() {
        let db = table(5_000, "score INT, f FLOAT8", |id| {
            let f = if id == 4_000 { "'NaN'::float8" } else { "0.5" };
            format!("{}, {f}", (id * 7) % 5_003)
        });
        for _ in 0..10 {
            let rows = db
                .query(
                    "SELECT id, score, f FROM t WHERE id BETWEEN 10 AND 3000 ORDER BY score DESC LIMIT 3",
                    &[],
                )
                .unwrap();
            let mut want: Vec<i32> = (10..=3_000).map(|id| (id * 7) % 5_003).collect();
            want.sort_unstable_by(|a, b| b.cmp(a));
            let got: Vec<Value> = rows.iter().map(|row| row.values[1].clone()).collect();
            assert_eq!(got, want.into_iter().take(3).map(Value::Int4).collect::<Vec<_>>());
        }
        let (scans, _) = scan_work::take();
        assert!(scans <= 2, "{scans} scans for 10 queries");
    }

    /// A table keeps a fixed number of columns in memory; one more is not read for nothing.
    #[test]
    fn a_column_past_the_limit_is_not_scanned_for() {
        let names: Vec<String> = (1..=MAX_ACCELERATED_COLS_PER_TABLE + 1)
            .map(|n| format!("c{n}"))
            .collect();
        let columns: Vec<String> = names.iter().map(|name| format!("{name} INT")).collect();
        let db = table(4_200, &columns.join(", "), |id| {
            vec![id.to_string(); names.len()].join(", ")
        });
        for name in &names[..MAX_ACCELERATED_COLS_PER_TABLE] {
            for id in 1..=20 {
                assert_eq!(select(&db, name, id), Value::Int4(id));
            }
            assert!(has_slice(&db, name), "{name}");
        }
        scan_work::take();
        for id in 1..=100 {
            assert_eq!(select(&db, &names[MAX_ACCELERATED_COLS_PER_TABLE], id), Value::Int4(id));
        }
        assert_eq!(scan_work::take(), (0, 0));
    }

    /// Many values, one of them in a fifth of the rows: neither bitmaps nor a directory
    /// suit the column, and equality queries on it stop asking for them.
    #[test]
    fn an_unsuitable_column_is_not_rebuilt_for_every_equality_query() {
        let db = table(6_000, "city TEXT", |id| {
            if id % 5 == 0 {
                "'big'".to_string()
            } else {
                format!("'city{id}'")
            }
        });
        for id in 1..=20 {
            let id = if id % 5 == 0 { id + 1 } else { id };
            let rows = db
                .query(&format!("SELECT id FROM t WHERE city = 'city{id}'"), &[])
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].values[0], Value::Int4(id));
        }
        let (scans, _) = scan_work::take();
        assert!((1..=2).contains(&scans), "{scans} scans for 20 queries");
    }

    /// A NULL keeps a sort column out of the order cache: found out once.
    #[test]
    fn a_sort_column_with_a_null_is_tried_once() {
        let db = table(5_000, "score INT", |id| {
            if id == 4_990 {
                "NULL".to_string()
            } else {
                (10_000 - id).to_string()
            }
        });
        for n in 0..10 {
            let rows = db
                .query(
                    &format!("SELECT id, score FROM t ORDER BY score LIMIT 3 OFFSET {}", 40 + n),
                    &[],
                )
                .unwrap();
            let ids: Vec<Value> = rows.iter().map(|row| row.values[0].clone()).collect();
            // Row 4,990 has no score and sorts last, so the ids above it are one place nearer.
            let want: Vec<Value> = (0..3).map(|i| Value::Int4(4_959 - n - i)).collect();
            assert_eq!(ids, want);
        }
        assert_eq!(scan_work::take().0, 1);
    }

    /// One NULL keeps the sort column out of the order cache as long as it is there, however
    /// many other rows change. Once that row has a value, or is gone, the next query builds it.
    #[test]
    fn a_sort_column_gets_its_order_once_the_null_is_repaired() {
        for repair in [
            "UPDATE t SET score = 9000 WHERE id = 2500",
            "DELETE FROM t WHERE id = 2500",
        ] {
            let db = table(5_000, "score INT, note TEXT", |id| {
                let score = if id == 2_500 {
                    "NULL".to_string()
                } else {
                    id.to_string()
                };
                format!("{score}, 'n'")
            });
            let scans_for_pages = |pages: usize| {
                for _ in 0..pages {
                    let rows = db
                        .query("SELECT id, score FROM t ORDER BY score LIMIT 3 OFFSET 40", &[])
                        .unwrap();
                    let ids: Vec<Value> = rows.iter().map(|row| row.values[0].clone()).collect();
                    assert_eq!(ids, [41, 42, 43].map(Value::Int4));
                }
                scan_work::take().0
            };
            assert_eq!(scans_for_pages(5), 1);
            for change in [
                "UPDATE t SET score = 9001 WHERE id = 4000",
                "UPDATE t SET note = 'seen' WHERE id = 2500",
                "DELETE FROM t WHERE id = 4001",
            ] {
                db.execute(change).unwrap();
                assert_eq!(scans_for_pages(3), 0, "{change}");
            }
            db.execute(repair).unwrap();
            assert!(scans_for_pages(5) >= 1, "{repair}");
            let cached = db.storage.implicit_smfi().order_slices.iter().any(|entry| {
                let slice = entry.value().slice.read();
                entry.key().0 == "t" && slice.is_some()
            });
            assert!(cached, "{repair}");
            assert_eq!(scans_for_pages(5), 0, "{repair}");
        }
    }

    /// The same for a NaN and the filters on its column.
    #[test]
    fn a_float_column_gets_its_filter_once_the_nan_is_repaired() {
        for repair in ["UPDATE t SET f = 0 WHERE id = 4000", "DELETE FROM t WHERE id = 4000"] {
            let db = table(5_000, "f FLOAT8", |id| {
                if id == 4_000 {
                    "'NaN'::float8".to_string()
                } else {
                    format!("{id}.5")
                }
            });
            let scans_for_filters = |queries: usize| {
                for _ in 0..queries {
                    let rows = db
                        .query_params("SELECT id FROM t WHERE f = $1", &[Value::Float8(17.5)])
                        .unwrap();
                    // Without a filter the comparison itself takes a NaN for equal.
                    assert!(rows.iter().any(|row| row.values[0] == Value::Int4(17)));
                }
                scan_work::take().0
            };
            let has_filter = || {
                let tables = &db.storage.implicit_smfi().tables;
                tables.get("t").is_some_and(|t| {
                    let columns = t.columns.read();
                    columns.get("f").is_some_and(|c| c.has_filter.load(Ordering::Acquire))
                })
            };
            assert_eq!(scans_for_filters(6), 1);
            db.execute("UPDATE t SET f = 1 WHERE id = 1").unwrap();
            assert_eq!(scans_for_filters(3), 0);
            assert!(!has_filter());
            db.execute(repair).unwrap();
            assert!(scans_for_filters(6) >= 1, "{repair}");
            assert!(has_filter(), "{repair}");
            assert_eq!(scans_for_filters(6), 0, "{repair}");
        }
    }

    /// Changes too few to show by themselves that a column is worth another scan: `ANALYZE`
    /// says so, on a small table and on one whose statistics it only estimates.
    #[test]
    fn analyze_gives_an_unsuitable_column_another_try() {
        for rows in [5_000, 20_500] {
            let db = table(rows, "city TEXT", |id| {
                format!("'city{}'", if id <= 300 { id } else { 1 })
            });
            // Other rows each time, none of them in the row cache.
            let scans_for_lookups = |from: i32| {
                db.storage.row_cache().invalidate_table("t");
                for id in from..from + 200 {
                    assert_eq!(select(&db, "city", id), Value::String("city1".into()));
                }
                scan_work::take().0
            };
            assert_eq!(scans_for_lookups(1_000), 1, "{rows} rows");
            assert!(!has_slice(&db, "city"));
            db.execute("UPDATE t SET city = 'city1' WHERE id <= 200").unwrap();
            scan_work::take();
            assert_eq!(scans_for_lookups(2_000), 0, "{rows} rows");
            db.execute("ANALYZE t").unwrap();
            scan_work::take();
            assert_eq!(scans_for_lookups(3_000), 1, "{rows} rows");
            assert!(has_slice(&db, "city"), "{rows} rows");
        }
    }

    /// Top-K by key range after every write. The keys of the winners are read from their rows
    /// until there is a map again; the table is not scanned to put that column in memory.
    #[test]
    fn a_top_k_query_after_each_write_does_not_scan_for_the_key_column() {
        let db = table(5_000, "score INT", |id| ((id * 7) % 5_003).to_string());
        for round in 0..30 {
            let last = 5_001 + round;
            db.execute(&format!("INSERT INTO t VALUES ({last}, {})", (last * 7) % 5_003))
                .unwrap();
            let (from, to) = (100 + round * 50, 200 + round * 50);
            let top = |columns: &str| -> Vec<Vec<Value>> {
                // As on a table that does not fit in the row cache.
                db.storage.row_cache().invalidate_table("t");
                let sql = format!("SELECT {columns} FROM t WHERE id BETWEEN {from} AND {to} ORDER BY score LIMIT 10");
                let rows = db.query(&sql, &[]).unwrap();
                rows.into_iter().map(|row| row.values).collect()
            };
            // Whatever `score` itself needs is done after this one.
            assert_eq!(top("score").len(), 10);
            scan_work::take();
            let mut want: Vec<(i32, i32)> = (from..=to).map(|id| ((id * 7) % 5_003, id)).collect();
            want.sort_unstable();
            let want: Vec<Vec<Value>> = want[..10]
                .iter()
                .map(|&(score, id)| vec![Value::Int4(id), Value::Int4(score)])
                .collect();
            assert_eq!(top("id, score"), want, "ids {from} to {to}");
            assert_eq!(scan_work::take(), (0, 0), "round {round}");
        }
    }

    /// Writes that drop a column's values from memory: they are read back in after
    /// enough lookups to pay for it, not at the first lookup after each write.
    #[test]
    fn a_dropped_column_is_read_again_in_proportion_to_the_lookups() {
        let db = table(8_000, "n INT", |id| id.to_string());
        for id in 1..=20 {
            assert_eq!(select(&db, "n", id), Value::Int4(id));
        }
        assert!(has_slice(&db, "n"));
        scan_work::take();
        for round in 0..20 {
            let from = 8_001 + round * 100;
            insert(&db, from, from + 99, |id| id.to_string());
            assert!(!has_slice(&db, "n"), "an insert of 100 rows drops the column");
            for id in from..from + 10 {
                assert_eq!(select(&db, "n", id), Value::Int4(id));
            }
        }
        let (scans, _) = scan_work::take();
        assert!(scans <= 1, "{scans} scans for 20 inserts and 200 lookups");
        for id in 1..=1_000 {
            assert_eq!(select(&db, "n", id), Value::Int4(id));
        }
        assert!(has_slice(&db, "n"), "after the writes stopped");
    }

    /// Lookups, ranges and OFFSET through SQL against the same rows kept in the test.
    #[test]
    fn mixed_writes_and_reads_match_the_rows_written() {
        let mut seed = 0x2545_F491_4F6C_DD1D_u64;
        let mut random = move |below: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % below
        };
        let db = table(4_500, "name TEXT", |id| format!("'n{id}'"));
        let mut plain: BTreeMap<i32, String> = (1..=4_500).map(|id| (id, format!("n{id}"))).collect();
        for op in 0..1_500 {
            let id = 1 + random(4_800) as i32;
            match random(if op % 300 < 150 { 5 } else { 8 }) {
                0..=2 => {
                    let rows = db.query(&format!("SELECT name FROM t WHERE id = {id}"), &[]).unwrap();
                    let got: Vec<Value> = rows.into_iter().flat_map(|row| row.values).collect();
                    let want: Vec<Value> = plain.get(&id).map(|s| Value::String(s.clone())).into_iter().collect();
                    assert_eq!(got, want, "id {id}");
                }
                3 => {
                    let hi = id + random(300) as i32;
                    let rows = db
                        .query(
                            &format!("SELECT count(*), sum(id) FROM t WHERE id BETWEEN {id} AND {hi}"),
                            &[],
                        )
                        .unwrap();
                    let ids: Vec<i64> = plain.range(id..=hi).map(|(&id, _)| i64::from(id)).collect();
                    assert_eq!(rows[0].values[0], Value::Int8(ids.len() as i64));
                    let sum = (!ids.is_empty()).then(|| ids.iter().sum::<i64>().to_string());
                    let got = match &rows[0].values[1] {
                        Value::Null => None,
                        Value::Int8(n) => Some(n.to_string()),
                        Value::Numeric(n) => Some(n.clone()),
                        other => panic!("sum is {other:?}"),
                    };
                    assert_eq!(got, sum, "{id}..={hi}");
                }
                4 => {
                    let offset = random(5_000);
                    let rows = db
                        .query(&format!("SELECT id FROM t ORDER BY id LIMIT 5 OFFSET {offset}"), &[])
                        .unwrap();
                    let got: Vec<Value> = rows.into_iter().flat_map(|row| row.values).collect();
                    let want: Vec<Value> = plain
                        .keys()
                        .skip(offset as usize)
                        .take(5)
                        .map(|&id| Value::Int4(id))
                        .collect();
                    assert_eq!(got, want, "offset {offset}");
                }
                5 | 6 if !plain.contains_key(&id) => {
                    db.execute(&format!("INSERT INTO t VALUES ({id}, 'x{op}')")).unwrap();
                    plain.insert(id, format!("x{op}"));
                }
                5 | 6 => {
                    db.execute(&format!("UPDATE t SET name = 'y{op}' WHERE id = {id}"))
                        .unwrap();
                    plain.insert(id, format!("y{op}"));
                }
                _ => {
                    db.execute(&format!("DELETE FROM t WHERE id = {id}")).unwrap();
                    plain.remove(&id);
                }
            }
        }
    }
}
