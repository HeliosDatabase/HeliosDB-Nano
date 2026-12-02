//! Self-Maintaining Implicit Storage Accelerator (SMFI 2.0).
//!
//! Workload-driven implicit storage structures for unindexed predicates and
//! hot range-sort columns, requiring zero explicit `CREATE INDEX` DDL:
//! 1. **Lock-free Workload Learner**: Tracks per-column equality, `IN`-list,
//!    range, and Top-K sort frequency and selectivity via atomic counters.
//! 2. **Table & 1,024-Row Micro-Block Filters**: Lock-free `&self` Kirsch-Mitzenmacher
//!    Bloom filters over canonical SQL value keys (`Int2(5) == Int4(5) == Int8(5)`)
//!    paired with 1,024-row micro-block Zone Maps (`min`, `max`, `has_null`, `row_ids`)
//!    that prune non-matching blocks *before* RocksDB decompression/decoding.
//! 3. **Implicit Adaptive Point Micro-Index**: Automatically materializes an
//!    epoch-stamped value-to-`RowId` hash directory for selective hot equality
//!    and `IN` predicates on unindexed columns.
//! 4. **Implicit Dense Integer Column Vector (`DenseIntColumnCache`)**: Compact
//!    `i64` + presence/null bitsets for hot range-sort columns (`BETWEEN ... ORDER BY col LIMIT k`),
//!    evaluating Top-K heaps in RAM before fetching only the `k` winners.
//!
//! Every read verifies `(schema_generation, table_epoch)` and absence of uncommitted
//! table writes both *before* and *after* probing storage, preserving strict ACID
//! and MVCC linearizability with zero false negatives.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::RwLock;

use super::predicate_pushdown::{AnalyzedPredicate, PredicateOp};
use super::{ArtIndexManager, StorageEngine};
use crate::sql::explain_storage::{ZoneMapEffectiveness, ZoneMapReport};
use crate::storage::prefix_decode::DecodedNumericValue;
use crate::storage::simd_agg::FixedNumericColumnLayout;
use crate::{ColumnStorageMode, DataType, Result, Schema, Tuple, Value};

/// Number of `row_id` slots grouped into one micro-block summary.
pub const SMFI_MICRO_BLOCK_ROWS: u64 = 1024;

/// Maximum tables holding materialized implicit accelerators simultaneously.
const MAX_ACCELERATED_TABLES: usize = 32;

/// Maximum accelerated columns per table.
const MAX_ACCELERATED_COLS_PER_TABLE: usize = 8;

/// Maximum `row_id` span eligible for a dense flat `i64` vector (~20 MiB cap).
const MAX_DENSE_INT_ROW_ID: u64 = 2_500_000;

/// Maximum table row count eligible for an implicit hash point directory.
const MAX_POINT_INDEX_ROWS: usize = 2_000_000;

/// Lock-free immutable Bloom filter queried via shared `&self` references.
#[derive(Debug, Clone)]
pub struct CompactBloom {
    words: Vec<u64>,
    num_bits: usize,
    num_hashes: u32,
}

impl CompactBloom {
    /// Allocate a ~1% FPR Bloom filter for `expected_items`.
    pub fn with_capacity(expected_items: usize) -> Self {
        let n = expected_items.max(64);
        // ~9.6 bits/element => 10 bits/element rounded up to 64-bit words, k = 7.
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

/// Summary of one 1,024-row `row_id` micro-block (`block_id = row_id / 1024`).
#[derive(Debug, Clone, Default)]
pub struct MicroBlockSummary {
    pub min_val: Option<Value>,
    pub max_val: Option<Value>,
    pub has_null: bool,
    pub has_non_null: bool,
    pub block_bloom: Option<CompactBloom>,
    pub row_ids: Vec<u64>,
}

impl MicroBlockSummary {
    fn observe_value_only(&mut self, val: &Value) {
        if matches!(val, Value::Null) {
            self.has_null = true;
            return;
        }
        self.has_non_null = true;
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

    fn observe(&mut self, row_id: u64, val: &Value) {
        if self.row_ids.last().copied() != Some(row_id) {
            self.row_ids.push(row_id);
        }
        self.observe_value_only(val);
    }

    fn observe_live_update(&mut self, row_id: u64, val: &Value) {
        if let Err(pos) = self.row_ids.binary_search(&row_id) {
            self.row_ids.insert(pos, row_id);
        }
        self.observe_value_only(val);
    }

    fn may_match_predicate(&self, pred: &AnalyzedPredicate) -> bool {
        if self.row_ids.is_empty() {
            return false;
        }
        match pred.op {
            PredicateOp::IsNull => self.has_null,
            PredicateOp::IsNotNull => self.has_non_null,
            PredicateOp::Eq => {
                if !self.has_non_null {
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
                if !self.has_non_null || pred.value_list.is_empty() {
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
                if !self.has_non_null {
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
                if !self.has_non_null {
                    return false;
                }
                match &self.max_val {
                    Some(hi) => compare_smfi_values(hi, &pred.value) != Some(std::cmp::Ordering::Less),
                    None => true,
                }
            }
            PredicateOp::Lt => {
                if !self.has_non_null {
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
                if !self.has_non_null {
                    return false;
                }
                match &self.min_val {
                    Some(lo) => compare_smfi_values(lo, &pred.value) != Some(std::cmp::Ordering::Greater),
                    None => true,
                }
            }
            PredicateOp::Between => {
                if !self.has_non_null {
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

/// Lookup outcome from [`DenseIntColumnCache::get`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DenseIntSlot {
    /// `row_id` is absent or untracked.
    Missing,
    /// `row_id` is present and holds SQL `NULL`.
    Null,
    /// `row_id` is present and holds non-NULL integer `i64`.
    Int(i64),
}

/// Compact `row_id`-indexed integer column slice for `M5`-style range-sort queries.
#[derive(Debug, Clone)]
pub struct DenseIntColumnCache {
    values: Vec<i64>,
    non_null_bits: Vec<u64>,
    null_bits: Vec<u64>,
}

impl DenseIntColumnCache {
    fn with_max_row_id(max_row_id: u64) -> Option<Self> {
        if max_row_id == 0 || max_row_id > MAX_DENSE_INT_ROW_ID {
            return None;
        }
        let slots = usize::try_from(max_row_id.saturating_add(1)).ok()?;
        let words = slots.div_ceil(64);
        Some(Self {
            values: vec![0i64; slots],
            non_null_bits: vec![0u64; words],
            null_bits: vec![0u64; words],
        })
    }

    #[inline]
    fn set_int(&mut self, row_id: u64, value: i64) -> bool {
        let Ok(idx) = usize::try_from(row_id) else {
            return false;
        };
        if idx >= self.values.len() {
            if row_id > MAX_DENSE_INT_ROW_ID {
                return false;
            }
            let new_len = idx.saturating_add(1024).min((MAX_DENSE_INT_ROW_ID as usize) + 1);
            if idx >= new_len {
                return false;
            }
            self.values.resize(new_len, 0);
            let words = new_len.div_ceil(64);
            self.non_null_bits.resize(words, 0);
            self.null_bits.resize(words, 0);
        }
        if let Some(slot) = self.values.get_mut(idx) {
            *slot = value;
        }
        let word = idx >> 6;
        let mask = 1u64 << (idx & 63);
        if let Some(w) = self.non_null_bits.get_mut(word) {
            *w |= mask;
        }
        if let Some(w) = self.null_bits.get_mut(word) {
            *w &= !mask;
        }
        true
    }

    #[inline]
    fn set_null(&mut self, row_id: u64) -> bool {
        let Ok(idx) = usize::try_from(row_id) else {
            return false;
        };
        if idx >= self.values.len() {
            if row_id > MAX_DENSE_INT_ROW_ID {
                return false;
            }
            let new_len = idx.saturating_add(1024).min((MAX_DENSE_INT_ROW_ID as usize) + 1);
            if idx >= new_len {
                return false;
            }
            self.values.resize(new_len, 0);
            let words = new_len.div_ceil(64);
            self.non_null_bits.resize(words, 0);
            self.null_bits.resize(words, 0);
        }
        let word = idx >> 6;
        let mask = 1u64 << (idx & 63);
        if let Some(w) = self.null_bits.get_mut(word) {
            *w |= mask;
        }
        if let Some(w) = self.non_null_bits.get_mut(word) {
            *w &= !mask;
        }
        true
    }

    #[inline]
    fn clear_row(&mut self, row_id: u64) {
        if let Ok(idx) = usize::try_from(row_id) {
            let word = idx >> 6;
            let mask = 1u64 << (idx & 63);
            if let Some(w) = self.non_null_bits.get_mut(word) {
                *w &= !mask;
            }
            if let Some(w) = self.null_bits.get_mut(word) {
                *w &= !mask;
            }
        }
    }

    /// Look up `row_id` in the compact bitset + `i64` column vector.
    #[inline]
    pub fn get(&self, row_id: u64) -> DenseIntSlot {
        let Ok(idx) = usize::try_from(row_id) else {
            return DenseIntSlot::Missing;
        };
        let word = idx >> 6;
        let mask = 1u64 << (idx & 63);
        if self.non_null_bits.get(word).is_some_and(|w| (*w & mask) != 0) {
            return match self.values.get(idx) {
                Some(&v) => DenseIntSlot::Int(v),
                None => DenseIntSlot::Missing,
            };
        }
        if self.null_bits.get(word).is_some_and(|w| (*w & mask) != 0) {
            return DenseIntSlot::Null;
        }
        DenseIntSlot::Missing
    }
}

/// Epoch-stamped materialized implicit storage accelerator for one `(table, column)`.
#[derive(Debug, Clone)]
pub struct ImplicitColumnAccel {
    pub column_name: String,
    pub column_index: usize,
    pub schema_gen: u64,
    pub table_epoch: u64,
    pub table_bloom: CompactBloom,
    pub blocks: Vec<MicroBlockSummary>,
    pub point_index: Option<HashMap<Vec<u8>, Vec<u64>>>,
    pub dense_int: Option<DenseIntColumnCache>,
}

/// Per-`(table, column)` lock-free workload & hit counters.
#[derive(Debug, Default)]
struct ColumnWorkloadStats {
    eq_queries: AtomicU64,
    range_queries: AtomicU64,
    topk_queries: AtomicU64,
    bloom_short_circuits: AtomicU64,
    point_hits: AtomicU64,
    blocks_evaluated: AtomicU64,
    blocks_skipped: AtomicU64,
    dense_topk_hits: AtomicU64,
}

/// Diagnostic snapshot row exposed to `hdb_smfi_stats` and `EXPLAIN STORAGE`.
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

/// Result of consulting SMFI before scanning RocksDB.
pub enum SmfiScanPlan {
    /// Bloom filter or Zone Map proved 0 rows can match.
    Empty,
    /// Exact or block-pruned sorted `row_id` candidate list ready for targeted fetch.
    CandidateRowIds(Vec<u64>),
}

/// Self-Maintaining Implicit Storage Accelerator manager attached to `StorageEngine`.
pub struct ImplicitSmfiManager {
    workload: DashMap<(String, String), Arc<ColumnWorkloadStats>>,
    tables: DashMap<String, Arc<RwLock<HashMap<String, Arc<ImplicitColumnAccel>>>>>,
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

impl ImplicitSmfiManager {
    pub fn new() -> Self {
        Self {
            workload: DashMap::new(),
            tables: DashMap::new(),
        }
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

    /// Current linearizable stamp `(schema_generation, table_epoch)` when no
    /// uncommitted writes or branches are active on `table_name`.
    #[inline]
    pub fn current_clean_stamp(engine: &StorageEngine, table_name: &str) -> Option<(u64, u64)> {
        if engine.is_branch_active() || engine.has_uncommitted_writes_for_table(table_name) {
            return None;
        }
        let schema_gen = engine.schema_generation();
        let table_epoch = engine.row_locks().table_epoch(table_name);
        if engine.has_uncommitted_writes_for_table(table_name) {
            return None;
        }
        Some((schema_gen, table_epoch))
    }

    /// Record workload observations on unindexed predicates and opportunistically
    /// materialize implicit accelerators once a column becomes hot (`>= 2` scans).
    pub fn observe_and_maybe_prepare_scan(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        predicates: &[AnalyzedPredicate],
    ) {
        if predicates.is_empty() {
            return;
        }
        let Some((schema_gen, table_epoch)) = Self::current_clean_stamp(engine, table_name) else {
            return;
        };

        let mut want_build: Vec<(usize, String, bool, bool)> = Vec::new();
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
            let want_point = eq_cnt >= 2;
            let want_dense = matches!(col.data_type, DataType::Int2 | DataType::Int4 | DataType::Int8)
                && (range_cnt >= 2 || stats.topk_queries.load(Ordering::Relaxed) >= 1);

            let up_to_date = self
                .tables
                .get(table_name)
                .and_then(|t| {
                    let guard = t.read();
                    guard.get(&col.name).cloned()
                })
                .is_some_and(|acc| {
                    acc.schema_gen == schema_gen
                        && acc.table_epoch == table_epoch
                        && (!want_point || acc.point_index.is_some())
                        && (!want_dense || acc.dense_int.is_some())
                });
            if !up_to_date && !want_build.iter().any(|(idx, ..)| *idx == pred.column_index) {
                want_build.push((pred.column_index, col.name.clone(), want_point, want_dense));
            }
        }

        if !want_build.is_empty() {
            let _ = self.build_columns_for_table(engine, table_name, schema, &want_build);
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
        // Never short-circuit `SmfiScanPlan::Empty` across a conjunct that requires
        // runtime type coercion (e.g. `WHERE int_col = 'bad' AND ext_code = -999`),
        // so invalid cast syntax always reaches `Evaluator`.
        if !predicates.iter().all(|p| {
            schema
                .columns
                .get(p.column_index)
                .is_some_and(|c| smfi_predicate_type_compatible(&c.data_type, p))
        }) {
            return None;
        }
        let table_entry = self.tables.get(table_name)?;
        let cols_guard = table_entry.read();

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
            if acc.schema_gen != stamp.0 || acc.table_epoch != stamp.1 || acc.column_index != pred.column_index {
                continue;
            }
            let stats = self.stats_for(table_name, &pred.column_name);

            // 1. Table-level Bloom negative fast-out (< 1 µs, 0 RocksDB reads).
            if pred.op == PredicateOp::Eq {
                if let Some(key) = canonical_smfi_key(&pred.value) {
                    if !acc.table_bloom.might_contain_bytes(&key) {
                        stats.bloom_short_circuits.fetch_add(1, Ordering::Relaxed);
                        return Some((stamp, SmfiScanPlan::Empty));
                    }
                    // 2. Implicit Adaptive Point Micro-Index O(1) lookup.
                    if let Some(point_map) = &acc.point_index {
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
                }
            } else if pred.op == PredicateOp::In && !pred.value_list.is_empty() {
                let mut keys = Vec::with_capacity(pred.value_list.len());
                let mut all_canonical = true;
                for item in &pred.value_list {
                    if matches!(item, Value::Null) {
                        continue;
                    }
                    if let Some(k) = canonical_smfi_key(item) {
                        if acc.table_bloom.might_contain_bytes(&k) {
                            keys.push(k);
                        }
                    } else {
                        all_canonical = false;
                        break;
                    }
                }
                if all_canonical {
                    if keys.is_empty() {
                        stats.bloom_short_circuits.fetch_add(1, Ordering::Relaxed);
                        return Some((stamp, SmfiScanPlan::Empty));
                    }
                    if let Some(point_map) = &acc.point_index {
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

            // 3. 1,024-row Micro-Block Zone Map + Block Bloom pruning.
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
            ) && !acc.blocks.is_empty()
            {
                let mut total_non_empty = 0u64;
                let mut skipped = 0u64;
                let mut matching_ids = Vec::new();
                for block in &acc.blocks {
                    if block.row_ids.is_empty() {
                        continue;
                    }
                    total_non_empty += 1;
                    if block.may_match_predicate(pred) {
                        matching_ids.extend_from_slice(&block.row_ids);
                    } else {
                        skipped += 1;
                    }
                }
                stats.blocks_evaluated.fetch_add(total_non_empty, Ordering::Relaxed);
                stats.blocks_skipped.fetch_add(skipped, Ordering::Relaxed);
                if matching_ids.is_empty() {
                    return Some((stamp, SmfiScanPlan::Empty));
                }
                // Only use targeted row-id fetch when Zone/Block-Bloom pruned >= 50% of blocks!
                if total_non_empty >= 2 && skipped.saturating_mul(2) >= total_non_empty {
                    matching_ids.sort_unstable();
                    matching_ids.dedup();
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

        best_candidates.map(|ids| (stamp, SmfiScanPlan::CandidateRowIds(ids)))
    }

    /// Obtain or build a `DenseIntColumnCache` for `M5`-style range-sort Top-K queries.
    /// First query records interest and returns `None` (no cold latency penalty);
    /// second query builds the compact `i64` column slice; subsequent queries hit in RAM!
    pub fn get_or_prepare_dense_int_for_topk(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        sort_column: usize,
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

        if let Some(t) = self.tables.get(table_name) {
            let guard = t.read();
            if let Some(acc) = guard.get(&col.name) {
                if acc.schema_gen == stamp.0 && acc.table_epoch == stamp.1 && acc.dense_int.is_some() {
                    stats.dense_topk_hits.fetch_add(1, Ordering::Relaxed);
                    return Some((stamp, Arc::clone(acc)));
                }
            }
        }

        if topk_count < 2 {
            return None;
        }

        let want = [(sort_column, col.name.clone(), false, true)];
        self.build_columns_for_table(engine, table_name, schema, &want).ok()?;

        let fresh_stamp = Self::current_clean_stamp(engine, table_name)?;
        let t = self.tables.get(table_name)?;
        let guard = t.read();
        let acc = guard.get(&col.name)?;
        if acc.schema_gen == fresh_stamp.0 && acc.table_epoch == fresh_stamp.1 && acc.dense_int.is_some() {
            stats.dense_topk_hits.fetch_add(1, Ordering::Relaxed);
            Some((fresh_stamp, Arc::clone(acc)))
        } else {
            None
        }
    }

    /// Fast `O(1)` check whether `table_name` currently holds any materialized SMFI accelerators.
    #[inline]
    pub fn has_table(&self, table_name: &str) -> bool {
        !self.tables.is_empty() && self.tables.contains_key(table_name)
    }

    /// Incrementally maintain active `DenseIntColumnCache`, `point_index`, & `CompactBloom` on
    /// single-row fast `UPDATE` / `DELETE` so hot OLTP tables keep their implicit
    /// accelerators warm in `O(1)` without rebuilding.
    pub fn on_fast_row_committed(
        &self,
        table_name: &str,
        row_id: u64,
        old_tuple: Option<&Tuple>,
        new_tuple: Option<&Tuple>,
        schema_gen: u64,
        prev_epoch: u64,
        new_epoch: u64,
    ) {
        let Some(table_entry) = self.tables.get(table_name) else {
            return;
        };
        let mut guard = table_entry.write();
        if guard.is_empty() {
            return;
        }
        let mut to_remove = Vec::new();
        for (col_name, acc_arc) in guard.iter_mut() {
            if acc_arc.schema_gen != schema_gen || acc_arc.table_epoch != prev_epoch {
                to_remove.push(col_name.clone());
                continue;
            }
            let acc = Arc::make_mut(acc_arc);
            match new_tuple {
                Some(tuple) => {
                    let Some(val) = tuple.values.get(acc.column_index) else {
                        to_remove.push(col_name.clone());
                        continue;
                    };
                    if value_has_nan(val) {
                        to_remove.push(col_name.clone());
                        continue;
                    }
                    let old_val = old_tuple.and_then(|o| o.values.get(acc.column_index));
                    if old_val == Some(val) {
                        acc.table_epoch = new_epoch;
                        continue;
                    }
                    if let Some(key) = canonical_smfi_key(val) {
                        acc.table_bloom.insert_bytes(&key);
                    }
                    match old_val {
                        Some(ov) => {
                            if let Some(pm) = &mut acc.point_index {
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
                                if let Some(nk) = canonical_smfi_key(val) {
                                    let bucket = pm.entry(nk).or_default();
                                    if let Err(pos) = bucket.binary_search(&row_id) {
                                        bucket.insert(pos, row_id);
                                    }
                                } else if !matches!(val, Value::Null) {
                                    acc.point_index = None;
                                }
                            }
                        }
                        None => {
                            acc.point_index = None;
                        }
                    }
                    let block_idx = usize::try_from(row_id / SMFI_MICRO_BLOCK_ROWS).unwrap_or(usize::MAX);
                    if !acc.blocks.is_empty() {
                        if block_idx < 65_536 {
                            if acc.blocks.len() <= block_idx {
                                acc.blocks.resize_with(block_idx + 1, MicroBlockSummary::default);
                            }
                            if let Some(block) = acc.blocks.get_mut(block_idx) {
                                block.observe_live_update(row_id, val);
                            }
                        } else {
                            acc.blocks.clear();
                        }
                    }
                    if let Some(dense) = &mut acc.dense_int {
                        let ok = match val {
                            Value::Null => dense.set_null(row_id),
                            Value::Int2(v) => dense.set_int(row_id, i64::from(*v)),
                            Value::Int4(v) => dense.set_int(row_id, i64::from(*v)),
                            Value::Int8(v) => dense.set_int(row_id, *v),
                            _ => false,
                        };
                        if !ok {
                            acc.dense_int = None;
                        }
                    }
                    acc.table_epoch = new_epoch;
                }
                None => {
                    acc.point_index = None;
                    if let Some(dense) = &mut acc.dense_int {
                        dense.clear_row(row_id);
                    }
                    let block_idx = usize::try_from(row_id / SMFI_MICRO_BLOCK_ROWS).unwrap_or(usize::MAX);
                    if let Some(block) = acc.blocks.get_mut(block_idx) {
                        block.row_ids.retain(|&r| r != row_id);
                    }
                    acc.table_epoch = new_epoch;
                }
            }
        }
        for k in to_remove {
            guard.remove(&k);
        }
    }

    /// Clear cached accelerators for `table_name` (e.g. on `DROP TABLE` or `TRUNCATE`).
    pub fn invalidate_table(&self, table_name: &str) {
        self.tables.remove(table_name);
    }

    /// Build requested column accelerators in a single sequential pass over `data:{table}:`.
    fn build_columns_for_table(
        &self,
        engine: &StorageEngine,
        table_name: &str,
        schema: &Schema,
        targets: &[(usize, String, bool, bool)],
    ) -> Result<()> {
        if engine.key_manager_ref().is_some() || targets.is_empty() {
            return Ok(());
        }
        let Some(stamp_before) = Self::current_clean_stamp(engine, table_name) else {
            return Ok(());
        };
        if self.tables.len() >= MAX_ACCELERATED_TABLES && !self.tables.contains_key(table_name) {
            return Ok(());
        }

        let approx_rows = engine.art_indexes().pk_index_len(table_name).unwrap_or(4_096);
        let max_row_hint = u64::try_from(approx_rows.max(1)).unwrap_or(4_096);
        let missing = engine.missing_values(table_name)?;
        let missing_ref = missing.as_deref();

        struct ColBuilder {
            col_idx: usize,
            col_name: String,
            fast_int: Option<FixedNumericColumnLayout>,
            is_int: bool,
            has_nan: bool,
            table_bloom: CompactBloom,
            blocks: Vec<MicroBlockSummary>,
            blocks_complete: bool,
            point_map: Option<HashMap<Vec<u8>, Vec<u64>>>,
            dense_int: Option<DenseIntColumnCache>,
            max_bucket_len: usize,
            row_count: usize,
        }

        let mut col_indices: Vec<usize> = targets.iter().map(|(i, ..)| *i).collect();
        col_indices.sort_unstable();
        col_indices.dedup();
        let all_fast_int = targets.len() == 1
            && targets.first().is_some_and(|(idx, _, want_point, _)| {
                !*want_point && FixedNumericColumnLayout::for_column(schema, *idx).is_some()
            });

        let mut builders: Vec<ColBuilder> = Vec::with_capacity(targets.len());
        for (col_idx, col_name, want_point, want_dense) in targets {
            let Some(col_meta) = schema.columns.get(*col_idx) else {
                continue;
            };
            let is_int = matches!(col_meta.data_type, DataType::Int2 | DataType::Int4 | DataType::Int8);
            builders.push(ColBuilder {
                col_idx: *col_idx,
                col_name: col_name.clone(),
                fast_int: FixedNumericColumnLayout::for_column(schema, *col_idx),
                is_int,
                has_nan: false,
                table_bloom: CompactBloom::with_capacity(approx_rows.max(256)),
                blocks: Vec::with_capacity((approx_rows / 1024).saturating_add(2)),
                blocks_complete: true,
                point_map: (*want_point && approx_rows <= MAX_POINT_INDEX_ROWS)
                    .then(|| HashMap::with_capacity(approx_rows.min(65_536))),
                dense_int: (*want_dense && is_int)
                    .then(|| DenseIntColumnCache::with_max_row_id(max_row_hint))
                    .flatten(),
                max_bucket_len: 0,
                row_count: 0,
            });
        }
        if builders.is_empty() {
            return Ok(());
        }

        let prefix_str = format!("data:{table_name}:");
        let prefix = prefix_str.as_bytes();
        let mut iter = engine.raw_prefix_iterator_for_smfi(prefix);
        while iter.valid() {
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

            if all_fast_int {
                if let Some(b) = builders.first_mut() {
                    let extracted = b.fast_int.as_ref().and_then(|l| l.extract(raw_val)).or_else(|| {
                        super::prefix_decode::decode_tuple_numeric_column_value(raw_val, b.col_idx, missing_ref)
                    });
                    match extracted {
                        Some(DecodedNumericValue::Int(v)) => {
                            b.row_count += 1;
                            let val_obj = Value::Int8(v);
                            if let Some(k) = canonical_smfi_key(&val_obj) {
                                b.table_bloom.insert_bytes(&k);
                            }
                            let block_idx = usize::try_from(row_id / SMFI_MICRO_BLOCK_ROWS).unwrap_or(usize::MAX);
                            if b.blocks_complete {
                                if block_idx < 65_536 {
                                    if b.blocks.len() <= block_idx {
                                        b.blocks.resize_with(block_idx + 1, MicroBlockSummary::default);
                                    }
                                    if let Some(blk) = b.blocks.get_mut(block_idx) {
                                        blk.observe(row_id, &val_obj);
                                    }
                                } else {
                                    b.blocks_complete = false;
                                    b.blocks.clear();
                                }
                            }
                            if let Some(dense) = &mut b.dense_int {
                                if !dense.set_int(row_id, v) {
                                    b.dense_int = None;
                                }
                            }
                        }
                        Some(DecodedNumericValue::Null) => {
                            b.row_count += 1;
                            let block_idx = usize::try_from(row_id / SMFI_MICRO_BLOCK_ROWS).unwrap_or(usize::MAX);
                            if b.blocks_complete {
                                if block_idx < 65_536 {
                                    if b.blocks.len() <= block_idx {
                                        b.blocks.resize_with(block_idx + 1, MicroBlockSummary::default);
                                    }
                                    if let Some(blk) = b.blocks.get_mut(block_idx) {
                                        blk.observe(row_id, &Value::Null);
                                    }
                                } else {
                                    b.blocks_complete = false;
                                    b.blocks.clear();
                                }
                            }
                            if let Some(dense) = &mut b.dense_int {
                                if !dense.set_null(row_id) {
                                    b.dense_int = None;
                                }
                            }
                        }
                        _ => return Ok(()),
                    }
                }
            } else {
                let decoded =
                    engine.decode_rowstore_column_values(raw_val, &col_indices, schema.columns.len(), missing_ref)?;
                for b in &mut builders {
                    let Ok(pos) = col_indices.binary_search(&b.col_idx) else {
                        continue;
                    };
                    let Some(val) = decoded.get(pos) else {
                        continue;
                    };
                    if value_has_nan(val) {
                        b.has_nan = true;
                        b.point_map = None;
                        b.blocks_complete = false;
                        b.blocks.clear();
                        continue;
                    }
                    b.row_count += 1;
                    if let Some(k) = canonical_smfi_key(val) {
                        b.table_bloom.insert_bytes(&k);
                        if let Some(pm) = &mut b.point_map {
                            if b.row_count <= MAX_POINT_INDEX_ROWS {
                                let bucket = pm.entry(k).or_default();
                                bucket.push(row_id);
                                if bucket.len() > b.max_bucket_len {
                                    b.max_bucket_len = bucket.len();
                                }
                            } else {
                                b.point_map = None;
                            }
                        }
                    } else if !matches!(val, Value::Null) {
                        b.point_map = None;
                    }

                    let block_idx = usize::try_from(row_id / SMFI_MICRO_BLOCK_ROWS).unwrap_or(usize::MAX);
                    if b.blocks_complete {
                        if block_idx < 65_536 {
                            if b.blocks.len() <= block_idx {
                                b.blocks.resize_with(block_idx + 1, MicroBlockSummary::default);
                            }
                            if let Some(blk) = b.blocks.get_mut(block_idx) {
                                blk.observe(row_id, val);
                            }
                        } else {
                            b.blocks_complete = false;
                            b.blocks.clear();
                        }
                    }
                    if b.is_int {
                        if let Some(dense) = &mut b.dense_int {
                            let ok = match val {
                                Value::Null => dense.set_null(row_id),
                                Value::Int2(v) => dense.set_int(row_id, i64::from(*v)),
                                Value::Int4(v) => dense.set_int(row_id, i64::from(*v)),
                                Value::Int8(v) => dense.set_int(row_id, *v),
                                _ => false,
                            };
                            if !ok {
                                b.dense_int = None;
                            }
                        }
                    }
                }
            }

            iter.next();
        }
        drop(iter);

        // Verify no concurrent writer touched `table_name` while we scanned!
        let Some(stamp_after) = Self::current_clean_stamp(engine, table_name) else {
            return Ok(());
        };
        if stamp_after != stamp_before {
            return Ok(());
        }

        let table_map = Arc::clone(
            self.tables
                .entry(table_name.to_string())
                .or_insert_with(|| Arc::new(RwLock::new(HashMap::new())))
                .value(),
        );
        let mut guard = table_map.write();
        for mut b in builders {
            if b.has_nan {
                guard.remove(&b.col_name);
                continue;
            }
            if guard.len() >= MAX_ACCELERATED_COLS_PER_TABLE && !guard.contains_key(&b.col_name) {
                continue;
            }
            for blk in &mut b.blocks {
                blk.row_ids.sort_unstable();
                blk.row_ids.dedup();
            }
            // Keep `point_map` only when equality lookups are genuinely selective
            // (largest bucket <= 10% of table rows or <= 64 rows); low-cardinality
            // boolean/status columns use ZoneMap + Bloom instead of wasting RAM.
            let keep_point = b.point_map.as_ref().is_some_and(|_| {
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

            guard.insert(
                b.col_name.clone(),
                Arc::new(ImplicitColumnAccel {
                    column_name: b.col_name,
                    column_index: b.col_idx,
                    schema_gen: stamp_after.0,
                    table_epoch: stamp_after.1,
                    table_bloom: b.table_bloom,
                    blocks: b.blocks,
                    point_index,
                    dense_int: b.dense_int,
                }),
            );
        }

        Ok(())
    }

    /// Build a `ZoneMapReport` for `EXPLAIN STORAGE` from active SMFI micro-blocks.
    pub fn zone_map_report(&self, table_name: &str) -> Option<ZoneMapReport> {
        let entry = self.tables.get(table_name)?;
        let guard = entry.read();
        if guard.is_empty() {
            return None;
        }
        let mut total_blocks = 0u64;
        let mut evaluated = 0u64;
        let mut skipped = 0u64;
        for col in guard.values() {
            let non_empty = col.blocks.iter().filter(|b| !b.row_ids.is_empty()).count() as u64;
            total_blocks = total_blocks.max(non_empty);
            if let Some(st) = self.workload.get(&(table_name.to_string(), col.column_name.clone())) {
                evaluated = evaluated.saturating_add(st.blocks_evaluated.load(Ordering::Relaxed));
                skipped = skipped.saturating_add(st.blocks_skipped.load(Ordering::Relaxed));
            }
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

    /// Collect diagnostic snapshots across all tracked `(table, column)` pairs for `hdb_smfi_stats`.
    pub fn stats_snapshot(&self) -> Vec<SmfiColumnStatSnapshot> {
        let mut out = Vec::with_capacity(self.workload.len());
        for item in &self.workload {
            let (table_name, column_name) = item.key();
            let st = item.value();
            let (has_bloom, has_zone_map, has_point_index, has_dense_int, micro_blocks) = self
                .tables
                .get(table_name)
                .and_then(|t| {
                    let g = t.read();
                    g.get(column_name).map(|acc| {
                        let non_empty = acc.blocks.iter().filter(|b| !b.row_ids.is_empty()).count() as u64;
                        (
                            true,
                            non_empty > 0,
                            acc.point_index.is_some(),
                            acc.dense_int.is_some(),
                            non_empty,
                        )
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
