//! Storage-Level Predicate Pushdown
//!
//! This module integrates bloom filters, zone maps, and SIMD filtering to enable
//! efficient predicate evaluation at the storage layer, minimizing data transfer
//! and tuple materialization.
//!
//! Architecture:
//! 1. Zone Maps - Skip entire blocks that can't match range predicates
//! 2. Bloom Filters - Skip blocks that definitely don't contain equality matches
//! 3. SIMD Filtering - Vectorized predicate evaluation for remaining data
//!
//! The pushdown optimizer analyzes predicates and determines the most efficient
//! filtering strategy based on predicate types and available indexes.

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::sql::logical_plan::{BinaryOperator, LogicalExpr};
use crate::storage::bloom_filter::TableBloomFilters;
use crate::storage::simd_filter::{FilterOp, FilterPredicate, SimdPredicateFilteringEngine};
use crate::storage::zone_map::{RangeOp, TableZoneMap, ZoneMapStats};
use crate::{DataType, Schema, Tuple, Value};

/// Predicate pushdown capabilities
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PushdownCapabilities {
    /// Support equality pushdown via bloom filters
    pub bloom_filter: bool,
    /// Support range pushdown via zone maps
    pub zone_map: bool,
    /// Support SIMD-accelerated filtering
    pub simd_filter: bool,
    /// Support early termination with LIMIT
    pub early_termination: bool,
    /// Support projection pushdown (column pruning)
    pub projection_pushdown: bool,
}

impl Default for PushdownCapabilities {
    fn default() -> Self {
        Self {
            bloom_filter: true,
            zone_map: true,
            simd_filter: true,
            early_termination: true,
            projection_pushdown: true,
        }
    }
}

/// The comparison that says the same with its sides exchanged: `5 < k` is `k > 5`.
fn mirrored(op: &BinaryOperator) -> BinaryOperator {
    match op {
        BinaryOperator::Lt => BinaryOperator::Gt,
        BinaryOperator::LtEq => BinaryOperator::GtEq,
        BinaryOperator::Gt => BinaryOperator::Lt,
        BinaryOperator::GtEq => BinaryOperator::LtEq,
        same => same.clone(),
    }
}

/// Configuration for predicate pushdown
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushdownConfig {
    /// Enable/disable capabilities
    pub capabilities: PushdownCapabilities,
    /// Selectivity threshold for using bloom filters (0.0 - 1.0)
    /// Use bloom filter when estimated selectivity is below this threshold
    pub bloom_selectivity_threshold: f64,
    /// Minimum row count to use zone maps
    pub zone_map_min_rows: usize,
    /// Block size for zone maps
    pub zone_map_block_size: usize,
    /// Expected distinct values per column for bloom filters
    pub bloom_expected_distinct: usize,
    /// False positive rate for bloom filters
    pub bloom_fpr: f64,
}

impl Default for PushdownConfig {
    fn default() -> Self {
        Self {
            capabilities: PushdownCapabilities::default(),
            bloom_selectivity_threshold: 0.1, // Use bloom filter when < 10% selectivity expected
            zone_map_min_rows: 100,
            zone_map_block_size: 1000,
            bloom_expected_distinct: 1000,
            bloom_fpr: 0.01,
        }
    }
}

/// Statistics for pushdown operations
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PushdownStats {
    /// Total scans performed
    pub total_scans: u64,
    /// Scans that used pushdown
    pub pushdown_scans: u64,
    /// Rows skipped by bloom filters
    pub bloom_rows_skipped: u64,
    /// Blocks skipped by zone maps
    pub zone_blocks_skipped: u64,
    /// Rows filtered by SIMD engine
    pub simd_rows_filtered: u64,
    /// Total rows scanned without pushdown
    pub baseline_rows: u64,
    /// Rows returned after all filtering
    pub returned_rows: u64,
    /// Early terminations (LIMIT reached)
    pub early_terminations: u64,
    /// Time saved estimate (microseconds)
    pub time_saved_micros: u64,
}

impl PushdownStats {
    /// Calculate overall efficiency (rows skipped / total rows)
    pub fn efficiency(&self) -> f64 {
        if self.baseline_rows == 0 {
            0.0
        } else {
            let skipped = self.bloom_rows_skipped + (self.zone_blocks_skipped * 1000); // Estimate
            skipped as f64 / self.baseline_rows as f64
        }
    }

    /// Calculate pushdown usage rate
    pub fn pushdown_rate(&self) -> f64 {
        if self.total_scans == 0 {
            0.0
        } else {
            self.pushdown_scans as f64 / self.total_scans as f64
        }
    }
}

fn coerce_literal_for_column(value: Value, data_type: &DataType) -> Value {
    match (&value, data_type) {
        (Value::String(s), DataType::Uuid) => parse_uuid_literal(s).map(Value::Uuid).unwrap_or(value),
        // Quoted numeric literals (incl. NaN/±Infinity) coerce to Numeric so
        // pushdown compares Numeric-vs-Numeric consistently with the evaluator.
        (Value::String(s), DataType::Numeric) => {
            crate::sql::numeric_special::parse_numeric_text(s).map_or(value, Value::Numeric)
        }
        _ => value,
    }
}

fn parse_uuid_literal(value: &str) -> Option<uuid::Uuid> {
    uuid::Uuid::parse_str(value)
        .ok()
        .or_else(|| uuid::Uuid::parse_str(value.trim_matches('\'')).ok())
}

/// Analyzed predicate ready for pushdown
#[derive(Debug, Clone)]
pub struct AnalyzedPredicate {
    /// Column name
    pub column_name: String,
    /// Column index in schema
    pub column_index: usize,
    /// Operation type
    pub op: PredicateOp,
    /// Primary value
    pub value: Value,
    /// Secondary value (for BETWEEN)
    pub value2: Option<Value>,
    /// List of values (for IN)
    pub value_list: Vec<Value>,
    /// Estimated selectivity
    pub selectivity: f64,
    /// Can use bloom filter
    pub can_use_bloom: bool,
    /// Can use zone map
    pub can_use_zone_map: bool,
}

/// Predicate operation type
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredicateOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    IsNull,
    IsNotNull,
    Between,
    In,
    Like,
}

impl PredicateOp {
    /// Convert to zone map range operation
    pub fn to_range_op(self) -> Option<RangeOp> {
        match self {
            PredicateOp::Eq => Some(RangeOp::Eq),
            PredicateOp::NotEq => Some(RangeOp::NotEq),
            PredicateOp::Lt => Some(RangeOp::Lt),
            PredicateOp::LtEq => Some(RangeOp::LtEq),
            PredicateOp::Gt => Some(RangeOp::Gt),
            PredicateOp::GtEq => Some(RangeOp::GtEq),
            _ => None,
        }
    }

    /// Convert to SIMD filter operation
    pub fn to_filter_op(self) -> Option<FilterOp> {
        match self {
            PredicateOp::Eq => Some(FilterOp::Eq),
            PredicateOp::NotEq => Some(FilterOp::NotEq),
            PredicateOp::Lt => Some(FilterOp::Lt),
            PredicateOp::LtEq => Some(FilterOp::LtEq),
            PredicateOp::Gt => Some(FilterOp::Gt),
            PredicateOp::GtEq => Some(FilterOp::GtEq),
            PredicateOp::IsNull => Some(FilterOp::IsNull),
            PredicateOp::IsNotNull => Some(FilterOp::IsNotNull),
            PredicateOp::Between => Some(FilterOp::Between),
            PredicateOp::In => Some(FilterOp::In),
            PredicateOp::Like => Some(FilterOp::Like),
        }
    }
}

/// Storage-level predicate pushdown manager
pub struct PredicatePushdownManager {
    /// Configuration
    config: PushdownConfig,
    /// Per-table bloom filters
    bloom_filters: Arc<RwLock<HashMap<String, TableBloomFilters>>>,
    /// Per-table zone maps
    zone_maps: Arc<RwLock<HashMap<String, TableZoneMap>>>,
    /// Tables whose bloom/zone-map filters were invalidated by DML/bulk mutations
    /// and must not prune reads until rebuilt.
    dirty_tables: Arc<RwLock<HashSet<String>>>,
    /// Columns explicitly registered for bloom filter maintenance per table.
    registered_bloom_columns: Arc<RwLock<HashMap<String, Vec<String>>>>,
    /// Tables explicitly registered for zone-map maintenance.
    registered_zone_tables: Arc<RwLock<HashSet<String>>>,
    /// Block sizes configured per registered zone-map table.
    registered_zone_block_sizes: Arc<RwLock<HashMap<String, usize>>>,
    /// Lock-free mirror indicating whether any table has ever registered bloom/zone filters.
    has_any_registered: std::sync::atomic::AtomicBool,
    /// Shared SIMD predicate filtering engine (dispatches AVX2 for Int4 batches).
    simd_engine: SimdPredicateFilteringEngine,
    /// Statistics
    stats: Arc<RwLock<PushdownStats>>,
}

impl PredicatePushdownManager {
    /// Create a new pushdown manager
    pub fn new(config: PushdownConfig) -> Self {
        Self {
            config,
            bloom_filters: Arc::new(RwLock::new(HashMap::new())),
            zone_maps: Arc::new(RwLock::new(HashMap::new())),
            dirty_tables: Arc::new(RwLock::new(HashSet::new())),
            registered_bloom_columns: Arc::new(RwLock::new(HashMap::new())),
            registered_zone_tables: Arc::new(RwLock::new(HashSet::new())),
            registered_zone_block_sizes: Arc::new(RwLock::new(HashMap::new())),
            has_any_registered: std::sync::atomic::AtomicBool::new(false),
            simd_engine: SimdPredicateFilteringEngine::new(),
            stats: Arc::new(RwLock::new(PushdownStats::default())),
        }
    }

    /// Create with default configuration
    pub fn with_defaults() -> Self {
        Self::new(PushdownConfig::default())
    }

    /// Initialize indexes for a table
    pub fn initialize_table(&self, table_name: &str, columns: &[String], expected_rows: usize) {
        // Create bloom filters for columns
        let mut tbf = TableBloomFilters::new(table_name.to_string(), expected_rows);
        for col in columns {
            tbf.add_column(col.clone(), self.config.bloom_expected_distinct);
        }
        self.bloom_filters.write().insert(table_name.to_string(), tbf);
        self.registered_bloom_columns
            .write()
            .insert(table_name.to_string(), columns.to_vec());

        // Create zone map
        let tzm = TableZoneMap::new(table_name.to_string(), self.config.zone_map_block_size);
        self.zone_maps.write().insert(table_name.to_string(), tzm);
        self.registered_zone_tables.write().insert(table_name.to_string());
        self.registered_zone_block_sizes
            .write()
            .insert(table_name.to_string(), self.config.zone_map_block_size);
        self.has_any_registered
            .store(true, std::sync::atomic::Ordering::Release);
        self.dirty_tables.write().remove(table_name);
    }

    /// Index a row (call when inserting/updating)
    pub fn index_row(&self, table_name: &str, row_id: u64, values: &[(String, Value)]) {
        if self.dirty_tables.read().contains(table_name) {
            return;
        }
        // Update bloom filters
        if let Some(tbf) = self.bloom_filters.write().get_mut(table_name) {
            tbf.index_row(row_id, values);
        }

        // Update zone map
        if let Some(tzm) = self.zone_maps.write().get_mut(table_name) {
            tzm.add_row(row_id, values);
        }
    }

    /// Index a batch of committed rows (e.g. bulk COPY) when filters exist and are clean.
    pub fn index_rows_batch(&self, table_name: &str, rows: &[(u64, &Tuple)], schema: &Schema) {
        if rows.is_empty() || self.dirty_tables.read().contains(table_name) {
            return;
        }
        let has_bloom = self.bloom_filters.read().contains_key(table_name);
        let has_zone = self.zone_maps.read().contains_key(table_name);
        if !has_bloom && !has_zone {
            return;
        }
        let mut bloom_guard = if has_bloom {
            Some(self.bloom_filters.write())
        } else {
            None
        };
        let mut zone_guard = if has_zone { Some(self.zone_maps.write()) } else { None };
        let tbf = bloom_guard.as_mut().and_then(|g| g.get_mut(table_name));
        let tzm = zone_guard.as_mut().and_then(|g| g.get_mut(table_name));
        let mut values: Vec<(String, Value)> = Vec::with_capacity(schema.columns.len());
        match (tbf, tzm) {
            (Some(tbf), Some(tzm)) => {
                for &(row_id, tuple) in rows {
                    values.clear();
                    for (col, val) in schema.columns.iter().zip(tuple.values.iter()) {
                        values.push((col.name.clone(), val.clone()));
                    }
                    tbf.index_row(row_id, &values);
                    tzm.add_row(row_id, &values);
                }
            }
            (Some(tbf), None) => {
                for &(row_id, tuple) in rows {
                    values.clear();
                    for (col, val) in schema.columns.iter().zip(tuple.values.iter()) {
                        values.push((col.name.clone(), val.clone()));
                    }
                    tbf.index_row(row_id, &values);
                }
            }
            (None, Some(tzm)) => {
                for &(row_id, tuple) in rows {
                    values.clear();
                    for (col, val) in schema.columns.iter().zip(tuple.values.iter()) {
                        values.push((col.name.clone(), val.clone()));
                    }
                    tzm.add_row(row_id, &values);
                }
            }
            (None, None) => {}
        }
    }

    /// Resolve a predicate operand to a concrete bound value for pushdown
    /// analysis. Mirrors `scan.rs::lookup_bound_value`: a `Literal` is itself,
    /// a `Parameter { index }` binds from `parameters`, and a `Cast` unwraps to
    /// its inner value (column-type coercion happens in
    /// `coerce_literal_for_column` at the call site). Without this, a cached
    /// parameterized plan (from the A2 literal normalizer) carries `Parameter`
    /// nodes, extraction returns nothing, and the whole bloom/zone-map storage
    /// pushdown silently disables — permanently, since the plan is cached. That
    /// regressed IN-list / range point reads once those shapes were normalized.
    fn resolve_pushdown_value(expr: &LogicalExpr, parameters: &[Value]) -> Option<Value> {
        match expr {
            LogicalExpr::Literal(value) => Some(value.clone()),
            LogicalExpr::Parameter { index } if *index > 0 => parameters.get(index - 1).cloned(),
            LogicalExpr::Cast { expr, .. } => Self::resolve_pushdown_value(expr, parameters),
            _ => None,
        }
    }

    /// Analyze a logical expression to extract pushable predicates. `parameters`
    /// binds `$n` placeholders in a cached parameterized plan (empty slice for
    /// literal-only plans).
    pub fn analyze_predicate(
        &self,
        expr: &LogicalExpr,
        schema: &Schema,
        parameters: &[Value],
    ) -> Vec<AnalyzedPredicate> {
        let mut predicates = Vec::new();
        self.extract_predicates(expr, schema, parameters, &mut predicates);
        predicates
    }

    fn extract_predicates(
        &self,
        expr: &LogicalExpr,
        schema: &Schema,
        parameters: &[Value],
        predicates: &mut Vec<AnalyzedPredicate>,
    ) {
        match expr {
            LogicalExpr::BinaryExpr { left, op, right } => {
                match op {
                    BinaryOperator::And => {
                        // Recurse into AND branches
                        self.extract_predicates(left, schema, parameters, predicates);
                        self.extract_predicates(right, schema, parameters, predicates);
                    }
                    BinaryOperator::Or => {
                        // OR predicates are harder to push down
                        // For now, we don't extract them
                    }
                    BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq => {
                        // Try to extract column = value predicates
                        if let Some(pred) = self.extract_comparison(left, right, op, schema, parameters) {
                            predicates.push(pred);
                        } else if let Some(pred) =
                            self.extract_comparison(right, left, &mirrored(op), schema, parameters)
                        {
                            predicates.push(pred);
                        }
                    }
                    BinaryOperator::Like => {
                        if let Some(pred) = self.extract_like(left, right, schema) {
                            predicates.push(pred);
                        }
                    }
                    _ => {}
                }
            }
            LogicalExpr::IsNull { expr, is_null } => {
                if let LogicalExpr::Column { name, .. } = expr.as_ref() {
                    if let Some(col_idx) = schema.get_column_index(name) {
                        predicates.push(AnalyzedPredicate {
                            column_name: name.clone(),
                            column_index: col_idx,
                            op: if *is_null {
                                PredicateOp::IsNull
                            } else {
                                PredicateOp::IsNotNull
                            },
                            value: Value::Null,
                            value2: None,
                            value_list: Vec::new(),
                            selectivity: 0.1, // Estimate
                            can_use_bloom: false,
                            can_use_zone_map: true,
                        });
                    }
                }
            }
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                if !*negated {
                    if let LogicalExpr::Column { name, .. } = expr.as_ref() {
                        if let (Some(low_val), Some(high_val)) = (
                            Self::resolve_pushdown_value(low, parameters),
                            Self::resolve_pushdown_value(high, parameters),
                        ) {
                            if let Some(col_idx) = schema.get_column_index(name) {
                                let Some(column) = schema.columns.get(col_idx) else {
                                    return;
                                };
                                let low_value = coerce_literal_for_column(low_val, &column.data_type);
                                let high_value = coerce_literal_for_column(high_val, &column.data_type);
                                predicates.push(AnalyzedPredicate {
                                    column_name: name.clone(),
                                    column_index: col_idx,
                                    op: PredicateOp::Between,
                                    value: low_value,
                                    value2: Some(high_value),
                                    value_list: Vec::new(),
                                    selectivity: 0.2, // Estimate
                                    can_use_bloom: false,
                                    can_use_zone_map: true,
                                });
                            }
                        }
                    }
                }
            }
            LogicalExpr::InList { expr, list, negated } => {
                if let LogicalExpr::Column { name, .. } = expr.as_ref() {
                    if let Some(col_idx) = schema.get_column_index(name) {
                        let Some(column) = schema.columns.get(col_idx) else {
                            return;
                        };
                        // Every element must resolve to a bound value, else the
                        // pushed value_list would be incomplete and prune rows
                        // that actually match. A mixed list (column members,
                        // NULL) yields None and skips pushdown for this InList.
                        let mut values: Vec<Value> = Vec::with_capacity(list.len());
                        let mut all_resolved = true;
                        for e in list {
                            match Self::resolve_pushdown_value(e, parameters) {
                                Some(v) => values.push(coerce_literal_for_column(v, &column.data_type)),
                                None => {
                                    all_resolved = false;
                                    break;
                                }
                            }
                        }
                        if !all_resolved {
                            return;
                        }

                        if !values.is_empty() {
                            predicates.push(AnalyzedPredicate {
                                column_name: name.clone(),
                                column_index: col_idx,
                                op: if *negated { PredicateOp::NotEq } else { PredicateOp::In },
                                value: values.first().cloned().unwrap_or(Value::Null),
                                value2: None,
                                value_list: values,
                                selectivity: 0.1, // Estimate
                                can_use_bloom: !*negated,
                                can_use_zone_map: false,
                            });
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn extract_comparison(
        &self,
        left: &LogicalExpr,
        right: &LogicalExpr,
        op: &BinaryOperator,
        schema: &Schema,
        parameters: &[Value],
    ) -> Option<AnalyzedPredicate> {
        let (column_name, column_index, column_type) = match left {
            LogicalExpr::Column { name, .. } => {
                let idx = schema.get_column_index(name)?;
                let data_type = schema.columns.get(idx)?.data_type.clone();
                (name.clone(), idx, data_type)
            }
            _ => return None,
        };

        let value = match Self::resolve_pushdown_value(right, parameters) {
            Some(v) => coerce_literal_for_column(v, &column_type),
            None => return None,
        };

        let pred_op = match op {
            BinaryOperator::Eq => PredicateOp::Eq,
            BinaryOperator::NotEq => PredicateOp::NotEq,
            BinaryOperator::Lt => PredicateOp::Lt,
            BinaryOperator::LtEq => PredicateOp::LtEq,
            BinaryOperator::Gt => PredicateOp::Gt,
            BinaryOperator::GtEq => PredicateOp::GtEq,
            _ => return None,
        };

        Some(AnalyzedPredicate {
            column_name,
            column_index,
            op: pred_op,
            value,
            value2: None,
            value_list: Vec::new(),
            selectivity: match pred_op {
                PredicateOp::Eq => 0.01, // Very selective
                PredicateOp::NotEq => 0.99,
                _ => 0.33, // Range predicates
            },
            can_use_bloom: pred_op == PredicateOp::Eq,
            can_use_zone_map: matches!(
                pred_op,
                PredicateOp::Eq | PredicateOp::Lt | PredicateOp::LtEq | PredicateOp::Gt | PredicateOp::GtEq
            ),
        })
    }

    fn extract_like(&self, left: &LogicalExpr, right: &LogicalExpr, schema: &Schema) -> Option<AnalyzedPredicate> {
        let (column_name, column_index) = match left {
            LogicalExpr::Column { name, .. } => {
                let idx = schema.get_column_index(name)?;
                (name.clone(), idx)
            }
            _ => return None,
        };

        let pattern = match right {
            LogicalExpr::Literal(Value::String(s)) => s.clone(),
            _ => return None,
        };

        Some(AnalyzedPredicate {
            column_name,
            column_index,
            op: PredicateOp::Like,
            value: Value::String(pattern),
            value2: None,
            value_list: Vec::new(),
            selectivity: 0.1, // Estimate
            can_use_bloom: false,
            can_use_zone_map: false,
        })
    }

    /// Compile analyzed predicates into per-row `FilterPredicate`s for streaming evaluation.
    pub fn compile_filter_predicates(predicates: &[AnalyzedPredicate]) -> Vec<FilterPredicate> {
        predicates
            .iter()
            .filter_map(|p| {
                let filter_op = p.op.to_filter_op()?;
                Some(FilterPredicate {
                    column_index: p.column_index,
                    column_name: p.column_name.clone(),
                    op: filter_op,
                    value: p.value.clone(),
                    value2: p.value2.clone(),
                    value_list: p.value_list.clone(),
                    pattern: match &p.value {
                        Value::String(s) if p.op == PredicateOp::Like => Some(s.clone()),
                        _ => None,
                    },
                })
            })
            .collect()
    }

    /// Execute a filtered scan with pushdown
    pub fn scan_with_pushdown(
        &self,
        table_name: &str,
        tuples: Vec<Tuple>,
        predicates: &[AnalyzedPredicate],
        schema: &Schema,
        limit: Option<usize>,
    ) -> Vec<Tuple> {
        self.scan_with_pushdown_inner(table_name, tuples, predicates, schema, limit, true)
    }

    /// sprinter 6bc4a4040eb7 (phase B2): [`Self::scan_with_pushdown`] WITHOUT
    /// the bloom-filter and zone-map pruning — the predicates are evaluated on
    /// every tuple. For tuples that are not main's scan: a branch's view. The
    /// bloom filters and zone maps summarise MAIN's rows (and zone-map blocks
    /// are positions in main's scan order), so pruning a branch's rows with
    /// them dropped every row holding a value only the branch has.
    pub fn filter_without_pruning(
        &self,
        table_name: &str,
        tuples: Vec<Tuple>,
        predicates: &[AnalyzedPredicate],
        schema: &Schema,
        limit: Option<usize>,
    ) -> Vec<Tuple> {
        self.scan_with_pushdown_inner(table_name, tuples, predicates, schema, limit, false)
    }

    fn scan_with_pushdown_inner(
        &self,
        table_name: &str,
        tuples: Vec<Tuple>,
        predicates: &[AnalyzedPredicate],
        schema: &Schema,
        limit: Option<usize>,
        prune: bool,
    ) -> Vec<Tuple> {
        let mut stats = self.stats.write();
        stats.total_scans += 1;
        stats.baseline_rows += tuples.len() as u64;

        if predicates.is_empty() || !self.config.capabilities.simd_filter {
            // No pushdown - return all tuples (or apply limit)
            return match limit {
                Some(l) => tuples.into_iter().take(l).collect(),
                None => tuples,
            };
        }

        stats.pushdown_scans += 1;

        // Phase 1: Bloom filter pre-filtering (for equality predicates)
        let table_dirty = self.dirty_tables.read().contains(table_name);
        let mut candidate_indices: Vec<usize> = (0..tuples.len()).collect();

        if prune && !table_dirty && self.config.capabilities.bloom_filter {
            if let Some(tbf) = self.bloom_filters.write().get_mut(table_name) {
                for pred in predicates.iter().filter(|p| p.can_use_bloom) {
                    if pred.op == PredicateOp::Eq {
                        // Check bloom filter - if definitely not present, skip
                        if !tbf.might_contain_value(&pred.column_name, &pred.value) {
                            stats.bloom_rows_skipped += tuples.len() as u64;
                            stats.returned_rows += 0;
                            return Vec::new();
                        }
                    } else if pred.op == PredicateOp::In {
                        // Check if any value in the IN list might exist
                        let might_exist = pred
                            .value_list
                            .iter()
                            .any(|v| tbf.might_contain_value(&pred.column_name, v));
                        if !might_exist {
                            stats.bloom_rows_skipped += tuples.len() as u64;
                            stats.returned_rows += 0;
                            return Vec::new();
                        }
                    }
                }
            }
        }

        // Phase 2: Zone map block skipping (for range predicates)
        // Always derive `block_id` from `tuple.row_id` (matching `TableZoneMap::add_row`),
        // never from RocksDB lexicographic scan position `idx`. If a tuple lacks
        // `row_id`, retain it conservatively so no row is ever falsely pruned.
        if prune && !table_dirty && self.config.capabilities.zone_map && tuples.len() >= self.config.zone_map_min_rows {
            if let Some(tzm) = self.zone_maps.write().get_mut(table_name) {
                let block_size = tzm.block_size().max(1);
                for pred in predicates.iter().filter(|p| p.can_use_zone_map) {
                    if let Some(range_op) = pred.op.to_range_op() {
                        let matching_blocks = if pred.op == PredicateOp::Between {
                            if let Some(high) = &pred.value2 {
                                tzm.get_matching_blocks_between(&pred.column_name, &pred.value, high)
                            } else {
                                continue;
                            }
                        } else {
                            tzm.get_matching_blocks_range(&pred.column_name, range_op, &pred.value)
                        };

                        let matching_set: std::collections::HashSet<u64> = matching_blocks.into_iter().collect();

                        let before_count = candidate_indices.len();
                        candidate_indices.retain(|&idx| {
                            match tuples.get(idx).and_then(|t| t.row_id) {
                                Some(row_id) => {
                                    let block_id = row_id / (block_size as u64);
                                    matching_set.contains(&block_id)
                                }
                                None => true,
                            }
                        });
                        let skipped = before_count - candidate_indices.len();
                        stats.zone_blocks_skipped += (skipped / block_size) as u64;
                    }
                }
            }
        }

        // Phase 3: SIMD predicate filtering
        let filter_predicates: Vec<FilterPredicate> = predicates
            .iter()
            .filter_map(|p| {
                let filter_op = p.op.to_filter_op()?;
                Some(FilterPredicate {
                    column_index: p.column_index,
                    column_name: p.column_name.clone(),
                    op: filter_op,
                    value: p.value.clone(),
                    value2: p.value2.clone(),
                    value_list: p.value_list.clone(),
                    pattern: match &p.value {
                        Value::String(s) if p.op == PredicateOp::Like => Some(s.clone()),
                        _ => None,
                    },
                })
            })
            .collect();

        let total_count = candidate_indices.len();
        let all_rows_are_candidates = candidate_indices.len() == tuples.len();

        // Fast AVX2/SIMD path for Int4 scalar comparison predicates over batches.
        if limit.is_none() && all_rows_are_candidates && tuples.len() >= 16 {
            if let Some((simd_pos, col_idx, op, cmp_val)) = filter_predicates.iter().enumerate().find_map(|(pos, fp)| {
                if matches!(
                    fp.op,
                    FilterOp::Eq | FilterOp::NotEq | FilterOp::Lt | FilterOp::LtEq | FilterOp::Gt | FilterOp::GtEq
                ) && schema
                    .columns
                    .get(fp.column_index)
                    .is_some_and(|c| c.data_type == DataType::Int4)
                {
                    if let Value::Int4(v) = fp.value {
                        return Some((pos, fp.column_index, fp.op, v));
                    }
                }
                None
            }) {
                let matched_idx = self.simd_engine.filter_tuples_int32_simd_indices(&tuples, col_idx, op, cmp_val);
                let mut matching_tuples = Vec::with_capacity(matched_idx.len());
                for idx in matched_idx {
                    if let Some(tuple) = tuples.get(idx) {
                        let rest_ok = filter_predicates
                            .iter()
                            .enumerate()
                            .all(|(pos, fp)| {
                                pos == simd_pos
                                    || tuple
                                        .values
                                        .get(fp.column_index)
                                        .is_some_and(|value| fp.evaluate(value))
                            });
                        if rest_ok {
                            matching_tuples.push(tuple.clone());
                        }
                    }
                }
                stats.simd_rows_filtered += total_count.saturating_sub(matching_tuples.len()) as u64;
                stats.returned_rows += matching_tuples.len() as u64;
                return matching_tuples;
            }
        }

        let candidate_set = if all_rows_are_candidates {
            None
        } else {
            Some(candidate_indices.into_iter().collect::<std::collections::HashSet<_>>())
        };
        let mut matching_tuples = Vec::with_capacity(limit.map_or(total_count, |lim| lim.min(total_count)));

        for (tuple_idx, tuple) in tuples.into_iter().enumerate() {
            if candidate_set
                .as_ref()
                .is_some_and(|candidates| !candidates.contains(&tuple_idx))
            {
                continue;
            }

            if !tuple_matches_filter_predicates(&tuple, &filter_predicates) {
                continue;
            }

            matching_tuples.push(tuple);
            if limit.is_some_and(|lim| matching_tuples.len() >= lim) {
                break;
            }
        }

        stats.simd_rows_filtered += total_count.saturating_sub(matching_tuples.len()) as u64;

        if matching_tuples.len() < total_count && limit.is_some() {
            stats.early_terminations += 1;
        }

        stats.returned_rows += matching_tuples.len() as u64;
        matching_tuples
    }

    /// Get pushdown statistics
    pub fn get_stats(&self) -> PushdownStats {
        self.stats.read().clone()
    }

    /// Reset statistics
    pub fn reset_stats(&self) {
        *self.stats.write() = PushdownStats::default();
    }

    /// Get configuration
    pub fn config(&self) -> &PushdownConfig {
        &self.config
    }

    /// Update configuration
    pub fn set_config(&mut self, config: PushdownConfig) {
        self.config = config;
    }

    /// Get zone map statistics for a table
    pub fn get_zone_map_stats(&self, table_name: &str) -> Option<ZoneMapStats> {
        self.zone_maps.read().get(table_name).map(|zm| zm.stats().clone())
    }

    /// Get bloom filter memory usage
    pub fn bloom_filter_memory_usage(&self) -> usize {
        self.bloom_filters.read().values().map(|bf| bf.memory_usage()).sum()
    }

    /// Get zone map memory usage
    pub fn zone_map_memory_usage(&self) -> usize {
        self.zone_maps.read().values().map(|zm| zm.memory_usage()).sum()
    }

    /// Total memory usage
    pub fn total_memory_usage(&self) -> usize {
        self.bloom_filter_memory_usage() + self.zone_map_memory_usage()
    }

    /// Register bloom filters for a table
    pub fn register_bloom_filters(&self, table_name: String, filters: TableBloomFilters) {
        let cols: Vec<String> = filters
            .column_filters
            .iter()
            .map(|c| c.column_name.clone())
            .collect();
        self.registered_bloom_columns
            .write()
            .insert(table_name.clone(), cols);
        self.dirty_tables.write().remove(&table_name);
        self.bloom_filters.write().insert(table_name, filters);
        self.has_any_registered
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Register zone maps for a table
    pub fn register_zone_maps(&self, table_name: String, zone_map: TableZoneMap) {
        self.registered_zone_tables.write().insert(table_name.clone());
        self.registered_zone_block_sizes
            .write()
            .insert(table_name.clone(), zone_map.block_size());
        self.dirty_tables.write().remove(&table_name);
        self.zone_maps.write().insert(table_name, zone_map);
        self.has_any_registered
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Mark a table's bloom/zone-map filters dirty after DML/bulk mutation and drop
    /// stale structures so queries never suffer false-negative pruning until refreshed.
    pub fn invalidate_or_mark_dirty(&self, table_name: &str) {
        if !self.has_any_registered.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let has_any = self.bloom_filters.read().contains_key(table_name)
            || self.zone_maps.read().contains_key(table_name)
            || self.registered_bloom_columns.read().contains_key(table_name)
            || self.registered_zone_tables.read().contains(table_name);
        if !has_any {
            return;
        }
        self.dirty_tables.write().insert(table_name.to_string());
        self.bloom_filters.write().remove(table_name);
        self.zone_maps.write().remove(table_name);
    }

    /// Whether `table_name` has pending filter invalidation awaiting rebuild.
    pub fn is_dirty(&self, table_name: &str) -> bool {
        if !self.has_any_registered.load(std::sync::atomic::Ordering::Acquire) {
            return false;
        }
        self.dirty_tables.read().contains(table_name)
    }

    /// Clear pending dirty flag for `table_name` after filters have been rebuilt.
    pub fn clear_table_dirty(&self, table_name: &str) {
        self.dirty_tables.write().remove(table_name);
    }

    /// Snapshot all table names currently awaiting pushdown filter refresh.
    pub fn dirty_tables_snapshot(&self) -> Vec<String> {
        self.dirty_tables.read().iter().cloned().collect()
    }

    /// Columns registered for bloom filter maintenance on `table_name`.
    pub fn registered_bloom_columns(&self, table_name: &str) -> Option<Vec<String>> {
        if !self.has_any_registered.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        self.registered_bloom_columns.read().get(table_name).cloned()
    }

    /// Whether zone maps have been registered/built for `table_name`.
    pub fn has_registered_zone_map(&self, table_name: &str) -> bool {
        if !self.has_any_registered.load(std::sync::atomic::Ordering::Acquire) {
            return false;
        }
        self.registered_zone_tables.read().contains(table_name)
    }

    /// Alias for `has_registered_zone_map`.
    pub fn has_zone_map(&self, table_name: &str) -> bool {
        self.has_registered_zone_map(table_name)
    }

    /// Configured zone-map block size for `table_name`, if known.
    pub fn zone_map_block_size(&self, table_name: &str) -> Option<usize> {
        self.zone_maps
            .read()
            .get(table_name)
            .map(TableZoneMap::block_size)
            .or_else(|| self.registered_zone_block_sizes.read().get(table_name).copied())
    }

    /// All table names that currently have registered bloom or zone-map maintenance.
    pub fn registered_tables(&self) -> Vec<String> {
        let mut tables: HashSet<String> = self.registered_bloom_columns.read().keys().cloned().collect();
        tables.extend(self.registered_zone_tables.read().iter().cloned());
        tables.into_iter().collect()
    }

    /// Shared bloom filter map handle (allows `FilterConsolidationWorker` to update live filters).
    pub fn bloom_filters_arc(&self) -> Arc<RwLock<HashMap<String, TableBloomFilters>>> {
        Arc::clone(&self.bloom_filters)
    }

    /// Shared zone map handle (allows `FilterConsolidationWorker` to update live zone maps).
    pub fn zone_maps_arc(&self) -> Arc<RwLock<HashMap<String, TableZoneMap>>> {
        Arc::clone(&self.zone_maps)
    }

    /// Remove bloom filters and zone maps for a dropped table.
    ///
    /// sprinter 29ecb34e3245: this had NO callers, so a `DROP TABLE` left both
    /// structures behind. That is a leak, and — because a bloom filter answers
    /// "this table has no row with that value" — a WRONG-ANSWER hazard the
    /// moment the name is reused by a `CREATE TABLE` with different data: the
    /// stale filter would prune rows the new table really does contain. Called
    /// from `sql::executor::ddl::drop_table_and_partition_children` (for the
    /// target table AND every cascaded partition child) and from
    /// `handle_truncate`, which deletes every row these structures summarise.
    pub fn remove_table(&self, table_name: &str) {
        self.bloom_filters.write().remove(table_name);
        self.zone_maps.write().remove(table_name);
        self.dirty_tables.write().remove(table_name);
        self.registered_bloom_columns.write().remove(table_name);
        self.registered_zone_tables.write().remove(table_name);
        self.registered_zone_block_sizes.write().remove(table_name);
    }

    /// Does this manager still hold a bloom filter or a zone map for
    /// `table_name`? Observability for the `DROP TABLE` purge above — nothing
    /// in the engine gates on it.
    pub fn has_structures_for_table(&self, table_name: &str) -> bool {
        self.bloom_filters.read().contains_key(table_name) || self.zone_maps.read().contains_key(table_name)
    }
}

fn tuple_matches_filter_predicates(tuple: &Tuple, predicates: &[FilterPredicate]) -> bool {
    predicates.iter().all(|pred| {
        tuple
            .values
            .get(pred.column_index)
            .is_some_and(|value| pred.evaluate(value))
    })
}

impl Default for PredicatePushdownManager {
    fn default() -> Self {
        Self::with_defaults()
    }
}

/// Result of pushdown analysis
#[derive(Debug, Clone)]
pub struct PushdownAnalysis {
    /// Predicates that can be pushed down
    pub pushable_predicates: Vec<AnalyzedPredicate>,
    /// Predicates that must remain at executor level
    pub remaining_predicates: Vec<LogicalExpr>,
    /// Estimated selectivity after pushdown
    pub estimated_selectivity: f64,
    /// Recommended limit pushdown
    pub limit_pushdown: Option<usize>,
}

/// Analyze a filter expression for pushdown opportunities
pub fn analyze_for_pushdown(expr: &LogicalExpr, schema: &Schema) -> PushdownAnalysis {
    let manager = PredicatePushdownManager::with_defaults();
    let predicates = manager.analyze_predicate(expr, schema, &[]);

    let estimated_selectivity = predicates.iter().map(|p| p.selectivity).product::<f64>().max(0.001); // Minimum selectivity

    PushdownAnalysis {
        pushable_predicates: predicates,
        remaining_predicates: Vec::new(), // For complex expressions not yet supported
        estimated_selectivity,
        limit_pushdown: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Column, DataType};

    fn create_test_schema() -> Schema {
        Schema::new(vec![
            Column::new("id", DataType::Int8),
            Column::new("name", DataType::Text),
            Column::new("age", DataType::Int4),
            Column::new("status", DataType::Text),
        ])
    }

    #[test]
    fn test_predicate_analysis() {
        let schema = create_test_schema();
        let manager = PredicatePushdownManager::with_defaults();

        // Test simple equality
        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }),
            op: BinaryOperator::Eq,
            right: Box::new(LogicalExpr::Literal(Value::Int8(42))),
        };

        let predicates = manager.analyze_predicate(&expr, &schema, &[]);
        assert_eq!(predicates.len(), 1);
        assert_eq!(predicates[0].column_name, "id");
        assert_eq!(predicates[0].op, PredicateOp::Eq);
        assert!(predicates[0].can_use_bloom);
    }

    fn col(name: &str) -> LogicalExpr {
        LogicalExpr::Column {
            table: None,
            name: name.to_string(),
        }
    }

    /// The bound-value resolver must extract from `$n` parameters and casts, not
    /// just literals — else a cached parameterized plan (A2 normalizer output)
    /// silently loses all storage pushdown. This locks in the regression fix.
    #[test]
    fn parameterized_predicates_extract_via_bound_values() {
        let schema = create_test_schema();
        let m = PredicatePushdownManager::with_defaults();
        let params = vec![Value::Int8(42), Value::Int4(10), Value::Int4(20)];

        // `id = $1`
        let eq = LogicalExpr::BinaryExpr {
            left: Box::new(col("id")),
            op: BinaryOperator::Eq,
            right: Box::new(LogicalExpr::Parameter { index: 1 }),
        };
        let p = m.analyze_predicate(&eq, &schema, &params);
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].op, PredicateOp::Eq);
        assert_eq!(p[0].value, Value::Int8(42));

        // `age BETWEEN $2 AND $3`
        let between = LogicalExpr::Between {
            expr: Box::new(col("age")),
            low: Box::new(LogicalExpr::Parameter { index: 2 }),
            high: Box::new(LogicalExpr::Parameter { index: 3 }),
            negated: false,
        };
        let p = m.analyze_predicate(&between, &schema, &params);
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].op, PredicateOp::Between);
        assert_eq!(p[0].value, Value::Int4(10));
        assert_eq!(p[0].value2, Some(Value::Int4(20)));

        // `age IN ($2, $3, $3)` — padded shape; full value list resolves.
        let in_list = LogicalExpr::InList {
            expr: Box::new(col("age")),
            list: vec![
                LogicalExpr::Parameter { index: 2 },
                LogicalExpr::Parameter { index: 3 },
                LogicalExpr::Parameter { index: 3 },
            ],
            negated: false,
        };
        let p = m.analyze_predicate(&in_list, &schema, &params);
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].op, PredicateOp::In);
        assert_eq!(p[0].value_list, vec![Value::Int4(10), Value::Int4(20), Value::Int4(20)]);

        // Empty params → no resolution → no pushdown (safe, not a panic).
        assert!(m.analyze_predicate(&eq, &schema, &[]).is_empty());

        // Mixed list (a column member) → skip pushdown entirely (correctness).
        let mixed = LogicalExpr::InList {
            expr: Box::new(col("age")),
            list: vec![LogicalExpr::Parameter { index: 2 }, col("id")],
            negated: false,
        };
        assert!(m.analyze_predicate(&mixed, &schema, &params).is_empty());
    }

    /// `5 < age` is `age > 5`: with the constant first, the predicate handed to
    /// the scan has the mirrored operator.
    #[test]
    fn a_constant_on_the_left_mirrors_the_operator() {
        let schema = create_test_schema();
        let m = PredicatePushdownManager::with_defaults();
        let params = vec![Value::Int4(20)];
        for (written, pushed) in [
            (BinaryOperator::Lt, PredicateOp::Gt),
            (BinaryOperator::LtEq, PredicateOp::GtEq),
            (BinaryOperator::Gt, PredicateOp::Lt),
            (BinaryOperator::GtEq, PredicateOp::LtEq),
            (BinaryOperator::Eq, PredicateOp::Eq),
            (BinaryOperator::NotEq, PredicateOp::NotEq),
        ] {
            for constant in [
                LogicalExpr::Literal(Value::Int4(20)),
                LogicalExpr::Parameter { index: 1 },
            ] {
                let expr = LogicalExpr::BinaryExpr {
                    left: Box::new(constant),
                    op: written,
                    right: Box::new(col("age")),
                };
                let p = m.analyze_predicate(&expr, &schema, &params);
                assert_eq!(p.len(), 1);
                assert_eq!(
                    p.first().map(|first| (first.op.clone(), first.value.clone())),
                    Some((pushed, Value::Int4(20))),
                    "20 {written:?} age"
                );
            }
        }
    }

    #[test]
    fn test_and_predicates() {
        let schema = create_test_schema();
        let manager = PredicatePushdownManager::with_defaults();

        let expr = LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::Column {
                    table: None,
                    name: "age".to_string(),
                }),
                op: BinaryOperator::GtEq,
                right: Box::new(LogicalExpr::Literal(Value::Int4(18))),
            }),
            op: BinaryOperator::And,
            right: Box::new(LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::Column {
                    table: None,
                    name: "status".to_string(),
                }),
                op: BinaryOperator::Eq,
                right: Box::new(LogicalExpr::Literal(Value::String("active".to_string()))),
            }),
        };

        let predicates = manager.analyze_predicate(&expr, &schema, &[]);
        assert_eq!(predicates.len(), 2);
    }

    #[test]
    fn test_pushdown_manager_initialization() {
        let manager = PredicatePushdownManager::with_defaults();
        manager.initialize_table("users", &["id".to_string(), "name".to_string()], 1000);

        // Index some rows
        manager.index_row(
            "users",
            1,
            &[
                ("id".to_string(), Value::Int8(1)),
                ("name".to_string(), Value::String("Alice".to_string())),
            ],
        );
        manager.index_row(
            "users",
            2,
            &[
                ("id".to_string(), Value::Int8(2)),
                ("name".to_string(), Value::String("Bob".to_string())),
            ],
        );

        assert!(manager.bloom_filter_memory_usage() > 0);
    }

    #[test]
    fn test_scan_with_pushdown() {
        let schema = Arc::new(create_test_schema());
        let manager = PredicatePushdownManager::with_defaults();
        manager.initialize_table("test", &["id".to_string(), "status".to_string()], 100);

        // Create test tuples
        let tuples: Vec<Tuple> = (0..10)
            .map(|i| {
                Tuple::new(vec![
                    Value::Int8(i),
                    Value::String(format!("name_{}", i)),
                    Value::Int4((i * 5 + 20) as i32),
                    Value::String(if i % 2 == 0 { "active" } else { "inactive" }.to_string()),
                ])
            })
            .collect();

        // Index tuples
        for (idx, t) in tuples.iter().enumerate() {
            manager.index_row(
                "test",
                idx as u64,
                &[
                    ("id".to_string(), t.values[0].clone()),
                    ("status".to_string(), t.values[3].clone()),
                ],
            );
        }

        // Create filter predicate
        let pred = AnalyzedPredicate {
            column_name: "status".to_string(),
            column_index: 3,
            op: PredicateOp::Eq,
            value: Value::String("active".to_string()),
            value2: None,
            value_list: Vec::new(),
            selectivity: 0.5,
            can_use_bloom: true,
            can_use_zone_map: true,
        };

        let result = manager.scan_with_pushdown("test", tuples, &[pred], &schema, None);
        assert_eq!(result.len(), 5); // 0, 2, 4, 6, 8 are active
    }
}
