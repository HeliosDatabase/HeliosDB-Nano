//! Automatic Index Recommendation System (`N-L03`)
//!
//! Analyzes SQL query plans and sampled workload shapes to recommend indexes
//! that improve query performance, filtering out existing indexes and primary
//! keys and calibrating selectivity/scan-savings against `TableStatistics`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::privileges::gate::{relation_exists, Gate, RequiredColumns};
use crate::privileges::views;
use crate::storage::StorageEngine;
use crate::{Column, DataType, Error, Result, Schema, Tuple, Value};

use super::logical_plan::{AlterColumnAction, BinaryOperator, LogicalExpr, LogicalPlan, OnConflictAction, ReturningItem};
use super::{Parser, Planner};

pub const RECOMMEND_INDEXES_FN: &str = "heliosdb_recommend_indexes";
pub const RECOMMEND_INDEXES_ALIAS_FN: &str = "recommend_indexes";

/// Index recommendation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexRecommendation {
    /// Table name
    pub table_name: String,

    /// Recommended index columns
    pub columns: Vec<String>,

    /// Index type (`BTree`, `Hash`, `GIN`)
    pub index_type: IndexType,

    /// Estimated selectivity (`0.0..=1.0`)
    #[serde(default = "default_selectivity")]
    pub estimated_selectivity: f64,

    /// Estimated rows saved per scan
    #[serde(default)]
    pub estimated_scan_savings: f64,

    /// Estimated benefit
    pub benefit: IndexBenefit,

    /// Estimated cost
    pub cost: IndexCost,

    /// Return on investment score (0-100)
    pub roi_score: f64,

    /// Generated CREATE INDEX statement
    pub create_statement: String,

    /// Reason for recommendation
    pub reason: String,

    /// Query patterns that would benefit
    pub query_patterns: Vec<String>,
}

fn default_selectivity() -> f64 {
    0.1
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IndexType {
    BTree,
    Hash,
    GIN,  // Generalized Inverted Index (for JSONB / FTS)
    BRIN, // Compatibility variant; Nano DDL maps to BTree
}

impl IndexType {
    pub fn as_str(&self) -> &'static str {
        match self {
            IndexType::BTree | IndexType::BRIN => "btree",
            IndexType::Hash => "hash",
            IndexType::GIN => "gin",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexBenefit {
    /// Estimated speedup multiplier (e.g., 5.0 = 5x faster)
    pub speedup_multiplier: f64,

    /// Estimated time savings in milliseconds
    pub time_savings_ms: f64,

    /// Number of queries that would benefit
    pub affected_queries: usize,

    /// Percentage improvement
    pub improvement_percent: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexCost {
    /// Estimated storage size in bytes
    pub storage_bytes: usize,

    /// Creation time in milliseconds
    pub creation_time_ms: f64,

    /// Maintenance overhead percentage
    pub maintenance_overhead_percent: f64,

    /// Write penalty (slower INSERT/UPDATE)
    pub write_penalty_percent: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AccessOperation {
    Equality, // WHERE col = value
    Range,    // WHERE col > value / BETWEEN
    In,       // WHERE col IN (...)
    Like,     // WHERE col LIKE 'pattern%'
    Gin,      // WHERE col @> ... / col @@ ...
    Join,     // JOIN ON col
    OrderBy,  // ORDER BY col
    GroupBy,  // GROUP BY col
}

/// Compact, plan-free summary of one access shape observed in the workload.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WorkloadShape {
    pub table_name: String,
    pub columns: Vec<String>,
    pub operation: AccessOperation,
}

const DEFAULT_COLLECTOR_CAPACITY: usize = 1024;
const DEFAULT_SAMPLE_EVERY: u64 = 8;

/// Low-overhead bounded workload collector attached to `StorageEngine`.
///
/// When `enabled == false` (or skipped by atomic sampling), `maybe_record_plan`
/// returns after a relaxed atomic load without allocating or taking any lock.
pub struct IndexWorkloadCollector {
    enabled: AtomicBool,
    sample_every: AtomicU64,
    counter: AtomicU64,
    capacity: usize,
    ring: Mutex<VecDeque<(WorkloadShape, u64)>>,
}

impl IndexWorkloadCollector {
    pub fn new() -> Self {
        Self {
            enabled: AtomicBool::new(true),
            sample_every: AtomicU64::new(DEFAULT_SAMPLE_EVERY),
            counter: AtomicU64::new(0),
            capacity: DEFAULT_COLLECTOR_CAPACITY,
            ring: Mutex::new(VecDeque::with_capacity(128)),
        }
    }

    pub fn disabled() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            sample_every: AtomicU64::new(DEFAULT_SAMPLE_EVERY),
            counter: AtomicU64::new(0),
            capacity: DEFAULT_COLLECTOR_CAPACITY,
            ring: Mutex::new(VecDeque::new()),
        }
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Relaxed);
    }

    pub fn set_sample_every(&self, sample_every: u64) {
        self.sample_every.store(sample_every.max(1), Ordering::Relaxed);
    }

    pub fn sample_every(&self) -> u64 {
        self.sample_every.load(Ordering::Relaxed)
    }

    pub fn clear(&self) {
        self.ring.lock().clear();
    }

    /// Record a query plan subject to `enabled` and atomic sampling (`sample_every`).
    #[inline]
    pub fn maybe_record_plan(&self, plan: &LogicalPlan) {
        if !self.enabled.load(Ordering::Relaxed) {
            return;
        }
        if !plan_has_index_candidate(plan) {
            return;
        }
        let sample_every = self.sample_every.load(Ordering::Relaxed).max(1);
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        if sample_every > 1 && n % sample_every != 0 {
            return;
        }
        self.record_plan_internal(plan, sample_every);
    }

    /// Unconditionally record a query plan (weight = 1), bypassing sampling.
    pub fn record_plan_always(&self, plan: &LogicalPlan) {
        if !plan_has_index_candidate(plan) {
            return;
        }
        self.record_plan_internal(plan, 1);
    }

    fn record_plan_internal(&self, plan: &LogicalPlan, weight: u64) {
        let mut recommender = IndexRecommender::new();
        recommender.analyze_plan(plan);
        let mut extracted: Vec<WorkloadShape> = Vec::new();
        for (table_name, stats) in recommender.table_stats {
            for pat in stats.access_patterns {
                if pat.columns.is_empty() || is_internal_table(&table_name) {
                    continue;
                }
                extracted.push(WorkloadShape {
                    table_name: table_name.clone(),
                    columns: pat.columns,
                    operation: pat.operation,
                });
            }
        }
        if extracted.is_empty() {
            return;
        }
        // Non-blocking try_lock keeps hot OLTP paths contention-free.
        let Some(mut ring) = self.ring.try_lock() else {
            return;
        };
        for shape in extracted {
            if let Some((_, count)) = ring.iter_mut().find(|(s, _)| *s == shape) {
                *count = count.saturating_add(weight);
            } else {
                if ring.len() >= self.capacity {
                    ring.pop_front();
                }
                ring.push_back((shape, weight));
            }
        }
    }

    pub fn snapshot(&self) -> Vec<(WorkloadShape, u64)> {
        self.ring.lock().iter().cloned().collect()
    }
}

impl Default for IndexWorkloadCollector {
    fn default() -> Self {
        Self::new()
    }
}

fn is_internal_table(table_name: &str) -> bool {
    table_name.starts_with("pg_")
        || table_name.starts_with("information_schema.")
        || table_name.starts_with("hdb_")
        || table_name.starts_with("__")
        || table_name.starts_with("_hdb_")
}

#[inline]
fn plan_has_index_candidate(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::FilteredScan { predicate, .. } => predicate.is_some(),
        LogicalPlan::Filter { .. }
        | LogicalPlan::Join { .. }
        | LogicalPlan::Sort { .. }
        | LogicalPlan::Aggregate { .. } => true,
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::LockRows { input, .. }
        | LogicalPlan::ViewAsOwner { input, .. }
        | LogicalPlan::Explain { input, .. }
        | LogicalPlan::CreateTableAs { query: input, .. }
        | LogicalPlan::CreateMaterializedView { query: input, .. }
        | LogicalPlan::Prepare { statement: input, .. }
        | LogicalPlan::InsertSelect { source: input, .. } => plan_has_index_candidate(input),
        LogicalPlan::Union { left, right, .. }
        | LogicalPlan::Intersect { left, right, .. }
        | LogicalPlan::Except { left, right, .. } => {
            plan_has_index_candidate(left) || plan_has_index_candidate(right)
        }
        LogicalPlan::With { ctes, query, .. } => {
            plan_has_index_candidate(query) || ctes.iter().any(|(_, cte, _)| plan_has_index_candidate(cte))
        }
        LogicalPlan::Update { selection, .. } | LogicalPlan::Delete { selection, .. } => selection.is_some(),
        _ => false,
    }
}

/// Index recommender analyzes query workload
pub struct IndexRecommender {
    workload: Vec<LogicalPlan>,
    table_stats: HashMap<String, TableStats>,
    existing_indexes: HashMap<String, HashSet<Vec<String>>>,
}

#[derive(Debug, Clone)]
struct TableStats {
    row_count: usize,
    column_cardinality: HashMap<String, usize>,
    access_patterns: Vec<AccessPattern>,
}

#[derive(Debug, Clone)]
struct AccessPattern {
    columns: Vec<String>,
    operation: AccessOperation,
    frequency: usize,
    selectivity: f64,
}

impl IndexRecommender {
    pub fn new() -> Self {
        Self {
            workload: Vec::new(),
            table_stats: HashMap::new(),
            existing_indexes: HashMap::new(),
        }
    }

    /// Add a query to the workload
    pub fn add_query(&mut self, plan: LogicalPlan) {
        self.analyze_plan(&plan);
        self.workload.push(plan);
    }

    /// Add a pre-extracted workload shape with occurrence count.
    pub fn add_workload_shape(&mut self, shape: &WorkloadShape, count: usize) {
        let sel = self.estimate_selectivity(&shape.table_name, &shape.columns, shape.operation);
        self.record_access_weighted(&shape.table_name, shape.columns.clone(), shape.operation, sel, count);
    }

    /// Register an existing index (or primary key) so it is never re-recommended.
    pub fn add_existing_index(&mut self, table: &str, columns: Vec<String>) {
        if columns.is_empty() {
            return;
        }
        let norm: Vec<String> = columns.into_iter().map(|c| c.to_ascii_lowercase()).collect();
        self.existing_indexes
            .entry(table.to_ascii_lowercase())
            .or_default()
            .insert(norm);
    }

    /// Populate existing indexes, PKs, row counts, and column cardinalities from `StorageEngine`.
    pub fn populate_from_engine(&mut self, storage: &StorageEngine) {
        for (_name, table, _idx_type, cols) in storage.art_indexes().list_indexes() {
            self.add_existing_index(&table, cols);
        }
        if let Ok(defs) = storage.catalog().list_index_definitions() {
            for (_name, def) in defs {
                let mut cols = vec![def.column_name.clone()];
                for opt in &def.options {
                    match opt {
                        super::logical_plan::IndexOption::UniqueColumns(c) => {
                            cols = c.clone();
                        }
                        super::logical_plan::IndexOption::Expression { columns, .. } if !columns.is_empty() => {
                            cols = columns.clone();
                        }
                        _ => {}
                    }
                }
                self.add_existing_index(&def.table_name, cols);
            }
        }

        let candidate_tables: Vec<String> = self.table_stats.keys().cloned().collect();
        for table in candidate_tables {
            if let Ok(schema) = storage.catalog().get_table_schema(&table) {
                let pk_cols: Vec<String> = schema
                    .columns
                    .iter()
                    .filter(|c| c.primary_key)
                    .map(|c| c.name.clone())
                    .collect();
                if !pk_cols.is_empty() {
                    self.add_existing_index(&table, pk_cols);
                }
            }
            let row_count = storage.agg_row_count_hint(&table);
            let stats_opt = storage.get_table_statistics(&table).ok().flatten();
            let mut card_map = HashMap::new();
            let resolved_rows = if let Some(ref ts) = stats_opt {
                for (col_name, col_stats) in &ts.columns {
                    if col_stats.n_distinct > 0 {
                        card_map.insert(col_name.to_ascii_lowercase(), col_stats.n_distinct as usize);
                    }
                }
                row_count.unwrap_or(ts.row_count as usize)
            } else {
                row_count.unwrap_or(1000)
            };
            if let Some(entry) = self.table_stats.get_mut(&table) {
                entry.row_count = resolved_rows.max(1);
                entry.column_cardinality.extend(card_map);
                // Refresh selectivity using discovered column cardinality.
                let cardinalities = entry.column_cardinality.clone();
                let rc = entry.row_count;
                for pat in &mut entry.access_patterns {
                    pat.selectivity = Self::selectivity_for(&cardinalities, rc, &pat.columns, pat.operation);
                }
            }
        }
    }

    /// Add table statistics
    pub fn add_table_stats(&mut self, table: String, row_count: usize, column_cardinality: HashMap<String, usize>) {
        let norm_card: HashMap<String, usize> = column_cardinality
            .into_iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v))
            .collect();
        let entry = self.table_stats.entry(table).or_insert_with(|| TableStats {
            row_count: row_count.max(1),
            column_cardinality: HashMap::new(),
            access_patterns: Vec::new(),
        });
        entry.row_count = row_count.max(1);
        entry.column_cardinality.extend(norm_card);
    }

    fn base_table_name(plan: &LogicalPlan) -> Option<&str> {
        match plan {
            LogicalPlan::Scan { table_name, .. } | LogicalPlan::FilteredScan { table_name, .. } => {
                Some(table_name.as_str())
            }
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::LockRows { input, .. }
            | LogicalPlan::ViewAsOwner { input, .. } => Self::base_table_name(input),
            _ => None,
        }
    }

    fn collect_table_aliases(plan: &LogicalPlan, out: &mut HashMap<String, String>) {
        match plan {
            LogicalPlan::Scan { table_name, alias, .. } | LogicalPlan::FilteredScan { table_name, alias, .. } => {
                out.insert(table_name.to_ascii_lowercase(), table_name.clone());
                if let Some((_, bare)) = table_name.rsplit_once('.') {
                    out.insert(bare.to_ascii_lowercase(), table_name.clone());
                }
                if let Some(a) = alias {
                    out.insert(a.to_ascii_lowercase(), table_name.clone());
                }
            }
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::LockRows { input, .. }
            | LogicalPlan::ViewAsOwner { input, .. } => Self::collect_table_aliases(input, out),
            LogicalPlan::Join { left, right, .. } => {
                Self::collect_table_aliases(left, out);
                Self::collect_table_aliases(right, out);
            }
            _ => {}
        }
    }

    /// Analyze a query plan for access patterns
    fn analyze_plan(&mut self, plan: &LogicalPlan) {
        self.analyze_plan_with_ctes(plan, &mut Vec::new());
    }

    fn analyze_plan_with_ctes(&mut self, plan: &LogicalPlan, active_ctes: &mut Vec<String>) {
        let is_active_cte = |ctes: &[String], name: &str| ctes.iter().any(|c| c.eq_ignore_ascii_case(name));
        match plan {
            LogicalPlan::Scan { .. } => {}

            LogicalPlan::FilteredScan {
                table_name,
                predicate: Some(predicate),
                ..
            } => {
                if !is_active_cte(active_ctes, table_name) {
                    self.analyze_predicate(table_name, predicate);
                }
            }
            LogicalPlan::FilteredScan { predicate: None, .. } => {}

            LogicalPlan::Filter { input, predicate } => {
                if let Some(table_name) = Self::base_table_name(input)
                    .filter(|t| !is_active_cte(active_ctes, t))
                    .map(str::to_string)
                {
                    self.analyze_predicate(&table_name, predicate);
                }
                self.analyze_plan_with_ctes(input, active_ctes);
            }

            LogicalPlan::Join { left, right, on, .. } => {
                if let Some(join_cond) = on {
                    self.analyze_join_condition(left, right, join_cond);
                }
                self.analyze_plan_with_ctes(left, active_ctes);
                self.analyze_plan_with_ctes(right, active_ctes);
            }

            LogicalPlan::Sort { input, exprs, .. } => {
                if let Some(table_name) = Self::base_table_name(input)
                    .filter(|t| !is_active_cte(active_ctes, t))
                    .map(str::to_string)
                {
                    let columns = self.extract_columns(exprs);
                    if !columns.is_empty() {
                        self.record_access(&table_name, columns, AccessOperation::OrderBy, 1.0);
                    }
                }
                self.analyze_plan_with_ctes(input, active_ctes);
            }

            LogicalPlan::Aggregate { input, group_by, .. } => {
                if let Some(table_name) = Self::base_table_name(input)
                    .filter(|t| !is_active_cte(active_ctes, t))
                    .map(str::to_string)
                {
                    let columns = self.extract_columns(group_by);
                    if !columns.is_empty() {
                        self.record_access(&table_name, columns, AccessOperation::GroupBy, 0.5);
                    }
                }
                self.analyze_plan_with_ctes(input, active_ctes);
            }

            LogicalPlan::Project { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::LockRows { input, .. }
            | LogicalPlan::ViewAsOwner { input, .. }
            | LogicalPlan::Explain { input, .. }
            | LogicalPlan::CreateTableAs { query: input, .. }
            | LogicalPlan::CreateMaterializedView { query: input, .. }
            | LogicalPlan::Prepare { statement: input, .. }
            | LogicalPlan::InsertSelect { source: input, .. } => {
                self.analyze_plan_with_ctes(input, active_ctes);
            }

            LogicalPlan::Union { left, right, .. }
            | LogicalPlan::Intersect { left, right, .. }
            | LogicalPlan::Except { left, right, .. } => {
                self.analyze_plan_with_ctes(left, active_ctes);
                self.analyze_plan_with_ctes(right, active_ctes);
            }

            LogicalPlan::With { ctes, query, recursive } => {
                let before = active_ctes.len();
                for (name, cte, _) in ctes {
                    if *recursive {
                        active_ctes.push(name.clone());
                        self.analyze_plan_with_ctes(cte, active_ctes);
                    } else {
                        self.analyze_plan_with_ctes(cte, active_ctes);
                        active_ctes.push(name.clone());
                    }
                }
                self.analyze_plan_with_ctes(query, active_ctes);
                active_ctes.truncate(before);
            }

            LogicalPlan::Update {
                table_name,
                selection: Some(predicate),
                ..
            }
            | LogicalPlan::Delete {
                table_name,
                selection: Some(predicate),
                ..
            } => {
                self.analyze_predicate(table_name, predicate);
            }

            _ => {}
        }
    }

    fn extract_column_from_expr(expr: &LogicalExpr) -> Option<String> {
        match expr {
            LogicalExpr::Column { name, .. } => Some(name.clone()),
            LogicalExpr::Cast { expr, .. } => Self::extract_column_from_expr(expr),
            LogicalExpr::ScalarFunction { fun, args } => {
                let short = fun.rsplit('.').next().unwrap_or(fun.as_str()).to_ascii_lowercase();
                if short == "to_tsvector" {
                    args.last().and_then(|a| Self::extract_column_from_expr(a))
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    fn analyze_predicate(&mut self, table: &str, predicate: &LogicalExpr) {
        match predicate {
            LogicalExpr::Column { name, .. } => {
                let sel = self.estimate_selectivity(table, std::slice::from_ref(name), AccessOperation::Equality);
                self.record_access(table, vec![name.clone()], AccessOperation::Equality, sel);
            }
            LogicalExpr::BinaryExpr { left, op, right } => match op {
                BinaryOperator::And | BinaryOperator::Or => {
                    self.analyze_predicate(table, left);
                    self.analyze_predicate(table, right);
                }
                BinaryOperator::Eq => {
                    if let Some(col) = Self::extract_column_from_expr(left)
                        .or_else(|| Self::extract_column_from_expr(right))
                    {
                        let sel = self.estimate_selectivity(table, std::slice::from_ref(&col), AccessOperation::Equality);
                        self.record_access(table, vec![col], AccessOperation::Equality, sel);
                    }
                }
                BinaryOperator::Lt | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq => {
                    if let Some(col) = Self::extract_column_from_expr(left)
                        .or_else(|| Self::extract_column_from_expr(right))
                    {
                        let sel = self.estimate_selectivity(table, std::slice::from_ref(&col), AccessOperation::Range);
                        self.record_access(table, vec![col], AccessOperation::Range, sel);
                    }
                }
                BinaryOperator::Like | BinaryOperator::ILike => {
                    if let Some(col) = Self::extract_column_from_expr(left) {
                        let sel = self.estimate_selectivity(table, std::slice::from_ref(&col), AccessOperation::Like);
                        self.record_access(table, vec![col], AccessOperation::Like, sel);
                    }
                }
                BinaryOperator::JsonContains
                | BinaryOperator::JsonExists
                | BinaryOperator::JsonExistsAny
                | BinaryOperator::JsonExistsAll
                | BinaryOperator::TsMatch => {
                    if let Some(col) = Self::extract_column_from_expr(left)
                        .or_else(|| Self::extract_column_from_expr(right))
                    {
                        let sel = self.estimate_selectivity(table, std::slice::from_ref(&col), AccessOperation::Gin);
                        self.record_access(table, vec![col], AccessOperation::Gin, sel);
                    }
                }
                _ => {
                    self.analyze_predicate(table, left);
                    self.analyze_predicate(table, right);
                }
            },
            LogicalExpr::Between {
                expr,
                negated: false,
                ..
            } => {
                if let Some(col) = Self::extract_column_from_expr(expr) {
                    let sel = self.estimate_selectivity(table, std::slice::from_ref(&col), AccessOperation::Range);
                    self.record_access(table, vec![col], AccessOperation::Range, sel);
                }
            }
            LogicalExpr::InList {
                expr,
                negated: false,
                ..
            }
            | LogicalExpr::InSet {
                expr,
                negated: false,
                ..
            } => {
                if let Some(col) = Self::extract_column_from_expr(expr) {
                    let sel = self.estimate_selectivity(table, std::slice::from_ref(&col), AccessOperation::In);
                    self.record_access(table, vec![col], AccessOperation::In, sel);
                }
            }
            LogicalExpr::UnaryExpr { expr, .. } | LogicalExpr::Cast { expr, .. } => {
                self.analyze_predicate(table, expr);
            }
            _ => {}
        }
    }

    fn analyze_join_condition(&mut self, left: &LogicalPlan, right: &LogicalPlan, condition: &LogicalExpr) {
        let mut aliases = HashMap::new();
        Self::collect_table_aliases(left, &mut aliases);
        Self::collect_table_aliases(right, &mut aliases);

        let left_schema = left.schema();
        let right_schema = right.schema();
        let left_base = Self::base_table_name(left).map(str::to_string);
        let right_base = Self::base_table_name(right).map(str::to_string);

        self.walk_join_expr(
            condition,
            &aliases,
            &left_schema,
            &right_schema,
            left_base.as_deref(),
            right_base.as_deref(),
        );
    }

    fn walk_join_expr(
        &mut self,
        expr: &LogicalExpr,
        aliases: &HashMap<String, String>,
        left_schema: &Schema,
        right_schema: &Schema,
        left_base: Option<&str>,
        right_base: Option<&str>,
    ) {
        match expr {
            LogicalExpr::BinaryExpr {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                self.walk_join_expr(left, aliases, left_schema, right_schema, left_base, right_base);
                self.walk_join_expr(right, aliases, left_schema, right_schema, left_base, right_base);
            }
            LogicalExpr::BinaryExpr {
                left,
                op: BinaryOperator::Eq,
                right,
            } => {
                for side in [left.as_ref(), right.as_ref()] {
                    if let LogicalExpr::Column { table, name } = side {
                        let resolved = table
                            .as_ref()
                            .and_then(|q| aliases.get(&q.to_ascii_lowercase()).cloned())
                            .or_else(|| {
                                if left_schema.get_column(name).is_some() {
                                    left_base.map(str::to_string)
                                } else if right_schema.get_column(name).is_some() {
                                    right_base.map(str::to_string)
                                } else {
                                    None
                                }
                            });
                        if let Some(tbl) = resolved {
                            let sel = self.estimate_selectivity(
                                &tbl,
                                std::slice::from_ref(name),
                                AccessOperation::Join,
                            );
                            self.record_access(&tbl, vec![name.clone()], AccessOperation::Join, sel);
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn extract_columns(&self, exprs: &[LogicalExpr]) -> Vec<String> {
        exprs
            .iter()
            .filter_map(|expr| match expr {
                LogicalExpr::Column { name, .. } => Some(name.clone()),
                _ => None,
            })
            .collect()
    }

    fn selectivity_for(
        cardinalities: &HashMap<String, usize>,
        _row_count: usize,
        columns: &[String],
        operation: AccessOperation,
    ) -> f64 {
        let base = match operation {
            AccessOperation::Equality | AccessOperation::Join => {
                if let Some(col) = columns.first() {
                    if let Some(&nd) = cardinalities.get(&col.to_ascii_lowercase()) {
                        if nd > 0 {
                            return (1.0 / nd as f64).clamp(0.001, 0.5);
                        }
                    }
                }
                0.05
            }
            AccessOperation::In | AccessOperation::Gin => 0.1,
            AccessOperation::Like => 0.15,
            AccessOperation::Range => 0.2,
            AccessOperation::GroupBy => 0.5,
            AccessOperation::OrderBy => 1.0,
        };
        base
    }

    fn estimate_selectivity(&self, table: &str, columns: &[String], operation: AccessOperation) -> f64 {
        if let Some(ts) = self.table_stats.get(table) {
            Self::selectivity_for(&ts.column_cardinality, ts.row_count, columns, operation)
        } else {
            Self::selectivity_for(&HashMap::new(), 1000, columns, operation)
        }
    }

    fn record_access(&mut self, table: &str, columns: Vec<String>, operation: AccessOperation, selectivity: f64) {
        self.record_access_weighted(table, columns, operation, selectivity, 1);
    }

    fn record_access_weighted(
        &mut self,
        table: &str,
        columns: Vec<String>,
        operation: AccessOperation,
        selectivity: f64,
        weight: usize,
    ) {
        let stats = self.table_stats.entry(table.to_string()).or_insert_with(|| TableStats {
            row_count: 1000,
            column_cardinality: HashMap::new(),
            access_patterns: Vec::new(),
        });

        if let Some(pattern) = stats
            .access_patterns
            .iter_mut()
            .find(|p| p.columns == columns && p.operation == operation)
        {
            pattern.frequency = pattern.frequency.saturating_add(weight.max(1));
        } else {
            stats.access_patterns.push(AccessPattern {
                columns,
                operation,
                frequency: weight.max(1),
                selectivity,
            });
        }
    }

    fn is_covered_by_existing(&self, table_name: &str, columns: &[String]) -> bool {
        let Some(existing) = self.existing_indexes.get(&table_name.to_ascii_lowercase()) else {
            return false;
        };
        let norm: Vec<String> = columns.iter().map(|c| c.to_ascii_lowercase()).collect();
        existing
            .iter()
            .any(|idx_cols| idx_cols.get(..norm.len()) == Some(norm.as_slice()))
    }

    /// Generate index recommendations (skipping existing indexes & PKs).
    pub fn recommend_indexes(&self) -> Vec<IndexRecommendation> {
        let mut recommendations = Vec::new();
        let mut seen_candidates: HashSet<(String, Vec<String>, IndexType)> = HashSet::new();

        for (table_name, stats) in &self.table_stats {
            if is_internal_table(table_name) {
                continue;
            }
            for pattern in &stats.access_patterns {
                if pattern.columns.is_empty() {
                    continue;
                }
                if self.is_covered_by_existing(table_name, &pattern.columns) {
                    continue;
                }

                let index_type = self.recommend_index_type(&pattern.operation);
                let dedup_key = (
                    table_name.to_ascii_lowercase(),
                    pattern.columns.iter().map(|c| c.to_ascii_lowercase()).collect(),
                    index_type,
                );
                if !seen_candidates.insert(dedup_key) {
                    continue;
                }

                let benefit = self.calculate_benefit(stats, pattern);
                let cost = self.calculate_cost(stats, pattern);
                let roi_score = self.calculate_roi(&benefit, &cost);
                let scan_savings = (stats.row_count as f64) * (1.0 - pattern.selectivity).max(0.0);

                if roi_score > 15.0 {
                    recommendations.push(IndexRecommendation {
                        table_name: table_name.clone(),
                        columns: pattern.columns.clone(),
                        index_type,
                        estimated_selectivity: pattern.selectivity,
                        estimated_scan_savings: scan_savings,
                        benefit,
                        cost,
                        roi_score,
                        create_statement: self.generate_create_index(table_name, &pattern.columns, index_type),
                        reason: self.explain_recommendation(pattern),
                        query_patterns: vec![format!("{:?} on {}", pattern.operation, pattern.columns.join(", "))],
                    });
                }
            }
        }

        // Sort by ROI score (best first), handling NaN values safely
        recommendations.sort_by(|a, b| {
            b.roi_score
                .partial_cmp(&a.roi_score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });

        recommendations
    }

    fn recommend_index_type(&self, operation: &AccessOperation) -> IndexType {
        match operation {
            AccessOperation::Equality | AccessOperation::Join => IndexType::Hash,
            AccessOperation::Gin => IndexType::GIN,
            AccessOperation::Range
            | AccessOperation::OrderBy
            | AccessOperation::GroupBy
            | AccessOperation::In
            | AccessOperation::Like => IndexType::BTree,
        }
    }

    fn calculate_benefit(&self, stats: &TableStats, pattern: &AccessPattern) -> IndexBenefit {
        let scan_cost = stats.row_count.max(1) as f64;
        let index_cost = (scan_cost * pattern.selectivity).max(1.0).log2().max(1.0) * 2.5;

        let speedup_multiplier = (scan_cost / index_cost).max(1.0);
        let time_savings_ms = (scan_cost - index_cost).max(0.0);

        IndexBenefit {
            speedup_multiplier,
            time_savings_ms,
            affected_queries: pattern.frequency,
            improvement_percent: ((speedup_multiplier - 1.0) / speedup_multiplier * 100.0).clamp(0.0, 99.0),
        }
    }

    fn calculate_cost(&self, stats: &TableStats, pattern: &AccessPattern) -> IndexCost {
        let column_count = pattern.columns.len();
        let row_count = stats.row_count;

        let storage_bytes = row_count * column_count * 32;
        let creation_time_ms = (row_count.max(1) as f64).log10() * 100.0;
        let maintenance_overhead_percent = 5.0 + (column_count as f64 * 2.0);
        let write_penalty_percent = 3.0 + (column_count as f64 * 1.5);

        IndexCost {
            storage_bytes,
            creation_time_ms,
            maintenance_overhead_percent,
            write_penalty_percent,
        }
    }

    fn calculate_roi(&self, benefit: &IndexBenefit, cost: &IndexCost) -> f64 {
        let benefit_score = benefit.speedup_multiplier * benefit.affected_queries as f64;
        let cost_score = cost.storage_bytes as f64 / 1_000_000.0 + cost.maintenance_overhead_percent;

        if cost_score == 0.0 {
            return 100.0;
        }

        ((benefit_score - cost_score) / cost_score * 100.0).clamp(0.0, 100.0)
    }

    /// Generate valid HeliosDB-Nano `CREATE INDEX` DDL (never emits unsupported `USING BRIN`).
    pub fn generate_create_index(&self, table: &str, columns: &[String], index_type: IndexType) -> String {
        let safe_table = table.replace('.', "_");
        let index_name = format!("idx_{}_{}", safe_table, columns.join("_"));
        let column_list = columns.join(", ");

        match index_type {
            IndexType::BTree | IndexType::BRIN => {
                format!("CREATE INDEX {} ON {} ({});", index_name, table, column_list)
            }
            IndexType::Hash => {
                format!("CREATE INDEX {} ON {} USING HASH ({});", index_name, table, column_list)
            }
            IndexType::GIN => {
                format!("CREATE INDEX {} ON {} USING GIN ({});", index_name, table, column_list)
            }
        }
    }

    fn explain_recommendation(&self, pattern: &AccessPattern) -> String {
        match pattern.operation {
            AccessOperation::Equality => {
                format!(
                    "Frequent equality lookups on {}. ART index eliminates sequential scan.",
                    pattern.columns.join(", ")
                )
            }
            AccessOperation::Range => {
                format!(
                    "Range queries on {}. Ordered ART index enables bounded range scans.",
                    pattern.columns.join(", ")
                )
            }
            AccessOperation::Join => {
                format!(
                    "Join operations on {}. Index enables fast index nested-loop lookups.",
                    pattern.columns.join(", ")
                )
            }
            AccessOperation::OrderBy => {
                format!(
                    "Frequent ORDER BY on {}. Index avoids full-table sort.",
                    pattern.columns.join(", ")
                )
            }
            AccessOperation::GroupBy => {
                format!(
                    "GROUP BY operations on {}. Index accelerates grouped aggregation.",
                    pattern.columns.join(", ")
                )
            }
            AccessOperation::In => {
                format!(
                    "IN clause queries on {}. Index reduces sequential scans.",
                    pattern.columns.join(", ")
                )
            }
            AccessOperation::Like => {
                format!(
                    "LIKE pattern matching on {}. Index helps with prefix matches.",
                    pattern.columns.join(", ")
                )
            }
            AccessOperation::Gin => {
                format!(
                    "JSONB/FTS predicate on {}. GIN inverted index accelerates containment/match queries.",
                    pattern.columns.join(", ")
                )
            }
        }
    }

    /// Format recommendations as a report
    pub fn format_report(&self, recommendations: &[IndexRecommendation]) -> String {
        let mut report = String::new();
        report.push_str("═══════════════════════════════════════════════════════════════\n");
        report.push_str("              INDEX RECOMMENDATION REPORT                      \n");
        report.push_str("═══════════════════════════════════════════════════════════════\n\n");
        report.push_str(&format!("Total Recommendations: {}\n", recommendations.len()));
        report.push_str(&format!("Workload Queries Analyzed: {}\n\n", self.workload.len()));

        for (i, rec) in recommendations.iter().enumerate() {
            report.push_str("───────────────────────────────────────────────────────────────\n");
            report.push_str(&format!("  RECOMMENDATION #{} (ROI Score: {:.1}/100)\n", i + 1, rec.roi_score));
            report.push_str("───────────────────────────────────────────────────────────────\n\n");
            report.push_str(&format!("Table: {}\n", rec.table_name));
            report.push_str(&format!("Columns: {}\n", rec.columns.join(", ")));
            report.push_str(&format!("Index Type: {:?}\n\n", rec.index_type));
            report.push_str("BENEFIT:\n");
            report.push_str(&format!("  • Speedup: {:.2}x faster\n", rec.benefit.speedup_multiplier));
            report.push_str(&format!("  • Time Savings: {:.2}ms per query\n", rec.benefit.time_savings_ms));
            report.push_str(&format!("  • Affected Queries: {}\n", rec.benefit.affected_queries));
            report.push_str(&format!("  • Improvement: {:.1}%\n\n", rec.benefit.improvement_percent));
            report.push_str("COST:\n");
            report.push_str(&format!("  • Storage: {} bytes\n", rec.cost.storage_bytes));
            report.push_str(&format!("  • Creation Time: {:.2}ms\n", rec.cost.creation_time_ms));
            report.push_str(&format!(
                "  • Maintenance Overhead: {:.1}%\n",
                rec.cost.maintenance_overhead_percent
            ));
            report.push_str(&format!("  • Write Penalty: {:.1}%\n\n", rec.cost.write_penalty_percent));
            report.push_str("REASON:\n");
            report.push_str(&format!("  {}\n\n", rec.reason));
            report.push_str("CREATE INDEX STATEMENT:\n");
            report.push_str(&format!("  {}\n\n", rec.create_statement));
        }

        report.push_str("═══════════════════════════════════════════════════════════════\n");
        report
    }
}

impl Default for IndexRecommender {
    fn default() -> Self {
        Self::new()
    }
}

// -----------------------------------------------------------------------------
// Engine + SQL SRF & Scalar Compatibility Entrypoints
// -----------------------------------------------------------------------------

pub fn is_recommender_table_function(name: &str) -> bool {
    matches!(name, RECOMMEND_INDEXES_FN | RECOMMEND_INDEXES_ALIAS_FN)
}

pub fn srf_schema(name: &str, alias: Option<&str>) -> Option<Schema> {
    if !is_recommender_table_function(name) {
        return None;
    }
    let cols = [
        ("table_name", DataType::Text),
        ("columns", DataType::Text),
        ("index_type", DataType::Text),
        ("estimated_selectivity", DataType::Float8),
        ("estimated_scan_savings", DataType::Float8),
        ("roi_score", DataType::Float8),
        ("create_statement", DataType::Text),
        ("reason", DataType::Text),
    ];
    Some(Schema::new(
        cols.into_iter()
            .map(|(n, dt)| {
                let c = Column::new(n, dt);
                match alias {
                    Some(a) => c.with_source_table(a),
                    None => c,
                }
            })
            .collect(),
    ))
}

fn collect_expr_tables_with_ctes(expr: &LogicalExpr, active_ctes: &mut Vec<String>, out: &mut HashSet<String>) {
    match expr {
        LogicalExpr::Column { .. }
        | LogicalExpr::Literal(_)
        | LogicalExpr::DefaultValue
        | LogicalExpr::Wildcard
        | LogicalExpr::Parameter { .. }
        | LogicalExpr::NewRow { .. }
        | LogicalExpr::OldRow { .. }
        | LogicalExpr::BoundColumn { .. } => {}
        LogicalExpr::ScalarSubquery { subquery } => collect_plan_tables_with_ctes(subquery, active_ctes, out),
        LogicalExpr::InSubquery { expr, subquery, .. } => {
            collect_expr_tables_with_ctes(expr, active_ctes, out);
            collect_plan_tables_with_ctes(subquery, active_ctes, out);
        }
        LogicalExpr::Exists { subquery, .. } => collect_plan_tables_with_ctes(subquery, active_ctes, out),
        LogicalExpr::BinaryExpr { left, right, .. } => {
            collect_expr_tables_with_ctes(left, active_ctes, out);
            collect_expr_tables_with_ctes(right, active_ctes, out);
        }
        LogicalExpr::UnaryExpr { expr, .. }
        | LogicalExpr::Cast { expr, .. }
        | LogicalExpr::IsNull { expr, .. }
        | LogicalExpr::InSet { expr, .. } => {
            collect_expr_tables_with_ctes(expr, active_ctes, out);
        }
        LogicalExpr::Between { expr, low, high, .. } => {
            collect_expr_tables_with_ctes(expr, active_ctes, out);
            collect_expr_tables_with_ctes(low, active_ctes, out);
            collect_expr_tables_with_ctes(high, active_ctes, out);
        }
        LogicalExpr::InList { expr, list, .. } => {
            collect_expr_tables_with_ctes(expr, active_ctes, out);
            for item in list {
                collect_expr_tables_with_ctes(item, active_ctes, out);
            }
        }
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => {
            if let Some(op) = expr {
                collect_expr_tables_with_ctes(op, active_ctes, out);
            }
            for (w, t) in when_then {
                collect_expr_tables_with_ctes(w, active_ctes, out);
                collect_expr_tables_with_ctes(t, active_ctes, out);
            }
            if let Some(e) = else_result {
                collect_expr_tables_with_ctes(e, active_ctes, out);
            }
        }
        LogicalExpr::ScalarFunction { args, .. } | LogicalExpr::AggregateFunction { args, .. } => {
            for a in args {
                collect_expr_tables_with_ctes(a, active_ctes, out);
            }
        }
        LogicalExpr::ArraySubscript { array, index } => {
            collect_expr_tables_with_ctes(array, active_ctes, out);
            collect_expr_tables_with_ctes(index, active_ctes, out);
        }
        LogicalExpr::Tuple { items } => {
            for item in items {
                collect_expr_tables_with_ctes(item, active_ctes, out);
            }
        }
        LogicalExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for a in args {
                collect_expr_tables_with_ctes(a, active_ctes, out);
            }
            for p in partition_by {
                collect_expr_tables_with_ctes(p, active_ctes, out);
            }
            for (o, _) in order_by {
                collect_expr_tables_with_ctes(o, active_ctes, out);
            }
        }
    }
}

fn collect_returning_tables(
    returning: &Option<Vec<ReturningItem>>,
    active_ctes: &mut Vec<String>,
    out: &mut HashSet<String>,
) {
    if let Some(items) = returning {
        for item in items {
            match item {
                ReturningItem::Wildcard | ReturningItem::Column(_) => {}
                ReturningItem::Expression { expr, .. } => collect_expr_tables_with_ctes(expr, active_ctes, out),
            }
        }
    }
}

fn collect_on_conflict_tables(
    on_conflict: &Option<OnConflictAction>,
    active_ctes: &mut Vec<String>,
    out: &mut HashSet<String>,
) {
    if let Some(action) = on_conflict {
        match action {
            OnConflictAction::DoNothing { .. } => {}
            OnConflictAction::DoUpdate {
                assignments, selection, ..
            } => {
                for (_, expr) in assignments {
                    collect_expr_tables_with_ctes(expr, active_ctes, out);
                }
                if let Some(sel) = selection {
                    collect_expr_tables_with_ctes(sel, active_ctes, out);
                }
            }
        }
    }
}

fn collect_plan_tables(plan: &LogicalPlan, out: &mut HashSet<String>) {
    collect_plan_tables_with_ctes(plan, &mut Vec::new(), out);
}

fn collect_plan_tables_with_ctes(plan: &LogicalPlan, active_ctes: &mut Vec<String>, out: &mut HashSet<String>) {
    match plan {
        LogicalPlan::Scan { table_name, schema, .. } => {
            if !active_ctes.iter().any(|c| c.eq_ignore_ascii_case(table_name)) {
                out.insert(table_name.clone());
            }
            if let Some(chain) = views::chain_of(schema) {
                out.extend(chain);
            }
        }
        LogicalPlan::FilteredScan {
            table_name,
            schema,
            predicate,
            ..
        } => {
            if !active_ctes.iter().any(|c| c.eq_ignore_ascii_case(table_name)) {
                out.insert(table_name.clone());
            }
            if let Some(chain) = views::chain_of(schema) {
                out.extend(chain);
            }
            if let Some(pred) = predicate {
                collect_expr_tables_with_ctes(pred, active_ctes, out);
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            collect_plan_tables_with_ctes(input, active_ctes, out);
            collect_expr_tables_with_ctes(predicate, active_ctes, out);
        }
        LogicalPlan::Project {
            input,
            exprs,
            distinct_on,
            ..
        } => {
            collect_plan_tables_with_ctes(input, active_ctes, out);
            for e in exprs {
                collect_expr_tables_with_ctes(e, active_ctes, out);
            }
            if let Some(don) = distinct_on {
                for e in don {
                    collect_expr_tables_with_ctes(e, active_ctes, out);
                }
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => {
            collect_plan_tables_with_ctes(input, active_ctes, out);
            for e in group_by {
                collect_expr_tables_with_ctes(e, active_ctes, out);
            }
            for e in aggr_exprs {
                collect_expr_tables_with_ctes(e, active_ctes, out);
            }
            if let Some(h) = having {
                collect_expr_tables_with_ctes(h, active_ctes, out);
            }
        }
        LogicalPlan::Join { left, right, on, .. } => {
            collect_plan_tables_with_ctes(left, active_ctes, out);
            collect_plan_tables_with_ctes(right, active_ctes, out);
            if let Some(cond) = on {
                collect_expr_tables_with_ctes(cond, active_ctes, out);
            }
        }
        LogicalPlan::Sort { input, exprs, .. } => {
            collect_plan_tables_with_ctes(input, active_ctes, out);
            for e in exprs {
                collect_expr_tables_with_ctes(e, active_ctes, out);
            }
        }
        LogicalPlan::Limit { input, .. } => collect_plan_tables_with_ctes(input, active_ctes, out),
        LogicalPlan::LockRows { input, tables, .. } => {
            for t in tables {
                out.insert(t.clone());
            }
            collect_plan_tables_with_ctes(input, active_ctes, out);
        }
        LogicalPlan::Union { left, right, .. }
        | LogicalPlan::Intersect { left, right, .. }
        | LogicalPlan::Except { left, right, .. } => {
            collect_plan_tables_with_ctes(left, active_ctes, out);
            collect_plan_tables_with_ctes(right, active_ctes, out);
        }
        LogicalPlan::With { ctes, query, recursive } => {
            let before = active_ctes.len();
            for (name, cte, _) in ctes {
                if *recursive {
                    active_ctes.push(name.clone());
                    collect_plan_tables_with_ctes(cte, active_ctes, out);
                } else {
                    collect_plan_tables_with_ctes(cte, active_ctes, out);
                    active_ctes.push(name.clone());
                }
            }
            collect_plan_tables_with_ctes(query, active_ctes, out);
            active_ctes.truncate(before);
        }
        LogicalPlan::ViewAsOwner { input, view, .. } => {
            out.insert(view.clone());
            collect_plan_tables_with_ctes(input, active_ctes, out);
        }
        LogicalPlan::Update {
            table_name,
            assignments,
            selection,
            returning,
            ..
        } => {
            out.insert(table_name.clone());
            for (_, e) in assignments {
                collect_expr_tables_with_ctes(e, active_ctes, out);
            }
            if let Some(sel) = selection {
                collect_expr_tables_with_ctes(sel, active_ctes, out);
            }
            collect_returning_tables(returning, active_ctes, out);
        }
        LogicalPlan::Delete {
            table_name,
            selection,
            returning,
            ..
        } => {
            out.insert(table_name.clone());
            if let Some(sel) = selection {
                collect_expr_tables_with_ctes(sel, active_ctes, out);
            }
            collect_returning_tables(returning, active_ctes, out);
        }
        LogicalPlan::Insert {
            table_name,
            values,
            returning,
            on_conflict,
            ..
        } => {
            out.insert(table_name.clone());
            for row in values {
                for e in row {
                    collect_expr_tables_with_ctes(e, active_ctes, out);
                }
            }
            collect_returning_tables(returning, active_ctes, out);
            collect_on_conflict_tables(on_conflict, active_ctes, out);
        }
        LogicalPlan::InsertSelect {
            table_name,
            source,
            returning,
            on_conflict,
            ..
        } => {
            out.insert(table_name.clone());
            collect_plan_tables_with_ctes(source, active_ctes, out);
            collect_returning_tables(returning, active_ctes, out);
            collect_on_conflict_tables(on_conflict, active_ctes, out);
        }
        LogicalPlan::TableFunction { args, .. }
        | LogicalPlan::SystemView { args, .. }
        | LogicalPlan::Call { args, .. }
        | LogicalPlan::Execute { parameters: args, .. } => {
            for a in args {
                collect_expr_tables_with_ctes(a, active_ctes, out);
            }
        }
        LogicalPlan::Explain { input, .. }
        | LogicalPlan::CreateTableAs { query: input, .. }
        | LogicalPlan::CreateMaterializedView { query: input, .. }
        | LogicalPlan::Prepare { statement: input, .. } => {
            collect_plan_tables_with_ctes(input, active_ctes, out);
        }
        LogicalPlan::CopyFile { table_name, query, .. } => {
            if let Some(t) = table_name {
                out.insert(t.clone());
            }
            if let Some(q) = query {
                collect_plan_tables_with_ctes(q, active_ctes, out);
            }
        }
        LogicalPlan::DropMulti { drops } => {
            for d in drops {
                collect_plan_tables_with_ctes(d, active_ctes, out);
            }
        }
        LogicalPlan::AlterTableMulti { operations } => {
            for op in operations {
                collect_plan_tables_with_ctes(op, active_ctes, out);
            }
        }
        LogicalPlan::AlterTableAddCheck {
            table_name, expression, ..
        } => {
            out.insert(table_name.clone());
            collect_expr_tables_with_ctes(expression, active_ctes, out);
        }
        LogicalPlan::AlterTableAlterColumn { table_name, action, .. } => {
            out.insert(table_name.clone());
            match action {
                AlterColumnAction::SetDefault(expr) => collect_expr_tables_with_ctes(expr, active_ctes, out),
                AlterColumnAction::SetDataType { using: Some(expr), .. } => {
                    collect_expr_tables_with_ctes(expr, active_ctes, out)
                }
                AlterColumnAction::SetDataType { using: None, .. }
                | AlterColumnAction::DropDefault
                | AlterColumnAction::AddIdentity(_)
                | AlterColumnAction::DropIdentity { .. }
                | AlterColumnAction::SetStatistics(_) => {}
            }
        }
        LogicalPlan::CreateTrigger {
            table_name,
            when_condition,
            body,
            ..
        } => {
            out.insert(table_name.clone());
            if let Some(cond) = when_condition {
                collect_expr_tables_with_ctes(cond, active_ctes, out);
            }
            for b in body {
                collect_plan_tables_with_ctes(b, active_ctes, out);
            }
        }
        LogicalPlan::Truncate { table_name } => {
            out.insert(table_name.clone());
        }
        LogicalPlan::TruncateTables { table_names, .. } => {
            for t in table_names {
                out.insert(t.clone());
            }
        }
        LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::DropTableCascade { .. }
        | LogicalPlan::CreateIndex { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::CreateSequence { .. }
        | LogicalPlan::AlterSequence(_)
        | LogicalPlan::DropSequence { .. }
        | LogicalPlan::CreateEnumType { .. }
        | LogicalPlan::DropEnumType { .. }
        | LogicalPlan::PgUtilityDdl(_)
        | LogicalPlan::CreateSchema { .. }
        | LogicalPlan::DropSchema { .. }
        | LogicalPlan::CreateExtension { .. }
        | LogicalPlan::CreateDatabase { .. }
        | LogicalPlan::DropDatabase { .. }
        | LogicalPlan::DropExtension { .. }
        | LogicalPlan::AlterColumnStorage { .. }
        | LogicalPlan::AlterTableAddColumn { .. }
        | LogicalPlan::AlterTableDropColumn { .. }
        | LogicalPlan::AlterTableRenameColumn { .. }
        | LogicalPlan::AlterTableAlterColumnNullability { .. }
        | LogicalPlan::AlterTableRename { .. }
        | LogicalPlan::AlterTableSetSchema { .. }
        | LogicalPlan::AlterTableAddForeignKey { .. }
        | LogicalPlan::AlterTableAlterConstraintEnforcement { .. }
        | LogicalPlan::AlterTableDropConstraint { .. }
        | LogicalPlan::AlterTableAddUnique { .. }
        | LogicalPlan::AlterTableAddPrimaryKey { .. }
        | LogicalPlan::CreateBranch { .. }
        | LogicalPlan::DropBranch { .. }
        | LogicalPlan::AlterBranch { .. }
        | LogicalPlan::ResetBranch { .. }
        | LogicalPlan::MergeBranch { .. }
        | LogicalPlan::UseBranch { .. }
        | LogicalPlan::ShowBranches
        | LogicalPlan::RefreshMaterializedView { .. }
        | LogicalPlan::DropMaterializedView { .. }
        | LogicalPlan::AlterMaterializedView { .. }
        | LogicalPlan::CreateView { .. }
        | LogicalPlan::DropView { .. }
        | LogicalPlan::DropTrigger { .. }
        | LogicalPlan::StartTransaction
        | LogicalPlan::Commit
        | LogicalPlan::Rollback
        | LogicalPlan::Savepoint { .. }
        | LogicalPlan::ReleaseSavepoint { .. }
        | LogicalPlan::RollbackToSavepoint { .. }
        | LogicalPlan::Deallocate { .. }
        | LogicalPlan::SetConstraints { .. }
        | LogicalPlan::CreateFunction { .. }
        | LogicalPlan::CreateProcedure { .. }
        | LogicalPlan::DropFunction { .. }
        | LogicalPlan::DropProcedure { .. }
        | LogicalPlan::DualScan
        | LogicalPlan::Noop
        | LogicalPlan::DropRole { .. }
        | LogicalPlan::CreateRole { .. }
        | LogicalPlan::AlterRole { .. }
        | LogicalPlan::GrantPrivileges { .. }
        | LogicalPlan::RevokePrivileges { .. }
        | LogicalPlan::Notification(_)
        | LogicalPlan::RowSecurity(_)
        | LogicalPlan::AccessControl(_)
        | LogicalPlan::MergeInto { .. }
        | LogicalPlan::Do { .. } => {}
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::Switchover { .. } => {}
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::SwitchoverCheck { .. } => {}
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::ClusterStatus => {}
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::SetNodeAlias { .. } => {}
        #[cfg(feature = "ha-tier1")]
        LogicalPlan::ShowTopology => {}
    }
}

fn strip_sql_leading_noise(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("--") {
            match rest.find('\n') {
                Some(idx) => {
                    s = rest.get(idx + 1..).unwrap_or("");
                    continue;
                }
                None => return "",
            }
        }
        if let Some(rest) = s.strip_prefix("/*") {
            match rest.find("*/") {
                Some(idx) => {
                    s = rest.get(idx + 2..).unwrap_or("");
                    continue;
                }
                None => return "",
            }
        }
        if let Some(rest) = s.strip_prefix('(') {
            s = rest;
            continue;
        }
        return s;
    }
}

fn looks_like_sql_statement(s: &str) -> bool {
    let head = strip_sql_leading_noise(s);
    let bytes = head.as_bytes();
    for kw in [b"select".as_slice(), b"with", b"update", b"delete", b"insert"] {
        if let Some(prefix) = bytes.get(..kw.len()) {
            if prefix.eq_ignore_ascii_case(kw) {
                if let Some(&next) = bytes.get(kw.len()) {
                    if next.is_ascii_whitespace() || next == b'(' || next == b'*' {
                        return true;
                    }
                }
            }
        }
    }
    false
}

/// Recommend indexes either from an explicit SQL string or from the engine's
/// collected workload (optionally filtered to `table_name`).
pub fn recommend_for_sql_or_engine(
    storage: Option<&StorageEngine>,
    arg: Option<&str>,
) -> Result<Vec<IndexRecommendation>> {
    let mut recommender = IndexRecommender::new();
    let mut table_filter: Option<String> = None;

    match arg.map(str::trim).filter(|s| !s.is_empty()) {
        Some(text) if looks_like_sql_statement(text) => {
            let parser = Parser::new();
            let stmts = parser.parse(text)?;
            let catalog_opt = storage.map(|s| s.catalog());
            let gate_opt = storage.and_then(|s| Gate::current(s).transpose()).transpose()?;
            let planner = match catalog_opt.as_ref() {
                Some(cat) => Planner::with_catalog(cat),
                None => Planner::new(),
            };
            for stmt in stmts {
                let plan = match planner.statement_to_plan(stmt.clone()) {
                    Ok(plan) => plan,
                    Err(err) if catalog_opt.is_some() && err.to_string().contains("does not exist") => {
                        Planner::new().statement_to_plan(stmt)?
                    }
                    Err(err) => return Err(err),
                };
                if let (Some(storage), Some(gate)) = (storage, gate_opt.as_ref()) {
                    let mut tables = HashSet::new();
                    collect_plan_tables(&plan, &mut tables);
                    for tbl in tables {
                        if relation_exists(storage, &tbl) {
                            gate.require_relation(&tbl, "SELECT", &RequiredColumns::AllColumns)?;
                        }
                    }
                }
                recommender.add_query(plan);
            }
        }
        Some(tbl) => {
            if let Some(storage) = storage {
                if let Some(gate) = Gate::current(storage)? {
                    gate.require_relation(tbl, "SELECT", &RequiredColumns::AllColumns)?;
                }
            }
            table_filter = Some(tbl.to_ascii_lowercase());
            if let Some(storage) = storage {
                for (shape, count) in storage.index_workload().snapshot() {
                    if shape.table_name.eq_ignore_ascii_case(tbl) {
                        recommender.add_workload_shape(&shape, count as usize);
                    }
                }
            }
        }
        None => {
            if let Some(storage) = storage {
                let gate_opt = Gate::current(storage)?;
                for (shape, count) in storage.index_workload().snapshot() {
                    if let Some(ref gate) = gate_opt {
                        if gate
                            .require_relation(&shape.table_name, "SELECT", &RequiredColumns::AllColumns)
                            .is_err()
                        {
                            continue;
                        }
                    }
                    recommender.add_workload_shape(&shape, count as usize);
                }
            }
        }
    }

    if let Some(storage) = storage {
        recommender.populate_from_engine(storage);
    }

    let mut recs = recommender.recommend_indexes();
    if let Some(ref tbl) = table_filter {
        recs.retain(|r| r.table_name.eq_ignore_ascii_case(tbl));
    }
    Ok(recs)
}

pub fn execute_srf(storage: Option<&StorageEngine>, args: &[LogicalExpr], params: &[Value]) -> Result<Vec<Tuple>> {
    if args.len() > 1 {
        return Err(Error::query_execution(
            "heliosdb_recommend_indexes() accepts 0 or 1 argument (table_name or SQL)",
        ));
    }
    let arg_str: Option<String> = if let Some(expr) = args.first() {
        let empty_schema = Arc::new(Schema::new(Vec::new()));
        let eval = super::Evaluator::with_parameters(empty_schema, params.to_vec());
        match eval.evaluate(expr, &Tuple::new(Vec::new()))? {
            Value::Null => None,
            Value::String(s) => Some(s),
            other => {
                return Err(Error::query_execution(format!(
                    "heliosdb_recommend_indexes() argument must be text, got {other:?}"
                )))
            }
        }
    } else {
        None
    };

    let recs = recommend_for_sql_or_engine(storage, arg_str.as_deref())?;
    Ok(recs
        .into_iter()
        .map(|rec| {
            Tuple::new(vec![
                Value::String(rec.table_name),
                Value::String(rec.columns.join(", ")),
                Value::String(rec.index_type.as_str().to_string()),
                Value::Float8(rec.estimated_selectivity),
                Value::Float8(rec.estimated_scan_savings),
                Value::Float8(rec.roi_score),
                Value::String(rec.create_statement),
                Value::String(rec.reason),
            ])
        })
        .collect())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn create_test_schema() -> Arc<Schema> {
        Arc::new(Schema {
            columns: vec![
                Column::new("id", DataType::Int4).primary_key(),
                Column::new("name", DataType::Text).not_null(),
                Column::new("age", DataType::Int4),
            ],
        })
    }

    #[test]
    fn test_index_recommender_creation() {
        let recommender = IndexRecommender::new();
        assert_eq!(recommender.workload.len(), 0);
    }

    #[test]
    fn test_add_query() {
        let mut recommender = IndexRecommender::new();
        let scan = LogicalPlan::Scan {
            table_name: "users".to_string(),
            alias: None,
            schema: create_test_schema(),
            projection: None,
            as_of: None,
        };

        recommender.add_query(scan);
        assert_eq!(recommender.workload.len(), 1);
    }

    #[test]
    fn test_recommend_for_filter_and_filtered_scan() {
        let mut recommender = IndexRecommender::new();

        let mut cardinality = HashMap::new();
        cardinality.insert("age".to_string(), 100);
        recommender.add_table_stats("users".to_string(), 10000, cardinality);

        let filtered_scan = LogicalPlan::FilteredScan {
            table_name: "users".to_string(),
            alias: None,
            schema: create_test_schema(),
            projection: None,
            predicate: Some(LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::Column {
                    table: None,
                    name: "age".to_string(),
                }),
                op: BinaryOperator::Gt,
                right: Box::new(LogicalExpr::Literal(Value::Int4(30))),
            }),
            as_of: None,
        };

        recommender.add_query(filtered_scan);

        let recommendations = recommender.recommend_indexes();
        assert!(!recommendations.is_empty());
        assert_eq!(recommendations[0].columns, vec!["age"]);
        assert!(recommendations[0].create_statement.starts_with("CREATE INDEX "));
        assert!(!recommendations[0].create_statement.contains("USING BRIN"));
    }

    #[test]
    fn test_skips_existing_indexes_and_primary_keys() {
        let mut recommender = IndexRecommender::new();
        let mut cardinality = HashMap::new();
        cardinality.insert("id".to_string(), 10000);
        cardinality.insert("age".to_string(), 50);
        recommender.add_table_stats("users".to_string(), 10000, cardinality);
        recommender.add_existing_index("users", vec!["id".to_string()]);
        recommender.add_existing_index("users", vec!["age".to_string()]);

        let filter = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Scan {
                table_name: "users".to_string(),
                alias: None,
                schema: create_test_schema(),
                projection: None,
                as_of: None,
            }),
            predicate: LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::Column {
                    table: None,
                    name: "age".to_string(),
                }),
                op: BinaryOperator::Eq,
                right: Box::new(LogicalExpr::Literal(Value::Int4(42))),
            },
        };
        recommender.add_query(filter);
        assert!(recommender.recommend_indexes().is_empty());
    }

    #[test]
    fn test_create_index_statement_generation() {
        let recommender = IndexRecommender::new();
        let statement = recommender.generate_create_index(
            "users",
            &["id".to_string(), "name".to_string()],
            IndexType::BTree,
        );

        assert!(statement.contains("CREATE INDEX"));
        assert!(statement.contains("users"));
        assert!(statement.contains("id"));
        assert!(statement.contains("name"));
    }

    #[test]
    fn test_roi_calculation() {
        let recommender = IndexRecommender::new();

        let benefit = IndexBenefit {
            speedup_multiplier: 10.0,
            time_savings_ms: 900.0,
            affected_queries: 100,
            improvement_percent: 90.0,
        };

        let cost = IndexCost {
            storage_bytes: 1_000_000,
            creation_time_ms: 100.0,
            maintenance_overhead_percent: 5.0,
            write_penalty_percent: 3.0,
        };

        let roi = recommender.calculate_roi(&benefit, &cost);
        assert!(roi > 0.0);
    }
}
