//! GIN (Generalized Inverted Index) implementation for JSONB
//!
//! GIN indexes are inverted indexes optimized for indexing composite values,
//! particularly JSONB data. They maintain a mapping from keys/paths to the
//! tuples (rows) containing those keys.
//!
//! This implementation provides PostgreSQL-compatible GIN indexing for JSONB columns.

use crate::sql::fts_eval::{decode_doc_tokens_and_weights, decode_query_node, eval_tsquery_constructor, TsQueryNode};
use crate::sql::logical_plan::{BinaryOperator, LogicalExpr};
use crate::{DataType, Result, Schema, Tuple, Value};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

/// GIN Index for JSONB columns
///
/// An inverted index that maps JSON keys/paths to row IDs containing them.
/// This enables fast lookups for key existence, containment, and path queries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GinIndex {
    /// Index name
    pub name: String,

    /// Table name this index belongs to
    pub table_name: String,

    /// Column name being indexed
    pub column_name: String,

    /// Inverted index: key -> set of row IDs
    /// Keys are extracted from JSON objects/arrays recursively
    index: HashMap<String, HashSet<u64>>,

    /// Path index: full JSON path -> set of row IDs
    /// For more precise queries like jsonb_path_query
    path_index: HashMap<String, HashSet<u64>>,

    /// Value index: value hash -> set of row IDs
    /// For containment queries (@>, <@)
    value_index: HashMap<String, HashSet<u64>>,

    /// Per-row extracted keys/paths/value-hashes for O(doc_size) row deletion
    /// without requiring the old JSON document on UPDATE/DELETE.
    #[serde(default)]
    row_entries: HashMap<u64, (Vec<String>, Vec<String>, Vec<String>)>,

    /// Statistics
    pub total_keys: usize,
    pub total_paths: usize,
    pub indexed_rows: usize,
}

impl GinIndex {
    /// Create a new GIN index
    pub fn new(name: String, table_name: String, column_name: String) -> Self {
        Self {
            name,
            table_name,
            column_name,
            index: HashMap::new(),
            path_index: HashMap::new(),
            value_index: HashMap::new(),
            row_entries: HashMap::new(),
            total_keys: 0,
            total_paths: 0,
            indexed_rows: 0,
        }
    }

    /// Insert a JSON value into the index
    ///
    /// Extracts all keys, paths, and values from the JSON and adds them to the index
    /// mapped to the given row_id.
    pub fn insert(&mut self, row_id: u64, json_value: &serde_json::Value) -> Result<()> {
        if self.row_entries.contains_key(&row_id) {
            self.delete_row(row_id);
        }

        // Extract keys recursively
        let mut keys = HashSet::new();
        let mut paths = Vec::new();
        let mut values = HashSet::new();

        self.extract_keys_paths_values(json_value, "", &mut keys, &mut paths, &mut values);

        let key_vec: Vec<String> = keys.iter().cloned().collect();
        let path_vec: Vec<String> = paths.clone();
        let val_vec: Vec<String> = values.iter().cloned().collect();

        // Add to key index
        for key in keys {
            self.index.entry(key).or_default().insert(row_id);
        }

        // Add to path index
        for path in paths {
            self.path_index.entry(path).or_default().insert(row_id);
        }

        // Add to value index
        for value_hash in values {
            self.value_index.entry(value_hash).or_default().insert(row_id);
        }

        self.row_entries.insert(row_id, (key_vec, path_vec, val_vec));
        self.indexed_rows += 1;
        self.total_keys = self.index.len();
        self.total_paths = self.path_index.len();

        Ok(())
    }

    /// Remove a row by `row_id` using stored per-row inverted entries.
    pub fn delete_row(&mut self, row_id: u64) -> bool {
        let Some((keys, paths, values)) = self.row_entries.remove(&row_id) else {
            return false;
        };
        for key in keys {
            if let Some(row_set) = self.index.get_mut(&key) {
                row_set.remove(&row_id);
                if row_set.is_empty() {
                    self.index.remove(&key);
                }
            }
        }
        for path in paths {
            if let Some(row_set) = self.path_index.get_mut(&path) {
                row_set.remove(&row_id);
                if row_set.is_empty() {
                    self.path_index.remove(&path);
                }
            }
        }
        for value_hash in values {
            if let Some(row_set) = self.value_index.get_mut(&value_hash) {
                row_set.remove(&row_id);
                if row_set.is_empty() {
                    self.value_index.remove(&value_hash);
                }
            }
        }
        self.indexed_rows = self.indexed_rows.saturating_sub(1);
        self.total_keys = self.index.len();
        self.total_paths = self.path_index.len();
        true
    }

    /// Remove a row from the index
    pub fn delete(&mut self, row_id: u64, json_value: &serde_json::Value) -> Result<()> {
        if self.delete_row(row_id) {
            return Ok(());
        }
        // Extract keys, paths, and values
        let mut keys = HashSet::new();
        let mut paths = Vec::new();
        let mut values = HashSet::new();

        self.extract_keys_paths_values(json_value, "", &mut keys, &mut paths, &mut values);

        // Remove from key index
        for key in keys {
            if let Some(row_set) = self.index.get_mut(&key) {
                row_set.remove(&row_id);
                if row_set.is_empty() {
                    self.index.remove(&key);
                }
            }
        }

        // Remove from path index
        for path in paths {
            if let Some(row_set) = self.path_index.get_mut(&path) {
                row_set.remove(&row_id);
                if row_set.is_empty() {
                    self.path_index.remove(&path);
                }
            }
        }

        // Remove from value index
        for value_hash in values {
            if let Some(row_set) = self.value_index.get_mut(&value_hash) {
                row_set.remove(&row_id);
                if row_set.is_empty() {
                    self.value_index.remove(&value_hash);
                }
            }
        }

        self.indexed_rows = self.indexed_rows.saturating_sub(1);
        self.total_keys = self.index.len();
        self.total_paths = self.path_index.len();

        Ok(())
    }

    /// Search for rows containing a specific key
    pub fn search_key(&self, key: &str) -> Option<Vec<u64>> {
        self.index.get(key).map(|set| set.iter().copied().collect())
    }

    /// Search for rows containing any of the given keys
    pub fn search_any_key(&self, keys: &[String]) -> Option<Vec<u64>> {
        let mut result = HashSet::new();

        for key in keys {
            if let Some(row_set) = self.index.get(key) {
                result.extend(row_set);
            }
        }

        if result.is_empty() {
            None
        } else {
            Some(result.into_iter().collect())
        }
    }

    /// Search for rows containing all of the given keys
    pub fn search_all_keys(&self, keys: &[String]) -> Option<Vec<u64>> {
        if keys.is_empty() {
            return None;
        }

        // Start with rows containing the first key
        let first_key = keys.first()?;
        let mut result: HashSet<u64> = self.index.get(first_key)?.iter().copied().collect();

        // Intersect with rows containing each subsequent key
        for key in keys.get(1..).unwrap_or_default() {
            let row_set = self.index.get(key)?;
            result.retain(|row_id| row_set.contains(row_id));
        }

        if result.is_empty() {
            None
        } else {
            Some(result.into_iter().collect())
        }
    }

    /// Search for rows at a specific JSON path
    pub fn search_path(&self, path: &str) -> Option<Vec<u64>> {
        self.path_index.get(path).map(|set| set.iter().copied().collect())
    }

    /// Search for rows containing a specific value
    pub fn search_value(&self, value: &serde_json::Value) -> Option<Vec<u64>> {
        let value_hash = self.hash_value(value);
        self.value_index
            .get(&value_hash)
            .map(|set| set.iter().copied().collect())
    }

    /// Extract keys, paths, and values from JSON recursively
    fn extract_keys_paths_values(
        &self,
        value: &serde_json::Value,
        current_path: &str,
        keys: &mut HashSet<String>,
        paths: &mut Vec<String>,
        values: &mut HashSet<String>,
    ) {
        match value {
            serde_json::Value::Object(obj) => {
                for (key, val) in obj {
                    // Add key to key set
                    keys.insert(key.clone());

                    // Build path
                    let path = if current_path.is_empty() {
                        key.clone()
                    } else {
                        format!("{}.{}", current_path, key)
                    };
                    paths.push(path.clone());

                    // Recursively process value
                    self.extract_keys_paths_values(val, &path, keys, paths, values);
                }
            }
            serde_json::Value::Array(arr) => {
                for (idx, val) in arr.iter().enumerate() {
                    // Build path with array index
                    let path = if current_path.is_empty() {
                        format!("[{}]", idx)
                    } else {
                        format!("{}[{}]", current_path, idx)
                    };
                    paths.push(path.clone());

                    // Recursively process value
                    self.extract_keys_paths_values(val, &path, keys, paths, values);
                }
            }
            _ => {
                // Leaf value - add to value index
                values.insert(self.hash_value(value));
            }
        }
    }

    /// Hash a JSON value for the value index
    fn hash_value(&self, value: &serde_json::Value) -> String {
        // Use the JSON string representation as the hash
        // In production, would use a proper hash function
        value.to_string()
    }

    /// Get index statistics
    pub fn statistics(&self) -> GinIndexStats {
        GinIndexStats {
            name: self.name.clone(),
            table_name: self.table_name.clone(),
            column_name: self.column_name.clone(),
            total_keys: self.total_keys,
            total_paths: self.total_paths,
            total_values: self.value_index.len(),
            indexed_rows: self.indexed_rows,
        }
    }
}

/// GIN Index statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GinIndexStats {
    pub name: String,
    pub table_name: String,
    pub column_name: String,
    pub total_keys: usize,
    pub total_paths: usize,
    pub total_values: usize,
    pub indexed_rows: usize,
}

/// Inverted token index for `tsvector` / text columns (`@@` acceleration).
#[derive(Debug, Clone, Default)]
pub struct GinFtsIndex {
    pub name: String,
    pub table_name: String,
    pub column_name: String,
    postings: HashMap<String, HashSet<u64>>,
    row_tokens: HashMap<u64, Vec<String>>,
}

impl GinFtsIndex {
    pub fn new(name: String, table_name: String, column_name: String) -> Self {
        Self {
            name,
            table_name,
            column_name,
            postings: HashMap::new(),
            row_tokens: HashMap::new(),
        }
    }

    pub fn insert_value(&mut self, row_id: u64, value: &Value) {
        if self.row_tokens.contains_key(&row_id) {
            self.delete_row(row_id);
        }
        if matches!(value, Value::Null) {
            return;
        }
        let (mut tokens, _) = decode_doc_tokens_and_weights(value);
        tokens.sort();
        tokens.dedup();
        for tok in &tokens {
            self.postings.entry(tok.clone()).or_default().insert(row_id);
        }
        self.row_tokens.insert(row_id, tokens);
    }

    pub fn delete_row(&mut self, row_id: u64) {
        let Some(tokens) = self.row_tokens.remove(&row_id) else {
            return;
        };
        for tok in tokens {
            if let Some(set) = self.postings.get_mut(&tok) {
                set.remove(&row_id);
                if set.is_empty() {
                    self.postings.remove(&tok);
                }
            }
        }
    }

    /// Return a superset of matching row IDs for `qnode`, or `None` if the query
    /// cannot be narrowed (e.g. pure negation `!term`).
    pub fn search_tsquery(&self, qnode: &TsQueryNode) -> Option<HashSet<u64>> {
        enum SearchOp<'a> {
            Visit(&'a TsQueryNode),
            CombineAnd,
            CombineOr,
        }

        let mut work = vec![SearchOp::Visit(qnode)];
        let mut stack: Vec<Option<HashSet<u64>>> = Vec::new();
        while let Some(step) = work.pop() {
            match step {
                SearchOp::Visit(node) => match node {
                    TsQueryNode::Term(term) => {
                        stack.push(Some(self.postings.get(term).cloned().unwrap_or_default()));
                    }
                    TsQueryNode::Prefix(prefix) => {
                        let mut acc = HashSet::new();
                        for (tok, ids) in &self.postings {
                            if tok.starts_with(prefix.as_str()) {
                                acc.extend(ids.iter().copied());
                            }
                        }
                        stack.push(Some(acc));
                    }
                    TsQueryNode::Phrase(items) => {
                        let matched = match items.first() {
                            None => None,
                            Some((first, _)) => {
                                let mut acc = self.postings.get(first).cloned().unwrap_or_default();
                                let mut empty = false;
                                for (tok, _) in items.iter().skip(1) {
                                    match self.postings.get(tok) {
                                        Some(set) => acc.retain(|id| set.contains(id)),
                                        None => {
                                            empty = true;
                                            break;
                                        }
                                    }
                                }
                                Some(if empty { HashSet::new() } else { acc })
                            }
                        };
                        stack.push(matched);
                    }
                    TsQueryNode::And(lhs, rhs) => {
                        work.push(SearchOp::CombineAnd);
                        work.push(SearchOp::Visit(rhs.as_ref()));
                        work.push(SearchOp::Visit(lhs.as_ref()));
                    }
                    TsQueryNode::Or(lhs, rhs) => {
                        work.push(SearchOp::CombineOr);
                        work.push(SearchOp::Visit(rhs.as_ref()));
                        work.push(SearchOp::Visit(lhs.as_ref()));
                    }
                    TsQueryNode::Not(_) => stack.push(None),
                },
                SearchOp::CombineAnd => {
                    if let (Some(b), Some(a)) = (stack.pop(), stack.pop()) {
                        let merged = match (a, b) {
                            (Some(mut sa), Some(sb)) => {
                                sa.retain(|id| sb.contains(id));
                                Some(sa)
                            }
                            (Some(s), None) | (None, Some(s)) => Some(s),
                            (None, None) => None,
                        };
                        stack.push(merged);
                    }
                }
                SearchOp::CombineOr => {
                    if let (Some(b), Some(a)) = (stack.pop(), stack.pop()) {
                        let merged = match (a, b) {
                            (Some(mut sa), Some(sb)) => {
                                sa.extend(sb);
                                Some(sa)
                            }
                            _ => None,
                        };
                        stack.push(merged);
                    }
                }
            }
        }
        stack.pop().flatten()
    }
}

enum GinEntry {
    Jsonb(GinIndex),
    Fts(GinFtsIndex),
}

/// Engine-wide manager for live JSONB & FTS GIN indexes (`USING gin`).
#[derive(Default)]
pub struct GinIndexManager {
    indexes: RwLock<HashMap<String, GinEntry>>,
    table_indexes: RwLock<HashMap<String, Vec<String>>>,
    dirty_tables: RwLock<HashSet<String>>,
    lookup_hits: AtomicU64,
    has_any_indexes: std::sync::atomic::AtomicBool,
}

impl GinIndexManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn lookup_hits(&self) -> u64 {
        self.lookup_hits.load(Ordering::Relaxed)
    }

    pub fn index_exists(&self, name: &str) -> bool {
        if !self.has_any_indexes.load(Ordering::Acquire) {
            return false;
        }
        self.indexes.read().contains_key(name)
    }

    pub fn has_table_indexes(&self, table: &str) -> bool {
        if !self.has_any_indexes.load(Ordering::Acquire) {
            return false;
        }
        self.table_indexes
            .read()
            .get(table)
            .is_some_and(|list| !list.is_empty())
    }

    pub fn create_jsonb_index(&self, name: String, table: String, column: String) {
        let mut indexes = self.indexes.write();
        indexes.insert(name.clone(), GinEntry::Jsonb(GinIndex::new(name.clone(), table.clone(), column)));
        let mut by_table = self.table_indexes.write();
        let entry = by_table.entry(table.clone()).or_default();
        if !entry.contains(&name) {
            entry.push(name);
        }
        self.has_any_indexes.store(true, Ordering::Release);
        self.dirty_tables.write().remove(&table);
    }

    pub fn create_fts_index(&self, name: String, table: String, column: String) {
        let mut indexes = self.indexes.write();
        indexes.insert(
            name.clone(),
            GinEntry::Fts(GinFtsIndex::new(name.clone(), table.clone(), column)),
        );
        let mut by_table = self.table_indexes.write();
        let entry = by_table.entry(table.clone()).or_default();
        if !entry.contains(&name) {
            entry.push(name);
        }
        self.has_any_indexes.store(true, Ordering::Release);
        self.dirty_tables.write().remove(&table);
    }

    pub fn drop_index(&self, name: &str) -> bool {
        let removed = self.indexes.write().remove(name);
        let Some(entry) = removed else {
            return false;
        };
        let table = match &entry {
            GinEntry::Jsonb(g) => &g.table_name,
            GinEntry::Fts(f) => &f.table_name,
        };
        let mut by_table = self.table_indexes.write();
        if let Some(list) = by_table.get_mut(table) {
            list.retain(|n| n != name);
            if list.is_empty() {
                by_table.remove(table);
            }
        }
        self.has_any_indexes.store(!by_table.is_empty(), Ordering::Release);
        true
    }

    pub fn drop_table_indexes(&self, table: &str) {
        let mut by_table = self.table_indexes.write();
        if let Some(names) = by_table.remove(table) {
            let mut indexes = self.indexes.write();
            for name in names {
                indexes.remove(&name);
            }
        }
        self.has_any_indexes.store(!by_table.is_empty(), Ordering::Release);
        drop(by_table);
        self.dirty_tables.write().remove(table);
    }

    pub fn mark_table_dirty(&self, table: &str) {
        if self.has_table_indexes(table) {
            self.dirty_tables.write().insert(table.to_string());
        }
    }

    pub fn clear_table_dirty(&self, table: &str) {
        self.dirty_tables.write().remove(table);
    }

    pub fn is_table_dirty(&self, table: &str) -> bool {
        if !self.has_any_indexes.load(Ordering::Acquire) {
            return false;
        }
        self.dirty_tables.read().contains(table)
    }

    pub fn on_row_insert(&self, table: &str, row_id: u64, schema: &Schema, tuple: &Tuple) {
        if !self.has_any_indexes.load(Ordering::Acquire) {
            return;
        }
        let names = match self.table_indexes.read().get(table) {
            Some(list) if !list.is_empty() => list.clone(),
            _ => return,
        };
        if self.dirty_tables.read().contains(table) {
            return;
        }
        let mut indexes = self.indexes.write();
        for name in names {
            match indexes.get_mut(&name) {
                Some(GinEntry::Jsonb(gin)) => {
                    if let Some(col_idx) = schema.get_column_index(&gin.column_name) {
                        if let Some(json_val) = tuple.values.get(col_idx).and_then(value_to_json) {
                            let _ = gin.insert(row_id, &json_val);
                        }
                    }
                }
                Some(GinEntry::Fts(fts)) => {
                    if let Some(col_idx) = schema.get_column_index(&fts.column_name) {
                        if let Some(val) = tuple.values.get(col_idx) {
                            fts.insert_value(row_id, val);
                        }
                    }
                }
                None => {}
            }
        }
    }

    pub fn on_row_delete(&self, table: &str, row_id: u64) {
        if !self.has_any_indexes.load(Ordering::Acquire) {
            return;
        }
        let names = match self.table_indexes.read().get(table) {
            Some(list) if !list.is_empty() => list.clone(),
            _ => return,
        };
        let mut indexes = self.indexes.write();
        for name in names {
            match indexes.get_mut(&name) {
                Some(GinEntry::Jsonb(gin)) => {
                    gin.delete_row(row_id);
                }
                Some(GinEntry::Fts(fts)) => {
                    fts.delete_row(row_id);
                }
                None => {}
            }
        }
    }

    pub fn on_row_update(&self, table: &str, row_id: u64, schema: &Schema, new_tuple: &Tuple) {
        if !self.has_any_indexes.load(Ordering::Acquire) {
            return;
        }
        self.on_row_delete(table, row_id);
        self.on_row_insert(table, row_id, schema, new_tuple);
    }

    /// Populate a newly created or rebuilt GIN index from scanned `(row_id, Tuple)` pairs.
    pub fn backfill_index(&self, name: &str, schema: &Schema, rows: &[(u64, Tuple)]) {
        let mut indexes = self.indexes.write();
        match indexes.get_mut(name) {
            Some(GinEntry::Jsonb(gin)) => {
                if let Some(col_idx) = schema.get_column_index(&gin.column_name) {
                    for (row_id, tuple) in rows {
                        if let Some(json_val) = tuple.values.get(col_idx).and_then(value_to_json) {
                            let _ = gin.insert(*row_id, &json_val);
                        }
                    }
                }
            }
            Some(GinEntry::Fts(fts)) => {
                if let Some(col_idx) = schema.get_column_index(&fts.column_name) {
                    for (row_id, tuple) in rows {
                        if let Some(val) = tuple.values.get(col_idx) {
                            fts.insert_value(*row_id, val);
                        }
                    }
                }
            }
            None => {}
        }
    }

    /// Return candidate `row_id`s (sorted ascending) for an eligible JSONB or FTS
    /// predicate if a clean GIN index covers it; `None` falls back to normal scan.
    pub fn candidate_row_ids_for_predicate(
        &self,
        table: &str,
        expr: &LogicalExpr,
        schema: &Schema,
        parameters: &[Value],
    ) -> Option<Vec<u64>> {
        if !self.has_any_indexes.load(Ordering::Acquire) {
            return None;
        }
        if self.dirty_tables.read().contains(table) {
            return None;
        }
        let names = self.table_indexes.read().get(table)?.clone();
        if names.is_empty() {
            return None;
        }
        let indexes = self.indexes.read();
        let set = eval_gin_expr(&indexes, &names, expr, schema, parameters)?;
        self.lookup_hits.fetch_add(1, Ordering::Relaxed);
        let mut ids: Vec<u64> = set.into_iter().collect();
        ids.sort_unstable();
        ids.dedup();
        Some(ids)
    }

    /// Choose whether a column type belongs to JSONB GIN or FTS GIN.
    pub fn is_json_data_type(dt: &DataType) -> bool {
        matches!(dt, DataType::Json | DataType::Jsonb)
    }

    pub fn is_fts_data_type(dt: &DataType) -> bool {
        matches!(
            dt,
            DataType::TsVector | DataType::Text | DataType::Varchar(_) | DataType::Char(_)
        )
    }
}

fn value_to_json(val: &Value) -> Option<serde_json::Value> {
    match val {
        Value::Json(s) | Value::String(s) => serde_json::from_str::<serde_json::Value>(s).ok(),
        _ => None,
    }
}

fn resolve_literal_or_param(expr: &LogicalExpr, parameters: &[Value]) -> Option<Value> {
    match expr {
        LogicalExpr::Literal(v) => Some(v.clone()),
        LogicalExpr::Parameter { index } if *index > 0 => parameters.get(index - 1).cloned(),
        LogicalExpr::Cast { expr, .. } => resolve_literal_or_param(expr, parameters),
        _ => None,
    }
}

fn resolve_tsquery_expr(expr: &LogicalExpr, parameters: &[Value]) -> Option<TsQueryNode> {
    if let Some(val) = resolve_literal_or_param(expr, parameters) {
        return decode_query_node(&val);
    }
    if let LogicalExpr::ScalarFunction { fun, args } = expr {
        let short = fun.rsplit('.').next().unwrap_or(fun.as_str()).to_ascii_lowercase();
        if matches!(
            short.as_str(),
            "to_tsquery" | "plainto_tsquery" | "phraseto_tsquery" | "websearch_to_tsquery"
        ) {
            let mut eval_args = Vec::with_capacity(args.len());
            for a in args {
                eval_args.push(resolve_literal_or_param(a, parameters)?);
            }
            let val = eval_tsquery_constructor(&eval_args, &short).ok()?;
            return decode_query_node(&val);
        }
    }
    None
}

fn extract_tsvector_column(expr: &LogicalExpr, schema: &Schema) -> Option<String> {
    match expr {
        LogicalExpr::Column { name, .. } => schema.get_column(name).map(|c| c.name.clone()),
        LogicalExpr::ScalarFunction { fun, args } => {
            let short = fun.rsplit('.').next().unwrap_or(fun.as_str()).to_ascii_lowercase();
            if short == "to_tsvector" {
                let text_arg = args.last()?;
                extract_tsvector_column(text_arg, schema)
            } else {
                None
            }
        }
        LogicalExpr::Cast { expr, .. } => extract_tsvector_column(expr, schema),
        _ => None,
    }
}

fn eval_gin_expr(
    indexes: &HashMap<String, GinEntry>,
    names: &[String],
    expr: &LogicalExpr,
    schema: &Schema,
    parameters: &[Value],
) -> Option<HashSet<u64>> {
    let LogicalExpr::BinaryExpr { left, op, right } = expr else {
        return None;
    };

    if *op == BinaryOperator::And {
        return match (
            eval_gin_expr(indexes, names, left, schema, parameters),
            eval_gin_expr(indexes, names, right, schema, parameters),
        ) {
            (Some(mut a), Some(b)) => {
                a.retain(|id| b.contains(id));
                Some(a)
            }
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        };
    }

    match op {
        BinaryOperator::JsonContains => {
            let LogicalExpr::Column { name: col_raw, .. } = left.as_ref() else {
                return None;
            };
            let col_name = &schema.get_column(col_raw)?.name;
            let rhs_val = resolve_literal_or_param(right, parameters)?;
            let rhs_json = value_to_json(&rhs_val)?;
            let gin = names.iter().find_map(|n| match indexes.get(n) {
                Some(GinEntry::Jsonb(g)) if &g.column_name == col_name => Some(g),
                _ => None,
            })?;
            let mut keys = HashSet::new();
            let mut paths = Vec::new();
            let mut values = HashSet::new();
            gin.extract_keys_paths_values(&rhs_json, "", &mut keys, &mut paths, &mut values);
            if keys.is_empty() && values.is_empty() {
                return None;
            }
            let mut candidates: Option<HashSet<u64>> = None;
            for k in keys {
                let set: HashSet<u64> = gin.search_key(&k).unwrap_or_default().into_iter().collect();
                candidates = Some(match candidates {
                    Some(mut cur) => {
                        cur.retain(|id| set.contains(id));
                        cur
                    }
                    None => set,
                });
            }
            for vh in values {
                let set: HashSet<u64> = gin.value_index.get(&vh).cloned().unwrap_or_default();
                candidates = Some(match candidates {
                    Some(mut cur) => {
                        cur.retain(|id| set.contains(id));
                        cur
                    }
                    None => set,
                });
            }
            candidates
        }
        BinaryOperator::JsonExists => {
            let LogicalExpr::Column { name: col_raw, .. } = left.as_ref() else {
                return None;
            };
            let col_name = &schema.get_column(col_raw)?.name;
            let Value::String(key) = resolve_literal_or_param(right, parameters)? else {
                return None;
            };
            let gin = names.iter().find_map(|n| match indexes.get(n) {
                Some(GinEntry::Jsonb(g)) if &g.column_name == col_name => Some(g),
                _ => None,
            })?;
            Some(gin.search_key(&key).unwrap_or_default().into_iter().collect())
        }
        BinaryOperator::JsonExistsAny | BinaryOperator::JsonExistsAll => {
            let LogicalExpr::Column { name: col_raw, .. } = left.as_ref() else {
                return None;
            };
            let col_name = &schema.get_column(col_raw)?.name;
            let Value::Array(items) = resolve_literal_or_param(right, parameters)? else {
                return None;
            };
            let keys: Vec<String> = items
                .into_iter()
                .filter_map(|v| match v {
                    Value::String(s) => Some(s),
                    _ => None,
                })
                .collect();
            if keys.is_empty() {
                return match op {
                    BinaryOperator::JsonExistsAll => None,
                    _ => Some(HashSet::new()),
                };
            }
            let gin = names.iter().find_map(|n| match indexes.get(n) {
                Some(GinEntry::Jsonb(g)) if &g.column_name == col_name => Some(g),
                _ => None,
            })?;
            let ids = if *op == BinaryOperator::JsonExistsAny {
                gin.search_any_key(&keys).unwrap_or_default()
            } else {
                gin.search_all_keys(&keys).unwrap_or_default()
            };
            Some(ids.into_iter().collect())
        }
        BinaryOperator::TsMatch => {
            let (col_name, qnode) = match (
                extract_tsvector_column(left, schema),
                extract_tsvector_column(right, schema),
            ) {
                (Some(col), _) => (col, resolve_tsquery_expr(right, parameters)?),
                (None, Some(col)) => (col, resolve_tsquery_expr(left, parameters)?),
                (None, None) => return None,
            };
            let fts = names.iter().find_map(|n| match indexes.get(n) {
                Some(GinEntry::Fts(f)) if f.column_name == col_name => Some(f),
                _ => None,
            })?;
            fts.search_tsquery(&qnode)
        }
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_gin_index_creation() {
        let index = GinIndex::new("test_idx".to_string(), "test_table".to_string(), "data".to_string());

        assert_eq!(index.name, "test_idx");
        assert_eq!(index.total_keys, 0);
        assert_eq!(index.indexed_rows, 0);
    }

    #[test]
    fn test_gin_index_insert() {
        let mut index = GinIndex::new("test_idx".to_string(), "test_table".to_string(), "data".to_string());

        let json = json!({
            "name": "Alice",
            "age": 30,
            "tags": ["rust", "database"]
        });

        index.insert(1, &json).expect("Failed to insert");

        assert_eq!(index.indexed_rows, 1);
        assert!(index.total_keys >= 3); // name, age, tags
    }

    #[test]
    fn test_gin_index_key_search() {
        let mut index = GinIndex::new("test_idx".to_string(), "test_table".to_string(), "data".to_string());

        let json1 = json!({"name": "Alice", "city": "NYC"});
        let json2 = json!({"name": "Bob", "country": "USA"});

        index.insert(1, &json1).unwrap();
        index.insert(2, &json2).unwrap();

        // Search for "name" key - should find both
        let results = index.search_key("name").unwrap();
        assert_eq!(results.len(), 2);

        // Search for "city" key - should find only row 1
        let results = index.search_key("city").unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0], 1);
    }

    #[test]
    fn test_gin_index_any_key_search() {
        let mut index = GinIndex::new("test_idx".to_string(), "test_table".to_string(), "data".to_string());

        let json1 = json!({"name": "Alice", "city": "NYC"});
        let json2 = json!({"name": "Bob", "country": "USA"});

        index.insert(1, &json1).unwrap();
        index.insert(2, &json2).unwrap();

        // Search for any of ["city", "country"]
        let keys = vec!["city".to_string(), "country".to_string()];
        let results = index.search_any_key(&keys).unwrap();
        assert_eq!(results.len(), 2); // Both rows have at least one key
    }

    #[test]
    fn test_gin_index_all_keys_search() {
        let mut index = GinIndex::new("test_idx".to_string(), "test_table".to_string(), "data".to_string());

        let json1 = json!({"name": "Alice", "city": "NYC", "age": 30});
        let json2 = json!({"name": "Bob", "country": "USA"});

        index.insert(1, &json1).unwrap();
        index.insert(2, &json2).unwrap();

        // Search for all of ["name", "city"]
        let keys = vec!["name".to_string(), "city".to_string()];
        let results = index.search_all_keys(&keys).unwrap();
        assert_eq!(results.len(), 1); // Only row 1 has both
        assert_eq!(results[0], 1);
    }

    #[test]
    fn test_gin_index_delete() {
        let mut index = GinIndex::new("test_idx".to_string(), "test_table".to_string(), "data".to_string());

        let json = json!({"name": "Alice", "age": 30});

        index.insert(1, &json).unwrap();
        assert_eq!(index.indexed_rows, 1);

        index.delete(1, &json).unwrap();
        assert_eq!(index.indexed_rows, 0);
        assert_eq!(index.total_keys, 0);
    }

    #[test]
    fn test_gin_index_nested_json() {
        let mut index = GinIndex::new("test_idx".to_string(), "test_table".to_string(), "data".to_string());

        let json = json!({
            "user": {
                "name": "Alice",
                "address": {
                    "city": "NYC"
                }
            }
        });

        index.insert(1, &json).unwrap();

        // Should index all nested keys
        assert!(index.search_key("user").is_some());
        assert!(index.search_key("name").is_some());
        assert!(index.search_key("address").is_some());
        assert!(index.search_key("city").is_some());
    }
}
