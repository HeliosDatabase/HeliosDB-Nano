//! Per-transaction serializable read-set storage with deterministic memory bounds.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::predicate::ColBound;
use super::stats::SerializableStats;

/// Maximum predicates retained per table before collapsing that table to `Whole`.
pub const MAX_PREDS_PER_TABLE: usize = 256;

/// Maximum exact row IDs retained per table before marking its predicates non-exact.
pub const MAX_ROW_IDS_PER_TABLE: usize = 4_096;

/// Maximum row IDs returned by a single scan for its predicate record to be marked exact.
pub const MAX_EXACT_SCAN_ROWS: usize = 256;

/// Default per-transaction read-set byte budget (4 MiB).
pub const DEFAULT_READ_SET_LIMIT_BYTES: usize = 4 * 1024 * 1024;

/// Level + table identifier (`MAIN_LEVEL = 1`, else branch id).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableKey {
    pub level: u64,
    pub table: Arc<str>,
}

impl TableKey {
    pub fn new(level: u64, table: &str) -> Self {
        Self {
            level,
            table: Arc::from(table),
        }
    }
}

/// Kind of predicate dependency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredKind {
    Rows,
    Exists,
}

/// Single predicate read record.
#[derive(Debug, Clone, PartialEq)]
pub struct PredRead {
    pub kind: PredKind,
    pub bounds: Vec<ColBound>,
}

impl PredRead {
    pub fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.bounds.iter().map(ColBound::estimated_bytes).sum::<usize>()
    }
}

/// Read records accumulated for one `(level, table)`.
#[derive(Debug, Clone)]
pub enum TableReads {
    /// Plan depended on the table's schema only.
    Schema,
    /// Conjunction boxes plus optional exact row IDs.
    Preds {
        preds: Vec<PredRead>,
        rows: HashSet<u64>,
        all_exact: bool,
    },
    /// Whole-table read dependency.
    Whole,
}

impl TableReads {
    pub fn has_data_reads(&self) -> bool {
        !matches!(self, Self::Schema)
    }

    pub fn estimated_bytes(&self) -> usize {
        match self {
            Self::Schema | Self::Whole => std::mem::size_of::<Self>(),
            Self::Preds { preds, rows, .. } => {
                std::mem::size_of::<Self>()
                    + preds.iter().map(PredRead::estimated_bytes).sum::<usize>()
                    + rows.len().saturating_mul(std::mem::size_of::<u64>() * 2)
            }
        }
    }
}

/// All read records accumulated by one `SERIALIZABLE` transaction.
#[derive(Debug)]
pub struct TxnReads {
    pub tables: HashMap<TableKey, TableReads>,
    pub bytes: usize,
    /// Set when a read observed current storage rather than `snapshot_ts`
    /// (e.g., an `UPDATE`/`DELETE` target probe or a branch view).
    pub needs_validation: bool,
    limit_bytes: usize,
}

impl TxnReads {
    pub fn new(limit_bytes: usize) -> Self {
        Self {
            tables: HashMap::new(),
            bytes: 0,
            needs_validation: false,
            limit_bytes: limit_bytes.max(1024),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    pub fn record_schema(&mut self, key: TableKey) {
        if self.tables.contains_key(&key) {
            return;
        }
        let added = std::mem::size_of::<TableReads>() + key.table.len();
        self.tables.insert(key, TableReads::Schema);
        self.bytes = self.bytes.saturating_add(added);
    }

    pub fn record_whole(&mut self, key: TableKey, non_snapshot: bool) {
        if non_snapshot {
            self.needs_validation = true;
        }
        let old_bytes = self.tables.get(&key).map_or(0, TableReads::estimated_bytes);
        let new_bytes = std::mem::size_of::<TableReads>();
        self.tables.insert(key, TableReads::Whole);
        self.bytes = self.bytes.saturating_sub(old_bytes).saturating_add(new_bytes);
    }

    pub fn record_predicate(
        &mut self,
        key: TableKey,
        kind: PredKind,
        bounds: Vec<ColBound>,
        matched_rows: Option<&[u64]>,
        non_snapshot: bool,
        stats: &SerializableStats,
    ) {
        if non_snapshot {
            self.needs_validation = true;
        }
        if bounds.is_empty() {
            self.record_whole(key, non_snapshot);
            return;
        }

        let pred = PredRead { kind, bounds };
        let table_name_for_stats = Arc::clone(&key.table);

        let entry = self.tables.entry(key).or_insert(TableReads::Schema);
        let old_bytes = entry.estimated_bytes();

        match entry {
            TableReads::Whole => return,
            TableReads::Schema => {
                let mut rows = HashSet::new();
                let mut all_exact = false;
                if kind == PredKind::Rows {
                    if let Some(ids) = matched_rows {
                        if ids.len() <= MAX_EXACT_SCAN_ROWS {
                            rows.extend(ids.iter().copied());
                            all_exact = true;
                        }
                    }
                }
                *entry = TableReads::Preds {
                    preds: vec![pred],
                    rows,
                    all_exact,
                };
            }
            TableReads::Preds { preds, rows, all_exact } => {
                if preds.len() >= MAX_PREDS_PER_TABLE {
                    *entry = TableReads::Whole;
                    stats.note_collapse(&table_name_for_stats);
                } else {
                    if !preds.contains(&pred) {
                        preds.push(pred);
                    }
                    if kind == PredKind::Rows {
                        match matched_rows {
                            Some(ids) if ids.len() <= MAX_EXACT_SCAN_ROWS && *all_exact => {
                                if rows.len().saturating_add(ids.len()) > MAX_ROW_IDS_PER_TABLE {
                                    rows.clear();
                                    *all_exact = false;
                                } else {
                                    rows.extend(ids.iter().copied());
                                }
                            }
                            _ => {
                                *all_exact = false;
                            }
                        }
                    }
                }
            }
        }

        let new_bytes = entry.estimated_bytes();
        self.bytes = self.bytes.saturating_sub(old_bytes).saturating_add(new_bytes);
        self.enforce_byte_limit(stats);
    }

    fn enforce_byte_limit(&mut self, stats: &SerializableStats) {
        while self.bytes > self.limit_bytes {
            let candidate = self
                .tables
                .iter()
                .filter(|(_, r)| matches!(r, TableReads::Preds { .. }))
                .max_by_key(|(_, r)| r.estimated_bytes())
                .map(|(k, r)| (k.clone(), r.estimated_bytes()));
            let Some((key, old_size)) = candidate else {
                break;
            };
            stats.note_collapse(&key.table);
            self.tables.insert(key, TableReads::Whole);
            let new_size = std::mem::size_of::<TableReads>();
            self.bytes = self.bytes.saturating_sub(old_size).saturating_add(new_size);
        }
    }
}
