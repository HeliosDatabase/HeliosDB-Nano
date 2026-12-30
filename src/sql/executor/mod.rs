//! Volcano-model query executor
//!
//! This module implements a simple iterator-based query execution engine
//! using the Volcano model (also known as the iterator model or pipeline model).
//!
//! Each operator implements a simple interface:
//! - `next()` - returns the next tuple or None when exhausted
//!
//! Operators are composed into a tree that processes data one tuple at a time.

use crate::sql::LogicalPlan;
use crate::storage::StorageEngine;
use crate::{Error, Result, Schema, Tuple};
use std::sync::Arc;
use std::time::{Duration, Instant};

// Re-export submodules
pub mod aggregate;
pub mod ddl;
pub mod explain;
pub mod filter;
mod index_form_ddl;
mod index_form_scan;
pub mod join;
pub mod lock_rows;
pub(crate) mod outer_refs;
mod partition_limit;
pub mod phase3;
pub mod project;
pub mod scan;
pub mod set_ops;
pub mod topk;
pub mod window;

// Re-export operators for public API
pub use aggregate::{AggregateOperator, SortOperator};
pub use filter::FilterOperator;
pub use join::{HashJoinOperator, NestedLoopJoinOperator};
pub use project::{LimitOperator, ProjectOperator};
pub use scan::{GenerateSeriesOperator, MaterializedOperator, ScanOperator, UnnestOperator, VectorScanOperator};
pub use set_ops::{ExceptOperator, IntersectOperator, UnionOperator};
pub use topk::TopKOperator;
pub use window::WindowOperator;

type IntRangeBounds = (Option<(i64, bool)>, Option<(i64, bool)>);
type RecursiveBaseScanCacheMap = std::collections::HashMap<(String, Option<scan::ScanDecodeHint>), Arc<Vec<Tuple>>>;

enum RecSideCol {
    Base(usize),
    Cte(usize),
}

enum RecursiveEquiProj {
    Base(usize),
    Cte(usize),
    CteAddInt(usize, crate::Value),
}

struct RecursiveEquiStep {
    base_rows: Vec<Tuple>,
    base_index: std::collections::HashMap<i64, Vec<usize>>,
    cte_key_idx: usize,
    projections: Vec<RecursiveEquiProj>,
}

impl RecursiveEquiStep {
    fn project_row(&self, base: &Tuple, cte: &Tuple) -> Result<Option<Tuple>> {
        use crate::Value;
        let mut values = Vec::with_capacity(self.projections.len());
        for proj in &self.projections {
            match proj {
                RecursiveEquiProj::Base(idx) => {
                    let Some(v) = base.values.get(*idx) else {
                        return Ok(None);
                    };
                    values.push(v.clone());
                }
                RecursiveEquiProj::Cte(idx) => {
                    let Some(v) = cte.values.get(*idx) else {
                        return Ok(None);
                    };
                    values.push(v.clone());
                }
                RecursiveEquiProj::CteAddInt(idx, rhs) => {
                    let Some(lhs) = cte.values.get(*idx) else {
                        return Ok(None);
                    };
                    let sum = match (lhs, rhs) {
                        (Value::Null, _) | (_, Value::Null) => Value::Null,
                        (Value::Int4(a), Value::Int4(b)) => {
                            let res = i64::from(*a) + i64::from(*b);
                            i32::try_from(res).map_or(Value::Int8(res), Value::Int4)
                        }
                        (Value::Int8(a), Value::Int8(b)) => a
                            .checked_add(*b)
                            .map(Value::Int8)
                            .ok_or_else(|| Error::query_execution("integer overflow: BIGINT addition"))?,
                        (Value::Int4(a), Value::Int8(b)) => i64::from(*a)
                            .checked_add(*b)
                            .map(Value::Int8)
                            .ok_or_else(|| Error::query_execution("integer overflow: BIGINT addition"))?,
                        (Value::Int8(a), Value::Int4(b)) => a
                            .checked_add(i64::from(*b))
                            .map(Value::Int8)
                            .ok_or_else(|| Error::query_execution("integer overflow: BIGINT addition"))?,
                        (Value::Int2(a), Value::Int2(b)) => {
                            let res = i32::from(*a) + i32::from(*b);
                            i16::try_from(res).map_or(Value::Int4(res), Value::Int2)
                        }
                        (Value::Int2(a), Value::Int4(b)) | (Value::Int4(b), Value::Int2(a)) => {
                            let res = i64::from(*a) + i64::from(*b);
                            i32::try_from(res).map_or(Value::Int8(res), Value::Int4)
                        }
                        (Value::Int2(a), Value::Int8(b)) => i64::from(*a)
                            .checked_add(*b)
                            .map(Value::Int8)
                            .ok_or_else(|| Error::query_execution("integer overflow: BIGINT addition"))?,
                        (Value::Int8(a), Value::Int2(b)) => a
                            .checked_add(i64::from(*b))
                            .map(Value::Int8)
                            .ok_or_else(|| Error::query_execution("integer overflow: BIGINT addition"))?,
                        _ => return Ok(None),
                    };
                    values.push(sum);
                }
            }
        }
        Ok(Some(Tuple::new(values)))
    }
}

#[derive(Default)]
struct U64PassThruHasher(u64);

impl std::hash::Hasher for U64PassThruHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(b);
        }
    }
    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = i;
    }
}

enum SeenBucket {
    One(usize),
    Many(Vec<usize>),
}

struct RecursiveTupleDedup {
    buckets: std::collections::HashMap<u64, SeenBucket, std::hash::BuildHasherDefault<U64PassThruHasher>>,
}

impl RecursiveTupleDedup {
    fn new() -> Self {
        Self {
            buckets: std::collections::HashMap::with_hasher(
                std::hash::BuildHasherDefault::<U64PassThruHasher>::default(),
            ),
        }
    }

    #[inline]
    fn fx_mix(h: u64, word: u64) -> u64 {
        (h.rotate_left(5) ^ word).wrapping_mul(0x517c_c1b7_2722_0a95)
    }

    #[inline]
    fn fx_bytes(mut h: u64, bytes: &[u8]) -> u64 {
        h = Self::fx_mix(h, bytes.len() as u64);
        for chunk in bytes.chunks(8) {
            let mut buf = [0u8; 8];
            if let Some(dst) = buf.get_mut(..chunk.len()) {
                dst.copy_from_slice(chunk);
            }
            h = Self::fx_mix(h, u64::from_le_bytes(buf));
        }
        h
    }

    fn hash_value(mut h: u64, val: &crate::Value) -> u64 {
        use crate::Value;
        match val {
            Value::Null => Self::fx_mix(h, 0),
            Value::Boolean(b) => Self::fx_mix(Self::fx_mix(h, 1), u64::from(*b)),
            Value::Int2(i) => Self::fx_mix(Self::fx_mix(h, 2), i64::from(*i) as u64),
            Value::Int4(i) => Self::fx_mix(Self::fx_mix(h, 2), i64::from(*i) as u64),
            Value::Int8(i) => Self::fx_mix(Self::fx_mix(h, 2), *i as u64),
            Value::Float4(f) => {
                let f64_val = f64::from(*f);
                let bits = if f64_val == 0.0 {
                    0.0f64.to_bits()
                } else if f64_val.is_nan() {
                    0x7ff8_0000_0000_0000
                } else {
                    f64_val.to_bits()
                };
                Self::fx_mix(Self::fx_mix(h, 5), bits)
            }
            Value::Float8(f) => {
                let bits = if *f == 0.0 {
                    0.0f64.to_bits()
                } else if f.is_nan() {
                    0x7ff8_0000_0000_0000
                } else {
                    f.to_bits()
                };
                Self::fx_mix(Self::fx_mix(h, 5), bits)
            }
            Value::Numeric(s) => Self::fx_bytes(Self::fx_mix(h, 7), s.as_bytes()),
            Value::String(s) => Self::fx_bytes(Self::fx_mix(h, 8), s.as_bytes()),
            Value::Bytes(b) => Self::fx_bytes(Self::fx_mix(h, 9), b),
            Value::Uuid(u) => Self::fx_bytes(Self::fx_mix(h, 10), u.as_bytes()),
            Value::Timestamp(ts) => {
                Self::fx_mix(Self::fx_mix(h, 11), ts.timestamp_nanos_opt().unwrap_or_default() as u64)
            }
            Value::Date(d) => Self::fx_bytes(Self::fx_mix(h, 12), d.to_string().as_bytes()),
            Value::Time(t) => Self::fx_bytes(Self::fx_mix(h, 13), t.to_string().as_bytes()),
            Value::Interval(us) => Self::fx_mix(Self::fx_mix(h, 14), *us as u64),
            Value::Json(j) => Self::fx_bytes(Self::fx_mix(h, 15), j.to_string().as_bytes()),
            Value::Array(arr) => {
                h = Self::fx_mix(Self::fx_mix(h, 16), arr.len() as u64);
                for item in arr {
                    h = Self::hash_value(h, item);
                }
                h
            }
            Value::Vector(v) => {
                h = Self::fx_mix(Self::fx_mix(h, 17), v.len() as u64);
                for f in v {
                    let bits = if *f == 0.0 {
                        0.0f32.to_bits()
                    } else if f.is_nan() {
                        0x7fc0_0000
                    } else {
                        f.to_bits()
                    };
                    h = Self::fx_mix(h, u64::from(bits));
                }
                h
            }
            Value::DictRef { dict_id } => Self::fx_mix(Self::fx_mix(h, 18), u64::from(*dict_id)),
            Value::CasRef { hash } => Self::fx_bytes(Self::fx_mix(h, 19), hash),
            Value::ColumnarRef => Self::fx_mix(h, 20),
            Value::PgScalar(s) => Self::fx_bytes(Self::fx_mix(h, 21), s.0.to_pg_text().as_bytes()),
        }
    }

    fn hash_tuple(t: &Tuple) -> u64 {
        let mut h = t.values.len() as u64;
        for v in &t.values {
            h = Self::hash_value(h, v);
        }
        h
    }

    fn value_eq(a: &crate::Value, b: &crate::Value) -> bool {
        use crate::Value;
        match (a, b) {
            (Value::Float4(x), Value::Float4(y)) => (x.is_nan() && y.is_nan()) || x == y,
            (Value::Float8(x), Value::Float8(y)) => (x.is_nan() && y.is_nan()) || x == y,
            (Value::Float4(x), Value::Float8(y)) => {
                let xf = f64::from(*x);
                (xf.is_nan() && y.is_nan()) || xf == *y
            }
            (Value::Float8(x), Value::Float4(y)) => {
                let yf = f64::from(*y);
                (x.is_nan() && yf.is_nan()) || *x == yf
            }
            (Value::Int2(x), Value::Int2(y)) => x == y,
            (Value::Int2(x), Value::Int4(y)) => i32::from(*x) == *y,
            (Value::Int2(x), Value::Int8(y)) => i64::from(*x) == *y,
            (Value::Int4(x), Value::Int2(y)) => *x == i32::from(*y),
            (Value::Int4(x), Value::Int4(y)) => x == y,
            (Value::Int4(x), Value::Int8(y)) => i64::from(*x) == *y,
            (Value::Int8(x), Value::Int2(y)) => *x == i64::from(*y),
            (Value::Int8(x), Value::Int4(y)) => *x == i64::from(*y),
            (Value::Int8(x), Value::Int8(y)) => x == y,
            (Value::Array(x), Value::Array(y)) => {
                x.len() == y.len() && x.iter().zip(y.iter()).all(|(xi, yi)| Self::value_eq(xi, yi))
            }
            (Value::Vector(x), Value::Vector(y)) => {
                x.len() == y.len()
                    && x.iter()
                        .zip(y.iter())
                        .all(|(xi, yi)| (xi.is_nan() && yi.is_nan()) || xi == yi)
            }
            _ => std::mem::discriminant(a) == std::mem::discriminant(b) && a == b,
        }
    }

    fn tuple_eq(a: &Tuple, b: &Tuple) -> bool {
        a.values.len() == b.values.len() && a.values.iter().zip(&b.values).all(|(x, y)| Self::value_eq(x, y))
    }

    /// Returns `true` if `tuple` was not previously seen, registering `all_idx` (its index in `all_tuples`).
    fn insert(&mut self, all_tuples: &[Tuple], tuple: &Tuple, all_idx: usize) -> bool {
        let h = Self::hash_tuple(tuple);
        match self.buckets.entry(h) {
            std::collections::hash_map::Entry::Vacant(v) => {
                v.insert(SeenBucket::One(all_idx));
                true
            }
            std::collections::hash_map::Entry::Occupied(mut o) => match o.get_mut() {
                SeenBucket::One(existing_idx) => {
                    if all_tuples
                        .get(*existing_idx)
                        .is_some_and(|existing| Self::tuple_eq(existing, tuple))
                    {
                        false
                    } else {
                        let prev = *existing_idx;
                        *o.into_mut() = SeenBucket::Many(vec![prev, all_idx]);
                        true
                    }
                }
                SeenBucket::Many(indices) => {
                    if indices.iter().any(|&idx| {
                        all_tuples
                            .get(idx)
                            .is_some_and(|existing| Self::tuple_eq(existing, tuple))
                    }) {
                        false
                    } else {
                        indices.push(all_idx);
                        true
                    }
                }
            },
        }
    }
}

/// Create a schema for COUNT(*) fast path results (single Int8 column).
fn count_star_schema() -> Arc<Schema> {
    Arc::new(Schema {
        columns: vec![crate::Column {
            name: "agg_0".to_string(),
            data_type: crate::DataType::Int8,
            nullable: false,
            primary_key: false,
            source_table: None,
            source_table_name: None,
            default_expr: None,
            unique: false,
            storage_mode: crate::ColumnStorageMode::Default,
        }],
    })
}

/// DualScan operator for SELECT without FROM
///
/// Returns a single row with no columns, used as input for
/// expression evaluation in queries like `SELECT 1+1`.
pub struct DualScanOperator {
    /// Whether we've returned the single row yet
    exhausted: bool,
}

impl DualScanOperator {
    /// Create a new DualScan operator
    pub fn new() -> Self {
        Self { exhausted: false }
    }
}

impl Default for DualScanOperator {
    fn default() -> Self {
        Self::new()
    }
}

impl PhysicalOperator for DualScanOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        if self.exhausted {
            Ok(None)
        } else {
            self.exhausted = true;
            // Return a single empty tuple (no columns)
            Ok(Some(Tuple::new(vec![])))
        }
    }

    fn schema(&self) -> Arc<Schema> {
        Arc::new(Schema { columns: vec![] })
    }
}

pub(super) fn collect_simple_expr_cols(
    expr: &crate::sql::LogicalExpr,
    schema: &crate::Schema,
    out: &mut Vec<usize>,
) -> bool {
    use crate::sql::LogicalExpr as E;
    match expr {
        E::Column { table, name } => {
            let Some(idx) = schema
                .get_qualified_column_index(table.as_deref(), name)
                .or_else(|| schema.get_column_index(name))
            else {
                return false;
            };
            out.push(idx);
            true
        }
        E::BoundColumn { index, .. } => {
            if *index >= schema.columns.len() {
                return false;
            }
            out.push(*index);
            true
        }
        E::Literal(_) | E::Parameter { .. } => true,
        E::BinaryExpr { left, right, .. } => {
            collect_simple_expr_cols(left, schema, out) && collect_simple_expr_cols(right, schema, out)
        }
        E::UnaryExpr { expr: inner, .. } | E::IsNull { expr: inner, .. } | E::Cast { expr: inner, .. } => {
            collect_simple_expr_cols(inner, schema, out)
        }
        E::ScalarFunction { args, .. } => args.iter().all(|a| collect_simple_expr_cols(a, schema, out)),
        E::Case {
            expr: base,
            when_then,
            else_result,
        } => {
            base.as_ref().is_none_or(|b| collect_simple_expr_cols(b, schema, out))
                && when_then
                    .iter()
                    .all(|(w, t)| collect_simple_expr_cols(w, schema, out) && collect_simple_expr_cols(t, schema, out))
                && else_result
                    .as_ref()
                    .is_none_or(|e| collect_simple_expr_cols(e, schema, out))
        }
        E::Between {
            expr: val, low, high, ..
        } => {
            collect_simple_expr_cols(val, schema, out)
                && collect_simple_expr_cols(low, schema, out)
                && collect_simple_expr_cols(high, schema, out)
        }
        E::InList { expr: val, list, .. } => {
            collect_simple_expr_cols(val, schema, out)
                && list.iter().all(|item| collect_simple_expr_cols(item, schema, out))
        }
        _ => false,
    }
}

/// THE one rule for turning a SQL literal into an ART index probe key for a
/// column of declared type `col_type`.
///
/// Necessary because the planner emits `Value::String(...)` for any quoted
/// literal regardless of the comparison column's type, while
/// `ArtIndexManager::encode_value_into` (`src/storage/art_manager.rs`)
/// encodes each `Value` variant byte-exactly: a `Value::Uuid` is 16 raw bytes
/// but the same UUID as `Value::String` is 36 UTF-8 bytes, a `Value::Timestamp`
/// is its RFC 3339 rendering but `'2024-01-15 10:30:00'` is not, and so on.
/// Without this coercion `WHERE id = '<uuid>'` against a UUID PK misses every
/// row.
///
/// # `None` means "do not probe the index" — it never means "no such row"
///
/// GH#15: an uncoercible literal (`WHERE uuid_pk = 'not-a-uuid'`,
/// `WHERE int_pk = 'abc'`, an out-of-range integer for the column's width) has
/// **no** valid encoding for this column, so any probe key built from it is a
/// guaranteed miss. Callers that use the result as a point lookup MUST treat
/// `None` as "fall back to a full scan + predicate evaluation", not as "the row
/// is absent". Callers that use it as a pushdown MUST decline the pushdown.
/// Turning `None` into an empty row set is exactly the defect that made
/// `UPDATE … WHERE id = '<uuid>'` report `UPDATE 0` while `SELECT` with the
/// same predicate returned the row.
///
/// Conversely `Some(v)` is only ever a *pre-filter*: every point-lookup caller
/// re-evaluates the real predicate against the fetched row, and the coercions
/// below are a subset of the cross-type comparisons
/// `Evaluator::compare_values` already performs, so an over-eager coercion can
/// never widen what a statement matches.
///
/// # Every caller, read path and write path
///
/// There is no second copy of this rule. Both the probe a statement *writes*
/// through and the probe it *reads* through resolve here, because a drift
/// between them is precisely the divergence that produced the GH#15 write loss
/// (`UPDATE … WHERE id = '<uuid>'` reporting `UPDATE 0` while the identical
/// `SELECT` returned the row).
///
/// * `src/lib.rs` `fast_string_literal_value` — text-family fast SELECT
/// * `src/lib.rs` `fast_parse_pk_probe_value` — text-family fast PK probe
/// * `src/lib.rs` `pk_write_candidates` — UPDATE/DELETE primary-key candidates
/// * `src/sql/executor/mod.rs` `pk_in_list_value` — `pk IN (…)` pushdown
/// * `src/storage/engine.rs` `coerce_pk_value` — `get_row_by_pk`
/// * `src/sql/executor/scan.rs` — the READ path: `equality_lookup_from_sides`,
///   `indexed_in_list_lookup` and the `try_index_range_scan` bounds. These used
///   to run a private near-clone (`coerce_index_lookup_value`); it was deleted
///   and pointed here. `src/sql/executor/explain.rs` reaches the same rule
///   through those functions, purely to label the plan.
///
/// A change here changes all of them. That is the point — the
/// `#[cfg(test)] mod probe_coercion_tests` matrix below pins the answer for
/// every `DataType`, so an edit that was only meant for one caller fails a test
/// instead of silently splitting the rule in two again.
///
/// # The one deliberate difference from the deleted scan.rs clone
///
/// `Numeric` here also accepts `Int2/Int4/Int8` (→ `Value::Numeric("6")`); the
/// scan.rs clone declined them. `get_row_by_pk` has no scan to fall back to, so
/// without that arm `UPDATE`/`DELETE` by a DECIMAL PK matched 0 rows. On the
/// read side the same arm is a *narrowing* — `WHERE numeric_pk = 6` now builds
/// the key `"6"`, which misses a row stored as `6.00` — so `try_index_lookup_for_scan`
/// and `try_index_in_list_for_scan` decline the fast path on a NUMERIC probe
/// MISS and fall back to the filtered scan. `None` therefore still means the
/// same thing on both sides ("do not probe"); it is a NUMERIC *miss*, not
/// `None`, that the read path treats specially.
pub(crate) fn coerce_literal_to_column_type(v: crate::Value, col_type: &crate::DataType) -> Option<crate::Value> {
    use crate::{DataType, Value};

    // NULL never equals anything (SQL three-valued logic); pass it through so
    // the caller's predicate re-evaluation produces the NULL/false it should.
    if matches!(v, Value::Null) {
        return Some(Value::Null);
    }

    match col_type {
        DataType::Boolean => match v {
            Value::Boolean(_) => Some(v),
            // A text that is no boolean has no key, and must not become FALSE:
            // the literal fast paths store what this answers.
            Value::String(ref s) => crate::bool_text::read(s).map(Value::Boolean),
            _ => None,
        },
        DataType::Int2 => probe_value_to_i64(&v)
            .and_then(|raw| i16::try_from(raw).ok())
            .map(Value::Int2),
        DataType::Int4 => probe_value_to_i64(&v)
            .and_then(|raw| i32::try_from(raw).ok())
            .map(Value::Int4),
        DataType::Int8 => probe_value_to_i64(&v).map(Value::Int8),
        DataType::Float4 => probe_value_to_f64(&v).map(|raw| Value::Float4(raw as f32)),
        DataType::Float8 => probe_value_to_f64(&v).map(Value::Float8),
        // A NUMERIC column stores its value as a decimal *string*, so the ART
        // key is the UTF-8 of that string: the integer literal `6` must become
        // Numeric("6") (INSERT cast it the same way) and a quoted literal
        // (`= 'NaN'` / `= '5.5'`) must be canonicalised the same way too.
        DataType::Numeric => match v {
            Value::Numeric(_) => Some(v),
            Value::Int2(ref n) => Some(Value::Numeric(n.to_string())),
            Value::Int4(ref n) => Some(Value::Numeric(n.to_string())),
            Value::Int8(ref n) => Some(Value::Numeric(n.to_string())),
            Value::String(ref s) => crate::sql::numeric_special::parse_numeric_text(s).map(Value::Numeric),
            _ => None,
        },
        DataType::Text | DataType::Varchar(_) | DataType::Char(_) => match v {
            Value::String(_) => Some(v),
            _ => None,
        },
        DataType::Uuid => match v {
            Value::Uuid(_) => Some(v),
            Value::String(ref s) => uuid::Uuid::parse_str(s).ok().map(Value::Uuid),
            // Binary-format wire parameter with no declared OID arrives as raw
            // bytes; a 16-byte payload is the UUID itself.
            Value::Bytes(ref b) => uuid::Uuid::from_slice(b).ok().map(Value::Uuid),
            _ => None,
        },
        DataType::Date => match v {
            Value::Date(_) => Some(v),
            Value::Timestamp(ref ts) => Some(Value::Date(ts.date_naive())),
            Value::String(ref s) => probe_parse_date(s).map(Value::Date),
            _ => None,
        },
        DataType::Timestamp | DataType::Timestamptz => match v {
            Value::Timestamp(_) => Some(v),
            Value::Date(ref d) => d
                .and_hms_opt(0, 0, 0)
                .map(|ts| Value::Timestamp(chrono::DateTime::from_naive_utc_and_offset(ts, chrono::Utc))),
            Value::String(ref s) => probe_parse_timestamp(s).map(Value::Timestamp),
            _ => None,
        },
        DataType::Time => match v {
            Value::Time(_) => Some(v),
            Value::String(ref s) => chrono::NaiveTime::parse_from_str(s, "%H:%M:%S%.f")
                .ok()
                .map(Value::Time),
            _ => None,
        },
        // BYTEA keys are raw bytes; the text spelling `'\x0102'` is NOT the
        // same key and `Evaluator::compare_values` has no Bytes↔String arm, so
        // declining here (→ scan) keeps the write path bug-for-bug identical to
        // the read path instead of inventing a match the predicate would reject.
        DataType::Bytea => matches!(v, Value::Bytes(_)).then_some(v),
        DataType::Interval => matches!(v, Value::Interval(_)).then_some(v),
        DataType::Json | DataType::Jsonb => matches!(v, Value::Json(_)).then_some(v),
        DataType::Vector(_) => matches!(v, Value::Vector(_)).then_some(v),
        // HDB-002: stored as the JSON token array, same as json/jsonb above.
        DataType::TsVector | DataType::TsQuery => matches!(v, Value::Json(_)).then_some(v),
        DataType::Array(_) => matches!(v, Value::Array(_)).then_some(v),
        dt => match v {
            Value::PgScalar(ref sc) if sc.0.data_type() == *dt => Some(v),
            Value::String(ref s) if dt.is_pg_scalar_type() => crate::pg_scalar::PgScalar::parse_for_data_type(dt, s)
                .ok()
                .map(|sc| Value::PgScalar(crate::pg_scalar::SharedPgScalar::new(sc))),
            _ => None,
        },
    }
}

fn probe_value_to_i64(value: &crate::Value) -> Option<i64> {
    use crate::Value;
    match value {
        Value::Int2(v) => Some(i64::from(*v)),
        Value::Int4(v) => Some(i64::from(*v)),
        Value::Int8(v) => Some(*v),
        Value::String(v) => v.parse::<i64>().ok(),
        _ => None,
    }
}

fn probe_value_to_f64(value: &crate::Value) -> Option<f64> {
    use crate::Value;
    match value {
        Value::Int2(v) => Some(f64::from(*v)),
        Value::Int4(v) => Some(f64::from(*v)),
        Value::Int8(v) => Some(*v as f64),
        Value::Float4(v) => Some(f64::from(*v)),
        Value::Float8(v) => Some(*v),
        Value::String(v) => v.parse::<f64>().ok(),
        _ => None,
    }
}

/// Accepts the same timestamp spellings as `Evaluator::parse_timestamp_string`,
/// so a literal the predicate can compare is also a literal we can probe with.
fn probe_parse_timestamp(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    if let Ok(ts) = chrono::DateTime::parse_from_rfc3339(value) {
        return Some(ts.with_timezone(&chrono::Utc));
    }
    if let Ok(ts) = chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f") {
        return Some(chrono::DateTime::from_naive_utc_and_offset(ts, chrono::Utc));
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        return date
            .and_hms_opt(0, 0, 0)
            .map(|ts| chrono::DateTime::from_naive_utc_and_offset(ts, chrono::Utc));
    }
    None
}

fn probe_parse_date(value: &str) -> Option<chrono::NaiveDate> {
    chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .ok()
        .or_else(|| probe_parse_timestamp(value).map(|ts| ts.date_naive()))
}

/// Drift tripwire for [`coerce_literal_to_column_type`].
///
/// `src/sql/executor/scan.rs` used to carry a private near-clone of this rule
/// (`coerce_index_lookup_value` + four helpers) for the READ path, while the
/// canonical copy served the WRITE path. They agreed when the clone was made,
/// nothing kept them agreeing, and a read/write divergence in exactly this
/// function is what produced the GH#15 silent write loss. The clone is gone; the
/// expectation table below is the pre-collapse scan.rs answer, so a future edit
/// intended for one caller fails here instead of silently splitting the rule.
///
/// The single deliberate difference — `Numeric` from an integer literal — is
/// marked inline.
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod probe_coercion_tests {
    use super::coerce_literal_to_column_type;
    use crate::{DataType, Value};

    fn ts(text: &str) -> chrono::DateTime<chrono::Utc> {
        let naive = chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").expect("test timestamp");
        chrono::DateTime::from_naive_utc_and_offset(naive, chrono::Utc)
    }

    fn date(text: &str) -> chrono::NaiveDate {
        chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").expect("test date")
    }

    fn sample_uuid() -> uuid::Uuid {
        uuid::Uuid::parse_str("11111111-2222-3333-4444-555555555555").expect("test uuid")
    }

    /// One row per (literal, declared type) pair the probe paths can see, with
    /// the exact `Option<Value>` both the read and the write path must produce.
    #[test]
    fn probe_coercion_matrix_is_the_one_rule() {
        let uu = sample_uuid();
        let cases: Vec<(Value, DataType, Option<Value>)> = vec![
            // NULL passes through for every type — the caller's predicate
            // re-evaluation produces the NULL/false that SQL requires.
            (Value::Null, DataType::Int4, Some(Value::Null)),
            (Value::Null, DataType::Uuid, Some(Value::Null)),
            // Booleans
            (Value::Boolean(true), DataType::Boolean, Some(Value::Boolean(true))),
            (
                Value::String("true".to_string()),
                DataType::Boolean,
                Some(Value::Boolean(true)),
            ),
            (
                Value::String("Y".to_string()),
                DataType::Boolean,
                Some(Value::Boolean(true)),
            ),
            (
                Value::String("off".to_string()),
                DataType::Boolean,
                Some(Value::Boolean(false)),
            ),
            (Value::String("nope".to_string()), DataType::Boolean, None),
            (Value::Int4(1), DataType::Boolean, None),
            // Integers, including width narrowing and its overflow refusal.
            (Value::Int4(7), DataType::Int8, Some(Value::Int8(7))),
            (Value::String("7".to_string()), DataType::Int4, Some(Value::Int4(7))),
            (Value::Int8(7), DataType::Int2, Some(Value::Int2(7))),
            (Value::Int8(70_000), DataType::Int2, None),
            (Value::String("abc".to_string()), DataType::Int4, None),
            (Value::Float8(1.5), DataType::Int4, None),
            // Floats
            (Value::Int4(2), DataType::Float8, Some(Value::Float8(2.0))),
            (
                Value::String("2.5".to_string()),
                DataType::Float4,
                Some(Value::Float4(2.5)),
            ),
            (Value::String("x".to_string()), DataType::Float8, None),
            // Text family: only a real string is a valid key.
            (
                Value::String("hi".to_string()),
                DataType::Text,
                Some(Value::String("hi".to_string())),
            ),
            (
                Value::String("hi".to_string()),
                DataType::Varchar(Some(10)),
                Some(Value::String("hi".to_string())),
            ),
            (
                Value::String("hi".to_string()),
                DataType::Char(2),
                Some(Value::String("hi".to_string())),
            ),
            (Value::Int4(5), DataType::Text, None),
            // UUID — the GH#15 literal shape, plus the binary-parameter shape.
            (
                Value::String("11111111-2222-3333-4444-555555555555".to_string()),
                DataType::Uuid,
                Some(Value::Uuid(uu)),
            ),
            (Value::Uuid(uu), DataType::Uuid, Some(Value::Uuid(uu))),
            (
                Value::Bytes(uu.as_bytes().to_vec()),
                DataType::Uuid,
                Some(Value::Uuid(uu)),
            ),
            (Value::String("not-a-uuid".to_string()), DataType::Uuid, None),
            // DATE / TIMESTAMP: the spellings a client actually writes.
            (
                Value::String("2024-01-15".to_string()),
                DataType::Date,
                Some(Value::Date(date("2024-01-15"))),
            ),
            (
                Value::Timestamp(ts("2024-01-15 10:30:00")),
                DataType::Date,
                Some(Value::Date(date("2024-01-15"))),
            ),
            (
                Value::String("2024-01-15 10:30:00".to_string()),
                DataType::Timestamp,
                Some(Value::Timestamp(ts("2024-01-15 10:30:00"))),
            ),
            (
                Value::String("2024-01-15T10:30:00+00:00".to_string()),
                DataType::Timestamptz,
                Some(Value::Timestamp(ts("2024-01-15 10:30:00"))),
            ),
            (
                Value::Date(date("2024-01-15")),
                DataType::Timestamp,
                Some(Value::Timestamp(ts("2024-01-15 00:00:00"))),
            ),
            (Value::String("15/01/2024".to_string()), DataType::Date, None),
            // TIME
            (
                Value::String("10:30:00".to_string()),
                DataType::Time,
                Some(Value::Time(
                    chrono::NaiveTime::parse_from_str("10:30:00", "%H:%M:%S").expect("test time"),
                )),
            ),
            (Value::String("10:30".to_string()), DataType::Time, None),
            // NUMERIC. `Value::Numeric` and a quoted literal are the pre-collapse
            // answers. The integer rows are THE ONE DELIBERATE CHANGE: scan.rs's
            // clone returned `None` here (decline → scan); the canonical rule
            // coerces, because `get_row_by_pk` has no scan to fall back to.
            // `try_index_lookup_for_scan` compensates on the read side by
            // declining the fast path when a NUMERIC probe MISSES.
            (
                Value::Numeric("6.00".to_string()),
                DataType::Numeric,
                Some(Value::Numeric("6.00".to_string())),
            ),
            (
                Value::String("5.50".to_string()),
                DataType::Numeric,
                Some(Value::Numeric("5.50".to_string())),
            ),
            // ↓ deliberate change vs the deleted clone (was None)
            (Value::Int4(6), DataType::Numeric, Some(Value::Numeric("6".to_string()))),
            (Value::Int8(6), DataType::Numeric, Some(Value::Numeric("6".to_string()))),
            (Value::Int2(6), DataType::Numeric, Some(Value::Numeric("6".to_string()))),
            (Value::String("abc".to_string()), DataType::Numeric, None),
            // BYTEA: the text spelling is NOT the same key, and the evaluator has
            // no Bytes↔String comparison, so decline rather than invent a match.
            (
                Value::Bytes(vec![1, 2]),
                DataType::Bytea,
                Some(Value::Bytes(vec![1, 2])),
            ),
            (Value::String("\\x0102".to_string()), DataType::Bytea, None),
            // INTERVAL / JSON / VECTOR / ARRAY: native value only.
            (Value::Interval(5), DataType::Interval, Some(Value::Interval(5))),
            (Value::Int4(5), DataType::Interval, None),
            (
                Value::Json("{\"a\":1}".to_string()),
                DataType::Json,
                Some(Value::Json("{\"a\":1}".to_string())),
            ),
            (
                Value::Json("{\"a\":1}".to_string()),
                DataType::Jsonb,
                Some(Value::Json("{\"a\":1}".to_string())),
            ),
            (Value::String("{\"a\":1}".to_string()), DataType::Jsonb, None),
            (
                Value::Vector(vec![1.0, 2.0]),
                DataType::Vector(2),
                Some(Value::Vector(vec![1.0, 2.0])),
            ),
            (Value::String("[1,2]".to_string()), DataType::Vector(2), None),
            (
                Value::Array(vec![Value::Int4(1)]),
                DataType::Array(Box::new(DataType::Int4)),
                Some(Value::Array(vec![Value::Int4(1)])),
            ),
            (
                Value::String("{1}".to_string()),
                DataType::Array(Box::new(DataType::Int4)),
                None,
            ),
        ];

        for (input, col_type, expected) in cases {
            let actual = coerce_literal_to_column_type(input.clone(), &col_type);
            assert_eq!(
                actual, expected,
                "coerce_literal_to_column_type({input:?}, {col_type:?}) drifted: got {actual:?}, expected {expected:?}"
            );
        }
    }

    /// `None` is "decline the probe", never "no such row". Pinned as a sentence
    /// so the contract survives a refactor that only reads the code.
    #[test]
    fn uncoercible_literal_declines_rather_than_returning_a_wrong_key() {
        assert_eq!(
            coerce_literal_to_column_type(Value::String("not-a-uuid".to_string()), &DataType::Uuid),
            None
        );
        assert_eq!(
            coerce_literal_to_column_type(Value::String("9999999999999999999999".to_string()), &DataType::Int4),
            None
        );
    }
}

/// StatusMessage operator for DDL operations
///
/// Returns a single row with a status message, used for DDL operations
/// like CREATE FUNCTION, DROP PROCEDURE, etc.
pub struct StatusMessageOperator {
    message: String,
    exhausted: bool,
}

impl StatusMessageOperator {
    /// Create a new StatusMessage operator
    pub fn new(message: String) -> Self {
        Self {
            message,
            exhausted: false,
        }
    }
}

impl PhysicalOperator for StatusMessageOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        if self.exhausted {
            Ok(None)
        } else {
            self.exhausted = true;
            // Return a single tuple with the message
            Ok(Some(Tuple::new(vec![crate::Value::String(self.message.clone())])))
        }
    }

    fn schema(&self) -> Arc<Schema> {
        Arc::new(Schema {
            columns: vec![crate::Column {
                name: "result".to_string(),
                data_type: crate::DataType::Text,
                nullable: false,
                primary_key: false,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            }],
        })
    }
}

/// Query timeout context
///
/// Tracks query execution time and enforces timeout limits.
/// Shared across all operators in a query execution tree.
#[derive(Clone)]
pub struct TimeoutContext {
    /// Query start time
    start_time: Instant,
    /// Timeout duration (None for unlimited)
    timeout: Option<Duration>,
    /// Number of rows processed since last timeout check
    /// Used to amortize the cost of checking elapsed time
    rows_since_check: Arc<std::sync::atomic::AtomicUsize>,
}

impl TimeoutContext {
    /// Create a new timeout context
    pub fn new(timeout_ms: Option<u64>) -> Self {
        Self {
            start_time: Instant::now(),
            timeout: timeout_ms.map(Duration::from_millis),
            rows_since_check: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    /// Check if query has exceeded timeout
    ///
    /// This check is optimized to only examine the clock every N rows
    /// to minimize performance overhead. Returns an error if timeout exceeded.
    pub fn check_timeout(&self) -> Result<()> {
        const CANCEL_CHECK_INTERVAL: usize = 256;
        let count = self.rows_since_check.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if count % CANCEL_CHECK_INTERVAL == 0 {
            Self::check_abort()?;
        }

        // Skip check if no timeout is set
        let timeout = match self.timeout {
            Some(t) => t,
            None => return Ok(()),
        };

        // Only check time every 1000 rows to minimize overhead
        // This amortizes the cost of Instant::now() across many rows
        const CHECK_INTERVAL: usize = 1000;
        if count % CHECK_INTERVAL != 0 {
            return Ok(());
        }

        // Check if elapsed time exceeds timeout
        let elapsed = self.start_time.elapsed();
        if elapsed > timeout {
            return Err(Error::query_timeout(format!(
                "Query exceeded timeout limit of {}ms (elapsed: {}ms)",
                timeout.as_millis(),
                elapsed.as_millis()
            )));
        }

        Ok(())
    }

    /// Check termination, user cancel, and role statement timeout unconditionally.
    fn check_abort() -> Result<()> {
        if let Some(scoped) = crate::session_scoped_state_tls() {
            if scoped.is_terminated() {
                let _ = crate::session_take_cancel_request();
                return Err(Error::query_execution(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE));
            }
        }
        if crate::session_take_cancel_request() {
            return Err(Error::query_cancelled("canceling statement due to user request"));
        }
        crate::session::role_limits::check_role_statement_timeout()
    }

    /// Unconditional deadline/cancel check used while briefly waiting for partition moves (RS-2(b)).
    fn check_deadline(&self) -> Result<()> {
        Self::check_abort()?;
        if let Some(timeout) = self.timeout {
            let elapsed = self.start_time.elapsed();
            if elapsed >= timeout {
                return Err(Error::query_timeout(format!(
                    "Query exceeded timeout limit of {}ms (elapsed: {}ms)",
                    timeout.as_millis(),
                    elapsed.as_millis()
                )));
            }
        }
        Ok(())
    }

    /// Get elapsed time since query start
    pub fn elapsed(&self) -> Duration {
        self.start_time.elapsed()
    }
}

/// Physical execution operator
///
/// Each operator produces tuples on demand via the `next()` method.
/// This is the core of the Volcano model.
pub trait PhysicalOperator {
    /// Get the next tuple from this operator
    ///
    /// Returns `Ok(Some(tuple))` if a tuple is available,
    /// `Ok(None)` if the operator is exhausted,
    /// `Err(error)` if an error occurs.
    fn next(&mut self) -> Result<Option<Tuple>>;

    /// Get the output schema of this operator
    fn schema(&self) -> Arc<Schema>;
}

/// Materialized CTE data
#[derive(Clone)]
pub struct CteData {
    /// CTE name
    pub name: String,
    /// Materialized tuples, `Arc`-shared so each CTE reference serves the
    /// same materialization instead of deep-cloning it (R3.5 item 5)
    pub tuples: Arc<Vec<Tuple>>,
    /// Schema of the CTE
    pub schema: Arc<Schema>,
}

struct DirectTopKProjectSpec {
    table_name: String,
    scan_schema: Arc<Schema>,
    output_schema: Arc<Schema>,
    output_columns: Vec<usize>,
    sort_columns: Vec<usize>,
}

fn direct_expr_column_index(schema: &Schema, expr: &crate::sql::LogicalExpr) -> Option<usize> {
    match expr {
        crate::sql::LogicalExpr::Column { table, name } => schema
            .get_qualified_column_index(table.as_deref(), name)
            .or_else(|| schema.get_column_index(name)),
        _ => None,
    }
}

/// Coerce a resolved constant `Value` into a query vector for kNN search.
///
/// Accepts the same shapes the vector-distance evaluator does:
///   * `Value::Vector` — already a vector
///   * `Value::Array` of numerics — e.g. an array literal bound as a param
///   * `Value::String` in pgvector `[1,2,3]` text form
///
/// Returns `None` for anything that isn't vector-shaped so the caller falls
/// back to the brute-force scan rather than mis-answering the query.
fn value_to_query_vector(value: &crate::Value) -> Option<Vec<f32>> {
    use crate::Value;
    match value {
        Value::Vector(v) => Some(v.clone()),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(value_to_f32(item)?);
            }
            Some(out)
        }
        // Same parser as the evaluator, so the HNSW fast path and the
        // brute-force fallback agree about what is a vector literal — before
        // this, `{…}` was declined here (silently handing the query to a full
        // scan) AND rejected there.
        Value::String(s) => crate::types::parse_vector_text(s),
        _ => None,
    }
}

fn value_to_f32(value: &crate::Value) -> Option<f32> {
    use crate::Value;
    match value {
        Value::Float4(f) => Some(*f),
        Value::Float8(f) => Some(*f as f32),
        Value::Int2(i) => Some(*i as f32),
        Value::Int4(i) => Some(*i as f32),
        Value::Int8(i) => Some(*i as f32),
        Value::Numeric(s) | Value::String(s) => s.trim().parse::<f32>().ok(),
        _ => None,
    }
}

fn resolve_sort_columns_to_base(
    sort_exprs: &[crate::sql::LogicalExpr],
    output_schema: &Schema,
    output_columns: &[usize],
) -> Option<Vec<usize>> {
    let mut sort_columns = Vec::with_capacity(sort_exprs.len());
    for expr in sort_exprs {
        let output_idx = direct_expr_column_index(output_schema, expr)?;
        sort_columns.push(*output_columns.get(output_idx)?);
    }
    Some(sort_columns)
}

/// R4.4: detection result for the ordered-index top-k fast path
/// (`ORDER BY indexed_col ASC LIMIT k` → ordered index iteration, no sort).
/// Produced by [`Executor::index_ordered_topk_detect`] without executing
/// anything; consumed by the executor fast path (which then iterates) and by
/// the EXPLAIN annotator (display only).
pub(super) struct OrderedTopkSpec<'p> {
    table_name: &'p String,
    alias: &'p Option<String>,
    schema: &'p Arc<Schema>,
    projection: &'p Option<Vec<usize>>,
    /// Raw (unmaterialized) scan predicate, re-applied residually at
    /// execution time after subquery materialization.
    predicate: Option<&'p crate::sql::LogicalExpr>,
    /// `Project(Sort(..))` wrapper parameters to re-wrap around the output.
    #[allow(clippy::type_complexity)]
    project_wrap: Option<(
        Vec<crate::sql::LogicalExpr>,
        Vec<String>,
        bool,
        Option<Vec<crate::sql::LogicalExpr>>,
    )>,
    /// Sort column's index in the scan schema.
    col_idx: usize,
    pub(super) column_name: String,
    pub(super) index_name: String,
    /// Total index entries (== table row count, per the completeness gate).
    entry_count: u64,
    /// True when `ORDER BY` is ascending (`false` for backward `DESC` scan).
    pub(super) ascending: bool,
    /// True when NULLs come last (`[IsNull(col), col]` ASC, or `DESC NULLS LAST`).
    nulls_last: bool,
    /// Encoded iteration bounds from a range predicate on the sort column.
    lower: Option<(Vec<u8>, bool)>,
    upper: Option<(Vec<u8>, bool)>,
}

impl OrderedTopkSpec<'_> {
    /// Table the ordered iteration scans (for EXPLAIN display).
    pub(super) fn table_name(&self) -> &str {
        self.table_name
    }
}

/// The most rows of a join that a statement which reads a snapshot keeps to have used the
/// indexes for it ([`Executor::part_operator`]). With more the indexes gain little.
const MOST_JOINED_ROWS_KEPT: usize = 10_000;

/// Query executor
///
/// Converts logical plans into physical operators and executes them.
pub struct Executor<'a> {
    /// Storage engine reference
    storage: Option<&'a StorageEngine>,
    /// Timeout context for query execution
    timeout_ctx: Option<TimeoutContext>,
    /// Query parameters for parameterized queries ($1, $2, etc.)
    parameters: Vec<crate::Value>,
    /// Optional transaction context for ACID guarantees
    transaction: Option<&'a crate::storage::Transaction>,
    /// Materialized CTE results (name -> data)
    cte_context: std::collections::HashMap<String, CteData>,
    /// Row-decode hints, computed once per top-level `execute` /
    /// `execute_with_columns`: scans of a listed table need only materialize the
    /// columns the plan can read. Missing table = full decode.
    scan_decode_hints: Vec<(String, scan::ScanDecodeHint)>,
    /// Short-lived base-table scan cache active only inside a `WITH RECURSIVE`
    /// fixpoint loop on autocommit main-branch queries so unchanged lookup
    /// tables aren't re-scanned from RocksDB on every recursive depth.
    recursive_base_scan_cache: std::cell::RefCell<Option<RecursiveBaseScanCacheMap>>,
    /// The partitioned tables of a statement that reads a snapshot, whose parts may read
    /// the newest rows while none of these tables' rows move ([`Self::part_operator`]).
    /// `None` for any other statement, and inside such a part.
    snapshot_of: Option<Arc<Vec<String>>>,
    /// `transaction` is a snapshot this executor took to read, not one the statement runs
    /// in: it is never committed, so nothing may write in it.
    own_snapshot: bool,
    /// A join below the node at hand gave too many rows to keep them all: only its inputs
    /// are parts.
    joins_in_pieces: bool,
    /// The statement was found to do nothing that may not be done again, its subqueries
    /// included.
    may_run_again: bool,
    /// Depth guard for recursive `plan_to_operator` calls.
    operator_depth: std::cell::Cell<usize>,
}

impl<'a> Executor<'a> {
    /// Create a new executor without storage (for testing/placeholder)
    pub fn new() -> Self {
        let mut cte_context = std::collections::HashMap::new();
        if crate::trigger_runtime::transition_tables_active() {
            for (name, schema, tuples) in crate::trigger_runtime::active_transition_tables() {
                cte_context.insert(
                    name.clone(),
                    CteData {
                        name,
                        tuples: std::sync::Arc::new(tuples),
                        schema,
                    },
                );
            }
        }
        Self {
            storage: None,
            timeout_ctx: None,
            parameters: Vec::new(),
            transaction: None,
            cte_context,
            scan_decode_hints: Vec::new(),
            recursive_base_scan_cache: std::cell::RefCell::new(None),
            snapshot_of: None,
            own_snapshot: false,
            joins_in_pieces: false,
            may_run_again: false,
            operator_depth: std::cell::Cell::new(0),
        }
    }

    /// Create a new executor with storage
    pub fn with_storage(storage: &'a StorageEngine) -> Self {
        let mut cte_context = std::collections::HashMap::new();
        if crate::trigger_runtime::transition_tables_active() {
            for (name, schema, tuples) in crate::trigger_runtime::active_transition_tables() {
                cte_context.insert(
                    name.clone(),
                    CteData {
                        name,
                        tuples: std::sync::Arc::new(tuples),
                        schema,
                    },
                );
            }
        }
        Self {
            storage: Some(storage),
            timeout_ctx: None,
            parameters: Vec::new(),
            transaction: None,
            cte_context,
            scan_decode_hints: Vec::new(),
            recursive_base_scan_cache: std::cell::RefCell::new(None),
            snapshot_of: None,
            own_snapshot: false,
            joins_in_pieces: false,
            may_run_again: false,
            operator_depth: std::cell::Cell::new(0),
        }
    }

    pub(crate) fn storage_ref(&self) -> Option<&'a StorageEngine> {
        self.storage
    }

    pub(crate) fn recursive_scan_cache_active(&self) -> bool {
        self.recursive_base_scan_cache.borrow().is_some()
    }

    pub(crate) fn lookup_recursive_scan_cache(
        &self,
        table: &str,
        hint: Option<&scan::ScanDecodeHint>,
    ) -> Option<Arc<Vec<Tuple>>> {
        let cache_ref = self.recursive_base_scan_cache.borrow();
        let cache = cache_ref.as_ref()?;
        cache.get(&(table.to_string(), hint.cloned())).map(Arc::clone)
    }

    pub(crate) fn store_recursive_scan_cache(
        &self,
        table: &str,
        hint: Option<&scan::ScanDecodeHint>,
        tuples: Arc<Vec<Tuple>>,
    ) {
        if let Some(ref mut cache) = *self.recursive_base_scan_cache.borrow_mut() {
            cache.insert((table.to_string(), hint.cloned()), tuples);
        }
    }

    /// Row-decode hint for `table` if the current plan's needed-column analysis was
    /// certain enough to apply it. See `scan::compute_scan_decode_hints`.
    pub(crate) fn scan_decode_hint_for(&self, table: &str) -> Option<&scan::ScanDecodeHint> {
        self.scan_decode_hints
            .iter()
            .find_map(|(t, hint)| (t == table).then_some(hint))
    }

    /// Get a CTE by name if it exists in the context
    pub fn get_cte(&self, name: &str) -> Option<&CteData> {
        self.cte_context.get(name)
    }

    /// Add a CTE to the context
    pub fn add_cte(&mut self, cte: CteData) {
        self.cte_context.insert(cte.name.clone(), cte);
    }

    /// Set transaction context
    pub fn with_transaction(mut self, txn: &'a crate::storage::Transaction) -> Self {
        self.transaction = Some(txn);
        self
    }

    /// Set query timeout from configuration
    pub fn with_timeout(mut self, timeout_ms: Option<u64>) -> Self {
        self.timeout_ctx = Some(TimeoutContext::new(timeout_ms));
        self
    }

    /// Set query parameters for parameterized queries
    pub fn with_parameters(mut self, parameters: Vec<crate::Value>) -> Self {
        self.parameters = parameters;
        self
    }

    /// Execute a logical plan and return all results
    pub fn execute(&mut self, plan: &LogicalPlan) -> Result<Vec<Tuple>> {
        // A direct storage-backed executor is an execution owner too, including
        // explicit absence of a transaction. Copy these borrows before the
        // mutable operator build/drain; no borrowed scope survives this call.
        let owner = self.storage.map(|storage| storage.instance_id());
        // What a function called from here writes belongs to the statement.
        let transaction = self.transaction.filter(|_| !self.own_snapshot);
        match owner {
            Some(engine) => {
                crate::sql::udf_bridge::with_caller_transaction(engine, transaction, || self.execute_body(plan))
            }
            None => self.execute_body(plan),
        }
    }

    /// Run `plan` by `run`. It reads partitions one after the other, and rows that move
    /// between them meanwhile would be read twice or not at all: then it reads a snapshot.
    fn run_over_moving_rows<T>(
        &mut self,
        plan: &LogicalPlan,
        run: impl for<'e> Fn(&mut Executor<'e>, &LogicalPlan) -> Result<T>,
    ) -> Result<T> {
        let Some(storage) = self.storage.filter(|storage| storage.has_partitions()) else {
            return run(self, plan);
        };
        let once = !self.may_run_again && crate::sql::partition_plan::runs_once(plan, storage);
        let outer = std::mem::replace(&mut self.may_run_again, !once);
        let done = self.run_with_partitions(plan, storage, once, run);
        self.may_run_again = outer;
        done
    }

    /// [`Self::run_over_moving_rows`] in a database with partitions. `once`: `plan` calls a
    /// routine that would do its work twice if it was run again.
    fn run_with_partitions<T>(
        &mut self,
        plan: &LogicalPlan,
        storage: &StorageEngine,
        once: bool,
        run: impl for<'e> Fn(&mut Executor<'e>, &LogicalPlan) -> Result<T>,
    ) -> Result<T> {
        let Some(transaction) = self.transaction else {
            let tables = crate::sql::partition_plan::partitioned_tables_read(plan, storage)?;
            if crate::sql::udf_bridge::current_call_depth() > 0 {
                // A statement of a routine is valid or not by itself: its caller, which
                // may have written already, is not run again for what this one read.
                if let Some(done) = self.run_while_rows_stay(plan, storage, &tables, once, &run)? {
                    return Ok(done);
                }
            } else if !once {
                self.wait_for_moving_rows(&tables, storage)?;
                if !crate::sql::partition_plan::note_partition_reads(&tables, storage) {
                    // The statement has noted what it reads, and is run again as a whole.
                    return run(self, plan);
                }
            }
            let snapshot = storage.begin_autocommit_transaction()?;
            let _until_done = snapshot.read_only_its_snapshot();
            return self.reading_in(&snapshot).run_in_parts(plan, storage, run);
        };
        if transaction.reads_its_snapshot() {
            return self.run_in_parts(plan, storage, run);
        }
        if !Self::txn_snapshot_is_statement_fresh(transaction) {
            return run(self, plan);
        }
        // In a transaction only this read is run again.
        let tables = crate::sql::partition_plan::partitioned_tables_read(plan, storage)?;
        if let Some(done) = self.run_while_rows_stay(plan, storage, &tables, once, &run)? {
            return Ok(done);
        }
        let _until_done = transaction.read_only_its_snapshot();
        self.run_in_parts(plan, storage, run)
    }

    /// Wait briefly (`<= 6ms`) off-worker while a background move holds `rows_moving`
    /// on any partition table in `tables`, checking cancel/timeout before each step (RS-2(b)).
    fn wait_for_moving_rows(&self, tables: &[String], storage: &StorageEngine) -> Result<()> {
        if tables.is_empty() {
            return Ok(());
        }
        let epochs = storage.layout_epochs();
        for _ in 0..3 {
            if tables.iter().all(|table| epochs.partition_moves(table).is_some()) {
                return Ok(());
            }
            if let Some(ctx) = &self.timeout_ctx {
                ctx.check_deadline()?;
            } else {
                TimeoutContext::check_abort()?;
            }
            crate::runtime_offload::off_worker(|| std::thread::sleep(std::time::Duration::from_millis(2)));
        }
        Ok(())
    }

    /// See `DdlJournal::refuse_rows_of_renamed`: here for every table of the plan at
    /// once, as an answer can come from an index or a count without a row being read.
    fn refuse_rows_of_renamed(plan: &LogicalPlan) -> Result<()> {
        if crate::storage::ddl_journal::renames_tables() {
            for table in crate::rls::derived::scan_targets(plan) {
                crate::storage::ddl_journal::refuse_rows_of_renamed(&table)?;
            }
        }
        Ok(())
    }

    /// Run `plan`, which reads partitions of `tables`, over the newest rows. `None`: it has
    /// to read a snapshot, because rows moved between the partitions meanwhile or because it
    /// may run only `once`.
    fn run_while_rows_stay<T>(
        &mut self,
        plan: &LogicalPlan,
        storage: &StorageEngine,
        tables: &[String],
        once: bool,
        run: &impl for<'e> Fn(&mut Executor<'e>, &LogicalPlan) -> Result<T>,
    ) -> Result<Option<T>> {
        use crate::storage::layout_epochs::{layout_changed, statement_may_retry};
        if once {
            return Ok(None);
        }
        let Some(table) = tables.first() else {
            return run(self, plan).map(Some);
        };
        // What the caller of a routine did before is no reason to refuse this read, but
        // hides whether this read does something of the kind: it is not tried twice.
        if crate::sql::udf_bridge::current_call_depth() > 0 && !statement_may_retry() {
            return Ok(None);
        }
        let epochs = || -> Option<Vec<u64>> {
            let epochs = storage.layout_epochs();
            tables.iter().map(|table| epochs.partition_moves(table)).collect()
        };
        for _attempt in 0..3 {
            self.wait_for_moving_rows(tables, storage)?;
            let Some(before) = epochs() else {
                return Ok(None);
            };
            let done = run(self, plan)?;
            if epochs().is_some_and(|after| after == before) {
                return Ok(Some(done));
            }
            if !statement_may_retry() {
                return Err(layout_changed(table));
            }
        }
        Ok(None)
    }

    /// Run `plan` by `run` in a transaction that reads its snapshot. The rows of a
    /// snapshot are found by reading whole tables; the parts of the plan that can be run
    /// again read the newest rows, by the indexes, as long as these are where the snapshot
    /// has them.
    fn run_in_parts<T>(
        &mut self,
        plan: &LogicalPlan,
        storage: &StorageEngine,
        run: impl for<'e> Fn(&mut Executor<'e>, &LogicalPlan) -> Result<T>,
    ) -> Result<T> {
        // A plan cut out of a statement no longer names all the tables that statement reads.
        let mut tables = crate::sql::partition_plan::partitioned_tables_anywhere(plan, storage)?;
        let outer = self.snapshot_of.take();
        for table in outer.iter().flat_map(|outer| outer.iter()) {
            if !tables.contains(table) {
                tables.push(table.clone());
            }
        }
        self.snapshot_of = Some(Arc::new(tables));
        let done = run(self, plan);
        self.snapshot_of = outer;
        done
    }

    /// The rows of `plan`, a part of a statement that reads a snapshot, from the newest
    /// rows. `None`: the part has to read the snapshot, or is run in parts itself, because
    /// it calls a function whose work may be done only once or because rows moved.
    ///
    /// Rows that did not move since the snapshot are read once by the statement, whichever
    /// way its parts read them.
    #[inline(never)]
    fn part_operator(&mut self, plan: &LogicalPlan) -> Result<Option<Box<dyn PhysicalOperator>>> {
        use crate::sql::partition_plan;
        let (Some(tables), Some(storage), Some(transaction)) =
            (self.snapshot_of.clone(), self.storage, self.transaction)
        else {
            return Ok(None);
        };
        match plan {
            LogicalPlan::Scan { table_name, .. } if self.get_cte(table_name).is_some() => return Ok(None),
            LogicalPlan::Scan { .. }
            | LogicalPlan::FilteredScan { .. }
            | LogicalPlan::Filter { .. }
            | LogicalPlan::Project { .. }
            | LogicalPlan::Aggregate { .. }
            | LogicalPlan::Join { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Limit { .. }
            | LogicalPlan::Union { .. }
            | LogicalPlan::Intersect { .. }
            | LogicalPlan::Except { .. }
            | LogicalPlan::With { .. } => {}
            _ => return Ok(None),
        }
        if partition_plan::calls_volatile_routine(plan) {
            // The conditions that call none choose the rows the others are asked about.
            return match partition_plan::volatile_conditions_last(plan) {
                Some(apart) => self.plan_to_operator_inner(&apart).map(Some),
                None => Ok(None),
            };
        }
        // The rows of a join can be far more than those it reads, and the statement may want
        // only the first of them.
        let most = match partition_plan::rows_given(plan) {
            partition_plan::RowsGiven::Product => return Ok(None),
            partition_plan::RowsGiven::Joined if self.joins_in_pieces => return Ok(None),
            partition_plan::RowsGiven::Joined => Some(MOST_JOINED_ROWS_KEPT),
            partition_plan::RowsGiven::Read => None,
        };
        let snapshot = transaction.snapshot_id();
        let rows_stay = || {
            tables
                .iter()
                .all(|table| storage.layout_epochs().rows_stay_since(table, snapshot))
        };
        if !rows_stay() {
            return Ok(None);
        }

        struct Newest<'t>(&'t crate::storage::Transaction);
        impl Drop for Newest<'_> {
            fn drop(&mut self) {
                self.0.read_its_snapshot_again();
            }
        }
        let outer = self.snapshot_of.take();
        if self.own_snapshot && partition_plan::runs_alone(plan) {
            self.transaction = None;
        }
        transaction.read_the_newest_rows();
        let newest = Newest(transaction);
        let read = self.all_rows(plan, most);
        drop(newest);
        self.transaction = Some(transaction);
        self.snapshot_of = outer;

        // Asked after the rows are read: this is what makes them right.
        let stayed = rows_stay();
        match read {
            Ok(Some((rows, schema))) if stayed => {
                return Ok(Some(Box::new(MaterializedOperator::new(rows, schema))));
            }
            Err(error) if stayed || !crate::storage::layout_epochs::is_layout_changed(&error) => return Err(error),
            Ok(None) => self.joins_in_pieces = true,
            _ => {}
        }
        // The scans kept for the steps of a recursive query are of the rows that moved.
        if !stayed {
            if let Some(cache) = self.recursive_base_scan_cache.borrow_mut().as_mut() {
                cache.clear();
            }
        }
        Ok(None)
    }

    /// `plan` run to its end. `None`: it gives more than `most` rows.
    fn all_rows(&mut self, plan: &LogicalPlan, most: Option<usize>) -> Result<Option<(Vec<Tuple>, Arc<Schema>)>> {
        let mut operator = self.plan_to_operator(plan)?;
        let schema = operator.schema();
        let mut rows = Vec::new();
        while let Some(row) = operator.next()? {
            if most.is_some_and(|most| rows.len() >= most) {
                return Ok(None);
            }
            rows.push(row);
        }
        Ok(Some((rows, schema)))
    }

    /// This executor, reading in `snapshot`.
    fn reading_in<'s>(&self, snapshot: &'s crate::storage::Transaction) -> Executor<'s>
    where
        'a: 's,
    {
        Executor {
            storage: self.storage,
            timeout_ctx: self.timeout_ctx.clone(),
            parameters: self.parameters.clone(),
            transaction: Some(snapshot),
            cte_context: self.cte_context.clone(),
            scan_decode_hints: Vec::new(),
            recursive_base_scan_cache: std::cell::RefCell::new(None),
            snapshot_of: None,
            own_snapshot: true,
            joins_in_pieces: false,
            may_run_again: self.may_run_again,
            operator_depth: std::cell::Cell::new(self.operator_depth.get()),
        }
    }

    fn execute_body(&mut self, plan: &LogicalPlan) -> Result<Vec<Tuple>> {
        self.run_over_moving_rows(plan, |executor, plan| executor.execute_rows(plan))
    }

    fn execute_rows(&mut self, plan: &LogicalPlan) -> Result<Vec<Tuple>> {
        Self::refuse_rows_of_renamed(plan)?;
        // sprinter d15933f528b0: publish WHICH database this statement runs
        // against for its whole duration. `nextval`/`currval`/`setval` are
        // evaluated inside `sql::evaluator`, which holds no engine, so this
        // thread-local is the only thing that can point them at THIS database's
        // sequence namespace instead of whichever `EmbeddedDatabase` happened to
        // open last. `None` (a storage-less executor) leaves any outer scope in
        // place, which is what a nested storage-less evaluation wants.
        let _seq_ns = self.storage.map(crate::sql::sequences::EngineScope::enter);
        let _ai_scope = self
            .storage
            .and_then(crate::storage::StorageEngine::ai_runtime)
            .map(|rt| crate::ai::AiRuntime::enter_scope(&rt));
        let build_start = Instant::now();
        // Partitions the predicates on the partition key exclude are not scanned.
        let _snap = crate::storage::partition_catalog::ReadSnapshotScope::enter(
            self.transaction.map(|t| t.snapshot_id()),
        );
        let pruned = crate::sql::partition_plan::prune_plan(plan, self.storage, &self.parameters);
        let plan = pruned.as_deref().unwrap_or(plan);
        let guarded = crate::shard::plan::guard_plan(plan, self.storage, &self.parameters)?;
        let plan = guarded.as_deref().unwrap_or(plan);
        let ai_folded = crate::sql::ai_fold::fold_const_ai_in_plan(plan, &self.parameters)?;
        let plan = ai_folded.as_ref().unwrap_or(plan);
        if let Some(storage) = self.storage {
            storage.index_workload().maybe_record_plan(plan);
        }
        self.scan_decode_hints = scan::compute_scan_decode_hints(plan);
        let mut operator = self.plan_to_operator(plan)?;
        let build_elapsed = build_start.elapsed();
        tracing::debug!(
            phase = "operator_build",
            duration_us = build_elapsed.as_micros() as u64,
            plan_type = %plan.plan_type_name(),
            "Physical operator tree built"
        );

        let exec_start = Instant::now();
        let mut results = Vec::with_capacity(256);
        while let Some(tuple) = operator.next()? {
            results.push(tuple);
        }
        let exec_elapsed = exec_start.elapsed();
        tracing::debug!(
            phase = "operator_exec",
            duration_us = exec_elapsed.as_micros() as u64,
            rows = results.len(),
            "Operator execution complete"
        );

        Ok(results)
    }

    /// Execute a plan and return the tuples together with the root operator's
    /// OUTPUT SCHEMA — declared column types, not names only. This is what the
    /// PG simple-query `RowDescription` is typed from (GH#23): the same schema
    /// the extended protocol's Describe already reads through
    /// `LogicalPlan::schema()`.
    pub fn execute_with_schema(&mut self, plan: &LogicalPlan) -> Result<(Vec<Tuple>, Arc<Schema>)> {
        let owner = self.storage.map(|storage| storage.instance_id());
        // What a function called from here writes belongs to the statement.
        let transaction = self.transaction.filter(|_| !self.own_snapshot);
        match owner {
            Some(engine) => crate::sql::udf_bridge::with_caller_transaction(engine, transaction, || {
                self.execute_with_schema_body(plan)
            }),
            None => self.execute_with_schema_body(plan),
        }
    }

    fn execute_with_schema_body(&mut self, plan: &LogicalPlan) -> Result<(Vec<Tuple>, Arc<Schema>)> {
        self.run_over_moving_rows(plan, |executor, plan| executor.execute_rows_with_schema(plan))
    }

    fn execute_rows_with_schema(&mut self, plan: &LogicalPlan) -> Result<(Vec<Tuple>, Arc<Schema>)> {
        Self::refuse_rows_of_renamed(plan)?;
        // sprinter d15933f528b0: publish WHICH database this statement runs
        // against for its whole duration. `nextval`/`currval`/`setval` are
        // evaluated inside `sql::evaluator`, which holds no engine, so this
        // thread-local is the only thing that can point them at THIS database's
        // sequence namespace instead of whichever `EmbeddedDatabase` happened to
        // open last. `None` (a storage-less executor) leaves any outer scope in
        // place, which is what a nested storage-less evaluation wants.
        let _seq_ns = self.storage.map(crate::sql::sequences::EngineScope::enter);
        let _ai_scope = self
            .storage
            .and_then(crate::storage::StorageEngine::ai_runtime)
            .map(|rt| crate::ai::AiRuntime::enter_scope(&rt));
        let _snap = crate::storage::partition_catalog::ReadSnapshotScope::enter(
            self.transaction.map(|t| t.snapshot_id()),
        );
        let pruned = crate::sql::partition_plan::prune_plan(plan, self.storage, &self.parameters);
        let plan = pruned.as_deref().unwrap_or(plan);
        let guarded = crate::shard::plan::guard_plan(plan, self.storage, &self.parameters)?;
        let plan = guarded.as_deref().unwrap_or(plan);
        let ai_folded = crate::sql::ai_fold::fold_const_ai_in_plan(plan, &self.parameters)?;
        let plan = ai_folded.as_ref().unwrap_or(plan);
        if let Some(storage) = self.storage {
            storage.index_workload().maybe_record_plan(plan);
        }
        self.scan_decode_hints = scan::compute_scan_decode_hints(plan);
        let mut operator = self.plan_to_operator(plan)?;
        let schema = operator.schema();
        let mut results = Vec::with_capacity(256);
        while let Some(tuple) = operator.next()? {
            results.push(tuple);
        }
        Ok((results, schema))
    }

    /// Execute a plan and return both tuples and output column names.
    pub fn execute_with_columns(&mut self, plan: &LogicalPlan) -> Result<(Vec<Tuple>, Vec<String>)> {
        let (results, schema) = self.execute_with_schema(plan)?;
        let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
        Ok((results, columns))
    }

    /// Refuse `ORDER BY <vec> <=>/<->/<#> ...` over an `AS OF` scan because
    /// vector indexes are not versioned.
    fn refuse_as_of_vector_sort(exprs: &[crate::sql::LogicalExpr], input: &LogicalPlan) -> Result<()> {
        fn expr_has_vec_dist(e: &crate::sql::LogicalExpr) -> bool {
            match e {
                crate::sql::LogicalExpr::BinaryExpr { left, op, right } => {
                    matches!(
                        op,
                        crate::sql::BinaryOperator::VectorCosineDistance
                            | crate::sql::BinaryOperator::VectorL2Distance
                            | crate::sql::BinaryOperator::VectorInnerProduct
                    ) || expr_has_vec_dist(left)
                        || expr_has_vec_dist(right)
                }
                crate::sql::LogicalExpr::UnaryExpr { expr: inner, .. }
                | crate::sql::LogicalExpr::Cast { expr: inner, .. } => expr_has_vec_dist(inner),
                _ => false,
            }
        }
        fn plan_has_as_of(p: &LogicalPlan) -> bool {
            match p {
                LogicalPlan::Scan { as_of, .. } | LogicalPlan::FilteredScan { as_of, .. } => as_of.is_some(),
                LogicalPlan::Filter { input, .. }
                | LogicalPlan::Project { input, .. }
                | LogicalPlan::Sort { input, .. }
                | LogicalPlan::Limit { input, .. } => plan_has_as_of(input),
                LogicalPlan::Join { left, right, .. } => plan_has_as_of(left) || plan_has_as_of(right),
                _ => false,
            }
        }
        if exprs.iter().any(expr_has_vec_dist) && plan_has_as_of(input) {
            return Err(Error::sql_state(
                "0A000",
                "AS OF time-travel queries are not supported with vector similarity search: vector indexes are not versioned",
            ));
        }
        Ok(())
    }

    /// Pattern-match the input to a `Limit` for the Top-K optimisation:
    /// `Sort(inner)` or `Project(Sort(inner))`. Returns the sort exprs,
    /// ASC flags, the sort's inner plan, and optionally the Project
    /// parameters that need to be re-wrapped around the TopK output.
    #[allow(clippy::type_complexity)]
    fn extract_sort_for_topk(
        input: &LogicalPlan,
    ) -> Option<(
        Vec<crate::sql::LogicalExpr>,
        Vec<bool>,
        &LogicalPlan,
        Option<(
            Vec<crate::sql::LogicalExpr>,
            Vec<String>,
            bool,
            Option<Vec<crate::sql::LogicalExpr>>,
        )>,
    )> {
        match input {
            LogicalPlan::Sort {
                input: inner,
                exprs,
                asc,
            } => Some((exprs.clone(), asc.clone(), inner.as_ref(), None)),
            LogicalPlan::Project {
                input: inner,
                exprs: p_exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias: None,
                ..
            } => {
                if let LogicalPlan::Sort {
                    input: inner2,
                    exprs,
                    asc,
                } = inner.as_ref()
                {
                    Some((
                        exprs.clone(),
                        asc.clone(),
                        inner2.as_ref(),
                        Some((p_exprs.clone(), aliases.clone(), *distinct, distinct_on.clone())),
                    ))
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    fn try_storage_direct_topk(
        &self,
        input: &LogicalPlan,
        limit: usize,
        offset: usize,
    ) -> Result<Option<Box<dyn PhysicalOperator>>> {
        // R2.3: transaction check is per-table once the scan target is known.
        if limit == usize::MAX || self.txn_forces_slow_reads() {
            return Ok(None);
        }
        let Some(storage) = self.storage else {
            return Ok(None);
        };
        let Some((sort_exprs, asc, sort_input, project_wrap)) = Self::extract_sort_for_topk(input) else {
            return Ok(None);
        };
        if sort_exprs.is_empty() || sort_exprs.len() != asc.len() {
            return Ok(None);
        }

        let single_range_sort = match (sort_exprs.as_slice(), asc.as_slice()) {
            ([col_expr], [val_asc]) if matches!(col_expr, crate::sql::LogicalExpr::Column { .. }) => {
                Some((vec![col_expr.clone()], *val_asc, *val_asc))
            }
            (
                [crate::sql::LogicalExpr::IsNull {
                    expr: inner,
                    is_null: true,
                }, col_expr],
                [null_asc, val_asc],
            ) if inner.as_ref() == col_expr && matches!(col_expr, crate::sql::LogicalExpr::Column { .. }) => {
                Some((vec![col_expr.clone()], *val_asc, !*null_asc))
            }
            _ => None,
        };
        let single_key_nulls_first = single_range_sort.as_ref().map(|(_, _, nf)| *nf);

        let (stripped_isnull_exprs, stripped_isnull_asc, stripped_nullable_wrapper) = if sort_exprs
            .iter()
            .any(|e| matches!(e, crate::sql::LogicalExpr::IsNull { is_null: true, .. }))
        {
            let mut exprs_out = Vec::with_capacity(sort_exprs.len());
            let mut asc_out = Vec::with_capacity(asc.len());
            let mut removed_any = false;
            let mut idx = 0usize;
            while let (Some(expr), Some(&dir)) = (sort_exprs.get(idx), asc.get(idx)) {
                if let crate::sql::LogicalExpr::IsNull {
                    expr: inner,
                    is_null: true,
                } = expr
                {
                    if sort_exprs.get(idx + 1) == Some(inner.as_ref())
                        && matches!(inner.as_ref(), crate::sql::LogicalExpr::Column { .. })
                    {
                        removed_any = true;
                        idx += 1;
                        continue;
                    }
                }
                exprs_out.push(expr.clone());
                asc_out.push(dir);
                idx += 1;
            }
            (exprs_out, asc_out, removed_any)
        } else {
            (sort_exprs.clone(), asc.clone(), false)
        };

        let spec_input = if project_wrap.is_some() { input } else { sort_input };
        let (effective_sort_exprs, effective_asc) = if sort_exprs
            .iter()
            .any(|e| matches!(e, crate::sql::LogicalExpr::IsNull { is_null: true, .. }))
        {
            let base_scan = match spec_input {
                LogicalPlan::Project { input, .. } => match input.as_ref() {
                    LogicalPlan::Sort { input, .. } => input.as_ref(),
                    other => other,
                },
                other => other,
            };
            let scan_schema_opt = match base_scan {
                LogicalPlan::Scan { .. } => self.direct_topk_scan_schema(base_scan)?,
                LogicalPlan::FilteredScan {
                    table_name,
                    alias,
                    schema,
                    as_of,
                    ..
                } if as_of.is_none() => self.direct_topk_filtered_schema(table_name, alias, schema)?,
                LogicalPlan::Filter { input, .. } => self.direct_topk_scan_schema(input.as_ref())?,
                _ => None,
            };
            if let Some((_, scan_schema)) = scan_schema_opt {
                let mut stripped_exprs = Vec::with_capacity(sort_exprs.len());
                let mut stripped_asc = Vec::with_capacity(asc.len());
                let mut idx = 0usize;
                while let (Some(expr), Some(&dir)) = (sort_exprs.get(idx), asc.get(idx)) {
                    if let crate::sql::LogicalExpr::IsNull {
                        expr: inner,
                        is_null: true,
                    } = expr
                    {
                        if sort_exprs.get(idx + 1) == Some(inner.as_ref()) {
                            if let crate::sql::LogicalExpr::Column { table, name } = inner.as_ref() {
                                if let Some(col_idx) = scan_schema.get_qualified_column_index(table.as_deref(), name) {
                                    if scan_schema
                                        .columns
                                        .get(col_idx)
                                        .is_some_and(|c| !c.nullable || c.primary_key)
                                    {
                                        idx += 1;
                                        continue;
                                    }
                                }
                            }
                        }
                    }
                    stripped_exprs.push(expr.clone());
                    stripped_asc.push(dir);
                    idx += 1;
                }
                (stripped_exprs, stripped_asc)
            } else {
                (sort_exprs, asc)
            }
        } else {
            (sort_exprs, asc)
        };
        if stripped_nullable_wrapper && (1..=2).contains(&stripped_isnull_exprs.len()) {
            if let Some((perm_spec, perm_pred)) =
                self.direct_topk_project_spec_with_range(spec_input, &stripped_isnull_exprs)?
            {
                if !self.txn_forces_slow_reads_for_table(&perm_spec.table_name) {
                    if let Some(op) = self.try_smfi_order_perm_topk(
                        storage,
                        &perm_spec,
                        &stripped_isnull_asc,
                        perm_pred,
                        limit,
                        offset,
                    )? {
                        return Ok(Some(op));
                    }
                }
            }
        }
        let resolved_spec = match self.direct_topk_project_spec_with_range(spec_input, &effective_sort_exprs)? {
            Some(pair) => Some((pair, effective_asc.clone(), single_key_nulls_first)),
            None => {
                if let Some((single_exprs, sort_asc, nulls_first)) = single_range_sort {
                    match self.direct_topk_project_spec_with_range(spec_input, &single_exprs)? {
                        Some((spec, Some(predicate))) => {
                            Some(((spec, Some(predicate)), vec![sort_asc], Some(nulls_first)))
                        }
                        _ => None,
                    }
                } else {
                    None
                }
            }
        };
        if let Some(((spec, range_predicate), resolved_asc, resolved_nulls_first)) = resolved_spec {
            if self.txn_forces_slow_reads_for_table(&spec.table_name) {
                return Ok(None);
            }
            if let Some(op) =
                self.try_smfi_order_perm_topk(storage, &spec, &resolved_asc, range_predicate, limit, offset)?
            {
                return Ok(Some(op));
            }
            if let Some(predicate) = range_predicate {
                if !scan::index_range_fast_path_disabled()
                    && !storage.is_branch_active()
                    && !storage.has_uncommitted_writes_for_table(&spec.table_name)
                    && resolved_asc.len() == 1
                    && spec.sort_columns.len() == 1
                {
                    if let (Some(&sort_col), Some(&sort_asc)) = (spec.sort_columns.first(), resolved_asc.first()) {
                        let mat_pred = self.materialize_subqueries(predicate)?;
                        if let Some(range_spec) = scan::exact_indexed_range_for_topk(
                            storage,
                            &spec.table_name,
                            &spec.scan_schema,
                            &mat_pred,
                            &self.parameters,
                        )? {
                            if spec.scan_schema.get_column_index(&range_spec.column_name) != Some(sort_col) {
                                if let Some(tuples) = storage.scan_index_range_topk_int_projected_columns(
                                    &spec.table_name,
                                    &range_spec.index_name,
                                    range_spec.lower.as_ref().map(|(k, inc)| (k.as_slice(), *inc)),
                                    range_spec.upper.as_ref().map(|(k, inc)| (k.as_slice(), *inc)),
                                    &spec.scan_schema,
                                    &spec.output_columns,
                                    sort_col,
                                    sort_asc,
                                    resolved_nulls_first,
                                    limit.saturating_add(offset),
                                )? {
                                    let input: Box<dyn PhysicalOperator> =
                                        Box::new(MaterializedOperator::new(tuples, spec.output_schema));
                                    return Ok(Some(Box::new(
                                        LimitOperator::new(input, limit, offset).with_timeout(self.timeout_ctx.clone()),
                                    )));
                                }
                            }
                        }
                    }
                }
                return Ok(None);
            }
            let tuples = if let Some(tuples) = storage.scan_table_topk_projected_columns(
                &spec.table_name,
                &spec.scan_schema,
                &spec.output_columns,
                &spec.sort_columns,
                &resolved_asc,
                limit.saturating_add(offset),
            )? {
                tuples
            } else if let Some(tuples) = storage.scan_table_topk_columnar_projected_columns(
                &spec.table_name,
                &spec.scan_schema,
                &spec.output_columns,
                &spec.sort_columns,
                &resolved_asc,
                limit.saturating_add(offset),
            )? {
                tuples
            } else {
                return Ok(None);
            };
            let input: Box<dyn PhysicalOperator> = Box::new(MaterializedOperator::new(tuples, spec.output_schema));
            return Ok(Some(Box::new(
                LimitOperator::new(input, limit, offset).with_timeout(self.timeout_ctx.clone()),
            )));
        }

        Ok(None)
    }

    /// Constant-time `O(1)` deep `OFFSET` and `O(log N)` tuple-keyset pagination over SMFI's
    /// epoch-validated sorted `(col0, col1, row_id)` permutation cache.
    fn try_smfi_order_perm_topk(
        &self,
        storage: &crate::storage::StorageEngine,
        spec: &DirectTopKProjectSpec,
        resolved_asc: &[bool],
        range_predicate: Option<&crate::sql::LogicalExpr>,
        limit: usize,
        offset: usize,
    ) -> Result<Option<Box<dyn PhysicalOperator>>> {
        use crate::sql::{BinaryOperator, LogicalExpr};

        if storage.is_branch_active() || storage.has_uncommitted_writes_for_table(&spec.table_name) {
            return Ok(None);
        }
        if limit == 0 {
            let input: Box<dyn PhysicalOperator> =
                Box::new(MaterializedOperator::new(Vec::new(), Arc::clone(&spec.output_schema)));
            return Ok(Some(Box::new(
                LimitOperator::new(input, 0, 0).with_timeout(self.timeout_ctx.clone()),
            )));
        }

        let (col0, col1, uniform_asc) = match (spec.sort_columns.as_slice(), resolved_asc) {
            ([c0], [a0]) => (*c0, None, *a0),
            ([c0, c1], [a0, a1]) if a0 == a1 => (*c0, Some(*c1), *a0),
            _ => return Ok(None),
        };

        let ddl_gen = storage.smfi_table_ddl_generation(&spec.table_name);
        let Some(before_stamp) =
            crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(storage, &spec.table_name)
        else {
            return Ok(None);
        };
        let fence_still_clean = || -> bool {
            !storage.is_branch_active()
                && !storage.has_uncommitted_writes_for_table(&spec.table_name)
                && storage.smfi_table_ddl_generation(&spec.table_name) == ddl_gen
                && crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(storage, &spec.table_name)
                    == Some(before_stamp)
        };

        if let Some(pred) = range_predicate {
            let Some(c1) = col1 else {
                return Ok(None);
            };
            let LogicalExpr::BinaryExpr { left, op, right } = pred else {
                return Ok(None);
            };
            let (LogicalExpr::Tuple { items: l_items }, LogicalExpr::Tuple { items: r_items }) =
                (left.as_ref(), right.as_ref())
            else {
                return Ok(None);
            };
            let ((b0, b1), eff_op) = match (l_items.as_slice(), r_items.as_slice()) {
                ([lc0, lc1], [rb0, rb1])
                    if direct_expr_column_index(&spec.scan_schema, lc0) == Some(col0)
                        && direct_expr_column_index(&spec.scan_schema, lc1) == Some(c1) =>
                {
                    ((rb0, rb1), *op)
                }
                ([lb0, lb1], [rc0, rc1])
                    if direct_expr_column_index(&spec.scan_schema, rc0) == Some(col0)
                        && direct_expr_column_index(&spec.scan_schema, rc1) == Some(c1) =>
                {
                    let flipped = match op {
                        BinaryOperator::Gt => BinaryOperator::Lt,
                        BinaryOperator::GtEq => BinaryOperator::LtEq,
                        BinaryOperator::Lt => BinaryOperator::Gt,
                        BinaryOperator::LtEq => BinaryOperator::GtEq,
                        _ => return Ok(None),
                    };
                    ((lb0, lb1), flipped)
                }
                _ => return Ok(None),
            };
            if !matches!(
                (uniform_asc, eff_op),
                (true, BinaryOperator::Gt | BinaryOperator::GtEq) | (false, BinaryOperator::Lt | BinaryOperator::LtEq)
            ) {
                return Ok(None);
            }
            if Self::expr_contains_subquery(b0) || Self::expr_contains_subquery(b1) {
                return Ok(None);
            }
            let evaluator =
                crate::sql::Evaluator::with_parameters(Arc::new(Schema::new(Vec::new())), self.parameters.clone());
            let empty = crate::Tuple::new(Vec::new());
            let eval_bound_i64 = |expr: &LogicalExpr| -> Option<i64> {
                match evaluator.evaluate(expr, &empty).ok()? {
                    crate::Value::Int2(v) => Some(i64::from(v)),
                    crate::Value::Int4(v) => Some(i64::from(v)),
                    crate::Value::Int8(v) => Some(v),
                    _ => None,
                }
            };
            let (Some(v0), Some(v1)) = (eval_bound_i64(b0), eval_bound_i64(b1)) else {
                return Ok(None);
            };
            let Some(entries) = storage.implicit_smfi().get_or_build_order_perm(
                storage,
                &spec.table_name,
                &spec.scan_schema,
                col0,
                Some(c1),
                true,
            )?
            else {
                return Ok(None);
            };
            if !fence_still_clean() {
                return Ok(None);
            }
            let tuples_opt = if uniform_asc {
                let start_base = match eff_op {
                    BinaryOperator::Gt => entries.partition_point(|e| (e.key0, e.key1) <= (v0, v1)),
                    BinaryOperator::GtEq => entries.partition_point(|e| (e.key0, e.key1) < (v0, v1)),
                    _ => return Ok(None),
                };
                let start = start_base.saturating_add(offset);
                storage.materialize_order_perm_tuples(
                    &spec.table_name,
                    &spec.scan_schema,
                    &spec.output_columns,
                    col0,
                    Some(c1),
                    &entries,
                    start,
                    limit,
                    false,
                    before_stamp,
                )?
            } else {
                let bound_end = match eff_op {
                    BinaryOperator::Lt => entries.partition_point(|e| (e.key0, e.key1) < (v0, v1)),
                    BinaryOperator::LtEq => entries.partition_point(|e| (e.key0, e.key1) <= (v0, v1)),
                    _ => return Ok(None),
                };
                let hi = bound_end.saturating_sub(offset);
                let lo = hi.saturating_sub(limit);
                let take = hi.saturating_sub(lo);
                storage.materialize_order_perm_tuples(
                    &spec.table_name,
                    &spec.scan_schema,
                    &spec.output_columns,
                    col0,
                    Some(c1),
                    &entries,
                    lo,
                    take,
                    true,
                    before_stamp,
                )?
            };
            let Some(tuples) = tuples_opt else {
                return Ok(None);
            };
            if !fence_still_clean() {
                return Ok(None);
            }
            let input: Box<dyn PhysicalOperator> =
                Box::new(MaterializedOperator::new(tuples, Arc::clone(&spec.output_schema)));
            return Ok(Some(Box::new(
                LimitOperator::new(input, limit, 0).with_timeout(self.timeout_ctx.clone()),
            )));
        }

        let force_build = offset >= 32;
        let Some(entries) = storage.implicit_smfi().get_or_build_order_perm(
            storage,
            &spec.table_name,
            &spec.scan_schema,
            col0,
            col1,
            force_build,
        )?
        else {
            return Ok(None);
        };
        if !fence_still_clean() {
            return Ok(None);
        }
        let tuples_opt = if uniform_asc {
            storage.materialize_order_perm_tuples(
                &spec.table_name,
                &spec.scan_schema,
                &spec.output_columns,
                col0,
                col1,
                &entries,
                offset,
                limit,
                false,
                before_stamp,
            )?
        } else if offset >= entries.len() {
            Some(Vec::new())
        } else {
            let hi = entries.len() - offset;
            let lo = hi.saturating_sub(limit);
            let take = hi.saturating_sub(lo);
            storage.materialize_order_perm_tuples(
                &spec.table_name,
                &spec.scan_schema,
                &spec.output_columns,
                col0,
                col1,
                &entries,
                lo,
                take,
                true,
                before_stamp,
            )?
        };
        let Some(tuples) = tuples_opt else {
            return Ok(None);
        };
        if !fence_still_clean() {
            return Ok(None);
        }
        let input: Box<dyn PhysicalOperator> =
            Box::new(MaterializedOperator::new(tuples, Arc::clone(&spec.output_schema)));
        Ok(Some(Box::new(
            LimitOperator::new(input, limit, 0).with_timeout(self.timeout_ctx.clone()),
        )))
    }

    /// R4.4: detection half of the ordered-index top-k fast path — decides
    /// whether `ORDER BY indexed_col ASC LIMIT k` (the `Limit` node's input)
    /// will be served by ordered index iteration, WITHOUT executing anything:
    /// no subquery materialization, no row fetches. Shared by the executor
    /// fast path and the EXPLAIN annotator so the displayed plan is the
    /// executed plan.
    ///
    /// Bounds are derived from the RAW predicate (only literals, parameters,
    /// and casts qualify — `scan::lookup_bound_value`); a predicate whose
    /// only range bound on the sort column is a subquery therefore falls
    /// back to the generic top-k path instead of being materialized here.
    pub(super) fn index_ordered_topk_detect<'p>(&self, input: &'p LogicalPlan) -> Result<Option<OrderedTopkSpec<'p>>> {
        use crate::sql::LogicalExpr;

        if scan::index_range_fast_path_disabled() {
            return Ok(None);
        }
        let Some(storage) = self.storage else {
            return Ok(None);
        };
        if storage.is_branch_active() {
            return Ok(None);
        }

        let Some((sort_exprs, sort_asc, sort_input, project_wrap)) = Self::extract_sort_for_topk(input) else {
            return Ok(None);
        };
        // Single key (ASC or DESC):
        //   [col] (true)                    -> ASC NULLS FIRST
        //   [IsNull(col), col] (true, true) -> ASC NULLS LAST
        //   [col] (false)                   -> DESC NULLS LAST
        //   [IsNull(col), col] (false,false)-> DESC NULLS FIRST
        let (sort_expr_col, ascending, nulls_last) = match (sort_exprs.as_slice(), sort_asc.as_slice()) {
            ([col_expr], [true]) => (col_expr, true, false),
            (
                [LogicalExpr::IsNull {
                    expr: inner,
                    is_null: true,
                }, col_expr],
                [true, true],
            ) if inner.as_ref() == col_expr => (col_expr, true, true),
            ([col_expr], [false]) => (col_expr, false, true),
            (
                [LogicalExpr::IsNull {
                    expr: inner,
                    is_null: true,
                }, col_expr],
                [false, false],
            ) if inner.as_ref() == col_expr => (col_expr, false, false),
            _ => return Ok(None),
        };
        if let Some((_, _, distinct, distinct_on)) = &project_wrap {
            if *distinct || distinct_on.is_some() {
                return Ok(None);
            }
        }
        let LogicalExpr::Column { name: sort_column, .. } = sort_expr_col else {
            return Ok(None);
        };

        // Underlying plan: a (possibly filtered) scan of a real table.
        let (table_name, alias, schema, projection, as_of, predicate): (
            &String,
            &Option<String>,
            &Arc<Schema>,
            &Option<Vec<usize>>,
            _,
            Option<&LogicalExpr>,
        ) = match sort_input {
            LogicalPlan::Scan {
                table_name,
                alias,
                schema,
                projection,
                as_of,
            } => (table_name, alias, schema, projection, as_of, None),
            LogicalPlan::FilteredScan {
                table_name,
                alias,
                schema,
                projection,
                predicate,
                as_of,
            } => (table_name, alias, schema, projection, as_of, predicate.as_ref()),
            LogicalPlan::Filter { input, predicate } => {
                if let LogicalPlan::Scan {
                    table_name,
                    alias,
                    schema,
                    projection,
                    as_of,
                } = input.as_ref()
                {
                    (table_name, alias, schema, projection, as_of, Some(predicate))
                } else {
                    return Ok(None);
                }
            }
            _ => return Ok(None),
        };
        if as_of.is_some() {
            return Ok(None);
        }

        // Cheap in-memory disqualifiers first (column type, index presence);
        // the catalog/MV gates below involve storage reads.
        let Some(col_idx) = schema.get_column_index(sort_column) else {
            return Ok(None);
        };
        let Some(column) = schema.columns.get(col_idx) else {
            return Ok(None);
        };
        if !scan::range_scannable_type(&column.data_type) {
            return Ok(None);
        }
        // On DESC with a nullable Boolean/Text/Bytea column, `""` (`[]`) and `Boolean(false)` (`[0x00]`)
        // share or invert raw byte order relative to `Value::Null` (`[0x00]`); keep nullable DESC exact
        // by handling NOT NULL (all types) + numeric/date/time/uuid nullable types here.
        if !ascending
            && column.nullable
            && !column.primary_key
            && matches!(
                column.data_type,
                crate::DataType::Boolean
                    | crate::DataType::Text
                    | crate::DataType::Varchar(_)
                    | crate::DataType::Char(_)
                    | crate::DataType::Bytea
            )
        {
            return Ok(None);
        }
        let art = storage.art_indexes();
        let Some(index_name) = art.find_column_index(table_name, &column.name) else {
            return Ok(None);
        };

        let not_plain_table = if storage.is_branch_active() {
            storage.mv_catalog().view_exists(table_name)? || !storage.catalog().table_exists(table_name)?
        } else {
            !matches!(storage.cached_table_kind(table_name)?, crate::storage::TableKind::Table)
        };
        if self.txn_forces_slow_reads_for_table(table_name) || self.get_cte(table_name).is_some() || not_plain_table {
            return Ok(None);
        }

        // Completeness gate: ordered iteration replaces the sort, so the
        // index must cover EVERY row (including NULL keys). Rows missing
        // from the index (e.g. tuples predating an ALTER TABLE ADD COLUMN)
        // would silently vanish — fall back instead.
        let Some(entry_count) = art.index_entry_count(&index_name) else {
            return Ok(None);
        };
        let table_rows = match (!storage.has_uncommitted_writes_for_table(table_name))
            .then(|| art.pk_index_len(table_name))
            .flatten()
        {
            Some(n) => n as u64,
            None => storage.count_table_rows(table_name)? as u64,
        };
        if entry_count != table_rows {
            return Ok(None);
        }

        // Optional WHERE: a range on the sort column bounds the iteration;
        // everything (including the range itself) is re-applied residually
        // at execution time.
        let (lower, upper) = match predicate {
            Some(pred) => {
                match scan::indexed_range_lookup(storage, table_name, schema.as_ref(), pred, &self.parameters) {
                    Some(spec) if spec.column_name == column.name => (spec.lower, spec.upper),
                    // Predicate is not a range on the sort column: the
                    // residual filter could discard arbitrarily many rows
                    // per index step — let the generic top-k path handle it.
                    _ => return Ok(None),
                }
            }
            None => (None, None),
        };

        Ok(Some(OrderedTopkSpec {
            table_name,
            alias,
            schema,
            projection,
            predicate,
            project_wrap,
            col_idx,
            column_name: column.name.clone(),
            index_name,
            entry_count,
            ascending,
            nulls_last,
            lower,
            upper,
        }))
    }

    /// R4.4: `ORDER BY indexed_col ASC LIMIT k` served by ordered index
    /// iteration — no sort. Handles `Sort(Scan)` and `Project(Sort(Scan))`
    /// (non-distinct), optionally with a WHERE clause: a range predicate on
    /// the sort column bounds the index iteration, anything else is applied
    /// as a residual filter while iterating in index order. NULL sort keys
    /// honour the engine's ASC semantics (`compare_values` sorts NULL below
    /// every value, i.e. NULLS FIRST). DESC falls through to the generic
    /// top-k path. Detection lives in [`Self::index_ordered_topk_detect`].
    fn try_index_ordered_topk(
        &self,
        input: &LogicalPlan,
        limit: usize,
        offset: usize,
    ) -> Result<Option<Box<dyn PhysicalOperator>>> {
        let Some(spec) = self.index_ordered_topk_detect(input)? else {
            return Ok(None);
        };
        let Some(storage) = self.storage else {
            return Ok(None);
        };
        let art = storage.art_indexes();
        let OrderedTopkSpec {
            table_name,
            alias,
            schema,
            projection,
            predicate,
            project_wrap,
            col_idx,
            column_name,
            index_name,
            entry_count: _,
            ascending,
            nulls_last,
            lower,
            upper,
        } = spec;

        let source_name = alias.as_ref().unwrap_or(table_name);
        let actual_schema = Arc::new(scan::schema_with_source(schema.as_ref(), source_name, table_name));
        if predicate.is_some_and(|predicate| self.expr_has_correlated_subquery(predicate, &actual_schema)) {
            // Generic top-k obtains rows through the correlated scan filter;
            // this shortcut cannot bind a dependent residual before iteration.
            return Ok(None);
        }
        // v05.4: the re-applied select list materialises its subqueries once
        // (below); a correlated one (`SELECT id, (SELECT COUNT(*) FROM acct AS
        // a WHERE a.grp = acct.grp) FROM acct ORDER BY id LIMIT 3`) must run
        // per row, which the generic Project path does.
        if project_wrap.as_ref().is_some_and(|(exprs, ..)| {
            exprs
                .iter()
                .any(|e| self.expr_has_correlated_subquery(e, &actual_schema))
        }) {
            return Ok(None);
        }
        // Residual filter: omit per-row re-evaluation when no predicate exists or when
        // every conjunct is already enforced exactly by the integer index range bounds.
        let materialized_predicate = predicate.map(|p| self.materialize_subqueries(p)).transpose()?;
        let predicate_is_exact_index_bound = match &materialized_predicate {
            None => true,
            Some(pred) => {
                schema.columns.get(col_idx).is_some_and(|col| {
                    matches!(
                        col.data_type,
                        crate::DataType::Int2 | crate::DataType::Int4 | crate::DataType::Int8
                    )
                }) && scan::range_predicate_is_exact_for_column(schema.as_ref(), &column_name, pred, &self.parameters)
            }
        };
        let residual = if predicate_is_exact_index_bound {
            None
        } else {
            materialized_predicate.as_ref().map(|pred| {
                let evaluator = crate::sql::Evaluator::with_parameters(actual_schema.clone(), self.parameters.clone());
                let bound = evaluator.bind(pred.clone());
                (evaluator, bound)
            })
        };
        let mut pred_cols: Vec<usize> = Vec::new();
        let pred_cols_exact = materialized_predicate
            .as_ref()
            .is_none_or(|pred| collect_simple_expr_cols(pred, schema.as_ref(), &mut pred_cols));
        if pred_cols_exact {
            pred_cols.sort_unstable();
            pred_cols.dedup();
        }

        let owned_proj_hint = if pred_cols_exact && self.scan_decode_hint_for(table_name).is_none() {
            if let Some((exprs, ..)) = project_wrap.as_ref() {
                let mut cols = Vec::with_capacity(exprs.len() + pred_cols.len() + 1);
                cols.push(col_idx);
                cols.extend_from_slice(&pred_cols);
                let mut ok = true;
                for e in exprs {
                    if !collect_simple_expr_cols(e, schema.as_ref(), &mut cols) {
                        ok = false;
                        break;
                    }
                }
                if ok {
                    cols.sort_unstable();
                    cols.dedup();
                    (cols.len() < schema.columns.len()).then_some(scan::ScanDecodeHint::Columns(cols))
                } else {
                    None
                }
            } else if let Some(proj_indices) = projection {
                let mut cols = Vec::with_capacity(proj_indices.len() + pred_cols.len() + 1);
                cols.push(col_idx);
                cols.extend_from_slice(&pred_cols);
                let mut ok = true;
                for &idx in proj_indices {
                    if idx < schema.columns.len() {
                        cols.push(idx);
                    } else {
                        ok = false;
                        break;
                    }
                }
                if ok {
                    cols.sort_unstable();
                    cols.dedup();
                    (cols.len() < schema.columns.len()).then_some(scan::ScanDecodeHint::Columns(cols))
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };
        let owned_merged_caller_hint = if pred_cols_exact && residual.is_some() {
            match self.scan_decode_hint_for(table_name) {
                Some(scan::ScanDecodeHint::Columns(caller_cols)) => {
                    let mut cols = Vec::with_capacity(caller_cols.len() + pred_cols.len() + 1);
                    cols.extend_from_slice(caller_cols);
                    cols.push(col_idx);
                    cols.extend_from_slice(&pred_cols);
                    cols.sort_unstable();
                    cols.dedup();
                    (cols.len() < schema.columns.len()).then_some(scan::ScanDecodeHint::Columns(cols))
                }
                Some(scan::ScanDecodeHint::Prefix(plen)) => {
                    let max_pred = pred_cols.iter().copied().max().unwrap_or(0).max(col_idx);
                    let needed_len = (*plen).max(max_pred + 1);
                    (needed_len < schema.columns.len()).then_some(scan::ScanDecodeHint::Prefix(needed_len))
                }
                None => None,
            }
        } else {
            None
        };
        let decode_hint = if residual.is_none() {
            self.scan_decode_hint_for(table_name).or(owned_proj_hint.as_ref())
        } else {
            owned_merged_caller_hint.as_ref().or(owned_proj_hint.as_ref())
        };
        let ddl_gen = storage.smfi_table_ddl_generation(table_name);
        let registry_epoch_before = art.registry_epoch();
        let Some(before_stamp) =
            crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(storage, table_name)
        else {
            return Ok(None);
        };
        let is_fence_valid = |locked_epoch: Option<&(Arc<std::sync::atomic::AtomicU64>, u64)>| -> bool {
            storage.smfi_table_ddl_generation(table_name) == ddl_gen
                && art.registry_epoch() == registry_epoch_before
                && !storage.has_uncommitted_writes_for_table(table_name)
                && locked_epoch
                    .is_none_or(|(arc, expected)| arc.load(std::sync::atomic::Ordering::Acquire) == *expected)
                && crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(storage, table_name)
                    == Some(before_stamp)
        };
        let (hint_prefix, hint_cols) = match decode_hint {
            Some(scan::ScanDecodeHint::Columns(cols)) => (None, Some(cols.as_slice())),
            Some(scan::ScanDecodeHint::Prefix(plen)) => (Some(*plen), None),
            None => (None, None),
        };
        let sort_col_nullable = schema.columns.get(col_idx).is_none_or(|c| c.nullable && !c.primary_key);
        let is_null_zero_key_type = schema.columns.get(col_idx).is_some_and(|c| {
            matches!(
                c.data_type,
                crate::DataType::Int2
                    | crate::DataType::Int4
                    | crate::DataType::Int8
                    | crate::DataType::Float4
                    | crate::DataType::Float8
                    | crate::DataType::Date
                    | crate::DataType::Time
                    | crate::DataType::Timestamp
                    | crate::DataType::Timestamptz
                    | crate::DataType::Uuid
            )
        });
        let mut locked_index_epoch: Option<(Arc<std::sync::atomic::AtomicU64>, u64)> = None;
        let effective_nullable = sort_col_nullable;

        if residual.is_none() && limit != usize::MAX && (!sort_col_nullable || is_null_zero_key_type) {
            let check_null_key = sort_col_nullable && is_null_zero_key_type;
            let Some((ep_arc, ep_before, has_null, row_ids)) = art.index_range_scan_row_ids_offset_limit_with_epoch(
                &index_name,
                lower.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
                upper.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
                ascending,
                offset,
                limit,
                check_null_key,
                check_null_key,
            ) else {
                return Ok(None);
            };
            locked_index_epoch = Some((ep_arc, ep_before));
            if !is_fence_valid(locked_index_epoch.as_ref()) {
                return Ok(None);
            }
            if !has_null {
                let ordered_rows = if row_ids.is_empty() {
                    Vec::new()
                } else {
                    let snapshot = storage.db.snapshot();
                    if !is_fence_valid(locked_index_epoch.as_ref()) {
                        return Ok(None);
                    }
                    let fetched = storage.get_rows_by_ids_snapshot_projected(
                        &snapshot,
                        table_name,
                        &row_ids,
                        schema.as_ref(),
                        hint_prefix,
                        hint_cols,
                    )?;
                    drop(snapshot);
                    if !is_fence_valid(locked_index_epoch.as_ref()) {
                        return Ok(None);
                    }
                    let mut collected = Vec::with_capacity(row_ids.len());
                    for t_opt in fetched {
                        if let Some(t) = t_opt {
                            collected.push(t);
                        }
                    }
                    if collected.len() != row_ids.len() {
                        return Ok(None);
                    }
                    collected
                };
                let scan_op: Box<dyn PhysicalOperator> = Box::new(
                    scan::ScanOperator::new(
                        table_name.clone(),
                        actual_schema,
                        projection.clone(),
                        ordered_rows,
                        self.parameters.clone(),
                    )
                    .with_timeout(self.timeout_ctx.clone()),
                );
                let after_project: Box<dyn PhysicalOperator> = match project_wrap {
                    Some((exprs, aliases, _, _)) => {
                        let materialised: Vec<crate::sql::LogicalExpr> = exprs
                            .iter()
                            .map(|e| self.materialize_subqueries(e))
                            .collect::<Result<Vec<_>>>()?;
                        Box::new(
                            ProjectOperator::new(scan_op, materialised, aliases, false, self.parameters.clone())
                                .with_timeout(self.timeout_ctx.clone()),
                        )
                    }
                    None => scan_op,
                };
                if !is_fence_valid(locked_index_epoch.as_ref()) {
                    return Ok(None);
                }
                return Ok(Some(Box::new(
                    LimitOperator::new(after_project, limit, 0).with_timeout(self.timeout_ctx.clone()),
                )));
            }
        }

        let k_target = limit.saturating_add(offset);
        let Some(fresh_entry_count) = art.index_entry_count(&index_name) else {
            return Ok(None);
        };
        let total = fresh_entry_count as usize;
        let snapshot = storage.db.snapshot();
        if !is_fence_valid(locked_index_epoch.as_ref()) {
            return Ok(None);
        }
        let tight_index_bound = materialized_predicate.is_none()
            || (pred_cols_exact && (lower.is_some() || upper.is_some()) && pred_cols.as_slice() == [col_idx]);
        let mut fetch_k = if tight_index_bound {
            k_target.min(total)
        } else {
            k_target.saturating_mul(2).max(k_target.saturating_add(8)).min(total)
        };
        let mut non_null: Vec<Tuple>;
        let mut null_head: Vec<Tuple>;
        const ABORT_MIN_FETCHES: usize = 512;
        const ABORT_BUDGET: std::time::Duration = std::time::Duration::from_millis(250);
        let budget_started = std::time::Instant::now();
        let mut fetched = 0usize;

        let zero_key: &[u8] = &[0u8];
        let lower_above_zero: Option<(Vec<u8>, bool)> = if ascending || !effective_nullable {
            lower.clone()
        } else {
            match &lower {
                Some((k, inc)) if k.as_slice() > zero_key || (k.as_slice() == zero_key && !*inc) => {
                    Some((k.clone(), *inc))
                }
                _ => Some((vec![0u8], false)),
            }
        };
        let zero_in_bounds = if predicate_is_exact_index_bound && materialized_predicate.is_some() {
            false
        } else {
            match (
                lower.as_ref().map(|(k, inc)| (k.as_slice(), *inc)),
                upper.as_ref().map(|(k, inc)| (k.as_slice(), *inc)),
            ) {
                (Some((lb, inc)), _) if zero_key < lb || (zero_key == lb && !inc) => false,
                (_, Some((ub, inc))) if zero_key > ub || (zero_key == ub && !inc) => false,
                _ => true,
            }
        };

        loop {
            non_null = Vec::with_capacity(k_target.min(fetch_k));
            null_head = Vec::new();
            let mut nulls_complete = false;
            let mut asc_nullable_pairs: Option<Vec<(Vec<u8>, crate::storage::RowId)>> = None;
            let mut row_ids_only: Vec<crate::storage::RowId> = Vec::new();
            let exhausted: bool;
            let ep_arc: Arc<std::sync::atomic::AtomicU64>;
            let ep_before: u64;

            if ascending && effective_nullable {
                let Some((arc, ep, pairs)) = art.index_range_scan_with_epoch(
                    &index_name,
                    lower.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
                    upper.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
                    Some(fetch_k),
                ) else {
                    return Ok(None);
                };
                ep_arc = arc;
                ep_before = ep;
                exhausted = pairs.len() < fetch_k;
                asc_nullable_pairs = Some(pairs);
            } else if ascending {
                nulls_complete = true;
                let Some((arc, ep, rids)) = art.index_range_scan_row_ids_with_epoch(
                    &index_name,
                    lower.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
                    upper.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
                    true,
                    Some(fetch_k),
                ) else {
                    return Ok(None);
                };
                ep_arc = arc;
                ep_before = ep;
                row_ids_only = rids;
                exhausted = row_ids_only.len() < fetch_k;
            } else if !effective_nullable {
                nulls_complete = true;
                let Some((arc, ep, rids)) = art.index_range_scan_row_ids_with_epoch(
                    &index_name,
                    lower.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
                    upper.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
                    false,
                    Some(fetch_k),
                ) else {
                    return Ok(None);
                };
                ep_arc = arc;
                ep_before = ep;
                row_ids_only = rids;
                exhausted = row_ids_only.len() < fetch_k;
            } else {
                nulls_complete = true;
                let Some((arc, ep, rids, is_exhausted)) = art.index_range_scan_desc_split_nulls_with_epoch(
                    &index_name,
                    lower_above_zero
                        .as_ref()
                        .map(|(key, inclusive)| (key.as_slice(), *inclusive)),
                    upper.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
                    fetch_k,
                    k_target,
                    nulls_last,
                    zero_in_bounds,
                    residual.is_some(),
                ) else {
                    return Ok(None);
                };
                ep_arc = arc;
                ep_before = ep;
                row_ids_only = rids;
                exhausted = is_exhausted;
            }

            match &locked_index_epoch {
                Some((prev_arc, prev_ep)) => {
                    if !Arc::ptr_eq(prev_arc, &ep_arc) || ep_before != *prev_ep {
                        return Ok(None);
                    }
                }
                None => {
                    locked_index_epoch = Some((ep_arc, ep_before));
                }
            }
            if !is_fence_valid(locked_index_epoch.as_ref()) {
                return Ok(None);
            }

            let candidate_len = asc_nullable_pairs.as_ref().map_or(row_ids_only.len(), Vec::len);
            let mut chunk_start = 0usize;
            'batch_outer: while chunk_start < candidate_len {
                if fetched >= ABORT_MIN_FETCHES && budget_started.elapsed() > ABORT_BUDGET {
                    tracing::debug!(
                        "ordered index top-k aborted after {} fetches in {:?} (cold storage); \
                         falling back to generic sort for '{}' on {}.{}",
                        fetched,
                        budget_started.elapsed(),
                        index_name,
                        table_name,
                        column_name,
                    );
                    return Ok(None);
                }
                let rem = if nulls_last {
                    k_target.saturating_sub(non_null.len())
                } else {
                    k_target.saturating_sub(null_head.len() + non_null.len())
                }
                .max(1);
                let max_chunk = if residual.is_none() { rem.min(64) } else { 64 };
                let chunk_end = (chunk_start + max_chunk).min(candidate_len);

                let (chunk_pairs_opt, chunk_ids_cow) = if let Some(pairs) = &asc_nullable_pairs {
                    let Some(pairs_slice) = pairs.get(chunk_start..chunk_end) else {
                        break;
                    };
                    let ids: Vec<crate::storage::RowId> = pairs_slice.iter().map(|(_, rid)| *rid).collect();
                    (Some(pairs_slice), std::borrow::Cow::Owned(ids))
                } else {
                    let Some(ids_slice) = row_ids_only.get(chunk_start..chunk_end) else {
                        break;
                    };
                    (None, std::borrow::Cow::Borrowed(ids_slice))
                };
                fetched += chunk_ids_cow.len();
                let batch_tuples = storage.get_rows_by_ids_snapshot_projected(
                    &snapshot,
                    table_name,
                    chunk_ids_cow.as_ref(),
                    schema.as_ref(),
                    hint_prefix,
                    hint_cols,
                )?;
                for (idx_in_chunk, tuple_opt) in batch_tuples.into_iter().enumerate() {
                    if let Some(pairs_slice) = chunk_pairs_opt {
                        if let Some((key, _)) = pairs_slice.get(idx_in_chunk) {
                            if key.as_slice() > zero_key {
                                nulls_complete = true;
                            }
                        }
                    }
                    let Some(tuple) = tuple_opt else {
                        if !is_fence_valid(locked_index_epoch.as_ref()) {
                            return Ok(None);
                        }
                        continue;
                    };
                    if let Some((evaluator, pred)) = &residual {
                        match evaluator.evaluate(pred, &tuple)? {
                            crate::Value::Boolean(true) => {}
                            crate::Value::Boolean(false) | crate::Value::Null => continue,
                            other => {
                                return Err(Error::query_execution(format!(
                                    "Filter predicate must evaluate to boolean, got: {:?}",
                                    other
                                )));
                            }
                        }
                    }
                    if matches!(tuple.values.get(col_idx), Some(crate::Value::Null) | None) {
                        null_head.push(tuple);
                        if !nulls_last && null_head.len() >= k_target {
                            break 'batch_outer;
                        }
                        continue;
                    }
                    non_null.push(tuple);
                    if nulls_last {
                        if non_null.len() >= k_target {
                            break 'batch_outer;
                        }
                    } else if nulls_complete && null_head.len() + non_null.len() >= k_target {
                        break 'batch_outer;
                    }
                }
                chunk_start = chunk_end;
            }
            if exhausted
                || fetch_k >= total
                || (nulls_last && non_null.len() >= k_target)
                || (!nulls_last
                    && null_head.len() + non_null.len() >= k_target
                    && (nulls_complete || null_head.len() >= k_target))
            {
                break;
            }
            fetch_k = fetch_k.saturating_mul(4).max(k_target.saturating_add(8)).min(total);
        }
        drop(snapshot);
        if !is_fence_valid(locked_index_epoch.as_ref()) {
            return Ok(None);
        }

        let mut ordered = if nulls_last {
            let mut out = non_null;
            if out.len() < k_target {
                out.append(&mut null_head);
            }
            out
        } else {
            let mut out = null_head;
            out.append(&mut non_null);
            out
        };
        ordered.truncate(k_target);

        tracing::debug!(
            "ordered index top-k: '{}' on {}.{} served {} of {} requested rows (no sort)",
            index_name,
            table_name,
            column_name,
            ordered.len(),
            k_target,
        );

        let scan_op: Box<dyn PhysicalOperator> = Box::new(
            scan::ScanOperator::new(
                table_name.clone(),
                actual_schema,
                projection.clone(),
                ordered,
                self.parameters.clone(),
            )
            .with_timeout(self.timeout_ctx.clone()),
        );
        let after_project: Box<dyn PhysicalOperator> = match project_wrap {
            Some((exprs, aliases, _, _)) => {
                let materialised: Vec<crate::sql::LogicalExpr> = exprs
                    .iter()
                    .map(|e| self.materialize_subqueries(e))
                    .collect::<Result<Vec<_>>>()?;
                Box::new(
                    ProjectOperator::new(scan_op, materialised, aliases, false, self.parameters.clone())
                        .with_timeout(self.timeout_ctx.clone()),
                )
            }
            None => scan_op,
        };
        if !is_fence_valid(locked_index_epoch.as_ref()) {
            return Ok(None);
        }
        Ok(Some(Box::new(
            LimitOperator::new(after_project, limit, offset).with_timeout(self.timeout_ctx.clone()),
        )))
    }

    /// Vector kNN fast path: `... ORDER BY col <distance-op> $const LIMIT k`.
    ///
    /// Detects the pgvector kNN idiom and, when an HNSW index exists on the
    /// sorted vector column whose metric matches the distance operator,
    /// answers the query out of the index instead of brute-force scanning
    /// every row. Returns `None` (so the caller falls back to the generic
    /// scan/top-k path) whenever the shape doesn't match or no suitable
    /// index is present — non-indexed kNN must NOT regress.
    ///
    /// Plan shapes handled (mirrors `place_order_by` in the planner; the
    /// optional Project may be absent in each):
    ///   * `Project(Sort(Scan))`          — the common `SELECT id ... ORDER BY emb <=> $1` case
    ///   * `Project(Sort(Filter(Scan)))`  — R5.V4: WHERE kept at executor level
    ///   * `Project(Sort(FilteredScan))`  — R5.V4: WHERE pushed to storage
    ///   * `Project(Sort(Filter(FilteredScan)))` — R5.V4: split conjuncts
    ///
    /// The Sort must have a single ascending key `col <op> const`. We pull
    /// `limit + offset` neighbours from the index, load the full tuples by
    /// row_id, post-apply the WHERE predicate when one is present
    /// (escalating the over-fetch while matches run short — see
    /// `knn_scan_with_filter`), emit survivors already ordered by ascending
    /// distance through a `VectorScanOperator`, re-apply any Project, and
    /// cap with the outer `LimitOperator` (which applies the `offset` skip).
    fn try_vector_knn_topk(
        &self,
        input: &LogicalPlan,
        limit: usize,
        offset: usize,
    ) -> Result<Option<Box<dyn PhysicalOperator>>> {
        use crate::sql::{BinaryOperator, LogicalExpr};

        // Diagnostic / testing kill switch: forces the brute-force scan+sort
        // fallback so results can be compared against the index-served path.
        if std::env::var_os("HELIOS_KNN_FAST_OFF").is_some() {
            return Ok(None);
        }
        // R2.3: transaction check is per-table once the scan target is known.
        if limit == usize::MAX || self.txn_forces_slow_reads() {
            return Ok(None);
        }
        let Some(storage) = self.storage else {
            return Ok(None);
        };
        // sprinter 6bc4a4040eb7 (phase B2): the HNSW index is main's — it holds
        // neither a branch's rows nor its deletes — so a branch session's kNN is
        // answered by the exact scan + sort over the branch's view instead
        // (correct, and what the fallback below already does).
        if storage.is_branch_active() {
            return Ok(None);
        }

        // Peel an optional non-distinct Project off the top, remembering it so
        // we can re-wrap the indexed scan with it afterwards.
        let (project_wrap, sort_plan): (Option<(&[LogicalExpr], &[String])>, &LogicalPlan) = match input {
            LogicalPlan::Sort { .. } => (None, input),
            LogicalPlan::Project {
                input: inner,
                exprs,
                aliases,
                distinct: false,
                distinct_on: None,
                source_alias: None,
            } if matches!(inner.as_ref(), LogicalPlan::Sort { .. }) => {
                (Some((exprs.as_slice(), aliases.as_slice())), inner.as_ref())
            }
            _ => return Ok(None),
        };

        let LogicalPlan::Sort {
            input: sort_input,
            exprs: sort_exprs,
            asc,
        } = sort_plan
        else {
            return Ok(None);
        };

        // Single ascending distance sort key: either `[dist]` (`asc = [true]`) or
        // PostgreSQL `ASC NULLS LAST` synthesized as `[IsNull(dist), dist]` with
        // `asc = [true, true]`. (`NULLS FIRST` has `asc[0] == false` and falls back.)
        let (dist_expr, has_nulls_last_guard): (&LogicalExpr, bool) = match (sort_exprs.as_slice(), asc.as_slice()) {
            ([e], [true]) => (e, false),
            (
                [LogicalExpr::IsNull {
                    expr: inner,
                    is_null: true,
                }, e],
                [true, true],
            ) if inner.as_ref() == e => (e, true),
            _ => return Ok(None),
        };
        let LogicalExpr::BinaryExpr { left, op, right } = dist_expr else {
            return Ok(None);
        };
        let metric = match op {
            BinaryOperator::VectorCosineDistance => crate::vector::DistanceMetric::Cosine,
            BinaryOperator::VectorL2Distance => crate::vector::DistanceMetric::L2,
            BinaryOperator::VectorInnerProduct => crate::vector::DistanceMetric::InnerProduct,
            _ => return Ok(None),
        };

        // The underlying plan must be a (possibly filtered) scan of a real
        // table. R5.V4: a simple WHERE clause no longer disqualifies the
        // fast path — ANN candidates are post-filtered below.
        let Some((table_name, scan_schema, post_predicate)) = self.knn_scan_with_filter(sort_input)? else {
            return Ok(None);
        };
        storage.check_table_readable(&table_name)?;
        // R2.3: kNN out of the HNSW index is allowed inside a transaction only
        // for ReadCommitted session txns with no staged writes on this table
        // (HNSW, like ART, only reflects this txn's writes at commit).
        if self.txn_forces_slow_reads_for_table(&table_name) {
            return Ok(None);
        }

        // Identify which operand is the indexed column and which is the query
        // vector. pgvector writes `col <=> $1`, but `$1 <=> col` is equally
        // valid and distance is symmetric for all three metrics.
        let column_name = |expr: &LogicalExpr| -> Option<String> {
            if let LogicalExpr::Column { name, .. } = expr {
                if scan_schema.get_column_index(name).is_some() {
                    return Some(name.clone());
                }
            }
            None
        };
        let (col_name, query_expr): (String, &LogicalExpr) = if let Some(name) = column_name(left) {
            (name, right.as_ref())
        } else if let Some(name) = column_name(right) {
            (name, left.as_ref())
        } else {
            return Ok(None);
        };

        // The query side must be a constant we can resolve right now (literal
        // or bound parameter) — not another column, which would make this a
        // row-dependent distance the index can't serve.
        let query_vec = match self.resolve_const_query_vector(query_expr)? {
            Some(v) => v,
            None => return Ok(None),
        };

        // Find an HNSW index on (table, column) whose metric matches the
        // operator. A cosine index can't answer an L2 ORDER BY correctly.
        let vector_indexes = storage.vector_indexes();
        // A failed hook can leave a graph stale even after all writers finish.
        // Keep the exact row scan until reopen or a proven graph rebuild.
        if vector_indexes.hook_error_generation(&table_name) != Some(0) {
            return Ok(None);
        }
        #[cfg(all(test, feature = "vector-search"))]
        ann_publication_tests::run_hook("before_ticket");
        // A graph and the rows fetched through it must describe one publication.
        // The census detects a writer still in flight; the two generations also
        // detect a writer that starts AND finishes during this ANN attempt.
        let row_epoch = storage.row_locks().table_epoch(&table_name);
        let schema_generation = storage.schema_generation();
        let Some(vector_ticket) = vector_indexes.publication_ticket() else {
            return Ok(None);
        };
        let publication_is_current = || {
            !storage.has_uncommitted_writes_for_table(&table_name)
                && !storage.row_locks().changed_since(&table_name, row_epoch)
                && storage.schema_generation() == schema_generation
                && vector_indexes.publication_is_current(vector_ticket)
                && vector_indexes.hook_error_generation(&table_name) == Some(0)
                && self
                    .transaction
                    .is_none_or(|txn| storage.table_unchanged_since(&table_name, txn.snapshot_id()))
        };
        let decline_changed_publication = || {
            if crate::storage::layout_epochs::statement_may_retry() {
                Ok(None)
            } else {
                Err(crate::storage::layout_epochs::layout_changed(&table_name))
            }
        };
        if !publication_is_current() {
            return decline_changed_publication();
        }
        let mut chosen: Option<(String, bool)> = None;
        for index_name in vector_indexes.find_indexes(&table_name, &col_name) {
            if let Ok(meta) = vector_indexes.get_metadata(&index_name) {
                if meta.distance_metric() == metric && meta.dimension() == query_vec.len() {
                    let is_quantized = matches!(meta.index_type, crate::storage::VectorIndexType::Quantized(_));
                    chosen = Some((index_name, is_quantized));
                    break;
                }
            }
        }
        let Some((index_name, is_quantized)) = chosen else {
            return Ok(None);
        };
        let vec_col_idx = scan_schema.get_column_index(&col_name);

        // Pull k = limit + offset neighbours, already ordered ascending by
        // distance, then load the full tuples by row_id.
        //
        // R5.V5: deletes leave tombstones in the HNSW graph (hnsw_rs cannot
        // physically remove entries) and rows can also vanish without index
        // maintenance (TRUNCATE, restored data dirs). Both would shrink a
        // plain k-fetch below LIMIT. Over-fetch with a margin, drop dead
        // row_ids (tombstone-filtered by the index, or `get_row_by_id` →
        // None), and if still short retry once at the index's full physical
        // size — so deletes never starve the LIMIT while live rows remain.
        let k_target = limit.saturating_add(offset);
        // Small indexes are served EXACTLY by the brute-force scan fallback:
        // tiny hnsw graphs (bulk-built or tombstone-heavy) can miss live
        // nodes regardless of ef_search, and an exact scan over <=256 rows
        // is microseconds anyway.
        const SMALL_INDEX_EXACT_THRESHOLD: usize = 256;
        if vector_indexes
            .index_live_size(&index_name)
            .is_none_or(|live| live <= SMALL_INDEX_EXACT_THRESHOLD)
        {
            return Ok(None);
        }
        let physical_size = vector_indexes
            .index_physical_size(&index_name)
            .unwrap_or(k_target)
            .max(k_target);
        let mut fetch_k = if is_quantized {
            k_target.saturating_mul(4).max(200).min(physical_size)
        } else {
            k_target
                .saturating_mul(2)
                .max(k_target.saturating_add(16))
                .min(physical_size)
        };

        // R5.V4 post-filter: evaluate the WHERE predicate on each candidate
        // tuple with the same evaluator `FilterOperator` uses, so semantics
        // (NULL handling, coercions) are identical to the brute-force path.
        let post_filter = post_predicate.map(|pred| {
            let evaluator = crate::sql::Evaluator::with_parameters(scan_schema.clone(), self.parameters.clone());
            let bound = evaluator.bind(pred);
            (evaluator, bound)
        });
        // The filtered path only serves answers found by a strict-subset
        // over-fetch (see the escalation note in the loop); without headroom
        // between the base fetch and the index size there is nothing to
        // over-fetch from, so let the brute-force path handle it.
        if post_filter.is_some() && fetch_k >= physical_size {
            return Ok(None);
        }

        let mut results: Vec<(u64, f32)> = Vec::new();
        let mut tuples: Vec<Tuple> = Vec::new();
        let mut surviving_adc: Vec<f32> = Vec::new();
        // Candidate count of the previous round: when a wider fetch stops
        // producing more candidates the graph search has saturated —
        // hnsw_rs's beam can terminate well below the requested k on
        // unfavourable topologies — and escalating further cannot surface
        // anything new.
        let mut prev_candidates = 0usize;
        loop {
            results.clear();
            tuples.clear();
            surviving_adc.clear();
            let neighbours = match vector_indexes.search(&index_name, &query_vec, fetch_k) {
                Ok(neighbours) => neighbours,
                Err(_) if !publication_is_current() => return decline_changed_publication(),
                Err(error) => return Err(error),
            };
            let candidates = neighbours.len();
            let last_adc = neighbours.last().map(|n| n.1);
            #[cfg(all(test, feature = "vector-search"))]
            ann_publication_tests::run_hook("after_candidates");
            for (row_id, distance) in neighbours {
                let tuple = match storage.get_row_by_id(&table_name, row_id, scan_schema.as_ref()) {
                    Ok(Some(tuple)) => tuple,
                    Ok(None) => continue,
                    Err(_) if !publication_is_current() => return decline_changed_publication(),
                    Err(error) => return Err(error),
                };
                if let Some((evaluator, pred)) = &post_filter {
                    match evaluator.evaluate(pred, &tuple)? {
                        crate::Value::Boolean(true) => {}
                        crate::Value::Boolean(false) | crate::Value::Null => continue,
                        other => {
                            // Same error FilterOperator raises for the
                            // brute-force path: behaviour stays identical.
                            return Err(Error::query_execution(format!(
                                "Filter predicate must evaluate to boolean, got: {:?}",
                                other
                            )));
                        }
                    }
                }
                let exact_dist = if is_quantized {
                    match vec_col_idx.and_then(|idx| tuple.values.get(idx)) {
                        Some(crate::Value::Vector(v)) if v.len() == query_vec.len() => {
                            crate::storage::exact_distance(metric, &query_vec, v)
                        }
                        _ => f32::INFINITY,
                    }
                } else {
                    distance
                };
                results.push((row_id, exact_dist));
                tuples.push(tuple);
                surviving_adc.push(distance);
                if !is_quantized && results.len() >= k_target {
                    break;
                }
            }
            if results.len() >= k_target {
                let adc_boundary_tied = is_quantized
                    && k_target > 0
                    && candidates == fetch_k
                    && fetch_k < physical_size
                    && surviving_adc
                        .get(k_target - 1)
                        .zip(last_adc)
                        .is_some_and(|(kth_adc, last)| kth_adc.total_cmp(&last) == std::cmp::Ordering::Equal);
                if adc_boundary_tied {
                    if post_filter.is_some() {
                        if candidates <= prev_candidates {
                            return Ok(None);
                        }
                        let next = fetch_k.saturating_mul(4);
                        if next >= physical_size {
                            return Ok(None);
                        }
                        prev_candidates = candidates;
                        fetch_k = next;
                        continue;
                    }
                    fetch_k = physical_size;
                    continue;
                }
                break;
            }
            match &post_filter {
                // R5.V4 selectivity guard: escalate the over-fetch while the
                // filter keeps fewer than k rows, but only while a wider
                // round can actually produce more candidates AND stays a
                // strict subset of the index. A full-size graph search is
                // NOT exact — HNSW recall misses nodes even at
                // k = physical_size — so the "fetch everything" round could
                // silently drop matching rows precisely when the filter is
                // selective and every match counts. Saturated or exhausted
                // queries are handed back to the brute-force scan+sort
                // path, which is exact by construction.
                Some(_) => {
                    if candidates <= prev_candidates {
                        return Ok(None);
                    }
                    let next = if results.is_empty() {
                        // No selectivity signal yet — escalate blind.
                        fetch_k.saturating_mul(4)
                    } else {
                        // Selectivity-aware: `results.len()` of `candidates`
                        // matched, so ~`k_target * candidates / matches`
                        // candidates should contain k matches. Take a 2x
                        // safety margin, and never less than doubling, so
                        // one more round usually settles it.
                        candidates
                            .saturating_mul(k_target)
                            .checked_div(results.len())
                            .unwrap_or(usize::MAX)
                            .saturating_mul(2)
                            .max(fetch_k.saturating_mul(2))
                    };
                    if next >= physical_size {
                        return Ok(None);
                    }
                    prev_candidates = candidates;
                    fetch_k = next;
                }
                // Unfiltered misses are tombstone-driven and rare — one
                // retry at the full physical size settles them (pre-V4
                // behaviour, V5 semantics).
                None => {
                    if fetch_k >= physical_size {
                        // The full-size round still came up short. A short
                        // result is correct when the index genuinely holds
                        // fewer live rows than the LIMIT — unless `NULLS LAST`
                        // could pad remaining slots with NULL-vector rows, or
                        // more live rows exist in the index (saturated beam).
                        if has_nulls_last_guard
                            || vector_indexes
                                .index_live_size(&index_name)
                                .is_some_and(|live| live > results.len())
                        {
                            return Ok(None);
                        }
                        break;
                    }
                    fetch_k = physical_size;
                }
            }
        }

        if is_quantized && !results.is_empty() {
            let mut paired: Vec<((u64, f32), Tuple)> = results.into_iter().zip(tuples).collect();
            paired.sort_by(|(a, _), (b, _)| a.1.total_cmp(&b.1));
            paired.truncate(k_target);
            (results, tuples) = paired.into_iter().unzip();
        }

        tracing::debug!(
            "vector kNN fast path: index '{}' on {}.{} ({:?}) served {} of {} requested neighbours (fetch_k {})",
            index_name,
            table_name,
            col_name,
            metric,
            tuples.len(),
            k_target,
            fetch_k,
        );

        let scan: Box<dyn PhysicalOperator> = Box::new(VectorScanOperator::new(
            table_name.clone(),
            scan_schema.clone(),
            results,
            tuples,
        ));

        // Re-apply the Project we peeled off, if any.
        let after_project: Box<dyn PhysicalOperator> = match project_wrap {
            Some((exprs, aliases)) => {
                let materialised: Vec<LogicalExpr> = exprs
                    .iter()
                    .map(|e| self.materialize_subqueries(e))
                    .collect::<Result<Vec<_>>>()?;
                Box::new(
                    ProjectOperator::new(scan, materialised, aliases.to_vec(), false, self.parameters.clone())
                        .with_timeout(self.timeout_ctx.clone()),
                )
            }
            None => scan,
        };

        #[cfg(all(test, feature = "vector-search"))]
        ann_publication_tests::run_hook("after_rows");
        // Every candidate row and any projected subquery is materialized before
        // validation. A volatile effect ends retries; never repeat it in a scan.
        if !publication_is_current() {
            return decline_changed_publication();
        }
        #[cfg(all(test, feature = "vector-search"))]
        ann_publication_tests::note_served();

        // VectorScanOperator already returns at most k rows ordered by
        // ascending distance; the LimitOperator applies the offset skip and
        // final limit.
        Ok(Some(Box::new(
            LimitOperator::new(after_project, limit, offset).with_timeout(self.timeout_ctx.clone()),
        )))
    }

    /// Resolve an expression that should be a constant query vector (a vector
    /// literal, a `[...]`-string literal, or a bound `$N` parameter) into a
    /// concrete `Vec<f32>`. Returns `Ok(None)` for anything row-dependent or
    /// not vector-shaped so the caller can fall back to the scan path.
    fn resolve_const_query_vector(&self, expr: &crate::sql::LogicalExpr) -> Result<Option<Vec<f32>>> {
        use crate::sql::LogicalExpr;
        let value = match expr {
            LogicalExpr::Literal(v) => v.clone(),
            LogicalExpr::Parameter { index } => match self.parameters.get(index.saturating_sub(1)) {
                Some(v) => v.clone(),
                None => return Ok(None),
            },
            // `$1::vector` / `'[...]'::vector` — unwrap the cast and resolve
            // the inner constant; the value is already vector-shaped.
            LogicalExpr::Cast { expr, .. } => return self.resolve_const_query_vector(expr),
            _ => return Ok(None),
        };
        Ok(value_to_query_vector(&value))
    }

    fn direct_topk_filtered_schema(
        &self,
        table_name: &String,
        alias: &Option<String>,
        schema: &Arc<Schema>,
    ) -> Result<Option<(String, Arc<Schema>)>> {
        let Some(storage) = self.storage else {
            return Ok(None);
        };
        let not_plain_table = if storage.is_branch_active() {
            storage.mv_catalog().view_exists(table_name)? || !storage.catalog().table_exists(table_name)?
        } else {
            !matches!(storage.cached_table_kind(table_name)?, crate::storage::TableKind::Table)
        };
        if self.get_cte(table_name).is_some() || not_plain_table {
            return Ok(None);
        }
        let current = storage.catalog().get_table_schema(table_name)?;
        scan::refuse_plan_of_another_layout(storage, table_name, table_name, schema, &current)?;
        let source_name = alias.as_ref().unwrap_or(table_name);
        let mut scan_schema = current;
        for column in &mut scan_schema.columns {
            column.source_table = Some(source_name.clone());
            column.source_table_name = Some(table_name.clone());
        }
        Ok(Some((table_name.clone(), Arc::new(scan_schema))))
    }

    #[allow(clippy::type_complexity)]
    fn direct_topk_project_spec_with_range<'p>(
        &self,
        input: &'p LogicalPlan,
        sort_exprs: &[crate::sql::LogicalExpr],
    ) -> Result<Option<(DirectTopKProjectSpec, Option<&'p crate::sql::LogicalExpr>)>> {
        let extract_scan_and_pred = |node: &'p LogicalPlan| -> Result<
            Option<(
                String,
                Arc<Schema>,
                &Option<Vec<usize>>,
                Option<&'p crate::sql::LogicalExpr>,
            )>,
        > {
            match node {
                LogicalPlan::Scan { projection, .. } => Ok(self
                    .direct_topk_scan_schema(node)?
                    .map(|(t, s)| (t, s, projection, None))),
                LogicalPlan::FilteredScan {
                    table_name,
                    alias,
                    schema,
                    projection,
                    predicate,
                    as_of,
                } if as_of.is_none() => Ok(self
                    .direct_topk_filtered_schema(table_name, alias, schema)?
                    .map(|(t, s)| (t, s, projection, predicate.as_ref()))),
                LogicalPlan::Filter {
                    input: inner,
                    predicate,
                } => Ok(self.direct_topk_scan_schema(inner.as_ref())?.map(|(t, s)| {
                    let projection = match inner.as_ref() {
                        LogicalPlan::Scan { projection, .. } => projection,
                        _ => &None,
                    };
                    (t, s, projection, Some(predicate))
                })),
                _ => Ok(None),
            }
        };

        match input {
            LogicalPlan::Project {
                input: inner,
                exprs,
                aliases,
                distinct: false,
                distinct_on: None,
                source_alias: None,
            } => {
                let scan_input = match inner.as_ref() {
                    LogicalPlan::Sort { input, .. } => input.as_ref(),
                    other => other,
                };
                let Some((table_name, scan_schema, _, range_pred)) = extract_scan_and_pred(scan_input)? else {
                    return Ok(None);
                };
                let mut output_columns = Vec::with_capacity(exprs.len());
                for expr in exprs {
                    let Some(idx) = direct_expr_column_index(&scan_schema, expr) else {
                        return Ok(None);
                    };
                    output_columns.push(idx);
                }
                let output_schema = Arc::new(Schema {
                    columns: output_columns
                        .iter()
                        .enumerate()
                        .filter_map(|(idx, &base_idx)| {
                            scan_schema.columns.get(base_idx).map(|base| {
                                let mut column = base.clone();
                                if let Some(alias) = aliases.get(idx).filter(|alias| !alias.is_empty()) {
                                    column.name = alias.clone();
                                }
                                column.source_table = None;
                                column.source_table_name = None;
                                column.primary_key = false;
                                column.unique = false;
                                column
                            })
                        })
                        .collect(),
                });
                if output_schema.columns.len() != output_columns.len() {
                    return Ok(None);
                }
                let sort_columns = if matches!(inner.as_ref(), LogicalPlan::Sort { .. }) {
                    let mut cols = Vec::with_capacity(sort_exprs.len());
                    for expr in sort_exprs {
                        let Some(idx) = direct_expr_column_index(&scan_schema, expr) else {
                            return Ok(None);
                        };
                        cols.push(idx);
                    }
                    cols
                } else {
                    let Some(cols) = resolve_sort_columns_to_base(sort_exprs, &output_schema, &output_columns) else {
                        return Ok(None);
                    };
                    cols
                };
                Ok(Some((
                    DirectTopKProjectSpec {
                        table_name,
                        scan_schema,
                        output_schema,
                        output_columns,
                        sort_columns,
                    },
                    range_pred,
                )))
            }
            other => {
                let Some((table_name, scan_schema, projection, range_pred)) = extract_scan_and_pred(other)? else {
                    return Ok(None);
                };
                let output_columns: Vec<usize> = projection
                    .clone()
                    .unwrap_or_else(|| (0..scan_schema.columns.len()).collect());
                let output_schema = Arc::new(Schema {
                    columns: output_columns
                        .iter()
                        .filter_map(|&idx| scan_schema.columns.get(idx).cloned())
                        .collect(),
                });
                if output_schema.columns.len() != output_columns.len() {
                    return Ok(None);
                }
                let Some(sort_columns) = resolve_sort_columns_to_base(sort_exprs, &output_schema, &output_columns)
                else {
                    return Ok(None);
                };
                Ok(Some((
                    DirectTopKProjectSpec {
                        table_name,
                        scan_schema,
                        output_schema,
                        output_columns,
                        sort_columns,
                    },
                    range_pred,
                )))
            }
        }
    }

    fn direct_topk_scan_schema(&self, input: &LogicalPlan) -> Result<Option<(String, Arc<Schema>)>> {
        let Some(storage) = self.storage else {
            return Ok(None);
        };
        let LogicalPlan::Scan {
            table_name,
            alias,
            schema,
            as_of,
            ..
        } = input
        else {
            return Ok(None);
        };
        if as_of.is_some() {
            return Ok(None);
        }
        self.direct_topk_filtered_schema(table_name, alias, schema)
    }

    /// R5.V4: resolve the plan under a kNN Sort to a base-table scan plus an
    /// optional row-local WHERE predicate for post-filtering ANN candidates.
    ///
    /// Accepted shapes (all reading a single real table):
    ///   * `Scan`                 — unfiltered kNN (pre-V4 behaviour)
    ///   * `Filter(Scan)`         — WHERE the optimizer left at executor level
    ///   * `FilteredScan`         — WHERE pushed to storage
    ///   * `Filter(FilteredScan)` — pushable + residual conjuncts split
    ///
    /// Any predicate must pass [`Self::is_simple_knn_filter`] so that
    /// post-applying it to candidate tuples is guaranteed equivalent to the
    /// brute-force scan path. Returns `None` for every other shape so the
    /// caller falls back to scan+sort.
    fn knn_scan_with_filter(
        &self,
        input: &LogicalPlan,
    ) -> Result<Option<(String, Arc<Schema>, Option<crate::sql::LogicalExpr>)>> {
        use crate::sql::{BinaryOperator, LogicalExpr};

        // Peel one optional executor-level Filter off the top.
        let (residual, scan_plan): (Option<&LogicalExpr>, &LogicalPlan) = match input {
            LogicalPlan::Filter {
                input: inner,
                predicate,
            } => (Some(predicate), inner.as_ref()),
            other => (None, other),
        };

        let (table_name, scan_schema, pushed): (String, Arc<Schema>, Option<&LogicalExpr>) = match scan_plan {
            LogicalPlan::Scan { .. } => match self.direct_topk_scan_schema(scan_plan)? {
                Some((table_name, scan_schema)) => (table_name, scan_schema, None),
                None => return Ok(None),
            },
            LogicalPlan::FilteredScan {
                table_name,
                alias,
                schema,
                predicate,
                as_of,
                ..
            } => {
                // Mirrors the `direct_topk_scan_schema` eligibility checks
                // for the storage-pushdown scan variant.
                let Some(storage) = self.storage else {
                    return Ok(None);
                };
                if as_of.is_some()
                    || self.get_cte(table_name).is_some()
                    || storage.mv_catalog().view_exists(table_name)?
                    || !storage.catalog().table_exists(table_name)?
                {
                    return Ok(None);
                }
                let current = storage.catalog().get_table_schema(table_name)?;
                scan::refuse_plan_of_another_layout(storage, table_name, table_name, schema, &current)?;
                let source_name = alias.as_ref().unwrap_or(table_name);
                let mut scan_schema = current;
                for column in &mut scan_schema.columns {
                    column.source_table = Some(source_name.clone());
                    column.source_table_name = Some(table_name.clone());
                }
                (table_name.clone(), Arc::new(scan_schema), predicate.as_ref())
            }
            _ => return Ok(None),
        };

        // Recombine the pushed-down and residual conjuncts; the fast path
        // evaluates the whole predicate itself against candidate tuples.
        let combined: Option<LogicalExpr> = match (pushed, residual) {
            (None, None) => None,
            (Some(p), None) => Some(p.clone()),
            (None, Some(r)) => Some(r.clone()),
            (Some(p), Some(r)) => Some(LogicalExpr::BinaryExpr {
                left: Box::new(p.clone()),
                op: BinaryOperator::And,
                right: Box::new(r.clone()),
            }),
        };
        if let Some(pred) = &combined {
            if !Self::is_simple_knn_filter(pred, scan_schema.as_ref()) {
                return Ok(None);
            }
        }
        Ok(Some((table_name, scan_schema, combined)))
    }

    /// A predicate the kNN fast path may post-apply to candidate tuples:
    /// `column <cmp> constant` (either operand order; constant = literal or
    /// bound parameter) where the column resolves in the scan schema, or a
    /// conjunction (`AND`) of such comparisons. Everything else — OR, NOT,
    /// LIKE, functions, subqueries, column-vs-column — sends the query back
    /// to the brute-force path.
    fn is_simple_knn_filter(expr: &crate::sql::LogicalExpr, schema: &Schema) -> bool {
        use crate::sql::{BinaryOperator, LogicalExpr};

        let is_const = |e: &LogicalExpr| matches!(e, LogicalExpr::Literal(_) | LogicalExpr::Parameter { .. });
        let is_column = |e: &LogicalExpr| {
            if let LogicalExpr::Column { table, name } = e {
                schema.get_qualified_column_index(table.as_deref(), name).is_some()
            } else {
                false
            }
        };
        match expr {
            LogicalExpr::BinaryExpr { left, op, right } => match op {
                BinaryOperator::And => {
                    Self::is_simple_knn_filter(left, schema) && Self::is_simple_knn_filter(right, schema)
                }
                BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq => (is_column(left) && is_const(right)) || (is_const(left) && is_column(right)),
                _ => false,
            },
            _ => false,
        }
    }

    /// Materialize IN subqueries by executing them and converting to InList
    ///
    /// This allows the evaluator to handle IN expressions without needing
    /// access to the storage engine.
    pub(crate) fn materialize_subqueries(&self, expr: &crate::sql::LogicalExpr) -> Result<crate::sql::LogicalExpr> {
        self.materialize_subqueries_inner(expr, false)
    }

    /// [`Self::materialize_subqueries`] for a JOIN's ON condition (GH#29 c6,
    /// m1). Identical, except that a scalar subquery the engine cannot
    /// execute here — a CORRELATED one — is REFUSED instead of standing in as
    /// NULL. Substituting NULL turns `a JOIN b ON a.id = b.id AND a.x =
    /// (SELECT max(x) FROM c WHERE c.k = a.k)` into a condition that is never
    /// true: silently zero rows, where the engine used to raise the
    /// evaluator's error. Silent wrong rows are never acceptable; the
    /// drizzle-compatibility fallback stays on every other path.
    ///
    /// GH#29 (c7, M5): the refusal is keyed on CORRELATION, detected
    /// structurally by [`scalar_subquery_is_correlated`], not on "this
    /// subquery failed while we were building a join". Candidate 6 keyed it
    /// on the flag, so EVERY failure of a scalar subquery in an ON condition
    /// — a missing table (42P01), a division by zero, a type error — was
    /// reported as `0A000 correlated subquery in JOIN ... ON is not
    /// supported` with the real diagnostic discarded into a debug trace.
    pub(crate) fn materialize_join_subqueries(
        &self,
        expr: &crate::sql::LogicalExpr,
    ) -> Result<crate::sql::LogicalExpr> {
        self.materialize_subqueries_inner(expr, true)
    }

    /// Nested reads share the owning statement's transaction and remaining
    /// deadline. A fresh executor must not fall back to committed/current rows.
    fn once_subquery_executor(&self) -> Executor<'a> {
        let mut executor = if let Some(storage) = self.storage {
            Executor::with_storage(storage)
        } else {
            Executor::new()
        }
        .with_parameters(self.parameters.clone());
        executor.cte_context = self.cte_context.clone();
        executor.transaction = self.transaction;
        executor.snapshot_of.clone_from(&self.snapshot_of);
        executor.own_snapshot = self.own_snapshot;
        executor.may_run_again = self.may_run_again;
        executor.timeout_ctx = self.timeout_ctx.clone();
        executor
    }

    /// Legacy introspection may substitute NULL/false for unsupported nested
    /// expressions. Storage failures (including quarantined-table reads),
    /// statement refusals, cancellation and deadlines must reach the caller,
    /// including before JOIN fallback mapping.
    fn is_subquery_control_error(error: &Error) -> bool {
        matches!(
            error,
            Error::Storage(_) | Error::QueryTimeout(_) | Error::QueryCancelled(_)
        ) || matches!(error, Error::Raised { sqlstate, .. } if sqlstate == "21000")
            || error.is_applied_publication_failure()
            || crate::storage::layout_epochs::is_layout_changed(error)
    }

    fn materialize_subqueries_inner(
        &self,
        expr: &crate::sql::LogicalExpr,
        refuse_correlated_scalar: bool,
    ) -> Result<crate::sql::LogicalExpr> {
        use crate::sql::LogicalExpr;

        crate::stack_guard::check()?;
        match expr {
            LogicalExpr::InSubquery {
                expr: inner_expr,
                subquery,
                negated,
            } => {
                // Execute the subquery to get the list of values
                let mut subquery_executor = self.once_subquery_executor();

                let results = subquery_executor.execute(subquery)?;

                // Materialize the inner expression as well
                if let Some((op, all, real_left)) = super::quantified::unpack_subquery_lhs(inner_expr) {
                    let materialized_left = self.materialize_subqueries_inner(real_left, refuse_correlated_scalar)?;
                    return Ok(super::quantified::pack_materialized_subquery_quantified(
                        super::planner::QUANTIFIED_MARKER_FUNCTION,
                        op,
                        all,
                        materialized_left,
                        results,
                    ));
                }
                let materialized_inner = self.materialize_subqueries_inner(inner_expr, refuse_correlated_scalar)?;

                // Use HashSet for large IN lists (O(1) lookup instead of O(N) linear scan)
                if results.len() > 16 {
                    let value_set: std::collections::HashSet<crate::Value> = results
                        .iter()
                        .filter_map(|tuple| tuple.values.first().cloned())
                        .collect();
                    Ok(LogicalExpr::InSet {
                        expr: Box::new(materialized_inner),
                        values: value_set,
                        negated: *negated,
                    })
                } else {
                    let list: Vec<LogicalExpr> = results
                        .iter()
                        .filter_map(|tuple| tuple.values.first().map(|v| LogicalExpr::Literal(v.clone())))
                        .collect();
                    Ok(LogicalExpr::InList {
                        expr: Box::new(materialized_inner),
                        list,
                        negated: *negated,
                    })
                }
            }
            LogicalExpr::ScalarSubquery { subquery } => {
                // Execute the subquery once. A scalar subquery returns
                // the first column of the first row (or NULL if the
                // query returns zero rows). This branch runs at plan
                // build time, so it only handles UNCORRELATED scalar
                // subqueries — the UPDATE executor calls
                // `materialize_scalar_subquery_with_outer` before
                // per-row evaluation when correlation is involved.
                // v05.4: a subquery that names the OUTER row by the real name
                // of its own aliased table (`(SELECT MAX(a.grp) FROM acct AS a
                // WHERE a.grp = acct.grp)` in `… acct JOIN other ON …`) does
                // not fail when run once: the real-name fallback reads
                // `acct.grp` as `a.grp` and the term silently compares with a
                // whole-table result. It is correlated; refuse it as such.
                if refuse_correlated_scalar && scalar_subquery_reads_outer_by_real_name(subquery) {
                    return Err(crate::sql::scope::correlated_join_subquery_unsupported());
                }
                let mut subquery_executor = self.once_subquery_executor();

                // KanttBan #23 phase 2.10: same fallback as
                // correlated EXISTS (phase 2.5b) — when the inner
                // SELECT references an outer column we can't resolve
                // (e.g. `(SELECT oid FROM pg_class WHERE relname =
                // tc.table_name)` in drizzle's info_schema query),
                // swallow the error and return NULL. Genuine
                // correlated-subquery support needs nested-loop or
                // dependent rewrite; this lets drizzle keep going
                // (the JOIN evaluates with the NULL on one side →
                // ON-clause is false → no match).
                let results = match subquery_executor.execute(subquery) {
                    Ok(r) => r,
                    Err(error) if Self::is_subquery_control_error(&error) => return Err(error),
                    // GH#29 (c6, m1 / c7, M5): in a JOIN's ON condition the
                    // NULL stand-in is a silent wrong answer (the term is
                    // never true, so the join loses rows with no diagnostic).
                    // A CORRELATED subquery — one referencing a column no
                    // scope inside it provides — is refused with the SQLSTATE
                    // the missing feature deserves; every OTHER failure
                    // propagates with its own message and SQLSTATE.
                    Err(e) if refuse_correlated_scalar => {
                        if scalar_subquery_is_correlated(subquery) {
                            tracing::debug!("Correlated scalar subquery in a JOIN ... ON condition failed ({e})");
                            return Err(crate::sql::scope::correlated_join_subquery_unsupported());
                        }
                        return Err(e);
                    }
                    Err(e) => {
                        tracing::debug!("Correlated scalar subquery failed ({e}); falling back to NULL");
                        Vec::new()
                    }
                };
                let value = if results.len() > 1 {
                    return Err(Error::sql_state(
                        "21000",
                        "more than one row returned by a subquery used as an expression",
                    ));
                } else {
                    results
                        .first()
                        .and_then(|tuple| tuple.values.first().cloned())
                        .unwrap_or(crate::Value::Null)
                };
                Ok(LogicalExpr::Literal(value))
            }
            LogicalExpr::Exists { subquery, negated } => {
                // In JOIN ... ON, the condition is materialized once before
                // either join input is scanned. A correlated EXISTS / NOT EXISTS
                // cannot be evaluated accurately once without an outer row;
                // refuse it with 0A000 (just like correlated scalar subqueries
                // in JOIN ... ON) instead of silently swallowing the error to
                // false/true and returning wrong join rows.
                if refuse_correlated_scalar
                    && (scalar_subquery_reads_outer_by_real_name(subquery)
                        || scalar_subquery_is_correlated(subquery))
                {
                    return Err(crate::sql::scope::correlated_join_subquery_unsupported());
                }

                // Execute the subquery to check if any rows exist
                let mut subquery_executor = self.once_subquery_executor();

                // Non-JOIN paths (e.g. SELECT-list introspection CASE WHEN EXISTS ...)
                // retain the legacy fallback when an outer column cannot be resolved.
                let results = match subquery_executor.execute(subquery) {
                    Ok(r) => r,
                    Err(error) if Self::is_subquery_control_error(&error) => return Err(error),
                    Err(e) if refuse_correlated_scalar => {
                        if scalar_subquery_is_correlated(subquery) {
                            tracing::debug!("Correlated EXISTS subquery in a JOIN ... ON condition failed ({e})");
                            return Err(crate::sql::scope::correlated_join_subquery_unsupported());
                        }
                        return Err(e);
                    }
                    Err(e) => {
                        tracing::debug!(
                            "Correlated EXISTS subquery failed ({e}); falling back to false. \
                             True correlated-subquery support is tracked as future work."
                        );
                        Vec::new()
                    }
                };

                // EXISTS returns true if subquery returns any rows
                let exists = !results.is_empty();
                let result = if *negated { !exists } else { exists };

                Ok(LogicalExpr::Literal(crate::Value::Boolean(result)))
            }
            // Recursively process compound expressions
            LogicalExpr::BinaryExpr { left, op, right } => Ok(LogicalExpr::BinaryExpr {
                left: Box::new(self.materialize_subqueries_inner(left, refuse_correlated_scalar)?),
                op: *op,
                right: Box::new(self.materialize_subqueries_inner(right, refuse_correlated_scalar)?),
            }),
            LogicalExpr::Cast { expr, data_type } => Ok(LogicalExpr::Cast {
                expr: Box::new(self.materialize_subqueries_inner(expr, refuse_correlated_scalar)?),
                data_type: data_type.clone(),
            }),
            LogicalExpr::ScalarFunction { fun, args } => Ok(LogicalExpr::ScalarFunction {
                fun: fun.clone(),
                args: args
                    .iter()
                    .map(|expr| self.materialize_subqueries_inner(expr, refuse_correlated_scalar))
                    .collect::<Result<Vec<_>>>()?,
            }),
            LogicalExpr::InSet { expr, values, negated } => Ok(LogicalExpr::InSet {
                expr: Box::new(self.materialize_subqueries_inner(expr, refuse_correlated_scalar)?),
                values: values.clone(),
                negated: *negated,
            }),
            LogicalExpr::UnaryExpr { op, expr: inner } => Ok(LogicalExpr::UnaryExpr {
                op: *op,
                expr: Box::new(self.materialize_subqueries_inner(inner, refuse_correlated_scalar)?),
            }),
            LogicalExpr::IsNull { expr: inner, is_null } => Ok(LogicalExpr::IsNull {
                expr: Box::new(self.materialize_subqueries_inner(inner, refuse_correlated_scalar)?),
                is_null: *is_null,
            }),
            LogicalExpr::Between {
                expr: inner,
                low,
                high,
                negated,
            } => Ok(LogicalExpr::Between {
                expr: Box::new(self.materialize_subqueries_inner(inner, refuse_correlated_scalar)?),
                low: Box::new(self.materialize_subqueries_inner(low, refuse_correlated_scalar)?),
                high: Box::new(self.materialize_subqueries_inner(high, refuse_correlated_scalar)?),
                negated: *negated,
            }),
            LogicalExpr::InList {
                expr: inner,
                list,
                negated,
            } => {
                let materialized_list: Result<Vec<LogicalExpr>> = list
                    .iter()
                    .map(|e| self.materialize_subqueries_inner(e, refuse_correlated_scalar))
                    .collect();
                Ok(LogicalExpr::InList {
                    expr: Box::new(self.materialize_subqueries_inner(inner, refuse_correlated_scalar)?),
                    list: materialized_list?,
                    negated: *negated,
                })
            }
            LogicalExpr::Case {
                expr: operand,
                when_then,
                else_result,
            } => {
                let materialized_operand = if let Some(op) = operand {
                    Some(Box::new(
                        self.materialize_subqueries_inner(op, refuse_correlated_scalar)?,
                    ))
                } else {
                    None
                };
                let materialized_when_then: Result<Vec<(LogicalExpr, LogicalExpr)>> = when_then
                    .iter()
                    .map(|(w, t)| {
                        Ok((
                            self.materialize_subqueries_inner(w, refuse_correlated_scalar)?,
                            self.materialize_subqueries_inner(t, refuse_correlated_scalar)?,
                        ))
                    })
                    .collect();
                let materialized_else = if let Some(e) = else_result {
                    Some(Box::new(
                        self.materialize_subqueries_inner(e, refuse_correlated_scalar)?,
                    ))
                } else {
                    None
                };
                Ok(LogicalExpr::Case {
                    expr: materialized_operand,
                    when_then: materialized_when_then?,
                    else_result: materialized_else,
                })
            }
            LogicalExpr::AggregateFunction { fun, args, distinct } => Ok(LogicalExpr::AggregateFunction {
                fun: fun.clone(),
                args: args
                    .iter()
                    .map(|e| self.materialize_subqueries_inner(e, refuse_correlated_scalar))
                    .collect::<Result<Vec<_>>>()?,
                distinct: *distinct,
            }),
            LogicalExpr::WindowFunction {
                fun,
                args,
                partition_by,
                order_by,
                frame,
            } => Ok(LogicalExpr::WindowFunction {
                fun: fun.clone(),
                args: args
                    .iter()
                    .map(|e| self.materialize_subqueries_inner(e, refuse_correlated_scalar))
                    .collect::<Result<Vec<_>>>()?,
                partition_by: partition_by
                    .iter()
                    .map(|e| self.materialize_subqueries_inner(e, refuse_correlated_scalar))
                    .collect::<Result<Vec<_>>>()?,
                order_by: order_by
                    .iter()
                    .map(|(e, asc)| Ok((self.materialize_subqueries_inner(e, refuse_correlated_scalar)?, *asc)))
                    .collect::<Result<Vec<_>>>()?,
                frame: frame.clone(),
            }),
            LogicalExpr::Tuple { items } => Ok(LogicalExpr::Tuple {
                items: items
                    .iter()
                    .map(|e| self.materialize_subqueries_inner(e, refuse_correlated_scalar))
                    .collect::<Result<Vec<_>>>()?,
            }),
            LogicalExpr::ArraySubscript { array, index } => Ok(LogicalExpr::ArraySubscript {
                array: Box::new(self.materialize_subqueries_inner(array, refuse_correlated_scalar)?),
                index: Box::new(self.materialize_subqueries_inner(index, refuse_correlated_scalar)?),
            }),
            // For other expressions, return as-is
            _ => Ok(expr.clone()),
        }
    }

    // ============================ Correlated subqueries ============================
    // `materialize_subqueries` runs once at plan-build time with no outer row, so a
    // CORRELATED subquery (one referencing an outer column) errors and is swallowed
    // to false/NULL. Such a subquery is evaluated per outer row: the columns it takes
    // from that row are replaced by the row's values (`outer_refs`), then it is
    // executed. See the Filter arm.

    /// Aggregate pushdown cannot evaluate dependent predicates. Decline before
    /// materializing any subquery; ordinary scan/filter owns its evaluation.
    pub(crate) fn expr_contains_subquery(expr: &crate::sql::LogicalExpr) -> bool {
        use crate::sql::LogicalExpr as E;
        match expr {
            E::Exists { .. } | E::ScalarSubquery { .. } | E::InSubquery { .. } => true,
            E::BinaryExpr { left, right, .. } => {
                Self::expr_contains_subquery(left) || Self::expr_contains_subquery(right)
            }
            E::UnaryExpr { expr, .. } | E::IsNull { expr, .. } | E::Cast { expr, .. } | E::InSet { expr, .. } => {
                Self::expr_contains_subquery(expr)
            }
            E::Between { expr, low, high, .. } => {
                Self::expr_contains_subquery(expr)
                    || Self::expr_contains_subquery(low)
                    || Self::expr_contains_subquery(high)
            }
            E::InList { expr, list, .. } => {
                Self::expr_contains_subquery(expr) || list.iter().any(Self::expr_contains_subquery)
            }
            E::ScalarFunction { args, .. } | E::AggregateFunction { args, .. } => {
                args.iter().any(Self::expr_contains_subquery)
            }
            E::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                args.iter().any(Self::expr_contains_subquery)
                    || partition_by.iter().any(Self::expr_contains_subquery)
                    || order_by.iter().any(|(e, _)| Self::expr_contains_subquery(e))
            }
            E::Case {
                expr,
                when_then,
                else_result,
            } => {
                expr.as_ref().is_some_and(|expr| Self::expr_contains_subquery(expr))
                    || when_then
                        .iter()
                        .any(|(when, then)| Self::expr_contains_subquery(when) || Self::expr_contains_subquery(then))
                    || else_result
                        .as_ref()
                        .is_some_and(|expr| Self::expr_contains_subquery(expr))
            }
            E::Tuple { items } => items.iter().any(Self::expr_contains_subquery),
            E::ArraySubscript { array, index } => {
                Self::expr_contains_subquery(array) || Self::expr_contains_subquery(index)
            }
            E::Column { .. }
            | E::Literal(_)
            | E::DefaultValue
            | E::Wildcard
            | E::Parameter { .. }
            | E::NewRow { .. }
            | E::OldRow { .. }
            | E::BoundColumn { .. } => false,
        }
    }

    /// Every relation/alias name visible at the top of `plan`'s `FROM` level,
    /// stopping at `Project { source_alias: Some(_) }` (derived tables / views).
    fn from_visible_names(plan: &LogicalPlan) -> Vec<String> {
        match plan {
            LogicalPlan::Scan { alias, table_name, .. } | LogicalPlan::FilteredScan { alias, table_name, .. } => {
                vec![alias.clone().unwrap_or_else(|| table_name.clone())]
            }
            LogicalPlan::TableFunction {
                alias, function_name, ..
            } => vec![alias.clone().unwrap_or_else(|| function_name.clone())],
            LogicalPlan::Project {
                source_alias: Some(derived),
                ..
            } => vec![derived.clone()],
            LogicalPlan::Project {
                input,
                source_alias: None,
                ..
            }
            | LogicalPlan::Filter { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::LockRows { input, .. }
            | LogicalPlan::ViewAsOwner { input, .. } => Self::from_visible_names(input),
            LogicalPlan::Join { left, right, .. } => {
                let mut names = Self::from_visible_names(left);
                names.extend(Self::from_visible_names(right));
                names
            }
            LogicalPlan::With { query, .. } => Self::from_visible_names(query),
            _ => Vec::new(),
        }
    }

    /// Stamped schema and visible relation/alias names provided by `plan` at the
    /// current query level.
    fn inner_scope(plan: &LogicalPlan) -> Option<(Schema, Vec<String>)> {
        match plan {
            LogicalPlan::Scan {
                schema,
                projection,
                alias,
                table_name,
                ..
            }
            | LogicalPlan::FilteredScan {
                schema,
                projection,
                alias,
                table_name,
                ..
            } => {
                let visible = alias.clone().unwrap_or_else(|| table_name.clone());
                let proj_schema = if let Some(indices) = projection {
                    let columns = indices.iter().filter_map(|&i| schema.columns.get(i).cloned()).collect();
                    Schema { columns }
                } else {
                    (**schema).clone()
                };
                let stamped = scan::schema_with_source(&proj_schema, &visible, table_name);
                Some((stamped, vec![visible]))
            }
            LogicalPlan::TableFunction {
                alias, function_name, ..
            } => {
                let visible = alias.clone().unwrap_or_else(|| function_name.clone());
                let mut s = (*plan.schema()).clone();
                for col in &mut s.columns {
                    if col.source_table.is_none() {
                        col.source_table = Some(visible.clone());
                    }
                }
                Some((s, vec![visible]))
            }
            LogicalPlan::Project {
                source_alias: Some(derived),
                ..
            } => Some(((*plan.schema()).clone(), vec![derived.clone()])),
            LogicalPlan::Project {
                input,
                source_alias: None,
                ..
            } => {
                let mut columns = Vec::new();
                let names = if let Some((in_schema, in_names)) = Self::inner_scope(input) {
                    columns.extend(in_schema.columns);
                    in_names
                } else {
                    Vec::new()
                };
                columns.extend(plan.schema().columns.iter().cloned());
                Some((Schema { columns }, names))
            }
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::LockRows { input, .. }
            | LogicalPlan::ViewAsOwner { input, .. } => Self::inner_scope(input),
            LogicalPlan::Aggregate { input, .. } => {
                let mut columns = Vec::new();
                let names = if let Some((in_schema, in_names)) = Self::inner_scope(input) {
                    columns.extend(in_schema.columns);
                    in_names
                } else {
                    Vec::new()
                };
                columns.extend(plan.schema().columns.iter().cloned());
                Some((Schema { columns }, names))
            }
            LogicalPlan::Join { left, right, .. } => {
                let mut columns = Vec::new();
                let mut names = Vec::new();
                if let Some((ls, ln)) = Self::inner_scope(left) {
                    columns.extend(ls.columns);
                    names.extend(ln);
                }
                if let Some((rs, rn)) = Self::inner_scope(right) {
                    columns.extend(rs.columns);
                    names.extend(rn);
                }
                Some((Schema { columns }, names))
            }
            LogicalPlan::With { query, .. } => Self::inner_scope(query),
            LogicalPlan::Union { .. }
            | LogicalPlan::Intersect { .. }
            | LogicalPlan::Except { .. }
            | LogicalPlan::DualScan => Some(((*plan.schema()).clone(), Vec::new())),
            _ => None,
        }
    }

    /// True if `plan` scans or references `cte_name` anywhere (including nested
    /// joins, set operations, CTEs, or subquery expressions). Conservatively returns
    /// `true` on unrecognized plan/expr variants so recursive anchor splitting stays sound.
    fn plan_references_cte_name(plan: &LogicalPlan, cte_name: &str) -> bool {
        use crate::sql::LogicalExpr as E;

        enum Item<'a> {
            Plan(&'a LogicalPlan),
            Expr(&'a E),
        }

        let mut stack = vec![Item::Plan(plan)];
        while let Some(item) = stack.pop() {
            match item {
                Item::Plan(cur) => match cur {
                    LogicalPlan::Scan { table_name, .. } => {
                        if table_name == cte_name {
                            return true;
                        }
                    }
                    LogicalPlan::FilteredScan {
                        table_name, predicate, ..
                    } => {
                        if table_name == cte_name {
                            return true;
                        }
                        if let Some(p) = predicate {
                            stack.push(Item::Expr(p));
                        }
                    }
                    LogicalPlan::DualScan | LogicalPlan::SystemView { .. } => {}
                    LogicalPlan::Filter { input, predicate } => {
                        stack.push(Item::Plan(input));
                        stack.push(Item::Expr(predicate));
                    }
                    LogicalPlan::Project {
                        input,
                        exprs,
                        distinct_on,
                        ..
                    } => {
                        stack.push(Item::Plan(input));
                        for e in exprs {
                            stack.push(Item::Expr(e));
                        }
                        if let Some(es) = distinct_on {
                            for e in es {
                                stack.push(Item::Expr(e));
                            }
                        }
                    }
                    LogicalPlan::Aggregate {
                        input,
                        group_by,
                        aggr_exprs,
                        having,
                    } => {
                        stack.push(Item::Plan(input));
                        for e in group_by.iter().chain(aggr_exprs.iter()) {
                            stack.push(Item::Expr(e));
                        }
                        if let Some(e) = having {
                            stack.push(Item::Expr(e));
                        }
                    }
                    LogicalPlan::Sort { input, exprs, .. } => {
                        stack.push(Item::Plan(input));
                        for e in exprs {
                            stack.push(Item::Expr(e));
                        }
                    }
                    LogicalPlan::Limit { input, .. } | LogicalPlan::LockRows { input, .. } => {
                        stack.push(Item::Plan(input));
                    }
                    LogicalPlan::Join { left, right, on, .. } => {
                        stack.push(Item::Plan(right));
                        stack.push(Item::Plan(left));
                        if let Some(e) = on {
                            stack.push(Item::Expr(e));
                        }
                    }
                    LogicalPlan::Union { left, right, .. }
                    | LogicalPlan::Intersect { left, right, .. }
                    | LogicalPlan::Except { left, right, .. } => {
                        stack.push(Item::Plan(right));
                        stack.push(Item::Plan(left));
                    }
                    LogicalPlan::With { ctes, query, .. } => {
                        stack.push(Item::Plan(query));
                        for (_, p, _) in ctes {
                            stack.push(Item::Plan(p));
                        }
                    }
                    _ => return true,
                },
                Item::Expr(expr) => match expr {
                    E::Exists { subquery, .. } | E::ScalarSubquery { subquery } | E::InSubquery { subquery, .. } => {
                        stack.push(Item::Plan(subquery));
                        if let E::InSubquery { expr, .. } = expr {
                            stack.push(Item::Expr(expr));
                        }
                    }
                    E::BinaryExpr { left, right, .. } => {
                        stack.push(Item::Expr(right));
                        stack.push(Item::Expr(left));
                    }
                    E::UnaryExpr { expr, .. }
                    | E::IsNull { expr, .. }
                    | E::Cast { expr, .. }
                    | E::InSet { expr, .. } => {
                        stack.push(Item::Expr(expr));
                    }
                    E::Between { expr, low, high, .. } => {
                        stack.push(Item::Expr(high));
                        stack.push(Item::Expr(low));
                        stack.push(Item::Expr(expr));
                    }
                    E::InList { expr, list, .. } => {
                        stack.push(Item::Expr(expr));
                        for e in list {
                            stack.push(Item::Expr(e));
                        }
                    }
                    E::ScalarFunction { args, .. } | E::AggregateFunction { args, .. } => {
                        for e in args {
                            stack.push(Item::Expr(e));
                        }
                    }
                    E::Case {
                        expr,
                        when_then,
                        else_result,
                    } => {
                        if let Some(e) = expr {
                            stack.push(Item::Expr(e));
                        }
                        for (w, t) in when_then {
                            stack.push(Item::Expr(w));
                            stack.push(Item::Expr(t));
                        }
                        if let Some(e) = else_result {
                            stack.push(Item::Expr(e));
                        }
                    }
                    E::Column { .. } | E::BoundColumn { .. } | E::Literal(_) | E::Parameter { .. } | E::Wildcard => {}
                    _ => return true,
                },
            }
        }
        false
    }

    /// True if `expr` contains a correlated subquery (vs the predicate's `outer` schema).
    fn expr_has_correlated_subquery(&self, expr: &crate::sql::LogicalExpr, outer: &Schema) -> bool {
        outer_refs::has_correlated_subquery(expr, outer_refs::Outer::row_of(outer))
    }

    /// Execute the right-hand plan of a `LATERAL` join for one outer `row`.
    pub(super) fn execute_lateral_right(&self, right: &LogicalPlan, outer: &Schema, row: &Tuple) -> Result<Vec<Tuple>> {
        let bound = outer_refs::bound_to_row(right, outer_refs::Outer::row_of(outer), row);
        let mut ex = if let Some(s) = self.storage {
            Executor::with_storage(s)
        } else {
            Executor::new()
        }
        .with_parameters(self.parameters.clone());
        ex.cte_context = self.cte_context.clone();
        ex.transaction = self.transaction;
        ex.snapshot_of.clone_from(&self.snapshot_of);
        ex.own_snapshot = self.own_snapshot;
        ex.may_run_again = self.may_run_again;
        ex.timeout_ctx = self.timeout_ctx.clone();
        ex.execute(&bound)
    }

    /// Like `materialize_subqueries`, but evaluates each subquery for a specific
    /// OUTER row (binding free outer refs first), so correlated subqueries are
    /// correct. Preserve inner execution errors, including layout fences: an
    /// error cannot stand in for an empty EXISTS or a successful NOT EXISTS.
    fn materialize_subqueries_with_outer(
        &self,
        expr: &crate::sql::LogicalExpr,
        outer: &Schema,
        row: &Tuple,
    ) -> Result<crate::sql::LogicalExpr> {
        use crate::sql::LogicalExpr as E;
        let run = |plan: &LogicalPlan| -> Result<Vec<Tuple>> {
            let bound = outer_refs::bound_to_row(plan, outer_refs::Outer::row_of(outer), row);
            let mut ex = if let Some(s) = self.storage {
                Executor::with_storage(s)
            } else {
                Executor::new()
            }
            .with_parameters(self.parameters.clone());
            // Carry materialized CTEs so a correlated subquery can reference a
            // WITH relation defined in the outer query (e.g. EXISTS over a CTE).
            ex.cte_context = self.cte_context.clone();
            // Dependent reads belong to the same transaction/snapshot and use
            // the statement's remaining deadline, not a fresh timeout budget.
            ex.transaction = self.transaction;
            ex.snapshot_of.clone_from(&self.snapshot_of);
            ex.own_snapshot = self.own_snapshot;
            ex.may_run_again = self.may_run_again;
            ex.timeout_ctx = self.timeout_ctx.clone();
            ex.execute(&bound)
        };
        match expr {
            E::InSubquery {
                expr: inner_expr,
                subquery,
                negated,
            } => {
                let results = run(subquery)?;
                if let Some((op, all, real_left)) = super::quantified::unpack_subquery_lhs(inner_expr) {
                    let materialized_left = self.materialize_subqueries_with_outer(real_left, outer, row)?;
                    return Ok(super::quantified::pack_materialized_subquery_quantified(
                        super::planner::QUANTIFIED_MARKER_FUNCTION,
                        op,
                        all,
                        materialized_left,
                        results,
                    ));
                }
                let materialized_inner = self.materialize_subqueries_with_outer(inner_expr, outer, row)?;
                let list: Vec<E> = results
                    .iter()
                    .filter_map(|t| t.values.first().map(|v| E::Literal(v.clone())))
                    .collect();
                Ok(E::InList {
                    expr: Box::new(materialized_inner),
                    list,
                    negated: *negated,
                })
            }
            E::ScalarSubquery { subquery } => {
                let results = run(subquery)?;
                if results.len() > 1 {
                    return Err(Error::sql_state(
                        "21000",
                        "more than one row returned by a subquery used as an expression",
                    ));
                }
                let value = results
                    .first()
                    .and_then(|t| t.values.first().cloned())
                    .unwrap_or(crate::Value::Null);
                Ok(E::Literal(value))
            }
            E::Exists { subquery, negated } => {
                let exists = !run(subquery)?.is_empty();
                Ok(E::Literal(crate::Value::Boolean(if *negated {
                    !exists
                } else {
                    exists
                })))
            }
            E::BinaryExpr { left, op, right } => Ok(E::BinaryExpr {
                left: Box::new(self.materialize_subqueries_with_outer(left, outer, row)?),
                op: *op,
                right: Box::new(self.materialize_subqueries_with_outer(right, outer, row)?),
            }),
            E::Cast { expr, data_type } => Ok(E::Cast {
                expr: Box::new(self.materialize_subqueries_with_outer(expr, outer, row)?),
                data_type: data_type.clone(),
            }),
            E::ScalarFunction { fun, args } => Ok(E::ScalarFunction {
                fun: fun.clone(),
                args: args
                    .iter()
                    .map(|expr| self.materialize_subqueries_with_outer(expr, outer, row))
                    .collect::<Result<Vec<_>>>()?,
            }),
            E::AggregateFunction { fun, args, distinct } => Ok(E::AggregateFunction {
                fun: fun.clone(),
                args: args
                    .iter()
                    .map(|expr| self.materialize_subqueries_with_outer(expr, outer, row))
                    .collect::<Result<Vec<_>>>()?,
                distinct: *distinct,
            }),
            E::WindowFunction {
                fun,
                args,
                partition_by,
                order_by,
                frame,
            } => Ok(E::WindowFunction {
                fun: fun.clone(),
                args: args
                    .iter()
                    .map(|expr| self.materialize_subqueries_with_outer(expr, outer, row))
                    .collect::<Result<Vec<_>>>()?,
                partition_by: partition_by
                    .iter()
                    .map(|expr| self.materialize_subqueries_with_outer(expr, outer, row))
                    .collect::<Result<Vec<_>>>()?,
                order_by: order_by
                    .iter()
                    .map(|(expr, asc)| Ok((self.materialize_subqueries_with_outer(expr, outer, row)?, *asc)))
                    .collect::<Result<Vec<_>>>()?,
                frame: frame.clone(),
            }),
            E::InSet { expr, values, negated } => Ok(E::InSet {
                expr: Box::new(self.materialize_subqueries_with_outer(expr, outer, row)?),
                values: values.clone(),
                negated: *negated,
            }),
            E::UnaryExpr { op, expr: inner } => Ok(E::UnaryExpr {
                op: *op,
                expr: Box::new(self.materialize_subqueries_with_outer(inner, outer, row)?),
            }),
            E::IsNull { expr: inner, is_null } => Ok(E::IsNull {
                expr: Box::new(self.materialize_subqueries_with_outer(inner, outer, row)?),
                is_null: *is_null,
            }),
            E::Between {
                expr: inner,
                low,
                high,
                negated,
            } => Ok(E::Between {
                expr: Box::new(self.materialize_subqueries_with_outer(inner, outer, row)?),
                low: Box::new(self.materialize_subqueries_with_outer(low, outer, row)?),
                high: Box::new(self.materialize_subqueries_with_outer(high, outer, row)?),
                negated: *negated,
            }),
            E::InList {
                expr: inner,
                list,
                negated,
            } => {
                let ml: Result<Vec<E>> = list
                    .iter()
                    .map(|e| self.materialize_subqueries_with_outer(e, outer, row))
                    .collect();
                Ok(E::InList {
                    expr: Box::new(self.materialize_subqueries_with_outer(inner, outer, row)?),
                    list: ml?,
                    negated: *negated,
                })
            }
            E::Case {
                expr: operand,
                when_then,
                else_result,
            } => {
                let mo = match operand {
                    Some(op) => Some(Box::new(self.materialize_subqueries_with_outer(op, outer, row)?)),
                    None => None,
                };
                let mwt: Result<Vec<(E, E)>> = when_then
                    .iter()
                    .map(|(w, t)| {
                        Ok((
                            self.materialize_subqueries_with_outer(w, outer, row)?,
                            self.materialize_subqueries_with_outer(t, outer, row)?,
                        ))
                    })
                    .collect();
                let me = match else_result {
                    Some(e) => Some(Box::new(self.materialize_subqueries_with_outer(e, outer, row)?)),
                    None => None,
                };
                Ok(E::Case {
                    expr: mo,
                    when_then: mwt?,
                    else_result: me,
                })
            }
            E::Tuple { items } => Ok(E::Tuple {
                items: items
                    .iter()
                    .map(|e| self.materialize_subqueries_with_outer(e, outer, row))
                    .collect::<Result<Vec<_>>>()?,
            }),
            E::ArraySubscript { array, index } => Ok(E::ArraySubscript {
                array: Box::new(self.materialize_subqueries_with_outer(array, outer, row)?),
                index: Box::new(self.materialize_subqueries_with_outer(index, outer, row)?),
            }),
            _ => Ok(expr.clone()),
        }
    }

    fn count_star_schema_operator(count: i64) -> Box<dyn PhysicalOperator> {
        Box::new(MaterializedOperator::new(
            vec![crate::Tuple::new(vec![crate::Value::Int8(count)])],
            count_star_schema(),
        ))
    }

    /// True when `table_name` is served by the planner-backed
    /// [`SystemViewRegistry`](crate::sql::phase3::SystemViewRegistry)
    /// (`information_schema.*`, `pg_class`, `pg_indexes`, …) rather than by a
    /// physical table in storage.
    ///
    /// Every storage-metadata aggregate fast path in this file keys on the
    /// scan's table name and then asks STORAGE for the answer
    /// (`count_table_rows`, `aggregate_columnar_columns`,
    /// `try_aggregate_row_columns`, the PK-cardinality probes). A registry
    /// view has no physical table, and storage reports "no rows" for an
    /// unknown table instead of erroring — so `SELECT count(*) FROM
    /// information_schema.tables` answered `0` and `SELECT table_schema,
    /// count(*) FROM information_schema.columns GROUP BY table_schema`
    /// answered nothing at all, on every route. That is exactly the
    /// "introspecting clients see less schema than exists" defect: an ORM or
    /// migration tool asking how many tables exist was told none did.
    ///
    /// Declining here makes those plans fall through to the generic
    /// `AggregateOperator`, which consumes the rows `scan::handle_scan`
    /// materialises from the registry — the same rows a plain `SELECT *`
    /// returns. This is the ONE place that rule lives; do not re-derive it
    /// per fast path.
    ///
    /// The scan an alias of a dictionary view expands to carries the marked
    /// name of its canonical view (`sql::dict::reserved::CANONICAL_SCAN_MARKER`):
    /// it is registry-backed too, and has no physical table either.
    fn is_registry_backed_system_view(table_name: &str) -> bool {
        let name = crate::sql::dict::reserved::canonical_scan_target(table_name).unwrap_or(table_name);
        crate::sql::phase3::SystemViewRegistry::shared().is_system_view(name)
    }

    fn fast_path_storage_table_name(&self, table_name: &str) -> Result<String> {
        let Some(storage) = self.storage else {
            return Ok(table_name.to_string());
        };

        let mv_catalog = storage.mv_catalog();
        if !mv_catalog.view_exists(table_name)? {
            return Ok(table_name.to_string());
        }

        let mv_data_table = crate::storage::MaterializedViewCatalog::mv_data_table_name(table_name);
        if !storage.catalog().table_exists(&mv_data_table)? {
            return Err(Error::query_execution(format!(
                "Materialized view '{}' exists but has never been refreshed. Run: REFRESH MATERIALIZED VIEW {}",
                table_name, table_name
            )));
        }

        Ok(mv_data_table)
    }

    fn count_distinct_schema_operator(
        count: i64,
        group_by: &[crate::sql::LogicalExpr],
        aggr_exprs: &[crate::sql::LogicalExpr],
        input_schema: &Schema,
    ) -> Box<dyn PhysicalOperator> {
        Box::new(MaterializedOperator::new(
            vec![crate::Tuple::new(vec![crate::Value::Int8(count)])],
            AggregateOperator::output_schema(group_by, aggr_exprs, input_schema),
        ))
    }

    fn try_count_pk_cardinality(
        &mut self,
        input: &LogicalPlan,
        group_by: &[crate::sql::LogicalExpr],
        aggr_exprs: &[crate::sql::LogicalExpr],
        having: &Option<crate::sql::LogicalExpr>,
    ) -> Result<Option<Box<dyn PhysicalOperator>>> {
        use crate::sql::logical_plan::AggregateFunction;
        use crate::sql::LogicalExpr;

        // R2.3: transaction check is per-table once the scan target is known.
        if !group_by.is_empty() || having.is_some() || aggr_exprs.len() != 1 || self.txn_forces_slow_reads() {
            return Ok(None);
        }
        let storage = match self.storage {
            Some(storage) => storage,
            None => return Ok(None),
        };
        if storage.is_branch_active() {
            return Ok(None);
        }

        let LogicalExpr::AggregateFunction {
            fun: AggregateFunction::Count,
            args,
            distinct: _,
        } = &aggr_exprs[0]
        else {
            return Ok(None);
        };
        if args.len() != 1 {
            return Ok(None);
        }
        let Some(arg) = args.first() else {
            return Ok(None);
        };
        if matches!(arg, LogicalExpr::Wildcard) {
            return Ok(None);
        }

        let Some((table_name, schema, predicate, as_of)) = Self::columnar_aggregate_input(input) else {
            return Ok(None);
        };
        if as_of.is_some() || self.get_cte(table_name).is_some() || self.txn_forces_slow_reads_for_table(table_name) {
            return Ok(None);
        }

        let Some(arg_idx) = Self::identity_pk_count_distinct_index(arg, schema) else {
            return Ok(None);
        };
        let Some(pk_col) = schema.columns.get(arg_idx).filter(|col| col.primary_key) else {
            return Ok(None);
        };
        if schema.columns.iter().filter(|col| col.primary_key).count() != 1 {
            return Ok(None);
        }

        let count_table_name = self.fast_path_storage_table_name(table_name)?;
        // R2.3: `table_name` may be a materialized view resolved to its
        // backing data table — staged writes are attributed to the latter.
        if self.txn_forces_slow_reads_for_table(&count_table_name) {
            return Ok(None);
        }
        let count = match predicate {
            None => storage.count_table_rows(&count_table_name)?,
            Some(predicate) => match self.count_single_pk_predicate(&count_table_name, schema, pk_col, predicate)? {
                Some(count) => count,
                None => return Ok(None),
            },
        };

        Ok(Some(Self::count_distinct_schema_operator(
            count as i64,
            group_by,
            aggr_exprs,
            schema,
        )))
    }

    fn try_count_star_pk_cardinality(&mut self, input: &LogicalPlan) -> Result<Option<Box<dyn PhysicalOperator>>> {
        let storage = match self.storage {
            Some(storage) => storage,
            None => return Ok(None),
        };
        if self.txn_forces_slow_reads() || storage.is_branch_active() {
            return Ok(None);
        }

        let Some((table_name, schema, predicate, as_of)) = Self::columnar_aggregate_input(input) else {
            return Ok(None);
        };
        let Some(predicate) = predicate else {
            return Ok(None);
        };
        if as_of.is_some() || self.get_cte(table_name).is_some() || self.txn_forces_slow_reads_for_table(table_name) {
            return Ok(None);
        }

        let mut pk_cols = schema.columns.iter().filter(|col| col.primary_key);
        let pk_col = match (pk_cols.next(), pk_cols.next()) {
            (Some(col), None) => col,
            _ => return Ok(None),
        };
        let count_table_name = self.fast_path_storage_table_name(table_name)?;
        if self.txn_forces_slow_reads_for_table(&count_table_name) {
            return Ok(None);
        }
        let Some(count) = self.count_single_pk_predicate(&count_table_name, schema, pk_col, predicate)? else {
            return Ok(None);
        };

        Ok(Some(Self::count_star_schema_operator(count as i64)))
    }

    fn count_single_pk_predicate(
        &mut self,
        table_name: &str,
        schema: &Schema,
        pk_col: &crate::Column,
        predicate: &crate::sql::LogicalExpr,
    ) -> Result<Option<usize>> {
        let storage = match self.storage {
            Some(storage) => storage,
            None => return Ok(None),
        };
        if storage.is_branch_active() {
            return Ok(None);
        }
        // ISOLATION GATE (sprinter ca2bd77d03d8): both arms below answer from
        // the PK ART index, which is maintained eagerly and therefore carries
        // rows another transaction has staged but not committed for THIS table
        // (and is already missing rows it has staged for deletion).
        // `txn_forces_slow_reads*` above only knows about THIS executor's
        // transaction; this knows about every other one. Declining falls through
        // to the planner path, which reads through row storage.
        if storage.has_uncommitted_writes_for_table(table_name) {
            return Ok(None);
        }
        if Self::expr_contains_subquery(predicate) {
            return Ok(None);
        }
        let predicate = self.materialize_subqueries(predicate)?;
        if let Some((lower, upper)) = self.pk_int_range_from_predicate(&predicate, &pk_col.name, &pk_col.data_type) {
            return storage.count_table_pk_int_range_with_schema(table_name, schema, lower, upper);
        }
        let count = self.count_single_pk_in_list(table_name, pk_col, &predicate)?;
        // Re-check after the per-key `pk_index_contains` probes, for a
        // transaction that armed the census while they ran.
        if storage.has_uncommitted_writes_for_table(table_name) {
            return Ok(None);
        }
        Ok(count)
    }

    fn identity_pk_count_distinct_index(expr: &crate::sql::LogicalExpr, schema: &Schema) -> Option<usize> {
        use crate::sql::{BinaryOperator, LogicalExpr};
        use crate::Value;

        fn is_integer_zero(expr: &LogicalExpr) -> bool {
            matches!(
                expr,
                LogicalExpr::Literal(Value::Int2(0) | Value::Int4(0) | Value::Int8(0))
            )
        }

        let idx = match expr {
            LogicalExpr::Column { .. } => Self::column_expr_index(expr, schema)?,
            LogicalExpr::BinaryExpr {
                left,
                op: BinaryOperator::Plus,
                right,
            } if is_integer_zero(right) => Self::column_expr_index(left, schema)?,
            LogicalExpr::BinaryExpr {
                left,
                op: BinaryOperator::Plus,
                right,
            } if is_integer_zero(left) => Self::column_expr_index(right, schema)?,
            _ => return None,
        };
        let column = schema.columns.get(idx)?;
        // sprinter f32ba64c00a7: shared with the NULL-PK auto-fill, so "which
        // primary keys the row-id allocator owns" has one definition.
        if column.primary_key && crate::is_identity_pk_type(&column.data_type) {
            Some(idx)
        } else {
            None
        }
    }

    fn count_single_pk_in_list(
        &self,
        table_name: &str,
        pk_col: &crate::Column,
        predicate: &crate::sql::LogicalExpr,
    ) -> Result<Option<usize>> {
        use crate::sql::LogicalExpr;

        let LogicalExpr::InList {
            expr,
            list,
            negated: false,
        } = predicate
        else {
            return Ok(None);
        };
        if !Self::expr_matches_column(expr, &pk_col.name) {
            return Ok(None);
        }
        let storage = match self.storage {
            Some(storage) => storage,
            None => return Ok(None),
        };

        // Tiny literal IN lists are common in the scan/count microbenchmarks.
        // Avoid building a HashSet and cloning encoded ART keys; a short
        // linear duplicate check is cheaper and preserves SQL IN de-dup
        // semantics.
        let mut seen_keys: Vec<Vec<u8>> = Vec::with_capacity(list.len().min(8));
        for item in list {
            let Some(value) = self.pk_in_list_value(item, &pk_col.data_type) else {
                return Ok(None);
            };
            if matches!(value, crate::Value::Null) {
                continue;
            }
            let key = crate::storage::ArtIndexManager::encode_key(std::slice::from_ref(&value));
            if seen_keys.iter().any(|seen| seen == &key) {
                continue;
            }
            seen_keys.push(key);
        }

        let mut count = 0usize;
        for key in &seen_keys {
            match storage.art_indexes().pk_index_contains(table_name, key) {
                Some(true) => count += 1,
                Some(false) => {}
                None => return Ok(None),
            }
        }
        Ok(Some(count))
    }

    /// Build the ART probe key for one `IN (…)` element, or `None` if this
    /// element has no valid encoding for the PK column — in which case
    /// [`Self::count_single_pk_in_list`] declines the pushdown entirely and the
    /// count falls back to scan + predicate evaluation.
    fn pk_in_list_value(&self, expr: &crate::sql::LogicalExpr, pk_type: &crate::DataType) -> Option<crate::Value> {
        use crate::sql::LogicalExpr;

        let value = match expr {
            LogicalExpr::Literal(value) => value.clone(),
            LogicalExpr::Parameter { index } => self.parameters.get(index.saturating_sub(1)).cloned()?,
            _ => return None,
        };

        // One rule for every type, shared with the UPDATE/DELETE PK point
        // lookup and with `StorageEngine::coerce_pk_value` (GH#15).
        self::coerce_literal_to_column_type(value, pk_type)
    }

    /// R2.3 item 2: apply HAVING as a post-filter over the (small) output of
    /// an aggregate pushdown, mirroring the slow path in
    /// `AggregateOperator::new` exactly: aggregate calls are rewritten to
    /// `agg_{i}` column references and groups whose predicate doesn't
    /// evaluate to `Boolean(true)` are dropped — identical semantics in and out
    /// of transactions.
    ///
    /// sprinter a3a6cc7c59d6: "and evaluation errors too" used to be part of
    /// that mirror, on BOTH sides. It is gone from both: an `Err` from the
    /// predicate is a failed statement, not a group that failed to qualify, and
    /// swallowing it turned `HAVING count(*) > $1` — which errored on every
    /// group because the evaluator carried no bind vector — into a SUCCESSFUL,
    /// EMPTY result. The bind vector is threaded here for the same reason it is
    /// threaded in `AggregateOperator::new`: this pushdown path serves the
    /// params family too, and nothing substitutes `$n` before execution there.
    /// Build an outer-correlation schema for a grouped/aggregated result row
    /// (`[group_0.., agg_0..]`) by restoring each `GROUP BY` column's original
    /// name and `source_table` metadata from `input_schema`.
    fn aggregate_having_outer_schema(
        input_schema: &Schema,
        group_by: &[crate::sql::LogicalExpr],
        output_schema: &Schema,
    ) -> Schema {
        let mut columns = output_schema.columns.clone();
        for (i, gb_expr) in group_by.iter().enumerate() {
            let Some(out_col) = columns.get_mut(i) else {
                continue;
            };
            if let crate::sql::LogicalExpr::Column { table, name } = gb_expr {
                let idx = input_schema
                    .get_qualified_column_index(table.as_deref(), name)
                    .or_else(|| input_schema.get_column_index(name));
                if let Some(in_col) = idx.and_then(|pos| input_schema.columns.get(pos)) {
                    *out_col = in_col.clone();
                } else {
                    out_col.name = name.clone();
                    if table.is_some() {
                        out_col.source_table = table.clone();
                    }
                }
            }
        }
        Schema { columns }
    }

    /// Derive the outer-correlation schema when a `Project` sits directly (or
    /// via `Sort`/`Limit`) above an `Aggregate`, so correlated subqueries in
    /// the post-aggregate `SELECT` list can resolve outer `GROUP BY` columns.
    fn project_outer_schema(&self, input: &LogicalPlan, input_schema: &Arc<Schema>) -> Arc<Schema> {
        let mut at = input;
        loop {
            match at {
                LogicalPlan::Sort { input: inner, .. } | LogicalPlan::Limit { input: inner, .. } => {
                    at = inner.as_ref();
                }
                LogicalPlan::Aggregate {
                    input: agg_input,
                    group_by,
                    ..
                } => {
                    let raw_schema = if let Some((stamped, _)) = Self::inner_scope(agg_input) {
                        Arc::new(stamped)
                    } else {
                        agg_input.schema()
                    };
                    return Arc::new(Self::aggregate_having_outer_schema(&raw_schema, group_by, input_schema));
                }
                _ => return Arc::clone(input_schema),
            }
        }
    }

    fn apply_having_post_filter(
        &mut self,
        tuples: Vec<crate::Tuple>,
        output_schema: &Arc<Schema>,
        having: &Option<crate::sql::LogicalExpr>,
        aggr_exprs: &[crate::sql::LogicalExpr],
    ) -> Result<Vec<crate::Tuple>> {
        let Some(having_expr) = having else {
            return Ok(tuples);
        };
        // Same pre-step the slow path performs before AggregateOperator::new:
        // (sub)queries in HAVING must be materialized or every group drops.
        let having_expr = self.materialize_subqueries(having_expr)?;
        let rewritten = AggregateOperator::rewrite_having_expr(&having_expr, aggr_exprs);
        let evaluator = crate::sql::Evaluator::with_parameters(output_schema.clone(), self.parameters.clone());
        let mut kept = Vec::with_capacity(tuples.len());
        for tuple in tuples {
            if matches!(evaluator.evaluate(&rewritten, &tuple)?, crate::Value::Boolean(true)) {
                kept.push(tuple);
            }
        }
        Ok(kept)
    }

    fn try_columnar_aggregate(
        &mut self,
        input: &LogicalPlan,
        group_by: &[crate::sql::LogicalExpr],
        aggr_exprs: &[crate::sql::LogicalExpr],
        having: &Option<crate::sql::LogicalExpr>,
    ) -> Result<Option<Box<dyn PhysicalOperator>>> {
        // R2.3: HAVING is handled as a post-filter; the transaction check is
        // per-table once the scan target is known.
        if self.txn_forces_slow_reads() {
            return Ok(None);
        }
        let storage = match self.storage {
            Some(storage) => storage,
            None => return Ok(None),
        };
        if storage.is_branch_active() {
            return Ok(None);
        }

        let Some((table_name, schema, predicate, as_of)) = Self::columnar_aggregate_input(input) else {
            return Ok(None);
        };
        if as_of.is_some() || self.get_cte(table_name).is_some() || self.txn_forces_slow_reads_for_table(table_name) {
            return Ok(None);
        }

        if predicate.is_some_and(Self::expr_contains_subquery)
            || having.as_ref().is_some_and(Self::expr_contains_subquery)
        {
            return Ok(None);
        }
        let predicate = predicate
            .map(|predicate| self.materialize_subqueries(predicate))
            .transpose()?;
        if predicate
            .as_ref()
            .is_some_and(|predicate| !Self::is_simple_columnar_pushdown_predicate(predicate, &self.parameters))
        {
            return Ok(None);
        }
        let analyzed_predicates = predicate
            .as_ref()
            .map(|predicate| {
                storage
                    .predicate_pushdown()
                    .analyze_predicate(predicate, schema, &self.parameters)
            })
            .unwrap_or_default();
        if predicate.is_some() && analyzed_predicates.is_empty() {
            return Ok(None);
        }

        let mut group_indices = Vec::with_capacity(group_by.len());
        for expr in group_by {
            let Some(idx) = Self::column_expr_index(expr, schema) else {
                return Ok(None);
            };
            group_indices.push(idx);
        }

        let mut aggregate_specs = Vec::with_capacity(aggr_exprs.len());
        for expr in aggr_exprs {
            let Some(spec) = Self::columnar_aggregate_spec(expr, schema) else {
                return Ok(None);
            };
            aggregate_specs.push(spec);
        }

        let mut referenced = group_indices.clone();
        referenced.extend(aggregate_specs.iter().filter_map(|spec| spec.column_index));
        referenced.extend(analyzed_predicates.iter().map(|predicate| predicate.column_index));
        referenced.sort_unstable();
        referenced.dedup();
        if referenced.is_empty()
            || referenced.iter().any(|&idx| {
                schema
                    .columns
                    .get(idx)
                    .map_or(true, |column| column.storage_mode != crate::ColumnStorageMode::Columnar)
            })
        {
            return Ok(None);
        }

        let storage_table_name = self.fast_path_storage_table_name(table_name)?;
        // R2.3: `table_name` may be a materialized view resolved to its
        // backing data table — staged writes are attributed to the latter.
        if self.txn_forces_slow_reads_for_table(&storage_table_name) {
            return Ok(None);
        }
        // Spec R5.6: decodes by the plan's layout; refused if the table has another.
        let now = storage.catalog().get_table_schema(table_name)?;
        scan::refuse_plan_of_another_layout(storage, table_name, &storage_table_name, schema, &now)?;
        let mut tuples = storage.aggregate_columnar_columns(
            &storage_table_name,
            schema,
            &group_indices,
            &aggregate_specs,
            &analyzed_predicates,
        )?;
        Self::widen_cast_min_max_outputs(&mut tuples, group_by.len(), aggr_exprs, schema);
        let output_schema = AggregateOperator::output_schema(group_by, aggr_exprs, schema);
        let tuples = self.apply_having_post_filter(tuples, &output_schema, having, aggr_exprs)?;
        Ok(Some(Box::new(MaterializedOperator::new(tuples, output_schema))))
    }

    fn try_rowstore_aggregate(
        &mut self,
        input: &LogicalPlan,
        group_by: &[crate::sql::LogicalExpr],
        aggr_exprs: &[crate::sql::LogicalExpr],
        having: &Option<crate::sql::LogicalExpr>,
    ) -> Result<Option<Box<dyn PhysicalOperator>>> {
        // R2.3: HAVING is handled as a post-filter; the transaction check is
        // per-table once the scan target is known.
        if self.txn_forces_slow_reads() {
            return Ok(None);
        }
        let storage = match self.storage {
            Some(storage) => storage,
            None => return Ok(None),
        };
        if storage.is_branch_active() {
            return Ok(None);
        }

        let Some((table_name, schema, predicate, as_of)) = Self::columnar_aggregate_input(input) else {
            return Ok(None);
        };
        if as_of.is_some() || self.get_cte(table_name).is_some() || self.txn_forces_slow_reads_for_table(table_name) {
            return Ok(None);
        }

        if predicate.is_some_and(Self::expr_contains_subquery)
            || having.as_ref().is_some_and(Self::expr_contains_subquery)
        {
            return Ok(None);
        }
        let predicate = predicate
            .map(|predicate| self.materialize_subqueries(predicate))
            .transpose()?;
        if predicate
            .as_ref()
            .is_some_and(|predicate| !Self::is_simple_columnar_pushdown_predicate(predicate, &self.parameters))
        {
            return Ok(None);
        }
        let analyzed_predicates = predicate
            .as_ref()
            .map(|predicate| {
                storage
                    .predicate_pushdown()
                    .analyze_predicate(predicate, schema, &self.parameters)
            })
            .unwrap_or_default();
        if predicate.is_some() && analyzed_predicates.is_empty() {
            return Ok(None);
        }
        if !Self::rowstore_aggregate_predicates_are_sql_safe(schema, &analyzed_predicates) {
            return Ok(None);
        }

        let mut group_indices = Vec::with_capacity(group_by.len());
        for expr in group_by {
            let Some(idx) = Self::column_expr_index(expr, schema) else {
                return Ok(None);
            };
            group_indices.push(idx);
        }

        let mut aggregate_specs = Vec::with_capacity(aggr_exprs.len());
        for expr in aggr_exprs {
            let Some(spec) = Self::columnar_aggregate_spec(expr, schema) else {
                return Ok(None);
            };
            aggregate_specs.push(spec);
        }

        let mut referenced = group_indices.clone();
        referenced.extend(aggregate_specs.iter().filter_map(|spec| spec.column_index));
        referenced.extend(analyzed_predicates.iter().map(|predicate| predicate.column_index));
        referenced.sort_unstable();
        referenced.dedup();
        if referenced.iter().any(|&idx| {
            schema
                .columns
                .get(idx)
                .map_or(true, |column| column.storage_mode != crate::ColumnStorageMode::Default)
        }) {
            return Ok(None);
        }

        let storage_table_name = self.fast_path_storage_table_name(table_name)?;
        // R2.3: `table_name` may be a materialized view resolved to its
        // backing data table — staged writes are attributed to the latter.
        if self.txn_forces_slow_reads_for_table(&storage_table_name) {
            return Ok(None);
        }
        // Spec R5.6: decodes by the plan's layout; refused if the table has another.
        let now = storage.catalog().get_table_schema(table_name)?;
        scan::refuse_plan_of_another_layout(storage, table_name, &storage_table_name, schema, &now)?;
        let simple_having = self.simple_int_having_spec(having, aggr_exprs);
        let Some((mut tuples, having_applied)) = storage.try_aggregate_row_columns_with_having(
            &storage_table_name,
            schema,
            &group_indices,
            &aggregate_specs,
            &analyzed_predicates,
            simple_having,
        )?
        else {
            return Ok(None);
        };
        Self::widen_cast_min_max_outputs(&mut tuples, group_by.len(), aggr_exprs, schema);
        let output_schema = AggregateOperator::output_schema(group_by, aggr_exprs, schema);
        let tuples = if having_applied {
            tuples
        } else {
            self.apply_having_post_filter(tuples, &output_schema, having, aggr_exprs)?
        };
        Ok(Some(Box::new(MaterializedOperator::new(tuples, output_schema))))
    }

    fn simple_int_having_spec(
        &self,
        having: &Option<crate::sql::LogicalExpr>,
        aggr_exprs: &[crate::sql::LogicalExpr],
    ) -> Option<crate::storage::SimpleIntHavingSpec> {
        use crate::sql::{BinaryOperator, LogicalExpr};
        use crate::storage::SimpleIntHavingOp;
        let LogicalExpr::BinaryExpr { left, op, right } = having.as_ref()? else {
            return None;
        };
        let match_agg = |expr: &LogicalExpr| -> Option<usize> {
            let LogicalExpr::AggregateFunction { fun, args, distinct } = expr else {
                return None;
            };
            aggr_exprs.iter().position(|ae| {
                matches!(
                    ae,
                    LogicalExpr::AggregateFunction { fun: af, args: aa, distinct: ad }
                        if af == fun && aa == args && ad == distinct
                )
            })
        };
        let match_int = |expr: &LogicalExpr| -> Option<i64> {
            match expr {
                LogicalExpr::Literal(crate::Value::Int2(v)) => Some(i64::from(*v)),
                LogicalExpr::Literal(crate::Value::Int4(v)) => Some(i64::from(*v)),
                LogicalExpr::Literal(crate::Value::Int8(v)) => Some(*v),
                LogicalExpr::Parameter { index } => match self.parameters.get(index.checked_sub(1)?)? {
                    crate::Value::Int2(v) => Some(i64::from(*v)),
                    crate::Value::Int4(v) => Some(i64::from(*v)),
                    crate::Value::Int8(v) => Some(*v),
                    _ => None,
                },
                _ => None,
            }
        };
        if let (Some(idx), Some(rhs)) = (match_agg(left), match_int(right)) {
            let h_op = match op {
                BinaryOperator::Gt => SimpleIntHavingOp::Gt,
                BinaryOperator::GtEq => SimpleIntHavingOp::Ge,
                BinaryOperator::Lt => SimpleIntHavingOp::Lt,
                BinaryOperator::LtEq => SimpleIntHavingOp::Le,
                BinaryOperator::Eq => SimpleIntHavingOp::Eq,
                _ => return None,
            };
            return Some((idx, h_op, rhs));
        }
        if let (Some(rhs), Some(idx)) = (match_int(left), match_agg(right)) {
            let h_op = match op {
                BinaryOperator::Gt => SimpleIntHavingOp::Lt,
                BinaryOperator::GtEq => SimpleIntHavingOp::Le,
                BinaryOperator::Lt => SimpleIntHavingOp::Gt,
                BinaryOperator::LtEq => SimpleIntHavingOp::Ge,
                BinaryOperator::Eq => SimpleIntHavingOp::Eq,
                _ => return None,
            };
            return Some((idx, h_op, rhs));
        }
        None
    }

    fn try_prepare_recursive_equi_step(
        &mut self,
        step_plan: &LogicalPlan,
        cte_name: &str,
        cte_schema: &Schema,
    ) -> Result<Option<RecursiveEquiStep>> {
        use crate::sql::{BinaryOperator, JoinType, LogicalExpr};

        if self.storage.is_some_and(|s| s.is_branch_active()) {
            return Ok(None);
        }
        let LogicalPlan::Project {
            input,
            exprs,
            distinct: false,
            distinct_on: None,
            ..
        } = step_plan
        else {
            return Ok(None);
        };
        let LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner,
            on: Some(condition),
            lateral: false,
        } = input.as_ref()
        else {
            return Ok(None);
        };

        let extract_rec_base =
            |side: &LogicalPlan| -> Option<(String, Option<String>, Arc<Schema>, Option<Vec<usize>>)> {
                match side {
                    LogicalPlan::Scan {
                        table_name,
                        alias,
                        schema,
                        projection,
                        as_of: None,
                    } => Some((
                        table_name.clone(),
                        alias.clone(),
                        Arc::clone(schema),
                        projection.clone(),
                    )),
                    _ => None,
                }
            };
        let (l_tbl, l_alias, l_schema, l_proj) = match extract_rec_base(left) {
            Some(v) => v,
            None => return Ok(None),
        };
        let (r_tbl, r_alias, _r_schema, r_proj) = match extract_rec_base(right) {
            Some(v) => v,
            None => return Ok(None),
        };

        let (base_plan, base_table, base_alias, base_schema, base_proj, cte_alias) = if r_tbl
            .eq_ignore_ascii_case(cte_name)
            && r_proj.is_none()
            && !l_tbl.eq_ignore_ascii_case(cte_name)
            && self.get_cte(&l_tbl).is_none()
        {
            (left.as_ref(), l_tbl, l_alias, l_schema, l_proj, r_alias)
        } else if l_tbl.eq_ignore_ascii_case(cte_name)
            && l_proj.is_none()
            && !r_tbl.eq_ignore_ascii_case(cte_name)
            && self.get_cte(&r_tbl).is_none()
        {
            (right.as_ref(), r_tbl, r_alias, _r_schema, r_proj, l_alias)
        } else {
            return Ok(None);
        };

        let LogicalExpr::BinaryExpr {
            left: cond_l,
            op: BinaryOperator::Eq,
            right: cond_r,
        } = condition
        else {
            return Ok(None);
        };
        let (
            LogicalExpr::Column {
                table: cl_t,
                name: cl_n,
            },
            LogicalExpr::Column {
                table: cr_t,
                name: cr_n,
            },
        ) = (cond_l.as_ref(), cond_r.as_ref())
        else {
            return Ok(None);
        };

        let base_source = base_alias.as_deref().unwrap_or(base_table.as_str());
        let base_full_src = scan::schema_with_source(&base_schema, base_source, &base_table);
        let base_op_schema = match &base_proj {
            Some(indices) => Arc::new(Schema {
                columns: indices
                    .iter()
                    .filter_map(|&i| base_full_src.columns.get(i).cloned())
                    .collect(),
            }),
            None => Arc::new(base_full_src),
        };
        let cte_source = cte_alias.as_deref().unwrap_or(cte_name);
        let cte_op_schema = scan::schema_with_source(cte_schema, cte_source, cte_name);

        let resolve_side = |qual: Option<&str>, name: &str| -> Option<RecSideCol> {
            let b_idx = match qual {
                Some(q) => base_op_schema.get_qualified_column_index(Some(q), name),
                None => base_op_schema.columns.iter().position(|c| c.name == name),
            };
            let c_idx = match qual {
                Some(q) => cte_op_schema.get_qualified_column_index(Some(q), name),
                None => cte_op_schema.columns.iter().position(|c| c.name == name),
            };
            match (b_idx, c_idx) {
                (Some(idx), None) => Some(RecSideCol::Base(idx)),
                (None, Some(idx)) => Some(RecSideCol::Cte(idx)),
                _ => None,
            }
        };

        let (base_key_idx, cte_key_idx) =
            match (resolve_side(cl_t.as_deref(), cl_n), resolve_side(cr_t.as_deref(), cr_n)) {
                (Some(RecSideCol::Base(b)), Some(RecSideCol::Cte(c)))
                | (Some(RecSideCol::Cte(c)), Some(RecSideCol::Base(b))) => (b, c),
                _ => return Ok(None),
            };

        let is_int_dtype = |dt: &crate::DataType| {
            matches!(
                dt,
                crate::DataType::Int2 | crate::DataType::Int4 | crate::DataType::Int8
            )
        };
        if !base_op_schema
            .columns
            .get(base_key_idx)
            .is_some_and(|c| is_int_dtype(&c.data_type))
            || !cte_op_schema
                .columns
                .get(cte_key_idx)
                .is_some_and(|c| is_int_dtype(&c.data_type))
        {
            return Ok(None);
        }

        let mut projections = Vec::with_capacity(exprs.len());
        for expr in exprs {
            match expr {
                LogicalExpr::Column { table, name } => match resolve_side(table.as_deref(), name) {
                    Some(RecSideCol::Base(idx)) => projections.push(RecursiveEquiProj::Base(idx)),
                    Some(RecSideCol::Cte(idx)) => projections.push(RecursiveEquiProj::Cte(idx)),
                    None => return Ok(None),
                },
                LogicalExpr::BinaryExpr {
                    left: add_l,
                    op: BinaryOperator::Plus,
                    right: add_r,
                } => {
                    let (col_expr, lit_val) = match (add_l.as_ref(), add_r.as_ref()) {
                        (LogicalExpr::Column { table, name }, LogicalExpr::Literal(v)) => ((table, name), v),
                        (LogicalExpr::Literal(v), LogicalExpr::Column { table, name }) => ((table, name), v),
                        _ => return Ok(None),
                    };
                    if !matches!(
                        lit_val,
                        crate::Value::Int2(_) | crate::Value::Int4(_) | crate::Value::Int8(_)
                    ) {
                        return Ok(None);
                    }
                    let Some(RecSideCol::Cte(idx)) = resolve_side(col_expr.0.as_deref(), col_expr.1) else {
                        return Ok(None);
                    };
                    projections.push(RecursiveEquiProj::CteAddInt(idx, lit_val.clone()));
                }
                _ => return Ok(None),
            }
        }

        let mut base_op = self.plan_to_operator(base_plan)?;
        let mut base_rows = Vec::new();
        while let Some(tuple) = base_op.next()? {
            base_rows.push(tuple);
        }
        let mut base_index: std::collections::HashMap<i64, Vec<usize>> =
            std::collections::HashMap::with_capacity(base_rows.len());
        for (pos, row) in base_rows.iter().enumerate() {
            match row.values.get(base_key_idx) {
                Some(crate::Value::Int2(v)) => base_index.entry(i64::from(*v)).or_default().push(pos),
                Some(crate::Value::Int4(v)) => base_index.entry(i64::from(*v)).or_default().push(pos),
                Some(crate::Value::Int8(v)) => base_index.entry(*v).or_default().push(pos),
                Some(crate::Value::Null) => {}
                _ => return Ok(None),
            }
        }

        Ok(Some(RecursiveEquiStep {
            base_rows,
            base_index,
            cte_key_idx,
            projections,
        }))
    }

    fn rowstore_aggregate_predicates_are_sql_safe(
        schema: &Schema,
        predicates: &[crate::storage::predicate_pushdown::AnalyzedPredicate],
    ) -> bool {
        use crate::storage::predicate_pushdown::PredicateOp;

        if !scan::storage_predicates_are_sql_safe(schema, predicates) {
            return false;
        }

        predicates.iter().all(|predicate| match predicate.op {
            PredicateOp::Eq
            | PredicateOp::Lt
            | PredicateOp::LtEq
            | PredicateOp::Gt
            | PredicateOp::GtEq
            | PredicateOp::Like => !matches!(predicate.value, crate::Value::Null),
            PredicateOp::Between => {
                !matches!(predicate.value, crate::Value::Null)
                    && !matches!(predicate.value2, None | Some(crate::Value::Null))
            }
            PredicateOp::In => predicate
                .value_list
                .iter()
                .all(|value| !matches!(value, crate::Value::Null)),
            PredicateOp::IsNull | PredicateOp::IsNotNull => true,
            // FilterPredicate::NotEq/NotIn treat NULL as a positive match; keep
            // SQL three-valued logic on the generic evaluator path.
            PredicateOp::NotEq => false,
        })
    }

    fn columnar_aggregate_input<'b>(
        input: &'b LogicalPlan,
    ) -> Option<(
        &'b str,
        &'b Schema,
        Option<&'b crate::sql::LogicalExpr>,
        Option<&'b crate::sql::logical_plan::AsOfClause>,
    )> {
        let resolved = Self::columnar_aggregate_scan_target(input);
        // A registry-backed system view has no physical table, so every caller
        // of this function (`try_count_pk_cardinality`,
        // `try_count_star_pk_cardinality`, `try_columnar_aggregate`,
        // `try_rowstore_aggregate`) would ask storage about a name it has
        // never heard of and be told "no rows" rather than erroring. Decline
        // once, here, so all four fall through to the generic aggregate
        // operator over the registry-materialised rows.
        if resolved.is_some_and(|(table_name, _, _, _)| Self::is_registry_backed_system_view(table_name)) {
            return None;
        }
        resolved
    }

    /// Structural half of [`Self::columnar_aggregate_input`]: recognise the
    /// scan shapes a storage-metadata aggregate can be pushed into. Callers
    /// must go through `columnar_aggregate_input`, which additionally rejects
    /// relations that storage cannot answer for.
    fn columnar_aggregate_scan_target<'b>(
        input: &'b LogicalPlan,
    ) -> Option<(
        &'b str,
        &'b Schema,
        Option<&'b crate::sql::LogicalExpr>,
        Option<&'b crate::sql::logical_plan::AsOfClause>,
    )> {
        match input {
            LogicalPlan::Scan {
                table_name,
                schema,
                projection,
                as_of,
                ..
            } if projection.is_none() => Some((table_name.as_str(), schema.as_ref(), None, as_of.as_ref())),
            LogicalPlan::FilteredScan {
                table_name,
                schema,
                projection,
                predicate,
                as_of,
                ..
            } if projection.is_none() => {
                Some((table_name.as_str(), schema.as_ref(), predicate.as_ref(), as_of.as_ref()))
            }
            LogicalPlan::Filter { input, predicate } => match input.as_ref() {
                LogicalPlan::Scan {
                    table_name,
                    schema,
                    projection,
                    as_of,
                    ..
                } if projection.is_none() => {
                    Some((table_name.as_str(), schema.as_ref(), Some(predicate), as_of.as_ref()))
                }
                _ => None,
            },
            _ => None,
        }
    }

    fn column_expr_index(expr: &crate::sql::LogicalExpr, schema: &Schema) -> Option<usize> {
        match expr {
            crate::sql::LogicalExpr::Column { table, name } => schema
                .get_qualified_column_index(table.as_deref(), name)
                .or_else(|| schema.get_column_index(name)),
            _ => None,
        }
    }

    fn widened_int_column_expr_index(expr: &crate::sql::LogicalExpr, schema: &Schema) -> Option<(usize, bool)> {
        if let Some(idx) = Self::column_expr_index(expr, schema) {
            return Some((idx, false));
        }
        if let crate::sql::LogicalExpr::Cast {
            expr: inner,
            data_type: crate::DataType::Int8,
        } = expr
        {
            let idx = Self::column_expr_index(inner, schema)?;
            let column = schema.columns.get(idx)?;
            if matches!(
                column.data_type,
                crate::DataType::Int2 | crate::DataType::Int4 | crate::DataType::Int8
            ) {
                return Some((idx, !matches!(column.data_type, crate::DataType::Int8)));
            }
        }
        None
    }

    fn widen_cast_min_max_outputs(
        tuples: &mut [crate::Tuple],
        group_len: usize,
        aggr_exprs: &[crate::sql::LogicalExpr],
        schema: &Schema,
    ) {
        use crate::sql::logical_plan::AggregateFunction;
        use crate::sql::LogicalExpr;

        let mut widen_slots = Vec::new();
        for (i, expr) in aggr_exprs.iter().enumerate() {
            if let LogicalExpr::AggregateFunction { fun, args, .. } = expr {
                if matches!(fun, AggregateFunction::Min | AggregateFunction::Max) {
                    if let Some(arg) = args.first() {
                        if matches!(Self::widened_int_column_expr_index(arg, schema), Some((_, true))) {
                            widen_slots.push(group_len + i);
                        }
                    }
                }
            }
        }
        if widen_slots.is_empty() {
            return;
        }
        for tuple in tuples {
            for &slot_idx in &widen_slots {
                if let Some(val) = tuple.values.get_mut(slot_idx) {
                    match *val {
                        crate::Value::Int2(v) => *val = crate::Value::Int8(i64::from(v)),
                        crate::Value::Int4(v) => *val = crate::Value::Int8(i64::from(v)),
                        _ => {}
                    }
                }
            }
        }
    }

    fn columnar_aggregate_spec(
        expr: &crate::sql::LogicalExpr,
        schema: &Schema,
    ) -> Option<crate::storage::ColumnarAggregateSpec> {
        use crate::sql::logical_plan::AggregateFunction;
        use crate::sql::LogicalExpr;
        use crate::storage::{ColumnarAggregateOp, ColumnarAggregateSpec};

        let LogicalExpr::AggregateFunction { fun, args, distinct } = expr else {
            return None;
        };
        if args.len() != 1 {
            return None;
        }
        let arg = args.first()?;
        match fun {
            AggregateFunction::Count if !distinct && matches!(arg, LogicalExpr::Wildcard) => {
                Some(ColumnarAggregateSpec {
                    op: ColumnarAggregateOp::CountStar,
                    column_index: None,
                })
            }
            AggregateFunction::Count if *distinct => {
                if matches!(arg, LogicalExpr::Wildcard) {
                    return None;
                }
                let (idx, _) = Self::widened_int_column_expr_index(arg, schema)?;
                Some(ColumnarAggregateSpec {
                    op: ColumnarAggregateOp::CountDistinct,
                    column_index: Some(idx),
                })
            }
            AggregateFunction::Count => {
                let (idx, _) = Self::widened_int_column_expr_index(arg, schema)?;
                Some(ColumnarAggregateSpec {
                    op: ColumnarAggregateOp::Count,
                    column_index: Some(idx),
                })
            }
            AggregateFunction::Sum if !distinct => {
                let (idx, _) = Self::widened_int_column_expr_index(arg, schema)?;
                Some(ColumnarAggregateSpec {
                    op: ColumnarAggregateOp::Sum,
                    column_index: Some(idx),
                })
            }
            AggregateFunction::Avg if !distinct => {
                let (idx, _) = Self::widened_int_column_expr_index(arg, schema)?;
                Some(ColumnarAggregateSpec {
                    op: ColumnarAggregateOp::Avg,
                    column_index: Some(idx),
                })
            }
            AggregateFunction::Min if !distinct => {
                let (idx, _) = Self::widened_int_column_expr_index(arg, schema)?;
                Some(ColumnarAggregateSpec {
                    op: ColumnarAggregateOp::Min,
                    column_index: Some(idx),
                })
            }
            AggregateFunction::Max if !distinct => {
                let (idx, _) = Self::widened_int_column_expr_index(arg, schema)?;
                Some(ColumnarAggregateSpec {
                    op: ColumnarAggregateOp::Max,
                    column_index: Some(idx),
                })
            }
            _ => None,
        }
    }

    fn is_simple_pushdown_bound_expr(expr: &crate::sql::LogicalExpr, parameters: &[crate::Value]) -> bool {
        use crate::sql::LogicalExpr;
        use crate::{DataType, Value};

        match expr {
            LogicalExpr::Literal(v) => !matches!(v, Value::Null),
            LogicalExpr::Parameter { index } if *index > 0 => {
                parameters.get(index - 1).is_some_and(|v| !matches!(v, Value::Null))
            }
            LogicalExpr::Cast { expr: inner, data_type }
                if matches!(data_type, DataType::Int2 | DataType::Int4 | DataType::Int8) =>
            {
                let inner_val = match inner.as_ref() {
                    LogicalExpr::Literal(v) => Some(v),
                    LogicalExpr::Parameter { index } if *index > 0 => parameters.get(index - 1),
                    _ => None,
                };
                match (inner_val, data_type) {
                    (Some(Value::Int2(_)), _) => true,
                    (Some(Value::Int4(v)), DataType::Int2) => i16::try_from(*v).is_ok(),
                    (Some(Value::Int4(_)), DataType::Int4 | DataType::Int8) => true,
                    (Some(Value::Int8(v)), DataType::Int2) => i16::try_from(*v).is_ok(),
                    (Some(Value::Int8(v)), DataType::Int4) => i32::try_from(*v).is_ok(),
                    (Some(Value::Int8(_)), DataType::Int8) => true,
                    _ => false,
                }
            }
            _ => false,
        }
    }

    fn is_simple_columnar_pushdown_predicate(expr: &crate::sql::LogicalExpr, parameters: &[crate::Value]) -> bool {
        use crate::sql::{BinaryOperator, LogicalExpr};

        match expr {
            LogicalExpr::BinaryExpr { left, op, right } if *op == BinaryOperator::And => {
                Self::is_simple_columnar_pushdown_predicate(left, parameters)
                    && Self::is_simple_columnar_pushdown_predicate(right, parameters)
            }
            LogicalExpr::BinaryExpr { left, op, right }
                if matches!(
                    op,
                    BinaryOperator::Eq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                ) =>
            {
                matches!(left.as_ref(), LogicalExpr::Column { .. })
                    && Self::is_simple_pushdown_bound_expr(right.as_ref(), parameters)
            }
            LogicalExpr::BinaryExpr {
                left,
                op: BinaryOperator::Like,
                right,
            } => {
                matches!(left.as_ref(), LogicalExpr::Column { .. })
                    && matches!(right.as_ref(), LogicalExpr::Literal(v) if !matches!(v, crate::Value::Null))
            }
            LogicalExpr::IsNull { expr, .. } => matches!(expr.as_ref(), LogicalExpr::Column { .. }),
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                matches!(expr.as_ref(), LogicalExpr::Column { .. })
                    && Self::is_simple_pushdown_bound_expr(low.as_ref(), parameters)
                    && Self::is_simple_pushdown_bound_expr(high.as_ref(), parameters)
            }
            LogicalExpr::InList {
                expr,
                list,
                negated: false,
            } => {
                matches!(expr.as_ref(), LogicalExpr::Column { .. })
                    && list
                        .iter()
                        .all(|item| Self::is_simple_pushdown_bound_expr(item, parameters))
            }
            _ => false,
        }
    }

    fn try_count_star_pk_range(&mut self, input: &LogicalPlan) -> Result<Option<Box<dyn PhysicalOperator>>> {
        if self.storage.is_none() {
            return Ok(None);
        }
        // R2.3: transaction check is per-table once the scan target is known.
        if self.txn_forces_slow_reads() {
            return Ok(None);
        }

        let (table_name, schema, predicate, as_of) = match input {
            LogicalPlan::Filter { input, predicate } => {
                if let LogicalPlan::Scan {
                    table_name,
                    schema,
                    as_of,
                    ..
                } = input.as_ref()
                {
                    (table_name, schema, predicate, as_of)
                } else {
                    return Ok(None);
                }
            }
            LogicalPlan::FilteredScan {
                table_name,
                schema,
                predicate: Some(predicate),
                as_of,
                ..
            } => (table_name, schema, predicate, as_of),
            _ => return Ok(None),
        };
        if as_of.is_some() || self.get_cte(table_name).is_some() || self.txn_forces_slow_reads_for_table(table_name) {
            return Ok(None);
        }

        let mut pk_cols = schema.columns.iter().filter(|col| col.primary_key);
        let pk_col = match (pk_cols.next(), pk_cols.next()) {
            (Some(col), None) => col,
            _ => return Ok(None),
        };
        let count_table_name = self.fast_path_storage_table_name(table_name)?;
        if self.txn_forces_slow_reads_for_table(&count_table_name) {
            return Ok(None);
        }
        let Some(count) = self.count_single_pk_predicate(&count_table_name, schema, pk_col, predicate)? else {
            return Ok(None);
        };
        Ok(Some(Self::count_star_schema_operator(count as i64)))
    }

    fn pk_int_range_from_predicate(
        &self,
        predicate: &crate::sql::LogicalExpr,
        pk_name: &str,
        pk_type: &crate::DataType,
    ) -> Option<IntRangeBounds> {
        use crate::sql::{BinaryOperator, LogicalExpr};

        match predicate {
            LogicalExpr::BinaryExpr {
                left,
                op: BinaryOperator::And,
                right,
            } => Self::merge_int_ranges(
                self.pk_int_range_from_predicate(left, pk_name, pk_type)?,
                self.pk_int_range_from_predicate(right, pk_name, pk_type)?,
            ),
            LogicalExpr::BinaryExpr { left, op, right } => {
                let left_col = Self::expr_matches_column(left, pk_name);
                let right_col = Self::expr_matches_column(right, pk_name);
                match (left_col, right_col) {
                    (true, false) => {
                        let bound = self.bound_expr_to_i64(right, pk_type)?;
                        Self::range_for_column_op(*op, bound)
                    }
                    (false, true) => {
                        let bound = self.bound_expr_to_i64(left, pk_type)?;
                        Self::range_for_value_op(*op, bound)
                    }
                    _ => None,
                }
            }
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } if Self::expr_matches_column(expr, pk_name) => {
                let low = self.bound_expr_to_i64(low, pk_type)?;
                let high = self.bound_expr_to_i64(high, pk_type)?;
                Some((Some((low, true)), Some((high, true))))
            }
            _ => None,
        }
    }

    fn expr_matches_column(expr: &crate::sql::LogicalExpr, col_name: &str) -> bool {
        match expr {
            crate::sql::LogicalExpr::Column { name, .. } => {
                name.rsplit('.').next().unwrap_or(name).eq_ignore_ascii_case(col_name)
            }
            _ => false,
        }
    }

    fn bound_expr_to_i64(&self, expr: &crate::sql::LogicalExpr, pk_type: &crate::DataType) -> Option<i64> {
        match expr {
            crate::sql::LogicalExpr::Literal(v) => Self::value_to_i64_for_pk_range(v, pk_type),
            crate::sql::LogicalExpr::Parameter { index } => self
                .parameters
                .get(index.saturating_sub(1))
                .and_then(|v| Self::value_to_i64_for_pk_range(v, pk_type)),
            _ => None,
        }
    }

    fn value_to_i64_for_pk_range(value: &crate::Value, pk_type: &crate::DataType) -> Option<i64> {
        use crate::{DataType, Value};
        let raw = match value {
            Value::Int2(v) => i64::from(*v),
            Value::Int4(v) => i64::from(*v),
            Value::Int8(v) => *v,
            Value::String(s) => s.parse::<i64>().ok()?,
            _ => return None,
        };
        match pk_type {
            DataType::Int2 if i16::try_from(raw).is_ok() => Some(raw),
            DataType::Int4 if i32::try_from(raw).is_ok() => Some(raw),
            DataType::Int8 => Some(raw),
            _ => None,
        }
    }

    fn range_for_column_op(op: crate::sql::BinaryOperator, bound: i64) -> Option<IntRangeBounds> {
        use crate::sql::BinaryOperator;
        match op {
            BinaryOperator::Eq => Some((Some((bound, true)), Some((bound, true)))),
            BinaryOperator::Gt => Some((Some((bound, false)), None)),
            BinaryOperator::GtEq => Some((Some((bound, true)), None)),
            BinaryOperator::Lt => Some((None, Some((bound, false)))),
            BinaryOperator::LtEq => Some((None, Some((bound, true)))),
            _ => None,
        }
    }

    fn range_for_value_op(op: crate::sql::BinaryOperator, bound: i64) -> Option<IntRangeBounds> {
        use crate::sql::BinaryOperator;
        match op {
            BinaryOperator::Eq => Some((Some((bound, true)), Some((bound, true)))),
            BinaryOperator::Lt => Some((Some((bound, false)), None)),
            BinaryOperator::LtEq => Some((Some((bound, true)), None)),
            BinaryOperator::Gt => Some((None, Some((bound, false)))),
            BinaryOperator::GtEq => Some((None, Some((bound, true)))),
            _ => None,
        }
    }

    fn merge_int_ranges(left: IntRangeBounds, right: IntRangeBounds) -> Option<IntRangeBounds> {
        fn tighter_lower(a: Option<(i64, bool)>, b: Option<(i64, bool)>) -> Option<(i64, bool)> {
            match (a, b) {
                (None, x) | (x, None) => x,
                (Some((av, ai)), Some((bv, bi))) => {
                    if av > bv {
                        Some((av, ai))
                    } else if bv > av {
                        Some((bv, bi))
                    } else {
                        Some((av, ai && bi))
                    }
                }
            }
        }
        fn tighter_upper(a: Option<(i64, bool)>, b: Option<(i64, bool)>) -> Option<(i64, bool)> {
            match (a, b) {
                (None, x) | (x, None) => x,
                (Some((av, ai)), Some((bv, bi))) => {
                    if av < bv {
                        Some((av, ai))
                    } else if bv < av {
                        Some((bv, bi))
                    } else {
                        Some((av, ai && bi))
                    }
                }
            }
        }

        let lower = tighter_lower(left.0, right.0);
        let upper = tighter_upper(left.1, right.1);
        if let (Some((lo, lo_inc)), Some((hi, hi_inc))) = (lower, upper) {
            if lo > hi || (lo == hi && !(lo_inc && hi_inc)) {
                return Some((Some((1, true)), Some((0, true))));
            }
        }
        Some((lower, upper))
    }

    fn try_projected_filter_scan(
        &mut self,
        input: &LogicalPlan,
        exprs: &[crate::sql::LogicalExpr],
        distinct: bool,
        distinct_on: &Option<Vec<crate::sql::LogicalExpr>>,
    ) -> Result<Option<Box<dyn PhysicalOperator>>> {
        // The scan of a statement that reads a snapshot is a part of its own.
        if distinct || distinct_on.is_some() || exprs.is_empty() || self.snapshot_of.is_some() {
            return Ok(None);
        }
        let LogicalPlan::Filter {
            input: scan_in,
            predicate,
        } = input
        else {
            return Ok(None);
        };
        let LogicalPlan::Scan {
            table_name,
            schema,
            projection: None,
            as_of: None,
            ..
        } = scan_in.as_ref()
        else {
            return Ok(None);
        };
        if table_name == "information_schema.columns" {
            return Ok(None);
        }
        if exprs.iter().any(Self::expr_contains_subquery) || self.current_partition_operator(scan_in)?.is_some() {
            return Ok(None);
        }
        let mut proj_cols = Vec::with_capacity(exprs.len());
        for expr in exprs {
            if !collect_simple_expr_cols(expr, schema.as_ref(), &mut proj_cols) {
                return Ok(None);
            }
        }
        proj_cols.sort_unstable();
        proj_cols.dedup();
        if proj_cols.is_empty() || proj_cols.len() >= schema.columns.len() {
            return Ok(None);
        }

        if let Some(op) = scan::try_index_point_lookup_for_scan(self, scan_in, predicate)? {
            return Ok(Some(op));
        }
        if let Some(op) = scan::try_index_in_list_for_scan(self, scan_in, predicate)? {
            return Ok(Some(op));
        }
        if let Some(op) =
            scan::try_index_range_scan_for_scan_with_output_cols(self, scan_in, predicate, Some(&proj_cols))?
        {
            return Ok(Some(op));
        }
        if let Some(op) = index_form_scan::try_form_index_for_scan(self, scan_in, predicate)? {
            return Ok(Some(op));
        }
        scan::try_smfi_for_filter_scan_with_limit(self, scan_in, predicate, None, Some(&proj_cols))
    }

    fn try_smfi_limit_scan(
        &mut self,
        input: &LogicalPlan,
        limit: usize,
        offset: usize,
    ) -> Result<Option<Box<dyn PhysicalOperator>>> {
        let k = limit.saturating_add(offset);
        let timeout_ctx = self.timeout_ctx.clone();
        let wrap_limit = |op: Box<dyn PhysicalOperator>| -> Box<dyn PhysicalOperator> {
            Box::new(LimitOperator::new(op, limit, offset).with_timeout(timeout_ctx.clone()))
        };

        match input {
            LogicalPlan::Filter {
                input: scan_in,
                predicate,
            } if matches!(scan_in.as_ref(), LogicalPlan::Scan { .. }) => {
                if self.current_partition_operator(scan_in)?.is_some() {
                    return Ok(None);
                }
                if let Some(op) = scan::try_smfi_for_filter_scan_with_limit(self, scan_in, predicate, Some(k), None)? {
                    return Ok(Some(wrap_limit(op)));
                }
            }
            LogicalPlan::FilteredScan {
                table_name,
                alias,
                schema,
                projection,
                predicate: Some(predicate),
                as_of,
            } => {
                if self.current_partition_operator(input)?.is_some() {
                    return Ok(None);
                }
                let scan_plan = LogicalPlan::Scan {
                    table_name: table_name.clone(),
                    alias: alias.clone(),
                    schema: schema.clone(),
                    projection: projection.clone(),
                    as_of: as_of.clone(),
                };
                if let Some(op) = scan::try_smfi_for_filter_scan_with_limit(
                    self,
                    &scan_plan,
                    predicate,
                    Some(k),
                    projection.as_deref(),
                )? {
                    return Ok(Some(wrap_limit(op)));
                }
            }
            LogicalPlan::Project {
                input: proj_in,
                exprs,
                aliases,
                distinct: false,
                distinct_on: None,
                source_alias,
            } => {
                if exprs.iter().any(|e| {
                    matches!(e, crate::sql::LogicalExpr::WindowFunction { .. }) || Self::expr_contains_subquery(e)
                }) {
                    return Ok(None);
                }
                if self.current_partition_operator(proj_in)?.is_some() {
                    return Ok(None);
                }
                let (scan_plan, scan_schema, existing_proj, predicate): (
                    std::borrow::Cow<'_, LogicalPlan>,
                    &Arc<Schema>,
                    Option<&Vec<usize>>,
                    &crate::sql::LogicalExpr,
                ) = match proj_in.as_ref() {
                    LogicalPlan::Filter {
                        input: scan_in,
                        predicate,
                    } => {
                        let LogicalPlan::Scan { schema, projection, .. } = scan_in.as_ref() else {
                            return Ok(None);
                        };
                        (
                            std::borrow::Cow::Borrowed(scan_in.as_ref()),
                            schema,
                            projection.as_ref(),
                            predicate,
                        )
                    }
                    LogicalPlan::FilteredScan {
                        table_name,
                        alias,
                        schema,
                        projection,
                        predicate: Some(predicate),
                        as_of,
                    } => {
                        let owned_scan = LogicalPlan::Scan {
                            table_name: table_name.clone(),
                            alias: alias.clone(),
                            schema: schema.clone(),
                            projection: projection.clone(),
                            as_of: as_of.clone(),
                        };
                        (
                            std::borrow::Cow::Owned(owned_scan),
                            schema,
                            projection.as_ref(),
                            predicate,
                        )
                    }
                    _ => return Ok(None),
                };

                let computed_cols: Option<Vec<usize>> = if existing_proj.is_none() {
                    let mut cols = Vec::with_capacity(exprs.len());
                    let mut ok = !exprs.is_empty();
                    for e in exprs {
                        if !collect_simple_expr_cols(e, scan_schema.as_ref(), &mut cols) {
                            ok = false;
                            break;
                        }
                    }
                    if ok {
                        cols.sort_unstable();
                        cols.dedup();
                        (cols.len() < scan_schema.columns.len()).then_some(cols)
                    } else {
                        None
                    }
                } else {
                    None
                };
                let out_cols = existing_proj.map(Vec::as_slice).or(computed_cols.as_deref());

                if let Some(op) =
                    scan::try_smfi_for_filter_scan_with_limit(self, &scan_plan, predicate, Some(k), out_cols)?
                {
                    let proj_op: Box<dyn PhysicalOperator> = Box::new(
                        ProjectOperator::new_with_distinct_on(
                            op,
                            exprs.clone(),
                            aliases.clone(),
                            false,
                            None,
                            self.parameters.clone(),
                        )
                        .with_timeout(self.timeout_ctx.clone()),
                    );
                    let wrapped = match source_alias {
                        Some(sa) => Box::new(project::SourceAliasOperator::new(proj_op, sa)),
                        None => proj_op,
                    };
                    return Ok(Some(wrap_limit(wrapped)));
                }
            }
            _ => {}
        }
        Ok(None)
    }

    fn try_count_star_smfi(&self, input: &LogicalPlan) -> Result<Option<Box<dyn PhysicalOperator>>> {
        let Some(storage) = self.storage else {
            return Ok(None);
        };
        let (table_name, alias, schema, predicate, as_of) = match input {
            LogicalPlan::Filter {
                input: filter_in,
                predicate,
            } => match filter_in.as_ref() {
                LogicalPlan::Scan {
                    table_name,
                    alias,
                    schema,
                    as_of,
                    ..
                } => (table_name, alias, schema, predicate, as_of),
                _ => return Ok(None),
            },
            LogicalPlan::FilteredScan {
                table_name,
                alias,
                schema,
                predicate: Some(predicate),
                as_of,
                ..
            } => (table_name, alias, schema, predicate, as_of),
            _ => return Ok(None),
        };
        if as_of.is_some()
            || storage.is_branch_active()
            || self.transaction().is_some()
            || storage.has_uncommitted_writes_for_table(table_name)
            || self.get_cte(table_name).is_some()
            || storage.cached_table_kind(table_name)? != crate::storage::TableKind::Table
        {
            return Ok(None);
        }

        let live_schema = storage.catalog().get_table_schema(table_name)?;
        scan::refuse_plan_of_another_layout(storage, table_name, table_name, schema.as_ref(), &live_schema)?;

        let source_name = alias.as_ref().unwrap_or(table_name);
        let (mat_pred, _) = scan::materialize_scan_predicate(self, predicate, &live_schema, source_name, table_name)?;
        if Self::expr_contains_subquery(&mat_pred) {
            return Ok(None);
        }

        let mut conjuncts = Vec::new();
        scan::flatten_and(&mat_pred, &mut conjuncts);
        let analyzed = storage
            .predicate_pushdown()
            .analyze_predicate(&mat_pred, &live_schema, &self.parameters);

        if !analyzed.is_empty() && analyzed.len() == conjuncts.len() {
            storage
                .implicit_smfi()
                .observe_and_maybe_prepare_scan(storage, table_name, &live_schema, &analyzed);
            if let Some((stamp, cnt)) =
                storage
                    .implicit_smfi()
                    .try_exact_count(storage, table_name, &live_schema, &analyzed)
            {
                if let Ok(cnt_i64) = i64::try_from(cnt) {
                    if crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(storage, table_name)
                        == Some(stamp)
                    {
                        return Ok(Some(Self::count_star_schema_operator(cnt_i64)));
                    }
                }
            }

            if let Some(spec) =
                scan::indexed_range_lookup(storage, table_name, &live_schema, &mat_pred, &self.parameters)
            {
                if scan::spec_covers_all_col_conjuncts_exact(&live_schema, &spec, conjuncts.len(), &analyzed) {
                    let residual_preds: Vec<_> = analyzed
                        .iter()
                        .filter(|p| {
                            live_schema
                                .columns
                                .get(p.column_index)
                                .is_some_and(|c| c.name != spec.column_name)
                        })
                        .cloned()
                        .collect();
                    if !residual_preds.is_empty() {
                        storage.implicit_smfi().observe_and_maybe_prepare_scan(
                            storage,
                            table_name,
                            &live_schema,
                            &residual_preds,
                        );
                        let before_stamp = crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(
                            storage, table_name,
                        );
                        if let Some(mut row_ids) = scan::guarded_range_row_ids(storage, &spec) {
                            row_ids.sort_unstable();
                            if let Some((smfi_stamp, pruned, true)) =
                                storage.implicit_smfi().try_prune_sorted_candidates(
                                    storage,
                                    table_name,
                                    &live_schema,
                                    &residual_preds,
                                    &row_ids,
                                )
                            {
                                if before_stamp == Some(smfi_stamp)
                                    && crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(
                                        storage, table_name,
                                    ) == Some(smfi_stamp)
                                {
                                    if let Ok(cnt_i64) = i64::try_from(pruned.len()) {
                                        return Ok(Some(Self::count_star_schema_operator(cnt_i64)));
                                    }
                                }
                            }
                        }
                    }
                }
            }
            return Ok(None);
        }

        if let Some(or_preds) = scan::flatten_or_for_smfi(storage, &mat_pred, &live_schema, &self.parameters) {
            storage
                .implicit_smfi()
                .observe_and_maybe_prepare_scan(storage, table_name, &live_schema, &or_preds);
            if let Some((stamp, cnt)) =
                storage
                    .implicit_smfi()
                    .try_exact_or_count(storage, table_name, &live_schema, &or_preds)
            {
                if let Ok(cnt_i64) = i64::try_from(cnt) {
                    if crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(storage, table_name)
                        == Some(stamp)
                    {
                        return Ok(Some(Self::count_star_schema_operator(cnt_i64)));
                    }
                }
            }
        }
        Ok(None)
    }

    /// Convert a logical plan to a physical operator.
    ///
    /// GH#29: a projection that carries a `source_alias` (a derived table or
    /// an expanded view known by that alias in `FROM`) is built by whichever
    /// path `plan_to_operator_inner` picks and then wrapped in a
    /// [`project::SourceAliasOperator`], which re-tags the output schema with
    /// the alias. Done here, once, above every construction path, so the
    /// direct-scan / top-k / hash-join fast paths need no knowledge of it and
    /// the planner's `LogicalPlan::schema()` stamp and the executor's runtime
    /// schema cannot disagree.
    pub(crate) fn plan_to_operator(&mut self, plan: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
        crate::stack_guard::check()?;
        const MAX_OPERATOR_DEPTH: usize = 128;
        let depth = self.operator_depth.get();
        if depth >= MAX_OPERATOR_DEPTH {
            return Err(Error::sql_state(
                "54001",
                "query plan exceeds maximum nesting depth",
            ));
        }
        self.operator_depth.set(depth + 1);
        let res = self.plan_to_operator_guarded(plan);
        self.operator_depth.set(depth);
        res
    }

    fn plan_to_operator_guarded(&mut self, plan: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
        // sprinter 6bc4a4040eb7 (phase B3): the executor's layer of the branch
        // DDL backstop. Both DML executor families answer every schema plan on
        // a branch in `EmbeddedDatabase::branch_schema_ddl` before it can get
        // here; one that reaches the executor anyway (another entry point) is
        // refused (0A000) rather than run against main's catalog. A schema
        // plan is rare, so the cost is one discriminant match per node, and a
        // thread-local read only for a schema plan.
        if let Some(statement) = crate::branch_schema::schema_statement_name(plan) {
            if let Some(storage) = self.storage {
                storage.refuse_main_catalog_write_on_branch(statement)?;
            }
        }
        // The scan of a partitioned table, over the partitions it has now.
        if let Some(operator) = self.current_partition_operator(plan)? {
            return Ok(operator);
        }
        let joins_in_pieces = self.joins_in_pieces;
        if self.snapshot_of.is_some() {
            if let Some(operator) = self.part_operator(plan)? {
                return Ok(operator);
            }
        }
        let operator = self.plan_to_operator_inner(plan);
        self.joins_in_pieces = joins_in_pieces;
        let operator = operator?;
        match plan {
            LogicalPlan::Project {
                source_alias: Some(alias),
                ..
            } => Ok(Box::new(project::SourceAliasOperator::new(operator, alias))),
            _ => Ok(operator),
        }
    }

    /// The operator of the scan of a partitioned table, over the partitions
    /// it has now (`None` for any other plan). Out of line, so the frame of
    /// the recursive [`Self::plan_to_operator`] keeps no plan of its own.
    #[inline(never)]
    fn current_partition_operator(&mut self, plan: &LogicalPlan) -> Result<Option<Box<dyn PhysicalOperator>>> {
        let Some(storage) = self.storage else {
            return Ok(None);
        };
        match crate::sql::partition_plan::current_partition_scan(plan, storage, &self.parameters)? {
            Some(current) => self.plan_to_operator(&current).map(Some),
            None => Ok(None),
        }
    }

    /// The body of [`Self::plan_to_operator`] (every recursive call goes
    /// through the wrapper, so nested stamped projections are re-tagged too).
    #[inline(never)]
    fn plan_to_operator_inner(&mut self, plan: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
        match plan {
            LogicalPlan::Scan { .. } => scan::handle_scan(self, plan),
            LogicalPlan::FilteredScan { .. } => self.handle_filtered_scan_plan(plan),
            LogicalPlan::TableFunction { .. } => scan::handle_table_function(self, plan),
            LogicalPlan::Filter { input, predicate } => self.handle_filter_plan(input, predicate),
            LogicalPlan::Project {
                input,
                exprs,
                aliases,
                distinct,
                distinct_on,
                ..
            } => self.handle_project_plan(input, exprs, aliases, *distinct, distinct_on),
            LogicalPlan::LockRows {
                input,
                tables,
                mode,
                wait_policy,
            } => self.handle_lock_rows_plan(input, tables, *mode, *wait_policy),
            LogicalPlan::Limit {
                input,
                limit,
                offset,
                limit_param,
                offset_param,
            } => self.handle_limit_plan(input, *limit, *offset, limit_param, offset_param),
            LogicalPlan::Sort { input, exprs, asc } => self.handle_sort_plan(input, exprs, asc),
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => self.handle_aggregate_plan(input, group_by, aggr_exprs, having),
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                lateral,
            } => join::handle_join(self, left, right, join_type, on, *lateral),
            LogicalPlan::Union { .. } | LogicalPlan::Intersect { .. } | LogicalPlan::Except { .. } => {
                self.handle_set_op_tree(plan, true)
            }
            LogicalPlan::CreateIndex { .. } => ddl::handle_create_index(self, plan),
            LogicalPlan::CreateSequence { .. }
            | LogicalPlan::AlterSequence(_)
            | LogicalPlan::DropSequence { .. } => self.handle_sequence_ddl_plan(plan),
            LogicalPlan::CreateRole { .. }
            | LogicalPlan::AlterRole { .. }
            | LogicalPlan::DropRole { .. }
            | LogicalPlan::GrantPrivileges { .. }
            | LogicalPlan::RevokePrivileges { .. }
            | LogicalPlan::AccessControl(_) => self.handle_role_acl_ddl_plan(plan),
            LogicalPlan::CreateEnumType { .. }
            | LogicalPlan::CreateSchema { .. }
            | LogicalPlan::DropSchema { .. }
            | LogicalPlan::Notification(_)
            | LogicalPlan::RowSecurity(_)
            | LogicalPlan::ViewAsOwner { .. }
            | LogicalPlan::Noop
            | LogicalPlan::DropEnumType { .. }
            | LogicalPlan::PgUtilityDdl(_)
            | LogicalPlan::CreateExtension { .. }
            | LogicalPlan::DropExtension { .. }
            | LogicalPlan::CreateDatabase { .. }
            | LogicalPlan::DropDatabase { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::DropTableCascade { .. }
            | LogicalPlan::DropIndex { .. }
            | LogicalPlan::DropMulti { .. }
            | LogicalPlan::Truncate { .. }
            | LogicalPlan::TruncateTables { .. } => self.handle_misc_ddl_plan(plan),
            LogicalPlan::CreateBranch { .. }
            | LogicalPlan::DropBranch { .. }
            | LogicalPlan::AlterBranch { .. }
            | LogicalPlan::ResetBranch { .. }
            | LogicalPlan::MergeBranch { .. }
            | LogicalPlan::UseBranch { .. }
            | LogicalPlan::ShowBranches
            | LogicalPlan::CreateMaterializedView { .. }
            | LogicalPlan::RefreshMaterializedView { .. }
            | LogicalPlan::DropMaterializedView { .. }
            | LogicalPlan::AlterMaterializedView { .. }
            | LogicalPlan::CreateView { .. }
            | LogicalPlan::DropView { .. }
            | LogicalPlan::SystemView { .. } => phase3::handle_phase3_operation(self, plan),
            LogicalPlan::With { ctes, query, recursive } => self.handle_with_plan(ctes, query, *recursive),
            LogicalPlan::Explain { input, options } => explain::handle_explain(self, input, options),
            LogicalPlan::DualScan => Ok(Box::new(DualScanOperator::new())),
            _ => self.handle_unhandled_plan(plan),
        }
    }

    #[inline(never)]
    fn handle_filtered_scan_plan(&mut self, plan: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
        if let LogicalPlan::FilteredScan {
            table_name,
            alias,
            schema,
            projection,
            predicate: Some(predicate),
            as_of,
        } = plan
        {
            let scan_plan = LogicalPlan::Scan {
                table_name: table_name.clone(),
                alias: alias.clone(),
                schema: schema.clone(),
                projection: projection.clone(),
                as_of: as_of.clone(),
            };
            if let Some(result) = scan::try_index_point_lookup_for_scan(self, &scan_plan, predicate)? {
                return Ok(result);
            }
            // `col IN (…)` on an indexed column -> N index probes unioned.
            if let Some(result) = scan::try_index_in_list_for_scan(self, &scan_plan, predicate)? {
                return Ok(result);
            }
            // R4.4: range predicates on an indexed column become an
            // ordered bounded index scan instead of scan + filter.
            if let Some(result) = scan::try_index_range_scan_for_scan(self, &scan_plan, predicate)? {
                return Ok(result);
            }
            // Multi-column, partial and expression indexes.
            if let Some(result) = index_form_scan::try_form_index_for_scan(self, &scan_plan, predicate)? {
                return Ok(result);
            }
        }
        scan::handle_filtered_scan(self, plan)
    }

    #[inline(never)]
    fn handle_filter_plan(
        &mut self,
        input: &LogicalPlan,
        predicate: &crate::sql::LogicalExpr,
    ) -> Result<Box<dyn PhysicalOperator>> {
        // `information_schema.columns` materialises table layouts, so
        // keep a proven table_name equality attached to its scan. A
        // generic Filter over the unfiltered system view would resolve
        // every table schema before discarding all but one table's
        // rows, creating unrelated layout dependencies during DDL.
        if let LogicalPlan::Scan {
            table_name,
            alias,
            schema,
            projection,
            as_of,
        } = input
        {
            if table_name == "information_schema.columns" {
                let filtered = LogicalPlan::FilteredScan {
                    table_name: table_name.clone(),
                    alias: alias.clone(),
                    schema: schema.clone(),
                    projection: projection.clone(),
                    predicate: Some(predicate.clone()),
                    as_of: as_of.clone(),
                };
                return scan::handle_filtered_scan(self, &filtered);
            }
        }
        // Try ART index-based point lookup for Filter(Scan) equality predicates.
        if let Some(result) = scan::try_index_point_lookup_for_scan(self, input, predicate)? {
            return Ok(result);
        }
        // `col IN (…)` on an indexed column -> N index probes unioned.
        if let Some(result) = scan::try_index_in_list_for_scan(self, input, predicate)? {
            return Ok(result);
        }
        // R4.4: index range scan for Filter(Scan) range predicates.
        if let Some(result) = scan::try_index_range_scan_for_scan(self, input, predicate)? {
            return Ok(result);
        }
        // Multi-column, partial and expression indexes.
        if let Some(result) = index_form_scan::try_form_index_for_scan(self, input, predicate)? {
            return Ok(result);
        }
        // GIN index acceleration for array / FTS predicates.
        if let Some(result) = scan::try_gin_index_for_scan(self, input, predicate)? {
            return Ok(result);
        }
        // Implicit SMFI 2.0 (Bloom / Point Micro-Index / ZoneMap) for unindexed Filter(Scan).
        if let Some(result) = scan::try_smfi_for_filter_scan(self, input, predicate)? {
            return Ok(result);
        }
        if let LogicalPlan::Scan {
            table_name,
            alias,
            schema,
            projection,
            as_of: Some(as_of_clause),
        } = input
        {
            if !matches!(as_of_clause, crate::sql::logical_plan::AsOfClause::Now)
                && self.get_cte(table_name).is_none()
            {
                let filtered = LogicalPlan::FilteredScan {
                    table_name: table_name.clone(),
                    alias: alias.clone(),
                    schema: schema.clone(),
                    projection: projection.clone(),
                    predicate: Some(predicate.clone()),
                    as_of: Some(as_of_clause.clone()),
                };
                return scan::handle_filtered_scan(self, &filtered);
            }
        }
        let mut input_op = self.plan_to_operator(input)?;
        let input_schema = input_op.schema();
        // Correlated subquery in the predicate: evaluate per outer row (the
        // once-at-plan-build materialize_subqueries can't, since it has no
        // outer row). Drain the input, bind each subquery's free outer refs
        // to the row, execute it, and keep matching rows.
        if self.expr_has_correlated_subquery(predicate, &input_schema) {
            let evaluator =
                crate::sql::Evaluator::with_parameters(input_schema.clone(), self.parameters.clone());
            let mut long = scan::LongCondition::new(self, &evaluator, &input_schema, predicate);
            let mut matched: Vec<Tuple> = Vec::new();
            while let Some(row) = input_op.next()? {
                if let Some(ref ctx) = self.timeout_ctx {
                    ctx.check_timeout()?;
                }
                if let Some(condition) = &mut long {
                    if condition.matches(self, &evaluator, &input_schema, &row)? {
                        matched.push(row);
                    }
                    continue;
                }
                let bound = self.materialize_subqueries_with_outer(predicate, &input_schema, &row)?;
                if evaluator.evaluate(&bound, &row)? == crate::Value::Boolean(true) {
                    matched.push(row);
                }
            }
            return Ok(Box::new(scan::MaterializedOperator::new(matched, input_schema)));
        }
        // Uncorrelated / no subquery: materialize once, stream through Filter.
        let materialized_predicate = self.materialize_subqueries(predicate)?;
        Ok(Box::new(
            FilterOperator::new(input_op, materialized_predicate, self.parameters.clone())
                .with_timeout(self.timeout_ctx.clone()),
        ))
    }

    #[inline(never)]
    fn handle_project_window(
        &mut self,
        input: &LogicalPlan,
        exprs: &[crate::sql::LogicalExpr],
        aliases: &[String],
        distinct: bool,
        distinct_on: &Option<Vec<crate::sql::LogicalExpr>>,
    ) -> Result<Box<dyn PhysicalOperator>> {
        use crate::sql::LogicalExpr;

        let input_op = self.plan_to_operator(input)?;
        let input_schema = input_op.schema();
        let input_col_count = input_schema.columns.len();

        let mut window_exprs: Vec<(LogicalExpr, String)> = Vec::new();
        let mut window_indices: std::collections::HashMap<usize, usize> = std::collections::HashMap::new();

        for (i, (expr, alias)) in exprs.iter().zip(aliases.iter()).enumerate() {
            if matches!(expr, LogicalExpr::WindowFunction { .. }) {
                window_indices.insert(i, window_exprs.len());
                window_exprs.push((self.materialize_subqueries(expr)?, alias.clone()));
            }
        }

        let mut window_schema_cols = input_schema.columns.clone();
        for (_, name) in &window_exprs {
            window_schema_cols.push(crate::Column {
                name: name.clone(),
                data_type: crate::DataType::Int8,
                nullable: true,
                primary_key: false,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            });
        }
        let window_schema = Arc::new(Schema {
            columns: window_schema_cols,
        });

        let window_op = WindowOperator::new(input_op, window_exprs, window_schema, self.parameters.clone());

        let modified_exprs: Vec<LogicalExpr> = exprs
            .iter()
            .enumerate()
            .map(|(i, expr)| {
                Ok(match window_indices.get(&i) {
                    Some(&k) => LogicalExpr::BoundColumn {
                        index: input_col_count + k,
                        table: None,
                        name: aliases.get(i).cloned().unwrap_or_default(),
                    },
                    None => self.materialize_subqueries(expr)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Box::new(
            ProjectOperator::new_with_distinct_on(
                Box::new(window_op),
                modified_exprs,
                aliases.to_vec(),
                distinct,
                distinct_on.clone(),
                self.parameters.clone(),
            )
            .with_timeout(self.timeout_ctx.clone()),
        ))
    }

    #[inline(never)]
    fn handle_project_correlated(
        &mut self,
        mut input_op: Box<dyn PhysicalOperator>,
        exprs: &[crate::sql::LogicalExpr],
        aliases: &[String],
        input_schema: &Arc<Schema>,
        outer_schema: &Arc<Schema>,
    ) -> Result<Box<dyn PhysicalOperator>> {
        use crate::sql::TypeInference;

        let columns = aliases
            .iter()
            .zip(exprs.iter())
            .map(|(alias, expr)| crate::Column {
                name: alias.clone(),
                data_type: expr.infer_type(input_schema).unwrap_or(crate::DataType::Text),
                nullable: true,
                primary_key: false,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            })
            .collect();
        let output_schema = Arc::new(Schema { columns });
        let evaluator = crate::sql::Evaluator::with_parameters(input_schema.clone(), self.parameters.clone());
        let mut out: Vec<Tuple> = Vec::new();
        while let Some(row) = input_op.next()? {
            if let Some(ref ctx) = self.timeout_ctx {
                ctx.check_timeout()?;
            }
            let mut values = Vec::with_capacity(exprs.len());
            for e in exprs.iter() {
                let bound = self.materialize_subqueries_with_outer(e, outer_schema, &row)?;
                values.push(evaluator.evaluate(&bound, &row)?);
            }
            let mut t = Tuple::new(values);
            t.row_id = row.row_id;
            out.push(t);
        }
        Ok(Box::new(scan::MaterializedOperator::new(out, output_schema)))
    }

    #[inline(never)]
    fn handle_project_plan(
        &mut self,
        input: &LogicalPlan,
        exprs: &[crate::sql::LogicalExpr],
        aliases: &[String],
        distinct: bool,
        distinct_on: &Option<Vec<crate::sql::LogicalExpr>>,
    ) -> Result<Box<dyn PhysicalOperator>> {
        use crate::sql::LogicalExpr;

        if exprs.iter().any(|e| matches!(e, LogicalExpr::WindowFunction { .. })) {
            return self.handle_project_window(input, exprs, aliases, distinct, distinct_on);
        }
        if !distinct && distinct_on.is_none() {
            if let Some(projected_join) = join::handle_projected_join(self, input, exprs, aliases)? {
                return Ok(projected_join);
            }
        }

        let input_op = match self.try_projected_filter_scan(input, exprs, distinct, distinct_on)? {
            Some(op) => op,
            None => self.plan_to_operator(input)?,
        };
        let input_schema = input_op.schema();
        let outer_schema = self.project_outer_schema(input, &input_schema);
        if !distinct
            && distinct_on.is_none()
            && exprs
                .iter()
                .any(|e| self.expr_has_correlated_subquery(e, &outer_schema))
        {
            return self.handle_project_correlated(input_op, exprs, aliases, &input_schema, &outer_schema);
        }
        let materialized_exprs: Vec<LogicalExpr> = exprs
            .iter()
            .map(|e| self.materialize_subqueries(e))
            .collect::<Result<Vec<_>>>()?;
        Ok(Box::new(
            ProjectOperator::new_with_distinct_on(
                input_op,
                materialized_exprs,
                aliases.to_vec(),
                distinct,
                distinct_on.clone(),
                self.parameters.clone(),
            )
            .with_timeout(self.timeout_ctx.clone()),
        ))
    }

    #[inline(never)]
    fn handle_lock_rows_plan(
        &mut self,
        input: &LogicalPlan,
        tables: &[String],
        mode: crate::storage::row_locks::RowLockMode,
        wait_policy: crate::storage::row_locks::RowLockWaitPolicy,
    ) -> Result<Box<dyn PhysicalOperator>> {
        lock_rows::execute_lock_rows(self, input, tables, mode, wait_policy, None)
    }

    #[inline(never)]
    fn handle_limit_plan(
        &mut self,
        input: &LogicalPlan,
        limit: usize,
        offset: usize,
        limit_param: &Option<usize>,
        offset_param: &Option<usize>,
    ) -> Result<Box<dyn PhysicalOperator>> {
        let resolve = |sentinel: usize, param_idx: &Option<usize>| -> Result<usize> {
            match param_idx {
                None => Ok(sentinel),
                Some(idx) => {
                    let value = self.parameters.get(idx.saturating_sub(1)).ok_or_else(|| {
                        Error::query_execution(format!(
                            "LIMIT/OFFSET parameter ${} not provided (have {} parameters)",
                            idx,
                            self.parameters.len(),
                        ))
                    })?;
                    match value {
                        crate::Value::Int2(n) => Ok((*n).max(0) as usize),
                        crate::Value::Int4(n) => Ok((*n).max(0) as usize),
                        crate::Value::Int8(n) => Ok((*n).max(0) as usize),
                        crate::Value::String(s) => s.parse::<usize>().map_err(|_| {
                            Error::query_execution(format!(
                                "LIMIT/OFFSET parameter ${} is not an integer: {:?}",
                                idx, s,
                            ))
                        }),
                        crate::Value::Null => Ok(sentinel),
                        other => Err(Error::query_execution(format!(
                            "LIMIT/OFFSET parameter ${} must be integer or integer-string, got {:?}",
                            idx, other,
                        ))),
                    }
                }
            }
        };
        let limit = resolve(limit, limit_param)?;
        let offset = resolve(offset, offset_param)?;
        if let LogicalPlan::LockRows {
            input: lock_input,
            tables,
            mode,
            wait_policy,
        } = input
        {
            return lock_rows::execute_lock_rows(
                self,
                lock_input,
                tables,
                *mode,
                *wait_policy,
                Some((offset, limit)),
            );
        }
        // A partitioned table is read partition by partition.
        if let Some(rows) = self.try_partitioned_limit(input, limit, offset)? {
            return Ok(rows);
        }
        // LIMIT pushdown: detect Scan or Project(Scan) with no filter/sort
        let scan_info = match input {
            LogicalPlan::Scan {
                table_name,
                alias,
                schema,
                projection,
                as_of,
            } => Some((table_name, alias.as_ref(), schema, projection, as_of, None, false)),
            LogicalPlan::Project {
                input: inner,
                exprs,
                distinct,
                distinct_on,
                ..
            } => {
                let distinct = *distinct || distinct_on.is_some();
                // What DISTINCT reads twice has to be the same both times.
                let columns_only = || {
                    exprs.iter().chain(distinct_on.iter().flatten()).all(|expr| {
                        matches!(
                            expr,
                            crate::sql::LogicalExpr::Column { .. } | crate::sql::LogicalExpr::BoundColumn { .. }
                        )
                    })
                };
                match inner.as_ref() {
                    LogicalPlan::Scan {
                        table_name,
                        alias,
                        schema,
                        projection,
                        as_of,
                    } if !distinct || columns_only() => Some((
                        table_name,
                        alias.as_ref(),
                        schema,
                        projection,
                        as_of,
                        Some(exprs.as_slice()),
                        distinct,
                    )),
                    _ => None,
                }
            }
            _ => None,
        };
        if let Some((table_name, alias, schema, projection, as_of, proj_exprs, distinct)) = scan_info {
            use crate::sql::logical_plan::AsOfClause;
            let source_name = alias.unwrap_or(table_name);
            let actual_schema = scan::schema_with_source(schema.as_ref(), source_name, table_name);
            let correlated_project = proj_exprs.is_some_and(|exprs| {
                exprs
                    .iter()
                    .any(|e| self.expr_has_correlated_subquery(e, &actual_schema))
            });
            if let Some(storage) = self.storage {
                if !correlated_project
                    && self.snapshot_of.is_none()
                    && self.get_cte(table_name).is_none()
                    && !matches!(as_of, Some(AsOfClause::VersionsBetween { .. }))
                    && !storage.is_branch_active()
                    && !Self::is_registry_backed_system_view(table_name)
                {
                    let (skip, most) = if distinct {
                        (0, offset.saturating_add(limit))
                    } else {
                        (offset, limit)
                    };
                    let storage_table_name = self.fast_path_storage_table_name(table_name)?;
                    let rows_of_now = matches!(as_of, None | Some(AsOfClause::Now))
                        && !self.txn_forces_slow_reads_for_table(table_name)
                        && !self.txn_forces_slow_reads_for_table(&storage_table_name);
                    let (tuples, scan_schema) = if rows_of_now {
                        let tuples = storage.scan_table_with_offset_limit(&storage_table_name, skip, most)?;
                        (tuples, Arc::new(actual_schema))
                    } else {
                        let tuples = scan::first_rows_of_view(
                            self,
                            storage,
                            table_name,
                            schema.as_ref(),
                            as_of.as_ref(),
                            skip,
                            most,
                        )?;
                        (tuples, Arc::new(actual_schema))
                    };
                    let whole_table = tuples.len() < most;
                    let scan_op = Box::new(
                        ScanOperator::new(
                            table_name.clone(),
                            scan_schema,
                            projection.clone(),
                            tuples,
                            self.parameters.clone(),
                        )
                        .with_timeout(self.timeout_ctx.clone()),
                    );
                    let mut final_input: Box<dyn PhysicalOperator> = if let LogicalPlan::Project {
                        exprs,
                        aliases,
                        distinct,
                        distinct_on,
                        ..
                    } = input
                    {
                        let materialized_exprs: Vec<crate::sql::LogicalExpr> = exprs
                            .iter()
                            .map(|e| self.materialize_subqueries(e))
                            .collect::<Result<Vec<_>>>()?;
                        Box::new(
                            ProjectOperator::new_with_distinct_on(
                                scan_op,
                                materialized_exprs,
                                aliases.clone(),
                                *distinct,
                                distinct_on.clone(),
                                self.parameters.clone(),
                            )
                            .with_timeout(self.timeout_ctx.clone()),
                        )
                    } else {
                        scan_op
                    };
                    if !distinct {
                        return Ok(Box::new(
                            LimitOperator::new(final_input, limit, 0).with_timeout(self.timeout_ctx.clone()),
                        ));
                    }
                    let mut left = Vec::new();
                    while let Some(row) = final_input.next()? {
                        left.push(row);
                    }
                    if whole_table || left.len() >= most {
                        let left = Box::new(MaterializedOperator::new(left, final_input.schema()));
                        return Ok(Box::new(
                            LimitOperator::new(left, limit, offset).with_timeout(self.timeout_ctx.clone()),
                        ));
                    }
                }
            }
        }
        let k = limit.saturating_add(offset);
        let real_bound = limit != usize::MAX;
        if real_bound {
            if let Some(knn) = self.try_vector_knn_topk(input, limit, offset)? {
                return Ok(knn);
            }
            if let Some(ordered) = self.try_index_ordered_topk(input, limit, offset)? {
                return Ok(ordered);
            }
            if let Some(ordered) = index_form_scan::try_ordered_topk(self, input, limit, offset)? {
                return Ok(ordered);
            }
            if let Some(topk) = self.try_storage_direct_topk(input, limit, offset)? {
                return Ok(topk);
            }
            if let Some(smfi_limit) = self.try_smfi_limit_scan(input, limit, offset)? {
                return Ok(smfi_limit);
            }
            if let Some((sort_exprs, sort_asc, sort_input, project_wrap)) = Self::extract_sort_for_topk(input) {
                Self::refuse_as_of_vector_sort(&sort_exprs, sort_input)?;
                let sort_input_op = self.plan_to_operator(sort_input)?;
                let sort_schema = sort_input_op.schema();
                let correlated_project = project_wrap.as_ref().is_some_and(|(exprs, ..)| {
                    exprs.iter().any(|e| self.expr_has_correlated_subquery(e, &sort_schema))
                });
                if !correlated_project {
                    let topk: Box<dyn PhysicalOperator> = Box::new(TopKOperator::new(
                        sort_input_op,
                        sort_exprs,
                        sort_asc,
                        k,
                        self.parameters.clone(),
                        self.timeout_ctx.clone(),
                    )?);
                    let after_project: Box<dyn PhysicalOperator> = match project_wrap {
                        Some((exprs, aliases, distinct, distinct_on)) => {
                            let materialised: Vec<crate::sql::LogicalExpr> = exprs
                                .iter()
                                .map(|e| self.materialize_subqueries(e))
                                .collect::<Result<Vec<_>>>()?;
                            Box::new(
                                ProjectOperator::new_with_distinct_on(
                                    topk,
                                    materialised,
                                    aliases,
                                    distinct,
                                    distinct_on,
                                    self.parameters.clone(),
                                )
                                .with_timeout(self.timeout_ctx.clone()),
                            )
                        }
                        None => topk,
                    };
                    return Ok(Box::new(
                        LimitOperator::new(after_project, limit, offset).with_timeout(self.timeout_ctx.clone()),
                    ));
                }
            }
        }
        let input_op = self.plan_to_operator(input)?;
        Ok(Box::new(
            LimitOperator::new(input_op, limit, offset).with_timeout(self.timeout_ctx.clone()),
        ))
    }

    #[inline(never)]
    fn handle_sort_plan(
        &mut self,
        input: &LogicalPlan,
        exprs: &[crate::sql::LogicalExpr],
        asc: &[bool],
    ) -> Result<Box<dyn PhysicalOperator>> {
        Self::refuse_as_of_vector_sort(exprs, input)?;
        let input_op = self.plan_to_operator(input)?;
        Ok(Box::new(SortOperator::new(
            input_op,
            exprs.to_vec(),
            asc.to_vec(),
            self.parameters.clone(),
            self.timeout_ctx.clone(),
        )?))
    }

    #[inline(never)]
    fn handle_aggregate_plan(
        &mut self,
        input: &LogicalPlan,
        group_by: &[crate::sql::LogicalExpr],
        aggr_exprs: &[crate::sql::LogicalExpr],
        having: &Option<crate::sql::LogicalExpr>,
    ) -> Result<Box<dyn PhysicalOperator>> {
        if let Some(op) = self.try_count_pk_cardinality(input, group_by, aggr_exprs, having)? {
            return Ok(op);
        }
        if let Some(op) = self.try_columnar_aggregate(input, group_by, aggr_exprs, having)? {
            return Ok(op);
        }
        if group_by.is_empty() && having.is_none() {
            if let [crate::sql::LogicalExpr::AggregateFunction {
                fun: crate::sql::logical_plan::AggregateFunction::Count,
                distinct: false,
                args,
                ..
            }] = aggr_exprs
            {
                let is_count_star = args
                    .first()
                    .is_some_and(|a| matches!(a, crate::sql::LogicalExpr::Wildcard));
                if is_count_star {
                    if let Some(op) = self.try_count_star_pk_cardinality(input)? {
                        return Ok(op);
                    }
                    let scan_table = match input {
                        LogicalPlan::Scan {
                            table_name,
                            as_of: None,
                            ..
                        } => Some(table_name.as_str()),
                        LogicalPlan::Project { input: inner, .. } => {
                            if let LogicalPlan::Scan {
                                table_name,
                                as_of: None,
                                ..
                            } = inner.as_ref()
                            {
                                Some(table_name.as_str())
                            } else {
                                None
                            }
                        }
                        _ => None,
                    };
                    if let Some(table_name) = scan_table {
                        if self.get_cte(table_name).is_none()
                            && !Self::is_registry_backed_system_view(table_name)
                        {
                            if let Some(storage) = self.storage {
                                let count_table_name = self.fast_path_storage_table_name(table_name)?;
                                if !self.txn_forces_slow_reads_for_table(table_name)
                                    && !self.txn_forces_slow_reads_for_table(&count_table_name)
                                {
                                    let count = storage.count_table_rows(&count_table_name)?;
                                    let result_tuple = crate::Tuple::new(vec![crate::Value::Int8(count as i64)]);
                                    return Ok(Box::new(MaterializedOperator::new(
                                        vec![result_tuple],
                                        count_star_schema(),
                                    )));
                                }
                            }
                        }
                    }
                    if let LogicalPlan::Filter {
                        input: filter_input,
                        predicate,
                    } = input
                    {
                        if let Some(mut point_op) =
                            scan::try_index_point_lookup_for_scan(self, filter_input, predicate)?
                        {
                            let mut count: i64 = 0;
                            while let Some(_tuple) = point_op.next()? {
                                count += 1;
                            }
                            return Ok(Self::count_star_schema_operator(count));
                        }
                        if let Some(range_count) = self.try_count_star_pk_range(input)? {
                            return Ok(range_count);
                        }
                        if let Some(smfi_count) = self.try_count_star_smfi(input)? {
                            return Ok(smfi_count);
                        }
                        let scan_table_filtered = match filter_input.as_ref() {
                            LogicalPlan::Scan { table_name, .. } => {
                                Some((table_name.as_str(), filter_input.as_ref()))
                            }
                            LogicalPlan::Project { input: inner, .. } => {
                                if let LogicalPlan::Scan { table_name, .. } = inner.as_ref() {
                                    Some((table_name.as_str(), filter_input.as_ref()))
                                } else {
                                    None
                                }
                            }
                            _ => None,
                        };
                        if let Some((table_name, scan_plan)) = scan_table_filtered {
                            if self.get_cte(table_name).is_none() && self.storage.is_some() {
                                let mut scan_op = self.plan_to_operator(scan_plan)?;
                                let schema = scan_op.schema();
                                let correlated = self.expr_has_correlated_subquery(predicate, &schema);
                                let materialized = if correlated {
                                    None
                                } else {
                                    Some(self.materialize_subqueries(predicate)?)
                                };
                                let evaluator = crate::sql::Evaluator::with_parameters(
                                    schema.clone(),
                                    self.parameters.clone(),
                                );
                                let _ = table_name;
                                let mut count: i64 = 0;
                                while let Some(tuple) = scan_op.next()? {
                                    if let Some(ref ctx) = self.timeout_ctx {
                                        ctx.check_timeout()?;
                                    }
                                    let bound;
                                    let predicate = match &materialized {
                                        Some(predicate) => predicate,
                                        None => {
                                            bound = self.materialize_subqueries_with_outer(
                                                predicate, &schema, &tuple,
                                            )?;
                                            &bound
                                        }
                                    };
                                    let result = evaluator.evaluate(predicate, &tuple)?;
                                    if matches!(result, crate::Value::Boolean(true)) {
                                        count += 1;
                                    }
                                }
                                let result_tuple = crate::Tuple::new(vec![crate::Value::Int8(count)]);
                                return Ok(Box::new(MaterializedOperator::new(
                                    vec![result_tuple],
                                    count_star_schema(),
                                )));
                            }
                        }
                    }
                    if let LogicalPlan::FilteredScan {
                        table_name,
                        alias,
                        schema,
                        projection,
                        predicate: Some(predicate),
                        as_of,
                    } = input
                    {
                        let scan_plan = LogicalPlan::Scan {
                            table_name: table_name.clone(),
                            alias: alias.clone(),
                            schema: schema.clone(),
                            projection: projection.clone(),
                            as_of: as_of.clone(),
                        };
                        if let Some(mut point_op) =
                            scan::try_index_point_lookup_for_scan(self, &scan_plan, predicate)?
                        {
                            let mut count: i64 = 0;
                            while let Some(_tuple) = point_op.next()? {
                                count += 1;
                            }
                            return Ok(Self::count_star_schema_operator(count));
                        }
                        if let Some(range_count) = self.try_count_star_pk_range(input)? {
                            return Ok(range_count);
                        }
                        if let Some(smfi_count) = self.try_count_star_smfi(input)? {
                            return Ok(smfi_count);
                        }
                    }
                }
            }
        }
        if let Some(op) = self.try_rowstore_aggregate(input, group_by, aggr_exprs, having)? {
            return Ok(op);
        }
        let input_op = self.plan_to_operator(input)?;
        let input_schema = input_op.schema();
        let output_schema = AggregateOperator::output_schema(group_by, aggr_exprs, &input_schema);
        let having_outer_schema = Self::aggregate_having_outer_schema(&input_schema, group_by, &output_schema);
        if let Some(having_expr) = having {
            if self.expr_has_correlated_subquery(having_expr, &having_outer_schema) {
                let mut agg_op = AggregateOperator::new(
                    input_op,
                    group_by.to_vec(),
                    aggr_exprs.to_vec(),
                    None,
                    self.parameters.clone(),
                    self.timeout_ctx.clone(),
                )?;
                let having_evaluator = crate::sql::Evaluator::with_parameters(
                    Arc::new(having_outer_schema.clone()),
                    self.parameters.clone(),
                );
                let mut kept = Vec::new();
                while let Some(tuple) = agg_op.next()? {
                    if let Some(ref ctx) = self.timeout_ctx {
                        ctx.check_timeout()?;
                    }
                    let bound = self.materialize_subqueries_with_outer(having_expr, &having_outer_schema, &tuple)?;
                    let rewritten = AggregateOperator::rewrite_having_expr(&bound, aggr_exprs);
                    if matches!(
                        having_evaluator.evaluate(&rewritten, &tuple)?,
                        crate::Value::Boolean(true)
                    ) {
                        kept.push(tuple);
                    }
                }
                return Ok(Box::new(scan::MaterializedOperator::new(kept, output_schema)));
            }
        }
        let having = having.as_ref().map(|h| self.materialize_subqueries(h)).transpose()?;
        Ok(Box::new(AggregateOperator::new(
            input_op,
            group_by.to_vec(),
            aggr_exprs.to_vec(),
            having,
            self.parameters.clone(),
            self.timeout_ctx.clone(),
        )?))
    }

    fn collect_union_branches(root: &LogicalPlan, flatten_all_modes: bool) -> Vec<&LogicalPlan> {
        let mut branches = Vec::new();
        let mut work = vec![root];
        while let Some(node) = work.pop() {
            match node {
                LogicalPlan::Union { left, right, all } if flatten_all_modes || *all => {
                    work.push(right);
                    work.push(left);
                }
                other => branches.push(other),
            }
        }
        branches
    }

    #[inline(never)]
    fn handle_set_op_tree(&mut self, root: &LogicalPlan, allow_prune: bool) -> Result<Box<dyn PhysicalOperator>> {
        enum SetOpTask<'a> {
            Visit(&'a LogicalPlan),
            BuildUnion { count: usize, all: bool },
            BuildIntersect { all: bool },
            BuildExcept { all: bool },
        }

        let mut work = vec![SetOpTask::Visit(root)];
        let mut out: Vec<Box<dyn PhysicalOperator>> = Vec::new();

        while let Some(task) = work.pop() {
            match task {
                SetOpTask::Visit(node) => match node {
                    LogicalPlan::Union { all, .. } => {
                        let branches = Self::collect_union_branches(node, !*all);
                        if allow_prune {
                            if let Some(storage) = self.storage {
                                if branches.iter().any(|b| crate::sql::partition_plan::is_marked_leaf(b)) {
                                    if let Some(pruned) =
                                        crate::sql::partition_plan::prune_plan(node, Some(storage), &self.parameters)
                                    {
                                        let op = match pruned.as_ref() {
                                            LogicalPlan::Union { .. }
                                            | LogicalPlan::Intersect { .. }
                                            | LogicalPlan::Except { .. } => self.handle_set_op_tree(&pruned, false)?,
                                            other => self.plan_to_operator(other)?,
                                        };
                                        out.push(op);
                                        continue;
                                    }
                                }
                            }
                        }
                        work.push(SetOpTask::BuildUnion {
                            count: branches.len(),
                            all: *all,
                        });
                        for branch in branches.into_iter().rev() {
                            work.push(SetOpTask::Visit(branch));
                        }
                    }
                    LogicalPlan::Intersect { left, right, all } => {
                        work.push(SetOpTask::BuildIntersect { all: *all });
                        work.push(SetOpTask::Visit(right));
                        work.push(SetOpTask::Visit(left));
                    }
                    LogicalPlan::Except { left, right, all } => {
                        work.push(SetOpTask::BuildExcept { all: *all });
                        work.push(SetOpTask::Visit(right));
                        work.push(SetOpTask::Visit(left));
                    }
                    other => {
                        out.push(self.plan_to_operator(other)?);
                    }
                },
                SetOpTask::BuildUnion { count, all } => {
                    let start = out.len().saturating_sub(count);
                    let ops: Vec<Box<dyn PhysicalOperator>> = out.drain(start..).collect();
                    out.push(Box::new(UnionOperator::from_operators(ops, all)?));
                }
                SetOpTask::BuildIntersect { all } => {
                    let right_op = out
                        .pop()
                        .ok_or_else(|| Error::query_execution("missing right intersect operator"))?;
                    let left_op = out
                        .pop()
                        .ok_or_else(|| Error::query_execution("missing left intersect operator"))?;
                    out.push(Box::new(IntersectOperator::new(left_op, right_op, all)?));
                }
                SetOpTask::BuildExcept { all } => {
                    let right_op = out
                        .pop()
                        .ok_or_else(|| Error::query_execution("missing right except operator"))?;
                    let left_op = out
                        .pop()
                        .ok_or_else(|| Error::query_execution("missing left except operator"))?;
                    out.push(Box::new(ExceptOperator::new(left_op, right_op, all)?));
                }
            }
        }

        out.pop()
            .ok_or_else(|| Error::query_execution("empty set-operation operator stack"))
    }

    #[inline(never)]
    fn handle_sequence_ddl_plan(&mut self, plan: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
        match plan {
            LogicalPlan::CreateSequence {
                name,
                if_not_exists,
                data_type,
                start_value,
                increment_by,
                min_value,
                no_minvalue,
                max_value,
                no_maxvalue,
                cache,
                cycle,
                owned_by,
            } => {
                let storage = self
                    .storage
                    .ok_or_else(|| Error::query_execution("CREATE SEQUENCE requires storage context".to_string()))?;
                #[cfg(feature = "internal-tests")]
                crate::sql::sequences::run_before_ddl_owner();
                let written = crate::sql::sequences::with_sequence_ddl_owner(storage, name, || {
                    if storage.catalog().sequence_exists(name)? {
                        if *if_not_exists {
                            return Ok(None);
                        }
                        return Err(Error::query_execution(format!("relation \"{name}\" already exists")));
                    }
                    let def = Self::build_sequence_def(
                        name,
                        data_type.as_deref(),
                        *start_value,
                        *increment_by,
                        *min_value,
                        *no_minvalue,
                        *max_value,
                        *no_maxvalue,
                        *cache,
                        *cycle,
                        owned_by.clone(),
                    )?;
                    let seed = crate::storage::PersistedSeqState {
                        last_reserved: def.start_value,
                        is_called: false,
                    };
                    let mut ddl = crate::storage::DdlBatch::new(storage);
                    storage.catalog().stage_sequence(&def, false, Some(&seed), &mut ddl)?;
                    ddl.commit().map(Some)
                })?;
                if let Some(written) = written {
                    written.wait_replicated();
                }
                self.empty_ddl_result()
            }
            LogicalPlan::AlterSequence(action) => {
                let storage = self
                    .storage
                    .ok_or_else(|| Error::query_execution("ALTER SEQUENCE requires storage context".to_string()))?;
                #[cfg(feature = "internal-tests")]
                crate::sql::sequences::run_before_ddl_owner();
                let written = crate::sql::sequences::with_sequence_ddl_owner(storage, &action.name, || {
                    let catalog = storage.catalog();
                    let mut def = match catalog.get_sequence(&action.name)? {
                        Some(d) => d,
                        None if action.if_exists => return Ok(None),
                        None => {
                            return Err(Error::query_execution(format!(
                                "relation \"{}\" does not exist",
                                action.name
                            )));
                        }
                    };
                    let min_set = action.min_value.is_some();
                    let max_set = action.max_value.is_some();
                    if let Some(new_type) = &action.data_type {
                        def.data_type = new_type.clone();
                        let incr_sign = action.increment.unwrap_or(def.increment_by);
                        let (tmin, tmax) = crate::storage::PersistedSequence::type_bounds(new_type);
                        if !min_set {
                            def.min_value = if incr_sign >= 0 { 1 } else { tmin };
                        }
                        if !max_set {
                            def.max_value = if incr_sign >= 0 { tmax } else { -1 };
                        }
                    }
                    if let Some(incr) = action.increment {
                        if incr == 0 {
                            return Err(Error::sequence_parameter_invalid(
                                "ALTER SEQUENCE INCREMENT must not be zero",
                            ));
                        }
                        def.increment_by = incr;
                    }
                    if let Some(c) = action.cache {
                        def.cache = c.max(1);
                    }
                    if let Some(cyc) = action.cycle {
                        def.cycle = cyc;
                    }
                    if let Some(s) = action.start_value {
                        def.start_value = s;
                    }
                    match &action.min_value {
                        Some(Some(n)) => def.min_value = *n,
                        Some(None) => {
                            let (tmin, _) = crate::storage::PersistedSequence::type_bounds(&def.data_type);
                            def.min_value = if def.increment_by >= 0 { 1 } else { tmin };
                        }
                        None => {}
                    }
                    match &action.max_value {
                        Some(Some(n)) => def.max_value = *n,
                        Some(None) => {
                            let (_, tmax) = crate::storage::PersistedSequence::type_bounds(&def.data_type);
                            def.max_value = if def.increment_by >= 0 { tmax } else { -1 };
                        }
                        None => {}
                    }
                    match &action.owned_by {
                        Some(Some((t, c))) => {
                            def.owned_by_table = Some(t.clone());
                            def.owned_by_column = Some(c.clone());
                        }
                        Some(None) => {
                            def.owned_by_table = None;
                            def.owned_by_column = None;
                        }
                        None => {}
                    }
                    if def.min_value > def.max_value {
                        return Err(Error::sequence_parameter_invalid(format!(
                            "ALTER SEQUENCE \"{}\": MINVALUE ({}) must be <= MAXVALUE ({})",
                            action.name, def.min_value, def.max_value
                        )));
                    }
                    if def.start_value < def.min_value || def.start_value > def.max_value {
                        return Err(Error::sequence_parameter_invalid(format!(
                            "ALTER SEQUENCE \"{}\": START value ({}) out of bounds [{}, {}]",
                            action.name, def.start_value, def.min_value, def.max_value
                        )));
                    }
                    let restart = match action.restart {
                        Some(restart) => {
                            let target = restart.unwrap_or(def.start_value);
                            if target < def.min_value || target > def.max_value {
                                return Err(Error::sequence_parameter_invalid(format!(
                                    "ALTER SEQUENCE \"{}\": RESTART value ({}) out of bounds [{}, {}]",
                                    action.name, target, def.min_value, def.max_value
                                )));
                            }
                            Some(crate::storage::PersistedSeqState {
                                last_reserved: target,
                                is_called: false,
                            })
                        }
                        None => None,
                    };
                    let mut ddl = crate::storage::DdlBatch::new(storage);
                    catalog.stage_sequence(&def, true, restart.as_ref(), &mut ddl)?;
                    ddl.commit().map(Some)
                })?;
                if let Some(written) = written {
                    written.wait_replicated();
                }
                self.empty_ddl_result()
            }
            LogicalPlan::DropSequence { name, if_exists } => {
                let storage = self
                    .storage
                    .ok_or_else(|| Error::query_execution("DROP SEQUENCE requires storage context".to_string()))?;
                #[cfg(feature = "internal-tests")]
                crate::sql::sequences::run_before_ddl_owner();
                let written = crate::sql::sequences::with_sequence_ddl_owner(storage, name, || {
                    let catalog = storage.catalog();
                    if !*if_exists && !catalog.sequence_exists(name)? {
                        return Err(Error::query_execution(format!("sequence \"{name}\" does not exist")));
                    }
                    crate::serial_columns::refuse_drop_of_own(&catalog, name)?;
                    // Spec R5.3: both deletes and the logical-WAL entry (GH#36) are ONE
                    // write group.
                    let mut ddl = crate::storage::DdlBatch::new(storage);
                    crate::storage::Catalog::stage_sequence_drop(name, &mut ddl)?;
                    ddl.commit().map(Some)
                })?;
                if let Some(written) = written {
                    written.wait_replicated();
                }
                self.empty_ddl_result()
            }
            _ => unreachable!("unexpected plan in handle_sequence_ddl_plan"),
        }
    }

    #[inline(never)]
    fn handle_role_acl_ddl_plan(&mut self, plan: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
        match plan {
            LogicalPlan::CreateRole {
                name,
                if_not_exists,
                login,
                superuser,
                createdb,
                createrole,
                inherit,
                replication,
                bypassrls,
                conn_limit,
                valid_until,
                password,
            } => {
                let catalog = self.acl_catalog("CREATE ROLE")?;
                if crate::storage::is_reserved_role_name(name) {
                    return Err(Error::query_execution(format!(
                        "role \"{name}\" is reserved and cannot be created"
                    )));
                }
                if catalog.role_exists(name)? {
                    if *if_not_exists {
                        return self.empty_ddl_result();
                    }
                    return Err(Error::query_execution(format!("role \"{name}\" already exists")));
                }
                let pw_verifier = password.as_deref().map(|password| {
                    crate::protocol::postgres::password_store::role_password_for_storage(name, password)
                });
                catalog.create_role_atomic(|oid| crate::storage::RoleRecord {
                    oid,
                    name: name.clone(),
                    rolsuper: *superuser,
                    rolinherit: *inherit,
                    rolcreaterole: *createrole,
                    rolcreatedb: *createdb,
                    rolcanlogin: *login,
                    rolreplication: *replication,
                    rolbypassrls: *bypassrls,
                    rolconnlimit: conn_limit.unwrap_or(-1),
                    rolvaliduntil: valid_until.clone(),
                    password: pw_verifier,
                })?;
                self.empty_ddl_result()
            }
            LogicalPlan::AlterRole {
                name,
                set_login,
                set_superuser,
                set_createdb,
                set_createrole,
                set_inherit,
                set_replication,
                set_bypassrls,
                set_conn_limit,
                set_valid_until,
                set_password,
            } => {
                let catalog = self.acl_catalog("ALTER ROLE")?;
                if crate::storage::is_reserved_role_name(name) {
                    return Err(Error::query_execution(format!("cannot alter built-in role \"{name}\"")));
                }
                let mut record = catalog
                    .get_role(name)?
                    .ok_or_else(|| Error::query_execution(format!("role \"{name}\" does not exist")))?;
                if let Some(v) = set_login {
                    record.rolcanlogin = *v;
                }
                if let Some(v) = set_superuser {
                    record.rolsuper = *v;
                }
                if let Some(v) = set_createdb {
                    record.rolcreatedb = *v;
                }
                if let Some(v) = set_createrole {
                    record.rolcreaterole = *v;
                }
                if let Some(v) = set_inherit {
                    record.rolinherit = *v;
                }
                if let Some(v) = set_replication {
                    record.rolreplication = *v;
                }
                if let Some(v) = set_bypassrls {
                    record.rolbypassrls = *v;
                }
                if let Some(v) = set_conn_limit {
                    record.rolconnlimit = v.unwrap_or(-1);
                }
                if let Some(v) = set_valid_until {
                    record.rolvaliduntil = v.clone();
                }
                if let Some(v) = set_password {
                    record.password = v.as_deref().map(|password| {
                        crate::protocol::postgres::password_store::role_password_for_storage(name, password)
                    });
                }
                catalog.save_role(&record)?;
                self.empty_ddl_result()
            }
            LogicalPlan::DropRole { name, if_exists } => {
                let catalog = self.acl_catalog("DROP ROLE")?;
                if crate::storage::is_reserved_role_name(name) {
                    return Err(Error::query_execution(format!("cannot drop built-in role \"{name}\"")));
                }
                if !catalog.role_exists(name)? {
                    if *if_exists {
                        return self.empty_ddl_result();
                    }
                    return Err(Error::query_execution(format!("role \"{name}\" does not exist")));
                }
                crate::privileges::statement::before_drop_role(&catalog, name)?;
                catalog.delete_role(name)?;
                self.empty_ddl_result()
            }
            LogicalPlan::GrantPrivileges {
                privileges,
                all_privileges,
                object_type,
                objects,
                grantees,
                with_grant_option,
            } => {
                let catalog = self.acl_catalog("GRANT")?;
                let statement = crate::privileges::statement::grant_from_plan(
                    privileges,
                    *all_privileges,
                    object_type,
                    objects,
                    grantees,
                    *with_grant_option,
                );
                crate::privileges::statement::execute(catalog.storage(), &statement)?;
                self.empty_ddl_result()
            }
            LogicalPlan::RevokePrivileges {
                privileges,
                all_privileges,
                object_type,
                objects,
                grantees,
            } => {
                let catalog = self.acl_catalog("REVOKE")?;
                let statement = crate::privileges::statement::revoke_from_plan(
                    privileges,
                    *all_privileges,
                    object_type,
                    objects,
                    grantees,
                );
                crate::privileges::statement::execute(catalog.storage(), &statement)?;
                self.empty_ddl_result()
            }
            LogicalPlan::AccessControl(statement) => {
                let catalog = self.acl_catalog("this statement")?;
                crate::privileges::statement::execute(catalog.storage(), statement)?;
                self.empty_ddl_result()
            }
            _ => unreachable!("unexpected plan in handle_role_acl_ddl_plan"),
        }
    }

    #[inline(never)]
    fn handle_misc_ddl_plan(&mut self, plan: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
        match plan {
            LogicalPlan::CreateEnumType { name, labels } => {
                let storage = self
                    .storage
                    .ok_or_else(|| Error::query_execution("CREATE TYPE requires storage context".to_string()))?;
                storage.catalog().register_enum_type(name, labels)?;
                self.empty_ddl_result()
            }
            LogicalPlan::CreateSchema { name, if_not_exists } => {
                let storage = self
                    .storage
                    .ok_or_else(|| Error::query_execution("CREATE SCHEMA requires storage context".to_string()))?;
                let created = storage.catalog().register_schema(name)?;
                if !created && !*if_not_exists {
                    return Err(Error::query_execution(format!("schema \"{name}\" already exists")));
                }
                self.empty_ddl_result()
            }
            LogicalPlan::DropSchema {
                names,
                if_exists,
                cascade,
            } => {
                let storage = self
                    .storage
                    .ok_or_else(|| Error::query_execution("DROP SCHEMA requires storage context".to_string()))?;
                crate::storage::ddl_journal::run_atomic_ddl(storage, || {
                    for name in names {
                        let catalog = storage.catalog();
                        if !catalog.schema_exists(name)? {
                            if *if_exists {
                                continue;
                            }
                            return Err(Error::query_execution(format!("schema \"{name}\" does not exist")));
                        }
                        let members = catalog.schema_members(name)?;
                        if !members.is_empty() && !*cascade {
                            return Err(Error::query_execution(format!(
                                "cannot drop schema {name} because other objects depend on it (use CASCADE)"
                            )));
                        }
                        if !members.is_empty() {
                            let req: Vec<(&str, bool, bool)> =
                                members.iter().map(|m| (m.as_str(), true, true)).collect();
                            ddl::handle_drop_tables(self, &req)?;
                        }
                        catalog.drop_schema_marker(name)?;
                    }
                    Ok(())
                })?;
                self.empty_ddl_result()
            }
            LogicalPlan::Notification(command) => {
                if let Some(state) = crate::session_scoped_state_tls() {
                    state.ensure_notify_txn_armed();
                }
                crate::notify::run_command(command)?;
                self.empty_ddl_result()
            }
            LogicalPlan::RowSecurity(command) => {
                let storage = self
                    .storage
                    .ok_or_else(|| Error::execution("No storage engine available"))?;
                crate::rls::command::execute(storage, command)?;
                self.empty_ddl_result()
            }
            LogicalPlan::ViewAsOwner { view, .. } => Err(crate::rls::view::not_rewritten(view)),
            LogicalPlan::Noop => self.empty_ddl_result(),
            LogicalPlan::DropEnumType { name, if_exists } => {
                let storage = self
                    .storage
                    .ok_or_else(|| Error::query_execution("DROP TYPE requires storage context".to_string()))?;
                storage.catalog().drop_pg_type(name, *if_exists)?;
                self.empty_ddl_result()
            }
            LogicalPlan::PgUtilityDdl(pg_plan) => crate::sql::pg_ddl_exec::execute(self, pg_plan),
            LogicalPlan::CreateExtension { name, if_not_exists } => handle_create_extension(self, name, *if_not_exists),
            LogicalPlan::DropExtension { name, if_exists } => {
                crate::sql::pg_ddl_exec::drop_pg_extension(self.storage_ref(), name, *if_exists)?;
                self.empty_ddl_result()
            }
            LogicalPlan::CreateDatabase { .. } | LogicalPlan::DropDatabase { .. } => self.empty_ddl_result(),
            LogicalPlan::DropTable { name, if_exists } => ddl::handle_drop_table(self, name, *if_exists, false),
            LogicalPlan::DropTableCascade { name, if_exists } => ddl::handle_drop_table(self, name, *if_exists, true),
            LogicalPlan::DropIndex { name, if_exists } => ddl::handle_drop_index(self, name, *if_exists),
            LogicalPlan::DropMulti { drops } => {
                let tables: Option<Vec<_>> = drops
                    .iter()
                    .map(|drop| match drop {
                        LogicalPlan::DropTable { name, if_exists } => Some((name.as_str(), *if_exists, false)),
                        LogicalPlan::DropTableCascade { name, if_exists } => Some((name.as_str(), *if_exists, true)),
                        _ => None,
                    })
                    .collect();
                if let Some(tables) = tables {
                    return ddl::handle_drop_tables(self, &tables);
                }
                for drop in drops {
                    let _ = self.plan_to_operator(drop)?;
                }
                self.empty_ddl_result()
            }
            LogicalPlan::Truncate { table_name } => ddl::handle_truncate(self, table_name),
            LogicalPlan::TruncateTables {
                table_names,
                restart_identity,
                cascade,
            } => ddl::handle_truncate_tables(self, table_names, *restart_identity, *cascade),
            _ => unreachable!("unexpected plan in handle_misc_ddl_plan"),
        }
    }

    #[inline(never)]
    fn handle_with_plan(
        &mut self,
        ctes: &[(String, Box<LogicalPlan>, Option<Vec<String>>)],
        query: &LogicalPlan,
        recursive: bool,
    ) -> Result<Box<dyn PhysicalOperator>> {
        let saved_hints = std::mem::take(&mut self.scan_decode_hints);
        let res = (|| -> Result<Box<dyn PhysicalOperator>> {
            for (cte_name, cte_plan, column_aliases) in ctes {
                let original_schema = cte_plan.schema();
                let cte_schema = if let Some(aliases) = column_aliases {
                    if aliases.len() == original_schema.columns.len() {
                        Arc::new(Schema::new(
                            original_schema
                                .columns
                                .iter()
                                .zip(aliases.iter())
                                .map(|(col, alias)| {
                                    let mut new_col = col.clone();
                                    new_col.name = alias.clone();
                                    new_col
                                })
                                .collect(),
                        ))
                    } else {
                        original_schema
                    }
                } else {
                    original_schema
                };

                if recursive {
                    const MAX_RECURSION_DEPTH: usize = 1000;
                    const MAX_RECURSION_ROWS: usize = 5_000_000;

                    let dedup_recursive = !matches!(cte_plan.as_ref(), LogicalPlan::Union { all: true, .. });
                    let mut all_tuples: Vec<Tuple> = Vec::new();
                    let mut seen = RecursiveTupleDedup::new();
                    let mut iteration = 0;

                    *self.recursive_base_scan_cache.borrow_mut() = Some(std::collections::HashMap::new());
                    let rec_res = (|| -> Result<()> {
                        let split_terms = match cte_plan.as_ref() {
                            LogicalPlan::Union { left, right, .. }
                                if !Self::plan_references_cte_name(left, cte_name) =>
                            {
                                Some((left.as_ref(), right.as_ref()))
                            }
                            _ => None,
                        };

                        self.add_cte(CteData {
                            name: cte_name.clone(),
                            tuples: Arc::new(Vec::new()),
                            schema: cte_schema.clone(),
                        });

                        let (initial_plan, step_plan) = match split_terms {
                            Some((anchor, rec_term)) => (anchor, rec_term),
                            None => (cte_plan.as_ref(), cte_plan.as_ref()),
                        };

                        self.scan_decode_hints = scan::compute_scan_decode_hints(initial_plan);
                        let mut cte_operator = self.plan_to_operator(initial_plan)?;
                        let mut new_tuples = Vec::new();
                        while let Some(tuple) = cte_operator.next()? {
                            let keep = if dedup_recursive {
                                let idx = all_tuples.len();
                                seen.insert(&all_tuples, &tuple, idx)
                            } else {
                                true
                            };
                            if keep {
                                all_tuples.push(tuple.clone());
                                new_tuples.push(tuple);
                                if all_tuples.len() > MAX_RECURSION_ROWS {
                                    return Err(Error::query_execution(format!(
                                        "Recursive CTE '{}' exceeded the {}-row materialization limit \
                                         (possible runaway recursion)",
                                        cte_name, MAX_RECURSION_ROWS
                                    )));
                                }
                            }
                        }

                        let step_hints = if split_terms.is_some() {
                            scan::compute_scan_decode_hints(step_plan)
                        } else {
                            std::mem::take(&mut self.scan_decode_hints)
                        };
                        self.scan_decode_hints = step_hints;

                        let fast_step = if split_terms.is_some() {
                            self.try_prepare_recursive_equi_step(step_plan, cte_name, &cte_schema)?
                        } else {
                            None
                        };

                        if let Some(ref pre_step) = fast_step {
                            let mut cur_tuples = std::mem::take(&mut new_tuples);
                            while !cur_tuples.is_empty() && iteration < MAX_RECURSION_DEPTH {
                                if let Some(ref ctx) = self.timeout_ctx {
                                    ctx.check_timeout()?;
                                }
                                iteration += 1;
                                let mut produced_any_overflow = false;
                                let mut next_tuples = Vec::new();
                                for cte_tuple in &cur_tuples {
                                    let Some(cte_key) =
                                        cte_tuple.values.get(pre_step.cte_key_idx).and_then(|v| match v {
                                            crate::Value::Int2(n) => Some(i64::from(*n)),
                                            crate::Value::Int4(n) => Some(i64::from(*n)),
                                            crate::Value::Int8(n) => Some(*n),
                                            _ => None,
                                        })
                                    else {
                                        continue;
                                    };
                                    let Some(matches) = pre_step.base_index.get(&cte_key) else {
                                        continue;
                                    };
                                    for &base_pos in matches {
                                        let Some(base_tuple) = pre_step.base_rows.get(base_pos) else {
                                            continue;
                                        };
                                        let Some(tuple) = pre_step.project_row(base_tuple, cte_tuple)? else {
                                            produced_any_overflow = true;
                                            break;
                                        };
                                        let keep = if dedup_recursive {
                                            let idx = all_tuples.len();
                                            seen.insert(&all_tuples, &tuple, idx)
                                        } else {
                                            true
                                        };
                                        if keep {
                                            all_tuples.push(tuple.clone());
                                            next_tuples.push(tuple);
                                            if all_tuples.len() > MAX_RECURSION_ROWS {
                                                return Err(Error::query_execution(format!(
                                                    "Recursive CTE '{}' exceeded the {}-row materialization limit \
                                                     (possible runaway recursion)",
                                                    cte_name, MAX_RECURSION_ROWS
                                                )));
                                            }
                                        }
                                    }
                                    if produced_any_overflow {
                                        break;
                                    }
                                }
                                if produced_any_overflow {
                                    new_tuples = cur_tuples;
                                    iteration -= 1;
                                    break;
                                }
                                cur_tuples = next_tuples;
                            }
                            if iteration < MAX_RECURSION_DEPTH && !new_tuples.is_empty() {
                                while !new_tuples.is_empty() && iteration < MAX_RECURSION_DEPTH {
                                    iteration += 1;
                                    self.add_cte(CteData {
                                        name: cte_name.clone(),
                                        tuples: Arc::new(std::mem::take(&mut new_tuples)),
                                        schema: cte_schema.clone(),
                                    });
                                    let mut cte_operator = self.plan_to_operator(step_plan)?;
                                    while let Some(tuple) = cte_operator.next()? {
                                        let keep = if dedup_recursive {
                                            let idx = all_tuples.len();
                                            seen.insert(&all_tuples, &tuple, idx)
                                        } else {
                                            true
                                        };
                                        if keep {
                                            all_tuples.push(tuple.clone());
                                            new_tuples.push(tuple);
                                            if all_tuples.len() > MAX_RECURSION_ROWS {
                                                return Err(Error::query_execution(format!(
                                                    "Recursive CTE '{}' exceeded the {}-row materialization limit \
                                                     (possible runaway recursion)",
                                                    cte_name, MAX_RECURSION_ROWS
                                                )));
                                            }
                                        }
                                    }
                                }
                            }
                        } else {
                            while !new_tuples.is_empty() && iteration < MAX_RECURSION_DEPTH {
                                iteration += 1;
                                self.add_cte(CteData {
                                    name: cte_name.clone(),
                                    tuples: Arc::new(std::mem::take(&mut new_tuples)),
                                    schema: cte_schema.clone(),
                                });

                                let mut cte_operator = self.plan_to_operator(step_plan)?;
                                while let Some(tuple) = cte_operator.next()? {
                                    let keep = if dedup_recursive {
                                        let idx = all_tuples.len();
                                        seen.insert(&all_tuples, &tuple, idx)
                                    } else {
                                        true
                                    };
                                    if keep {
                                        all_tuples.push(tuple.clone());
                                        new_tuples.push(tuple);
                                        if all_tuples.len() > MAX_RECURSION_ROWS {
                                            return Err(Error::query_execution(format!(
                                                "Recursive CTE '{}' exceeded the {}-row materialization limit \
                                                 (possible runaway recursion)",
                                                cte_name, MAX_RECURSION_ROWS
                                            )));
                                        }
                                    }
                                }
                            }
                        }

                        if iteration >= MAX_RECURSION_DEPTH {
                            tracing::warn!(
                                "Recursive CTE '{}' reached maximum recursion depth {}",
                                cte_name,
                                MAX_RECURSION_DEPTH
                            );
                        }
                        Ok(())
                    })();
                    *self.recursive_base_scan_cache.borrow_mut() = None;
                    rec_res?;

                    self.add_cte(CteData {
                        name: cte_name.clone(),
                        tuples: Arc::new(all_tuples),
                        schema: cte_schema,
                    });
                } else {
                    self.scan_decode_hints = scan::compute_scan_decode_hints(cte_plan);
                    let mut cte_operator = self.plan_to_operator(cte_plan)?;
                    let mut tuples = Vec::new();
                    while let Some(tuple) = cte_operator.next()? {
                        tuples.push(tuple);
                    }

                    self.add_cte(CteData {
                        name: cte_name.clone(),
                        tuples: Arc::new(tuples),
                        schema: cte_schema,
                    });
                }
            }

            self.scan_decode_hints = scan::compute_scan_decode_hints(query);
            self.plan_to_operator(query)
        })();
        self.scan_decode_hints = saved_hints;
        res
    }

    #[inline(never)]
    fn handle_unhandled_plan(&mut self, plan: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
        match plan {
            LogicalPlan::CreateFunction { name, .. } => Err(Error::query_execution(format!(
                "Function '{}' was NOT created: this execution path cannot register functions. \
                 Issue CREATE FUNCTION through execute() or execute_params() (it is DDL, not a query).",
                name
            ))),
            LogicalPlan::CreateProcedure { name, .. } => Err(Error::query_execution(format!(
                "Procedure '{}' was NOT created: this execution path cannot register procedures. \
                 Issue CREATE PROCEDURE through execute() or execute_params() (it is DDL, not a query).",
                name
            ))),
            LogicalPlan::DropFunction { name, .. } => Err(Error::query_execution(format!(
                "Function '{}' was NOT dropped: this execution path cannot drop functions. \
                 Issue DROP FUNCTION through execute() or execute_params() (it is DDL, not a query).",
                name
            ))),
            LogicalPlan::DropProcedure { name, .. } => Err(Error::query_execution(format!(
                "Procedure '{}' was NOT dropped: this execution path cannot drop procedures. \
                 Issue DROP PROCEDURE through execute() or execute_params() (it is DDL, not a query).",
                name
            ))),
            LogicalPlan::MergeInto { .. } => Err(Error::query_execution(
                "the statement was NOT executed: this execution path cannot run it. Issue it through \
                 execute() or execute_params() (it changes rows, it is not a query).",
            )),
            LogicalPlan::Call { name, .. } => Err(Error::query_execution(format!(
                "Procedure '{}' was NOT executed: this execution path cannot run procedure \
                 bodies. Invoke the procedure with a CALL statement through execute() or \
                 execute_params() (CALL returns no rows, so it is not a query).",
                name
            ))),
            LogicalPlan::Do { .. } => Err(Error::query_execution(
                "the DO block was NOT executed: this execution path cannot run it. Issue DO \
                 through execute() or execute_params() (DO returns no rows, so it is not a query).",
            )),
            LogicalPlan::CopyFile { .. } => Err(Error::query_execution(
                "COPY file plans must be executed through EmbeddedDatabase::execute() or execute_params()",
            )),
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::Switchover { target_node } => ddl::handle_switchover(self, target_node),
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::SwitchoverCheck { target_node } => ddl::handle_switchover_check(self, target_node),
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::ClusterStatus => ddl::handle_cluster_status(self),
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::SetNodeAlias { node_id, alias } => ddl::handle_set_node_alias(self, node_id, alias),
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::ShowTopology => ddl::handle_show_topology(self),
            _ => Err(Error::query_execution(format!(
                "Operator not yet implemented: {:?}",
                plan
            ))),
        }
    }

    /// Get storage engine reference (for submodules)
    pub(crate) fn storage(&self) -> Option<&StorageEngine> {
        self.storage
    }

    /// Build a fully-defaulted [`crate::storage::PersistedSequence`] from the
    /// `CREATE SEQUENCE` plan fields, resolving the PostgreSQL default rules:
    ///
    /// * `data_type` defaults to `bigint`; INCREMENT 0 is coerced to 1.
    /// * For an omitted MINVALUE/MAXVALUE: ascending defaults are
    ///   `min = 1`, `max = type-max`; descending are `min = type-min`,
    ///   `max = -1`. An explicit `NO MINVALUE`/`NO MAXVALUE` forces the same
    ///   type/sign default.
    /// * `START` defaults to `min` (ascending) / `max` (descending). If an
    ///   explicit START sits below an ascending default `min = 1`, the min is
    ///   widened to START (so START is in range), mirroring PG leniency.
    /// * `cache` is clamped to `>= 1`.
    ///
    /// Validates `min <= max` and `start` in `[min, max]`, erroring otherwise.
    #[allow(clippy::too_many_arguments)]
    fn build_sequence_def(
        name: &str,
        data_type: Option<&str>,
        start_value: Option<i64>,
        increment_by: Option<i64>,
        min_value: Option<i64>,
        no_minvalue: bool,
        max_value: Option<i64>,
        no_maxvalue: bool,
        cache: Option<i64>,
        cycle: bool,
        owned_by: Option<(String, String)>,
    ) -> Result<crate::storage::PersistedSequence> {
        let data_type = data_type.unwrap_or("bigint").to_string();
        let increment = match increment_by.unwrap_or(1) {
            0 => 1,
            n => n,
        };
        let (type_min, type_max) = crate::storage::PersistedSequence::type_bounds(&data_type);

        // Sign-aware type defaults for an omitted (or NO MIN/MAXVALUE) bound.
        let default_min = if increment >= 0 { 1 } else { type_min };
        let default_max = if increment >= 0 { type_max } else { -1 };

        let mut min = match (min_value, no_minvalue) {
            (Some(n), _) => n,
            _ => default_min, // omitted or NO MINVALUE
        };
        let max = match (max_value, no_maxvalue) {
            (Some(n), _) => n,
            _ => default_max,
        };

        let start = match start_value {
            Some(s) => s,
            None => {
                if increment >= 0 {
                    min
                } else {
                    max
                }
            }
        };

        // PG leniency: an explicit ascending START below the default min=1
        // widens min to START (only when min was not explicitly given).
        if increment >= 0 && min_value.is_none() && !no_minvalue && start < min {
            min = start;
        }

        if min > max {
            return Err(Error::sequence_parameter_invalid(format!(
                "CREATE SEQUENCE \"{name}\": MINVALUE ({min}) must be <= MAXVALUE ({max})"
            )));
        }
        if start < min || start > max {
            return Err(Error::sequence_parameter_invalid(format!(
                "CREATE SEQUENCE \"{name}\": START value ({start}) out of bounds [{min}, {max}]"
            )));
        }

        let (owned_by_table, owned_by_column) = match owned_by {
            Some((t, c)) => (Some(t), Some(c)),
            None => (None, None),
        };

        Ok(crate::storage::PersistedSequence {
            name: name.to_string(),
            data_type,
            start_value: start,
            increment_by: increment,
            min_value: min,
            max_value: max,
            cache: cache.unwrap_or(crate::storage::DEFAULT_SEQUENCE_CACHE).max(1),
            cycle,
            owned_by_table,
            owned_by_column,
        })
    }

    // -------------------------------------------------------------------
    // Role / ACL execution helpers.
    //
    // *** READ THIS BEFORE REUSING ANYTHING BELOW. *** These helpers write and
    // read a catalog of roles and grants. They do NOT authorise anything, and
    // no caller of theirs does either: this build performs ZERO privilege
    // checks at any DML choke point. The value of the catalog is that
    // introspection stops lying (GRANT no longer vanishes while reporting
    // success, pg_roles no longer invents two all-privilege superusers) — not
    // that access is restricted.
    // -------------------------------------------------------------------

    /// Storage handle for the role/ACL catalog, or a loud error naming the
    /// statement that needs it.
    fn acl_catalog(&self, statement: &str) -> Result<crate::storage::Catalog<'a>> {
        let storage = self
            .storage
            .ok_or_else(|| Error::query_execution(format!("{statement} requires storage context")))?;
        Ok(storage.catalog())
    }

    /// A DDL-shaped empty result (zero columns, zero rows) — the same shape
    /// `DROP SEQUENCE` / `CREATE SCHEMA` return.
    fn empty_ddl_result(&self) -> Result<Box<dyn PhysicalOperator>> {
        Ok(Box::new(
            ScanOperator::new(
                String::new(),
                Arc::new(crate::Schema { columns: vec![] }),
                None,
                vec![],
                vec![],
            )
            .with_timeout(self.timeout_ctx()),
        ))
    }

    /// Get timeout context (for submodules)
    pub(crate) fn timeout_ctx(&self) -> Option<TimeoutContext> {
        self.timeout_ctx.clone()
    }

    /// Get query parameters (for submodules)
    pub(crate) fn parameters(&self) -> &[crate::Value] {
        &self.parameters
    }

    /// Get transaction context (for submodules)
    pub(crate) fn transaction(&self) -> Option<&'a crate::storage::Transaction> {
        self.transaction
    }

    /// R2.3: is the attached transaction's snapshot guaranteed to be as fresh
    /// as current storage at statement start?
    ///
    /// True for **ReadCommitted session transactions**: every session
    /// statement path (`touch_session_for_statement`, the inline refresh in
    /// `query_in_session` / `execute_in_session`) calls
    /// `Transaction::refresh_snapshot` before executing, and the v3.39
    /// conflict-registry snapshot barrier guarantees the refreshed snapshot's
    /// data is fully applied — so an index probe / pushdown against CURRENT
    /// storage returns the same committed state the snapshot read would.
    ///
    /// Everything else stays on the slow path:
    /// - RepeatableRead/Serializable keep their BEGIN snapshot; current
    ///   storage may contain later commits, which a pushdown would leak
    ///   (documented R2.3 decision: no cheap no-commit-since-snapshot proof,
    ///   so RR/Serializable always bail).
    /// - Embedded global-slot transactions (`session_id() == None`) are
    ///   nominally ReadCommitted but never refresh per statement, so their
    ///   de-facto snapshot reads must not be widened to current storage.
    ///
    /// A statement that rows move under reads its snapshot all the same
    /// (`Self::run_over_moving_rows`).
    ///
    /// The other fresh case is **one autocommit statement's own transaction**
    /// (`StorageEngine::begin_autocommit_transaction`, `is_statement_scoped`):
    /// it took its snapshot when the statement began and ends with it, so it is
    /// ReadCommitted with nothing older to preserve. Since 4.42.0 such a
    /// transaction reaches the executors of a statement's nested reads (a
    /// `SET col = (SELECT …)` subquery, so that it sees the rows the statement
    /// has already staged); without this case every one of those reads was a
    /// full scan with a write-set merge, where 4.41 probed an index (pg35
    /// `UPDATE+subquery`: 34x slower). The per-table half of the gate below
    /// still sends a table the statement HAS written to the merging scan.
    fn txn_snapshot_is_statement_fresh(txn: &crate::storage::Transaction) -> bool {
        txn.isolation_level() == crate::session::IsolationLevel::ReadCommitted
            && (txn.session_id().is_some() || txn.is_statement_scoped())
            && !txn.reads_its_snapshot()
            && txn.existing_ddl_journal().is_none_or(|j| j.is_empty())
    }

    /// R2.3 coarse fast-path gate, for sites that haven't resolved the target
    /// table yet: true when an attached transaction rules out index probes
    /// and pushdowns regardless of which table the query reads.
    pub(crate) fn txn_forces_slow_reads(&self) -> bool {
        self.transaction
            .is_some_and(|txn| !Self::txn_snapshot_is_statement_fresh(txn))
    }

    /// R2.3 per-table fast-path gate: true when reads of `table` must take
    /// the slow Volcano + write-set-merge path because of the attached
    /// transaction. That is the case when the snapshot freshness argument of
    /// [`txn_snapshot_is_statement_fresh`] doesn't hold, or when the
    /// transaction has staged writes touching `table` (read-your-writes must
    /// come from the write set / insert_log — index and base storage only
    /// reflect them at commit).
    pub(crate) fn txn_forces_slow_reads_for_table(&self, table: &str) -> bool {
        self.transaction
            .is_some_and(|txn| !Self::txn_snapshot_is_statement_fresh(txn) || txn.has_writes_for_table(table))
    }

    /// True when `txn_forces_slow_reads_for_table` can be satisfied by an exact
    /// index candidate probe + write-set merge instead of a full-table scan:
    /// - `REPEATABLE READ` / `SERIALIZABLE` (`txn.serializable_txn().is_some()`)
    /// - Statement-fresh `READ COMMITTED` (`Self::txn_snapshot_is_statement_fresh(txn)`),
    ///   preserving the R2.3 exclusion of non-refreshing global-slot transactions
    ///   (`session_id() == None && !is_statement_scoped()`).
    pub(crate) fn txn_supports_index_probe(&self) -> bool {
        self.transaction.is_some_and(|txn| {
            !txn.is_statement_view_query_read()
                && (txn.serializable_txn().is_some() || Self::txn_snapshot_is_statement_fresh(txn))
        })
    }
}

impl Default for Executor<'_> {
    fn default() -> Self {
        Self::new()
    }
}

/// Compare two values for sorting
pub(crate) fn compare_values(a: &crate::Value, b: &crate::Value) -> std::cmp::Ordering {
    use crate::Value;
    use std::cmp::Ordering;

    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,

        (Value::Boolean(a), Value::Boolean(b)) => a.cmp(b),

        (Value::Int2(a), Value::Int2(b)) => a.cmp(b),
        (Value::Int4(a), Value::Int4(b)) => a.cmp(b),
        (Value::Int8(a), Value::Int8(b)) => a.cmp(b),

        (Value::Float4(a), Value::Float4(b)) => crate::sql::evaluator::cmp_pg_f64(f64::from(*a), f64::from(*b)),
        (Value::Float8(a), Value::Float8(b)) => crate::sql::evaluator::cmp_pg_f64(*a, *b),

        (Value::String(a), Value::String(b)) => a.cmp(b),
        (Value::Bytes(a), Value::Bytes(b)) => a.cmp(b),

        (Value::Uuid(a), Value::Uuid(b)) => a.cmp(b),
        (Value::Timestamp(a), Value::Timestamp(b)) => a.cmp(b),
        // Date, Time, Interval — without these arms two distinct
        // values compared equal under type_priority, which broke
        // GROUP BY / ORDER BY on any of these columns (B35).
        (Value::Date(a), Value::Date(b)) => a.cmp(b),
        (Value::Time(a), Value::Time(b)) => a.cmp(b),
        (Value::Interval(a), Value::Interval(b)) => a.cmp(b),
        // Numeric compares by exact NUMERIC value via `cmp_sort` (parses the
        // canonical decimal strings to `rust_decimal::Decimal`), so ORDER BY /
        // MIN / MAX / DISTINCT over a numeric column order numerically
        // (2 < 10 < 100) rather than lexicographically ("10" < "2"). `cmp_sort`
        // overlays PG rank ordering (-Inf < finite < +Inf < NaN) as soon as a
        // NaN/±Infinity token participates. The string-based `Value` `Hash`/`Eq`
        // still agree because a canonical decimal string is unique per value.
        (Value::Numeric(a), Value::Numeric(b)) => crate::sql::numeric_special::cmp_sort(a, b),
        // For JSON and complex types, compare as strings
        (Value::Json(a), Value::Json(b)) => a.to_string().cmp(&b.to_string()),
        (Value::Array(a), Value::Array(b)) => {
            // Lexicographic array comparison
            a.len().cmp(&b.len()).then_with(|| {
                for (val_a, val_b) in a.iter().zip(b.iter()) {
                    let cmp = compare_values(val_a, val_b);
                    if cmp != Ordering::Equal {
                        return cmp;
                    }
                }
                Ordering::Equal
            })
        }
        (Value::Vector(a), Value::Vector(b)) => {
            // Compare vector length first, then lexicographically
            a.len().cmp(&b.len()).then_with(|| {
                for (val_a, val_b) in a.iter().zip(b.iter()) {
                    let cmp = crate::sql::evaluator::cmp_pg_f64(f64::from(*val_a), f64::from(*val_b));
                    if cmp != Ordering::Equal {
                        return cmp;
                    }
                }
                Ordering::Equal
            })
        }

        // Different types - order by type priority
        _ => {
            fn type_priority(val: &Value) -> u8 {
                match val {
                    Value::Null => 0,
                    Value::Boolean(_) => 1,
                    Value::Int2(_) => 2,
                    Value::Int4(_) => 3,
                    Value::Int8(_) => 4,
                    Value::Float4(_) => 5,
                    Value::Float8(_) => 6,
                    Value::Numeric(_) => 7,
                    Value::String(_) => 8,
                    Value::Bytes(_) => 9,
                    Value::Uuid(_) => 10,
                    Value::Timestamp(_) => 11,
                    Value::Date(_) => 12,
                    Value::Time(_) => 13,
                    Value::Json(_) => 14,
                    Value::Array(_) => 15,
                    Value::Vector(_) => 16,
                    // Storage references (shouldn't normally appear in user data)
                    Value::DictRef { .. } => 17,
                    Value::CasRef { .. } => 18,
                    Value::ColumnarRef => 19,
                    Value::Interval(_) => 20, // Interval type
                    Value::PgScalar(_) => 21,
                }
            }
            type_priority(a).cmp(&type_priority(b))
        }
    }
}

/// Dispatch `CREATE EXTENSION <name>` to the matching installer.
///
/// Phase 2 of the code-graph track knows one extension — `hdb_code`,
/// which runs the `_hdb_code_*` bootstrap. Any other name returns
/// `Error` unless `if_not_exists = true`, in which case we treat it
/// as a silent no-op (mirrors stock PG's permissive behaviour when
/// an unavailable extension is declared defensively in migrations).
fn handle_create_extension<'a>(
    executor: &Executor<'a>,
    name: &str,
    if_not_exists: bool,
) -> Result<Box<dyn PhysicalOperator>> {
    crate::sql::pg_ddl_exec::install_pg_extension(executor.storage_ref(), name, if_not_exists, None, None)?;
    Ok(Box::new(MaterializedOperator::new(
        vec![],
        Arc::new(Schema { columns: vec![] }),
    )))
}

/// Does this scalar subquery's plan reference a relation no scope INSIDE it
/// provides — i.e. is it CORRELATED with the enclosing query (GH#29 c7, M5)?
///
/// Structural, and deliberately conservative in one direction only: it may
/// answer `false` for a correlation it cannot see, never `true` for a
/// subquery that is self-contained. Two rules make that hold:
///
/// * every relation of every level of the subquery counts as available
///   (its own scans, table functions, CTEs, derived-table aliases, and the
///   same for any subquery nested inside it), so an inner reference is never
///   mistaken for an outer one;
/// * only a QUALIFIED reference is evidence. A bare name cannot be told apart
///   from a projection's own synthesized output (`agg_0` for an aggregate)
///   without re-running name resolution, so a bare outer reference simply
///   keeps the subquery's own error instead of being claimed as a
///   correlation.
///
/// The caller uses it to decide WHICH refusal a failed materialization earns:
/// the 0A000 "correlated subquery in JOIN ... ON is not supported" for a
/// reference that is demonstrably outer, or the subquery's own error — its
/// own message and its own SQLSTATE — for everything else.
pub(crate) fn scalar_subquery_is_correlated(subquery: &crate::sql::LogicalPlan) -> bool {
    let mut relations: std::collections::HashSet<String> = std::collections::HashSet::new();
    collect_plan_relations(subquery, &mut relations);

    let mut qualifiers: Vec<String> = Vec::new();
    collect_plan_qualifiers(subquery, &mut qualifiers);

    // GH#29 (c9, m6): the qualifier is compared AS WRITTEN (case-folded), not
    // pushed through `normalized_relation_key`. The relation set already holds
    // BOTH spellings of every scanned relation, so normalizing the lookup key
    // too only widened "self-contained": it made the full-key entry
    // unreachable (every lookup key was already bare) and read a genuinely
    // OUTER `other.mc.k` as in-scope because its bare tail matched an inner
    // scan.
    qualifiers
        .iter()
        .any(|qualifier| !relations.contains(&qualifier.to_ascii_lowercase()))
}

/// v05.4: does `subquery` carry a qualifier that no scope inside it provides
/// and that is the REAL name of one of its own aliased scans? The planner keeps
/// such a qualifier only when an outer level owns the name (`acct.grp` inside
/// `FROM acct AS a` under an outer `acct`), so it is an outer reference; run
/// once, the executor's real-name fallback would read it as the inner alias
/// instead of failing.
pub(crate) fn scalar_subquery_reads_outer_by_real_name(subquery: &crate::sql::LogicalPlan) -> bool {
    let mut real_names: std::collections::HashSet<String> = std::collections::HashSet::new();
    collect_aliased_scan_real_names(subquery, &mut real_names);
    if real_names.is_empty() {
        return false;
    }
    let mut relations: std::collections::HashSet<String> = std::collections::HashSet::new();
    collect_plan_relations(subquery, &mut relations);
    let mut qualifiers: Vec<String> = Vec::new();
    collect_plan_qualifiers(subquery, &mut qualifiers);
    qualifiers.iter().any(|qualifier| {
        let qualifier = qualifier.to_ascii_lowercase();
        !relations.contains(&qualifier) && real_names.contains(&qualifier)
    })
}

/// Both spellings of the real name of every ALIASED scan in `plan` (the
/// subquery's own FROM levels; nested sub-plans in expressions are not
/// visited).
fn collect_aliased_scan_real_names(plan: &crate::sql::LogicalPlan, names: &mut std::collections::HashSet<String>) {
    use crate::sql::LogicalPlan;
    match plan {
        LogicalPlan::Scan {
            table_name,
            alias: Some(_),
            ..
        }
        | LogicalPlan::FilteredScan {
            table_name,
            alias: Some(_),
            ..
        } => insert_relation_spellings(table_name, names),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::LockRows { input, .. } => collect_aliased_scan_real_names(input, names),
        LogicalPlan::Join { left, right, .. } => {
            collect_aliased_scan_real_names(left, names);
            collect_aliased_scan_real_names(right, names);
        }
        _ => {}
    }
}

/// One relation spelling, comparable with another (GH#29 c8, m4).
///
/// A `Scan`'s `table_name` is the RESOLVED storage key, which
/// [`crate::sql::Planner::schema_qualified_key`] writes as `schema.table`
/// outside `public` / `pg_catalog`, while a column qualifier in the very same
/// subquery is the BARE relation name (`mc.k` over `FROM analytics.mc`).
/// Comparing the two spellings verbatim reported a self-contained subquery as
/// correlated, which is exactly the misdiagnosis M5 removed: the real error
/// was replaced by the `0A000` refusal.
fn normalized_relation_key(name: &str) -> String {
    crate::sql::Planner::split_schema_key(name).1.to_ascii_lowercase()
}

/// Both spellings of a scanned relation: the key as the plan carries it and
/// the bare relation name. See [`normalized_relation_key`].
fn insert_relation_spellings(name: &str, relations: &mut std::collections::HashSet<String>) {
    relations.insert(name.to_ascii_lowercase());
    relations.insert(normalized_relation_key(name));
}

/// Every relation name / alias any level of `plan` brings into scope.
/// See [`scalar_subquery_is_correlated`].
fn collect_plan_relations(plan: &crate::sql::LogicalPlan, relations: &mut std::collections::HashSet<String>) {
    use crate::sql::LogicalPlan;
    let mut stack = vec![plan];
    while let Some(cur) = stack.pop() {
        match cur {
            // An aliased scan is visible by its alias only: its real name names an
            // outer relation when one exists (the planner rewrites a lenient
            // real-name reference to the alias when none does).
            LogicalPlan::Scan { table_name, alias, .. } => match alias {
                Some(alias) => insert_relation_spellings(alias, relations),
                None => insert_relation_spellings(table_name, relations),
            },
            LogicalPlan::FilteredScan {
                table_name,
                alias,
                predicate,
                ..
            } => {
                match alias {
                    Some(alias) => insert_relation_spellings(alias, relations),
                    None => insert_relation_spellings(table_name, relations),
                }
                if let Some(predicate) = predicate {
                    collect_expr_relations(predicate, relations);
                }
            }
            LogicalPlan::TableFunction {
                function_name,
                alias,
                args,
                ..
            } => {
                relations.insert(function_name.to_ascii_lowercase());
                if let Some(alias) = alias {
                    relations.insert(alias.to_ascii_lowercase());
                }
                for arg in args {
                    collect_expr_relations(arg, relations);
                }
            }
            LogicalPlan::Project {
                input,
                exprs,
                source_alias,
                ..
            } => {
                if let Some(source_alias) = source_alias {
                    relations.insert(source_alias.to_ascii_lowercase());
                }
                for expr in exprs {
                    collect_expr_relations(expr, relations);
                }
                stack.push(input);
            }
            LogicalPlan::Filter { input, predicate } => {
                collect_expr_relations(predicate, relations);
                stack.push(input);
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => {
                for expr in group_by.iter().chain(aggr_exprs.iter()) {
                    collect_expr_relations(expr, relations);
                }
                if let Some(having) = having {
                    collect_expr_relations(having, relations);
                }
                stack.push(input);
            }
            LogicalPlan::Sort { input, exprs, .. } => {
                for expr in exprs {
                    collect_expr_relations(expr, relations);
                }
                stack.push(input);
            }
            LogicalPlan::Limit { input, .. } | LogicalPlan::LockRows { input, .. } => {
                stack.push(input);
            }
            LogicalPlan::Join { left, right, on, .. } => {
                if let Some(on) = on {
                    collect_expr_relations(on, relations);
                }
                stack.push(right);
                stack.push(left);
            }
            LogicalPlan::Union { left, right, .. }
            | LogicalPlan::Intersect { left, right, .. }
            | LogicalPlan::Except { left, right, .. } => {
                stack.push(right);
                stack.push(left);
            }
            LogicalPlan::With { ctes, query, .. } => {
                stack.push(query);
                for (name, cte, _) in ctes {
                    relations.insert(name.to_ascii_lowercase());
                    stack.push(cte);
                }
            }
            _ => {}
        }
    }
}

/// The relations of every sub-plan reachable through `expr` (a scalar, `IN`
/// or `EXISTS` subquery brings its own FROM scope).
fn collect_expr_relations(expr: &crate::sql::LogicalExpr, relations: &mut std::collections::HashSet<String>) {
    walk_expr_subplans(expr, &mut |plan| collect_plan_relations(plan, relations));
}

/// Every QUALIFIED column reference in every expression of `plan`, at every
/// level. See [`scalar_subquery_is_correlated`].
fn collect_plan_qualifiers(plan: &crate::sql::LogicalPlan, qualifiers: &mut Vec<String>) {
    use crate::sql::LogicalPlan;
    let mut stack = vec![plan];
    while let Some(cur) = stack.pop() {
        match cur {
            LogicalPlan::FilteredScan {
                predicate: Some(predicate),
                ..
            } => collect_expr_qualifiers(predicate, qualifiers),
            LogicalPlan::Filter { input, predicate } => {
                collect_expr_qualifiers(predicate, qualifiers);
                stack.push(input);
            }
            LogicalPlan::Project {
                input,
                exprs,
                distinct_on,
                ..
            } => {
                for expr in exprs {
                    collect_expr_qualifiers(expr, qualifiers);
                }
                if let Some(distinct_on) = distinct_on {
                    for expr in distinct_on {
                        collect_expr_qualifiers(expr, qualifiers);
                    }
                }
                stack.push(input);
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => {
                for expr in group_by.iter().chain(aggr_exprs.iter()) {
                    collect_expr_qualifiers(expr, qualifiers);
                }
                if let Some(having) = having {
                    collect_expr_qualifiers(having, qualifiers);
                }
                stack.push(input);
            }
            LogicalPlan::Sort { input, exprs, .. } => {
                for expr in exprs {
                    collect_expr_qualifiers(expr, qualifiers);
                }
                stack.push(input);
            }
            LogicalPlan::Limit { input, .. } | LogicalPlan::LockRows { input, .. } => {
                stack.push(input);
            }
            LogicalPlan::Join { left, right, on, .. } => {
                if let Some(on) = on {
                    collect_expr_qualifiers(on, qualifiers);
                }
                stack.push(right);
                stack.push(left);
            }
            LogicalPlan::Union { left, right, .. }
            | LogicalPlan::Intersect { left, right, .. }
            | LogicalPlan::Except { left, right, .. } => {
                stack.push(right);
                stack.push(left);
            }
            LogicalPlan::With { ctes, query, .. } => {
                stack.push(query);
                for (_, cte, _) in ctes {
                    stack.push(cte);
                }
            }
            LogicalPlan::TableFunction { args, .. } => {
                for arg in args {
                    collect_expr_qualifiers(arg, qualifiers);
                }
            }
            _ => {}
        }
    }
}

/// Every qualifier of every column reference of one expression, descending
/// into the sub-plans of nested subqueries (whose own relations are in the
/// available set, so a reference resolved there is not a correlation).
fn collect_expr_qualifiers(expr: &crate::sql::LogicalExpr, qualifiers: &mut Vec<String>) {
    use crate::sql::LogicalExpr;
    if let LogicalExpr::Column { table: Some(table), .. } = expr {
        qualifiers.push(table.clone());
    }
    walk_expr_children(expr, &mut |child| collect_expr_qualifiers(child, qualifiers));
    walk_expr_subplans(expr, &mut |plan| collect_plan_qualifiers(plan, qualifiers));
}

/// Apply `visit` to every directly nested expression of `expr`. The one place
/// the `LogicalExpr` shape is walked for [`scalar_subquery_is_correlated`].
pub(crate) fn walk_expr_children<'a>(
    expr: &'a crate::sql::LogicalExpr,
    visit: &mut dyn FnMut(&'a crate::sql::LogicalExpr),
) {
    use crate::sql::LogicalExpr;
    match expr {
        LogicalExpr::BinaryExpr { left, right, .. } => {
            visit(left.as_ref());
            visit(right.as_ref());
        }
        LogicalExpr::UnaryExpr { expr, .. }
        | LogicalExpr::IsNull { expr, .. }
        | LogicalExpr::Cast { expr, .. }
        | LogicalExpr::InSet { expr, .. }
        | LogicalExpr::InSubquery { expr, .. } => visit(expr.as_ref()),
        LogicalExpr::Between { expr, low, high, .. } => {
            visit(expr.as_ref());
            visit(low.as_ref());
            visit(high.as_ref());
        }
        LogicalExpr::InList { expr, list, .. } => {
            visit(expr.as_ref());
            for item in list {
                visit(item);
            }
        }
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => {
            if let Some(expr) = expr {
                visit(expr.as_ref());
            }
            for (when, then) in when_then {
                visit(when);
                visit(then);
            }
            if let Some(else_result) = else_result {
                visit(else_result.as_ref());
            }
        }
        LogicalExpr::ScalarFunction { args, .. } | LogicalExpr::AggregateFunction { args, .. } => {
            for arg in args {
                visit(arg);
            }
        }
        LogicalExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for expr in args.iter().chain(partition_by.iter()) {
                visit(expr);
            }
            for (expr, _) in order_by {
                visit(expr);
            }
        }
        LogicalExpr::Tuple { items } => {
            for item in items {
                visit(item);
            }
        }
        LogicalExpr::ArraySubscript { array, index } => {
            visit(array.as_ref());
            visit(index.as_ref());
        }
        // Leaves: literals, parameters, column references, wildcards, bound
        // columns, row markers, the DEFAULT placeholder — and the subquery
        // nodes, whose CHILD is a plan (see `walk_expr_subplans`).
        _ => {}
    }
}

/// Apply `visit` to every sub-PLAN reachable through `expr`, at any depth.
pub(crate) fn walk_expr_subplans(expr: &crate::sql::LogicalExpr, visit: &mut dyn FnMut(&crate::sql::LogicalPlan)) {
    use crate::sql::LogicalExpr;
    match expr {
        LogicalExpr::ScalarSubquery { subquery } | LogicalExpr::Exists { subquery, .. } => visit(subquery.as_ref()),
        LogicalExpr::InSubquery { subquery, .. } => visit(subquery.as_ref()),
        _ => {}
    }
    walk_expr_children(expr, &mut |child| walk_expr_subplans(child, visit));
}

#[cfg(all(test, feature = "vector-search"))]
pub(crate) mod ann_publication_tests;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod statement_fresh_read_gate_tests {
    use super::Executor;
    use crate::EmbeddedDatabase;

    /// One autocommit statement's own transaction is statement-fresh: a nested
    /// read may probe an index, except on a table the statement has written,
    /// whose rows come from the write set. The embedded handle's explicit
    /// transaction keeps its snapshot and stays on the merging scan.
    #[test]
    fn an_autocommit_statement_probes_the_tables_it_has_not_written() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE written(id INT PRIMARY KEY, v INT)").unwrap();
        db.execute("CREATE TABLE other(id INT PRIMARY KEY, v INT)").unwrap();

        let statement = db.storage.begin_autocommit_transaction().unwrap();
        {
            let executor = Executor::with_storage(&db.storage).with_transaction(&statement);
            assert!(!executor.txn_forces_slow_reads());
            assert!(!executor.txn_forces_slow_reads_for_table("written"));
            statement.put(b"data:written:1".to_vec(), vec![1]).unwrap();
            assert!(executor.txn_forces_slow_reads_for_table("written"));
            assert!(!executor.txn_forces_slow_reads_for_table("other"));
        }
        statement.rollback().unwrap();

        let explicit = db.storage.begin_transaction().unwrap();
        {
            let executor = Executor::with_storage(&db.storage).with_transaction(&explicit);
            assert!(executor.txn_forces_slow_reads());
            assert!(executor.txn_forces_slow_reads_for_table("other"));
        }
        explicit.rollback().unwrap();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod once_subquery_context_tests {
    use super::{Executor, TimeoutContext};
    use crate::sql::{LogicalExpr, LogicalPlan};
    use crate::{EmbeddedDatabase, Error, Value};
    use std::time::{Duration, Instant};

    fn scan(db: &EmbeddedDatabase) -> LogicalPlan {
        LogicalPlan::Scan {
            table_name: "once_inner".into(),
            alias: None,
            schema: std::sync::Arc::new(db.storage.catalog().get_table_schema("once_inner").unwrap()),
            projection: None,
            as_of: None,
        }
    }

    fn expressions(plan: LogicalPlan) -> [LogicalExpr; 4] {
        [
            LogicalExpr::InSubquery {
                expr: Box::new(LogicalExpr::Literal(Value::Int4(1))),
                subquery: Box::new(plan.clone()),
                negated: false,
            },
            LogicalExpr::ScalarSubquery {
                subquery: Box::new(plan.clone()),
            },
            LogicalExpr::Exists {
                subquery: Box::new(plan.clone()),
                negated: false,
            },
            LogicalExpr::Exists {
                subquery: Box::new(plan),
                negated: true,
            },
        ]
    }

    fn seed() -> EmbeddedDatabase {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE once_inner(id INT PRIMARY KEY)").unwrap();
        db.execute("INSERT INTO once_inner VALUES(1)").unwrap();
        db
    }

    #[test]
    fn once_subqueries_share_the_expired_parent_deadline_without_false_or_null() {
        let db = seed();
        for expression in expressions(scan(&db)) {
            let mut executor = Executor::with_storage(&db.storage);
            let mut timeout = TimeoutContext::new(Some(1));
            timeout.start_time = Instant::now()
                .checked_sub(Duration::from_secs(2))
                .expect("the test clock must allow a deadline two seconds in the past");
            executor.timeout_ctx = Some(timeout);
            let error = executor.materialize_subqueries(&expression).unwrap_err();
            assert!(matches!(error, Error::QueryTimeout(_)), "{expression:?}: {error}");
        }
    }

    #[test]
    fn once_subqueries_return_obsolete_inner_layout_errors_without_fallback() {
        let db = seed();
        let old_plan = scan(&db);
        db.execute("ALTER TABLE once_inner ADD COLUMN extra INT").unwrap();
        for expression in expressions(old_plan) {
            for join_context in [false, true] {
                let executor = Executor::with_storage(&db.storage);
                let error = executor
                    .materialize_subqueries_inner(&expression, join_context)
                    .unwrap_err();
                assert!(
                    crate::storage::layout_epochs::is_layout_changed(&error),
                    "{expression:?}, join={join_context}: {error}"
                );
            }
        }
    }

    #[test]
    fn quarantined_once_subqueries_return_storage_error_without_repair_writes() {
        let db = seed();
        db.execute("CREATE TABLE once_healthy(id INT PRIMARY KEY)").unwrap();
        db.execute("INSERT INTO once_healthy VALUES(7)").unwrap();
        let inner_plan = scan(&db);
        let raw = db.storage.db();
        let image = || {
            let mut read = rocksdb::ReadOptions::default();
            read.set_total_order_seek(true);
            raw.iterator_opt(rocksdb::IteratorMode::Start, read)
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap()
        };
        let before = image();
        let sequence = raw.latest_sequence_number();
        let refusals = db.storage.write_gate().refusals();

        // Use the actual recovery fence, including its read and write gates.
        let _ = db
            .storage
            .quarantine_generic_indexes("once_inner", "test actual-state reconciliation failure");
        let expected = db.storage.check_table_readable("once_inner").unwrap_err();
        assert!(matches!(expected, Error::Storage(_)), "{expected}");
        assert!(!crate::storage::layout_epochs::is_layout_changed(&expected));
        assert!(!expected.is_applied_publication_failure());
        assert!(db.storage.write_gate().check_table_available("once_inner").is_err());
        for expression in expressions(inner_plan) {
            for join_context in [false, true] {
                let executor = Executor::with_storage(&db.storage);
                let error = executor
                    .materialize_subqueries_inner(&expression, join_context)
                    .unwrap_err();
                assert!(matches!(error, Error::Storage(_)), "{expression:?}: {error}");
                assert_eq!(
                    error.to_string(),
                    expected.to_string(),
                    "{expression:?}, join={join_context}"
                );
            }
        }
        assert_eq!(
            db.query_with_columns("SELECT id FROM once_healthy")
                .unwrap()
                .0
                .first()
                .unwrap()
                .values,
            vec![Value::Int4(7)]
        );
        assert_eq!(
            raw.latest_sequence_number(),
            sequence,
            "quarantine/read must not repair storage"
        );
        assert_eq!(image(), before, "quarantine/read must preserve every durable key/value");
        assert_eq!(
            db.storage.write_gate().refusals(),
            refusals,
            "no attempted repair writes"
        );
    }

    #[test]
    fn legacy_unbound_introspection_fallback_stays_false_or_null() {
        let db = seed();
        let unsupported = LogicalPlan::Filter {
            input: Box::new(scan(&db)),
            predicate: LogicalExpr::Column {
                table: Some("unbound_outer".into()),
                name: "id".into(),
            },
        };
        let executor = Executor::with_storage(&db.storage);
        let scalar = LogicalExpr::ScalarSubquery {
            subquery: Box::new(unsupported.clone()),
        };
        assert!(matches!(
            executor.materialize_subqueries(&scalar).unwrap(),
            LogicalExpr::Literal(Value::Null)
        ));
        for negated in [false, true] {
            let expression = LogicalExpr::Exists {
                subquery: Box::new(unsupported.clone()),
                negated,
            };
            assert!(matches!(
                executor.materialize_subqueries(&expression).unwrap(),
                LogicalExpr::Literal(Value::Boolean(value)) if value == negated
            ));
        }
        let error = executor.materialize_join_subqueries(&scalar).unwrap_err();
        assert!(error.to_string().contains("correlated subquery"), "{error}");
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod union_stack_and_equivalence_tests {
    use super::Executor;
    use crate::sql::logical_plan::AggregateFunction;
    use crate::sql::{LogicalExpr, LogicalPlan};
    use crate::{EmbeddedDatabase, Value};

    fn project_int_leaf(val: i32) -> LogicalPlan {
        LogicalPlan::Project {
            input: Box::new(LogicalPlan::DualScan),
            exprs: vec![LogicalExpr::Literal(Value::Int4(val))],
            aliases: vec!["v".to_string()],
            distinct: false,
            distinct_on: None,
            source_alias: None,
        }
    }

    fn balanced_union(mut plans: Vec<LogicalPlan>, all: bool) -> LogicalPlan {
        if plans.len() <= 1 {
            return plans.pop().unwrap_or(LogicalPlan::DualScan);
        }
        let right = plans.split_off(plans.len() / 2);
        LogicalPlan::Union {
            left: Box::new(balanced_union(plans, all)),
            right: Box::new(balanced_union(right, all)),
            all,
        }
    }

    #[test]
    fn union_4096_leaves_and_2000_left_deep_run_on_2mib_stack() {
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let db = EmbeddedDatabase::new_in_memory().unwrap();
                let leaves: Vec<LogicalPlan> = (0..4096_i32).map(project_int_leaf).collect();
                let tree = balanced_union(leaves, true);

                // 1. SELECT count(*) over 4096-leaf Union
                let count_plan = LogicalPlan::Aggregate {
                    input: Box::new(tree.clone()),
                    group_by: vec![],
                    aggr_exprs: vec![LogicalExpr::AggregateFunction {
                        fun: AggregateFunction::Count,
                        args: vec![LogicalExpr::Wildcard],
                        distinct: false,
                    }],
                    having: None,
                };
                let mut exec = Executor::with_storage(&db.storage);
                let count_rows = exec.execute(&count_plan).unwrap();
                assert_eq!(count_rows.len(), 1);
                assert_eq!(count_rows.first().map(|t| t.values.as_slice()), Some([Value::Int8(4096)].as_slice()));

                // 2. SELECT * over 4096-leaf Union
                let mut exec = Executor::with_storage(&db.storage);
                let all_rows = exec.execute(&tree).unwrap();
                assert_eq!(all_rows.len(), 4096);
                assert_eq!(all_rows.first().map(|t| t.values.as_slice()), Some([Value::Int4(0)].as_slice()));
                assert_eq!(all_rows.last().map(|t| t.values.as_slice()), Some([Value::Int4(4095)].as_slice()));

                // 3. SELECT * LIMIT 5 over 4096-leaf Union (lazy streaming)
                let limit_plan = LogicalPlan::Limit {
                    input: Box::new(tree),
                    limit: 5,
                    offset: 0,
                    limit_param: None,
                    offset_param: None,
                };
                let mut exec = Executor::with_storage(&db.storage);
                let limit_rows = exec.execute(&limit_plan).unwrap();
                let got_limit: Vec<Value> =
                    limit_rows.into_iter().map(|t| t.values.first().cloned().unwrap_or(Value::Null)).collect();
                assert_eq!(
                    got_limit,
                    (0..5_i32).map(Value::Int4).collect::<Vec<_>>()
                );

                // 4. Left-deep 2000-branch UNION ALL via plan_to_operator
                let mut deep = project_int_leaf(0);
                for i in 1..2000_i32 {
                    deep = LogicalPlan::Union {
                        left: Box::new(deep),
                        right: Box::new(project_int_leaf(i)),
                        all: true,
                    };
                }
                let mut exec = Executor::with_storage(&db.storage);
                let mut op = exec.plan_to_operator(&deep).unwrap();
                let mut n = 0_i32;
                while let Some(tuple) = op.next().unwrap() {
                    assert_eq!(tuple.values, vec![Value::Int4(n)]);
                    n += 1;
                }
                assert_eq!(n, 2000);
            })
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn union_distinct_and_mixed_nesting_equivalence() {
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let db = EmbeddedDatabase::new_in_memory().unwrap();
                // (1 UNION ALL 2 UNION ALL 1) UNION (2 UNION 3) -> {1, 2, 3}
                let left_all = LogicalPlan::Union {
                    left: Box::new(LogicalPlan::Union {
                        left: Box::new(project_int_leaf(1)),
                        right: Box::new(project_int_leaf(2)),
                        all: true,
                    }),
                    right: Box::new(project_int_leaf(1)),
                    all: true,
                };
                let right_distinct = LogicalPlan::Union {
                    left: Box::new(project_int_leaf(2)),
                    right: Box::new(project_int_leaf(3)),
                    all: false,
                };
                let outer_distinct = LogicalPlan::Union {
                    left: Box::new(left_all.clone()),
                    right: Box::new(right_distinct.clone()),
                    all: false,
                };
                let mut exec = Executor::with_storage(&db.storage);
                let rows = exec.execute(&outer_distinct).unwrap();
                let vals: Vec<Value> =
                    rows.into_iter().map(|t| t.values.first().cloned().unwrap_or(Value::Null)).collect();
                assert_eq!(vals, vec![Value::Int4(1), Value::Int4(2), Value::Int4(3)]);

                // (1 UNION 2 UNION 1) UNION ALL (2 UNION ALL 2) -> [1, 2, 2, 2]
                let left_distinct = LogicalPlan::Union {
                    left: Box::new(LogicalPlan::Union {
                        left: Box::new(project_int_leaf(1)),
                        right: Box::new(project_int_leaf(2)),
                        all: false,
                    }),
                    right: Box::new(project_int_leaf(1)),
                    all: false,
                };
                let right_all = LogicalPlan::Union {
                    left: Box::new(project_int_leaf(2)),
                    right: Box::new(project_int_leaf(2)),
                    all: true,
                };
                let outer_all = LogicalPlan::Union {
                    left: Box::new(left_distinct),
                    right: Box::new(right_all),
                    all: true,
                };
                let mut exec = Executor::with_storage(&db.storage);
                let rows = exec.execute(&outer_all).unwrap();
                let vals: Vec<Value> =
                    rows.into_iter().map(|t| t.values.first().cloned().unwrap_or(Value::Null)).collect();
                assert_eq!(
                    vals,
                    vec![Value::Int4(1), Value::Int4(2), Value::Int4(2), Value::Int4(2)]
                );
            })
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn deep_left_deep_execute_and_optimizer_on_2mib_stack() {
        use crate::optimizer::cost::StatsCatalog;
        use crate::optimizer::Optimizer;

        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                for with_partitioned in [false, true] {
                    let db = EmbeddedDatabase::new_in_memory().unwrap();
                    if with_partitioned {
                        db.execute(
                            "CREATE TABLE pt_stack (a INT NOT NULL, b INT NOT NULL) PARTITION BY HILBERT (a, b)",
                        )
                        .unwrap();
                        db.execute("INSERT INTO pt_stack VALUES (1, 2)").unwrap();
                    }
                    let optimizer = Optimizer::new(StatsCatalog::new());

                    // 2000-deep left-deep UNION ALL
                    let mut deep_all = project_int_leaf(0);
                    for i in 1..2000_i32 {
                        deep_all = LogicalPlan::Union {
                            left: Box::new(deep_all),
                            right: Box::new(project_int_leaf(i)),
                            all: true,
                        };
                    }
                    let opt_all = optimizer.optimize_recursive(deep_all).unwrap();
                    let mut exec = Executor::with_storage(&db.storage);
                    let rows = exec.execute(&opt_all).unwrap();
                    assert_eq!(rows.len(), 2000);
                    assert_eq!(
                        rows.first().map(|t| t.values.as_slice()),
                        Some([Value::Int4(0)].as_slice())
                    );
                    assert_eq!(
                        rows.last().map(|t| t.values.as_slice()),
                        Some([Value::Int4(1999)].as_slice())
                    );

                    // 2000-deep alternating UNION / UNION ALL
                    let mut deep_alt = project_int_leaf(1);
                    for i in 1..2000_i32 {
                        deep_alt = LogicalPlan::Union {
                            left: Box::new(deep_alt),
                            right: Box::new(project_int_leaf(i % 2)),
                            all: i % 2 == 1,
                        };
                    }
                    let opt_alt = optimizer.optimize_recursive(deep_alt).unwrap();
                    let mut exec = Executor::with_storage(&db.storage);
                    let alt_rows = exec.execute(&opt_alt).unwrap();
                    assert_eq!(alt_rows.len(), 3);

                    // 2000-deep left-deep EXCEPT
                    let mut deep_exc = project_int_leaf(9999);
                    for i in 1..2000_i32 {
                        deep_exc = LogicalPlan::Except {
                            left: Box::new(deep_exc),
                            right: Box::new(project_int_leaf(i)),
                            all: false,
                        };
                    }
                    let opt_exc = optimizer.optimize_recursive(deep_exc).unwrap();
                    let mut exec = Executor::with_storage(&db.storage);
                    let exc_rows = exec.execute(&opt_exc).unwrap();
                    assert_eq!(exc_rows.len(), 1);
                    assert_eq!(
                        exc_rows.first().map(|t| t.values.as_slice()),
                        Some([Value::Int4(9999)].as_slice())
                    );

                    // 2000-deep left-deep INTERSECT
                    let mut deep_int = project_int_leaf(5);
                    for _ in 1..2000_i32 {
                        deep_int = LogicalPlan::Intersect {
                            left: Box::new(deep_int),
                            right: Box::new(project_int_leaf(5)),
                            all: false,
                        };
                    }
                    let opt_int = optimizer.optimize_recursive(deep_int).unwrap();
                    let mut exec = Executor::with_storage(&db.storage);
                    let int_rows = exec.execute(&opt_int).unwrap();
                    assert_eq!(int_rows.len(), 1);
                    assert_eq!(
                        int_rows.first().map(|t| t.values.as_slice()),
                        Some([Value::Int4(5)].as_slice())
                    );
                }
            })
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn sql_2000_way_union_all_union_intersect_except_on_2mib_stack() {
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let db = EmbeddedDatabase::new_in_memory().unwrap();
                db.execute("CREATE TABLE h_u (a INT NOT NULL, b INT NOT NULL) PARTITION BY HILBERT (a, b)")
                    .unwrap();
                db.execute("INSERT INTO h_u VALUES (10, 20), (30, 40)").unwrap();

                // 1. 64-way UNION ALL (at MAX_LEXICAL_SET_OPS)
                let sql_all = (0..64_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL ");
                let (rows_all, _) = db.query_with_columns(&sql_all).unwrap();
                assert_eq!(rows_all.len(), 64);
                assert_eq!(
                    rows_all.first().map(|t| t.values.as_slice()),
                    Some([Value::Int4(0)].as_slice())
                );
                assert_eq!(
                    rows_all.last().map(|t| t.values.as_slice()),
                    Some([Value::Int4(63)].as_slice())
                );

                // 2. 64-way UNION (deduplicated)
                let sql_dist = (0..64_i32)
                    .map(|i| format!("SELECT {} AS v", i % 7))
                    .collect::<Vec<_>>()
                    .join(" UNION ");
                let (rows_dist, _) = db.query_with_columns(&sql_dist).unwrap();
                assert_eq!(rows_dist.len(), 7);

                // 3. Mixed (UNION) UNION ALL + ORDER BY / LIMIT precedence
                let (rows_mixed, _) = db
                    .query_with_columns("(SELECT 1 AS v UNION SELECT 1 AS v) UNION ALL SELECT 1 AS v")
                    .unwrap();
                assert_eq!(
                    rows_mixed
                        .iter()
                        .map(|r| r.values.first().cloned().unwrap_or(Value::Null))
                        .collect::<Vec<_>>(),
                    vec![Value::Int4(1), Value::Int4(1)]
                );
                let (rows_ord, _) = db
                    .query_with_columns(
                        "(SELECT 2 AS v UNION ALL SELECT 1 AS v ORDER BY v LIMIT 1) UNION ALL SELECT 3 AS v",
                    )
                    .unwrap();
                assert_eq!(
                    rows_ord
                        .iter()
                        .map(|r| r.values.first().cloned().unwrap_or(Value::Null))
                        .collect::<Vec<_>>(),
                    vec![Value::Int4(1), Value::Int4(3)]
                );

                // 4. 64-way EXCEPT (left-associative: 9999 EXCEPT 1 EXCEPT ... -> [9999]; 1 EXCEPT 1 EXCEPT 2 -> [])
                let sql_exc = std::iter::once("SELECT 9999 AS v".to_string())
                    .chain((1..64_i32).map(|i| format!("SELECT {i} AS v")))
                    .collect::<Vec<_>>()
                    .join(" EXCEPT ");
                let (rows_exc, _) = db.query_with_columns(&sql_exc).unwrap();
                assert_eq!(rows_exc.len(), 1);
                assert_eq!(
                    rows_exc.first().map(|t| t.values.as_slice()),
                    Some([Value::Int4(9999)].as_slice())
                );

                let (rows_exc_assoc, _) = db
                    .query_with_columns("SELECT 1 AS v EXCEPT SELECT 1 AS v EXCEPT SELECT 2 AS v")
                    .unwrap();
                assert_eq!(rows_exc_assoc.first().map(|t| t.values.as_slice()), None);

                // 5. 64-way UNION ALL (at MAX_LEXICAL_SET_OPS) with PARTITION BY HILBERT branch 0
                let sql_part = std::iter::once("SELECT a AS v FROM h_u".to_string())
                    .chain((1..64_i32).map(|i| format!("SELECT {i} AS v")))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL ");
                let (rows_part, _) = db.query_with_columns(&sql_part).unwrap();
                assert_eq!(rows_part.len(), 65);

                // 6. 66-way, 2000-way UNION ALL, and extreme 4098-way EXCEPT return clean 54001 without stack overflow
                let sql_66 = (0..66_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" EXCEPT ");
                let err_66 = db.query_with_columns(&sql_66).unwrap_err();
                assert_eq!(err_66.raised_sqlstate(), Some("54001"), "got {err_66}");

                let sql_2000_union_all = (0..2000_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL ");
                let err_2000 = db.query_with_columns(&sql_2000_union_all).unwrap_err();
                assert_eq!(err_2000.raised_sqlstate(), Some("54001"), "got {err_2000}");

                let sql_too_deep = (0..4098_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" EXCEPT ");
                let err = db.query_with_columns(&sql_too_deep).unwrap_err();
                assert_eq!(err.raised_sqlstate(), Some("54001"), "got {err}");
            })
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn logical_plan_and_safe_statement_iterative_drop_clone_2mib() {
        use crate::sql::ast_safety::{
            MAX_UNBALANCED_SET_OP_DEPTH, SafeStatement, validate_set_op_depth,
        };
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                // 1. 4096-deep left-skewed LogicalPlan::Except drop
                let mut except_plan = project_int_leaf(0);
                for i in 1..4096_i32 {
                    except_plan = LogicalPlan::Except {
                        left: Box::new(except_plan),
                        right: Box::new(project_int_leaf(i)),
                        all: false,
                    };
                }
                drop(except_plan);

                // 2. 4096-deep left-skewed LogicalPlan::Union drop
                let mut union_plan = project_int_leaf(0);
                for i in 1..4096_i32 {
                    union_plan = LogicalPlan::Union {
                        left: Box::new(union_plan),
                        right: Box::new(project_int_leaf(i)),
                        all: true,
                    };
                }
                drop(union_plan);

                // 3. Nested LogicalExpr::Exists wrapping deep EXCEPT drop
                let mut sub = project_int_leaf(0);
                for i in 1..2500_i32 {
                    sub = LogicalPlan::Except {
                        left: Box::new(sub),
                        right: Box::new(project_int_leaf(i)),
                        all: false,
                    };
                }
                let exists_plan = LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::DualScan),
                    predicate: LogicalExpr::Exists {
                        subquery: Box::new(sub),
                        negated: false,
                    },
                };
                drop(exists_plan);

                // 4. 4098-deep SafeStatement validate (54001) + drop (bypass SQL MAX_LEXICAL_SET_OPS cap)
                let pg_dialect = crate::sql::pg_dialect::PgDialect;
                let parse_raw = |s: &str| {
                    crate::sql::stmt_depth::parse_sql(&pg_dialect, s)
                        .unwrap()
                        .into_iter()
                        .next()
                        .unwrap()
                };
                let sql_4098_except = (0..4098_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" EXCEPT ");
                let stmt_4098 = parse_raw(&sql_4098_except);
                let safe_4098 = SafeStatement::new(stmt_4098);
                let err = validate_set_op_depth(&safe_4098, MAX_UNBALANCED_SET_OP_DEPTH)
                    .unwrap_err();
                assert_eq!(err.raised_sqlstate(), Some("54001"), "got {err}");
                drop(safe_4098);

                // 5. 4098-way UNION ALL passes validate_set_op_depth + SafeStatement::drop
                let sql_4098_union = (0..4098_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL ");
                let stmt_union = parse_raw(&sql_4098_union);
                let safe_union = SafeStatement::new(stmt_union);
                validate_set_op_depth(&safe_union, MAX_UNBALANCED_SET_OP_DEPTH).unwrap();
                drop(safe_union);

                // 6. 3000-way EXCEPT SafeStatement::clone + drop
                let sql_3000_except = (0..3000_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" EXCEPT ");
                let stmt_3000 = parse_raw(&sql_3000_except);
                let safe_3000 = SafeStatement::new(stmt_3000);
                validate_set_op_depth(&safe_3000, MAX_UNBALANCED_SET_OP_DEPTH).unwrap();
                let cloned = safe_3000.clone();
                drop(safe_3000);
                drop(cloned);

                // 7. Deep subquery inside Expr::Function (COALESCE) in FROM subquery
                let coalesce_sql = format!(
                    "SELECT * FROM (SELECT COALESCE(({sql_3000_except}), 0) AS v) AS sub"
                );
                let stmt_coalesce = parse_raw(&coalesce_sql);
                let safe_coalesce = SafeStatement::new(stmt_coalesce);
                validate_set_op_depth(&safe_coalesce, MAX_UNBALANCED_SET_OP_DEPTH).unwrap();
                let cloned_coalesce = safe_coalesce.clone();
                drop(safe_coalesce);
                drop(cloned_coalesce);

                // 8. Window OVER (PARTITION BY (4098-way EXCEPT)) -> 54001 + iterative drop
                let win_sql = format!(
                    "SELECT count(*) OVER (PARTITION BY ({sql_4098_except}))"
                );
                let stmt_win = parse_raw(&win_sql);
                let safe_win = SafeStatement::new(stmt_win);
                let err_win = validate_set_op_depth(&safe_win, MAX_UNBALANCED_SET_OP_DEPTH)
                    .unwrap_err();
                assert_eq!(err_win.raised_sqlstate(), Some("54001"), "got {err_win}");
                drop(safe_win);

                // 9. INSERT ... ON CONFLICT DO UPDATE SET ... = (4098-way EXCEPT) -> 54001
                let upsert_sql = format!(
                    "INSERT INTO t VALUES (1, 2) ON CONFLICT (id) \
                     DO UPDATE SET v = ({sql_4098_except})"
                );
                let stmt_upsert = parse_raw(&upsert_sql);
                let safe_upsert = SafeStatement::new(stmt_upsert);
                let err_upsert =
                    validate_set_op_depth(&safe_upsert, MAX_UNBALANCED_SET_OP_DEPTH)
                        .unwrap_err();
                assert_eq!(
                    err_upsert.raised_sqlstate(),
                    Some("54001"),
                    "got {err_upsert}"
                );
                drop(safe_upsert);

                // 10. PREPARE ... AS CREATE VIEW ... AS <3000-way EXCEPT> format & clone
                let prep_view_sql = format!("PREPARE p AS CREATE VIEW v AS {sql_3000_except}");
                let stmt_pv = parse_raw(&prep_view_sql);
                let safe_pv = SafeStatement::new(stmt_pv);
                validate_set_op_depth(&safe_pv, MAX_UNBALANCED_SET_OP_DEPTH).unwrap();
                let cloned_pv = safe_pv.clone();
                let rendered = crate::sql::ast_safety::format_statement_iterative(&cloned_pv);
                assert!(rendered.starts_with("PREPARE p AS CREATE VIEW v AS "));
                drop(safe_pv);
                drop(cloned_pv);
            })
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn sql_64_except_and_union_all_pass_and_65_plus_reject_54001_on_2mib_stack() {
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let db = EmbeddedDatabase::new_in_memory().unwrap();

                // 1. 64-way EXCEPT (63 set ops, <= MAX_LEXICAL_SET_OPS) succeeds
                let sql_64 = (0..64_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" EXCEPT ");
                let (rows, _) = db.query_with_columns(&sql_64).unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(
                    rows.first().map(|t| t.values.as_slice()),
                    Some([Value::Int4(0)].as_slice())
                );

                // 2. 64-way UNION ALL (63 set ops) succeeds
                let sql_64_union = (0..64_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL ");
                let (rows, _) = db.query_with_columns(&sql_64_union).unwrap();
                assert_eq!(rows.len(), 64);
                assert_eq!(
                    rows.first().map(|t| t.values.as_slice()),
                    Some([Value::Int4(0)].as_slice())
                );
                assert_eq!(
                    rows.get(63).map(|t| t.values.as_slice()),
                    Some([Value::Int4(63)].as_slice())
                );

                // 3. 64-way EXCEPT in FROM subquery and EXPLAIN
                let sub_sql = format!("SELECT * FROM ({sql_64}) AS sub");
                let (sub_rows, _) = db.query_with_columns(&sub_sql).unwrap();
                assert_eq!(sub_rows.len(), 1);
                assert_eq!(
                    sub_rows.first().map(|t| t.values.as_slice()),
                    Some([Value::Int4(0)].as_slice())
                );

                let explain_sql = format!("EXPLAIN {sql_64}");
                let (explain_rows, _) = db.query_with_columns(&explain_sql).unwrap();
                assert_ne!(explain_rows, [] as [crate::Tuple; 0]);

                // 4. 66-way (65 set ops) and 4098-way EXCEPT return clean 54001
                for n in [66_i32, 4098_i32] {
                    let sql_over = (0..n)
                        .map(|i| format!("SELECT {i} AS v"))
                        .collect::<Vec<_>>()
                        .join(" EXCEPT ");
                    let err = db.query_with_columns(&sql_over).unwrap_err();
                    assert_eq!(err.raised_sqlstate(), Some("54001"), "n={n} got {err}");
                }
                let sql_4098_except = (0..4098_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" EXCEPT ");

                // 5. Subquery inside COALESCE / IS NULL in FROM subquery
                let coalesce_sub_sql = format!(
                    "SELECT * FROM (SELECT COALESCE(({sql_64}), 0) AS v) AS sub"
                );
                let (c_rows, _) = db.query_with_columns(&coalesce_sub_sql).unwrap();
                assert_eq!(c_rows.len(), 1);
                assert_eq!(
                    c_rows.first().map(|t| t.values.as_slice()),
                    Some([Value::Int4(0)].as_slice())
                );

                let is_null_sub_sql = format!(
                    "SELECT * FROM (SELECT ({sql_64}) IS NULL AS is_null) AS sub"
                );
                let (n_rows, _) = db.query_with_columns(&is_null_sub_sql).unwrap();
                assert_eq!(n_rows.len(), 1);
                assert_eq!(
                    n_rows.first().map(|t| t.values.as_slice()),
                    Some([Value::Boolean(false)].as_slice())
                );

                // 6. Window OVER (PARTITION BY (4098-way EXCEPT)) -> 54001
                let win_sql = format!(
                    "SELECT count(*) OVER (PARTITION BY ({sql_4098_except}))"
                );
                let win_err = db.query_with_columns(&win_sql).unwrap_err();
                assert_eq!(win_err.raised_sqlstate(), Some("54001"), "got {win_err}");

                // 7. INSERT ... ON CONFLICT DO UPDATE SET ... = (4098-way EXCEPT) -> 54001
                db.execute("CREATE TABLE ins_conf_t (id INT PRIMARY KEY, v INT)")
                    .unwrap();
                let upsert_sql = format!(
                    "INSERT INTO ins_conf_t VALUES (1, 10) ON CONFLICT (id) \
                     DO UPDATE SET v = ({sql_4098_except})"
                );
                let upsert_err = db.execute(&upsert_sql).unwrap_err();
                assert_eq!(
                    upsert_err.raised_sqlstate(),
                    Some("54001"),
                    "got {upsert_err}"
                );
            })
            .unwrap();
        handle.join().unwrap();
    }
}
