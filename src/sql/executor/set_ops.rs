//! Set operations: UNION, INTERSECT, EXCEPT
//!
//! This module implements SQL set operations that combine results from two queries.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use super::PhysicalOperator;
use crate::pg_scalar::PgScalar;
use crate::sql::numeric_special::{special_of, Special};
use crate::{Result, Schema, Tuple, Value};

#[derive(Debug, Clone, PartialEq, Eq)]
enum CanonicalNumber {
    Decimal(Decimal),
    NaN,
    PosInf,
    NegInf,
    FloatBits(u64),
    LargeNumeric(String),
}

impl Hash for CanonicalNumber {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Decimal(d) => {
                0u8.hash(state);
                d.is_sign_negative().hash(state);
                d.scale().hash(state);
                d.mantissa().hash(state);
            }
            Self::NaN => 1u8.hash(state),
            Self::PosInf => 2u8.hash(state),
            Self::NegInf => 3u8.hash(state),
            Self::FloatBits(bits) => {
                4u8.hash(state);
                bits.hash(state);
            }
            Self::LargeNumeric(text) => {
                5u8.hash(state);
                text.hash(state);
            }
        }
    }
}

fn canonical_float(f: f64) -> CanonicalNumber {
    if f.is_nan() {
        return CanonicalNumber::NaN;
    }
    if f.is_infinite() {
        return if f.is_sign_positive() {
            CanonicalNumber::PosInf
        } else {
            CanonicalNumber::NegInf
        };
    }
    if f == 0.0 {
        return CanonicalNumber::Decimal(Decimal::ZERO);
    }
    if let Ok(d) = Decimal::try_from(f) {
        let norm = if d.is_zero() { Decimal::ZERO } else { d.normalize() };
        if norm.to_f64() == Some(f) {
            return CanonicalNumber::Decimal(norm);
        }
    }
    CanonicalNumber::FloatBits(f.to_bits())
}

fn canonical_large_decimal_text(s: &str) -> CanonicalNumber {
    let (neg, body) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = s.strip_prefix('+') {
        (false, rest)
    } else {
        (false, s)
    };
    let (int_part, frac_part) = match body.split_once('.') {
        Some((i, f)) => (i, f),
        None => (body, ""),
    };
    let valid_digits = !int_part.is_empty() || !frac_part.is_empty();
    if valid_digits
        && int_part.bytes().all(|b| b.is_ascii_digit())
        && frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        let int_trimmed = int_part.trim_start_matches('0');
        let int_norm = if int_trimmed.is_empty() { "0" } else { int_trimmed };
        let frac_norm = frac_part.trim_end_matches('0');
        if int_norm == "0" && frac_norm.is_empty() {
            return CanonicalNumber::Decimal(Decimal::ZERO);
        }
        let mut out = String::with_capacity(
            usize::from(neg) + int_norm.len() + if frac_norm.is_empty() { 0 } else { 1 + frac_norm.len() },
        );
        if neg {
            out.push('-');
        }
        out.push_str(int_norm);
        if !frac_norm.is_empty() {
            out.push('.');
            out.push_str(frac_norm);
        }
        return CanonicalNumber::LargeNumeric(out);
    }
    CanonicalNumber::LargeNumeric(s.to_string())
}

fn canonical_numeric(s: &str) -> CanonicalNumber {
    let trimmed = s.trim();
    if let Some(sp) = special_of(trimmed) {
        return match sp {
            Special::NaN => CanonicalNumber::NaN,
            Special::PosInf => CanonicalNumber::PosInf,
            Special::NegInf => CanonicalNumber::NegInf,
        };
    }
    if let Ok(d) = trimmed
        .parse::<Decimal>()
        .or_else(|_| Decimal::from_scientific(trimmed))
    {
        let norm = if d.is_zero() { Decimal::ZERO } else { d.normalize() };
        return CanonicalNumber::Decimal(norm);
    }
    canonical_large_decimal_text(trimmed)
}

fn canonical_number_of(val: &Value) -> Option<CanonicalNumber> {
    match val {
        Value::Int2(i) => Some(CanonicalNumber::Decimal(Decimal::from(i64::from(*i)))),
        Value::Int4(i) => Some(CanonicalNumber::Decimal(Decimal::from(i64::from(*i)))),
        Value::Int8(i) => Some(CanonicalNumber::Decimal(Decimal::from(*i))),
        Value::Float4(f) => Some(canonical_float(f64::from(*f))),
        Value::Float8(f) => Some(canonical_float(*f)),
        Value::Numeric(s) => Some(canonical_numeric(s)),
        Value::PgScalar(sc) => match sc.0.as_ref() {
            PgScalar::Oid(oid) => Some(CanonicalNumber::Decimal(Decimal::from(u64::from(*oid)))),
            _ => None,
        },
        _ => None,
    }
}

#[inline]
fn canonical_f32_bits(f: f32) -> u32 {
    if f == 0.0 {
        0.0f32.to_bits()
    } else if f.is_nan() {
        0x7fc0_0000
    } else {
        f.to_bits()
    }
}

pub(crate) fn hash_value_canonical<H: Hasher>(value: &Value, state: &mut H) {
    if let Some(num) = canonical_number_of(value) {
        2u8.hash(state);
        num.hash(state);
        return;
    }
    match value {
        Value::Null => 0u8.hash(state),
        Value::Boolean(b) => {
            1u8.hash(state);
            b.hash(state);
        }
        Value::String(s) => {
            3u8.hash(state);
            s.hash(state);
        }
        Value::Bytes(b) => {
            4u8.hash(state);
            b.hash(state);
        }
        Value::Uuid(u) => {
            5u8.hash(state);
            u.hash(state);
        }
        Value::Timestamp(ts) => {
            6u8.hash(state);
            ts.hash(state);
        }
        Value::Date(d) => {
            7u8.hash(state);
            d.hash(state);
        }
        Value::Time(t) => {
            8u8.hash(state);
            t.hash(state);
        }
        Value::Interval(us) => {
            9u8.hash(state);
            us.hash(state);
        }
        Value::Json(j) => {
            10u8.hash(state);
            j.hash(state);
        }
        Value::Array(arr) => {
            11u8.hash(state);
            arr.len().hash(state);
            for item in arr {
                hash_value_canonical(item, state);
            }
        }
        Value::Vector(vec) => {
            12u8.hash(state);
            vec.len().hash(state);
            for &f in vec {
                canonical_f32_bits(f).hash(state);
            }
        }
        Value::DictRef { dict_id } => {
            13u8.hash(state);
            dict_id.hash(state);
        }
        Value::CasRef { hash } => {
            14u8.hash(state);
            hash.hash(state);
        }
        Value::ColumnarRef => 15u8.hash(state),
        Value::PgScalar(sc) => {
            16u8.hash(state);
            sc.hash(state);
        }
        Value::Int2(_)
        | Value::Int4(_)
        | Value::Int8(_)
        | Value::Float4(_)
        | Value::Float8(_)
        | Value::Numeric(_) => unreachable!("numeric values handled above"),
    }
}

pub(crate) fn values_equal_canonical(a: &Value, b: &Value) -> bool {
    if let (Some(na), Some(nb)) = (canonical_number_of(a), canonical_number_of(b)) {
        return na == nb;
    }
    match (a, b) {
        (Value::Null, Value::Null) | (Value::ColumnarRef, Value::ColumnarRef) => true,
        (Value::Boolean(x), Value::Boolean(y)) => x == y,
        (Value::String(x), Value::String(y)) => x == y,
        (Value::Bytes(x), Value::Bytes(y)) => x == y,
        (Value::Uuid(x), Value::Uuid(y)) => x == y,
        (Value::Timestamp(x), Value::Timestamp(y)) => x == y,
        (Value::Date(x), Value::Date(y)) => x == y,
        (Value::Time(x), Value::Time(y)) => x == y,
        (Value::Interval(x), Value::Interval(y)) => x == y,
        (Value::Json(x), Value::Json(y)) => x == y,
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y.iter())
                    .all(|(vx, vy)| values_equal_canonical(vx, vy))
        }
        (Value::Vector(x), Value::Vector(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y.iter())
                    .all(|(&fx, &fy)| canonical_f32_bits(fx) == canonical_f32_bits(fy))
        }
        (Value::DictRef { dict_id: x }, Value::DictRef { dict_id: y }) => x == y,
        (Value::CasRef { hash: x }, Value::CasRef { hash: y }) => x == y,
        (Value::PgScalar(x), Value::PgScalar(y)) => x == y,
        _ => false,
    }
}

/// Hash a tuple's values for set operations
fn hash_tuple(tuple: &Tuple) -> u64 {
    use std::collections::hash_map::DefaultHasher;

    let mut hasher = DefaultHasher::new();
    tuple.values.len().hash(&mut hasher);
    for value in &tuple.values {
        hash_value_canonical(value, &mut hasher);
    }
    hasher.finish()
}

/// Check if two tuples are equal (for set operations)
fn tuples_equal(a: &Tuple, b: &Tuple) -> bool {
    a.values.len() == b.values.len()
        && a.values
            .iter()
            .zip(b.values.iter())
            .all(|(va, vb)| values_equal_canonical(va, vb))
}

enum UnionMode {
    /// `remaining` holds unconsumed child operators in reverse order (pop yields next).
    All {
        active: Option<Box<dyn PhysicalOperator>>,
        remaining: Vec<Box<dyn PhysicalOperator>>,
    },
    /// Materialized deduplicated tuples for `UNION` (`all == false`).
    Distinct {
        results: Vec<Tuple>,
        position: usize,
    },
}

/// UNION operator
///
/// Combines results from multiple queries. If `all` is false (UNION),
/// removes duplicates. If `all` is true (UNION ALL), lazily streams all rows.
pub struct UnionOperator {
    mode: UnionMode,
    /// Output schema
    schema: Arc<Schema>,
}

impl UnionOperator {
    pub fn from_operators(mut inputs: Vec<Box<dyn PhysicalOperator>>, all: bool) -> Result<Self> {
        let schema = inputs
            .first()
            .map_or_else(|| Arc::new(Schema { columns: vec![] }), |op| op.schema());

        if all {
            inputs.reverse();
            let active = inputs.pop();
            return Ok(Self {
                mode: UnionMode::All {
                    active,
                    remaining: inputs,
                },
                schema,
            });
        }

        let mut seen: HashMap<u64, Vec<usize>> = HashMap::new();
        let mut unique_results = Vec::new();

        for mut input in inputs {
            while let Some(tuple) = input.next()? {
                let hash = hash_tuple(&tuple);
                let is_duplicate = seen.get(&hash).is_some_and(|indices| {
                    indices
                        .iter()
                        .any(|&idx| unique_results.get(idx).is_some_and(|t| tuples_equal(t, &tuple)))
                });
                if !is_duplicate {
                    let idx = unique_results.len();
                    unique_results.push(tuple);
                    seen.entry(hash).or_default().push(idx);
                }
            }
        }

        Ok(Self {
            mode: UnionMode::Distinct {
                results: unique_results,
                position: 0,
            },
            schema,
        })
    }

    pub fn new(left: Box<dyn PhysicalOperator>, right: Box<dyn PhysicalOperator>, all: bool) -> Result<Self> {
        Self::from_operators(vec![left, right], all)
    }
}

impl PhysicalOperator for UnionOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        match &mut self.mode {
            UnionMode::All { active, remaining } => loop {
                if let Some(op) = active.as_mut() {
                    if let Some(tuple) = op.next()? {
                        return Ok(Some(tuple));
                    }
                    *active = None;
                }
                match remaining.pop() {
                    Some(next_op) => *active = Some(next_op),
                    None => return Ok(None),
                }
            },
            UnionMode::Distinct { results, position } => {
                let tuple = results.get(*position).cloned();
                if tuple.is_some() {
                    *position += 1;
                }
                Ok(tuple)
            }
        }
    }

    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

/// INTERSECT operator
///
/// Returns rows that appear in both queries. If `all` is false (INTERSECT),
/// removes duplicates. If `all` is true (INTERSECT ALL), keeps duplicates
/// up to the minimum count in both sides.
pub struct IntersectOperator {
    /// All results materialized
    results: Vec<Tuple>,
    /// Current position in results
    position: usize,
    /// Output schema
    schema: Arc<Schema>,
}

impl IntersectOperator {
    pub fn new(mut left: Box<dyn PhysicalOperator>, mut right: Box<dyn PhysicalOperator>, all: bool) -> Result<Self> {
        let schema = left.schema();

        // Collect all tuples from both sides
        let mut left_tuples = Vec::new();
        while let Some(tuple) = left.next()? {
            left_tuples.push(tuple);
        }

        let mut right_tuples = Vec::new();
        while let Some(tuple) = right.next()? {
            right_tuples.push(tuple);
        }

        let mut results = Vec::new();

        if all {
            // INTERSECT ALL: for each tuple, include min(left_count, right_count) copies
            // Build a map of tuple -> count for right side
            let mut right_counts: std::collections::HashMap<u64, Vec<Tuple>> = std::collections::HashMap::new();
            for tuple in right_tuples {
                let hash = hash_tuple(&tuple);
                right_counts.entry(hash).or_default().push(tuple);
            }

            for left_tuple in left_tuples {
                let hash = hash_tuple(&left_tuple);
                if let Some(right_list) = right_counts.get_mut(&hash) {
                    // Find a matching tuple and remove it
                    if let Some(pos) = right_list.iter().position(|t| tuples_equal(t, &left_tuple)) {
                        right_list.remove(pos);
                        results.push(left_tuple);
                    }
                }
            }
        } else {
            // INTERSECT: find tuples that exist in both, no duplicates
            let results = intersect_distinct_with_hasher(&left_tuples, &right_tuples, hash_tuple);
            return Ok(Self {
                results,
                position: 0,
                schema,
            });
        }

        Ok(Self {
            results,
            position: 0,
            schema,
        })
    }
}

impl PhysicalOperator for IntersectOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        if self.position < self.results.len() {
            let tuple = self
                .results
                .get(self.position)
                .cloned()
                .ok_or_else(|| crate::Error::query_execution("Intersect index out of bounds"))?;
            self.position += 1;
            Ok(Some(tuple))
        } else {
            Ok(None)
        }
    }

    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

/// EXCEPT operator
///
/// Returns rows from left that don't appear in right. If `all` is false (EXCEPT),
/// removes duplicates. If `all` is true (EXCEPT ALL), for each row in left,
/// removes one matching row from right.
pub struct ExceptOperator {
    /// All results materialized
    results: Vec<Tuple>,
    /// Current position in results
    position: usize,
    /// Output schema
    schema: Arc<Schema>,
}

impl ExceptOperator {
    pub fn new(mut left: Box<dyn PhysicalOperator>, mut right: Box<dyn PhysicalOperator>, all: bool) -> Result<Self> {
        let schema = left.schema();

        // Collect all tuples from both sides
        let mut left_tuples = Vec::new();
        while let Some(tuple) = left.next()? {
            left_tuples.push(tuple);
        }

        let mut right_tuples = Vec::new();
        while let Some(tuple) = right.next()? {
            right_tuples.push(tuple);
        }

        let mut results = Vec::new();

        if all {
            // EXCEPT ALL: for each left tuple, subtract one matching right tuple
            let mut right_remaining: std::collections::HashMap<u64, Vec<Tuple>> = std::collections::HashMap::new();
            for tuple in right_tuples {
                let hash = hash_tuple(&tuple);
                right_remaining.entry(hash).or_default().push(tuple);
            }

            for left_tuple in left_tuples {
                let hash = hash_tuple(&left_tuple);
                let mut found = false;
                if let Some(right_list) = right_remaining.get_mut(&hash) {
                    if let Some(pos) = right_list.iter().position(|t| tuples_equal(t, &left_tuple)) {
                        right_list.remove(pos);
                        found = true;
                    }
                }
                if !found {
                    results.push(left_tuple);
                }
            }
        } else {
            // EXCEPT: find unique tuples in left that don't exist in right
            let results = except_distinct_with_hasher(&left_tuples, &right_tuples, hash_tuple);
            return Ok(Self {
                results,
                position: 0,
                schema,
            });
        }

        Ok(Self {
            results,
            position: 0,
            schema,
        })
    }
}

impl PhysicalOperator for ExceptOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        if self.position < self.results.len() {
            let tuple = self
                .results
                .get(self.position)
                .cloned()
                .ok_or_else(|| crate::Error::query_execution("Except index out of bounds"))?;
            self.position += 1;
            Ok(Some(tuple))
        } else {
            Ok(None)
        }
    }

    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

fn intersect_distinct_with_hasher(
    left_tuples: &[Tuple],
    right_tuples: &[Tuple],
    hasher: fn(&Tuple) -> u64,
) -> Vec<Tuple> {
    let mut right_index: HashMap<u64, Vec<usize>> = HashMap::new();
    for (idx, tuple) in right_tuples.iter().enumerate() {
        right_index.entry(hasher(tuple)).or_default().push(idx);
    }

    let mut seen: HashMap<u64, Vec<usize>> = HashMap::new();
    let mut results = Vec::new();
    for (left_idx, left_tuple) in left_tuples.iter().enumerate() {
        let hash = hasher(left_tuple);
        let already_seen = seen.get(&hash).is_some_and(|idxs| {
            idxs.iter()
                .any(|&idx| left_tuples.get(idx).is_some_and(|t| tuples_equal(t, left_tuple)))
        });
        if already_seen {
            continue;
        }
        let in_right = right_index.get(&hash).is_some_and(|idxs| {
            idxs.iter()
                .any(|&idx| right_tuples.get(idx).is_some_and(|t| tuples_equal(t, left_tuple)))
        });
        if in_right {
            seen.entry(hash).or_default().push(left_idx);
            results.push(left_tuple.clone());
        }
    }
    results
}

fn except_distinct_with_hasher(
    left_tuples: &[Tuple],
    right_tuples: &[Tuple],
    hasher: fn(&Tuple) -> u64,
) -> Vec<Tuple> {
    let mut right_index: HashMap<u64, Vec<usize>> = HashMap::new();
    for (idx, tuple) in right_tuples.iter().enumerate() {
        right_index.entry(hasher(tuple)).or_default().push(idx);
    }

    let mut seen: HashMap<u64, Vec<usize>> = HashMap::new();
    let mut results = Vec::new();
    for (left_idx, left_tuple) in left_tuples.iter().enumerate() {
        let hash = hasher(left_tuple);
        let already_seen = seen.get(&hash).is_some_and(|idxs| {
            idxs.iter()
                .any(|&idx| left_tuples.get(idx).is_some_and(|t| tuples_equal(t, left_tuple)))
        });
        if already_seen {
            continue;
        }
        seen.entry(hash).or_default().push(left_idx);
        let in_right = right_index.get(&hash).is_some_and(|idxs| {
            idxs.iter()
                .any(|&idx| right_tuples.get(idx).is_some_and(|t| tuples_equal(t, left_tuple)))
        });
        if !in_right {
            results.push(left_tuple.clone());
        }
    }
    results
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::pg_scalar::{PgScalar, SharedPgScalar};
    use crate::sql::executor::scan::MaterializedOperator;
    use crate::{Column, DataType};

    fn single_col_schema(dt: DataType) -> Arc<Schema> {
        Arc::new(Schema {
            columns: vec![Column {
                name: "v".to_string(),
                data_type: dt,
                nullable: true,
                primary_key: false,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            }],
        })
    }

    fn op_from_values(vals: Vec<Value>, dt: DataType) -> Box<dyn PhysicalOperator> {
        let tuples = vals.into_iter().map(|v| Tuple::new(vec![v])).collect();
        Box::new(MaterializedOperator::new(tuples, single_col_schema(dt)))
    }

    fn drain(mut op: Box<dyn PhysicalOperator>) -> Vec<Value> {
        let mut out = Vec::new();
        while let Some(t) = op.next().unwrap() {
            out.push(t.values[0].clone());
        }
        out
    }

    fn assert_equiv_and_hash(a: &Value, b: &Value) {
        let ta = Tuple::new(vec![a.clone()]);
        let tb = Tuple::new(vec![b.clone()]);
        assert!(tuples_equal(&ta, &tb), "expected {a:?} == {b:?}");
        assert!(tuples_equal(&tb, &ta), "expected symmetry {b:?} == {a:?}");
        assert_eq!(hash_tuple(&ta), hash_tuple(&tb), "hash mismatch for {a:?} vs {b:?}");
    }

    fn assert_not_equiv(a: &Value, b: &Value) {
        let ta = Tuple::new(vec![a.clone()]);
        let tb = Tuple::new(vec![b.clone()]);
        assert!(!tuples_equal(&ta, &tb), "expected {a:?} != {b:?}");
        assert!(!tuples_equal(&tb, &ta), "expected symmetry {b:?} != {a:?}");
    }

    #[test]
    fn canonical_numeric_and_value_equivalence_and_hashes() {
        let oid_one = Value::PgScalar(SharedPgScalar::new(PgScalar::Oid(1)));
        assert_equiv_and_hash(&Value::Int2(1), &Value::Int4(1));
        assert_equiv_and_hash(&Value::Int4(1), &Value::Int8(1));
        assert_equiv_and_hash(&Value::Int2(1), &Value::Int8(1));
        assert_equiv_and_hash(&oid_one, &Value::Int4(1));
        assert_equiv_and_hash(&oid_one, &Value::Int8(1));
        assert_not_equiv(&Value::Int4(1), &Value::Int8(2));

        // Boundary precision beyond f64 2^53 and i64::MAX
        assert_not_equiv(&Value::Int8(i64::MAX), &Value::Float8(9_223_372_036_854_775_808.0));
        assert_not_equiv(&Value::Int8(9_007_199_254_740_992), &Value::Int8(9_007_199_254_740_993));
        assert_equiv_and_hash(
            &Value::Int8(9_007_199_254_740_992),
            &Value::Float8(9_007_199_254_740_992.0),
        );
        assert_not_equiv(
            &Value::Int8(9_007_199_254_740_993),
            &Value::Float8(9_007_199_254_740_992.0),
        );

        // Floats & Numerics
        assert_equiv_and_hash(&Value::Float4(1.5), &Value::Float8(1.5));
        assert_equiv_and_hash(&Value::Float8(1.5), &Value::Numeric("1.5".to_string()));
        assert_equiv_and_hash(&Value::Numeric("1.5".to_string()), &Value::Numeric("1.50".to_string()));
        assert_equiv_and_hash(&Value::Float4(1.0), &Value::Float8(1.0));
        assert_equiv_and_hash(&Value::Float8(1.0), &Value::Int4(1));
        assert_equiv_and_hash(&Value::Int4(1), &Value::Numeric("1.00".to_string()));
        assert_equiv_and_hash(&Value::Int8(1), &Value::Numeric("1e0".to_string()));

        // Signed zeros & specials
        assert_equiv_and_hash(&Value::Float8(-0.0), &Value::Float8(0.0));
        assert_equiv_and_hash(&Value::Float4(-0.0), &Value::Int4(0));
        assert_equiv_and_hash(&Value::Int4(0), &Value::Numeric("-0.00".to_string()));
        assert_equiv_and_hash(&Value::Float4(f32::NAN), &Value::Float8(f64::NAN));
        assert_equiv_and_hash(&Value::Float8(f64::NAN), &Value::Numeric("NaN".to_string()));
        assert_equiv_and_hash(&Value::Float8(f64::INFINITY), &Value::Numeric("Infinity".to_string()));
        assert_not_equiv(&Value::Float8(f64::INFINITY), &Value::Numeric("-Infinity".to_string()));

        // Non-round-tripping floats & large numerics
        assert_not_equiv(&Value::Float8(1e-27_f64), &Value::Float8(1.000_000_000_000_000_2e-27_f64));
        assert_not_equiv(&Value::Float8(f64::from(0.1_f32)), &Value::Float8(0.1_f64));
        let large_a = Value::Numeric("00123456789012345678901234567890.5000".to_string());
        let large_b = Value::Numeric("+123456789012345678901234567890.5".to_string());
        assert_equiv_and_hash(&large_a, &large_b);

        // Non-numeric types, NULL, Array, Vector
        assert_equiv_and_hash(&Value::Null, &Value::Null);
        assert_not_equiv(&Value::Null, &Value::Int4(0));
        assert_not_equiv(&Value::String("1".to_string()), &Value::Int4(1));
        assert_not_equiv(&Value::Boolean(true), &Value::Int4(1));
        assert_equiv_and_hash(
            &Value::Array(vec![Value::Int4(1), Value::Null]),
            &Value::Array(vec![Value::Int8(1), Value::Null]),
        );
        assert_equiv_and_hash(
            &Value::Vector(vec![-0.0_f32, f32::NAN]),
            &Value::Vector(vec![0.0_f32, f32::NAN]),
        );
    }

    #[test]
    fn set_op_operators_match_across_numeric_widths() {
        let u = UnionOperator::new(
            op_from_values(vec![Value::Int8(1), Value::Float8(-0.0), Value::Null], DataType::Int8),
            op_from_values(vec![Value::Int4(1), Value::Int2(0), Value::Null], DataType::Int4),
            false,
        )
        .unwrap();
        assert_eq!(drain(Box::new(u)).len(), 3);

        let inter_distinct = IntersectOperator::new(
            op_from_values(vec![Value::Int8(1), Value::Int8(1), Value::Int8(2)], DataType::Int8),
            op_from_values(vec![Value::Int4(1), Value::Numeric("2.0".to_string())], DataType::Int4),
            false,
        )
        .unwrap();
        assert_eq!(drain(Box::new(inter_distinct)), vec![Value::Int8(1), Value::Int8(2)]);

        let inter_all = IntersectOperator::new(
            op_from_values(vec![Value::Int8(1), Value::Int8(1), Value::Int8(1)], DataType::Int8),
            op_from_values(vec![Value::Int4(1), Value::Int2(1)], DataType::Int4),
            true,
        )
        .unwrap();
        assert_eq!(drain(Box::new(inter_all)), vec![Value::Int8(1), Value::Int8(1)]);

        let exc_distinct = ExceptOperator::new(
            op_from_values(vec![Value::Int8(1), Value::Int8(1), Value::Int8(0)], DataType::Int8),
            op_from_values(vec![Value::Int4(1)], DataType::Int4),
            false,
        )
        .unwrap();
        assert_eq!(drain(Box::new(exc_distinct)), vec![Value::Int8(0)]);

        let exc_all = ExceptOperator::new(
            op_from_values(vec![Value::Int8(1), Value::Int8(1), Value::Int8(2)], DataType::Int8),
            op_from_values(vec![Value::Int4(1)], DataType::Int4),
            true,
        )
        .unwrap();
        assert_eq!(drain(Box::new(exc_all)), vec![Value::Int8(1), Value::Int8(2)]);
    }

    #[test]
    fn intersect_and_except_distinct_survive_forced_hash_collisions() {
        fn constant_hash(_: &Tuple) -> u64 {
            0xdead_beef
        }

        let left = vec![
            Tuple::new(vec![Value::Int8(1)]),
            Tuple::new(vec![Value::Int4(1)]),
            Tuple::new(vec![Value::Int8(2)]),
            Tuple::new(vec![Value::Int8(3)]),
            Tuple::new(vec![Value::Int8(3)]),
        ];
        let right = vec![Tuple::new(vec![Value::Int4(2)]), Tuple::new(vec![Value::Int2(99)])];

        let inter = intersect_distinct_with_hasher(&left, &right, constant_hash);
        assert_eq!(inter, vec![Tuple::new(vec![Value::Int8(2)])]);

        let exc = except_distinct_with_hasher(&left, &right, constant_hash);
        assert_eq!(
            exc,
            vec![Tuple::new(vec![Value::Int8(1)]), Tuple::new(vec![Value::Int8(3)])]
        );
    }
}
