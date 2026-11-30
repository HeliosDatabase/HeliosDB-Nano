//! Sound predicate-box extraction for serializable read-set tracking.
//!
//! Any conjunct that cannot be conservatively represented as value intervals on
//! a single base-table column is dropped, widening the box. When no conjunct
//! survives, extraction returns `None`, meaning `TableReads::Whole`.

use std::cmp::Ordering;

use crate::sql::executor::{coerce_literal_to_column_type, compare_values};
use crate::sql::{BinaryOperator, LogicalExpr};
use crate::{DataType, Schema, Tuple, Value};

/// Endpoint of a single-column interval.
#[derive(Debug, Clone, PartialEq)]
pub enum BoundEndpoint {
    Unbounded,
    Included(Value),
    Excluded(Value),
}

/// Closed/open value interval on one column. `Value::Null` never matches.
#[derive(Debug, Clone, PartialEq)]
pub struct ValueInterval {
    pub lower: BoundEndpoint,
    pub upper: BoundEndpoint,
}

impl ValueInterval {
    pub fn point(v: Value) -> Self {
        Self {
            lower: BoundEndpoint::Included(v.clone()),
            upper: BoundEndpoint::Included(v),
        }
    }

    pub fn contains(&self, value: &Value) -> bool {
        if matches!(value, Value::Null) {
            return false;
        }
        let lower_ok = match &self.lower {
            BoundEndpoint::Unbounded => true,
            BoundEndpoint::Included(b) => {
                matches!(compare_values(value, b), Ordering::Greater | Ordering::Equal)
            }
            BoundEndpoint::Excluded(b) => matches!(compare_values(value, b), Ordering::Greater),
        };
        if !lower_ok {
            return false;
        }
        match &self.upper {
            BoundEndpoint::Unbounded => true,
            BoundEndpoint::Included(b) => {
                matches!(compare_values(value, b), Ordering::Less | Ordering::Equal)
            }
            BoundEndpoint::Excluded(b) => matches!(compare_values(value, b), Ordering::Less),
        }
    }

    pub fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + endpoint_extra_bytes(&self.lower) + endpoint_extra_bytes(&self.upper)
    }
}

fn endpoint_extra_bytes(ep: &BoundEndpoint) -> usize {
    match ep {
        BoundEndpoint::Unbounded => 0,
        BoundEndpoint::Included(Value::String(s)) | BoundEndpoint::Excluded(Value::String(s)) => s.len(),
        BoundEndpoint::Included(Value::Bytes(b)) | BoundEndpoint::Excluded(Value::Bytes(b)) => b.len(),
        BoundEndpoint::Included(_) | BoundEndpoint::Excluded(_) => 16,
    }
}

/// Disjunction (union) of intervals on a single column.
#[derive(Debug, Clone, PartialEq)]
pub struct ValueIntervals {
    pub intervals: Vec<ValueInterval>,
}

impl ValueIntervals {
    pub fn single(interval: ValueInterval) -> Self {
        Self {
            intervals: vec![interval],
        }
    }

    pub fn exact_point(value: Value) -> Self {
        Self::single(ValueInterval::point(value))
    }

    pub fn contains(&self, value: &Value) -> bool {
        if matches!(value, Value::Null) {
            return false;
        }
        self.intervals.iter().any(|iv| iv.contains(value))
    }

    /// Intersect two unions of intervals (`(A1 | A2) & (B1 | B2)`).
    pub fn intersect(&self, other: &Self) -> Self {
        let mut out: Vec<ValueInterval> = Vec::new();
        for a in &self.intervals {
            for b in &other.intervals {
                let lower = max_lower(&a.lower, &b.lower);
                let upper = min_upper(&a.upper, &b.upper);
                if !is_obviously_empty(&lower, &upper) {
                    out.push(ValueInterval { lower, upper });
                }
            }
        }
        Self { intervals: out }
    }

    pub fn union_with(&mut self, other: Self) {
        self.intervals.extend(other.intervals);
    }

    pub fn estimated_bytes(&self) -> usize {
        self.intervals.iter().map(ValueInterval::estimated_bytes).sum()
    }
}

fn max_lower(a: &BoundEndpoint, b: &BoundEndpoint) -> BoundEndpoint {
    match (a, b) {
        (BoundEndpoint::Unbounded, x) | (x, BoundEndpoint::Unbounded) => x.clone(),
        (BoundEndpoint::Included(va), BoundEndpoint::Included(vb)) => match compare_values(va, vb) {
            Ordering::Less => BoundEndpoint::Included(vb.clone()),
            _ => BoundEndpoint::Included(va.clone()),
        },
        (BoundEndpoint::Excluded(va), BoundEndpoint::Excluded(vb)) => match compare_values(va, vb) {
            Ordering::Less => BoundEndpoint::Excluded(vb.clone()),
            _ => BoundEndpoint::Excluded(va.clone()),
        },
        (BoundEndpoint::Included(vi), BoundEndpoint::Excluded(ve))
        | (BoundEndpoint::Excluded(ve), BoundEndpoint::Included(vi)) => match compare_values(vi, ve) {
            Ordering::Greater => BoundEndpoint::Included(vi.clone()),
            _ => BoundEndpoint::Excluded(ve.clone()),
        },
    }
}

fn min_upper(a: &BoundEndpoint, b: &BoundEndpoint) -> BoundEndpoint {
    match (a, b) {
        (BoundEndpoint::Unbounded, x) | (x, BoundEndpoint::Unbounded) => x.clone(),
        (BoundEndpoint::Included(va), BoundEndpoint::Included(vb)) => match compare_values(va, vb) {
            Ordering::Greater => BoundEndpoint::Included(vb.clone()),
            _ => BoundEndpoint::Included(va.clone()),
        },
        (BoundEndpoint::Excluded(va), BoundEndpoint::Excluded(vb)) => match compare_values(va, vb) {
            Ordering::Greater => BoundEndpoint::Excluded(vb.clone()),
            _ => BoundEndpoint::Excluded(va.clone()),
        },
        (BoundEndpoint::Included(vi), BoundEndpoint::Excluded(ve))
        | (BoundEndpoint::Excluded(ve), BoundEndpoint::Included(vi)) => match compare_values(vi, ve) {
            Ordering::Less => BoundEndpoint::Included(vi.clone()),
            _ => BoundEndpoint::Excluded(ve.clone()),
        },
    }
}

fn is_obviously_empty(lower: &BoundEndpoint, upper: &BoundEndpoint) -> bool {
    match (lower, upper) {
        (BoundEndpoint::Unbounded, _) | (_, BoundEndpoint::Unbounded) => false,
        (BoundEndpoint::Included(l), BoundEndpoint::Included(u)) => {
            matches!(compare_values(l, u), Ordering::Greater)
        }
        (BoundEndpoint::Included(l), BoundEndpoint::Excluded(u))
        | (BoundEndpoint::Excluded(l), BoundEndpoint::Included(u))
        | (BoundEndpoint::Excluded(l), BoundEndpoint::Excluded(u)) => {
            matches!(compare_values(l, u), Ordering::Greater | Ordering::Equal)
        }
    }
}

/// Constrained column bound inside a conjunction (`PredRead`).
#[derive(Debug, Clone, PartialEq)]
pub struct ColBound {
    pub column: u16,
    pub set: ValueIntervals,
}

impl ColBound {
    pub fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.set.estimated_bytes()
    }
}

/// Evaluate whether `tuple` falls inside the conjunction of `bounds`.
pub fn tuple_matches_bounds(tuple: &Tuple, bounds: &[ColBound]) -> bool {
    for b in bounds {
        let Some(val) = tuple.values.get(b.column as usize) else {
            return false;
        };
        if !b.set.contains(val) {
            return false;
        }
    }
    true
}

/// Extract a sound over-approximating conjunction of per-column bounds from `expr`.
/// Returns `None` if no supported column bound could be extracted (`Whole` read).
pub fn extract(expr: &LogicalExpr, schema: &Schema, params: &[Value]) -> Option<Vec<ColBound>> {
    let mut conjuncts: Vec<ColBound> = Vec::new();
    collect_and_conjuncts(expr, schema, params, &mut conjuncts);
    if conjuncts.is_empty() {
        return None;
    }
    Some(conjuncts)
}

fn collect_and_conjuncts(expr: &LogicalExpr, schema: &Schema, params: &[Value], out: &mut Vec<ColBound>) {
    if let LogicalExpr::BinaryExpr {
        left,
        op: BinaryOperator::And,
        right,
    } = expr
    {
        collect_and_conjuncts(left, schema, params, out);
        collect_and_conjuncts(right, schema, params, out);
        return;
    }

    if let Some(bound) = extract_single_column_bound(expr, schema, params) {
        if bound.set.intervals.len() <= 64 {
            merge_col_bound(out, bound);
        }
    }
}

fn merge_col_bound(out: &mut Vec<ColBound>, bound: ColBound) {
    if let Some(existing) = out.iter_mut().find(|b| b.column == bound.column) {
        let intersected = existing.set.intersect(&bound.set);
        if intersected.intervals.len() <= 64 {
            existing.set = intersected;
        }
        return;
    }
    out.push(bound);
}

fn is_safe_bound_column_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int2
            | DataType::Int4
            | DataType::Int8
            | DataType::Float4
            | DataType::Float8
            | DataType::Numeric
            | DataType::Text
            | DataType::Varchar(_)
            | DataType::Char(_)
            | DataType::Date
            | DataType::Time
            | DataType::Timestamp
            | DataType::Timestamptz
            | DataType::Uuid
    )
}

fn resolve_column<'a>(expr: &LogicalExpr, schema: &'a Schema) -> Option<(u16, &'a DataType)> {
    let LogicalExpr::Column { table, name } = expr else {
        return None;
    };
    if let Some(qualifier) = table {
        let matches_source = schema
            .columns
            .first()
            .and_then(|c| c.source_table_name.as_deref())
            .is_some_and(|src| qualifier.eq_ignore_ascii_case(src));
        if !matches_source {
            return None;
        }
    }
    let idx = schema.get_column_index(name)?;
    let col = schema.columns.get(idx)?;
    if !is_safe_bound_column_type(&col.data_type) {
        return None;
    }
    u16::try_from(idx).ok().map(|i| (i, &col.data_type))
}

fn resolve_scalar_value(expr: &LogicalExpr, col_type: &DataType, params: &[Value]) -> Option<Value> {
    let raw = match expr {
        LogicalExpr::Literal(v) => v.clone(),
        LogicalExpr::Parameter { index: idx } => {
            let one_based = *idx;
            if one_based == 0 {
                return None;
            }
            params.get(one_based - 1)?.clone()
        }
        LogicalExpr::Cast { expr: inner, data_type } => {
            let v = resolve_scalar_value(inner, data_type, params)?;
            coerce_literal_to_column_type(v, data_type)?
        }
        _ => return None,
    };
    if matches!(raw, Value::Null) {
        return None;
    }
    if matches!(col_type, DataType::Numeric) && matches!(raw, Value::Float4(_) | Value::Float8(_)) {
        return None;
    }
    if matches!(col_type, DataType::Float4 | DataType::Float8) && matches!(raw, Value::Float8(f) if f.is_nan()) {
        return None;
    }
    if matches!(col_type, DataType::Float4 | DataType::Float8) && matches!(raw, Value::Float4(f) if f.is_nan()) {
        return None;
    }
    let coerced = coerce_literal_to_column_type(raw, col_type)?;
    if matches!(coerced, Value::Null) {
        return None;
    }
    Some(coerced)
}

fn extract_single_column_bound(expr: &LogicalExpr, schema: &Schema, params: &[Value]) -> Option<ColBound> {
    match expr {
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::Or,
            right,
        } => {
            let mut l = extract_single_column_bound(left, schema, params)?;
            let r = extract_single_column_bound(right, schema, params)?;
            if l.column != r.column {
                return None;
            }
            l.set.union_with(r.set);
            if l.set.intervals.len() > 64 {
                return None;
            }
            Some(l)
        }
        LogicalExpr::BinaryExpr { left, op, right } => {
            if let Some((col_idx, col_type)) = resolve_column(left, schema) {
                let v = resolve_scalar_value(right, col_type, params)?;
                let iv = interval_for_op(*op, v)?;
                return Some(ColBound {
                    column: col_idx,
                    set: ValueIntervals::single(iv),
                });
            }
            if let Some((col_idx, col_type)) = resolve_column(right, schema) {
                let flipped = flip_comparison(*op)?;
                let v = resolve_scalar_value(left, col_type, params)?;
                let iv = interval_for_op(flipped, v)?;
                return Some(ColBound {
                    column: col_idx,
                    set: ValueIntervals::single(iv),
                });
            }
            None
        }
        LogicalExpr::Between {
            expr: target,
            negated: false,
            low,
            high,
        } => {
            let (col_idx, col_type) = resolve_column(target, schema)?;
            let lo = resolve_scalar_value(low, col_type, params)?;
            let hi = resolve_scalar_value(high, col_type, params)?;
            let iv = ValueInterval {
                lower: BoundEndpoint::Included(lo),
                upper: BoundEndpoint::Included(hi),
            };
            Some(ColBound {
                column: col_idx,
                set: ValueIntervals::single(iv),
            })
        }
        LogicalExpr::InList {
            expr: target,
            list,
            negated: false,
        } => {
            if list.is_empty() || list.len() > 64 {
                return None;
            }
            let (col_idx, col_type) = resolve_column(target, schema)?;
            let mut intervals: Vec<ValueInterval> = Vec::with_capacity(list.len());
            for item in list {
                let v = resolve_scalar_value(item, col_type, params)?;
                intervals.push(ValueInterval::point(v));
            }
            Some(ColBound {
                column: col_idx,
                set: ValueIntervals { intervals },
            })
        }
        _ => None,
    }
}

fn flip_comparison(op: BinaryOperator) -> Option<BinaryOperator> {
    match op {
        BinaryOperator::Eq => Some(BinaryOperator::Eq),
        BinaryOperator::Lt => Some(BinaryOperator::Gt),
        BinaryOperator::LtEq => Some(BinaryOperator::GtEq),
        BinaryOperator::Gt => Some(BinaryOperator::Lt),
        BinaryOperator::GtEq => Some(BinaryOperator::LtEq),
        _ => None,
    }
}

fn interval_for_op(op: BinaryOperator, v: Value) -> Option<ValueInterval> {
    match op {
        BinaryOperator::Eq => Some(ValueInterval::point(v)),
        BinaryOperator::Lt => Some(ValueInterval {
            lower: BoundEndpoint::Unbounded,
            upper: BoundEndpoint::Excluded(v),
        }),
        BinaryOperator::LtEq => Some(ValueInterval {
            lower: BoundEndpoint::Unbounded,
            upper: BoundEndpoint::Included(v),
        }),
        BinaryOperator::Gt => Some(ValueInterval {
            lower: BoundEndpoint::Excluded(v),
            upper: BoundEndpoint::Unbounded,
        }),
        BinaryOperator::GtEq => Some(ValueInterval {
            lower: BoundEndpoint::Included(v),
            upper: BoundEndpoint::Unbounded,
        }),
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::sql::evaluator::Evaluator;
    use crate::Column;
    use std::sync::Arc;

    fn sample_schema() -> Schema {
        Schema::new(vec![
            Column::new("id".to_string(), DataType::Int4),
            Column::new("grp".to_string(), DataType::Int4),
            Column::new("tag".to_string(), DataType::Text),
        ])
    }

    #[test]
    fn property_evaluator_match_implies_box_match() {
        let schema = sample_schema();
        let eval = Evaluator::new(Arc::new(schema.clone()));

        let predicates = vec![
            // grp BETWEEN 2 AND 5 AND tag IN ('a', 'b')
            LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::Between {
                    expr: Box::new(LogicalExpr::Column {
                        table: None,
                        name: "grp".to_string(),
                    }),
                    negated: false,
                    low: Box::new(LogicalExpr::Literal(Value::Int4(2))),
                    high: Box::new(LogicalExpr::Literal(Value::Int4(5))),
                }),
                op: BinaryOperator::And,
                right: Box::new(LogicalExpr::InList {
                    expr: Box::new(LogicalExpr::Column {
                        table: None,
                        name: "tag".to_string(),
                    }),
                    list: vec![
                        LogicalExpr::Literal(Value::String("a".to_string())),
                        LogicalExpr::Literal(Value::String("b".to_string())),
                    ],
                    negated: false,
                }),
            },
            // (id = 1 OR id >= 8) AND grp < 4
            LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::BinaryExpr {
                    left: Box::new(LogicalExpr::BinaryExpr {
                        left: Box::new(LogicalExpr::Column {
                            table: None,
                            name: "id".to_string(),
                        }),
                        op: BinaryOperator::Eq,
                        right: Box::new(LogicalExpr::Literal(Value::Int4(1))),
                    }),
                    op: BinaryOperator::Or,
                    right: Box::new(LogicalExpr::BinaryExpr {
                        left: Box::new(LogicalExpr::Column {
                            table: None,
                            name: "id".to_string(),
                        }),
                        op: BinaryOperator::GtEq,
                        right: Box::new(LogicalExpr::Literal(Value::Int4(8))),
                    }),
                }),
                op: BinaryOperator::And,
                right: Box::new(LogicalExpr::BinaryExpr {
                    left: Box::new(LogicalExpr::Column {
                        table: None,
                        name: "grp".to_string(),
                    }),
                    op: BinaryOperator::Lt,
                    right: Box::new(LogicalExpr::Literal(Value::Int4(4))),
                }),
            },
        ];

        let tags = [
            Value::Null,
            Value::String("a".to_string()),
            Value::String("b".to_string()),
            Value::String("c".to_string()),
        ];

        for pred in &predicates {
            let bounds = extract(pred, &schema, &[]).expect("supported predicate extracts");
            for id in [None, Some(0), Some(1), Some(5), Some(8), Some(10)] {
                for grp in [None, Some(1), Some(2), Some(3), Some(5), Some(7)] {
                    for tag in &tags {
                        let tuple = Tuple::new(vec![
                            id.map_or(Value::Null, Value::Int4),
                            grp.map_or(Value::Null, Value::Int4),
                            tag.clone(),
                        ]);
                        let eval_match = matches!(eval.evaluate(pred, &tuple), Ok(Value::Boolean(true)));
                        if eval_match {
                            assert!(
                                tuple_matches_bounds(&tuple, &bounds),
                                "soundness violated for tuple {tuple:?} on {pred:?}"
                            );
                        }
                    }
                }
            }
        }
    }
}
