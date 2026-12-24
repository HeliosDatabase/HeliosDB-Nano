//! Declarative partitioning: the partition key, typed partition bounds, their
//! validation, row routing, the hash used by HASH partitions, and partition
//! pruning from a predicate.
//!
//! Everything here is pure: no storage access (the one exception is
//! [`eval_partition_check`], the body of the implicit partition constraint,
//! which asks the statement's engine for the partition catalog). The durable
//! records and their cache live in `storage::partition_catalog`; the statements
//! that use this module live in `crate::partition_exec`.
//!
//! # Model
//!
//! A partitioned table has a [`PartitionKey`] (strategy + key columns) and
//! holds no rows of its own. Each partition is an ordinary table with a
//! [`PartitionBound`]; a partition may itself be partitioned. A row belongs to
//! the partition whose bound contains its key ([`route`]), or to the DEFAULT
//! partition when no other bound does.
//!
//! # Hash partitions
//!
//! [`partition_hash`] is XXH64 (seed 0) over a canonical byte encoding of the
//! key values. It
//! depends on nothing but the key values: not on the platform, the build or
//! the column order of the table. It is NOT PostgreSQL's hash, so rows land in
//! different hash partitions than they do in PostgreSQL.

use crate::{DataType, Error, Result, Tuple, Value};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

use super::logical_plan::{BinaryOperator, LogicalExpr, UnaryOperator};

/// Name of the implicit constraint that carries a partition's bound.
pub const BOUND_CONSTRAINT_NAME: &str = "__heliosdb_partition_bound";
/// Name of the implicit constraint that marks a partitioned table.
pub const PARENT_CONSTRAINT_NAME: &str = "__heliosdb_partition_parent";
/// The scalar function the implicit bound constraint calls.
pub const CHECK_FUNCTION: &str = "heliosdb_partition_check";

/// Phrase of the "row outside its partition" error (SQLSTATE 23514).
pub const VIOLATES_PARTITION_CONSTRAINT: &str = "violates partition constraint";
/// Phrase of the "no partition accepts this row" error (SQLSTATE 23514).
pub const NO_PARTITION_FOUND: &str = "no partition of relation";
/// Phrase of the "existing rows do not fit the bound" error (SQLSTATE 23514).
pub const PARTITION_CONSTRAINT_VIOLATED_BY_ROW: &str = "would be violated by some row";
/// Phrase of the overlapping-bound errors (SQLSTATE 42P17).
pub const WOULD_OVERLAP: &str = "would overlap partition";
/// Marker of the other invalid-bound errors (SQLSTATE 42P17).
pub const INVALID_BOUND_MARKER: &str = "invalid partition bound:";
/// Marker of a partition definition this engine refuses (SQLSTATE 0A000).
pub const UNSUPPORTED_PARTITIONING_MARKER: &str = "partitioning feature not supported:";
/// Marker of a wrong-object error (SQLSTATE 42809).
pub const WRONG_OBJECT_MARKER: &str = "partitioning wrong object:";
/// Marker of an object-not-in-prerequisite-state error (SQLSTATE 55000).
pub const OBJECT_STATE_MARKER: &str = "partitioning object state:";

/// True for the constraint names this module owns. They are hidden from the
/// catalogs and from dumps: the partition records describe them.
pub fn is_internal_constraint(name: &str) -> bool {
    name == BOUND_CONSTRAINT_NAME || name == PARENT_CONSTRAINT_NAME
}

/// The SQLSTATE of an error message produced by this module, if it is one.
pub fn sqlstate_for_message(message: &str) -> Option<&'static str> {
    if message.contains(VIOLATES_PARTITION_CONSTRAINT)
        || message.contains(NO_PARTITION_FOUND)
        || message.contains(PARTITION_CONSTRAINT_VIOLATED_BY_ROW)
    {
        Some("23514")
    } else if message.contains(WOULD_OVERLAP) || message.contains(INVALID_BOUND_MARKER) {
        Some("42P17")
    } else if message.contains(UNSUPPORTED_PARTITIONING_MARKER) {
        Some("0A000")
    } else if message.contains(WRONG_OBJECT_MARKER) {
        Some("42809")
    } else if message.contains(OBJECT_STATE_MARKER) {
        Some("55000")
    } else {
        None
    }
}

/// The MySQL error number and SQLSTATE of an error message produced by this
/// module, for the errors MySQL has a number for: a refused feature is
/// `ER_NOT_SUPPORTED_YET`, a row without a partition
/// `ER_NO_PARTITION_FOR_GIVEN_VALUE`, a row outside its partition's bound
/// `ER_CHECK_CONSTRAINT_VIOLATED`, a statement on a table that is not
/// partitioned `ER_PARTITION_MGMT_ON_NONPARTITIONED`.
pub fn mysql_error_for_message(message: &str) -> Option<(u16, &'static str)> {
    match sqlstate_for_message(message)? {
        "0A000" => Some((1235, "0A000")),
        "23514" if message.contains(NO_PARTITION_FOUND) => Some((1526, "HY000")),
        "23514" => Some((3819, "HY000")),
        "42809" => Some((1505, "HY000")),
        _ => None,
    }
}

/// An explicit refusal of a partitioning feature (SQLSTATE 0A000).
pub fn unsupported(what: impl std::fmt::Display) -> Error {
    Error::query_execution(format!("{UNSUPPORTED_PARTITIONING_MARKER} {what}"))
}

/// A bound that PostgreSQL refuses too (SQLSTATE 42P17).
pub fn invalid_bound(what: impl std::fmt::Display) -> Error {
    Error::query_execution(format!("{INVALID_BOUND_MARKER} {what}"))
}

/// A statement aimed at the wrong kind of relation (SQLSTATE 42809).
pub fn wrong_object(what: impl std::fmt::Display) -> Error {
    Error::query_execution(format!("{WRONG_OBJECT_MARKER} {what}"))
}

/// A partition operation refused because the object is not in the required state (SQLSTATE 55000).
pub fn object_not_in_prerequisite_state(what: impl std::fmt::Display) -> Error {
    Error::query_execution(format!("{OBJECT_STATE_MARKER} {what}"))
}

/// How a partitioned table divides its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartitionStrategy {
    /// `PARTITION BY RANGE`
    Range,
    /// `PARTITION BY LIST`
    List,
    /// `PARTITION BY HASH`
    Hash,
}

impl PartitionStrategy {
    /// The SQL keyword.
    pub fn keyword(self) -> &'static str {
        match self {
            PartitionStrategy::Range => "RANGE",
            PartitionStrategy::List => "LIST",
            PartitionStrategy::Hash => "HASH",
        }
    }

    /// `pg_partitioned_table.partstrat`.
    pub fn pg_char(self) -> &'static str {
        match self {
            PartitionStrategy::Range => "r",
            PartitionStrategy::List => "l",
            PartitionStrategy::Hash => "h",
        }
    }
}

/// The partition key of a partitioned table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionKey {
    /// RANGE, LIST or HASH.
    pub strategy: PartitionStrategy,
    /// Key column names, in key order, as the catalog stores them.
    pub columns: Vec<String>,
}

impl PartitionKey {
    /// `RANGE (a, b)`: what `pg_get_partkeydef` answers.
    pub fn definition(&self) -> String {
        format!("{} ({})", self.strategy.keyword(), self.columns.join(", "))
    }
}

/// One value of a partition key, in the canonical form bounds are stored and
/// compared in. Integers of every width are one variant, so a bound written
/// for an `INT` column compares equal to a `BIGINT` value of the same number.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum KeyDatum {
    /// SQL NULL.
    Null,
    /// BOOLEAN.
    Bool(bool),
    /// SMALLINT, INT, BIGINT.
    Int(i64),
    /// REAL, DOUBLE PRECISION.
    Float(f64),
    /// NUMERIC, normalized (no trailing zeros).
    Numeric(rust_decimal::Decimal),
    /// TEXT, VARCHAR, CHAR.
    Text(String),
    /// BYTEA.
    Bytes(Vec<u8>),
    /// DATE, as days since 0001-01-01 (day 1).
    Date(i32),
    /// TIMESTAMP / TIMESTAMPTZ, as microseconds since the Unix epoch (UTC).
    Timestamp(i64),
    /// TIME, as microseconds since midnight.
    Time(i64),
    /// UUID.
    Uuid([u8; 16]),
}

impl KeyDatum {
    fn rank(&self) -> u8 {
        match self {
            KeyDatum::Null => 0,
            KeyDatum::Bool(_) => 1,
            KeyDatum::Int(_) => 2,
            KeyDatum::Float(_) => 3,
            KeyDatum::Numeric(_) => 4,
            KeyDatum::Text(_) => 5,
            KeyDatum::Bytes(_) => 6,
            KeyDatum::Date(_) => 7,
            KeyDatum::Timestamp(_) => 8,
            KeyDatum::Time(_) => 9,
            KeyDatum::Uuid(_) => 10,
        }
    }

    /// Total order. Values of one key column are always the same variant (they
    /// are typed against the column); the variant rank only makes the order
    /// total. NULL sorts first.
    pub fn total_cmp(&self, other: &KeyDatum) -> Ordering {
        match (self, other) {
            (KeyDatum::Bool(a), KeyDatum::Bool(b)) => a.cmp(b),
            (KeyDatum::Int(a), KeyDatum::Int(b)) => a.cmp(b),
            (KeyDatum::Float(a), KeyDatum::Float(b)) => a.total_cmp(b),
            (KeyDatum::Numeric(a), KeyDatum::Numeric(b)) => a.cmp(b),
            (KeyDatum::Text(a), KeyDatum::Text(b)) => a.cmp(b),
            (KeyDatum::Bytes(a), KeyDatum::Bytes(b)) => a.cmp(b),
            (KeyDatum::Date(a), KeyDatum::Date(b)) => a.cmp(b),
            (KeyDatum::Timestamp(a), KeyDatum::Timestamp(b)) => a.cmp(b),
            (KeyDatum::Time(a), KeyDatum::Time(b)) => a.cmp(b),
            (KeyDatum::Uuid(a), KeyDatum::Uuid(b)) => a.cmp(b),
            _ => self.rank().cmp(&other.rank()),
        }
    }

    /// The datum of `value` for a key column of type `data_type`. The value is
    /// cast to the column type first, so `'2024-01-01'` for a DATE column and
    /// `5` for a BIGINT column are the datums the stored rows have.
    pub fn from_value(value: &Value, data_type: &DataType) -> Result<KeyDatum> {
        if matches!(value, Value::Null) {
            return Ok(KeyDatum::Null);
        }
        let direct = Self::from_typed_value(value, data_type);
        if let Some(datum) = direct {
            return Ok(datum);
        }
        let evaluator = super::Evaluator::new(std::sync::Arc::new(crate::Schema { columns: vec![] }));
        let cast = evaluator.cast_value(value.clone(), data_type)?;
        Self::from_typed_value(&cast, data_type).ok_or_else(|| {
            Error::type_conversion(format!(
                "value {value:?} cannot be used as a partition key of type {data_type}"
            ))
        })
    }

    /// `value`, when its variant already is the storage variant of `data_type`.
    fn from_typed_value(value: &Value, data_type: &DataType) -> Option<KeyDatum> {
        match (value, data_type) {
            (Value::Null, _) => Some(KeyDatum::Null),
            (Value::Boolean(b), DataType::Boolean) => Some(KeyDatum::Bool(*b)),
            (Value::Int2(i), DataType::Int2 | DataType::Int4 | DataType::Int8) => Some(KeyDatum::Int(i64::from(*i))),
            (Value::Int4(i), DataType::Int2 | DataType::Int4 | DataType::Int8) => Some(KeyDatum::Int(i64::from(*i))),
            (Value::Int8(i), DataType::Int2 | DataType::Int4 | DataType::Int8) => Some(KeyDatum::Int(*i)),
            (Value::Float4(f), DataType::Float4 | DataType::Float8) => {
                Some(KeyDatum::Float(normal_float(f64::from(*f))))
            }
            (Value::Float8(f), DataType::Float4 | DataType::Float8) => Some(KeyDatum::Float(normal_float(*f))),
            (Value::Numeric(s), DataType::Numeric) => parse_decimal(s).map(KeyDatum::Numeric),
            (Value::String(s), DataType::Text | DataType::Varchar(_)) => Some(KeyDatum::Text(s.clone())),
            (Value::String(s), DataType::Char(_)) => Some(KeyDatum::Text(s.trim_end_matches(' ').to_string())),
            (Value::Bytes(b), DataType::Bytea) => Some(KeyDatum::Bytes(b.clone())),
            (Value::Uuid(u), DataType::Uuid) => Some(KeyDatum::Uuid(*u.as_bytes())),
            (Value::Timestamp(t), DataType::Timestamp | DataType::Timestamptz) => {
                Some(KeyDatum::Timestamp(t.timestamp_micros()))
            }
            (Value::Date(d), DataType::Date) => {
                use chrono::Datelike;
                Some(KeyDatum::Date(d.num_days_from_ce()))
            }
            (Value::Time(t), DataType::Time) => {
                use chrono::Timelike;
                let micros = i64::from(t.num_seconds_from_midnight()) * 1_000_000 + i64::from(t.nanosecond() / 1_000);
                Some(KeyDatum::Time(micros))
            }
            _ => None,
        }
    }

    /// The datum of a constant that a predicate compares the key column with,
    /// or `None` when comparing through this datum could differ from comparing
    /// the values themselves (`k = 1.5` on an integer column): then the
    /// predicate is not used for pruning.
    pub fn for_predicate(value: &Value, data_type: &DataType) -> Option<KeyDatum> {
        let comparable = match data_type {
            DataType::Int2 | DataType::Int4 | DataType::Int8 => {
                matches!(value, Value::Int2(_) | Value::Int4(_) | Value::Int8(_))
            }
            // A REAL column against a DOUBLE PRECISION constant: the stored
            // value and the constant differ in precision, so no pruning.
            DataType::Float4 => matches!(value, Value::Float4(_)),
            DataType::Float8 => matches!(value, Value::Float4(_) | Value::Float8(_)),
            DataType::Numeric => matches!(
                value,
                Value::Int2(_) | Value::Int4(_) | Value::Int8(_) | Value::Numeric(_)
            ),
            DataType::Text | DataType::Varchar(_) => matches!(value, Value::String(_)),
            DataType::Boolean => matches!(value, Value::Boolean(_)),
            DataType::Uuid => matches!(value, Value::Uuid(_) | Value::String(_)),
            DataType::Date => matches!(value, Value::Date(_) | Value::String(_)),
            DataType::Timestamp | DataType::Timestamptz => matches!(value, Value::Timestamp(_) | Value::String(_)),
            DataType::Time => matches!(value, Value::Time(_) | Value::String(_)),
            DataType::Bytea => matches!(value, Value::Bytes(_)),
            _ => false,
        };
        if !comparable {
            return None;
        }
        Self::from_value(value, data_type)
            .ok()
            .filter(|d| !matches!(d, KeyDatum::Null))
    }

    /// SQL literal text, as it appears in a bound (`relpartbound`, dumps).
    pub fn to_sql(&self) -> String {
        match self {
            KeyDatum::Null => "NULL".to_string(),
            KeyDatum::Bool(b) => if *b { "true" } else { "false" }.to_string(),
            KeyDatum::Int(i) => i.to_string(),
            KeyDatum::Float(f) => {
                if f.is_finite() {
                    format!("'{f}'")
                } else if f.is_nan() {
                    "'NaN'".to_string()
                } else if *f > 0.0 {
                    "'Infinity'".to_string()
                } else {
                    "'-Infinity'".to_string()
                }
            }
            KeyDatum::Numeric(d) => d.to_string(),
            KeyDatum::Text(s) => format!("'{}'", s.replace('\'', "''")),
            KeyDatum::Bytes(b) => {
                let mut out = String::with_capacity(b.len() * 2 + 4);
                out.push_str("'\\x");
                for byte in b {
                    out.push_str(&format!("{byte:02x}"));
                }
                out.push('\'');
                out
            }
            KeyDatum::Date(days) => match chrono::NaiveDate::from_num_days_from_ce_opt(*days) {
                Some(d) => format!("'{}'", d.format("%Y-%m-%d")),
                None => format!("'{days}'"),
            },
            KeyDatum::Timestamp(micros) => match chrono::DateTime::<chrono::Utc>::from_timestamp_micros(*micros) {
                Some(t) => {
                    let text = t.format("%Y-%m-%d %H:%M:%S%.6f").to_string();
                    let text = if text.contains('.') {
                        text.trim_end_matches('0').trim_end_matches('.').to_string()
                    } else {
                        text
                    };
                    format!("'{text}'")
                }
                None => format!("'{micros}'"),
            },
            KeyDatum::Time(micros) => {
                let secs = micros.div_euclid(1_000_000);
                let frac = micros.rem_euclid(1_000_000);
                let base = format!("{:02}:{:02}:{:02}", secs / 3600, (secs / 60) % 60, secs % 60);
                if frac == 0 {
                    format!("'{base}'")
                } else {
                    format!("'{base}.{frac:06}'")
                }
            }
            KeyDatum::Uuid(bytes) => format!("'{}'", uuid::Uuid::from_bytes(*bytes)),
        }
    }
}

fn normal_float(f: f64) -> f64 {
    if f == 0.0 {
        0.0
    } else if f.is_nan() {
        f64::NAN
    } else {
        f
    }
}

fn parse_decimal(text: &str) -> Option<rust_decimal::Decimal> {
    use std::str::FromStr;
    let trimmed = text.trim();
    rust_decimal::Decimal::from_str(trimmed)
        .or_else(|_| rust_decimal::Decimal::from_scientific(trimmed))
        .ok()
        .map(|d| {
            if d.is_zero() {
                rust_decimal::Decimal::ZERO
            } else {
                d.normalize()
            }
        })
}

/// True when a column of `data_type` can be a partition key column.
pub fn key_type_supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int2
            | DataType::Int4
            | DataType::Int8
            | DataType::Float4
            | DataType::Float8
            | DataType::Numeric
            | DataType::Varchar(_)
            | DataType::Text
            | DataType::Char(_)
            | DataType::Bytea
            | DataType::Date
            | DataType::Time
            | DataType::Timestamp
            | DataType::Timestamptz
            | DataType::Uuid
    )
}

/// One end of a RANGE bound, per key column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RangeDatum {
    /// `MINVALUE`: below every value.
    MinValue,
    /// A value.
    Value(KeyDatum),
    /// `MAXVALUE`: above every value.
    MaxValue,
}

impl RangeDatum {
    fn to_sql(&self) -> String {
        match self {
            RangeDatum::MinValue => "MINVALUE".to_string(),
            RangeDatum::MaxValue => "MAXVALUE".to_string(),
            RangeDatum::Value(v) => v.to_sql(),
        }
    }
}

/// The bound of one partition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PartitionBound {
    /// `FOR VALUES FROM (..) TO (..)`: lower inclusive, upper exclusive, the
    /// key compared as a tuple.
    Range {
        /// Inclusive lower end.
        from: Vec<RangeDatum>,
        /// Exclusive upper end.
        to: Vec<RangeDatum>,
    },
    /// `FOR VALUES IN (..)`; may contain NULL.
    List(Vec<KeyDatum>),
    /// `FOR VALUES WITH (MODULUS m, REMAINDER r)`.
    Hash {
        /// The modulus (> 0).
        modulus: u64,
        /// The remainder (< modulus).
        remainder: u64,
    },
    /// `DEFAULT`: every row no other partition accepts.
    Default,
}

impl PartitionBound {
    /// The bound as PostgreSQL prints it (`pg_get_expr(relpartbound, oid)`).
    pub fn to_sql(&self) -> String {
        match self {
            PartitionBound::Range { from, to } => format!(
                "FOR VALUES FROM ({}) TO ({})",
                from.iter().map(RangeDatum::to_sql).collect::<Vec<_>>().join(", "),
                to.iter().map(RangeDatum::to_sql).collect::<Vec<_>>().join(", ")
            ),
            PartitionBound::List(values) => format!(
                "FOR VALUES IN ({})",
                values.iter().map(KeyDatum::to_sql).collect::<Vec<_>>().join(", ")
            ),
            PartitionBound::Hash { modulus, remainder } => {
                format!("FOR VALUES WITH (modulus {modulus}, remainder {remainder})")
            }
            PartitionBound::Default => "DEFAULT".to_string(),
        }
    }

    /// True for the DEFAULT partition.
    pub fn is_default(&self) -> bool {
        matches!(self, PartitionBound::Default)
    }

    /// Does this bound contain `key`? A DEFAULT bound answers `false`: it holds
    /// what no other bound does, which [`route`] decides.
    pub fn contains(&self, key: &[KeyDatum]) -> bool {
        match self {
            PartitionBound::Range { from, to } => {
                if key.iter().any(|k| matches!(k, KeyDatum::Null)) {
                    return false;
                }
                cmp_key_to_range_end(key, from) != Ordering::Less && cmp_key_to_range_end(key, to) == Ordering::Less
            }
            PartitionBound::List(values) => match key.first() {
                Some(k) => values.iter().any(|v| v.total_cmp(k) == Ordering::Equal),
                None => false,
            },
            PartitionBound::Hash { modulus, remainder } => *modulus > 0 && partition_hash(key) % *modulus == *remainder,
            PartitionBound::Default => false,
        }
    }
}

/// Compare a row key with one end of a range, column by column.
fn cmp_key_to_range_end(key: &[KeyDatum], end: &[RangeDatum]) -> Ordering {
    for (k, e) in key.iter().zip(end.iter()) {
        match e {
            RangeDatum::MinValue => return Ordering::Greater,
            RangeDatum::MaxValue => return Ordering::Less,
            RangeDatum::Value(v) => match k.total_cmp(v) {
                Ordering::Equal => {}
                other => return other,
            },
        }
    }
    Ordering::Equal
}

/// Compare two range ends, column by column (`MINVALUE` < value < `MAXVALUE`).
fn cmp_range_ends(a: &[RangeDatum], b: &[RangeDatum]) -> Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        let ord = match (x, y) {
            (RangeDatum::MinValue, RangeDatum::MinValue) | (RangeDatum::MaxValue, RangeDatum::MaxValue) => {
                // Columns after MINVALUE/MAXVALUE do not matter.
                return Ordering::Equal;
            }
            (RangeDatum::MinValue, _) | (_, RangeDatum::MaxValue) => Ordering::Less,
            (_, RangeDatum::MinValue) | (RangeDatum::MaxValue, _) => Ordering::Greater,
            (RangeDatum::Value(p), RangeDatum::Value(q)) => p.total_cmp(q),
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

// ---------------------------------------------------------------------------
// The hash of HASH partitions
// ---------------------------------------------------------------------------

/// Canonical byte encoding of one key value, appended to `out`.
///
/// One tag byte, then: BOOLEAN one byte; integers 8 bytes big-endian (every
/// width alike); floats the 8 bytes of the IEEE-754 double, big-endian, with
/// `-0.0` as `0.0` and every NaN as the one quiet NaN; NUMERIC, TEXT and BYTEA
/// a 4-byte big-endian length then the bytes (NUMERIC as its normalized decimal
/// text); DATE 4 bytes; TIMESTAMP and TIME 8 bytes; UUID its 16 bytes. NULL is
/// the tag alone.
fn encode_datum(datum: &KeyDatum, out: &mut Vec<u8>) {
    fn with_len(tag: u8, bytes: &[u8], out: &mut Vec<u8>) {
        out.push(tag);
        out.extend_from_slice(&u32::try_from(bytes.len()).unwrap_or(u32::MAX).to_be_bytes());
        out.extend_from_slice(bytes);
    }
    match datum {
        KeyDatum::Null => out.push(0x00),
        KeyDatum::Bool(b) => {
            out.push(0x01);
            out.push(u8::from(*b));
        }
        KeyDatum::Int(i) => {
            out.push(0x02);
            out.extend_from_slice(&i.to_be_bytes());
        }
        KeyDatum::Float(f) => {
            out.push(0x03);
            let bits = if f.is_nan() {
                0x7ff8_0000_0000_0000u64
            } else {
                normal_float(*f).to_bits()
            };
            out.extend_from_slice(&bits.to_be_bytes());
        }
        KeyDatum::Numeric(d) => {
            let norm = if d.is_zero() {
                rust_decimal::Decimal::ZERO
            } else {
                d.normalize()
            };
            with_len(0x04, norm.to_string().as_bytes(), out);
        }
        KeyDatum::Text(s) => with_len(0x05, s.as_bytes(), out),
        KeyDatum::Bytes(b) => with_len(0x06, b, out),
        KeyDatum::Date(d) => {
            out.push(0x07);
            out.extend_from_slice(&d.to_be_bytes());
        }
        KeyDatum::Timestamp(t) => {
            out.push(0x08);
            out.extend_from_slice(&t.to_be_bytes());
        }
        KeyDatum::Time(t) => {
            out.push(0x09);
            out.extend_from_slice(&t.to_be_bytes());
        }
        KeyDatum::Uuid(u) => {
            out.push(0x0a);
            out.extend_from_slice(u);
        }
    }
}

const XXH_PRIME_1: u64 = 0x9E37_79B1_85EB_CA87;
const XXH_PRIME_2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const XXH_PRIME_3: u64 = 0x1656_67B1_9E37_79F9;
const XXH_PRIME_4: u64 = 0x85EB_CA77_C2B2_AE63;
const XXH_PRIME_5: u64 = 0x27D4_EB2F_1656_67C5;

/// The seed of [`partition_hash`]. Part of the function: never changed.
pub const PARTITION_HASH_SEED: u64 = 0;

/// Public name of [`partition_hash`].
pub const PARTITION_HASH_NAME: &str = "partition_hash_v1";

/// Up to eight bytes read as a little-endian integer.
fn little_endian(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .take(8)
        .rev()
        .fold(0u64, |acc, byte| (acc << 8) | u64::from(*byte))
}

fn xxh64_round(acc: u64, input: u64) -> u64 {
    acc.wrapping_add(input.wrapping_mul(XXH_PRIME_2))
        .rotate_left(31)
        .wrapping_mul(XXH_PRIME_1)
}

fn xxh64_merge(hash: u64, lane: u64) -> u64 {
    (hash ^ xxh64_round(0, lane))
        .wrapping_mul(XXH_PRIME_1)
        .wrapping_add(XXH_PRIME_4)
}

/// XXH64 (the 64-bit xxHash) of `bytes` with `seed`, written out here so that
/// the function cannot change with a dependency.
pub fn xxh64(bytes: &[u8], seed: u64) -> u64 {
    let (stripes, tail) = bytes.as_chunks::<32>();
    let mut hash = if stripes.is_empty() {
        seed.wrapping_add(XXH_PRIME_5)
    } else {
        let mut lanes = [
            seed.wrapping_add(XXH_PRIME_1).wrapping_add(XXH_PRIME_2),
            seed.wrapping_add(XXH_PRIME_2),
            seed,
            seed.wrapping_sub(XXH_PRIME_1),
        ];
        for stripe in stripes {
            for (lane, word) in lanes.iter_mut().zip(stripe.as_chunks::<8>().0) {
                *lane = xxh64_round(*lane, little_endian(word));
            }
        }
        let [a, b, c, d] = lanes;
        let mut hash = a
            .rotate_left(1)
            .wrapping_add(b.rotate_left(7))
            .wrapping_add(c.rotate_left(12))
            .wrapping_add(d.rotate_left(18));
        for lane in lanes {
            hash = xxh64_merge(hash, lane);
        }
        hash
    };
    hash = hash.wrapping_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
    let (words, tail) = tail.as_chunks::<8>();
    for word in words {
        hash = (hash ^ xxh64_round(0, little_endian(word)))
            .rotate_left(27)
            .wrapping_mul(XXH_PRIME_1)
            .wrapping_add(XXH_PRIME_4);
    }
    let (halves, tail) = tail.as_chunks::<4>();
    for half in halves {
        hash = (hash ^ little_endian(half).wrapping_mul(XXH_PRIME_1))
            .rotate_left(23)
            .wrapping_mul(XXH_PRIME_2)
            .wrapping_add(XXH_PRIME_3);
    }
    for byte in tail {
        hash = (hash ^ u64::from(*byte).wrapping_mul(XXH_PRIME_5))
            .rotate_left(11)
            .wrapping_mul(XXH_PRIME_1);
    }
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(XXH_PRIME_2);
    hash ^= hash >> 29;
    hash = hash.wrapping_mul(XXH_PRIME_3);
    hash ^= hash >> 32;
    hash
}

/// The canonical byte form of a key: the encodings of its values, one after
/// the other (see `encode_datum`; every variable-length value carries its
/// length, so `('ab', 'c')` and `('a', 'bc')` differ).
pub fn partition_key_bytes(values: &[KeyDatum]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(values.len() * 9);
    for value in values {
        encode_datum(value, &mut bytes);
    }
    bytes
}

/// The hash that assigns a row to a HASH partition: the partition with
/// `partition_hash(key) % modulus == remainder`.
///
/// XXH64 with seed 0 over the canonical byte form of the key
/// ([`partition_key_bytes`]). Stable across versions and platforms; fixed
/// vectors are pinned in the tests of this module.
pub fn partition_hash(values: &[KeyDatum]) -> u64 {
    xxh64(&partition_key_bytes(values), PARTITION_HASH_SEED)
}

// ---------------------------------------------------------------------------
// Parsing: PARTITION BY and bounds
// ---------------------------------------------------------------------------

/// What `CREATE TABLE … PARTITION BY …` declares, as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionByClause {
    /// RANGE, LIST or HASH.
    pub strategy: PartitionStrategy,
    /// Key column names as written (quotes removed, unquoted names folded).
    pub columns: Vec<String>,
    /// The text after the key's closing parenthesis holds a MySQL-style
    /// partition list (`(PARTITION p0 VALUES LESS THAN (10), …)`) or
    /// `PARTITIONS n`.
    pub mysql_style: bool,
}

/// Byte offset of the keyword `word` at parenthesis depth 0 of `sql`, at or
/// after `start`, outside quotes and comments.
fn find_top_level_keyword(sql: &str, word: &str, start: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    let w = word.as_bytes();
    let mut depth: i32 = 0;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = *bytes.get(i)?;
        match b {
            b'\'' | b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes.get(i) == Some(&b) {
                        if bytes.get(i + 1) == Some(&b) {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    i += 1;
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes.get(i) != Some(&b'\n') {
                    i += 1;
                }
            }
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ => {
                if depth == 0
                    && i >= start
                    && bytes.get(i..i + w.len()).is_some_and(|s| s.eq_ignore_ascii_case(w))
                    && (i == 0 || !bytes.get(i - 1).is_some_and(|c| is_ident_byte(*c)))
                    && !bytes.get(i + w.len()).is_some_and(|c| is_ident_byte(*c))
                {
                    return Some(i);
                }
            }
        }
        i += 1;
    }
    None
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

/// The text between the parenthesis at the start of `text` and its match,
/// with the rest after it.
fn take_parenthesized(text: &str) -> Option<(&str, &str)> {
    let text = text.trim_start();
    if !text.starts_with('(') {
        return None;
    }
    let bytes = text.as_bytes();
    let mut depth = 0i32;
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes.get(i)? {
            b'\'' | b'"' => {
                let q = *bytes.get(i)?;
                i += 1;
                while i < bytes.len() {
                    if bytes.get(i) == Some(&q) {
                        if bytes.get(i + 1) == Some(&q) {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    i += 1;
                }
            }
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some((text.get(1..i)?, text.get(i + 1..)?));
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// Split at top-level commas (outside parentheses and quotes).
fn split_top_level(text: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut depth = 0i32;
    let mut quote: Option<char> = None;
    for ch in text.chars() {
        match quote {
            Some(q) => {
                current.push(ch);
                if ch == q {
                    quote = None;
                }
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    current.push(ch);
                }
                '(' => {
                    depth += 1;
                    current.push(ch);
                }
                ')' => {
                    depth -= 1;
                    current.push(ch);
                }
                ',' if depth == 0 => parts.push(std::mem::take(&mut current)),
                _ => current.push(ch),
            },
        }
    }
    if !current.trim().is_empty() || !parts.is_empty() {
        parts.push(current);
    }
    parts.into_iter().map(|p| p.trim().to_string()).collect()
}

fn strip_keyword<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    let text = text.trim_start();
    let head = text.get(..word.len())?;
    if !head.eq_ignore_ascii_case(word) {
        return None;
    }
    let rest = text.get(word.len()..)?;
    if rest.as_bytes().first().is_some_and(|b| is_ident_byte(*b)) {
        return None;
    }
    Some(rest)
}

/// The `PARTITION BY` clause of a `CREATE TABLE` (or `ALTER TABLE … PARTITION
/// BY`) statement: `None` when the statement has none, an error when it has
/// one this engine refuses (an expression in the key).
pub fn extract_partition_by(sql: &str) -> Option<Result<PartitionByClause>> {
    let at = partition_by_offset(sql)?;
    let after = sql.get(at + "PARTITION".len()..)?;
    strip_keyword(after, "BY").map(parse_partition_by)
}

/// Byte offset of the `PARTITION BY` clause of a `CREATE TABLE` / `ALTER
/// TABLE` statement (outside parentheses, quotes and comments), if it has one.
pub fn partition_by_offset(sql: &str) -> Option<usize> {
    let trimmed = sql.trim_start();
    if !(crate::starts_with_icase(trimmed, "CREATE") || crate::starts_with_icase(trimmed, "ALTER")) {
        return None;
    }
    let mut search_from = 0usize;
    loop {
        let at = find_top_level_keyword(sql, "PARTITION", search_from)?;
        let after = sql.get(at + "PARTITION".len()..)?;
        if strip_keyword(after, "BY").is_some() {
            return Some(at);
        }
        search_from = at + 1;
    }
}

fn parse_partition_by(rest: &str) -> Result<PartitionByClause> {
    let (strategy, rest) = if let Some(r) = strip_keyword(rest, "RANGE") {
        (PartitionStrategy::Range, r)
    } else if let Some(r) = strip_keyword(rest, "LIST") {
        (PartitionStrategy::List, r)
    } else if let Some(r) = strip_keyword(rest, "HASH") {
        (PartitionStrategy::Hash, r)
    } else if let Some(r) = strip_keyword(rest, "KEY") {
        (PartitionStrategy::Hash, r)
    } else {
        return Err(Error::sql_parse("PARTITION BY must be followed by RANGE, LIST or HASH"));
    };
    // MySQL writes `RANGE COLUMNS (a)` / `LIST COLUMNS (a)`.
    let rest = strip_keyword(rest, "COLUMNS").unwrap_or(rest);
    let (inner, tail) = take_parenthesized(rest)
        .ok_or_else(|| Error::sql_parse("PARTITION BY needs a parenthesized key column list"))?;
    let mut columns = Vec::new();
    for item in split_top_level(inner) {
        let item = item.trim();
        if item.is_empty() {
            return Err(Error::sql_parse("empty partition key column"));
        }
        let name = if let Some(quoted) = item.strip_prefix('"') {
            match quoted.find('"') {
                Some(end) if quoted.get(end + 1..).is_some_and(|r| r.trim().is_empty()) => {
                    quoted.get(..end).unwrap_or_default().to_string()
                }
                _ => {
                    return Err(unsupported(format!(
                        "partition key item \"{item}\" (only plain column names can be partition keys)"
                    )))
                }
            }
        } else if item.bytes().all(is_ident_byte) {
            item.to_lowercase()
        } else if let Some((column, opclass)) = item
            .split_once(char::is_whitespace)
            .filter(|(c, o)| c.bytes().all(is_ident_byte) && o.trim().bytes().all(is_ident_byte))
            .filter(|(_, o)| !o.trim().eq_ignore_ascii_case("COLLATE"))
        {
            // `column opclass`: the operator class is accepted and has no
            // effect (keys compare by their type's order, hash keys by
            // `partition_hash`).
            let _ = opclass;
            column.to_lowercase()
        } else {
            return Err(unsupported(format!(
                "partition key item \"{item}\" (expressions, collations and operator classes in a partition key)"
            )));
        };
        columns.push(name);
    }
    if columns.is_empty() {
        return Err(Error::sql_parse("PARTITION BY needs at least one key column"));
    }
    if strategy == PartitionStrategy::List && columns.len() != 1 {
        return Err(Error::query_execution(
            "cannot use \"list\" partition strategy with more than one column",
        ));
    }
    let tail = tail.trim_start();
    let mysql_style = tail.starts_with('(')
        || strip_keyword(tail, "PARTITIONS").is_some()
        || strip_keyword(tail, "SUBPARTITION").is_some();
    Ok(PartitionByClause {
        strategy,
        columns,
        mysql_style,
    })
}

/// One literal of a bound, before it is typed.
#[derive(Debug, Clone, PartialEq)]
enum BoundToken {
    MinValue,
    MaxValue,
    Null,
    Bool(bool),
    Number(String),
    Text(String),
}

fn parse_bound_token(raw: &str) -> Result<BoundToken> {
    let mut text = raw.trim();
    // `'2024-01-01'::date` and `DATE '2024-01-01'`: the column types the value.
    if let Some(pos) = find_cast(text) {
        text = text.get(..pos).unwrap_or(text).trim();
    }
    while text.starts_with('(') && text.ends_with(')') && text.len() >= 2 {
        text = text.get(1..text.len() - 1).unwrap_or(text).trim();
    }
    if text.eq_ignore_ascii_case("MINVALUE") {
        return Ok(BoundToken::MinValue);
    }
    if text.eq_ignore_ascii_case("MAXVALUE") {
        return Ok(BoundToken::MaxValue);
    }
    if text.eq_ignore_ascii_case("NULL") {
        return Ok(BoundToken::Null);
    }
    if text.eq_ignore_ascii_case("TRUE") {
        return Ok(BoundToken::Bool(true));
    }
    if text.eq_ignore_ascii_case("FALSE") {
        return Ok(BoundToken::Bool(false));
    }
    if let Some(start) = text.find('\'') {
        let prefix = text.get(..start).unwrap_or_default().trim();
        let prefix_ok = prefix.is_empty() || prefix.eq_ignore_ascii_case("E") || prefix.bytes().all(is_ident_byte);
        let body = text.get(start + 1..).unwrap_or_default();
        if prefix_ok && body.ends_with('\'') {
            let inner = body.get(..body.len() - 1).unwrap_or_default();
            return Ok(BoundToken::Text(inner.replace("''", "'")));
        }
    }
    let numeric = text.strip_prefix('+').unwrap_or(text);
    let digits = numeric.strip_prefix('-').unwrap_or(numeric);
    if !digits.is_empty()
        && digits
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b'.' || b == b'e' || b == b'E' || b == b'-' || b == b'+')
        && digits.bytes().any(|b| b.is_ascii_digit())
    {
        return Ok(BoundToken::Number(numeric.to_string()));
    }
    Err(unsupported(format!(
        "partition bound value \"{}\" (a bound value must be a literal)",
        raw.trim()
    )))
}

/// Offset of a top-level `::` cast in a literal.
fn find_cast(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut in_quote = false;
    let mut i = 0usize;
    while i + 1 < bytes.len() {
        match bytes.get(i) {
            Some(b'\'') => in_quote = !in_quote,
            Some(b':') if !in_quote && bytes.get(i + 1) == Some(&b':') => return Some(i),
            _ => {}
        }
        i += 1;
    }
    None
}

fn type_token(token: &BoundToken, data_type: &DataType, column: &str) -> Result<KeyDatum> {
    let value = match token {
        BoundToken::Null => return Ok(KeyDatum::Null),
        BoundToken::Bool(b) => Value::Boolean(*b),
        BoundToken::Number(n) => match n.parse::<i64>() {
            Ok(i) => Value::Int8(i),
            Err(_) => Value::Numeric(n.clone()),
        },
        BoundToken::Text(s) => Value::String(s.clone()),
        BoundToken::MinValue | BoundToken::MaxValue => {
            return Err(Error::sql_parse(
                "MINVALUE and MAXVALUE are only valid in a range bound",
            ))
        }
    };
    KeyDatum::from_value(&value, data_type).map_err(|e| {
        Error::type_conversion(format!(
            "partition bound value for column \"{column}\" is not a valid {data_type}: {e}"
        ))
    })
}

fn parse_range_end(inner: &str, key: &PartitionKey, key_types: &[DataType]) -> Result<Vec<RangeDatum>> {
    let items = split_top_level(inner);
    if items.len() != key.columns.len() {
        return Err(Error::query_execution(format!(
            "{} a range bound must have one value per partition key column ({} given, {} needed)",
            INVALID_BOUND_MARKER,
            items.len(),
            key.columns.len()
        )));
    }
    let mut out = Vec::with_capacity(items.len());
    for ((item, data_type), column) in items.iter().zip(key_types.iter()).zip(key.columns.iter()) {
        out.push(match parse_bound_token(item)? {
            BoundToken::MinValue => RangeDatum::MinValue,
            BoundToken::MaxValue => RangeDatum::MaxValue,
            BoundToken::Null => {
                return Err(invalid_bound("a range bound cannot contain NULL"));
            }
            token => RangeDatum::Value(type_token(&token, data_type, column)?),
        });
    }
    Ok(out)
}

/// True when `tail`, the text after a bound, is nothing but what a `CREATE
/// TABLE` may still say there: an access method (`USING m`), storage
/// parameters (`WITH (…)`) and a tablespace (`TABLESPACE t`). They are
/// accepted and have no effect, as on any other table.
fn only_table_options(tail: &str) -> bool {
    fn skip_word(text: &str) -> Option<&str> {
        let text = text.trim_start();
        let end = text.find(char::is_whitespace).unwrap_or(text.len());
        if end == 0 {
            return None;
        }
        text.get(end..)
    }
    let mut rest = tail.trim();
    if let Some(after) = strip_keyword(rest, "USING") {
        match skip_word(after) {
            Some(after) => rest = after.trim(),
            None => return false,
        }
    }
    if let Some(after) = strip_keyword(rest, "WITH") {
        match take_parenthesized(after) {
            Some((_, after)) => rest = after.trim(),
            None => return false,
        }
    }
    if let Some(after) = strip_keyword(rest, "TABLESPACE") {
        match skip_word(after) {
            Some(after) => rest = after.trim(),
            None => return false,
        }
    }
    rest.is_empty()
}

/// Parse and type the bound text of a partition (`FOR VALUES …` or `DEFAULT`)
/// against its parent's key. Checks what depends on the bound alone: its kind
/// matches the strategy, an IN list is not empty, MODULUS and REMAINDER are
/// both there with remainder below modulus, a range is not empty.
pub fn parse_bound(text: &str, key: &PartitionKey, key_types: &[DataType]) -> Result<PartitionBound> {
    let text = text.trim().trim_end_matches(';').trim();
    if strip_keyword(text, "DEFAULT").is_some_and(|rest| rest.trim().is_empty()) {
        return Ok(PartitionBound::Default);
    }
    let rest = strip_keyword(text, "FOR")
        .and_then(|r| strip_keyword(r, "VALUES"))
        .ok_or_else(|| Error::sql_parse("a partition bound is FOR VALUES … or DEFAULT"))?;
    let strategy_mismatch = |kind: &str| {
        Error::query_execution(format!(
            "{} a {} bound cannot be used with the {} partitioning strategy",
            INVALID_BOUND_MARKER,
            kind,
            key.strategy.keyword().to_lowercase()
        ))
    };
    if let Some(after_from) = strip_keyword(rest, "FROM") {
        if key.strategy != PartitionStrategy::Range {
            return Err(strategy_mismatch("range"));
        }
        let (from_inner, after) =
            take_parenthesized(after_from).ok_or_else(|| Error::sql_parse("FROM needs a parenthesized value list"))?;
        let after_to =
            strip_keyword(after, "TO").ok_or_else(|| Error::sql_parse("a range bound is FROM (…) TO (…)"))?;
        let (to_inner, tail) =
            take_parenthesized(after_to).ok_or_else(|| Error::sql_parse("TO needs a parenthesized value list"))?;
        if !only_table_options(tail) {
            return Err(Error::sql_parse(format!(
                "unexpected text after the partition bound: {}",
                tail.trim()
            )));
        }
        let from = parse_range_end(from_inner, key, key_types)?;
        let to = parse_range_end(to_inner, key, key_types)?;
        if cmp_range_ends(&from, &to) != Ordering::Less {
            return Err(invalid_bound(
                "empty range bound specified for the partition (the lower bound must be below the upper bound)",
            ));
        }
        return Ok(PartitionBound::Range { from, to });
    }
    if let Some(after_in) = strip_keyword(rest, "IN") {
        if key.strategy != PartitionStrategy::List {
            return Err(strategy_mismatch("list"));
        }
        let (inner, tail) =
            take_parenthesized(after_in).ok_or_else(|| Error::sql_parse("IN needs a parenthesized value list"))?;
        if !only_table_options(tail) {
            return Err(Error::sql_parse(format!(
                "unexpected text after the partition bound: {}",
                tail.trim()
            )));
        }
        let items = split_top_level(inner);
        if items.is_empty() || items.iter().all(|i| i.trim().is_empty()) {
            return Err(Error::sql_parse("an empty FOR VALUES IN list is not allowed"));
        }
        let data_type = key_types
            .first()
            .ok_or_else(|| Error::internal("list key without a column"))?;
        let column = key.columns.first().map(String::as_str).unwrap_or_default();
        let mut values: Vec<KeyDatum> = Vec::with_capacity(items.len());
        for item in &items {
            let token = parse_bound_token(item)?;
            let datum = type_token(&token, data_type, column)?;
            if !values.iter().any(|v| v.total_cmp(&datum) == Ordering::Equal) {
                values.push(datum);
            }
        }
        return Ok(PartitionBound::List(values));
    }
    if let Some(after_with) = strip_keyword(rest, "WITH") {
        if key.strategy != PartitionStrategy::Hash {
            return Err(strategy_mismatch("hash"));
        }
        let (inner, tail) =
            take_parenthesized(after_with).ok_or_else(|| Error::sql_parse("WITH needs (MODULUS m, REMAINDER r)"))?;
        if !only_table_options(tail) {
            return Err(Error::sql_parse(format!(
                "unexpected text after the partition bound: {}",
                tail.trim()
            )));
        }
        let mut modulus: Option<u64> = None;
        let mut remainder: Option<u64> = None;
        for item in split_top_level(inner) {
            let (slot, value) = if let Some(v) = strip_keyword(&item, "MODULUS") {
                (&mut modulus, v)
            } else if let Some(v) = strip_keyword(&item, "REMAINDER") {
                (&mut remainder, v)
            } else {
                return Err(Error::sql_parse(format!(
                    "unrecognized hash partition bound specification \"{item}\""
                )));
            };
            let parsed = value.trim().parse::<i64>().map_err(|_| {
                Error::sql_parse(format!(
                    "hash partition bound value \"{}\" is not an integer",
                    value.trim()
                ))
            })?;
            let parsed = u64::try_from(parsed)
                .map_err(|_| invalid_bound("modulus and remainder of a hash partition must not be negative"))?;
            *slot = Some(parsed);
        }
        let (Some(modulus), Some(remainder)) = (modulus, remainder) else {
            return Err(Error::sql_parse(
                "a hash partition bound needs both MODULUS and REMAINDER",
            ));
        };
        if modulus == 0 {
            return Err(invalid_bound(
                "modulus for hash partition must be an integer value greater than zero",
            ));
        }
        if remainder >= modulus {
            return Err(invalid_bound("remainder for hash partition must be less than modulus"));
        }
        return Ok(PartitionBound::Hash { modulus, remainder });
    }
    Err(Error::sql_parse(
        "a partition bound is FOR VALUES FROM (…) TO (…), FOR VALUES IN (…), FOR VALUES WITH (…) or DEFAULT",
    ))
}

fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

/// Do two bounds of one partitioned table accept a common key? (Neither is
/// DEFAULT.)
fn bounds_overlap(a: &PartitionBound, b: &PartitionBound) -> bool {
    match (a, b) {
        (PartitionBound::Range { from: f1, to: t1 }, PartitionBound::Range { from: f2, to: t2 }) => {
            cmp_range_ends(f1, t2) == Ordering::Less && cmp_range_ends(f2, t1) == Ordering::Less
        }
        (PartitionBound::List(x), PartitionBound::List(y)) => {
            x.iter().any(|v| y.iter().any(|w| v.total_cmp(w) == Ordering::Equal))
        }
        (
            PartitionBound::Hash {
                modulus: m1,
                remainder: r1,
            },
            PartitionBound::Hash {
                modulus: m2,
                remainder: r2,
            },
        ) => {
            let g = gcd(*m1, *m2);
            g != 0 && r1 % g == r2 % g
        }
        _ => false,
    }
}

/// Refuse `bound` for a new partition `name` when it collides with one of the
/// `existing` partitions: a second DEFAULT, or a bound that overlaps another.
pub fn validate_new_bound<'a>(
    name: &str,
    bound: &PartitionBound,
    existing: impl Iterator<Item = (&'a str, &'a PartitionBound)>,
) -> Result<()> {
    for (other_name, other) in existing {
        if other_name == name {
            continue;
        }
        if bound.is_default() {
            if other.is_default() {
                return Err(invalid_bound(format!(
                    "partition \"{name}\" conflicts with existing default partition \"{other_name}\""
                )));
            }
            continue;
        }
        if bounds_overlap(bound, other) {
            return Err(Error::query_execution(format!(
                "partition \"{name}\" {WOULD_OVERLAP} \"{other_name}\""
            )));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Routing
// ---------------------------------------------------------------------------

/// Index of the partition a row with `key` belongs to: the one whose bound
/// contains it, else the DEFAULT partition, else `None`.
pub fn route<'a>(bounds: impl Iterator<Item = &'a PartitionBound>, key: &[KeyDatum]) -> Option<usize> {
    let mut default = None;
    for (index, bound) in bounds.enumerate() {
        if bound.is_default() {
            default = Some(index);
        } else if bound.contains(key) {
            return Some(index);
        }
    }
    default
}

/// `(a, b) = (1, 'x')`: the key of a row, for an error's detail.
pub fn describe_key(columns: &[String], key: &[KeyDatum]) -> String {
    format!(
        "({}) = ({})",
        columns.join(", "),
        key.iter()
            .map(|k| match k {
                KeyDatum::Text(s) => s.clone(),
                other => other.to_sql().trim_matches('\'').to_string(),
            })
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// The error of a row no partition accepts (SQLSTATE 23514).
pub fn no_partition_error(table: &str, columns: &[String], key: &[KeyDatum]) -> Error {
    Error::constraint_violation(format!(
        "{NO_PARTITION_FOUND} \"{table}\" found for row. DETAIL: Partition key of the failing row contains {}.",
        describe_key(columns, key)
    ))
}

/// The error of a row written to a partition whose bound excludes it
/// (SQLSTATE 23514).
pub fn partition_constraint_error(table: &str) -> Error {
    Error::constraint_violation(format!(
        "new row for relation \"{table}\" {VIOLATES_PARTITION_CONSTRAINT}"
    ))
}

// ---------------------------------------------------------------------------
// Pruning
// ---------------------------------------------------------------------------

/// What a predicate says about one key column.
#[derive(Debug, Clone, Default)]
struct ColumnRestriction {
    /// The column equals one of these (from `=` and `IN`); `None`: unrestricted.
    points: Option<Vec<KeyDatum>>,
    /// Lower limit and whether it is inclusive.
    lower: Option<(KeyDatum, bool)>,
    /// Upper limit and whether it is inclusive.
    upper: Option<(KeyDatum, bool)>,
    /// `IS NULL`.
    is_null: bool,
    /// The conjuncts contradict each other: no row passes.
    never: bool,
}

impl ColumnRestriction {
    fn add_points(&mut self, new: Vec<KeyDatum>) {
        self.points = Some(match self.points.take() {
            None => new,
            Some(old) => old
                .into_iter()
                .filter(|o| new.iter().any(|n| n.total_cmp(o) == Ordering::Equal))
                .collect(),
        });
    }

    fn add_lower(&mut self, datum: KeyDatum, inclusive: bool) {
        let replace = match &self.lower {
            None => true,
            Some((cur, cur_inc)) => match datum.total_cmp(cur) {
                Ordering::Greater => true,
                Ordering::Equal => *cur_inc && !inclusive,
                Ordering::Less => false,
            },
        };
        if replace {
            self.lower = Some((datum, inclusive));
        }
    }

    fn add_upper(&mut self, datum: KeyDatum, inclusive: bool) {
        let replace = match &self.upper {
            None => true,
            Some((cur, cur_inc)) => match datum.total_cmp(cur) {
                Ordering::Less => true,
                Ordering::Equal => *cur_inc && !inclusive,
                Ordering::Greater => false,
            },
        };
        if replace {
            self.upper = Some((datum, inclusive));
        }
    }

    fn admits(&self, datum: &KeyDatum) -> bool {
        if self.never {
            return false;
        }
        if matches!(datum, KeyDatum::Null) {
            return self.is_null && self.points.is_none() && self.lower.is_none() && self.upper.is_none();
        }
        if self.is_null {
            return false;
        }
        if let Some((lower, inclusive)) = &self.lower {
            match datum.total_cmp(lower) {
                Ordering::Less => return false,
                Ordering::Equal if !inclusive => return false,
                _ => {}
            }
        }
        if let Some((upper, inclusive)) = &self.upper {
            match datum.total_cmp(upper) {
                Ordering::Greater => return false,
                Ordering::Equal if !inclusive => return false,
                _ => {}
            }
        }
        match &self.points {
            Some(points) => points.iter().any(|p| p.total_cmp(datum) == Ordering::Equal),
            None => true,
        }
    }

    /// The finite set of values the column can take, when the predicate pins it.
    fn candidates(&self) -> Option<Vec<KeyDatum>> {
        if self.never {
            return Some(Vec::new());
        }
        if self.is_null {
            return Some(
                if self.points.is_none() && self.lower.is_none() && self.upper.is_none() {
                    vec![KeyDatum::Null]
                } else {
                    Vec::new()
                },
            );
        }
        self.points
            .as_ref()
            .map(|points| points.iter().filter(|p| self.admits(p)).cloned().collect())
    }

    fn is_unrestricted(&self) -> bool {
        !self.never && !self.is_null && self.points.is_none() && self.lower.is_none() && self.upper.is_none()
    }
}

/// The value of an expression that reads no row: a literal, a bound
/// parameter, a cast or a sign applied to one.
fn constant_value(expr: &LogicalExpr, params: &[Value]) -> Option<Value> {
    match expr {
        LogicalExpr::Literal(v) => Some(v.clone()),
        LogicalExpr::Parameter { index } => params.get(index.checked_sub(1)?).cloned(),
        LogicalExpr::Cast { expr, data_type } => {
            let inner = constant_value(expr, params)?;
            let evaluator = super::Evaluator::new(std::sync::Arc::new(crate::Schema { columns: vec![] }));
            evaluator.cast_value(inner, data_type).ok()
        }
        LogicalExpr::UnaryExpr {
            op: UnaryOperator::Minus,
            expr,
        } => match constant_value(expr, params)? {
            Value::Int2(i) => i.checked_neg().map(Value::Int2),
            Value::Int4(i) => i.checked_neg().map(Value::Int4),
            Value::Int8(i) => i.checked_neg().map(Value::Int8),
            Value::Float4(f) => Some(Value::Float4(-f)),
            Value::Float8(f) => Some(Value::Float8(-f)),
            _ => None,
        },
        LogicalExpr::UnaryExpr {
            op: UnaryOperator::Plus,
            expr,
        } => constant_value(expr, params),
        _ => None,
    }
}

/// Which relation names a qualified column reference may carry to count as a
/// reference to the partitioned table.
#[derive(Debug, Clone, Default)]
pub struct RelationNames {
    names: Vec<String>,
}

impl RelationNames {
    /// The names a reference to the relation can be qualified with.
    pub fn new(names: impl IntoIterator<Item = String>) -> Self {
        Self {
            names: names.into_iter().collect(),
        }
    }

    fn accepts(&self, qualifier: Option<&String>) -> bool {
        match qualifier {
            None => true,
            Some(q) => self.names.iter().any(|n| n.eq_ignore_ascii_case(q)),
        }
    }
}

fn key_column_index(expr: &LogicalExpr, key: &PartitionKey, names: &RelationNames) -> Option<usize> {
    match expr {
        LogicalExpr::Column { table, name } if names.accepts(table.as_ref()) => {
            key.columns.iter().position(|c| c.eq_ignore_ascii_case(name))
        }
        _ => None,
    }
}

fn collect_conjunct(
    expr: &LogicalExpr,
    key: &PartitionKey,
    key_types: &[DataType],
    names: &RelationNames,
    params: &[Value],
    out: &mut [ColumnRestriction],
) {
    match expr {
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            collect_conjunct(left, key, key_types, names, params, out);
            collect_conjunct(right, key, key_types, names, params, out);
        }
        LogicalExpr::BinaryExpr { left, op, right } => {
            let (index, constant, flipped) =
                match (key_column_index(left, key, names), key_column_index(right, key, names)) {
                    (Some(i), None) => (i, constant_value(right, params), false),
                    (None, Some(i)) => (i, constant_value(left, params), true),
                    _ => return,
                };
            let (Some(value), Some(data_type), Some(slot)) = (constant, key_types.get(index), out.get_mut(index))
            else {
                return;
            };
            let comparison = matches!(
                op,
                BinaryOperator::Eq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
            );
            if !comparison {
                return;
            }
            if matches!(value, Value::Null) {
                // A comparison with NULL is never true.
                slot.never = true;
                return;
            }
            let Some(datum) = KeyDatum::for_predicate(&value, data_type) else {
                return;
            };
            match (op, flipped) {
                (BinaryOperator::Eq, _) => slot.add_points(vec![datum]),
                (BinaryOperator::Lt, false) | (BinaryOperator::Gt, true) => slot.add_upper(datum, false),
                (BinaryOperator::LtEq, false) | (BinaryOperator::GtEq, true) => slot.add_upper(datum, true),
                (BinaryOperator::Gt, false) | (BinaryOperator::Lt, true) => slot.add_lower(datum, false),
                (BinaryOperator::GtEq, false) | (BinaryOperator::LtEq, true) => slot.add_lower(datum, true),
                _ => {}
            }
        }
        LogicalExpr::InList {
            expr,
            list,
            negated: false,
        } => {
            let Some(index) = key_column_index(expr, key, names) else {
                return;
            };
            let (Some(data_type), Some(slot)) = (key_types.get(index), out.get_mut(index)) else {
                return;
            };
            let mut points = Vec::with_capacity(list.len());
            for item in list {
                match constant_value(item, params) {
                    // `k IN (.., NULL)`: the NULL item matches no row.
                    Some(Value::Null) => {}
                    Some(value) => match KeyDatum::for_predicate(&value, data_type) {
                        Some(datum) => points.push(datum),
                        None => return,
                    },
                    None => return,
                }
            }
            slot.add_points(points);
        }
        LogicalExpr::InSet {
            expr,
            values,
            negated: false,
        } => {
            let Some(index) = key_column_index(expr, key, names) else {
                return;
            };
            let (Some(data_type), Some(slot)) = (key_types.get(index), out.get_mut(index)) else {
                return;
            };
            let mut points = Vec::with_capacity(values.len());
            for value in values {
                if matches!(value, Value::Null) {
                    continue;
                }
                match KeyDatum::for_predicate(value, data_type) {
                    Some(datum) => points.push(datum),
                    None => return,
                }
            }
            slot.add_points(points);
        }
        LogicalExpr::Between {
            expr,
            low,
            high,
            negated: false,
        } => {
            let Some(index) = key_column_index(expr, key, names) else {
                return;
            };
            let (Some(data_type), Some(slot)) = (key_types.get(index), out.get_mut(index)) else {
                return;
            };
            if let Some(datum) = constant_value(low, params).and_then(|v| KeyDatum::for_predicate(&v, data_type)) {
                slot.add_lower(datum, true);
            }
            if let Some(datum) = constant_value(high, params).and_then(|v| KeyDatum::for_predicate(&v, data_type)) {
                slot.add_upper(datum, true);
            }
        }
        LogicalExpr::IsNull { expr, is_null: true } => {
            if let Some(slot) = key_column_index(expr, key, names).and_then(|i| out.get_mut(i)) {
                slot.is_null = true;
            }
        }
        _ => {}
    }
}

/// Which partitions can hold a row that passes every one of `predicates`:
/// one flag per bound, in order. A predicate this cannot read keeps every
/// partition; the answer never drops a partition that could hold a match.
pub fn prune(
    key: &PartitionKey,
    key_types: &[DataType],
    bounds: &[&PartitionBound],
    predicates: &[&LogicalExpr],
    names: &RelationNames,
    params: &[Value],
) -> Vec<bool> {
    let mut restrictions = vec![ColumnRestriction::default(); key.columns.len()];
    for predicate in predicates {
        collect_conjunct(predicate, key, key_types, names, params, &mut restrictions);
    }
    if restrictions.iter().all(ColumnRestriction::is_unrestricted) {
        return vec![true; bounds.len()];
    }
    if restrictions.iter().any(|r| r.never) {
        return vec![false; bounds.len()];
    }

    // Every key column pinned to a small set of values: route each candidate
    // key. Exact for every strategy and for the DEFAULT partition.
    let candidate_sets: Option<Vec<Vec<KeyDatum>>> = restrictions.iter().map(ColumnRestriction::candidates).collect();
    if let Some(sets) = candidate_sets {
        let combinations = sets.iter().map(Vec::len).try_fold(1usize, |acc, n| acc.checked_mul(n));
        if combinations.is_some_and(|n| n <= 256) {
            let mut keep = vec![false; bounds.len()];
            let mut keys: Vec<Vec<KeyDatum>> = vec![Vec::new()];
            for set in &sets {
                let mut next = Vec::with_capacity(keys.len() * set.len());
                for prefix in &keys {
                    for value in set {
                        let mut k = prefix.clone();
                        k.push(value.clone());
                        next.push(k);
                    }
                }
                keys = next;
            }
            for k in &keys {
                if let Some(slot) = route(bounds.iter().copied(), k).and_then(|i| keep.get_mut(i)) {
                    *slot = true;
                }
            }
            return keep;
        }
    }

    let Some(first) = restrictions.first() else {
        return vec![true; bounds.len()];
    };
    bounds
        .iter()
        .map(|bound| match bound {
            PartitionBound::Default | PartitionBound::Hash { .. } => true,
            PartitionBound::List(values) => values.iter().any(|v| first.admits(v)),
            PartitionBound::Range { from, to } => {
                range_may_match(first, from.first(), to.first(), key.columns.len() == 1)
            }
        })
        .collect()
}

/// Can a range partition whose first key column runs from `from` to `to` hold
/// a value the restriction admits? With a multi-column key the first column of
/// the upper end is itself reachable, so the upper end counts as inclusive.
fn range_may_match(
    restriction: &ColumnRestriction,
    from: Option<&RangeDatum>,
    to: Option<&RangeDatum>,
    single_column: bool,
) -> bool {
    if restriction.is_null {
        return false;
    }
    let below_upper = |datum: &KeyDatum| match to {
        Some(RangeDatum::Value(t)) => match datum.total_cmp(t) {
            Ordering::Less => true,
            Ordering::Equal => !single_column,
            Ordering::Greater => false,
        },
        Some(RangeDatum::MinValue) => false,
        _ => true,
    };
    let at_or_above_lower = |datum: &KeyDatum| match from {
        Some(RangeDatum::Value(f)) => datum.total_cmp(f) != Ordering::Less,
        Some(RangeDatum::MaxValue) => false,
        _ => true,
    };
    if let Some(points) = &restriction.points {
        return points
            .iter()
            .any(|p| restriction.admits(p) && below_upper(p) && at_or_above_lower(p));
    }
    // The restriction is an interval: it must reach into [from, to).
    if let Some((lower, _)) = &restriction.lower {
        if !below_upper(lower) {
            return false;
        }
    }
    if let Some((upper, inclusive)) = &restriction.upper {
        match from {
            Some(RangeDatum::Value(f)) => match upper.total_cmp(f) {
                Ordering::Less => return false,
                Ordering::Equal if !inclusive => return false,
                _ => {}
            },
            Some(RangeDatum::MaxValue) => return false,
            _ => {}
        }
    }
    true
}

// ---------------------------------------------------------------------------
// The implicit constraints
// ---------------------------------------------------------------------------

/// The expression of a partition's implicit bound constraint:
/// `heliosdb_partition_check('<partition>', '<col>', col, …)` over every key
/// column of every level above the partition.
pub fn bound_check_expr(partition: &str, key_columns: &[String]) -> LogicalExpr {
    let mut args = vec![LogicalExpr::Literal(Value::String(partition.to_string()))];
    for column in key_columns {
        args.push(LogicalExpr::Literal(Value::String(column.clone())));
        args.push(LogicalExpr::Column {
            table: None,
            name: column.clone(),
        });
    }
    LogicalExpr::ScalarFunction {
        fun: CHECK_FUNCTION.to_string(),
        args,
    }
}

/// The partition name inside a bound constraint built by [`bound_check_expr`],
/// replaced by `new_name`: for `ALTER TABLE … RENAME`.
pub fn rename_in_bound_check(expression_json: &str, new_name: &str) -> Option<String> {
    let mut expr: LogicalExpr = serde_json::from_str(expression_json).ok()?;
    match &mut expr {
        LogicalExpr::ScalarFunction { fun, args } if fun == CHECK_FUNCTION => {
            let first = args.first_mut()?;
            *first = LogicalExpr::Literal(Value::String(new_name.to_string()));
        }
        _ => return None,
    }
    serde_json::to_string(&expr).ok()
}

/// The body of [`CHECK_FUNCTION`]: does the row whose key columns are given
/// belong in the partition named by the first argument? Answers `true`, or
/// fails with the partition-constraint error (23514). A table that is no
/// longer a partition passes. Without the statement's engine the check cannot
/// be made, and the row is refused rather than accepted unchecked.
pub fn eval_partition_check(args: &[Value]) -> Result<Value> {
    let Some(Value::String(partition)) = args.first() else {
        return Err(Error::internal(
            "heliosdb_partition_check: the first argument is the partition name",
        ));
    };
    let engine = super::sequences::current_engine().ok_or_else(|| {
        Error::query_execution(format!(
            "cannot verify the partition constraint of \"{partition}\" outside a statement"
        ))
    })?;
    let mut named: Vec<(&str, &Value)> = Vec::new();
    let mut rest = args.iter().skip(1);
    while let (Some(name), Some(value)) = (rest.next(), rest.next()) {
        if let Value::String(name) = name {
            named.push((name.as_str(), value));
        }
    }
    let value_of = |column: &str| {
        named
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(column))
            .map(|(_, v)| (*v).clone())
    };
    if row_belongs_in(&engine, partition, value_of)? {
        Ok(Value::Boolean(true))
    } else {
        Err(partition_constraint_error(partition))
    }
}

/// Does a row belong in `partition` under the partitioning `engine` has now:
/// does every level above it route the row's key to the level below? True
/// for a table that is not a partition. `value_of` gives the row's value of a
/// column; a key column it does not give is an error.
pub fn row_belongs_in(
    engine: &crate::storage::StorageEngine,
    partition: &str,
    value_of: impl Fn(&str) -> Option<Value>,
) -> Result<bool> {
    let mut child = partition.to_string();
    // Each level above the partition must route the row to the level below.
    for _ in 0..64 {
        let Some(parent) = crate::storage::partition_catalog::parent_of(engine, &child)? else {
            return Ok(true);
        };
        let Some(table) = crate::storage::partition_catalog::partitioned_table(engine, &parent)? else {
            return Ok(true);
        };
        let mut key = Vec::with_capacity(table.key.columns.len());
        for (column, data_type) in table.key.columns.iter().zip(table.key_types.iter()) {
            let value = value_of(column).ok_or_else(|| {
                Error::query_execution(format!(
                    "cannot verify the partition constraint of \"{partition}\": key column \"{column}\" is not \
                     part of its constraint"
                ))
            })?;
            key.push(KeyDatum::from_value(&value, data_type)?);
        }
        let target = route(table.partitions.iter().map(|p| &p.bound), &key).and_then(|i| table.partitions.get(i));
        if target.map(|p| p.name.as_str()) != Some(child.as_str()) {
            return Ok(false);
        }
        child = parent;
    }
    Err(Error::internal("partition hierarchy is deeper than 64 levels"))
}

/// Resolve a `pg_class.oid` integer or regclass/table name string into a catalog table key.
fn resolve_regclass_table_name(engine: &crate::storage::StorageEngine, arg: Option<&Value>) -> Option<String> {
    match arg {
        Some(Value::Int2(i)) => super::phase3::system_views::pg_table_name_for_oid(engine, i64::from(*i)),
        Some(Value::Int4(i)) => super::phase3::system_views::pg_table_name_for_oid(engine, i64::from(*i)),
        Some(Value::Int8(i)) => super::phase3::system_views::pg_table_name_for_oid(engine, *i),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            match trimmed.parse::<i64>() {
                Ok(oid) => super::phase3::system_views::pg_table_name_for_oid(engine, oid),
                Err(_) => {
                    let clean = trimmed.trim_matches('"');
                    if let Some((_s, tbl)) = clean.split_once('.') {
                        let candidate = format!("{}.{}", _s.trim_matches('"'), tbl.trim_matches('"'));
                        if engine.catalog().table_exists(&candidate).unwrap_or(false) {
                            return Some(candidate);
                        }
                        return Some(tbl.trim_matches('"').to_string());
                    }
                    Some(clean.to_string())
                }
            }
        }
        _ => None,
    }
}

/// The body of `pg_get_partkeydef(oid)`: the partition key definition of the
/// partitioned table with that `pg_class.oid` (or that name), else NULL.
pub fn eval_partkeydef(arg: Option<&Value>) -> Result<Value> {
    let Some(engine) = super::sequences::current_engine() else {
        return Ok(Value::Null);
    };
    let Some(table) = resolve_regclass_table_name(&engine, arg) else {
        return Ok(Value::Null);
    };
    Ok(match crate::storage::partition_catalog::key_record(&engine, &table)? {
        Some(record) => Value::String(record.key.definition()),
        None => Value::Null,
    })
}

/// The body of `pg_partition_root(regclass)`: returns the OID of the top-most
/// partitioned ancestor table, or the input table's OID if it is not a partition.
pub fn eval_partition_root(arg: Option<&Value>) -> Result<Value> {
    let Some(engine) = super::sequences::current_engine() else {
        return Ok(Value::Null);
    };
    let Some(mut current) = resolve_regclass_table_name(&engine, arg) else {
        return Ok(Value::Null);
    };
    if !engine.catalog().table_exists(&current).unwrap_or(false) {
        return Ok(Value::Null);
    }
    for _ in 0..64 {
        match crate::storage::partition_catalog::parent_of(&engine, &current)? {
            Some(parent) => current = parent,
            None => break,
        }
    }
    let oids = super::dict::oid::DictOids::load(&engine, super::dict::oid::OidScope::Tables)?;
    Ok(oids.table(&current).map_or(Value::Null, Value::Int4))
}

/// Format the partition constraint expression text of `child` for
/// `pg_get_partition_constraintdef(oid)`, including ancestor bounds.
pub fn format_partition_constraintdef(
    engine: &crate::storage::StorageEngine,
    child: &str,
) -> Result<Option<String>> {
    let mut parts = Vec::new();
    let mut current = child.to_string();
    for _ in 0..64 {
        let Some(parent) = crate::storage::partition_catalog::parent_of(engine, &current)? else {
            break;
        };
        let Some(bound) = crate::storage::partition_catalog::bound_text(engine, &current)? else {
            break;
        };
        let key_def = crate::storage::partition_catalog::key_record(engine, &parent)?
            .map(|r| r.key.definition())
            .unwrap_or_default();
        parts.push(if key_def.is_empty() {
            bound
        } else {
            format!("{key_def} {bound}")
        });
        current = parent;
    }
    if parts.is_empty() {
        return Ok(None);
    }
    parts.reverse();
    Ok(Some(parts.join(" AND ")))
}

/// The body of `pg_get_partition_constraintdef(oid)`.
pub fn eval_partition_constraintdef(arg: Option<&Value>) -> Result<Value> {
    let Some(engine) = super::sequences::current_engine() else {
        return Ok(Value::Null);
    };
    let Some(table) = resolve_regclass_table_name(&engine, arg) else {
        return Ok(Value::Null);
    };
    Ok(format_partition_constraintdef(&engine, &table)?.map_or(Value::Null, Value::String))
}

/// Rows for `pg_partition_tree(regclass)`: `(relid, parentrelid, isleaf, level)`.
pub fn partition_tree_rows(
    engine: &crate::storage::StorageEngine,
    arg: Option<&Value>,
) -> Result<Vec<Tuple>> {
    let Some(root) = resolve_regclass_table_name(engine, arg) else {
        return Ok(Vec::new());
    };
    if !engine.catalog().table_exists(&root).unwrap_or(false) {
        return Ok(Vec::new());
    }
    let oids = super::dict::oid::DictOids::load(engine, super::dict::oid::OidScope::Tables)?;
    let mut rows = Vec::new();
    let mut stack: Vec<(String, Option<String>, i32)> = vec![(root, None, 0)];
    while let Some((name, parent, level)) = stack.pop() {
        if level > 64 {
            return Err(Error::internal("partition hierarchy is deeper than 64 levels"));
        }
        let Some(relid) = oids.table(&name) else {
            continue;
        };
        let parent_val = match parent.as_deref().and_then(|p| oids.table(p)) {
            Some(poid) => Value::Int4(poid),
            None => Value::Null,
        };
        let children = crate::storage::partition_catalog::partitioned_table(engine, &name)?
            .map(|t| t.partitions.iter().map(|p| p.name.clone()).collect::<Vec<_>>())
            .unwrap_or_default();
        let is_leaf = children.is_empty();
        rows.push(Tuple::new(vec![
            Value::Int4(relid),
            parent_val,
            Value::Boolean(is_leaf),
            Value::Int4(level),
        ]));
        for child in children.into_iter().rev() {
            stack.push((child, Some(name.clone()), level + 1));
        }
    }
    Ok(rows)
}

/// Rows for `pg_partition_ancestors(regclass)`: `(relid)` from the table up to the root.
pub fn partition_ancestors_rows(
    engine: &crate::storage::StorageEngine,
    arg: Option<&Value>,
) -> Result<Vec<Tuple>> {
    let Some(mut current) = resolve_regclass_table_name(engine, arg) else {
        return Ok(Vec::new());
    };
    if !engine.catalog().table_exists(&current).unwrap_or(false) {
        return Ok(Vec::new());
    }
    let oids = super::dict::oid::DictOids::load(engine, super::dict::oid::OidScope::Tables)?;
    let mut rows = Vec::new();
    for _ in 0..65 {
        if let Some(oid) = oids.table(&current) {
            rows.push(Tuple::new(vec![Value::Int4(oid)]));
        }
        match crate::storage::partition_catalog::parent_of(engine, &current)? {
            Some(parent) => current = parent,
            None => break,
        }
    }
    Ok(rows)
}

// ---------------------------------------------------------------------------
// FROM ONLY
// ---------------------------------------------------------------------------

/// The table hint that stands for `ONLY` after [`rewrite_from_only`].
pub const ONLY_HINT: &str = "__heliosdb_only";

/// True when a table reference carries the hint [`rewrite_from_only`] writes:
/// the table's own rows are read, not those of its partitions.
pub fn is_only_hint(hints: &[sqlparser::ast::Expr]) -> bool {
    hints
        .iter()
        .any(|hint| matches!(hint, sqlparser::ast::Expr::Identifier(ident) if ident.value == ONLY_HINT))
}

/// `… FROM ONLY t [[AS] alias] …` and `… JOIN ONLY t [[AS] alias] …` with the
/// `ONLY` taken out and the reference marked by a table hint the grammar
/// accepts, `t [[AS] alias] WITH (__heliosdb_only)`: the table keeps its name
/// in the statement, and the planner reads the hint ([`is_only_hint`]).
///
/// `None` when the statement has no such reference, or has one this does not
/// take: `DELETE FROM ONLY` (the hint would not reach a statement that
/// writes), `ONLY (t)`, `ONLY t *`, a table function, an alias with a column
/// list, `AS OF`. Those stay the syntax errors they are. Every other byte of
/// the statement is kept as written.
pub fn rewrite_from_only(sql: &str) -> Option<String> {
    use sqlparser::keywords::{Keyword, RESERVED_FOR_TABLE_ALIAS};
    use sqlparser::tokenizer::{Location, Token, Tokenizer};

    if !sql.as_bytes().windows(4).any(|w| w.eq_ignore_ascii_case(b"only")) {
        return None;
    }
    let dialect = sqlparser::dialect::PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .with_unescape(false)
        .tokenize_with_location()
        .ok()?;
    // Byte offset of a tokenizer location (1-based line, 1-based column in characters).
    let mut line_starts = vec![0usize];
    line_starts.extend(sql.match_indices('\n').map(|(at, _)| at + 1));
    let offset = |location: Location| -> Option<usize> {
        let line = usize::try_from(location.line).ok()?.checked_sub(1)?;
        let column = usize::try_from(location.column).ok()?.checked_sub(1)?;
        let start = *line_starts.get(line)?;
        let within: usize = sql.get(start..)?.chars().take(column).map(char::len_utf8).sum();
        Some(start + within)
    };
    let significant: Vec<&sqlparser::tokenizer::TokenWithSpan> = tokens
        .iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    let keyword_at = |index: usize| match significant.get(index).map(|t| &t.token) {
        Some(Token::Word(word)) if word.quote_style.is_none() => Some(word.keyword),
        _ => None,
    };
    // A word that can be a table name or an alias: quoted, or not reserved there.
    let name_at = |index: usize| match significant.get(index).map(|t| &t.token) {
        Some(Token::Word(word)) => word.quote_style.is_some() || !RESERVED_FOR_TABLE_ALIAS.contains(&word.keyword),
        _ => false,
    };

    // (start, end, replacement) in bytes of `sql`, in statement order.
    let mut edits: Vec<(usize, usize, &str)> = Vec::new();
    let mut at = 1usize;
    while at < significant.len() {
        let after_from_or_join = matches!(keyword_at(at - 1), Some(Keyword::FROM | Keyword::JOIN));
        if keyword_at(at) != Some(Keyword::ONLY) || !after_from_or_join {
            at += 1;
            continue;
        }
        if at >= 2 && keyword_at(at - 1) == Some(Keyword::FROM) && keyword_at(at - 2) == Some(Keyword::DELETE) {
            return None;
        }
        // Optional parenthesised table name: `FROM ONLY (s.m)` / `FROM ONLY (m)`.
        let wrapped_parens = matches!(significant.get(at + 1).map(|t| &t.token), Some(Token::LParen));
        let first = if wrapped_parens { at + 2 } else { at + 1 };
        if !name_at(first) || keyword_at(first) == Some(Keyword::AS) {
            return None;
        }
        let mut last = first;
        while matches!(significant.get(last + 1).map(|t| &t.token), Some(Token::Period)) {
            if !matches!(significant.get(last + 2).map(|t| &t.token), Some(Token::Word(_))) {
                return None;
            }
            last += 2;
        }
        let name_end_tok = last;
        let close_paren_tok = if wrapped_parens {
            if !matches!(significant.get(last + 1).map(|t| &t.token), Some(Token::RParen)) {
                return None;
            }
            last += 1;
            Some(last)
        } else {
            None
        };
        // Optional legacy PostgreSQL descendant star: `ONLY m *`.
        let star_tok = if matches!(significant.get(last + 1).map(|t| &t.token), Some(Token::Mul)) {
            last += 1;
            Some(last)
        } else {
            None
        };
        // The alias, with or without AS. (`AS OF` stays untouched right after the hint.)
        let is_as_of = keyword_at(last + 1) == Some(Keyword::AS) && keyword_at(last + 2) == Some(Keyword::OF);
        if !is_as_of {
            if keyword_at(last + 1) == Some(Keyword::AS) {
                if !name_at(last + 2) {
                    return None;
                }
                last += 2;
            } else if name_at(last + 1) {
                last += 1;
            }
        }
        if matches!(significant.get(last + 1).map(|t| &t.token), Some(Token::LParen)) {
            return None;
        }
        let only_start = offset(significant.get(at)?.span.start)?;
        let name_start = offset(significant.get(first)?.span.start)?;
        let reference_end = offset(significant.get(last)?.span.end)?;
        edits.push((only_start, name_start, ""));
        if let Some(rp_idx) = close_paren_tok {
            let name_end = offset(significant.get(name_end_tok)?.span.end)?;
            let rp_end = offset(significant.get(rp_idx)?.span.end)?;
            edits.push((name_end, rp_end, ""));
        }
        if let Some(st_idx) = star_tok {
            let prev_end = offset(significant.get(st_idx - 1)?.span.end)?;
            let st_end = offset(significant.get(st_idx)?.span.end)?;
            edits.push((prev_end, st_end, ""));
        }
        edits.push((reference_end, reference_end, " WITH (__heliosdb_only)"));
        at = last + 1;
    }
    if edits.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(sql.len() + edits.len() * 12);
    let mut copied = 0usize;
    for (start, end, replacement) in edits {
        if start < copied || end < start {
            return None;
        }
        out.push_str(sql.get(copied..start)?);
        out.push_str(replacement);
        copied = end;
    }
    out.push_str(sql.get(copied..)?);
    Some(out)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
mod tests {
    use super::*;

    #[test]
    fn from_only_becomes_a_table_hint() {
        assert_eq!(
            rewrite_from_only("SELECT * FROM ONLY m").unwrap(),
            "SELECT * FROM m WITH (__heliosdb_only)"
        );
        assert_eq!(
            rewrite_from_only("select a from only s.m as x where x.a = 'ONLY'").unwrap(),
            "select a from s.m as x WITH (__heliosdb_only) where x.a = 'ONLY'"
        );
        assert_eq!(
            rewrite_from_only("SELECT 'é',\n x.a FROM \"M\" JOIN ONLY \"p 1\" x ON true ORDER BY 1").unwrap(),
            "SELECT 'é',\n x.a FROM \"M\" JOIN \"p 1\" x WITH (__heliosdb_only) ON true ORDER BY 1"
        );
        assert_eq!(
            rewrite_from_only("SELECT * FROM ONLY a WHERE id IN (SELECT id FROM ONLY b)").unwrap(),
            "SELECT * FROM a WITH (__heliosdb_only) WHERE id IN (SELECT id FROM b WITH (__heliosdb_only))"
        );
        assert_eq!(
            rewrite_from_only("INSERT INTO c SELECT * FROM ONLY m;").unwrap(),
            "INSERT INTO c SELECT * FROM m WITH (__heliosdb_only);"
        );
        assert_eq!(
            rewrite_from_only("SELECT * FROM ONLY (m)").unwrap(),
            "SELECT * FROM m WITH (__heliosdb_only)"
        );
        assert_eq!(
            rewrite_from_only("SELECT * FROM ONLY m *").unwrap(),
            "SELECT * FROM m WITH (__heliosdb_only)"
        );
        assert_eq!(
            rewrite_from_only("SELECT * FROM ONLY m AS OF SCN 5").unwrap(),
            "SELECT * FROM m WITH (__heliosdb_only) AS OF SCN 5"
        );
        // what is not taken stays as written
        for sql in [
            "SELECT * FROM m",
            "SELECT only FROM m",
            "SELECT * FROM m FETCH FIRST 5 ROWS ONLY",
            "DELETE FROM ONLY m",
            "delete from only m where id = 1",
            "SELECT * FROM ONLY f(1)",
            "SELECT * FROM ONLY m AS x (a, b)",
            "UPDATE ONLY m SET a = 1",
        ] {
            assert_eq!(rewrite_from_only(sql), None, "{sql}");
        }
    }

    #[test]
    fn the_only_hint_is_recognized_in_a_parsed_statement() {
        use sqlparser::ast::{SetExpr, Statement, TableFactor};
        let sql = rewrite_from_only("SELECT * FROM ONLY m x").unwrap();
        let statements = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, &sql).unwrap();
        let Statement::Query(query) = &statements[0] else {
            panic!("not a query");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("not a select");
        };
        let TableFactor::Table {
            name,
            alias,
            with_hints,
            ..
        } = &select.from[0].relation
        else {
            panic!("not a table");
        };
        assert_eq!(name.to_string(), "m");
        assert_eq!(alias.as_ref().unwrap().name.value, "x");
        assert!(is_only_hint(with_hints));
        assert!(!is_only_hint(&[]));
    }

    fn key(strategy: PartitionStrategy, columns: &[&str]) -> PartitionKey {
        PartitionKey {
            strategy,
            columns: columns.iter().map(|c| (*c).to_string()).collect(),
        }
    }

    #[test]
    fn partition_by_is_read_from_create_table() {
        let clause = extract_partition_by("CREATE TABLE t (a int, b text) PARTITION BY RANGE (a, \"B\")")
            .unwrap()
            .unwrap();
        assert_eq!(clause.strategy, PartitionStrategy::Range);
        assert_eq!(clause.columns, vec!["a".to_string(), "B".to_string()]);
        assert!(!clause.mysql_style);
        let clause = extract_partition_by("create table t (a int)\n partition by hash (A)")
            .unwrap()
            .unwrap();
        assert_eq!(clause.strategy, PartitionStrategy::Hash);
        assert_eq!(clause.columns, vec!["a".to_string()]);
        assert!(extract_partition_by("CREATE TABLE t (a int)").is_none());
        assert!(extract_partition_by("SELECT row_number() OVER (PARTITION BY a) FROM t").is_none());
        assert!(extract_partition_by("CREATE TABLE t AS SELECT row_number() OVER (PARTITION BY a) FROM s").is_none());
        assert!(extract_partition_by("CREATE TABLE t (a text DEFAULT 'PARTITION BY RANGE (a)')").is_none());
    }

    #[test]
    fn partition_by_refuses_expressions_and_flags_the_mysql_form() {
        let err = extract_partition_by("CREATE TABLE t (a int) PARTITION BY RANGE ((a + 1))")
            .unwrap()
            .unwrap_err();
        assert_eq!(sqlstate_for_message(&err.to_string()), Some("0A000"));
        let err = extract_partition_by("CREATE TABLE t (a text) PARTITION BY LIST (lower(a))")
            .unwrap()
            .unwrap_err();
        assert_eq!(sqlstate_for_message(&err.to_string()), Some("0A000"));
        let clause =
            extract_partition_by("CREATE TABLE t (d int) PARTITION BY RANGE (d) (PARTITION p0 VALUES LESS THAN (10))")
                .unwrap()
                .unwrap();
        assert!(clause.mysql_style);
        let clause = extract_partition_by("CREATE TABLE t (d int) PARTITION BY HASH (d) PARTITIONS 4")
            .unwrap()
            .unwrap();
        assert!(clause.mysql_style);
        assert!(
            extract_partition_by("CREATE TABLE t (a int, b int) PARTITION BY LIST (a, b)")
                .unwrap()
                .is_err()
        );
    }

    #[test]
    fn range_bounds_are_typed_for_int_text_date_timestamp_numeric() {
        let k = key(PartitionStrategy::Range, &["a"]);
        let b = parse_bound("FOR VALUES FROM (1) TO (10)", &k, &[DataType::Int4]).unwrap();
        assert_eq!(
            b,
            PartitionBound::Range {
                from: vec![RangeDatum::Value(KeyDatum::Int(1))],
                to: vec![RangeDatum::Value(KeyDatum::Int(10))]
            }
        );
        assert_eq!(b.to_sql(), "FOR VALUES FROM (1) TO (10)");
        let b = parse_bound("FOR VALUES FROM ('a') TO ('m')", &k, &[DataType::Text]).unwrap();
        assert_eq!(b.to_sql(), "FOR VALUES FROM ('a') TO ('m')");
        let b = parse_bound(
            "FOR VALUES FROM ('2024-01-01') TO ('2024-02-01')",
            &k,
            &[DataType::Date],
        )
        .unwrap();
        assert_eq!(b.to_sql(), "FOR VALUES FROM ('2024-01-01') TO ('2024-02-01')");
        let b = parse_bound(
            "FOR VALUES FROM ('2024-01-01 00:00:00') TO ('2024-01-02 12:30:00'::timestamp)",
            &k,
            &[DataType::Timestamp],
        )
        .unwrap();
        assert_eq!(
            b.to_sql(),
            "FOR VALUES FROM ('2024-01-01 00:00:00') TO ('2024-01-02 12:30:00')"
        );
        let b = parse_bound("FOR VALUES FROM (1.50) TO (2.5)", &k, &[DataType::Numeric]).unwrap();
        assert_eq!(b.to_sql(), "FOR VALUES FROM (1.5) TO (2.5)");
        let b = parse_bound("FOR VALUES FROM (MINVALUE) TO (MAXVALUE)", &k, &[DataType::Int8]).unwrap();
        assert_eq!(b.to_sql(), "FOR VALUES FROM (MINVALUE) TO (MAXVALUE)");
    }

    #[test]
    fn multi_column_range_bounds_compare_as_tuples() {
        let k = key(PartitionStrategy::Range, &["a", "b"]);
        let types = [DataType::Int4, DataType::Int4];
        let b = parse_bound("FOR VALUES FROM (1, 5) TO (3, 2)", &k, &types).unwrap();
        assert!(b.contains(&[KeyDatum::Int(1), KeyDatum::Int(5)]));
        assert!(!b.contains(&[KeyDatum::Int(1), KeyDatum::Int(4)]));
        assert!(b.contains(&[KeyDatum::Int(2), KeyDatum::Int(-100)]));
        assert!(b.contains(&[KeyDatum::Int(3), KeyDatum::Int(1)]));
        assert!(!b.contains(&[KeyDatum::Int(3), KeyDatum::Int(2)]));
        let open = parse_bound("FOR VALUES FROM (3, MINVALUE) TO (MAXVALUE, MAXVALUE)", &k, &types).unwrap();
        assert!(open.contains(&[KeyDatum::Int(3), KeyDatum::Int(i64::MIN)]));
        assert!(!open.contains(&[KeyDatum::Int(2), KeyDatum::Int(9)]));
    }

    #[test]
    fn list_and_hash_and_default_bounds() {
        let k = key(PartitionStrategy::List, &["a"]);
        let b = parse_bound("FOR VALUES IN ('x', 'y', NULL)", &k, &[DataType::Text]).unwrap();
        assert_eq!(b.to_sql(), "FOR VALUES IN ('x', 'y', NULL)");
        assert!(b.contains(&[KeyDatum::Null]));
        assert!(b.contains(&[KeyDatum::Text("y".into())]));
        assert!(!b.contains(&[KeyDatum::Text("z".into())]));
        let h = key(PartitionStrategy::Hash, &["a"]);
        let b = parse_bound("FOR VALUES WITH (MODULUS 4, REMAINDER 1)", &h, &[DataType::Int4]).unwrap();
        assert_eq!(
            b,
            PartitionBound::Hash {
                modulus: 4,
                remainder: 1
            }
        );
        assert_eq!(b.to_sql(), "FOR VALUES WITH (modulus 4, remainder 1)");
        assert_eq!(
            parse_bound("DEFAULT", &h, &[DataType::Int4]).unwrap(),
            PartitionBound::Default
        );
    }

    #[test]
    fn bounds_that_do_not_fit_are_refused() {
        let r = key(PartitionStrategy::Range, &["a"]);
        let l = key(PartitionStrategy::List, &["a"]);
        let h = key(PartitionStrategy::Hash, &["a"]);
        let int = [DataType::Int4];
        // kind does not match the strategy
        assert!(parse_bound("FOR VALUES IN (1)", &r, &int).is_err());
        assert!(parse_bound("FOR VALUES FROM (1) TO (2)", &l, &int).is_err());
        assert!(parse_bound("FOR VALUES WITH (MODULUS 2, REMAINDER 0)", &r, &int).is_err());
        // empty IN list
        assert!(parse_bound("FOR VALUES IN ()", &l, &int).is_err());
        // MODULUS and REMAINDER both needed, remainder below modulus
        assert!(parse_bound("FOR VALUES WITH (MODULUS 2)", &h, &int).is_err());
        let err = parse_bound("FOR VALUES WITH (MODULUS 2, REMAINDER 5)", &h, &int).unwrap_err();
        assert_eq!(sqlstate_for_message(&err.to_string()), Some("42P17"));
        // empty range, wrong arity, untypable value
        let err = parse_bound("FOR VALUES FROM (10) TO (10)", &r, &int).unwrap_err();
        assert_eq!(sqlstate_for_message(&err.to_string()), Some("42P17"));
        assert!(parse_bound("FOR VALUES FROM (1, 2) TO (3, 4)", &r, &int).is_err());
        assert!(parse_bound("FOR VALUES FROM ('abc') TO ('abd')", &r, &int).is_err());
        assert!(parse_bound("FOR VALUES FROM (now()) TO (10)", &r, &int).is_err());
    }

    #[test]
    fn overlap_and_second_default_are_refused() {
        let r = key(PartitionStrategy::Range, &["a"]);
        let int = [DataType::Int4];
        let p1 = parse_bound("FOR VALUES FROM (0) TO (10)", &r, &int).unwrap();
        let p2 = parse_bound("FOR VALUES FROM (5) TO (20)", &r, &int).unwrap();
        let p3 = parse_bound("FOR VALUES FROM (10) TO (20)", &r, &int).unwrap();
        let err = validate_new_bound("m_2", &p2, [("m_1", &p1)].into_iter()).unwrap_err();
        assert_eq!(sqlstate_for_message(&err.to_string()), Some("42P17"));
        validate_new_bound("m_3", &p3, [("m_1", &p1)].into_iter()).unwrap();
        let d = PartitionBound::Default;
        validate_new_bound("d1", &d, [("m_1", &p1)].into_iter()).unwrap();
        let err = validate_new_bound("d2", &d, [("m_1", &p1), ("d1", &d)].into_iter()).unwrap_err();
        assert_eq!(sqlstate_for_message(&err.to_string()), Some("42P17"));

        let l = key(PartitionStrategy::List, &["a"]);
        let a = parse_bound("FOR VALUES IN (1, 2)", &l, &int).unwrap();
        let b = parse_bound("FOR VALUES IN (2, 3)", &l, &int).unwrap();
        assert!(validate_new_bound("b", &b, [("a", &a)].into_iter()).is_err());

        let h = key(PartitionStrategy::Hash, &["a"]);
        let h0 = parse_bound("FOR VALUES WITH (MODULUS 2, REMAINDER 0)", &h, &int).unwrap();
        let h1 = parse_bound("FOR VALUES WITH (MODULUS 2, REMAINDER 1)", &h, &int).unwrap();
        let h2 = parse_bound("FOR VALUES WITH (MODULUS 4, REMAINDER 2)", &h, &int).unwrap();
        validate_new_bound("h1", &h1, [("h0", &h0)].into_iter()).unwrap();
        assert!(validate_new_bound("h2", &h2, [("h0", &h0)].into_iter()).is_err());
        validate_new_bound("h2", &h2, [("h1", &h1)].into_iter()).unwrap();
    }

    #[test]
    fn routing_per_strategy() {
        let r = key(PartitionStrategy::Range, &["a"]);
        let int = [DataType::Int4];
        let bounds = vec![
            parse_bound("FOR VALUES FROM (0) TO (10)", &r, &int).unwrap(),
            parse_bound("FOR VALUES FROM (10) TO (20)", &r, &int).unwrap(),
            PartitionBound::Default,
        ];
        assert_eq!(route(bounds.iter(), &[KeyDatum::Int(0)]), Some(0));
        assert_eq!(route(bounds.iter(), &[KeyDatum::Int(9)]), Some(0));
        assert_eq!(route(bounds.iter(), &[KeyDatum::Int(10)]), Some(1));
        assert_eq!(route(bounds.iter(), &[KeyDatum::Int(20)]), Some(2));
        assert_eq!(route(bounds.iter(), &[KeyDatum::Null]), Some(2));
        assert_eq!(route(bounds.iter().take(2), &[KeyDatum::Int(20)]), None);
    }

    /// The vectors that pin `partition_hash`. A change to any of them moves
    /// rows between hash partitions of existing databases.
    #[test]
    fn partition_hash_fixed_vectors() {
        let vectors: Vec<(Vec<KeyDatum>, u64)> = vec![
            (vec![], 0xef46_db37_51d8_e999),
            (vec![KeyDatum::Null], 0xe934_a84a_db05_2768),
            (vec![KeyDatum::Int(0)], 0xef03_f80c_2f2a_1026),
            (vec![KeyDatum::Int(1)], 0x8518_9b32_d04a_4015),
            (vec![KeyDatum::Int(-1)], 0x0c72_a2d6_abb7_c8ff),
            (vec![KeyDatum::Int(42)], 0xdfa2_9505_dcc1_9f67),
            (vec![KeyDatum::Int(i64::MAX)], 0x779d_0dfc_eaa0_3758),
            (vec![KeyDatum::Text(String::new())], 0xad14_a64e_34a3_1898),
            (vec![KeyDatum::Text("helios".into())], 0xf73b_928f_8d5b_f83e),
            (vec![KeyDatum::Bool(true)], 0x52fc_4823_a13c_997a),
            (vec![KeyDatum::Float(1.5)], 0x91ef_f94b_3cdc_c65d),
            (
                vec![KeyDatum::Numeric(rust_decimal::Decimal::new(150, 2))],
                0x1f87_6936_40d9_9a81,
            ),
            (
                vec![KeyDatum::Bytes(vec![0xde, 0xad, 0xbe, 0xef])],
                0xa5de_a36f_5fe1_5e5f,
            ),
            (vec![KeyDatum::Date(738_521)], 0x0c19_e585_5c6f_0ba3),
            (vec![KeyDatum::Timestamp(1_700_000_000_000_000)], 0xc792_7987_a5f3_4add),
            (vec![KeyDatum::Time(3_600_000_000)], 0x4f84_f346_4da2_3b67),
            (vec![KeyDatum::Uuid([7u8; 16])], 0xf698_4f19_f384_0b56),
            (
                vec![KeyDatum::Int(1), KeyDatum::Text("a".into())],
                0x1ee1_f53b_80eb_8656,
            ),
            (
                vec![KeyDatum::Text("ab".into()), KeyDatum::Text("c".into())],
                0x3591_f15a_d0af_d6bc,
            ),
            (
                vec![KeyDatum::Text("a".into()), KeyDatum::Text("bc".into())],
                0xa1d6_c081_c332_f4ea,
            ),
            // longer than one 32-byte stripe
            (
                vec![KeyDatum::Text("the quick brown fox jumps over the lazy dog".into())],
                0x9733_eccf_bab2_986c,
            ),
        ];
        for (values, expected) in &vectors {
            assert_eq!(
                partition_hash(values),
                *expected,
                "partition_hash({values:?}) = {:#018x}",
                partition_hash(values)
            );
        }
    }

    /// The published XXH64 reference values (seed 0).
    #[test]
    fn xxh64_matches_the_reference_values() {
        assert_eq!(xxh64(b"", 0), 0xef46_db37_51d8_e999);
        assert_eq!(xxh64(b"a", 0), 0xd24e_c4f1_a98c_6e5b);
        assert_eq!(xxh64(b"abc", 0), 0x44bc_2cf5_ad77_0999);
        assert_eq!(
            xxh64(b"Nobody inspects the spammish repetition", 0),
            0xfbce_a83c_8a37_8bf1
        );
    }

    #[test]
    fn partition_hash_treats_integer_widths_and_float_zeroes_alike() {
        let a = KeyDatum::from_value(&Value::Int2(7), &DataType::Int2).unwrap();
        let b = KeyDatum::from_value(&Value::Int8(7), &DataType::Int8).unwrap();
        assert_eq!(partition_hash(&[a]), partition_hash(&[b]));
        assert_eq!(
            partition_hash(&[KeyDatum::Float(0.0)]),
            partition_hash(&[KeyDatum::from_value(&Value::Float8(-0.0), &DataType::Float8).unwrap()])
        );
        let n1 = KeyDatum::from_value(&Value::Numeric("1.50".into()), &DataType::Numeric).unwrap();
        let n2 = KeyDatum::from_value(&Value::Numeric("1.5".into()), &DataType::Numeric).unwrap();
        assert_eq!(partition_hash(&[n1]), partition_hash(&[n2]));
    }

    fn col(name: &str) -> LogicalExpr {
        LogicalExpr::Column {
            table: None,
            name: name.to_string(),
        }
    }

    fn cmp(left: LogicalExpr, op: BinaryOperator, right: LogicalExpr) -> LogicalExpr {
        LogicalExpr::BinaryExpr {
            left: Box::new(left),
            op,
            right: Box::new(right),
        }
    }

    fn lit(i: i32) -> LogicalExpr {
        LogicalExpr::Literal(Value::Int4(i))
    }

    #[test]
    fn pruning_range_by_equality_range_in_and_parameter() {
        let r = key(PartitionStrategy::Range, &["a"]);
        let int = [DataType::Int4];
        let owned = vec![
            parse_bound("FOR VALUES FROM (0) TO (10)", &r, &int).unwrap(),
            parse_bound("FOR VALUES FROM (10) TO (20)", &r, &int).unwrap(),
            parse_bound("FOR VALUES FROM (20) TO (30)", &r, &int).unwrap(),
            PartitionBound::Default,
        ];
        let bounds: Vec<&PartitionBound> = owned.iter().collect();
        let names = RelationNames::default();
        let eq = cmp(col("a"), BinaryOperator::Eq, lit(15));
        assert_eq!(
            prune(&r, &int, &bounds, &[&eq], &names, &[]),
            vec![false, true, false, false]
        );
        let lt = cmp(col("a"), BinaryOperator::Lt, lit(10));
        assert_eq!(
            prune(&r, &int, &bounds, &[&lt], &names, &[]),
            vec![true, false, false, true]
        );
        let ge = cmp(lit(20), BinaryOperator::LtEq, col("a"));
        assert_eq!(
            prune(&r, &int, &bounds, &[&ge], &names, &[]),
            vec![false, false, true, true]
        );
        let both = cmp(
            cmp(col("a"), BinaryOperator::GtEq, lit(5)),
            BinaryOperator::And,
            cmp(col("a"), BinaryOperator::Lt, lit(12)),
        );
        assert_eq!(
            prune(&r, &int, &bounds, &[&both], &names, &[]),
            vec![true, true, false, true]
        );
        let in_list = LogicalExpr::InList {
            expr: Box::new(col("a")),
            list: vec![lit(1), lit(25), lit(99)],
            negated: false,
        };
        assert_eq!(
            prune(&r, &int, &bounds, &[&in_list], &names, &[]),
            vec![true, false, true, true]
        );
        let param = cmp(col("a"), BinaryOperator::Eq, LogicalExpr::Parameter { index: 1 });
        assert_eq!(
            prune(&r, &int, &bounds, &[&param], &names, &[Value::Int4(3)]),
            vec![true, false, false, false]
        );
        // an unbound parameter, an OR and a fractional constant prune nothing
        assert_eq!(prune(&r, &int, &bounds, &[&param], &names, &[]), vec![true; 4]);
        let or = cmp(eq.clone(), BinaryOperator::Or, lt.clone());
        assert_eq!(prune(&r, &int, &bounds, &[&or], &names, &[]), vec![true; 4]);
        let frac = cmp(col("a"), BinaryOperator::Eq, LogicalExpr::Literal(Value::Float8(1.5)));
        assert_eq!(prune(&r, &int, &bounds, &[&frac], &names, &[]), vec![true; 4]);
        // a column of another relation is not the key
        let other = cmp(
            LogicalExpr::Column {
                table: Some("o".into()),
                name: "a".into(),
            },
            BinaryOperator::Eq,
            lit(15),
        );
        assert_eq!(prune(&r, &int, &bounds, &[&other], &names, &[]), vec![true; 4]);
    }

    #[test]
    fn pruning_list_and_hash() {
        let l = key(PartitionStrategy::List, &["a"]);
        let int = [DataType::Int4];
        let owned = vec![
            parse_bound("FOR VALUES IN (1, 2)", &l, &int).unwrap(),
            parse_bound("FOR VALUES IN (3, NULL)", &l, &int).unwrap(),
        ];
        let bounds: Vec<&PartitionBound> = owned.iter().collect();
        let names = RelationNames::default();
        let eq = cmp(col("a"), BinaryOperator::Eq, lit(3));
        assert_eq!(prune(&l, &int, &bounds, &[&eq], &names, &[]), vec![false, true]);
        let gt = cmp(col("a"), BinaryOperator::Gt, lit(2));
        assert_eq!(prune(&l, &int, &bounds, &[&gt], &names, &[]), vec![false, true]);
        let null = LogicalExpr::IsNull {
            expr: Box::new(col("a")),
            is_null: true,
        };
        assert_eq!(prune(&l, &int, &bounds, &[&null], &names, &[]), vec![false, true]);

        let h = key(PartitionStrategy::Hash, &["a"]);
        let owned: Vec<PartitionBound> = (0..4)
            .map(|r| PartitionBound::Hash {
                modulus: 4,
                remainder: r,
            })
            .collect();
        let bounds: Vec<&PartitionBound> = owned.iter().collect();
        let eq = cmp(col("a"), BinaryOperator::Eq, lit(42));
        let kept = prune(&h, &int, &bounds, &[&eq], &names, &[]);
        assert_eq!(kept.iter().filter(|k| **k).count(), 1);
        let expected = usize::try_from(partition_hash(&[KeyDatum::Int(42)]) % 4).unwrap();
        assert!(kept[expected]);
        let gt = cmp(col("a"), BinaryOperator::Gt, lit(2));
        assert_eq!(prune(&h, &int, &bounds, &[&gt], &names, &[]), vec![true; 4]);
    }

    #[test]
    fn bound_check_expression_can_be_renamed() {
        let expr = bound_check_expr("old", &["a".to_string()]);
        let json = serde_json::to_string(&expr).unwrap();
        let renamed = rename_in_bound_check(&json, "new").unwrap();
        let back: LogicalExpr = serde_json::from_str(&renamed).unwrap();
        assert_eq!(back, bound_check_expr("new", &["a".to_string()]));
        assert!(rename_in_bound_check("true", "new").is_none());
    }
}
