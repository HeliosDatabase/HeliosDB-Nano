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
use std::borrow::Cow;
use std::cmp::Ordering;

use super::logical_plan::{BinaryOperator, LogicalExpr, UnaryOperator};
use super::partition_transform::KeyTransform;
use crate::storage::index_form::{function_name, is_user_defined, visit_expr, NOT_IMMUTABLE_FUNCTIONS};
use crate::storage::partition_catalog::PartitionedTable;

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
        "42P17" => Some((1480, "HY000")),
        "55000" => Some((1105, "55000")),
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
    /// `PARTITION BY VECTOR` (Wave P7 Gap P: learned Voronoi centroids).
    Vector,
    /// `PARTITION BY REFERENCE` (Wave P7 Gap Q: FK co-located hierarchy).
    Reference,
    /// `PARTITION BY HILBERT` (Wave P8 Gap R: Hilbert curve multi-column layout).
    Hilbert,
    /// `PARTITION BY ZORDER` (Wave P8 Gap R: Z-order curve multi-column layout).
    Zorder,
    /// `PARTITION BY COMMUNITY` (Wave P8 Gap S: graph-community placement).
    Community,
}

impl PartitionStrategy {
    /// The SQL keyword.
    pub fn keyword(self) -> &'static str {
        match self {
            PartitionStrategy::Range => "RANGE",
            PartitionStrategy::List => "LIST",
            PartitionStrategy::Hash => "HASH",
            PartitionStrategy::Vector => "VECTOR",
            PartitionStrategy::Reference => "REFERENCE",
            PartitionStrategy::Hilbert => "HILBERT",
            PartitionStrategy::Zorder => "ZORDER",
            PartitionStrategy::Community => "COMMUNITY",
        }
    }

    /// `pg_partitioned_table.partstrat`.
    pub fn pg_char(self) -> &'static str {
        match self {
            PartitionStrategy::Range => "r",
            PartitionStrategy::List => "l",
            PartitionStrategy::Hash => "h",
            PartitionStrategy::Vector => "v",
            PartitionStrategy::Reference => "f",
            PartitionStrategy::Hilbert => "b",
            PartitionStrategy::Zorder => "z",
            PartitionStrategy::Community => "c",
        }
    }

    /// Parse canonical uppercase strategy keyword.
    pub fn from_keyword(kw: &str) -> Option<Self> {
        match kw {
            "RANGE" => Some(Self::Range),
            "LIST" => Some(Self::List),
            "HASH" => Some(Self::Hash),
            "VECTOR" => Some(Self::Vector),
            "REFERENCE" => Some(Self::Reference),
            "HILBERT" => Some(Self::Hilbert),
            "ZORDER" => Some(Self::Zorder),
            "COMMUNITY" => Some(Self::Community),
            _ => None,
        }
    }

    /// Engine creates and manages child partitions (user `PARTITION OF` / `ATTACH`
    /// refused; SQL dump writes the table whole).
    pub fn makes_its_partitions(self) -> bool {
        matches!(
            self,
            Self::Vector | Self::Reference | Self::Hilbert | Self::Zorder | Self::Community
        )
    }

    /// Placement-data-driven strategy whose rows the engine moves between partitions.
    pub fn moves_rows_itself(self) -> bool {
        matches!(self, Self::Vector | Self::Hilbert | Self::Zorder | Self::Community)
    }

    /// Stored bound is a pure predicate over the row key (`contains_with`, `route_with`, `prune_with`).
    pub fn bound_tells(self) -> bool {
        matches!(self, Self::Range | Self::List | Self::Hash)
    }
}

/// Distance metric for `PARTITION BY VECTOR` / `SUBPARTITION BY VECTOR` (Wave P7 Gap P).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum VectorMetric {
    /// Cosine distance (`<=>`).
    #[default]
    Cosine,
    /// Euclidean / L2 distance (`<->`).
    L2,
    /// Negative inner product (`<#>`).
    Ip,
}

impl VectorMetric {
    /// Canonical lowercase label.
    pub fn as_str(self) -> &'static str {
        match self {
            VectorMetric::Cosine => "cosine",
            VectorMetric::L2 => "l2",
            VectorMetric::Ip => "ip",
        }
    }

    /// Parse metric keyword (case-insensitive).
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "cosine" | "cos" | "<=>" => Some(VectorMetric::Cosine),
            "l2" | "euclidean" | "<->" => Some(VectorMetric::L2),
            "ip" | "dot" | "inner_product" | "<#>" => Some(VectorMetric::Ip),
            _ => None,
        }
    }

    /// Compute SIMD distance between two equal-length vectors (lower = closer).
    pub fn distance(self, a: &[f32], b: &[f32]) -> f32 {
        match self {
            VectorMetric::Cosine => crate::vector::simd::distance::cosine_distance(a, b),
            VectorMetric::L2 => crate::vector::simd::distance::l2_distance(a, b),
            VectorMetric::Ip => -crate::vector::simd::distance::dot_product(a, b),
        }
    }
}

/// Declarative spec for `PARTITION BY VECTOR` or `SUBPARTITION BY VECTOR` (Wave P7 Gap P).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VectorPartitionSpec {
    /// Vector column name.
    pub column: String,
    /// Distance metric.
    pub metric: VectorMetric,
    /// Initial number of Voronoi clusters.
    pub clusters: u32,
    /// Default number of closest clusters probed on k-NN queries.
    pub nprobe_default: u32,
    /// Optional row count threshold triggering local online 2-means split.
    pub auto_split_rows: Option<u64>,
    /// `0` (default) or `1` (probing adds +1 boundary margin cluster).
    pub boundary_replication: u8,
}

impl VectorPartitionSpec {
    /// What follows `PARTITION BY VECTOR` in the statement that declares this.
    pub fn to_sql(&self) -> String {
        let split = self
            .auto_split_rows
            .map(|rows| format!(", auto_split_rows = {rows}"))
            .unwrap_or_default();
        format!(
            "({} USING {}, CLUSTERS {}) WITH (nprobe_default = {}{split}, boundary_replication = {})",
            key_column_sql(&self.column),
            self.metric.as_str(),
            self.clusters,
            self.nprobe_default,
            self.boundary_replication
        )
    }
}

/// A key column as a `PARTITION BY` clause reads it back.
fn key_column_sql(column: &str) -> String {
    let bare = !column.starts_with(|c: char| c.is_ascii_digit())
        && column
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if bare {
        column.to_string()
    } else {
        format!("\"{}\"", column.replace('"', "\"\""))
    }
}

/// Resolved durable spec for `PARTITION BY REFERENCE (fk)` (Wave P7 Gap Q).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferencePartitionSpec {
    /// Child FK constraint name.
    pub fk_name: String,
    /// Referenced partitioned parent table catalog key.
    pub parent_table: String,
    /// FK columns on the child table.
    pub fk_columns: Vec<String>,
    /// Referenced columns on the parent table.
    pub ref_columns: Vec<String>,
}

/// Default automatic split threshold for `PARTITION BY HILBERT` / `ZORDER`.
pub const DEFAULT_CURVE_AUTO_SPLIT_ROWS: u64 = 100_000;
/// Minimum allowed `auto_split_rows` for `PARTITION BY HILBERT` / `ZORDER`.
pub const MIN_CURVE_AUTO_SPLIT_ROWS: u64 = 4;

/// Declarative spec for `PARTITION BY HILBERT` / `PARTITION BY ZORDER` (Wave P8 Gap R).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurveSpec {
    /// Row count threshold triggering an automatic split of a growing cluster.
    pub auto_split_rows: u64,
}

impl Default for CurveSpec {
    fn default() -> Self {
        Self {
            auto_split_rows: DEFAULT_CURVE_AUTO_SPLIT_ROWS,
        }
    }
}

impl CurveSpec {
    /// What follows `PARTITION BY HILBERT|ZORDER (...)` in the statement that declares this.
    pub fn to_sql(&self) -> String {
        format!("WITH (auto_split_rows = {})", self.auto_split_rows)
    }
}

/// Declarative spec for `PARTITION BY COMMUNITY` (Wave P8 Gap S).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommunityPartitionSpec {
    /// Entity key column name.
    pub column: String,
    /// Number of partitions (`2..=1024`).
    pub partitions: u32,
    /// Canonical edges table name.
    pub edges: String,
    /// Source endpoint column in `edges`.
    pub from: String,
    /// Target endpoint column in `edges`.
    pub to: String,
    /// Optional edge weight column in `edges`.
    pub weight: Option<String>,
}

impl CommunityPartitionSpec {
    /// What follows `PARTITION BY COMMUNITY` in the statement that declares this.
    pub fn to_sql(&self) -> String {
        let edges_sql: String = self
            .edges
            .split('.')
            .map(key_column_sql)
            .collect::<Vec<_>>()
            .join(".");
        let cols = match &self.weight {
            Some(w) => format!(
                "{}, {}, {}",
                key_column_sql(&self.from),
                key_column_sql(&self.to),
                key_column_sql(w)
            ),
            None => format!("{}, {}", key_column_sql(&self.from), key_column_sql(&self.to)),
        };
        format!(
            "({} USING {} ({cols}), PARTITIONS {})",
            key_column_sql(&self.column),
            edges_sql,
            self.partitions
        )
    }
}

/// Hash algorithm stored on a HASH-partitioned table.
///
/// Existing `RECORD_VERSION = 1` tables always decode as [`HeliosV1`]
/// (XXH64 seed 0), preserving backward compatibility without re-hashing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum PartitionHashMode {
    /// Legacy `partition_hash_v1` (XXH64 seed 0 over canonical key encoding).
    #[default]
    HeliosV1,
    /// PostgreSQL 18 Jenkins lookup3 extended hashes + `hash_combine64`.
    Postgres,
}

impl PartitionHashMode {
    /// Parse `"helios_v1"` or `"postgres"` (case-insensitive).
    pub fn parse(raw: &str) -> Option<Self> {
        if raw.eq_ignore_ascii_case("helios_v1") || raw.eq_ignore_ascii_case("helios") {
            Some(Self::HeliosV1)
        } else if raw.eq_ignore_ascii_case("postgres") || raw.eq_ignore_ascii_case("pg") {
            Some(Self::Postgres)
        } else {
            None
        }
    }

    /// Canonical GUC string representation.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HeliosV1 => "helios_v1",
            Self::Postgres => "postgres",
        }
    }
}

/// One element of a partition key (plain column or immutable expression),
/// with optional explicit collation and operator class.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionKeyElem {
    /// Plain column name (catalog spelling), or `None` for an expression key.
    pub column: Option<String>,
    /// Canonical SQL text for an expression key, or `None` for a plain column.
    pub expr_sql: Option<String>,
    /// Serialized `LogicalExpr` JSON for an expression key.
    pub expr_json: Option<String>,
    /// Optional explicit collation name (e.g. `"C"`, `"en-u-ks-level2"`).
    pub collation: Option<String>,
    /// Optional operator class name (e.g. `"text_pattern_ops"`).
    pub opclass: Option<String>,
}

impl PartitionKeyElem {
    /// Plain column element without explicit collation or opclass.
    pub fn plain(column: impl Into<String>) -> Self {
        Self {
            column: Some(column.into()),
            expr_sql: None,
            expr_json: None,
            collation: None,
            opclass: None,
        }
    }

    /// True if this element is a plain column (no expression).
    pub fn is_plain(&self) -> bool {
        self.column.is_some() && self.expr_json.is_none()
    }

    /// True if this element requests binary byte-order comparison via collation or opclass.
    pub fn is_pattern_binary_opclass(&self) -> bool {
        self.opclass.as_deref().is_some_and(|op| {
            op.eq_ignore_ascii_case("text_pattern_ops")
                || op.eq_ignore_ascii_case("varchar_pattern_ops")
                || op.eq_ignore_ascii_case("bpchar_pattern_ops")
        })
    }

    fn definition_item(&self) -> String {
        let mut s = if let Some(col) = &self.column {
            col.clone()
        } else {
            self.expr_sql.clone().unwrap_or_default()
        };
        if let Some(coll) = &self.collation {
            s.push_str(&format!(" COLLATE \"{}\"", coll.replace('"', "\"\"")));
        }
        if let Some(op) = &self.opclass {
            s.push(' ');
            s.push_str(op);
        }
        s
    }
}

/// The partition key of a partitioned table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionKey {
    /// RANGE, LIST or HASH.
    pub strategy: PartitionStrategy,
    /// Key column names in key order (for plain-column keys / legacy callers;
    /// expression slots store empty strings here while `elems` holds the full spec).
    pub columns: Vec<String>,
    /// Detailed per-element metadata (expressions, collations, opclasses).
    /// Empty for V1 keys; use [`Self::effective_elems`] when reading.
    #[serde(default)]
    pub elems: Vec<PartitionKeyElem>,
}

impl PartitionKey {
    /// Number of key elements.
    pub fn len(&self) -> usize {
        if self.elems.is_empty() {
            self.columns.len()
        } else {
            self.elems.len()
        }
    }

    /// True when the key has zero elements.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// True when every key element is a plain column (no expressions).
    pub fn is_all_plain_cols(&self) -> bool {
        self.elems.is_empty() || self.elems.iter().all(PartitionKeyElem::is_plain)
    }

    /// All column names referenced by plain columns or expression elements (deduplicated, order-preserved).
    pub fn referenced_columns(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut push_unique = |name: &str| {
            if !name.is_empty() && !out.iter().any(|c: &String| c.eq_ignore_ascii_case(name)) {
                out.push(name.to_string());
            }
        };
        if self.elems.is_empty() {
            for col in &self.columns {
                push_unique(col);
            }
        } else {
            for elem in &self.elems {
                if let Some(col) = &elem.column {
                    push_unique(col);
                } else if let Some(json) = &elem.expr_json {
                    if let Ok(expr) = serde_json::from_str::<LogicalExpr>(json) {
                        let mut cols = Vec::new();
                        collect_expr_columns(&expr, &mut cols);
                        for col in cols {
                            push_unique(&col);
                        }
                    }
                }
            }
        }
        out
    }

    /// Key elements, synthesizing plain-column entries when `elems` is empty (V1 keys).
    pub fn effective_elems(&self) -> Vec<PartitionKeyElem> {
        if self.elems.is_empty() {
            self.columns.iter().cloned().map(PartitionKeyElem::plain).collect()
        } else {
            self.elems.clone()
        }
    }

    /// The columns that place a row when every element is a column or a transform of one,
    /// and at least one a transform. Rows with the same values in them share a partition, as
    /// they do under a key of plain columns, but a unique key need not contain them.
    pub fn placing_columns(&self) -> Option<Vec<String>> {
        let mut transforms = 0;
        for elem in self.elems.iter().filter(|elem| !elem.is_plain()) {
            let expr = serde_json::from_str::<LogicalExpr>(elem.expr_json.as_deref()?).ok()?;
            if !super::partition_transform::is_stored_transform(&expr) {
                return None;
            }
            transforms += 1;
        }
        (transforms > 0).then(|| self.referenced_columns())
    }

    /// What messages call each element: its column or its expression.
    pub fn labels(&self) -> Vec<String> {
        self.effective_elems()
            .into_iter()
            .map(|elem| elem.column.or(elem.expr_sql).unwrap_or_default())
            .collect()
    }

    /// `RANGE (a, (lower(b)))`: this key in the statement that declares it.
    pub fn to_sql(&self) -> String {
        self.sql_with(|expr, _| Some(expr.to_string())).unwrap_or_default()
    }

    /// The same for PostgreSQL, which has other words for the hidden transforms. `None` when
    /// it has none.
    pub fn to_postgres_sql(&self, schema: &crate::Schema) -> Option<String> {
        self.sql_with(|expr, json| {
            let stored = serde_json::from_str::<LogicalExpr>(json).ok()?;
            if super::partition_transform::is_stored_transform(&stored) {
                return KeyTransform::of(&stored, schema)?.postgres_sql();
            }
            Some(expr.to_string())
        })
    }

    /// This key, with `spell(text, stored form)` for each expression in it.
    fn sql_with(&self, spell: impl Fn(&str, &str) -> Option<String>) -> Option<String> {
        let items: Option<Vec<String>> = self
            .effective_elems()
            .into_iter()
            .map(|elem| {
                let what = match (&elem.column, &elem.expr_sql) {
                    (Some(column), _) => key_column_sql(column),
                    (None, expr) => {
                        let expr = expr.as_deref().unwrap_or_default();
                        format!("({})", spell(expr, elem.expr_json.as_deref().unwrap_or_default())?)
                    }
                };
                Some(
                    PartitionKeyElem {
                        column: Some(what),
                        ..elem
                    }
                    .definition_item(),
                )
            })
            .collect();
        Some(format!("{} ({})", self.strategy.keyword(), items?.join(", ")))
    }

    /// `RANGE (a, b)`: what `pg_get_partkeydef` answers.
    pub fn definition(&self) -> String {
        if self.elems.is_empty() {
            format!("{} ({})", self.strategy.keyword(), self.columns.join(", "))
        } else {
            let items: Vec<String> = self.elems.iter().map(PartitionKeyElem::definition_item).collect();
            format!("{} ({})", self.strategy.keyword(), items.join(", "))
        }
    }
}

fn collect_expr_columns(expr: &LogicalExpr, out: &mut Vec<String>) {
    visit_expr(expr, &mut |node| {
        if let LogicalExpr::Column { name, .. } | LogicalExpr::BoundColumn { name, .. } = node {
            if !out.iter().any(|c| c.eq_ignore_ascii_case(name)) {
                out.push(name.clone());
            }
        }
    });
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
        self.total_cmp_with(other, None)
    }

    /// Total order honoring an optional collation spec for text values.
    pub fn total_cmp_with(&self, other: &KeyDatum, coll: Option<&super::collation::CollationSpec>) -> Ordering {
        match (self, other) {
            (KeyDatum::Bool(a), KeyDatum::Bool(b)) => a.cmp(b),
            (KeyDatum::Int(a), KeyDatum::Int(b)) => a.cmp(b),
            (KeyDatum::Float(a), KeyDatum::Float(b)) => a.total_cmp(b),
            (KeyDatum::Numeric(a), KeyDatum::Numeric(b)) => a.cmp(b),
            (KeyDatum::Text(a), KeyDatum::Text(b)) => match coll {
                Some(spec) if !spec.binary => super::collation::cmp_with_spec(a, b, spec),
                _ => a.cmp(b),
            },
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
        if matches!(data_type, DataType::Numeric) {
            if let Value::Numeric(s) = value {
                if super::numeric_special::parse_special(s).is_some() {
                    return Err(unsupported(format!(
                        "NUMERIC special value \"{s}\" cannot be used in a partition key"
                    )));
                }
            }
        }
        let direct = Self::from_typed_value(value, data_type);
        if let Some(datum) = direct {
            return Ok(datum);
        }
        let evaluator = super::Evaluator::new(std::sync::Arc::new(crate::Schema { columns: vec![] }));
        let cast = evaluator.cast_value(value.clone(), data_type)?;
        if matches!(data_type, DataType::Numeric) {
            if let Value::Numeric(s) = &cast {
                if super::numeric_special::parse_special(s).is_some() {
                    return Err(unsupported(format!(
                        "NUMERIC special value \"{s}\" cannot be used in a partition key"
                    )));
                }
            }
        }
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
            (Value::Float8(f), DataType::Float8) => Some(KeyDatum::Float(normal_float(*f))),
            // The column stores it with the precision of a REAL.
            #[allow(clippy::cast_possible_truncation)]
            (Value::Float8(f), DataType::Float4) => Some(KeyDatum::Float(normal_float(f64::from(*f as f32)))),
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
    /// `FOR VALUES CLUSTER <id>` (`PARTITION BY VECTOR`, `HILBERT`, or `ZORDER`).
    VectorCluster {
        /// Monotonic cluster id.
        cluster_id: u32,
    },
    /// `FOR VALUES REFERENCE "<parent_partition>"` (Wave P7 Gap Q: `PARTITION BY REFERENCE`).
    Reference {
        /// Mirrored parent leaf partition catalog key.
        parent_partition: String,
    },
    /// `FOR VALUES COMMUNITY <id>` (Wave P8 Gap S: `PARTITION BY COMMUNITY`).
    Community {
        /// Partition id (`0..partitions`).
        id: u32,
    },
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
            PartitionBound::VectorCluster { cluster_id } => format!("FOR VALUES CLUSTER {cluster_id}"),
            PartitionBound::Reference { parent_partition } => {
                format!("FOR VALUES REFERENCE \"{}\"", parent_partition.replace('"', "\"\""))
            }
            PartitionBound::Community { id } => format!("FOR VALUES COMMUNITY {id}"),
        }
    }

    /// True for the DEFAULT partition.
    pub fn is_default(&self) -> bool {
        matches!(self, PartitionBound::Default)
    }

    /// Does this bound contain `key`? A DEFAULT bound answers `false`: it holds
    /// what no other bound does, which [`route`] decides.
    pub fn contains(&self, key: &[KeyDatum]) -> bool {
        self.contains_with(key, &[], PartitionHashMode::HeliosV1, &[])
    }

    /// Does this bound contain `key`, honoring key types, hash mode, and per-column collations?
    pub fn contains_with(
        &self,
        key: &[KeyDatum],
        key_types: &[DataType],
        hash_mode: PartitionHashMode,
        collations: &[Option<super::collation::CollationSpec>],
    ) -> bool {
        match self {
            PartitionBound::Range { from, to } => {
                if key.iter().any(|k| matches!(k, KeyDatum::Null)) {
                    return false;
                }
                cmp_key_to_range_end_with(key, from, collations) != Ordering::Less
                    && cmp_key_to_range_end_with(key, to, collations) == Ordering::Less
            }
            PartitionBound::List(values) => match key.first() {
                Some(k) => {
                    let coll = collations.first().and_then(Option::as_ref);
                    values.iter().any(|v| v.total_cmp_with(k, coll) == Ordering::Equal)
                }
                None => false,
            },
            PartitionBound::Hash { modulus, remainder } => {
                *modulus > 0 && partition_hash_with_mode(key, key_types, hash_mode) % *modulus == *remainder
            }
            PartitionBound::Default
            | PartitionBound::VectorCluster { .. }
            | PartitionBound::Reference { .. }
            | PartitionBound::Community { .. } => false,
        }
    }
}

/// Compare a row key with one end of a range, column by column.
fn cmp_key_to_range_end_with(
    key: &[KeyDatum],
    end: &[RangeDatum],
    collations: &[Option<super::collation::CollationSpec>],
) -> Ordering {
    for (idx, (k, e)) in key.iter().zip(end.iter()).enumerate() {
        match e {
            RangeDatum::MinValue => return Ordering::Greater,
            RangeDatum::MaxValue => return Ordering::Less,
            RangeDatum::Value(v) => {
                let coll = collations.get(idx).and_then(Option::as_ref);
                match k.total_cmp_with(v, coll) {
                    Ordering::Equal => {}
                    other => return other,
                }
            }
        }
    }
    Ordering::Equal
}

/// Compare two range ends, column by column (`MINVALUE` < value < `MAXVALUE`).
fn cmp_range_ends(a: &[RangeDatum], b: &[RangeDatum]) -> Ordering {
    cmp_range_ends_with(a, b, &[])
}

fn cmp_range_ends_with(
    a: &[RangeDatum],
    b: &[RangeDatum],
    collations: &[Option<super::collation::CollationSpec>],
) -> Ordering {
    for (idx, (x, y)) in a.iter().zip(b.iter()).enumerate() {
        let ord = match (x, y) {
            (RangeDatum::MinValue, RangeDatum::MinValue) | (RangeDatum::MaxValue, RangeDatum::MaxValue) => {
                // Columns after MINVALUE/MAXVALUE do not matter.
                return Ordering::Equal;
            }
            (RangeDatum::MinValue, _) | (_, RangeDatum::MaxValue) => Ordering::Less,
            (_, RangeDatum::MinValue) | (RangeDatum::MaxValue, _) => Ordering::Greater,
            (RangeDatum::Value(p), RangeDatum::Value(q)) => {
                let coll = collations.get(idx).and_then(Option::as_ref);
                p.total_cmp_with(q, coll)
            }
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
// PostgreSQL 18 Jenkins lookup3 extended hash & hash_combine64 (Gap L)
// ---------------------------------------------------------------------------

/// PostgreSQL `HASH_PARTITION_SEED` (`partbounds.c`).
pub const PG_HASH_PARTITION_SEED: u64 = 0x7A5B_2236_7996_DCFD;
/// PostgreSQL `hash_combine64` magic constant (`src/include/common/hashfn.h`).
const PG_HASH_COMBINE64_MAGIC: u64 = 0x49a0_f4dd_15e5_a8e3;
/// `DATE '2000-01-01'` in `chrono::Datelike::num_days_from_ce()`.
const PG_EPOCH_CE_DAYS: i32 = 730_120;
/// `TIMESTAMP '2000-01-01 00:00:00'` in Unix microseconds.
const PG_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;

#[inline]
fn pg_mix(a: &mut u32, b: &mut u32, c: &mut u32) {
    *a = a.wrapping_sub(*c);
    *a ^= c.rotate_left(4);
    *c = c.wrapping_add(*b);
    *b = b.wrapping_sub(*a);
    *b ^= a.rotate_left(6);
    *a = a.wrapping_add(*c);
    *c = c.wrapping_sub(*b);
    *c ^= b.rotate_left(8);
    *b = b.wrapping_add(*a);
    *a = a.wrapping_sub(*c);
    *a ^= c.rotate_left(16);
    *c = c.wrapping_add(*b);
    *b = b.wrapping_sub(*a);
    *b ^= a.rotate_left(19);
    *a = a.wrapping_add(*c);
    *c = c.wrapping_sub(*b);
    *c ^= b.rotate_left(4);
    *b = b.wrapping_add(*a);
}

#[inline]
fn pg_final(a: &mut u32, b: &mut u32, c: &mut u32) {
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(14));
    *a ^= *c;
    *a = a.wrapping_sub(c.rotate_left(11));
    *b ^= *a;
    *b = b.wrapping_sub(a.rotate_left(25));
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(16));
    *a ^= *c;
    *a = a.wrapping_sub(c.rotate_left(4));
    *b ^= *a;
    *b = b.wrapping_sub(a.rotate_left(14));
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(24));
}

/// PostgreSQL `hash_uint32_extended`.
pub fn pg_hash_uint32_extended(k: u32, seed: u64) -> u64 {
    let init = 0x9e37_79b9u32.wrapping_add(4).wrapping_add(3_923_095);
    let (mut a, mut b, mut c) = (init, init, init);
    if seed != 0 {
        a = a.wrapping_add((seed >> 32) as u32);
        b = b.wrapping_add(seed as u32);
        pg_mix(&mut a, &mut b, &mut c);
    }
    a = a.wrapping_add(k);
    pg_final(&mut a, &mut b, &mut c);
    (u64::from(b) << 32) | u64::from(c)
}

/// PostgreSQL `hash_bytes_extended` (little-endian Jenkins lookup3).
pub fn pg_hash_bytes_extended(data: &[u8], seed: u64) -> u64 {
    let total_len = data.len();
    let init = 0x9e37_79b9u32
        .wrapping_add(u32::try_from(total_len).unwrap_or(u32::MAX))
        .wrapping_add(3_923_095);
    let (mut a, mut b, mut c) = (init, init, init);
    if seed != 0 {
        a = a.wrapping_add((seed >> 32) as u32);
        b = b.wrapping_add(seed as u32);
        pg_mix(&mut a, &mut b, &mut c);
    }
    let (chunks, rem) = data.as_chunks::<12>();
    for chunk in chunks {
        let [b0, b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11] = *chunk;
        a = a.wrapping_add(u32::from_le_bytes([b0, b1, b2, b3]));
        b = b.wrapping_add(u32::from_le_bytes([b4, b5, b6, b7]));
        c = c.wrapping_add(u32::from_le_bytes([b8, b9, b10, b11]));
        pg_mix(&mut a, &mut b, &mut c);
    }
    let byte = |idx: usize| u32::from(rem.get(idx).copied().unwrap_or(0));
    c = c
        .wrapping_add(byte(10) << 24)
        .wrapping_add(byte(9) << 16)
        .wrapping_add(byte(8) << 8);
    b = b
        .wrapping_add(byte(7) << 24)
        .wrapping_add(byte(6) << 16)
        .wrapping_add(byte(5) << 8)
        .wrapping_add(byte(4));
    a = a
        .wrapping_add(byte(3) << 24)
        .wrapping_add(byte(2) << 16)
        .wrapping_add(byte(1) << 8)
        .wrapping_add(byte(0));
    pg_final(&mut a, &mut b, &mut c);
    (u64::from(b) << 32) | u64::from(c)
}

/// PostgreSQL `hashint8extended`.
pub fn pg_hash_int64_extended(val: i64, seed: u64) -> u64 {
    let uv = val as u64;
    let hi = (uv >> 32) as u32;
    let lohalf = (uv as u32) ^ if val < 0 { !hi } else { hi };
    pg_hash_uint32_extended(lohalf, seed)
}

/// PostgreSQL `hash_numeric_extended` (base-10000 digits LE, weight XOR, sign ignored).
pub fn pg_hash_numeric_extended(d: &rust_decimal::Decimal, seed: u64) -> u64 {
    let norm = d.abs().normalize();
    if norm.is_zero() {
        return seed.wrapping_sub(1);
    }
    let scale = i32::try_from(norm.scale()).unwrap_or(0);
    let mut digits_str = norm.mantissa().to_string();
    let mut exp = -scale;
    let rem = exp.rem_euclid(4);
    if rem != 0 {
        for _ in 0..rem {
            digits_str.push('0');
        }
        exp -= rem;
    }
    let pad = (4 - (digits_str.len() % 4)) % 4;
    let mut padded = Vec::with_capacity(pad + digits_str.len());
    padded.resize(pad, b'0');
    padded.extend_from_slice(digits_str.as_bytes());
    let mut nbase: Vec<i16> = Vec::with_capacity(padded.len() / 4);
    for chunk in padded.as_chunks::<4>().0 {
        let v = i16::from(chunk[0] - b'0') * 1000
            + i16::from(chunk[1] - b'0') * 100
            + i16::from(chunk[2] - b'0') * 10
            + i16::from(chunk[3] - b'0');
        nbase.push(v);
    }
    let Some(start) = nbase.iter().position(|&x| x != 0) else {
        return seed.wrapping_sub(1);
    };
    let Some(last) = nbase.iter().rposition(|&x| x != 0) else {
        return seed.wrapping_sub(1);
    };
    let weight = (i32::try_from(nbase.len()).unwrap_or(1) - 1) + exp.div_euclid(4) - i32::try_from(start).unwrap_or(0);
    let trimmed = nbase.get(start..=last).unwrap_or_default();
    if trimmed.is_empty() {
        return seed.wrapping_sub(1);
    }
    let mut raw = Vec::with_capacity(trimmed.len() * 2);
    for &digit in trimmed {
        raw.extend_from_slice(&digit.to_le_bytes());
    }
    pg_hash_bytes_extended(&raw, seed) ^ (i64::from(weight) as u64)
}

/// PostgreSQL `hash_combine64` (`src/include/common/hashfn.h`).
#[inline]
pub fn pg_hash_combine64(a: u64, b: u64) -> u64 {
    a ^ b
        .wrapping_add(PG_HASH_COMBINE64_MAGIC)
        .wrapping_add(a << 54)
        .wrapping_add(a >> 7)
}

fn pg_hash_datum(datum: &KeyDatum) -> Option<u64> {
    match datum {
        KeyDatum::Null => None,
        KeyDatum::Bool(b) => Some(pg_hash_uint32_extended(u32::from(*b), PG_HASH_PARTITION_SEED)),
        KeyDatum::Int(i) => Some(pg_hash_int64_extended(*i, PG_HASH_PARTITION_SEED)),
        KeyDatum::Float(f) => {
            if *f == 0.0 {
                Some(PG_HASH_PARTITION_SEED)
            } else {
                Some(pg_hash_bytes_extended(&f.to_le_bytes(), PG_HASH_PARTITION_SEED))
            }
        }
        KeyDatum::Numeric(d) => Some(pg_hash_numeric_extended(d, PG_HASH_PARTITION_SEED)),
        KeyDatum::Text(s) => Some(pg_hash_bytes_extended(s.as_bytes(), PG_HASH_PARTITION_SEED)),
        KeyDatum::Bytes(b) => Some(pg_hash_bytes_extended(b, PG_HASH_PARTITION_SEED)),
        KeyDatum::Date(ce_days) => Some(pg_hash_uint32_extended(
            (ce_days - PG_EPOCH_CE_DAYS) as u32,
            PG_HASH_PARTITION_SEED,
        )),
        KeyDatum::Time(us) => Some(pg_hash_int64_extended(*us, PG_HASH_PARTITION_SEED)),
        KeyDatum::Timestamp(unix_us) => Some(pg_hash_int64_extended(
            unix_us - PG_EPOCH_UNIX_MICROS,
            PG_HASH_PARTITION_SEED,
        )),
        KeyDatum::Uuid(u) => Some(pg_hash_bytes_extended(u, PG_HASH_PARTITION_SEED)),
    }
}

/// Hash a partition key using the table's persisted [`PartitionHashMode`].
pub fn partition_hash_with_mode(values: &[KeyDatum], _key_types: &[DataType], mode: PartitionHashMode) -> u64 {
    match mode {
        PartitionHashMode::HeliosV1 => partition_hash(values),
        PartitionHashMode::Postgres => {
            let mut row_hash = 0u64;
            for datum in values {
                if let Some(h) = pg_hash_datum(datum) {
                    row_hash = pg_hash_combine64(row_hash, h);
                }
            }
            row_hash
        }
    }
}

// ---------------------------------------------------------------------------
// Parsing: PARTITION BY and bounds
// ---------------------------------------------------------------------------

/// Parsed MySQL subpartition clause (`SUBPARTITION BY HASH|KEY (cols) SUBPARTITIONS N`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MySqlSubpartitionSpec {
    pub strategy: PartitionStrategy,
    pub columns: Vec<String>,
    pub count: usize,
}

/// One inline partition generated from MySQL-style `PARTITION BY ... (...)` / `PARTITIONS N`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MySqlInlinePartition {
    /// Explicit partition name, or `None` for auto-named `HASH PARTITIONS N` (`<table>_p{i}`).
    pub name: Option<String>,
    /// Canonical PostgreSQL bound clause (`FOR VALUES FROM ... TO ...`, `IN ...`, or `WITH ...`).
    pub bound_sql: String,
}

/// Parsed MySQL inline partition specification attached to `PARTITION BY`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MySqlInlineSpec {
    pub partitions: Vec<MySqlInlinePartition>,
    pub subpartition: Option<MySqlSubpartitionSpec>,
}

/// One parsed item inside `PARTITION BY (...)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedKeyItem {
    /// Plain column name (quotes removed, unquoted folded), or `None` for an expression key.
    pub column: Option<String>,
    /// Raw SQL expression text when `column` is `None`.
    pub expr_sql: Option<String>,
    /// Optional explicit `COLLATE <name>`.
    pub collation: Option<String>,
    /// Optional trailing operator class name (e.g. `text_pattern_ops`).
    pub opclass: Option<String>,
}

/// Step width for `PARTITION BY RANGE (col) INTERVAL (...)` (Wave P6 Gap N).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum IntervalStep {
    /// Fixed number of seconds (must be a positive multiple of `86_400` for `DATE` columns).
    Seconds(i64),
    /// Fixed number of calendar months (year = 12 months).
    Months(i32),
    /// Positive integer bucket width (`INT2`/`INT4`/`INT8`).
    Numeric(i64),
}

impl IntervalStep {
    /// Render as canonical SQL snippet inside `INTERVAL (...)`.
    pub fn to_sql(&self) -> String {
        match self {
            IntervalStep::Seconds(s) if s % 86_400 == 0 => {
                let d = s / 86_400;
                if d == 1 {
                    "'1 day'".to_string()
                } else {
                    format!("'{d} days'")
                }
            }
            IntervalStep::Seconds(s) if s % 3_600 == 0 => {
                let h = s / 3_600;
                format!("'{h} hours'")
            }
            IntervalStep::Seconds(s) => format!("'{s} seconds'"),
            IntervalStep::Months(m) if m % 12 == 0 => {
                let y = m / 12;
                if y == 1 {
                    "'1 year'".to_string()
                } else {
                    format!("'{y} years'")
                }
            }
            IntervalStep::Months(m) => {
                if *m == 1 {
                    "'1 month'".to_string()
                } else {
                    format!("'{m} months'")
                }
            }
            IntervalStep::Numeric(n) => n.to_string(),
        }
    }
}

/// Automatic partition creation rule (Wave P6 Gap N).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartitionAutoSpec {
    /// `LIST (col) AUTOMATIC` / `AUTO LIST (col)`: materialize one child per distinct key value.
    AutoList,
    /// `RANGE (col) INTERVAL (<step>)`: materialize aligned `[lo, hi)` bucket children on demand.
    Interval {
        /// Bucket width.
        step: IntervalStep,
    },
}

/// Lifecycle temperature tier for a partition (Wave P6 Gap O).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartitionTier {
    /// Full-recall active index tier (default `F32`).
    Hot,
    /// Quantized NVMe/compact tier (`PQ_I8`, `I8`, or `F16`).
    Warm,
    /// Cold tier: HNSW index unloaded; table rows & SMFI remain queryable.
    Cold,
    /// Past expiry threshold: eligible for O(1) `DROP TABLE`.
    Expired,
}

impl PartitionTier {
    /// Canonical uppercase label.
    pub fn as_str(self) -> &'static str {
        match self {
            PartitionTier::Hot => "HOT",
            PartitionTier::Warm => "WARM",
            PartitionTier::Cold => "COLD",
            PartitionTier::Expired => "EXPIRED",
        }
    }

    /// Parse tier keyword (case-insensitive).
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "HOT" => Some(PartitionTier::Hot),
            "WARM" => Some(PartitionTier::Warm),
            "COLD" => Some(PartitionTier::Cold),
            "EXPIRED" => Some(PartitionTier::Expired),
            _ => None,
        }
    }
}

/// Vector index precision policy for a lifecycle tier (Wave P6 Gap O).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TierPrecision {
    /// Exact 32-bit float vectors in HNSW.
    F32,
    /// IEEE-754 half-precision rerank vectors.
    F16,
    /// Symmetric per-vector int8 scalar quantization.
    I8,
    /// Product quantization + int8 rerank vectors.
    PqI8,
    /// HNSW index unloaded; SMFI & exact SQL scan only.
    SmfiOnly,
}

impl TierPrecision {
    /// Canonical uppercase label.
    pub fn as_str(self) -> &'static str {
        match self {
            TierPrecision::F32 => "F32",
            TierPrecision::F16 => "F16",
            TierPrecision::I8 => "I8",
            TierPrecision::PqI8 => "PQ_I8",
            TierPrecision::SmfiOnly => "SMFI_ONLY",
        }
    }

    /// Parse precision keyword (case-insensitive).
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "F32" => Some(TierPrecision::F32),
            "F16" => Some(TierPrecision::F16),
            "I8" => Some(TierPrecision::I8),
            "PQ_I8" | "PQI8" | "PQ" => Some(TierPrecision::PqI8),
            "SMFI_ONLY" | "SMFI" => Some(TierPrecision::SmfiOnly),
            _ => None,
        }
    }
}

/// Declarative per-parent lifecycle policy (Wave P6 Gap O).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionLifecyclePolicy {
    /// Threshold age (seconds) annotated for `HOT`.
    pub hot_after_secs: Option<i64>,
    /// Vector precision used in `HOT`.
    pub hot_precision: TierPrecision,
    /// Demote to `WARM` once partition upper bound is at least this old (seconds).
    pub warm_after_secs: Option<i64>,
    /// Vector precision used in `WARM`.
    pub warm_precision: TierPrecision,
    /// Demote to `COLD` (`SMFI_ONLY`) once partition upper bound is at least this old (seconds).
    pub cold_after_secs: Option<i64>,
    /// Drop partition (`O(1)`) once partition upper bound is at least this old (seconds).
    pub expire_after_secs: Option<i64>,
}

impl PartitionLifecyclePolicy {
    /// Format as concise SQL policy summary.
    pub fn to_sql(&self) -> String {
        let mut parts = Vec::new();
        if let Some(s) = self.hot_after_secs {
            parts.push(format!("HOT '{s}s' PRECISION {}", self.hot_precision.as_str()));
        }
        if let Some(s) = self.warm_after_secs {
            parts.push(format!("WARM '{s}s' PRECISION {}", self.warm_precision.as_str()));
        }
        if let Some(s) = self.cold_after_secs {
            parts.push(format!("COLD '{s}s' SMFI_ONLY"));
        }
        if let Some(s) = self.expire_after_secs {
            parts.push(format!("EXPIRE '{s}s'"));
        }
        parts.join(", ")
    }
}

/// Persisted tier state for one partition child (Wave P6 Gap O).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionTierState {
    /// Current lifecycle tier.
    pub tier: PartitionTier,
    /// Current vector precision policy.
    pub precision: TierPrecision,
    /// Last transition timestamp (Unix seconds UTC).
    pub updated_at_unix_secs: i64,
}

/// Parsed `PARTITION BY COMMUNITY (...)` clause before `edges` column resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCommunitySpec {
    /// Entity column name.
    pub column: String,
    /// Partition count (`2..=1024`, default `8`).
    pub partitions: u32,
    /// Edges table name as written (may be schema-qualified).
    pub edges: String,
    /// Optional explicit `(from, to [, weight])` column names.
    pub explicit_cols: Option<(String, String, Option<String>)>,
}

/// Parsed `ALTER TABLE [IF EXISTS] [ONLY] <name> REBALANCE PARTITIONS ...` command (`RS-18`, `S-29`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebalanceCommand {
    /// Target table name as written.
    pub table: String,
    /// Whether `IF EXISTS` was present.
    pub if_exists: bool,
    /// Optional `PARTITIONS m` resize (`S-29`).
    pub partitions: Option<u32>,
    /// Optional `USING <algo>` keyword as written (validated per strategy in `RS-18`).
    pub algorithm_raw: Option<String>,
}

/// What `CREATE TABLE … PARTITION BY …` declares, as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionByClause {
    /// RANGE, LIST or HASH.
    pub strategy: PartitionStrategy,
    /// Key column names as written (empty string for expression key slots).
    pub columns: Vec<String>,
    /// Full per-item descriptors (expressions, collations, opclasses).
    pub items: Vec<ParsedKeyItem>,
    /// True when a MySQL-style inline partition list or `PARTITIONS n` follows.
    pub mysql_style: bool,
    /// Parsed MySQL inline partition definitions, when present.
    pub mysql_inline: Option<MySqlInlineSpec>,
    /// Automatic partition creation spec (`AUTO LIST` / `LIST ... AUTOMATIC` / `RANGE ... INTERVAL`).
    pub auto_spec: Option<PartitionAutoSpec>,
    /// Optional lifecycle/TTL tier policy (`LIFECYCLE (...)`).
    pub lifecycle: Option<PartitionLifecyclePolicy>,
    /// Optional `PARTITION BY VECTOR (...)` configuration (Wave P7 Gap P).
    pub vector_spec: Option<VectorPartitionSpec>,
    /// Optional `SUBPARTITION BY VECTOR (...)` configuration (Wave P7 Gap P).
    pub vector_subpartition: Option<VectorPartitionSpec>,
    /// Optional FK name or column name for `PARTITION BY REFERENCE (<fk>)` (Wave P7 Gap Q).
    pub reference_fk: Option<String>,
    /// Optional `PARTITION BY HILBERT` / `ZORDER` configuration (Wave P8 Gap R).
    pub curve_spec: Option<CurveSpec>,
    /// Optional `PARTITION BY COMMUNITY (...)` configuration (Wave P8 Gap S).
    pub community_spec: Option<ParsedCommunitySpec>,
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
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                let mut cdepth = 1usize;
                while cdepth > 0 && i < bytes.len() {
                    if bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'*') {
                        cdepth += 1;
                        i += 2;
                    } else if bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/') {
                        cdepth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                continue;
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
    let clean = super::parser::Parser::strip_sql_comments(sql);
    let at = partition_by_offset(&clean)?;
    let after = clean.get(at + "PARTITION".len()..)?;
    strip_keyword(after, "BY").map(parse_partition_by)
}

/// Can `sql` say anything about partitions? A quick look; `true` for more than that.
pub fn mentions_partition(sql: &str) -> bool {
    sql.as_bytes()
        .windows("PARTITION".len())
        .any(|word| word.eq_ignore_ascii_case(b"PARTITION"))
}

fn skip_ws_and_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(after_dash) = s.strip_prefix("--") {
            match after_dash.find('\n') {
                Some(nl) => s = after_dash.get(nl + 1..).unwrap_or_default(),
                None => return "",
            }
        } else if let Some(after_open) = s.strip_prefix("/*") {
            let bytes = after_open.as_bytes();
            let mut depth = 1usize;
            let mut i = 0usize;
            while depth > 0 && i < bytes.len() {
                if bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if depth > 0 {
                return "";
            }
            s = after_open.get(i..).unwrap_or_default();
        } else {
            return s;
        }
    }
}

/// Byte offset of the `PARTITION BY` clause of a `CREATE TABLE` / `ALTER
/// TABLE` statement (outside parentheses, quotes and comments), if it has one.
pub fn partition_by_offset(sql: &str) -> Option<usize> {
    let trimmed = skip_ws_and_comments(sql);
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

fn parse_key_item(raw: &str) -> Result<ParsedKeyItem> {
    let item = raw.trim();
    if item.is_empty() {
        return Err(Error::sql_parse("empty partition key element"));
    }
    // Split off trailing `<opclass>` and `COLLATE <name>` at paren depth 0.
    let mut collation: Option<String> = None;
    let mut opclass: Option<String> = None;
    let mut base = item;

    if let Some(coll_pos) = find_top_level_keyword(base, "COLLATE", 0) {
        let after_coll = base.get(coll_pos + "COLLATE".len()..).unwrap_or_default().trim();
        let (coll_name, rest) = read_sql_ident_or_quoted(after_coll)
            .ok_or_else(|| Error::sql_parse(format!("invalid COLLATE name in partition key \"{item}\"")))?;
        collation = Some(coll_name);
        let rest = rest.trim();
        if !rest.is_empty() {
            if rest.bytes().all(is_ident_byte) {
                opclass = Some(rest.to_lowercase());
            } else {
                return Err(Error::sql_parse(format!(
                    "unexpected trailing tokens in partition key \"{item}\""
                )));
            }
        }
        base = base.get(..coll_pos).unwrap_or_default().trim();
    } else if !base.starts_with('"') && !base.contains(')') && base.contains(char::is_whitespace) {
        // Plain `col opclass` (must have two bare identifier tokens; otherwise treat as expression).
        let tokens: Vec<&str> = base.split_whitespace().collect();
        if let [first, second] = tokens.as_slice() {
            if first.bytes().all(is_ident_byte)
                && second.bytes().all(is_ident_byte)
                && !second.eq_ignore_ascii_case("COLLATE")
            {
                base = first;
                opclass = Some(second.to_lowercase());
            }
        }
    } else if let Some(last_close) = base.rfind(')') {
        let tail = base.get(last_close + 1..).unwrap_or_default().trim();
        // `lower(s) text_pattern_ops`; `(a) ISNULL` is an expression.
        if tail.bytes().all(is_ident_byte) && tail.to_ascii_lowercase().ends_with("_ops") {
            opclass = Some(tail.to_lowercase());
            base = base.get(..=last_close).unwrap_or_default().trim();
        }
    }

    // Determine whether `base` is a plain column name or an expression.
    if let Some(quoted) = base.strip_prefix('"') {
        if let Some(end) = quoted.find('"') {
            if quoted.get(end + 1..).is_some_and(|r| r.trim().is_empty()) {
                return Ok(ParsedKeyItem {
                    column: Some(quoted.get(..end).unwrap_or_default().to_string()),
                    expr_sql: None,
                    collation,
                    opclass,
                });
            }
        }
    } else if base.bytes().all(is_ident_byte) && !base.is_empty() {
        return Ok(ParsedKeyItem {
            column: Some(base.to_lowercase()),
            expr_sql: None,
            collation,
            opclass,
        });
    }

    // Strip redundant outer wrapping parentheses around an expression `(a + 1)` -> `a + 1`
    // while keeping function calls `lower(email)` intact.
    let mut expr_sql = base.to_string();
    while expr_sql.starts_with('(') {
        if let Some((inner, rest)) = take_parenthesized(&expr_sql) {
            if rest.trim().is_empty() {
                expr_sql = inner.trim().to_string();
                continue;
            }
        }
        break;
    }
    Ok(ParsedKeyItem {
        column: None,
        expr_sql: Some(expr_sql),
        collation,
        opclass,
    })
}

fn read_sql_ident_or_quoted(s: &str) -> Option<(String, &str)> {
    let s = s.trim_start();
    if let Some(q) = s.strip_prefix('"') {
        let bytes = q.as_bytes();
        let mut out = String::new();
        let mut i = 0usize;
        while i < bytes.len() {
            if bytes.get(i) == Some(&b'"') {
                if bytes.get(i + 1) == Some(&b'"') {
                    out.push('"');
                    i += 2;
                    continue;
                }
                return Some((out, q.get(i + 1..)?));
            }
            let ch = q.get(i..)?.chars().next()?;
            out.push(ch);
            i += ch.len_utf8();
        }
        None
    } else {
        let len = s.bytes().take_while(|b| is_ident_byte(*b) || *b == b'-').count();
        if len == 0 {
            return None;
        }
        Some((s.get(..len)?.to_string(), s.get(len..)?))
    }
}

fn parse_mysql_subpartition_by(rest: &str) -> Result<(MySqlSubpartitionSpec, &str)> {
    let after_sp = strip_keyword(rest, "SUBPARTITION")
        .ok_or_else(|| Error::sql_parse("expected SUBPARTITION"))?;
    let after_by = strip_keyword(after_sp, "BY")
        .ok_or_else(|| Error::sql_parse("expected BY after SUBPARTITION"))?;
    let (sp_strat, after_strat) = if let Some(r) = strip_keyword(after_by, "HASH") {
        (PartitionStrategy::Hash, r)
    } else if let Some(r) = strip_keyword(after_by, "KEY") {
        (PartitionStrategy::Hash, r)
    } else {
        return Err(Error::sql_parse(
            "MySQL inline SUBPARTITION BY supports HASH or KEY",
        ));
    };
    let (sp_inner, after_cols) = take_parenthesized(after_strat)
        .ok_or_else(|| Error::sql_parse("SUBPARTITION BY needs a parenthesized column list"))?;
    let sp_cols: Vec<String> = split_top_level(sp_inner)
        .into_iter()
        .map(|c| c.trim().trim_matches('"').to_lowercase())
        .filter(|c| !c.is_empty())
        .collect();
    let after_cnt_kw = strip_keyword(after_cols, "SUBPARTITIONS")
        .ok_or_else(|| Error::sql_parse("expected SUBPARTITIONS <count> after SUBPARTITION BY"))?;
    let after_cnt_kw = after_cnt_kw.trim_start();
    let n_len = after_cnt_kw.bytes().take_while(|b| b.is_ascii_digit()).count();
    let count: usize = after_cnt_kw
        .get(..n_len)
        .and_then(|d| d.parse().ok())
        .filter(|&c| c >= 1)
        .ok_or_else(|| Error::sql_parse("SUBPARTITIONS count must be a positive integer"))?;
    let tail = after_cnt_kw.get(n_len..).unwrap_or_default().trim_start();
    Ok((
        MySqlSubpartitionSpec {
            strategy: sp_strat,
            columns: sp_cols,
            count,
        },
        tail,
    ))
}

fn reject_trailing_mysql_subpartition(tail: &str, before_clause: &str) -> Result<()> {
    let (sub, _) = parse_mysql_subpartition_by(tail)?;
    for item in &sub.columns {
        super::partition_transform::mysql_item(item)?;
    }
    Err(Error::sql_parse(format!(
        "SUBPARTITION BY must precede {before_clause}"
    )))
}

fn parse_mysql_inline(strategy: PartitionStrategy, tail: &str) -> Result<Option<MySqlInlineSpec>> {
    let mut rest = tail.trim_start();
    if rest.is_empty() || rest.starts_with(';') {
        return Ok(None);
    }
    let mut subpartition: Option<MySqlSubpartitionSpec> = None;
    if strip_keyword(rest, "SUBPARTITION").is_some() {
        let (spec, after_sub) = parse_mysql_subpartition_by(rest)?;
        subpartition = Some(spec);
        rest = after_sub;
    }

    if let Some(after_p) = strip_keyword(rest, "PARTITIONS") {
        if strategy != PartitionStrategy::Hash {
            return Err(Error::sql_parse(
                "PARTITIONS <n> is only valid with HASH or KEY partitioning",
            ));
        }
        let after_p = after_p.trim_start();
        let n_len = after_p.bytes().take_while(|b| b.is_ascii_digit()).count();
        let n: u64 = after_p
            .get(..n_len)
            .and_then(|d| d.parse().ok())
            .filter(|&c| c >= 1)
            .ok_or_else(|| Error::sql_parse("PARTITIONS count must be a positive integer"))?;
        let after_count_raw = after_p.get(n_len..).unwrap_or_default();
        let after_count_clean = super::parser::Parser::strip_sql_comments(after_count_raw);
        let after_count = after_count_clean.trim_start();
        if strip_keyword(after_count, "SUBPARTITION").is_some() {
            reject_trailing_mysql_subpartition(after_count, "PARTITIONS <n>")?;
        }
        nothing_follows("PARTITIONS <n>", after_count)?;
        let partitions = (0..n)
            .map(|i| MySqlInlinePartition {
                name: None,
                bound_sql: format!("FOR VALUES WITH (modulus {n}, remainder {i})"),
            })
            .collect();
        return Ok(Some(MySqlInlineSpec {
            partitions,
            subpartition,
        }));
    }

    if !rest.starts_with('(') {
        if let Some(sub) = &subpartition {
            for item in &sub.columns {
                super::partition_transform::mysql_item(item)?;
            }
            return Err(Error::sql_parse(
                "SUBPARTITION BY requires an inline partition list (...) or PARTITIONS <n>",
            ));
        }
        return Ok(None);
    }
    let (list_inner, after_list) = take_parenthesized(rest)
        .ok_or_else(|| Error::sql_parse("unclosed inline partition list"))?;
    let after_list_clean = super::parser::Parser::strip_sql_comments(after_list);
    let after_list_trimmed = after_list_clean.trim_start();
    if strip_keyword(after_list_trimmed, "SUBPARTITION").is_some() {
        reject_trailing_mysql_subpartition(after_list_trimmed, "the inline partition list (...)")?;
    }
    nothing_follows("inline partition list (...)", after_list_trimmed)?;
    let defs = split_top_level(list_inner);
    if defs.is_empty() || defs.iter().all(|d| d.trim().is_empty()) {
        return Err(Error::sql_parse("inline partition list cannot be empty"));
    }

    let mut seen_names = std::collections::HashSet::new();
    let mut partitions = Vec::with_capacity(defs.len());
    let mut prev_upper: Option<String> = None;

    for (idx, def) in defs.iter().enumerate() {
        let after_kw = strip_keyword(def, "PARTITION")
            .ok_or_else(|| Error::sql_parse(format!("expected PARTITION in inline definition \"{def}\"")))?;
        let (pname, after_name) = read_sql_ident_or_quoted(after_kw)
            .ok_or_else(|| Error::sql_parse(format!("missing partition name in \"{def}\"")))?;
        let norm_name = pname.to_lowercase();
        if !seen_names.insert(norm_name.clone()) {
            return Err(Error::sql_state(
                "42P07",
                format!("relation \"{norm_name}\" already exists"),
            ));
        }
        let after_name = after_name.trim();
        let bound_sql = match strategy {
            PartitionStrategy::Range => {
                let after_less = strip_keyword(after_name, "VALUES")
                    .and_then(|r| strip_keyword(r, "LESS"))
                    .and_then(|r| strip_keyword(r, "THAN"))
                    .ok_or_else(|| {
                        Error::sql_parse(format!("expected VALUES LESS THAN (...) in \"{def}\""))
                    })?
                    .trim();
                let (upper_raw, tail) = if let Some((inner, rest)) = take_parenthesized(after_less) {
                    (inner.trim().to_string(), rest)
                } else if let Some(rest) = strip_keyword(after_less, "MAXVALUE") {
                    ("MAXVALUE".to_string(), rest)
                } else {
                    return Err(Error::sql_parse(format!(
                        "expected (<bound>) or MAXVALUE after VALUES LESS THAN in \"{def}\""
                    )));
                };
                if !tail.trim().is_empty() {
                    return Err(Error::sql_parse(format!(
                        "unexpected trailing tokens \"{}\" in inline partition definition \"{def}\"",
                        tail.trim()
                    )));
                }
                let upper_arity = split_top_level(&upper_raw).len().max(1);
                let from_sql = match &prev_upper {
                    None => vec!["MINVALUE"; upper_arity].join(", "),
                    Some(prev) => prev.clone(),
                };
                prev_upper = Some(upper_raw.clone());
                format!("FOR VALUES FROM ({from_sql}) TO ({upper_raw})")
            }
            PartitionStrategy::List => {
                let after_in = strip_keyword(after_name, "VALUES")
                    .and_then(|r| strip_keyword(r, "IN"))
                    .ok_or_else(|| Error::sql_parse(format!("expected VALUES IN (...) in \"{def}\"")))?;
                let (inner, tail) = take_parenthesized(after_in)
                    .ok_or_else(|| Error::sql_parse(format!("VALUES IN needs parenthesized list in \"{def}\"")))?;
                if !tail.trim().is_empty() {
                    return Err(Error::sql_parse(format!(
                        "unexpected trailing tokens \"{}\" in inline partition definition \"{def}\"",
                        tail.trim()
                    )));
                }
                format!("FOR VALUES IN ({})", inner.trim())
            }
            PartitionStrategy::Hash => {
                if !after_name.is_empty() {
                    return Err(Error::sql_parse(format!(
                        "unexpected trailing tokens \"{after_name}\" in inline partition definition \"{def}\""
                    )));
                }
                let total = defs.len() as u64;
                format!("FOR VALUES WITH (modulus {total}, remainder {idx})")
            }
            PartitionStrategy::Vector
            | PartitionStrategy::Reference
            | PartitionStrategy::Hilbert
            | PartitionStrategy::Zorder
            | PartitionStrategy::Community => {
                return Err(unsupported(format!(
                    "MySQL inline partition definitions with {} strategy",
                    strategy.keyword()
                )));
            }
        };
        partitions.push(MySqlInlinePartition {
            name: Some(norm_name),
            bound_sql,
        });
    }

    Ok(Some(MySqlInlineSpec {
        partitions,
        subpartition,
    }))
}

/// Parse an `INTERVAL (...)` step expression (positive numeric width or duration literal).
pub fn parse_interval_step(raw: &str) -> Result<IntervalStep> {
    let trimmed = raw.trim();
    let trimmed = strip_keyword(trimmed, "INTERVAL").map(str::trim).unwrap_or(trimmed);
    if trimmed.is_empty() {
        return Err(Error::sql_state("22023", "INTERVAL step cannot be empty"));
    }
    if !(trimmed.starts_with('\'') && trimmed.ends_with('\'')) {
        let num = trimmed.parse::<i64>().map_err(|_| {
            Error::sql_state(
                "22023",
                format!("invalid INTERVAL step \"{raw}\" (expected positive integer or quoted duration)"),
            )
        })?;
        if num <= 0 {
            return Err(Error::sql_state("22023", "INTERVAL step must be greater than zero"));
        }
        return Ok(IntervalStep::Numeric(num));
    }
    let inner = trimmed.get(1..trimmed.len().saturating_sub(1)).unwrap_or_default().trim();
    let parts: Vec<&str> = inner.split_whitespace().collect();
    let (qty_str, unit_str) = match parts.as_slice() {
        [q, u] => (*q, *u),
        [single] => {
            let cut = single
                .bytes()
                .take_while(|b| b.is_ascii_digit() || *b == b'-')
                .count();
            (
                single.get(..cut).unwrap_or_default(),
                single.get(cut..).unwrap_or_default(),
            )
        }
        _ => {
            return Err(Error::sql_state(
                "22023",
                format!("invalid INTERVAL duration \"{inner}\""),
            ))
        }
    };
    let qty = qty_str
        .parse::<i64>()
        .map_err(|_| Error::sql_state("22023", format!("invalid INTERVAL quantity \"{qty_str}\"")))?;
    if qty <= 0 {
        return Err(Error::sql_state("22023", "INTERVAL duration must be greater than zero"));
    }
    match unit_str.to_ascii_lowercase().as_str() {
        "s" | "sec" | "secs" | "second" | "seconds" => Ok(IntervalStep::Seconds(qty)),
        "m" | "min" | "mins" | "minute" | "minutes" => Ok(IntervalStep::Seconds(
            qty.checked_mul(60)
                .ok_or_else(|| Error::sql_state("22023", "INTERVAL duration overflow"))?,
        )),
        "h" | "hr" | "hrs" | "hour" | "hours" => Ok(IntervalStep::Seconds(
            qty.checked_mul(3_600)
                .ok_or_else(|| Error::sql_state("22023", "INTERVAL duration overflow"))?,
        )),
        "d" | "day" | "days" => Ok(IntervalStep::Seconds(
            qty.checked_mul(86_400)
                .ok_or_else(|| Error::sql_state("22023", "INTERVAL duration overflow"))?,
        )),
        "w" | "week" | "weeks" => Ok(IntervalStep::Seconds(
            qty.checked_mul(7 * 86_400)
                .ok_or_else(|| Error::sql_state("22023", "INTERVAL duration overflow"))?,
        )),
        "mo" | "mon" | "mons" | "month" | "months" => {
            let m = i32::try_from(qty).map_err(|_| Error::sql_state("22023", "INTERVAL months overflow"))?;
            Ok(IntervalStep::Months(m))
        }
        "y" | "yr" | "yrs" | "year" | "years" => {
            let m = i32::try_from(qty)
                .ok()
                .and_then(|v| v.checked_mul(12))
                .ok_or_else(|| Error::sql_state("22023", "INTERVAL years overflow"))?;
            Ok(IntervalStep::Months(m))
        }
        other => Err(Error::sql_state("22023", format!("unsupported INTERVAL unit \"{other}\""))),
    }
}

fn interval_step_to_secs(step: &IntervalStep) -> Result<i64> {
    match step {
        IntervalStep::Seconds(s) => Ok(*s),
        IntervalStep::Months(m) => i64::from(*m)
            .checked_mul(30 * 86_400)
            .ok_or_else(|| Error::sql_state("22023", "LIFECYCLE duration overflow")),
        IntervalStep::Numeric(_) => Err(Error::sql_state(
            "22023",
            "LIFECYCLE durations must be time intervals (e.g. '7 days')",
        )),
    }
}

/// Parse a `LIFECYCLE (...)` clause body.
pub fn parse_lifecycle_clause(raw: &str) -> Result<PartitionLifecyclePolicy> {
    let mut policy = PartitionLifecyclePolicy {
        hot_after_secs: None,
        hot_precision: TierPrecision::F32,
        warm_after_secs: None,
        warm_precision: TierPrecision::PqI8,
        cold_after_secs: None,
        expire_after_secs: None,
    };
    let entries = split_top_level(raw);
    if entries.is_empty() || entries.iter().all(|e| e.trim().is_empty()) {
        return Err(Error::sql_state("42P17", "LIFECYCLE clause cannot be empty"));
    }
    for entry in entries {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let Some((tier_word, rest)) = read_sql_ident_or_quoted(entry) else {
            return Err(Error::sql_parse(format!("invalid LIFECYCLE entry \"{entry}\"")));
        };
        let rest = rest.trim();
        // Read quoted duration (optionally prefixed with INTERVAL).
        let rest = strip_keyword(rest, "INTERVAL").map(str::trim).unwrap_or(rest);
        let Some(after_q1) = rest.strip_prefix('\'') else {
            return Err(Error::sql_parse(format!(
                "LIFECYCLE entry \"{entry}\" requires a quoted duration (e.g. '7 days')"
            )));
        };
        let Some(end_q) = after_q1.find('\'') else {
            return Err(Error::sql_parse(format!("unclosed duration quote in \"{entry}\"")));
        };
        let dur_lit = format!("'{}'", after_q1.get(..end_q).unwrap_or_default());
        let secs = interval_step_to_secs(&parse_interval_step(&dur_lit)?)?;
        let tail = after_q1.get(end_q + 1..).unwrap_or_default().trim();
        let prec = if tail.is_empty() {
            None
        } else if let Some(after_p) = strip_keyword(tail, "PRECISION") {
            let p_tok = after_p.trim();
            Some(
                TierPrecision::parse(p_tok)
                    .ok_or_else(|| Error::sql_state("22023", format!("unknown LIFECYCLE precision \"{p_tok}\"")))?,
            )
        } else {
            Some(
                TierPrecision::parse(tail)
                    .ok_or_else(|| Error::sql_state("22023", format!("unknown LIFECYCLE option \"{tail}\"")))?,
            )
        };
        match tier_word.to_ascii_uppercase().as_str() {
            "HOT" => {
                policy.hot_after_secs = Some(secs);
                if let Some(p) = prec {
                    policy.hot_precision = p;
                }
            }
            "WARM" => {
                policy.warm_after_secs = Some(secs);
                if let Some(p) = prec {
                    policy.warm_precision = p;
                }
            }
            "COLD" => {
                policy.cold_after_secs = Some(secs);
            }
            "EXPIRE" => {
                policy.expire_after_secs = Some(secs);
            }
            other => {
                return Err(Error::sql_state(
                    "22023",
                    format!("unknown LIFECYCLE tier \"{other}\" (expected HOT, WARM, COLD, or EXPIRE)"),
                ));
            }
        }
    }
    if let (Some(w), Some(c)) = (policy.warm_after_secs, policy.cold_after_secs) {
        if w >= c {
            return Err(Error::sql_state("42P17", "LIFECYCLE WARM duration must be less than COLD"));
        }
    }
    if let (Some(c), Some(e)) = (policy.cold_after_secs, policy.expire_after_secs) {
        if c >= e {
            return Err(Error::sql_state(
                "42P17",
                "LIFECYCLE COLD duration must be less than EXPIRE",
            ));
        }
    }
    if let (Some(w), Some(e)) = (policy.warm_after_secs, policy.expire_after_secs) {
        if w >= e {
            return Err(Error::sql_state(
                "42P17",
                "LIFECYCLE WARM duration must be less than EXPIRE",
            ));
        }
    }
    Ok(policy)
}

/// Parse an UTC timestamp literal (`RFC3339`, `YYYY-MM-DD HH:MM:SS`, or `YYYY-MM-DD`) into Unix seconds.
pub fn parse_timestamp_unix_secs(raw: &str) -> Result<i64> {
    let s = raw.trim().trim_matches('\'').trim();
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Ok(dt.timestamp());
    }
    if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S") {
        return Ok(ndt.and_utc().timestamp());
    }
    if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f") {
        return Ok(ndt.and_utc().timestamp());
    }
    if let Ok(nd) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Ok(nd.and_hms_opt(0, 0, 0).map_or(0, |dt| dt.and_utc().timestamp()));
    }
    Err(Error::sql_state(
        "22007",
        format!("invalid timestamp literal \"{raw}\""),
    ))
}

/// Validate `auto_spec` compatibility with the table's partition key strategy and data type.
pub fn validate_auto_spec_for_key(
    auto_spec: &PartitionAutoSpec,
    key: &PartitionKey,
    key_types: &[DataType],
) -> Result<()> {
    match auto_spec {
        PartitionAutoSpec::AutoList => {
            if key.strategy != PartitionStrategy::List || key.len() != 1 {
                return Err(unsupported(
                    "AUTOMATIC list partitioning requires a single-column LIST partition key",
                ));
            }
            Ok(())
        }
        PartitionAutoSpec::Interval { step } => {
            if key.strategy != PartitionStrategy::Range || key.len() != 1 {
                return Err(unsupported(
                    "INTERVAL partitioning requires a single-column RANGE partition key",
                ));
            }
            let Some(ty) = key_types.first() else {
                return Err(invalid_bound("INTERVAL partition key has no type"));
            };
            match (step, ty) {
                (IntervalStep::Numeric(_), DataType::Int2 | DataType::Int4 | DataType::Int8) => Ok(()),
                (IntervalStep::Seconds(s), DataType::Date) => {
                    if s % 86_400 != 0 {
                        Err(invalid_bound(
                            "INTERVAL step on a DATE column must be a multiple of '1 day'",
                        ))
                    } else {
                        Ok(())
                    }
                }
                (
                    IntervalStep::Seconds(_) | IntervalStep::Months(_),
                    DataType::Date | DataType::Timestamp | DataType::Timestamptz,
                ) => Ok(()),
                _ => Err(invalid_bound(format!(
                    "INTERVAL step {} is incompatible with partition key type {ty}",
                    step.to_sql()
                ))),
            }
        }
    }
}

fn sanitize_slug(raw: &str) -> String {
    let mut out = String::new();
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
        } else if !out.ends_with('_') && !out.is_empty() {
            out.push('_');
        }
        if out.len() >= 24 {
            break;
        }
    }
    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        "v".to_string()
    } else {
        trimmed.to_string()
    }
}

fn add_months_ym(total_months: i32) -> Option<(i32, u32)> {
    let year = total_months.div_euclid(12);
    let month = u32::try_from(total_months.rem_euclid(12) + 1).ok()?;
    Some((year, month))
}

/// Derive deterministic child partition name (unqualified) and bound for `AUTO LIST` / `INTERVAL`.
pub fn auto_child_spec(
    parent_disp: &str,
    auto_spec: &PartitionAutoSpec,
    key: &[KeyDatum],
    _key_types: &[DataType],
) -> Result<(String, PartitionBound)> {
    use chrono::{Datelike, Timelike};
    let Some(datum) = key.first() else {
        return Err(invalid_bound("automatic partition key is empty"));
    };
    match auto_spec {
        PartitionAutoSpec::AutoList => {
            if matches!(datum, KeyDatum::Null) {
                return Ok((
                    format!("{parent_disp}_auto_null"),
                    PartitionBound::List(vec![KeyDatum::Null]),
                ));
            }
            let mut enc = Vec::new();
            encode_datum(datum, &mut enc);
            let h8 = format!("{:08x}", xxh64(&enc, 0) & 0xFFFF_FFFF);
            let slug = match datum {
                KeyDatum::Text(s) => sanitize_slug(s),
                KeyDatum::Int(v) if *v < 0 => format!("n{}", v.unsigned_abs()),
                KeyDatum::Int(v) => v.to_string(),
                KeyDatum::Bool(b) => if *b { "true" } else { "false" }.to_string(),
                other => sanitize_slug(&other.to_sql()),
            };
            Ok((
                format!("{parent_disp}_auto_{slug}_{h8}"),
                PartitionBound::List(vec![datum.clone()]),
            ))
        }
        PartitionAutoSpec::Interval { step } => match (step, datum) {
            (_, KeyDatum::Null) => Err(invalid_bound("NULL value cannot create an INTERVAL partition")),
            (IntervalStep::Numeric(s), KeyDatum::Int(v)) => {
                let lo = v.div_euclid(*s).saturating_mul(*s);
                let hi = lo
                    .checked_add(*s)
                    .ok_or_else(|| invalid_bound("INTERVAL numeric upper bound overflow"))?;
                let tag = if lo < 0 {
                    format!("n{}", lo.unsigned_abs())
                } else {
                    lo.to_string()
                };
                Ok((
                    format!("{parent_disp}_iv_{tag}"),
                    PartitionBound::Range {
                        from: vec![RangeDatum::Value(KeyDatum::Int(lo))],
                        to: vec![RangeDatum::Value(KeyDatum::Int(hi))],
                    },
                ))
            }
            (IntervalStep::Seconds(s), KeyDatum::Date(days)) => {
                // Align relative to Unix epoch (1970-01-01 = CE day 719_163).
                const UNIX_EPOCH_CE_DAYS: i32 = 719_163;
                let dstep = i32::try_from((*s / 86_400).max(1))
                    .map_err(|_| invalid_bound("INTERVAL day step overflow"))?;
                let rel = days - UNIX_EPOCH_CE_DAYS;
                let lo_days = UNIX_EPOCH_CE_DAYS + rel.div_euclid(dstep) * dstep;
                let hi_days = lo_days + dstep;
                let lo_date = chrono::NaiveDate::from_num_days_from_ce_opt(lo_days)
                    .ok_or_else(|| invalid_bound("INTERVAL date lower bound out of range"))?;
                let name = format!(
                    "{parent_disp}_iv_{:04}_{:02}_{:02}",
                    lo_date.year(),
                    lo_date.month(),
                    lo_date.day()
                );
                Ok((
                    name,
                    PartitionBound::Range {
                        from: vec![RangeDatum::Value(KeyDatum::Date(lo_days))],
                        to: vec![RangeDatum::Value(KeyDatum::Date(hi_days))],
                    },
                ))
            }
            (IntervalStep::Seconds(s), KeyDatum::Timestamp(us)) => {
                let step_us = s
                    .checked_mul(1_000_000)
                    .ok_or_else(|| invalid_bound("INTERVAL microsecond step overflow"))?;
                let lo_us = us.div_euclid(step_us).saturating_mul(step_us);
                let hi_us = lo_us
                    .checked_add(step_us)
                    .ok_or_else(|| invalid_bound("INTERVAL timestamp upper bound overflow"))?;
                let lo_dt = chrono::DateTime::<chrono::Utc>::from_timestamp_micros(lo_us)
                    .ok_or_else(|| invalid_bound("INTERVAL timestamp lower bound out of range"))?;
                let name = if s % 86_400 == 0 {
                    format!(
                        "{parent_disp}_iv_{:04}_{:02}_{:02}",
                        lo_dt.year(),
                        lo_dt.month(),
                        lo_dt.day()
                    )
                } else {
                    format!(
                        "{parent_disp}_iv_{:04}_{:02}_{:02}_{:02}{:02}{:02}",
                        lo_dt.year(),
                        lo_dt.month(),
                        lo_dt.day(),
                        lo_dt.hour(),
                        lo_dt.minute(),
                        lo_dt.second()
                    )
                };
                Ok((
                    name,
                    PartitionBound::Range {
                        from: vec![RangeDatum::Value(KeyDatum::Timestamp(lo_us))],
                        to: vec![RangeDatum::Value(KeyDatum::Timestamp(hi_us))],
                    },
                ))
            }
            (IntervalStep::Months(m), KeyDatum::Date(days)) => {
                let d = chrono::NaiveDate::from_num_days_from_ce_opt(*days)
                    .ok_or_else(|| invalid_bound("INTERVAL date out of range"))?;
                let total_m = d.year() * 12 + i32::try_from(d.month() - 1).unwrap_or(0);
                let lo_m = total_m.div_euclid(*m) * (*m);
                let hi_m = lo_m + *m;
                let (ly, lm) = add_months_ym(lo_m).ok_or_else(|| invalid_bound("INTERVAL month lower overflow"))?;
                let (hy, hm) = add_months_ym(hi_m).ok_or_else(|| invalid_bound("INTERVAL month upper overflow"))?;
                let lo_d = chrono::NaiveDate::from_ymd_opt(ly, lm, 1)
                    .ok_or_else(|| invalid_bound("INTERVAL month lower date invalid"))?;
                let hi_d = chrono::NaiveDate::from_ymd_opt(hy, hm, 1)
                    .ok_or_else(|| invalid_bound("INTERVAL month upper date invalid"))?;
                Ok((
                    format!("{parent_disp}_iv_{ly:04}_{lm:02}"),
                    PartitionBound::Range {
                        from: vec![RangeDatum::Value(KeyDatum::Date(lo_d.num_days_from_ce()))],
                        to: vec![RangeDatum::Value(KeyDatum::Date(hi_d.num_days_from_ce()))],
                    },
                ))
            }
            (IntervalStep::Months(m), KeyDatum::Timestamp(us)) => {
                let dt = chrono::DateTime::<chrono::Utc>::from_timestamp_micros(*us)
                    .ok_or_else(|| invalid_bound("INTERVAL timestamp out of range"))?;
                let total_m = dt.year() * 12 + i32::try_from(dt.month() - 1).unwrap_or(0);
                let lo_m = total_m.div_euclid(*m) * (*m);
                let hi_m = lo_m + *m;
                let (ly, lm) = add_months_ym(lo_m).ok_or_else(|| invalid_bound("INTERVAL month lower overflow"))?;
                let (hy, hm) = add_months_ym(hi_m).ok_or_else(|| invalid_bound("INTERVAL month upper overflow"))?;
                let lo_us = chrono::NaiveDate::from_ymd_opt(ly, lm, 1)
                    .and_then(|d| d.and_hms_opt(0, 0, 0))
                    .ok_or_else(|| invalid_bound("INTERVAL month lower timestamp invalid"))?
                    .and_utc()
                    .timestamp_micros();
                let hi_us = chrono::NaiveDate::from_ymd_opt(hy, hm, 1)
                    .and_then(|d| d.and_hms_opt(0, 0, 0))
                    .ok_or_else(|| invalid_bound("INTERVAL month upper timestamp invalid"))?
                    .and_utc()
                    .timestamp_micros();
                Ok((
                    format!("{parent_disp}_iv_{ly:04}_{lm:02}"),
                    PartitionBound::Range {
                        from: vec![RangeDatum::Value(KeyDatum::Timestamp(lo_us))],
                        to: vec![RangeDatum::Value(KeyDatum::Timestamp(hi_us))],
                    },
                ))
            }
            _ => Err(invalid_bound(format!(
                "INTERVAL step {} does not match key value {}",
                step.to_sql(),
                datum.to_sql()
            ))),
        },
    }
}

/// Extract a temporal RANGE partition's exclusive upper bound as Unix epoch seconds (UTC).
/// Returns `None` for non-range, `MAXVALUE`, or non-temporal bounds. `first`: the hidden
/// transform that the first element of the key is. No row of the partition is as late as
/// the answer.
pub fn partition_upper_bound_unix_secs(bound: &PartitionBound, first: Option<&KeyTransform>) -> Option<i64> {
    let PartitionBound::Range { to, .. } = bound else {
        return None;
    };
    let RangeDatum::Value(upper) = to.first()? else {
        return None;
    };
    let end = match first {
        Some(transform) => {
            let with_its_unit = to.get(1).is_some_and(|next| *next != RangeDatum::MinValue);
            transform.end_of(upper, with_its_unit)
        }
        None => upper.clone(),
    };
    match end {
        KeyDatum::Date(days) => chrono::NaiveDate::from_num_days_from_ce_opt(days)
            .and_then(|d| d.and_hms_opt(0, 0, 0))
            .map(|dt| dt.and_utc().timestamp()),
        KeyDatum::Timestamp(us) => Some(us.div_euclid(1_000_000)),
        _ => None,
    }
}

/// Refuse a LIFECYCLE for a table partitioned by `key` when the bounds of its partitions
/// tell no time, by which the partitions would age.
pub fn refuse_lifecycle_without_time(key: &PartitionKey) -> Result<()> {
    let first = key.elems.first().filter(|elem| !elem.is_plain());
    let stored = first.and_then(|elem| serde_json::from_str::<LogicalExpr>(elem.expr_json.as_deref()?).ok());
    match stored {
        Some(expr) if super::partition_transform::is_stored_timeless(&expr) => Err(unsupported(format!(
            "LIFECYCLE for a table partitioned by {}, whose bounds are no times (day, month and hour give times)",
            key.labels().first().map(String::as_str).unwrap_or_default()
        ))),
        _ => Ok(()),
    }
}

/// The most clusters `CLUSTERS n` creates: each is a table of its own.
const MOST_CLUSTERS_AT_CREATION: u32 = 1024;

/// A clause ends the statement: `tail` is what follows it.
fn nothing_follows(clause: &str, tail: &str) -> Result<()> {
    let stripped = super::parser::Parser::strip_sql_comments(tail);
    match stripped.trim_matches(|c: char| c.is_whitespace() || c == ';') {
        "" => Ok(()),
        rest => Err(Error::sql_parse(format!(
            "syntax error at or near \"{}\" after {clause}",
            rest.split_whitespace().next().unwrap_or(rest)
        ))),
    }
}

fn parse_vector_spec(inner: &str, tail: &mut &str) -> Result<VectorPartitionSpec> {
    let parts = split_top_level(inner);
    let Some(first) = parts.first().map(|s| s.trim()) else {
        return Err(Error::sql_parse("PARTITION BY VECTOR requires a vector column name"));
    };
    let (column, after_col) = read_sql_ident_or_quoted(first)
        .ok_or_else(|| Error::sql_parse(format!("invalid VECTOR partition column \"{first}\"")))?;
    let mut metric = VectorMetric::Cosine;
    let mut clusters: u32 = 8;
    let after_col = after_col.trim();
    if let Some(after_using) = strip_keyword(after_col, "USING") {
        let m_tok = after_using.trim();
        metric = VectorMetric::parse(m_tok).ok_or_else(|| {
            Error::sql_state(
                "22023",
                format!("unknown VECTOR partition metric \"{m_tok}\" (expected cosine, l2, or ip)"),
            )
        })?;
    } else if !after_col.is_empty() {
        return Err(Error::sql_parse(format!(
            "unexpected token \"{after_col}\" after VECTOR partition column"
        )));
    }
    for part in parts.iter().skip(1) {
        let p = part.trim();
        if let Some(after_cl) = strip_keyword(p, "CLUSTERS") {
            let n: u32 = after_cl
                .trim()
                .parse()
                .map_err(|_| Error::sql_state("22023", format!("invalid CLUSTERS count \"{}\"", after_cl.trim())))?;
            if n == 0 {
                return Err(Error::sql_state("42P17", "CLUSTERS must be at least 1"));
            }
            if n > MOST_CLUSTERS_AT_CREATION {
                return Err(Error::sql_state(
                    "22023",
                    format!("CLUSTERS must be at most {MOST_CLUSTERS_AT_CREATION}"),
                ));
            }
            clusters = n;
        } else if !p.is_empty() {
            return Err(Error::sql_parse(format!("unknown VECTOR partition option \"{p}\"")));
        }
    }
    let mut nprobe_default = 2.min(clusters).max(1);
    let mut auto_split_rows: Option<u64> = None;
    let mut boundary_replication: u8 = 0;
    if let Some(after_with) = strip_keyword(tail, "WITH") {
        let (opts_inner, after_opts) =
            take_parenthesized(after_with).ok_or_else(|| Error::sql_parse("WITH requires parenthesized options"))?;
        for opt in split_top_level(opts_inner) {
            let opt = opt.trim();
            if opt.is_empty() {
                continue;
            }
            let Some((k, v)) = opt.split_once('=') else {
                return Err(Error::sql_parse(format!(
                    "invalid WITH option \"{opt}\" (expected key = value)"
                )));
            };
            let key_lc = k.trim().to_ascii_lowercase();
            let val_s = v.trim();
            match key_lc.as_str() {
                "nprobe_default" | "nprobe" => {
                    let n: u32 = val_s
                        .parse()
                        .map_err(|_| Error::sql_state("22023", format!("invalid nprobe_default \"{val_s}\"")))?;
                    if n == 0 {
                        return Err(Error::sql_state("42P17", "nprobe_default must be at least 1"));
                    }
                    nprobe_default = n;
                }
                "auto_split_rows" => {
                    let r: u64 = val_s
                        .parse()
                        .map_err(|_| Error::sql_state("22023", format!("invalid auto_split_rows \"{val_s}\"")))?;
                    auto_split_rows = if r == 0 { None } else { Some(r) };
                }
                "boundary_replication" => {
                    let b: u8 = val_s
                        .parse()
                        .map_err(|_| Error::sql_state("22023", format!("invalid boundary_replication \"{val_s}\"")))?;
                    if b > 1 {
                        return Err(Error::sql_state("42P17", "boundary_replication must be 0 or 1"));
                    }
                    boundary_replication = b;
                }
                other => {
                    return Err(Error::sql_state(
                        "22023",
                        format!("unknown VECTOR partition WITH option \"{other}\""),
                    ));
                }
            }
        }
        *tail = after_opts.trim_start();
    }
    Ok(VectorPartitionSpec {
        column,
        metric,
        clusters,
        nprobe_default,
        auto_split_rows,
        boundary_replication,
    })
}

fn read_sql_table_name(text: &str) -> Option<(String, &str)> {
    let (first, rem) = read_sql_ident_or_quoted(text.trim_start())?;
    if let Some(after_dot) = rem.trim_start().strip_prefix('.') {
        let (second, rem2) = read_sql_ident_or_quoted(after_dot.trim_start())?;
        Some((format!("{first}.{second}"), rem2))
    } else {
        Some((first, rem))
    }
}

fn parse_community_spec(inner: &str, tail: &str) -> Result<ParsedCommunitySpec> {
    let parts = split_top_level(inner);
    let Some(first) = parts.first().map(|s| s.trim()).filter(|s| !s.is_empty()) else {
        return Err(Error::sql_parse("PARTITION BY COMMUNITY requires an entity column"));
    };
    if first.starts_with('(') {
        return Err(Error::sql_state(
            "42P17",
            "expression keys are not supported in PARTITION BY COMMUNITY",
        ));
    }
    let (column, after_col) = read_sql_ident_or_quoted(first)
        .ok_or_else(|| Error::sql_parse(format!("invalid COMMUNITY partition column \"{first}\"")))?;
    let after_col = after_col.trim();
    if strip_keyword(after_col, "COLLATE").is_some() {
        return Err(Error::sql_state(
            "42P17",
            "COLLATE is not supported in PARTITION BY COMMUNITY",
        ));
    }
    let Some(after_using) = strip_keyword(after_col, "USING") else {
        if after_col.starts_with('(') || after_col.starts_with('+') || after_col.starts_with('-') {
            return Err(Error::sql_state(
                "42P17",
                "expression keys are not supported in PARTITION BY COMMUNITY",
            ));
        }
        return Err(Error::sql_parse(
            "PARTITION BY COMMUNITY requires USING <edges_table>",
        ));
    };
    let (edges, after_edges) = read_sql_table_name(after_using)
        .ok_or_else(|| Error::sql_parse("PARTITION BY COMMUNITY USING requires an edges table name"))?;
    let after_edges = after_edges.trim();
    let (explicit_cols, after_cols) = if after_edges.starts_with('(') {
        let (cols_inner, rem) = take_parenthesized(after_edges)
            .ok_or_else(|| Error::sql_parse("unclosed edge column list in PARTITION BY COMMUNITY"))?;
        let col_parts = split_top_level(cols_inner);
        if !(2..=3).contains(&col_parts.len()) {
            return Err(Error::sql_parse(
                "PARTITION BY COMMUNITY edge column list must have 2 or 3 columns: (from, to [, weight])",
            ));
        }
        let mut names = Vec::with_capacity(col_parts.len());
        for cp in col_parts {
            let (cname, crem) = read_sql_ident_or_quoted(cp.trim())
                .ok_or_else(|| Error::sql_parse(format!("invalid edge column name \"{}\"", cp.trim())))?;
            if !crem.trim().is_empty() {
                return Err(Error::sql_parse(format!(
                    "unexpected token \"{}\" after edge column \"{cname}\"",
                    crem.trim()
                )));
            }
            names.push(cname);
        }
        let from = names.first().cloned().unwrap_or_default();
        let to = names.get(1).cloned().unwrap_or_default();
        let weight = names.get(2).cloned();
        (Some((from, to, weight)), rem.trim())
    } else {
        (None, after_edges)
    };
    let mut partitions: u32 = 8;
    let mut seen_partitions = false;
    let rem_after_parts = if let Some(after_p) = strip_keyword(after_cols, "PARTITIONS") {
        let mut toks = after_p.split_whitespace();
        let raw_n = toks
            .next()
            .ok_or_else(|| Error::sql_state("22023", "invalid PARTITIONS count \"\""))?;
        let n: u32 = raw_n
            .parse()
            .map_err(|_| Error::sql_state("22023", format!("invalid PARTITIONS count \"{raw_n}\"")))?;
        if !(2..=1024).contains(&n) {
            return Err(Error::sql_state("22023", "PARTITIONS must be between 2 and 1024"));
        }
        partitions = n;
        seen_partitions = true;
        toks.collect::<Vec<_>>().join(" ")
    } else {
        after_cols.to_string()
    };
    if !rem_after_parts.is_empty() {
        return Err(Error::sql_parse(format!(
            "unexpected token \"{rem_after_parts}\" after edges table in PARTITION BY COMMUNITY"
        )));
    }
    for part in parts.iter().skip(1) {
        let p = part.trim();
        if let Some(after_p) = strip_keyword(p, "PARTITIONS") {
            if seen_partitions {
                return Err(Error::sql_parse("duplicate PARTITIONS clause in PARTITION BY COMMUNITY"));
            }
            let n: u32 = after_p
                .trim()
                .parse()
                .map_err(|_| Error::sql_state("22023", format!("invalid PARTITIONS count \"{}\"", after_p.trim())))?;
            if !(2..=1024).contains(&n) {
                return Err(Error::sql_state("22023", "PARTITIONS must be between 2 and 1024"));
            }
            partitions = n;
            seen_partitions = true;
        } else if !p.is_empty() {
            return Err(Error::sql_parse(format!(
                "unexpected clause \"{p}\" in PARTITION BY COMMUNITY (only one entity column is supported)"
            )));
        }
    }

    let tail_trimmed = tail.trim_start();
    if strip_keyword(tail_trimmed, "LIFECYCLE").is_some() {
        return Err(unsupported("LIFECYCLE is not supported with PARTITION BY COMMUNITY"));
    }
    if strip_keyword(tail_trimmed, "SUBPARTITION").is_some() {
        return Err(unsupported("SUBPARTITION BY is not supported with PARTITION BY COMMUNITY"));
    }
    nothing_follows("PARTITION BY COMMUNITY (...)", tail)?;

    Ok(ParsedCommunitySpec {
        column,
        partitions,
        edges,
        explicit_cols,
    })
}

/// Fast-path detector for `ddl_txn.rs` (`25001` inside a transaction block).
pub fn rebalance_command_name(sql: &str) -> Option<&'static str> {
    matches!(parse_rebalance_command(sql), Ok(Some(_)) | Err(_))
        .then(|| {
            let clean = super::parser::Parser::strip_sql_comments(sql);
            let mut words = words(clean.trim().trim_end_matches(';'));
            let is = |w: Option<&str>, k: &str| w.is_some_and(|x| x.eq_ignore_ascii_case(k));
            if !is(words.next(), "ALTER") || !is(words.next(), "TABLE") {
                return None;
            }
            let rest = words.collect::<Vec<_>>();
            rest.windows(2)
                .any(|w| w.first().is_some_and(|a| a.eq_ignore_ascii_case("REBALANCE"))
                    && w.get(1).is_some_and(|b| b.eq_ignore_ascii_case("PARTITIONS")))
                .then_some("REBALANCE PARTITIONS")
        })
        .flatten()
}

/// Parse `ALTER TABLE [IF EXISTS] [ONLY] <name> REBALANCE PARTITIONS [PARTITIONS <m>] [USING <algo>]`.
pub fn parse_rebalance_command(sql: &str) -> Result<Option<RebalanceCommand>> {
    let clean = super::parser::Parser::strip_sql_comments(sql);
    let trimmed = clean.trim().trim_end_matches(';').trim_end();
    let Some(after_alter) = strip_keyword(trimmed, "ALTER") else {
        return Ok(None);
    };
    let Some(mut rest) = strip_keyword(after_alter, "TABLE") else {
        return Ok(None);
    };
    let mut if_exists = false;
    if let Some(after_if) = strip_keyword(rest, "IF") {
        let Some(after_ex) = strip_keyword(after_if, "EXISTS") else {
            return Ok(None);
        };
        if_exists = true;
        rest = after_ex;
    }
    if let Some(after_only) = strip_keyword(rest, "ONLY") {
        rest = after_only;
    }
    let Some((table, after_tbl)) = read_sql_table_name(rest) else {
        return Ok(None);
    };
    let Some(after_reb) = strip_keyword(after_tbl, "REBALANCE") else {
        return Ok(None);
    };
    let Some(mut tail) = strip_keyword(after_reb, "PARTITIONS") else {
        return Err(Error::sql_parse("expected PARTITIONS after REBALANCE"));
    };

    let mut partitions: Option<u32> = None;
    let mut algorithm_raw: Option<String> = None;
    loop {
        tail = tail.trim_start();
        if tail.is_empty() {
            break;
        }
        if let Some(after_p) = strip_keyword(tail, "PARTITIONS") {
            if partitions.is_some() {
                return Err(Error::sql_parse("duplicate PARTITIONS clause in REBALANCE PARTITIONS"));
            }
            let (tok, rem) = after_p
                .trim_start()
                .split_once(char::is_whitespace)
                .map_or((after_p.trim_start(), ""), |(a, b)| (a, b));
            if tok.is_empty() {
                return Err(Error::sql_parse("expected partition count after PARTITIONS"));
            }
            let m: u32 = tok
                .parse()
                .map_err(|_| Error::sql_state("22023", format!("invalid PARTITIONS count \"{tok}\"")))?;
            if !(2..=1024).contains(&m) {
                return Err(Error::sql_state("22023", "PARTITIONS must be between 2 and 1024"));
            }
            partitions = Some(m);
            tail = rem;
            continue;
        }
        if let Some(after_u) = strip_keyword(tail, "USING") {
            if algorithm_raw.is_some() {
                return Err(Error::sql_parse("duplicate USING clause in REBALANCE PARTITIONS"));
            }
            let (tok, rem) = after_u
                .trim_start()
                .split_once(char::is_whitespace)
                .map_or((after_u.trim_start(), ""), |(a, b)| (a, b));
            if tok.is_empty() {
                return Err(Error::sql_parse("expected algorithm name after USING"));
            }
            algorithm_raw = Some(tok.to_string());
            tail = rem;
            continue;
        }
        return Err(Error::sql_parse(format!(
            "unexpected token \"{}\" in REBALANCE PARTITIONS",
            tail.split_whitespace().next().unwrap_or(tail)
        )));
    }

    Ok(Some(RebalanceCommand {
        table,
        if_exists,
        partitions,
        algorithm_raw,
    }))
}

fn parse_curve_spec(
    strategy: PartitionStrategy,
    inner: &str,
    tail_raw: &str,
) -> Result<(Vec<ParsedKeyItem>, Vec<String>, CurveSpec)> {
    let raw_items = split_top_level(inner);
    if raw_items.is_empty() || raw_items.iter().all(|s| s.trim().is_empty()) {
        return Err(Error::sql_state(
            "42P17",
            format!("PARTITION BY {} requires 2 to 4 columns", strategy.keyword()),
        ));
    }
    if !(2..=4).contains(&raw_items.len()) {
        return Err(Error::sql_state(
            "42P17",
            format!(
                "PARTITION BY {} requires 2 to 4 columns, got {}",
                strategy.keyword(),
                raw_items.len()
            ),
        ));
    }
    let mut items = Vec::with_capacity(raw_items.len());
    let mut columns: Vec<String> = Vec::with_capacity(raw_items.len());
    for raw in raw_items {
        let parsed = parse_key_item(&raw)?;
        if parsed.expr_sql.is_some() {
            return Err(unsupported(format!(
                "expressions or transforms in PARTITION BY {}",
                strategy.keyword()
            )));
        }
        if parsed.opclass.is_some() {
            return Err(unsupported(format!(
                "operator classes in PARTITION BY {}",
                strategy.keyword()
            )));
        }
        if parsed
            .collation
            .as_ref()
            .is_some_and(|c| !c.eq_ignore_ascii_case("C"))
        {
            return Err(unsupported(format!(
                "non-C collation in PARTITION BY {}",
                strategy.keyword()
            )));
        }
        let col = parsed.column.clone().unwrap_or_default();
        if columns.iter().any(|existing| existing.eq_ignore_ascii_case(&col)) {
            return Err(Error::sql_state(
                "42P17",
                format!("duplicate column \"{col}\" in PARTITION BY {}", strategy.keyword()),
            ));
        }
        columns.push(col);
        items.push(parsed);
    }

    let mut auto_split_rows = DEFAULT_CURVE_AUTO_SPLIT_ROWS;
    let mut tail = tail_raw.trim_start();
    if let Some(after_with) = strip_keyword(tail, "WITH") {
        let (opts_inner, after_opts) =
            take_parenthesized(after_with).ok_or_else(|| Error::sql_parse("WITH requires parenthesized options"))?;
        for opt in split_top_level(opts_inner) {
            let opt = opt.trim();
            if opt.is_empty() {
                continue;
            }
            let Some((k, v)) = opt.split_once('=') else {
                return Err(Error::sql_parse(format!(
                    "invalid WITH option \"{opt}\" (expected key = value)"
                )));
            };
            let key_lc = k.trim().to_ascii_lowercase();
            let val_s = v.trim();
            match key_lc.as_str() {
                "auto_split_rows" => {
                    let r: u64 = val_s
                        .parse()
                        .map_err(|_| Error::sql_state("22023", format!("invalid auto_split_rows \"{val_s}\"")))?;
                    if r < MIN_CURVE_AUTO_SPLIT_ROWS {
                        return Err(Error::sql_state(
                            "22023",
                            format!(
                                "auto_split_rows for PARTITION BY {} must be at least {MIN_CURVE_AUTO_SPLIT_ROWS}",
                                strategy.keyword()
                            ),
                        ));
                    }
                    auto_split_rows = r;
                }
                other => {
                    return Err(Error::sql_state(
                        "22023",
                        format!("unknown {} partition WITH option \"{other}\"", strategy.keyword()),
                    ));
                }
            }
        }
        tail = after_opts.trim_start();
    }
    if strip_keyword(tail, "AUTOMATIC").is_some()
        || strip_keyword(tail, "INTERVAL").is_some()
        || strip_keyword(tail, "SUBPARTITION").is_some()
        || strip_keyword(tail, "LIFECYCLE").is_some()
        || strip_keyword(tail, "PARTITIONS").is_some()
        || tail.starts_with('(')
    {
        return Err(unsupported(format!(
            "AUTOMATIC, INTERVAL, SUBPARTITION, LIFECYCLE, or inline partitions with PARTITION BY {}",
            strategy.keyword()
        )));
    }
    nothing_follows(&format!("PARTITION BY {} (...)", strategy.keyword()), tail)?;
    Ok((items, columns, CurveSpec { auto_split_rows }))
}

fn parse_partition_by(rest: &str) -> Result<PartitionByClause> {
    let mut auto_spec: Option<PartitionAutoSpec> = None;
    let (strategy, rest) = if let Some(after_auto) = strip_keyword(rest, "AUTO") {
        let r = strip_keyword(after_auto, "LIST")
            .ok_or_else(|| Error::sql_parse("AUTO must be followed by LIST in PARTITION BY AUTO LIST (...)"))?;
        auto_spec = Some(PartitionAutoSpec::AutoList);
        (PartitionStrategy::List, r)
    } else if let Some(r) = strip_keyword(rest, "RANGE") {
        (PartitionStrategy::Range, r)
    } else if let Some(r) = strip_keyword(rest, "LIST") {
        (PartitionStrategy::List, r)
    } else if let Some(r) = strip_keyword(rest, "HASH") {
        (PartitionStrategy::Hash, r)
    } else if let Some(r) = strip_keyword(rest, "KEY") {
        (PartitionStrategy::Hash, r)
    } else if let Some(r) = strip_keyword(rest, "VECTOR") {
        (PartitionStrategy::Vector, r)
    } else if let Some(r) = strip_keyword(rest, "REFERENCE") {
        (PartitionStrategy::Reference, r)
    } else if let Some(r) = strip_keyword(rest, "HILBERT") {
        (PartitionStrategy::Hilbert, r)
    } else if let Some(r) = strip_keyword(rest, "ZORDER") {
        (PartitionStrategy::Zorder, r)
    } else if let Some(r) = strip_keyword(rest, "COMMUNITY") {
        (PartitionStrategy::Community, r)
    } else {
        return Err(Error::sql_parse(
            "PARTITION BY must be followed by RANGE, LIST, HASH, VECTOR, REFERENCE, HILBERT, ZORDER or COMMUNITY",
        ));
    };
    if matches!(strategy, PartitionStrategy::Hilbert | PartitionStrategy::Zorder) {
        let (inner, tail) = take_parenthesized(rest).ok_or_else(|| {
            Error::sql_parse(format!(
                "PARTITION BY {} needs a parenthesized column list",
                strategy.keyword()
            ))
        })?;
        let (items, columns, curve_spec) = parse_curve_spec(strategy, inner, tail)?;
        return Ok(PartitionByClause {
            strategy,
            columns,
            items,
            mysql_style: false,
            mysql_inline: None,
            auto_spec: None,
            lifecycle: None,
            vector_spec: None,
            vector_subpartition: None,
            reference_fk: None,
            curve_spec: Some(curve_spec),
            community_spec: None,
        });
    }
    if strategy == PartitionStrategy::Community {
        let (inner, tail) = take_parenthesized(rest)
            .ok_or_else(|| Error::sql_parse("PARTITION BY COMMUNITY needs a parenthesized specification"))?;
        let spec = parse_community_spec(inner, tail)?;
        let col = spec.column.clone();
        return Ok(PartitionByClause {
            strategy,
            columns: vec![col.clone()],
            items: vec![ParsedKeyItem {
                column: Some(col),
                expr_sql: None,
                collation: None,
                opclass: None,
            }],
            mysql_style: false,
            mysql_inline: None,
            auto_spec: None,
            lifecycle: None,
            vector_spec: None,
            vector_subpartition: None,
            reference_fk: None,
            curve_spec: None,
            community_spec: Some(spec),
        });
    }
    if strategy == PartitionStrategy::Vector {
        let (inner, tail_raw) = take_parenthesized(rest)
            .ok_or_else(|| Error::sql_parse("PARTITION BY VECTOR needs a parenthesized specification"))?;
        let mut tail = tail_raw.trim_start();
        let mut lifecycle: Option<PartitionLifecyclePolicy> = None;
        if let Some(after_lc) = strip_keyword(tail, "LIFECYCLE") {
            let (lc_inner, after_paren) = take_parenthesized(after_lc)
                .ok_or_else(|| Error::sql_parse("LIFECYCLE requires a parenthesized tier policy"))?;
            lifecycle = Some(parse_lifecycle_clause(lc_inner)?);
            tail = after_paren.trim_start();
        }
        let vector_spec = parse_vector_spec(inner, &mut tail)?;
        if lifecycle.is_none() {
            if let Some(after_lc) = strip_keyword(tail, "LIFECYCLE") {
                let (lc_inner, after_paren) = take_parenthesized(after_lc)
                    .ok_or_else(|| Error::sql_parse("LIFECYCLE requires a parenthesized tier policy"))?;
                lifecycle = Some(parse_lifecycle_clause(lc_inner)?);
                tail = after_paren;
            }
        }
        nothing_follows("PARTITION BY VECTOR (...)", tail)?;
        let col = vector_spec.column.clone();
        return Ok(PartitionByClause {
            strategy,
            columns: vec![col.clone()],
            items: vec![ParsedKeyItem {
                column: Some(col),
                expr_sql: None,
                collation: None,
                opclass: None,
            }],
            mysql_style: false,
            mysql_inline: None,
            auto_spec: None,
            lifecycle,
            vector_spec: Some(vector_spec),
            vector_subpartition: None,
            reference_fk: None,
            curve_spec: None,
            community_spec: None,
        });
    }
    if strategy == PartitionStrategy::Reference {
        let (inner, tail) = take_parenthesized(rest)
            .ok_or_else(|| Error::sql_parse("PARTITION BY REFERENCE needs a parenthesized foreign key name"))?;
        nothing_follows("PARTITION BY REFERENCE (...)", tail)?;
        let (fk_name, rem) = read_sql_ident_or_quoted(inner.trim())
            .ok_or_else(|| Error::sql_parse("PARTITION BY REFERENCE requires a foreign key name"))?;
        if !rem.trim().is_empty() {
            return Err(Error::sql_parse(format!(
                "unexpected token \"{}\" inside PARTITION BY REFERENCE (...)",
                rem.trim()
            )));
        }
        return Ok(PartitionByClause {
            strategy,
            columns: vec![fk_name.clone()],
            items: Vec::new(),
            mysql_style: false,
            mysql_inline: None,
            auto_spec: None,
            lifecycle: None,
            vector_spec: None,
            vector_subpartition: None,
            reference_fk: Some(fk_name),
            curve_spec: None,
            community_spec: None,
        });
    }
    // MySQL writes `RANGE COLUMNS (a)` / `LIST COLUMNS (a)`.
    let rest = strip_keyword(rest, "COLUMNS").unwrap_or(rest);
    let (inner, tail) = take_parenthesized(rest)
        .ok_or_else(|| Error::sql_parse("PARTITION BY needs a parenthesized key column list"))?;
    let mut items = Vec::new();
    let mut columns = Vec::new();
    for raw in split_top_level(inner) {
        let parsed = parse_key_item(&raw)?;
        columns.push(parsed.column.clone().unwrap_or_default());
        items.push(parsed);
    }
    if items.is_empty() {
        return Err(Error::sql_parse("PARTITION BY needs at least one key column"));
    }
    if strategy == PartitionStrategy::List && items.len() != 1 {
        return Err(Error::query_execution(
            "cannot use \"list\" partition strategy with more than one column",
        ));
    }
    let mut tail = tail.trim_start();
    if let Some(after_auto_kw) = strip_keyword(tail, "AUTOMATIC") {
        if strategy != PartitionStrategy::List || items.len() != 1 {
            return Err(unsupported(
                "AUTOMATIC partitioning is supported only on single-column LIST keys",
            ));
        }
        auto_spec = Some(PartitionAutoSpec::AutoList);
        tail = after_auto_kw.trim_start();
    } else if let Some(after_iv) = strip_keyword(tail, "INTERVAL") {
        if strategy != PartitionStrategy::Range || items.len() != 1 {
            return Err(unsupported(
                "INTERVAL partitioning requires a single-column RANGE partition key",
            ));
        }
        let (iv_inner, after_paren) = take_parenthesized(after_iv)
            .ok_or_else(|| Error::sql_parse("INTERVAL requires a parenthesized step expression"))?;
        let step = parse_interval_step(iv_inner)?;
        auto_spec = Some(PartitionAutoSpec::Interval { step });
        tail = after_paren.trim_start();
    }
    let mut vector_subpartition: Option<VectorPartitionSpec> = None;
    if let Some(after_sub) = strip_keyword(tail, "SUBPARTITION") {
        if let Some(after_by) = strip_keyword(after_sub, "BY") {
            if strip_keyword(after_by, "COMMUNITY").is_some() {
                return Err(unsupported("SUBPARTITION BY COMMUNITY is not supported"));
            }
            if strip_keyword(after_by, "HILBERT").is_some() || strip_keyword(after_by, "ZORDER").is_some() {
                return Err(unsupported("SUBPARTITION BY HILBERT/ZORDER is not supported"));
            }
            if let Some(after_vec) = strip_keyword(after_by, "VECTOR") {
                let (v_inner, after_vp) = take_parenthesized(after_vec)
                    .ok_or_else(|| Error::sql_parse("SUBPARTITION BY VECTOR needs a parenthesized specification"))?;
                let mut v_tail = after_vp.trim_start();
                let mut pre_lifecycle: Option<PartitionLifecyclePolicy> = None;
                if let Some(after_lc) = strip_keyword(v_tail, "LIFECYCLE") {
                    let (lc_inner, after_lcp) = take_parenthesized(after_lc)
                        .ok_or_else(|| Error::sql_parse("LIFECYCLE requires a parenthesized tier policy"))?;
                    pre_lifecycle = Some(parse_lifecycle_clause(lc_inner)?);
                    v_tail = after_lcp.trim_start();
                }
                vector_subpartition = Some(parse_vector_spec(v_inner, &mut v_tail)?);
                tail = v_tail;
                if let Some(lc) = pre_lifecycle {
                    nothing_follows("SUBPARTITION BY VECTOR (...)", tail)?;
                    return Ok(PartitionByClause {
                        strategy,
                        columns,
                        items,
                        mysql_style: false,
                        mysql_inline: None,
                        auto_spec,
                        lifecycle: Some(lc),
                        vector_spec: None,
                        vector_subpartition,
                        reference_fk: None,
                        curve_spec: None,
                        community_spec: None,
                    });
                }
            }
        }
    }
    let mut lifecycle: Option<PartitionLifecyclePolicy> = None;
    if let Some(after_lc) = strip_keyword(tail, "LIFECYCLE") {
        let (lc_inner, after_paren) = take_parenthesized(after_lc)
            .ok_or_else(|| Error::sql_parse("LIFECYCLE requires a parenthesized tier policy"))?;
        lifecycle = Some(parse_lifecycle_clause(lc_inner)?);
        tail = after_paren.trim_start();
    }
    // Allow `WITH (...)` after `LIFECYCLE (...)` to apply vector subpartition tuning.
    if let Some(ref mut vsub) = vector_subpartition {
        if let Some(after_with) = strip_keyword(tail, "WITH") {
            let (opts_inner, after_opts) = take_parenthesized(after_with)
                .ok_or_else(|| Error::sql_parse("WITH requires parenthesized options"))?;
            for opt in split_top_level(opts_inner) {
                let opt = opt.trim();
                if opt.is_empty() {
                    continue;
                }
                let Some((k, v)) = opt.split_once('=') else {
                    return Err(Error::sql_parse(format!("invalid WITH option \"{opt}\"")));
                };
                match k.trim().to_ascii_lowercase().as_str() {
                    "nprobe_default" | "nprobe" => {
                        let n: u32 = v
                            .trim()
                            .parse()
                            .map_err(|_| Error::sql_state("22023", "invalid nprobe_default"))?;
                        if n == 0 {
                            return Err(Error::sql_state("42P17", "nprobe_default must be at least 1"));
                        }
                        vsub.nprobe_default = n;
                    }
                    "auto_split_rows" => {
                        let r: u64 = v
                            .trim()
                            .parse()
                            .map_err(|_| Error::sql_state("22023", "invalid auto_split_rows"))?;
                        vsub.auto_split_rows = if r == 0 { None } else { Some(r) };
                    }
                    "boundary_replication" => {
                        let b: u8 = v
                            .trim()
                            .parse()
                            .map_err(|_| Error::sql_state("22023", "invalid boundary_replication"))?;
                        if b > 1 {
                            return Err(Error::sql_state("42P17", "boundary_replication must be 0 or 1"));
                        }
                        vsub.boundary_replication = b;
                    }
                    other => {
                        return Err(Error::sql_state(
                            "22023",
                            format!("unknown VECTOR partition WITH option \"{other}\""),
                        ));
                    }
                }
            }
            tail = after_opts.trim_start();
        }
        nothing_follows("SUBPARTITION BY VECTOR (...)", tail)?;
    }
    let mysql_style = vector_subpartition.is_none()
        && (tail.starts_with('(')
            || strip_keyword(tail, "PARTITIONS").is_some()
            || strip_keyword(tail, "SUBPARTITION").is_some());
    let mysql_inline = if mysql_style {
        parse_mysql_inline(strategy, tail)?
    } else {
        None
    };
    Ok(PartitionByClause {
        strategy,
        columns,
        items,
        mysql_style,
        mysql_inline,
        auto_spec,
        lifecycle,
        vector_spec: None,
        vector_subpartition,
        reference_fk: None,
        curve_spec: None,
        community_spec: None,
    })
}

/// Lower a partition key expression SQL snippet against `schema`, enforcing
/// PostgreSQL immutability rules (`42P17`) and column existence (`42703`).
/// `day(ts)` and the other hidden transforms become their stored form.
pub fn compile_key_expr(expr_sql: &str, schema: &crate::Schema) -> Result<(LogicalExpr, DataType)> {
    if let Some(transform) = super::partition_transform::KeyTransform::recognise(expr_sql, schema)? {
        return Ok((transform.to_expr(), transform.key_type()));
    }
    let wrapped = format!("SELECT {expr_sql}");
    let stmt = super::Parser::new()
        .parse_one(&wrapped)
        .map_err(|e| Error::sql_parse(format!("invalid partition key expression \"{expr_sql}\": {e}")))?;
    let sqlparser::ast::Statement::Query(query) = stmt else {
        return Err(Error::sql_parse(format!(
            "invalid partition key expression \"{expr_sql}\""
        )));
    };
    let sqlparser::ast::SetExpr::Select(select) = *query.body else {
        return Err(Error::sql_parse(format!(
            "invalid partition key expression \"{expr_sql}\""
        )));
    };
    let Some(sqlparser::ast::SelectItem::UnnamedExpr(ast_expr)) = select.projection.first() else {
        return Err(Error::sql_parse(format!(
            "invalid partition key expression \"{expr_sql}\""
        )));
    };
    let expr = super::Planner::new().convert_expr_to_logical(ast_expr, Some(schema))?;
    validate_key_expr_immutable(&expr, schema)?;
    use super::type_inference::TypeInference;
    let ty = expr.infer_type(schema).map_err(|e| {
        Error::sql_state(
            "42P17",
            format!("cannot determine type of partition key expression \"{expr_sql}\": {e}"),
        )
    })?;
    Ok((expr, ty))
}

fn validate_key_expr_immutable(expr: &LogicalExpr, schema: &crate::Schema) -> Result<()> {
    let mut cols = Vec::new();
    validate_expr_node(expr, schema, &mut cols)?;
    if cols.is_empty() {
        return Err(Error::sql_state(
            "42P17",
            "partition key expression must reference at least one table column",
        ));
    }
    Ok(())
}

/// Refuse a key expression whose value the row does not fix, and collect its columns.
fn validate_expr_node(expr: &LogicalExpr, schema: &crate::Schema, cols: &mut Vec<String>) -> Result<()> {
    let mut refusal: Option<Error> = None;
    visit_expr(expr, &mut |node| {
        if refusal.is_some() {
            return;
        }
        let why = match node {
            LogicalExpr::Column { name, .. } => {
                match schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case(name)) {
                    Some(found) => cols.push(found.name.clone()),
                    None => {
                        refusal = Some(Error::sql_state("42703", format!("column \"{name}\" does not exist")));
                    }
                }
                return;
            }
            LogicalExpr::Parameter { .. } => "partition key expression cannot contain query parameters".to_string(),
            LogicalExpr::ScalarSubquery { .. } | LogicalExpr::Exists { .. } | LogicalExpr::InSubquery { .. } => {
                "cannot use subquery in partition key expression".to_string()
            }
            LogicalExpr::AggregateFunction { .. } => {
                "cannot use aggregate function in partition key expression".to_string()
            }
            LogicalExpr::WindowFunction { .. } => "cannot use window function in partition key expression".to_string(),
            LogicalExpr::ScalarFunction { fun, args } => {
                let name = function_name(fun);
                // The age of a time is counted from today.
                let varies = NOT_IMMUTABLE_FUNCTIONS.contains(&name.as_str()) || (name == "age" && args.len() == 1);
                if varies {
                    format!("functions in partition key expression must be marked IMMUTABLE (\"{fun}\" is volatile)")
                } else if is_user_defined(&name) {
                    format!("cannot use user-defined function \"{fun}\" in partition key expression")
                } else {
                    return;
                }
            }
            _ => return,
        };
        refusal = Some(Error::sql_state("42P17", why));
    });
    refusal.map_or(Ok(()), Err)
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
    for ((item, data_type), column) in items.iter().zip(key_types.iter()).zip(key.labels().iter()) {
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
        let column = key.labels().into_iter().next().unwrap_or_default();
        let mut values: Vec<KeyDatum> = Vec::with_capacity(items.len());
        for item in &items {
            let token = parse_bound_token(item)?;
            let datum = type_token(&token, data_type, &column)?;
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
    if let Some(after_cluster) = strip_keyword(rest, "CLUSTER") {
        if !matches!(
            key.strategy,
            PartitionStrategy::Vector | PartitionStrategy::Hilbert | PartitionStrategy::Zorder
        ) {
            return Err(strategy_mismatch("cluster"));
        }
        let trimmed = after_cluster.trim();
        let (tok, tail) = trimmed
            .split_once(char::is_whitespace)
            .map_or((trimmed, ""), |(a, b)| (a, b));
        if !only_table_options(tail) {
            return Err(Error::sql_parse(format!(
                "unexpected text after cluster bound: {}",
                tail.trim()
            )));
        }
        let cluster_id: u32 = tok
            .parse()
            .map_err(|_| Error::sql_parse(format!("cluster id \"{tok}\" is not a non-negative integer")))?;
        return Ok(PartitionBound::VectorCluster { cluster_id });
    }
    if let Some(after_comm) = strip_keyword(rest, "COMMUNITY") {
        if key.strategy != PartitionStrategy::Community {
            return Err(strategy_mismatch("community"));
        }
        let trimmed = after_comm.trim();
        let (tok, tail) = trimmed
            .split_once(char::is_whitespace)
            .map_or((trimmed, ""), |(a, b)| (a, b));
        if !only_table_options(tail) {
            return Err(Error::sql_parse(format!(
                "unexpected text after COMMUNITY bound: {}",
                tail.trim()
            )));
        }
        let id: u32 = tok
            .parse()
            .map_err(|_| Error::sql_parse(format!("community id \"{tok}\" is not a non-negative integer")))?;
        return Ok(PartitionBound::Community { id });
    }
    if let Some(after_ref) = strip_keyword(rest, "REFERENCE") {
        if key.strategy != PartitionStrategy::Reference {
            return Err(strategy_mismatch("reference"));
        }
        let (parent_partition, tail) = read_sql_ident_or_quoted(after_ref.trim())
            .ok_or_else(|| Error::sql_parse("REFERENCE bound requires a parent partition name"))?;
        if !only_table_options(tail) {
            return Err(Error::sql_parse(format!(
                "unexpected text after REFERENCE bound: {}",
                tail.trim()
            )));
        }
        return Ok(PartitionBound::Reference { parent_partition });
    }
    Err(Error::sql_parse(
        "a partition bound is FOR VALUES FROM (…) TO (…), FOR VALUES IN (…), FOR VALUES WITH (…), \
         FOR VALUES CLUSTER …, FOR VALUES COMMUNITY …, FOR VALUES REFERENCE … or DEFAULT",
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
fn bounds_overlap_with(
    a: &PartitionBound,
    b: &PartitionBound,
    collations: &[Option<super::collation::CollationSpec>],
) -> bool {
    match (a, b) {
        (PartitionBound::Range { from: f1, to: t1 }, PartitionBound::Range { from: f2, to: t2 }) => {
            cmp_range_ends_with(f1, t2, collations) == Ordering::Less
                && cmp_range_ends_with(f2, t1, collations) == Ordering::Less
        }
        (PartitionBound::List(x), PartitionBound::List(y)) => {
            let coll = collations.first().and_then(Option::as_ref);
            x.iter().any(|v| y.iter().any(|w| v.total_cmp_with(w, coll) == Ordering::Equal))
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
        (PartitionBound::VectorCluster { cluster_id: c1 }, PartitionBound::VectorCluster { cluster_id: c2 }) => {
            c1 == c2
        }
        (PartitionBound::Community { id: c1 }, PartitionBound::Community { id: c2 }) => c1 == c2,
        (PartitionBound::Reference { parent_partition: p1 }, PartitionBound::Reference { parent_partition: p2 }) => {
            p1 == p2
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
    validate_new_bound_with(name, bound, existing, &[])
}

/// Like [`validate_new_bound`], honoring per-column collations.
pub fn validate_new_bound_with<'a>(
    name: &str,
    bound: &PartitionBound,
    existing: impl Iterator<Item = (&'a str, &'a PartitionBound)>,
    collations: &[Option<super::collation::CollationSpec>],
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
        if bounds_overlap_with(bound, other, collations) {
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
    route_with(bounds, key, &[], PartitionHashMode::HeliosV1, &[])
}

/// Like [`route`], honoring key types, hash mode, and per-column collations.
pub fn route_with<'a>(
    bounds: impl Iterator<Item = &'a PartitionBound>,
    key: &[KeyDatum],
    key_types: &[DataType],
    hash_mode: PartitionHashMode,
    collations: &[Option<super::collation::CollationSpec>],
) -> Option<usize> {
    let mut default = None;
    for (index, bound) in bounds.enumerate() {
        if bound.is_default() {
            default = Some(index);
        } else if bound.contains_with(key, key_types, hash_mode, collations) {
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
pub(crate) struct ColumnRestriction {
    /// The column equals one of these (from `=` and `IN`); `None`: unrestricted.
    pub(crate) points: Option<Vec<KeyDatum>>,
    /// Lower limit and whether it is inclusive.
    pub(crate) lower: Option<(KeyDatum, bool)>,
    /// Upper limit and whether it is inclusive.
    pub(crate) upper: Option<(KeyDatum, bool)>,
    /// `IS NULL`.
    pub(crate) is_null: bool,
    /// The conjuncts contradict each other: no row passes.
    pub(crate) never: bool,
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

    /// `x >= 5 AND x <= 5` is `x = 5`, by which HASH and LIST partitions and later
    /// elements of the key are found.
    fn pin_single_value(&mut self) {
        if self.points.is_some() {
            return;
        }
        if let (Some((lower, true)), Some((upper, true))) = (&self.lower, &self.upper) {
            if lower.total_cmp(upper) == Ordering::Equal {
                self.points = Some(vec![lower.clone()]);
            }
        }
    }

    pub(crate) fn admits(&self, datum: &KeyDatum) -> bool {
        self.admits_with(datum, None)
    }

    fn admits_with(&self, datum: &KeyDatum, coll: Option<&super::collation::CollationSpec>) -> bool {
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
            match datum.total_cmp_with(lower, coll) {
                Ordering::Less => return false,
                Ordering::Equal if !inclusive => return false,
                _ => {}
            }
        }
        if let Some((upper, inclusive)) = &self.upper {
            match datum.total_cmp_with(upper, coll) {
                Ordering::Greater => return false,
                Ordering::Equal if !inclusive => return false,
                _ => {}
            }
        }
        match &self.points {
            Some(points) => points.iter().any(|p| p.total_cmp_with(datum, coll) == Ordering::Equal),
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

    pub(crate) fn is_unrestricted(&self) -> bool {
        !self.never && !self.is_null && self.points.is_none() && self.lower.is_none() && self.upper.is_none()
    }
}

/// The value of an expression that reads no row: a literal, a bound
/// parameter, a cast or a sign applied to one.
fn constant_value(expr: &LogicalExpr, params: &[Value]) -> Option<Value> {
    match expr {
        LogicalExpr::Literal(v) => Some(v.clone()),
        LogicalExpr::Parameter { index } => params.get(index.checked_sub(1)?).cloned(),
        // Compared as CHAR(n), where trailing blanks do not count: not a value to look up.
        LogicalExpr::Cast {
            data_type: DataType::Char(_),
            ..
        } => None,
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
            // `-2.25::numeric` is the negative of a cast. NaN and the infinities are no decimals.
            Value::Numeric(text) => parse_decimal(&text).map(|n| Value::Numeric((-n).to_string())),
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

fn exprs_match_ignoring_qualifier(a: &LogicalExpr, b: &LogicalExpr, names: &RelationNames) -> bool {
    match (a, b) {
        (
            LogicalExpr::Column { table: ta, name: na },
            LogicalExpr::Column { table: tb, name: nb },
        ) => na.eq_ignore_ascii_case(nb) && names.accepts(ta.as_ref()) && names.accepts(tb.as_ref()),
        (LogicalExpr::Literal(va), LogicalExpr::Literal(vb)) => va == vb,
        (
            LogicalExpr::BinaryExpr {
                left: la,
                op: oa,
                right: ra,
            },
            LogicalExpr::BinaryExpr {
                left: lb,
                op: ob,
                right: rb,
            },
        ) => oa == ob && exprs_match_ignoring_qualifier(la, lb, names) && exprs_match_ignoring_qualifier(ra, rb, names),
        (
            LogicalExpr::UnaryExpr { op: oa, expr: ea },
            LogicalExpr::UnaryExpr { op: ob, expr: eb },
        ) => oa == ob && exprs_match_ignoring_qualifier(ea, eb, names),
        (
            LogicalExpr::ScalarFunction { fun: fa, args: aa },
            LogicalExpr::ScalarFunction { fun: fb, args: ab },
        ) => {
            fa.eq_ignore_ascii_case(fb)
                && aa.len() == ab.len()
                && aa
                    .iter()
                    .zip(ab.iter())
                    .all(|(x, y)| exprs_match_ignoring_qualifier(x, y, names))
        }
        (
            LogicalExpr::Cast {
                expr: ea,
                data_type: ta,
            },
            LogicalExpr::Cast {
                expr: eb,
                data_type: tb,
            },
        ) => ta == tb && exprs_match_ignoring_qualifier(ea, eb, names),
        _ => false,
    }
}

/// The stored values of a column that a comparison takes for equal to a constant: all those
/// from `lo` to `hi`, as datums.
#[derive(Debug, Clone, PartialEq)]
struct EqualValues {
    lo: KeyDatum,
    hi: KeyDatum,
    /// No value below the constant has the datum `lo`.
    apart_below: bool,
    /// No value above the constant has the datum `hi`.
    apart_above: bool,
}

impl EqualValues {
    /// Those of `value` in a column of type `data_type`, `None` when what the datums say
    /// could differ from what `Evaluator::compare_values` answers for the values. Where IN
    /// finds two values equal (`Evaluator::values_equal`), that comparison does too.
    fn of(value: &Value, data_type: &DataType) -> Option<Self> {
        use chrono::Timelike;
        // A datum keeps the microseconds, a stored time may have nanoseconds.
        let whole = |nanoseconds: u32| nanoseconds % 1_000 == 0;
        let one = |datum: KeyDatum, apart_below: bool, apart_above: bool| Self {
            lo: datum.clone(),
            hi: datum,
            apart_below,
            apart_above,
        };
        match (data_type, value) {
            (DataType::Timestamp | DataType::Timestamptz, Value::Date(day)) => {
                // Such a comparison looks at the date alone.
                let first = day.and_hms_opt(0, 0, 0)?.and_utc().timestamp_micros();
                Some(Self {
                    lo: KeyDatum::Timestamp(first),
                    hi: KeyDatum::Timestamp(first.checked_add(86_400_000_000 - 1)?),
                    apart_below: true,
                    apart_above: true,
                })
            }
            (DataType::Timestamp | DataType::Timestamptz, Value::Timestamp(at)) => Some(one(
                KeyDatum::Timestamp(at.timestamp_micros()),
                whole(at.nanosecond()),
                false,
            )),
            (DataType::Timestamp | DataType::Timestamptz, Value::String(text)) => {
                let at = super::Evaluator::parse_timestamp_string(text)?;
                // The bounds and the rows were cast, which may read the text differently.
                let cast = super::Evaluator::new(std::sync::Arc::new(crate::Schema { columns: vec![] }))
                    .cast_value(value.clone(), data_type)
                    .ok()?;
                (cast == Value::Timestamp(at)).then_some(())?;
                Self::of(&cast, data_type)
            }
            (DataType::Date, Value::String(text)) => {
                let datum = KeyDatum::from_value(&Value::Date(super::Evaluator::parse_date_string(text)?), data_type);
                let datum = datum.ok()?;
                (KeyDatum::for_predicate(value, data_type).as_ref() == Some(&datum)).then_some(())?;
                Some(one(datum, true, true))
            }
            (DataType::Time, _) => {
                let datum = KeyDatum::for_predicate(value, data_type)?;
                let apart_below = match value {
                    Value::Time(at) => whole(at.nanosecond()),
                    _ => false,
                };
                Some(one(datum, apart_below, false))
            }
            _ => {
                let datum = KeyDatum::for_predicate(value, data_type)?;
                Some(one(datum, true, true))
            }
        }
    }

    /// Like [`Self::of`], but also parses PG text-encoded array/IN elements (`Value::String`)
    /// for integer, numeric, and boolean key columns (`S-24`: `= ANY($1)` / `ANY('{1,2}'::int[])`).
    /// Invalid or out-of-range strings return `None` so pruning safely skips restricting.
    fn of_in_element(value: &Value, data_type: &DataType) -> Option<Self> {
        if let Value::String(text) = value {
            let trimmed = text.trim();
            match data_type {
                DataType::Int2 => {
                    let n = trimmed.parse::<i16>().ok()?;
                    return Self::of(&Value::Int2(n), data_type);
                }
                DataType::Int4 => {
                    let n = trimmed.parse::<i32>().ok()?;
                    return Self::of(&Value::Int4(n), data_type);
                }
                DataType::Int8 => {
                    let n = trimmed.parse::<i64>().ok()?;
                    return Self::of(&Value::Int8(n), data_type);
                }
                DataType::Numeric => {
                    let norm = super::numeric_special::parse_numeric_text(trimmed)?;
                    return Self::of(&Value::Numeric(norm), data_type);
                }
                DataType::Boolean => {
                    let b = match trimmed.to_ascii_lowercase().as_str() {
                        "true" | "t" | "1" => true,
                        "false" | "f" | "0" => false,
                        _ => return None,
                    };
                    return Self::of(&Value::Boolean(b), data_type);
                }
                _ => {}
            }
        }
        Self::of(value, data_type)
    }
}

/// The key of a table as conditions are read against it.
struct KeyConditions<'a> {
    key: &'a PartitionKey,
    exprs: &'a [Option<LogicalExpr>],
    transforms: &'a [Option<KeyTransform>],
    types: &'a [DataType],
    names: &'a RelationNames,
    params: &'a [Value],
}

impl KeyConditions<'_> {
    /// Is `expr` the element `slot` of the key, or the column that element transforms?
    /// Then: the type of `expr`, and the transform.
    fn element(&self, slot: usize, expr: &LogicalExpr) -> Option<(&DataType, Option<&KeyTransform>)> {
        let transform = self.transforms.get(slot).and_then(Option::as_ref);
        if let LogicalExpr::Column { table, name } = expr {
            if self.names.accepts(table.as_ref()) {
                if let Some(transform) = transform {
                    let over_it = transform.column.eq_ignore_ascii_case(name);
                    return over_it.then_some((&transform.raw_type, Some(transform)));
                }
                let column = self.key.columns.get(slot).filter(|column| !column.is_empty());
                if column.is_some_and(|column| column.eq_ignore_ascii_case(name)) {
                    return Some((self.types.get(slot)?, None));
                }
            }
        }
        let same = self
            .exprs
            .get(slot)
            .and_then(Option::as_ref)
            .is_some_and(|element| exprs_match_ignoring_qualifier(expr, element, self.names));
        same.then_some((self.types.get(slot)?, None))
    }

    fn is_read_by(&self, expr: &LogicalExpr) -> bool {
        (0..self.key.len()).any(|slot| self.element(slot, expr).is_some())
    }

    /// Tell `out`, one restriction per element, what the conjunct `expr` says about it.
    fn collect(&self, expr: &LogicalExpr, out: &mut [ColumnRestriction]) {
        match expr {
            LogicalExpr::BinaryExpr {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                self.collect(left, out);
                self.collect(right, out);
            }
            LogicalExpr::BinaryExpr { left, op, right } => {
                let op = match op {
                    BinaryOperator::Eq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq => *op,
                    _ => return,
                };
                let (element, constant, op) = match (self.is_read_by(left), self.is_read_by(right)) {
                    (true, false) => (left, right, op),
                    (false, true) => (
                        right,
                        left,
                        match op {
                            BinaryOperator::Lt => BinaryOperator::Gt,
                            BinaryOperator::LtEq => BinaryOperator::GtEq,
                            BinaryOperator::Gt => BinaryOperator::Lt,
                            BinaryOperator::GtEq => BinaryOperator::LtEq,
                            op => op,
                        },
                    ),
                    _ => return,
                };
                if let Some(constant) = constant_value(constant, self.params) {
                    self.compare(element, op, &constant, out);
                }
            }
            LogicalExpr::InList {
                expr,
                list,
                negated: false,
            } if self.is_read_by(expr) => {
                if list.len() == 1 {
                    if let Some(LogicalExpr::ScalarFunction { fun, args }) = list.first() {
                        if fun == super::evaluator::ANY_ARRAY_MARKER_FUNCTION && args.len() == 1 {
                            if let Some(arg) = args.first() {
                                match constant_value(arg, self.params) {
                                    Some(Value::Array(values)) => self.among(expr, values.iter(), out),
                                    Some(Value::String(text)) => {
                                        if let Some(values) = super::Evaluator::parse_pg_text_array(&text) {
                                            self.among_text_array(expr, values.iter(), out);
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            return;
                        }
                    }
                }
                let values: Option<Vec<Value>> = list.iter().map(|item| constant_value(item, self.params)).collect();
                if let Some(values) = values {
                    self.among(expr, values.iter(), out);
                }
            }
            LogicalExpr::InSet {
                expr,
                values,
                negated: false,
            } => self.among(expr, values.iter(), out),
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } if self.is_read_by(expr) => {
                for (limit, op) in [(low, BinaryOperator::GtEq), (high, BinaryOperator::LtEq)] {
                    if let Some(limit) = constant_value(limit, self.params) {
                        self.compare(expr, op, &limit, out);
                    }
                }
            }
            LogicalExpr::IsNull { expr, is_null: true } => {
                for (slot, restriction) in out.iter_mut().enumerate() {
                    restriction.is_null |= self.element(slot, expr).is_some();
                }
            }
            _ => {}
        }
    }

    /// `expr op constant`. A transform keeps the order, so what is said of the column holds
    /// of its keys with the limit included: 10:45 is after 10:30 and in the same hour.
    fn compare(&self, expr: &LogicalExpr, op: BinaryOperator, constant: &Value, out: &mut [ColumnRestriction]) {
        for (slot, restriction) in out.iter_mut().enumerate() {
            let Some((data_type, transform)) = self.element(slot, expr) else {
                continue;
            };
            if matches!(constant, Value::Null) {
                // A comparison with NULL is never true.
                restriction.never = true;
                continue;
            }
            let Some(equal) = EqualValues::of(constant, data_type) else {
                continue;
            };
            if op == BinaryOperator::Eq && equal.lo == equal.hi {
                restriction.add_points(vec![key_of(transform, equal.lo)]);
                continue;
            }
            if transform.is_some_and(|transform| !transform.is_monotone()) {
                continue;
            }
            let apart = transform.is_none();
            match op {
                BinaryOperator::Eq => {
                    restriction.add_lower(key_of(transform, equal.lo), true);
                    restriction.add_upper(key_of(transform, equal.hi), true);
                }
                BinaryOperator::Lt => {
                    restriction.add_upper(key_of(transform, equal.lo), !(apart && equal.apart_below));
                }
                BinaryOperator::LtEq => restriction.add_upper(key_of(transform, equal.hi), true),
                BinaryOperator::Gt => {
                    restriction.add_lower(key_of(transform, equal.hi), !(apart && equal.apart_above));
                }
                BinaryOperator::GtEq => restriction.add_lower(key_of(transform, equal.lo), true),
                _ => {}
            }
        }
    }

    /// `expr IN (values)`.
    fn among<'v>(
        &self,
        expr: &LogicalExpr,
        values: impl Iterator<Item = &'v Value> + Clone,
        out: &mut [ColumnRestriction],
    ) {
        self.among_with(expr, values, out, EqualValues::of);
    }

    /// `expr = ANY(text_array)` where elements arrive as `Value::String` from PG text arrays (`S-24`).
    fn among_text_array<'v>(
        &self,
        expr: &LogicalExpr,
        values: impl Iterator<Item = &'v Value> + Clone,
        out: &mut [ColumnRestriction],
    ) {
        self.among_with(expr, values, out, EqualValues::of_in_element);
    }

    fn among_with<'v>(
        &self,
        expr: &LogicalExpr,
        values: impl Iterator<Item = &'v Value> + Clone,
        out: &mut [ColumnRestriction],
        resolve: fn(&Value, &DataType) -> Option<EqualValues>,
    ) {
        for (slot, restriction) in out.iter_mut().enumerate() {
            let Some((data_type, transform)) = self.element(slot, expr) else {
                continue;
            };
            // A NULL in the list matches no row.
            let equal: Option<Vec<EqualValues>> = values
                .clone()
                .filter(|value| !matches!(value, Value::Null))
                .map(|value| resolve(value, data_type))
                .collect();
            let Some(equal) = equal else {
                continue;
            };
            if equal.iter().all(|one| one.lo == one.hi) {
                let mut points: Vec<KeyDatum> = equal.into_iter().map(|one| key_of(transform, one.lo)).collect();
                if transform.is_some() {
                    // Many values may have one key.
                    points.sort_by(KeyDatum::total_cmp);
                    points.dedup_by(|a, b| a.total_cmp(b) == Ordering::Equal);
                }
                restriction.add_points(points);
                continue;
            }
            if transform.is_some_and(|transform| !transform.is_monotone()) {
                continue;
            }
            // From the least of them to the greatest.
            let lowest = equal.iter().map(|one| &one.lo).min_by(|a, b| a.total_cmp(b));
            let highest = equal.iter().map(|one| &one.hi).max_by(|a, b| a.total_cmp(b));
            if let (Some(lowest), Some(highest)) = (lowest, highest) {
                restriction.add_lower(key_of(transform, lowest.clone()), true);
                restriction.add_upper(key_of(transform, highest.clone()), true);
            }
        }
    }
}

/// The key value of a column value `raw`: itself, for an element that is no transform.
fn key_of(transform: Option<&KeyTransform>, raw: KeyDatum) -> KeyDatum {
    match transform {
        Some(transform) => transform.apply(&raw),
        None => raw,
    }
}

/// Point-restriction summary extracted from predicates on a 1-column placement key
/// (without the 256-combination limit of [`prune_with`]).
#[derive(Debug, Clone, PartialEq)]
pub enum KeyPoints {
    /// Predicates do not restrict the key to a finite point set.
    All,
    /// Predicates are unsatisfiable (`x = 1 AND x = 2`, empty `IN`/`ANY`).
    Nothing,
    /// Finite set of candidate datums (`IS NULL` is `KeyDatum::Null`).
    Points(Vec<KeyDatum>),
}

/// Extract point restrictions for a 1-column key (`PARTITION BY COMMUNITY`) from `predicates`
/// without imposing the 256-item cap of [`prune_with`].
#[allow(clippy::too_many_arguments)]
pub fn key_points(
    key: &PartitionKey,
    key_exprs: &[Option<LogicalExpr>],
    key_transforms: &[Option<KeyTransform>],
    key_types: &[DataType],
    collations: &[Option<super::collation::CollationSpec>],
    predicates: &[&LogicalExpr],
    names: &RelationNames,
    params: &[Value],
) -> KeyPoints {
    if key.len() != 1 || predicates.is_empty() {
        return KeyPoints::All;
    }
    let mut restrictions = vec![ColumnRestriction::default(); 1];
    let conditions = KeyConditions {
        key,
        exprs: key_exprs,
        transforms: key_transforms,
        types: key_types,
        names,
        params,
    };
    for predicate in predicates {
        conditions.collect(predicate, &mut restrictions);
    }
    if let (Some(restriction), Some(collation)) = (restrictions.first_mut(), collations.first()) {
        if collation.as_ref().is_some_and(|spec| !spec.binary) {
            restriction.lower = None;
            restriction.upper = None;
        }
    }
    let Some(restriction) = restrictions.first_mut() else {
        return KeyPoints::All;
    };
    restriction.pin_single_value();
    if restriction.never {
        return KeyPoints::Nothing;
    }
    if restriction.is_unrestricted() {
        return KeyPoints::All;
    }
    match restriction.candidates() {
        Some(pts) if pts.is_empty() => KeyPoints::Nothing,
        Some(pts) => KeyPoints::Points(pts),
        None => KeyPoints::All,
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
    prune_with(
        key,
        &[],
        &[],
        key_types,
        PartitionHashMode::HeliosV1,
        &[],
        bounds,
        predicates,
        names,
        params,
    )
}

/// Collect per-column predicate restrictions over `key` without any combination cap.
#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_restrictions(
    key: &PartitionKey,
    key_exprs: &[Option<LogicalExpr>],
    key_transforms: &[Option<KeyTransform>],
    key_types: &[DataType],
    collations: &[Option<super::collation::CollationSpec>],
    predicates: &[&LogicalExpr],
    names: &RelationNames,
    params: &[Value],
) -> Vec<ColumnRestriction> {
    let key_len = key.len();
    let mut restrictions = vec![ColumnRestriction::default(); key_len];
    let conditions = KeyConditions {
        key,
        exprs: key_exprs,
        transforms: key_transforms,
        types: key_types,
        names,
        params,
    };
    for predicate in predicates {
        conditions.collect(predicate, &mut restrictions);
    }
    // A condition compares text byte by byte, whatever the collation of the key: the order
    // of the bounds says nothing about it.
    for (restriction, collation) in restrictions.iter_mut().zip(collations) {
        if collation.as_ref().is_some_and(|spec| !spec.binary) {
            restriction.lower = None;
            restriction.upper = None;
        }
    }
    for restriction in &mut restrictions {
        restriction.pin_single_value();
    }
    restrictions
}

/// Like [`prune`], supporting expression keys, hidden transforms, collations, and table
/// [`PartitionHashMode`].
#[allow(clippy::too_many_arguments)]
pub fn prune_with(
    key: &PartitionKey,
    key_exprs: &[Option<LogicalExpr>],
    key_transforms: &[Option<KeyTransform>],
    key_types: &[DataType],
    hash_mode: PartitionHashMode,
    collations: &[Option<super::collation::CollationSpec>],
    bounds: &[&PartitionBound],
    predicates: &[&LogicalExpr],
    names: &RelationNames,
    params: &[Value],
) -> Vec<bool> {
    let key_len = key.len();
    let restrictions = collect_restrictions(
        key,
        key_exprs,
        key_transforms,
        key_types,
        collations,
        predicates,
        names,
        params,
    );
    if restrictions.iter().all(ColumnRestriction::is_unrestricted) {
        return vec![true; bounds.len()];
    }
    if restrictions.iter().any(|r| r.never) {
        return vec![false; bounds.len()];
    }
    // What such a bound names is not a set of values: where a value lies is in
    // placement metadata, or in another table.
    if !key.strategy.bound_tells() {
        return vec![true; bounds.len()];
    }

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
                if let Some(slot) =
                    route_with(bounds.iter().copied(), k, key_types, hash_mode, collations).and_then(|i| keep.get_mut(i))
                {
                    *slot = true;
                }
            }
            return keep;
        }
    }

    let Some(first) = restrictions.first() else {
        return vec![true; bounds.len()];
    };
    let first_coll = collations.first().and_then(Option::as_ref);
    bounds
        .iter()
        .map(|bound| match bound {
            PartitionBound::Default
            | PartitionBound::Hash { .. }
            | PartitionBound::VectorCluster { .. }
            | PartitionBound::Community { .. }
            | PartitionBound::Reference { .. } => true,
            PartitionBound::List(values) => values.iter().any(|v| first.admits_with(v, first_coll)),
            PartitionBound::Range { from, to } => {
                range_may_match_with(first, from.first(), to.first(), key_len == 1, first_coll)
            }
        })
        .collect()
}

/// Can a range partition whose first key column runs from `from` to `to` hold
/// a value the restriction admits?
fn range_may_match_with(
    restriction: &ColumnRestriction,
    from: Option<&RangeDatum>,
    to: Option<&RangeDatum>,
    single_column: bool,
    coll: Option<&super::collation::CollationSpec>,
) -> bool {
    if restriction.is_null {
        return false;
    }
    let below_upper = |datum: &KeyDatum| match to {
        Some(RangeDatum::Value(t)) => match datum.total_cmp_with(t, coll) {
            Ordering::Less => true,
            Ordering::Equal => !single_column,
            Ordering::Greater => false,
        },
        Some(RangeDatum::MinValue) => false,
        _ => true,
    };
    let at_or_above_lower = |datum: &KeyDatum| match from {
        Some(RangeDatum::Value(f)) => datum.total_cmp_with(f, coll) != Ordering::Less,
        Some(RangeDatum::MaxValue) => false,
        _ => true,
    };
    if let Some(points) = &restriction.points {
        return points
            .iter()
            .any(|p| restriction.admits_with(p, coll) && below_upper(p) && at_or_above_lower(p));
    }
    if let Some((lower, _)) = &restriction.lower {
        if !below_upper(lower) {
            return false;
        }
    }
    if let Some((upper, inclusive)) = &restriction.upper {
        match from {
            Some(RangeDatum::Value(f)) => match upper.total_cmp_with(f, coll) {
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
    // The statement on the parent has placed the row, and a row that waits to be moved
    // to its new cluster may be changed where it is.
    let placed = |table: &PartitionedTable, child: &str| {
        if crate::partition_keys_exec::routing_for(&table.name) {
            Ok(true)
        } else {
            Err(written_directly(table, child))
        }
    };
    if row_passes(&engine, partition, value_of, placed)? {
        Ok(Value::Boolean(true))
    } else {
        Err(partition_constraint_error(partition))
    }
}

/// The words of a statement; a name in double quotes is one word, or part of one.
pub(crate) fn words(sql: &str) -> impl Iterator<Item = &str> {
    let mut quoted = false;
    sql.split(move |c: char| {
        quoted ^= c == '"';
        !quoted && c.is_whitespace()
    })
    .filter(|word| !word.is_empty())
}

/// A row given to a partition whose table alone can tell where rows go.
fn written_directly(table: &PartitionedTable, child: &str) -> Error {
    let short = |name: &str| name.rsplit('.').next().unwrap_or(name).to_string();
    let (child, parent) = (short(child), short(&table.name));
    let reason = match table.key.strategy {
        PartitionStrategy::Vector => "the centroids of that table decide which cluster a row belongs to",
        PartitionStrategy::Hilbert | PartitionStrategy::Zorder => {
            "the curve layout of that table decides which cluster a row belongs to"
        }
        PartitionStrategy::Community => "the community map of that table decides which partition a row belongs to",
        PartitionStrategy::Reference => "rows of that table go where the row they reference is",
        PartitionStrategy::Range | PartitionStrategy::List | PartitionStrategy::Hash => {
            "the partition key of that table decides which partition a row belongs to"
        }
    };
    wrong_object(format!(
        "cannot write to \"{child}\" directly, it is a partition of \"{parent}\" and {reason}: write to \"{parent}\""
    ))
}

/// Does a row belong in `partition` under the partitioning `engine` has now:
/// does every level above it route the row's key to the level below? True
/// for a table that is not a partition, and for a level `PARTITION BY REFERENCE`,
/// which looks at another table. `value_of` gives the row's value of a column; a key
/// column it does not give is an error.
pub fn row_belongs_in(
    engine: &crate::storage::StorageEngine,
    partition: &str,
    value_of: impl Fn(&str) -> Option<Value>,
) -> Result<bool> {
    let placed = |table: &PartitionedTable, child: &str| {
        if let Some(spec) = &table.vector_spec {
            let vector = match value_of(&spec.column) {
                Some(Value::Vector(vector)) => Some(vector),
                _ => None,
            };
            let home = table.partition_of_vector(vector.as_deref());
            return Ok(home.is_some_and(|home| home.name == child));
        }
        if table.curve_layout.is_some() {
            let mut key = Vec::with_capacity(table.key.columns.len());
            for (col, ty) in table.key.columns.iter().zip(table.key_types.iter()) {
                let val = value_of(col).unwrap_or(Value::Null);
                key.push(KeyDatum::from_value(&val, ty)?);
            }
            let home = table.partition_of_curve(&key);
            return Ok(home.is_some_and(|home| home.name == child));
        }
        if let Some(spec) = &table.community_spec {
            let (Some(col), Some(ty)) = (table.key.columns.first(), table.key_types.first()) else {
                return Ok(true);
            };
            let val = value_of(col).unwrap_or(Value::Null);
            let datum = KeyDatum::from_value(&val, ty)?;
            let h = partition_hash(std::slice::from_ref(&datum));
            let n = spec.partitions.max(1);
            let default_head = crate::storage::partition_community::CommunityHead::default();
            let head = table.community.as_deref().unwrap_or(&default_head);
            let pid = head.home(engine, h, n)?;
            let home = table
                .partitions
                .iter()
                .find(|p| matches!(p.bound, PartitionBound::Community { id } if id == pid));
            return Ok(home.is_some_and(|home| home.name == child));
        }
        Ok(true)
    };
    row_passes(engine, partition, &value_of, placed)
}

/// [`row_belongs_in`] with the answer for a level by VECTOR or by REFERENCE from
/// `placed(table, child)`.
fn row_passes(
    engine: &crate::storage::StorageEngine,
    partition: &str,
    value_of: impl Fn(&str) -> Option<Value>,
    placed: impl Fn(&PartitionedTable, &str) -> Result<bool>,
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
        if !table.bound_tells() {
            if table.partition(&child).is_none() || !placed(&table, &child)? {
                return Ok(false);
            }
            child = parent;
            continue;
        }
        let mut key = Vec::with_capacity(table.key.len());
        if table.is_all_plain_cols {
            for (column, data_type) in table.key.columns.iter().zip(table.key_types.iter()) {
                let value = value_of(column).ok_or_else(|| {
                    Error::query_execution(format!(
                        "cannot verify the partition constraint of \"{partition}\": key column \"{column}\" is not \
                         part of its constraint"
                    ))
                })?;
                key.push(KeyDatum::from_value(&value, data_type)?);
            }
        } else {
            let mut row: Option<(super::Evaluator, Tuple)> = None;
            key = table.key_of(
                |column| value_of(column).map(Cow::Owned),
                |expr| {
                    let (evaluator, tuple) = match &mut row {
                        Some(row) => row,
                        None => {
                            let schema = engine.catalog().get_table_schema(&parent)?;
                            let values = schema
                                .columns
                                .iter()
                                .map(|col| value_of(&col.name).unwrap_or(Value::Null))
                                .collect();
                            row.insert((super::Evaluator::new(std::sync::Arc::new(schema)), Tuple::new(values)))
                        }
                    };
                    evaluator.evaluate(expr, tuple)
                },
            )?;
        }
        let target = route_with(
            table.partitions.iter().map(|p| &p.bound),
            &key,
            &table.key_types,
            table.hash_mode,
            &table.key_collations,
        )
        .and_then(|i| table.partitions.get(i));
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

/// The body of `satisfies_hash_partition(parent regclass, modulus int, remainder int, VARIADIC key_args)`:
/// returns `true` if `key_args` hash to `remainder` modulo `modulus` under `parent`'s
/// persisted [`PartitionHashMode`].
pub fn eval_satisfies_hash_partition(args: &[Value]) -> Result<Value> {
    let Some(engine) = super::sequences::current_engine() else {
        return Err(Error::query_execution(
            "satisfies_hash_partition cannot run outside a statement",
        ));
    };
    if args.len() < 4 {
        return Err(Error::query_execution(
            "satisfies_hash_partition expects (regclass, modulus, remainder, key...)",
        ));
    }
    let Some(parent) = resolve_regclass_table_name(&engine, args.first()) else {
        return Err(Error::query_execution(
            "satisfies_hash_partition: relation does not exist",
        ));
    };
    let Some(table) = crate::storage::partition_catalog::partitioned_table(&engine, &parent)? else {
        return Err(wrong_object(format!("\"{parent}\" is not a hash-partitioned table")));
    };
    if table.key.strategy != PartitionStrategy::Hash {
        return Err(wrong_object(format!("\"{parent}\" is not a hash-partitioned table")));
    }
    let to_i64 = |v: &Value| match v {
        Value::Int2(i) => Some(i64::from(*i)),
        Value::Int4(i) => Some(i64::from(*i)),
        Value::Int8(i) => Some(*i),
        _ => None,
    };
    let modulus = args
        .get(1)
        .and_then(to_i64)
        .filter(|&m| m > 0)
        .ok_or_else(|| Error::sql_state("22023", "modulus for hash partition must be greater than zero"))? as u64;
    let remainder = args
        .get(2)
        .and_then(to_i64)
        .filter(|&r| r >= 0 && (r as u64) < modulus)
        .ok_or_else(|| {
            Error::sql_state(
                "22023",
                "remainder for hash partition must be non-negative and less than modulus",
            )
        })? as u64;
    let key_args = args.get(3..).unwrap_or_default();
    if key_args.len() != table.key_types.len() {
        return Err(Error::sql_state(
            "22023",
            format!(
                "satisfies_hash_partition expected {} partition key arguments, got {}",
                table.key_types.len(),
                key_args.len()
            ),
        ));
    }
    let mut key = Vec::with_capacity(key_args.len());
    for (arg, ty) in key_args.iter().zip(table.key_types.iter()) {
        key.push(KeyDatum::from_value(arg, ty)?);
    }
    let h = partition_hash_with_mode(&key, &table.key_types, table.hash_mode);
    Ok(Value::Boolean(h % modulus == remainder))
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
            elems: Vec::new(),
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
    fn partition_by_parses_expressions_and_flags_the_mysql_form() {
        let clause = extract_partition_by("CREATE TABLE t (a int) PARTITION BY RANGE ((a + 1))")
            .unwrap()
            .unwrap();
        assert_eq!(clause.items.len(), 1);
        assert_eq!(clause.items[0].expr_sql.as_deref(), Some("a + 1"));
        let clause = extract_partition_by("CREATE TABLE t (a text) PARTITION BY LIST (lower(a))")
            .unwrap()
            .unwrap();
        assert_eq!(clause.items.len(), 1);
        assert_eq!(clause.items[0].expr_sql.as_deref(), Some("lower(a)"));
        let clause =
            extract_partition_by("CREATE TABLE t (d int) PARTITION BY RANGE (d) (PARTITION p0 VALUES LESS THAN (10))")
                .unwrap()
                .unwrap();
        assert!(clause.mysql_style);
        assert!(clause.mysql_inline.is_some());
        let clause = extract_partition_by("CREATE TABLE t (d int) PARTITION BY HASH (d) PARTITIONS 4")
            .unwrap()
            .unwrap();
        assert!(clause.mysql_style);
        assert!(clause.mysql_inline.is_some());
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

    /// What a condition says of a stored value, the pruning may not deny: the rows that
    /// pass it lie in partitions that are read. Every pair of a stored value and a constant
    /// here, by every comparison, for the column and all its transforms.
    #[test]
    fn a_row_that_passes_is_in_a_partition_that_is_read() {
        use super::super::Evaluator;
        use crate::{Column, Schema, Tuple};
        use rust_decimal::Decimal;

        let at = |text: &str| Value::Timestamp(text.parse::<chrono::DateTime<chrono::Utc>>().unwrap());
        let on = |text: &str| Value::Date(text.parse().unwrap());
        let time = |text: &str| Value::Time(text.parse().unwrap());
        let text = |text: &str| Value::String(text.to_string());
        let decimal = |text: &str| Value::Numeric(text.parse::<Decimal>().unwrap().to_string());

        let instants: Vec<Value> = [
            "1969-12-31T23:59:59.999999Z",
            "1970-01-01T00:00:00Z",
            "2026-04-30T23:30:00Z",
            "2026-05-01T00:00:00Z",
            "2026-05-01T00:00:00.000001Z",
            "2026-05-01T00:00:00.000001500Z",
            "2026-05-01T10:30:00Z",
            "2026-05-01T23:59:59.999999999Z",
            "2026-05-02T00:00:00Z",
        ]
        .map(at)
        .to_vec();
        let days = ["1969-12-31", "2026-04-30", "2026-05-01", "2026-05-02"]
            .map(on)
            .to_vec();
        let written: Vec<Value> = [
            "2026-05-01",
            "2026-05-01 00:00:00",
            "2026-05-01T00:00:00",
            "2026-05-01 10:30",
            "2026-05-01 10:30:00",
            "2026-05-01 10:30:00+02",
            "2026-05-01T00:30:00+02:00",
            "2026-05-01T00:30:00-02:00",
            "2026-05-01 00:00:00.0000015",
            "20260501",
            "today",
            "epoch",
            "x",
            "",
        ]
        .map(text)
        .to_vec();
        let times = ["00:00:00", "10:30:00", "10:30:00.0000005", "23:59:59.999999"]
            .map(time)
            .to_vec();
        let whole = |most: i64| -> Vec<i64> { vec![-most - 1, -11, -10, -1, 0, 1, 7, 9, 10, most] };
        let int2 = whole(i64::from(i16::MAX))
            .into_iter()
            .map(|n| Value::Int2(n as i16))
            .collect::<Vec<_>>();
        let int4 = whole(i64::from(i32::MAX))
            .into_iter()
            .map(|n| Value::Int4(n as i32))
            .collect::<Vec<_>>();
        let int8 = whole(i64::MAX).into_iter().map(Value::Int8).collect::<Vec<_>>();
        let floats = [-1.5, -0.0, 0.0, 7.0, 9_007_199_254_740_993.0, f64::INFINITY]
            .map(Value::Float8)
            .to_vec();
        let not_a_number = vec![Value::Float8(f64::NAN), Value::Float4(f32::NAN)];
        let decimals = ["-1.5", "0", "7", "7.0", "7.00", "9.999"].map(decimal).to_vec();
        let texts = [
            "",
            "7",
            "a",
            "ab",
            "abc",
            "abd",
            "b",
            "\u{e9}",
            "\u{1F600}x",
            "7.0",
            " 7",
        ]
        .map(text)
        .to_vec();
        let bytes = [&[][..], &[0], &[0, 1], b"abc", b"\xff"]
            .map(|b| Value::Bytes(b.to_vec()))
            .to_vec();
        let ids: Vec<Value> = (0..4).map(|n| Value::Uuid(uuid::Uuid::from_u128(n * 77))).collect();
        let id_texts: Vec<Value> = ids
            .iter()
            .flat_map(|id| {
                [
                    id.to_string(),
                    id.to_string().to_uppercase(),
                    id.to_string().replace('-', ""),
                ]
            })
            .map(Value::String)
            .collect();
        let booleans = [true, false].map(Value::Boolean).to_vec();

        let constants: Vec<Value> = [
            &instants,
            &days,
            &written,
            &times,
            &int2,
            &int4,
            &int8,
            &floats,
            &not_a_number,
            &decimals,
            &texts,
            &bytes,
            &ids,
            &id_texts,
            &booleans,
        ]
        .into_iter()
        .flatten()
        .cloned()
        .chain([Value::Null])
        .collect();

        let mut lost: Vec<String> = Vec::new();
        let mut pruned = 0_usize;
        let mut passed = 0_usize;
        for (data_type, stored) in [
            (DataType::Timestamp, &instants),
            (DataType::Timestamptz, &instants),
            (DataType::Date, &days),
            (DataType::Time, &times),
            (DataType::Int2, &int2),
            (DataType::Int4, &int4),
            (DataType::Int8, &int8),
            (DataType::Float8, &floats),
            (DataType::Numeric, &decimals),
            (DataType::Text, &texts),
            (DataType::Varchar(None), &texts),
            (DataType::Bytea, &bytes),
            (DataType::Uuid, &ids),
            (DataType::Boolean, &booleans),
        ] {
            let schema = Schema::new(vec![Column::new("c", data_type.clone())]);
            let evaluator = Evaluator::new(std::sync::Arc::new(schema.clone()));
            let mut elements = vec![(None, data_type.clone())];
            for item in [
                "day(c)",
                "month(c)",
                "year(c)",
                "hour(c)",
                "truncate(c, 10)",
                "truncate(c, 2)",
                "bucket(c, 7)",
            ] {
                if let Ok(Some(transform)) = KeyTransform::recognise(item, &schema) {
                    let key_type = transform.key_type();
                    elements.push((Some(transform), key_type));
                }
            }
            for (transform, key_type) in elements {
                let name = if transform.is_some() { "" } else { "c" };
                let key = key(PartitionStrategy::List, &[name]);
                // One partition for each key, as no two partitions may have the same one.
                let mut keys: Vec<KeyDatum> = Vec::new();
                let places: Vec<usize> = stored
                    .iter()
                    .map(|value| {
                        let datum = KeyDatum::from_value(value, &data_type).unwrap();
                        let datum = key_of(transform.as_ref(), datum);
                        let known = keys.iter().position(|k| k.total_cmp(&datum) == Ordering::Equal);
                        known.unwrap_or_else(|| {
                            keys.push(datum);
                            keys.len() - 1
                        })
                    })
                    .collect();
                let partitions: Vec<PartitionBound> = keys
                    .into_iter()
                    .map(|datum| PartitionBound::List(vec![datum]))
                    .collect();
                let bounds: Vec<&PartitionBound> = partitions.iter().collect();
                let transforms = [transform.clone()];
                let mut try_out = |condition: &LogicalExpr| {
                    let read = prune_with(
                        &key,
                        &[],
                        &transforms,
                        std::slice::from_ref(&key_type),
                        PartitionHashMode::HeliosV1,
                        &[],
                        &bounds,
                        &[condition],
                        &RelationNames::default(),
                        &[],
                    );
                    for (value, place) in stored.iter().zip(&places) {
                        let read = read[*place];
                        let answer = evaluator.evaluate(condition, &Tuple::new(vec![value.clone()]));
                        let passes = matches!(answer, Ok(Value::Boolean(true)));
                        if passes && !read {
                            lost.push(format!("{data_type:?} {transform:?}: {value:?} passes {condition:?}"));
                        }
                        pruned += usize::from(!read);
                        passed += usize::from(passes);
                    }
                };
                for constant in &constants {
                    let literal = || LogicalExpr::Literal(constant.clone());
                    for op in [
                        BinaryOperator::Eq,
                        BinaryOperator::Lt,
                        BinaryOperator::LtEq,
                        BinaryOperator::Gt,
                        BinaryOperator::GtEq,
                    ] {
                        try_out(&cmp(col("c"), op, literal()));
                        try_out(&cmp(literal(), op, col("c")));
                    }
                    for other in stored.iter().chain([&Value::Null, constant]) {
                        try_out(&LogicalExpr::InList {
                            expr: Box::new(col("c")),
                            list: vec![literal(), LogicalExpr::Literal(other.clone())],
                            negated: false,
                        });
                        for (low, high) in [(constant, other), (other, constant)] {
                            try_out(&LogicalExpr::Between {
                                expr: Box::new(col("c")),
                                low: Box::new(LogicalExpr::Literal(low.clone())),
                                high: Box::new(LogicalExpr::Literal(high.clone())),
                                negated: false,
                            });
                        }
                    }
                }
            }
        }
        let first: Vec<&String> = lost.iter().take(20).collect();
        assert!(
            lost.is_empty(),
            "{} rows are not read, among them {first:#?}",
            lost.len()
        );
        assert!(pruned > 10_000 && passed > 10_000, "{pruned} {passed}");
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

    #[test]
    fn parses_vector_subpartition_and_reference_syntax() {
        let v = extract_partition_by(
            "CREATE TABLE docs (id INT, emb VECTOR(16)) \
             PARTITION BY VECTOR (emb USING l2, CLUSTERS 16) \
             WITH (nprobe_default = 3, auto_split_rows = 500, boundary_replication = 1)",
        )
        .unwrap()
        .unwrap();
        assert_eq!(v.strategy, PartitionStrategy::Vector);
        let vs = v.vector_spec.unwrap();
        assert_eq!(vs.column, "emb");
        assert_eq!(vs.metric, VectorMetric::L2);
        assert_eq!(vs.clusters, 16);
        assert_eq!(vs.nprobe_default, 3);
        assert_eq!(vs.auto_split_rows, Some(500));
        assert_eq!(vs.boundary_replication, 1);

        let sub = extract_partition_by(
            "CREATE TABLE mem (id INT, tenant TEXT, emb VECTOR(16)) \
             PARTITION BY LIST (tenant) AUTOMATIC \
             SUBPARTITION BY VECTOR (emb USING cosine, CLUSTERS 8) \
             WITH (nprobe_default = 2)",
        )
        .unwrap()
        .unwrap();
        assert_eq!(sub.strategy, PartitionStrategy::List);
        assert!(sub.auto_spec.is_some());
        let sspec = sub.vector_subpartition.unwrap();
        assert_eq!(sspec.column, "emb");
        assert_eq!(sspec.metric, VectorMetric::Cosine);
        assert_eq!(sspec.clusters, 8);
        assert_eq!(sspec.nprobe_default, 2);

        let r = extract_partition_by("CREATE TABLE chunks (id INT, doc_id INT) PARTITION BY REFERENCE (fk_chunks_doc)")
            .unwrap()
            .unwrap();
        assert_eq!(r.strategy, PartitionStrategy::Reference);
        assert_eq!(r.reference_fk.as_deref(), Some("fk_chunks_doc"));

        let vkey = PartitionKey {
            strategy: PartitionStrategy::Vector,
            columns: vec!["emb".to_string()],
            elems: Vec::new(),
        };
        assert_eq!(
            parse_bound("FOR VALUES CLUSTER 7", &vkey, &[DataType::Vector(16)]).unwrap(),
            PartitionBound::VectorCluster { cluster_id: 7 }
        );
        let rkey = PartitionKey {
            strategy: PartitionStrategy::Reference,
            columns: vec!["fk_chunks_doc".to_string()],
            elems: Vec::new(),
        };
        assert_eq!(
            parse_bound("FOR VALUES REFERENCE \"docs_auto_acme\"", &rkey, &[]).unwrap(),
            PartitionBound::Reference {
                parent_partition: "docs_auto_acme".to_string(),
            }
        );
    }

    #[test]
    fn refuses_mysql_subpartition_without_partition_list() {
        for sql in [
            concat!(
                "CREATE TABLE t (id INT, k INT) PARTITION BY RANGE (id) ",
                "SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4",
            ),
            "ALTER TABLE t PARTITION BY RANGE (id) SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4",
            concat!(
                "CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) ",
                "SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4",
            ),
        ] {
            let err = extract_partition_by(sql).unwrap().unwrap_err();
            assert_eq!(crate::protocol::postgres::handler::sqlstate_for_error(&err), "0A000", "{sql}: {err}");
        }
        for sql in [
            "CREATE TABLE t (id INT, k INT) PARTITION BY RANGE (id) SUBPARTITION BY HASH (k) SUBPARTITIONS 4",
            "ALTER TABLE t PARTITION BY RANGE (id) SUBPARTITION BY HASH (k) SUBPARTITIONS 4",
            "CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) SUBPARTITION BY HASH (k) SUBPARTITIONS 4",
        ] {
            let err = extract_partition_by(sql).unwrap().unwrap_err();
            assert_eq!(crate::protocol::postgres::handler::sqlstate_for_error(&err), "42601", "{sql}: {err}");
        }
        let with_partitions = extract_partition_by(concat!(
            "CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) ",
            "SUBPARTITION BY HASH (k) SUBPARTITIONS 4 PARTITIONS 2",
        ))
        .unwrap()
        .unwrap();
        let inline = with_partitions.mysql_inline.unwrap();
        assert_eq!(inline.partitions.len(), 2);
        assert_eq!(inline.subpartition.unwrap().count, 4);

        for sql in [
            concat!(
                "CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) PARTITIONS 4 ",
                "SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4;",
            ),
            "ALTER TABLE t PARTITION BY HASH (id) PARTITIONS 4 SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4;",
            concat!(
                "CREATE TABLE t (id INT, k INT) PARTITION BY RANGE (id) ",
                "(PARTITION p0 VALUES LESS THAN (10)) SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4;",
            ),
        ] {
            let err = extract_partition_by(sql).unwrap().unwrap_err();
            assert_eq!(crate::protocol::postgres::handler::sqlstate_for_error(&err), "0A000", "{sql}: {err}");
        }
        for sql in [
            concat!(
                "CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) PARTITIONS 4 ",
                "SUBPARTITION BY HASH (k) SUBPARTITIONS 4;",
            ),
            concat!(
                "CREATE TABLE t (id INT, k INT) PARTITION BY RANGE (id) ",
                "(PARTITION p0 VALUES LESS THAN (10)) SUBPARTITION BY HASH (k) SUBPARTITIONS 4;",
            ),
            "CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) PARTITIONS 4 EXTRA_GARBAGE;",
            "CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) PARTITIONS 4abc;",
            concat!(
                "CREATE TABLE t (id INT, k INT) PARTITION BY RANGE (id) ",
                "(PARTITION p0 VALUES LESS THAN (10)) EXTRA_GARBAGE;",
            ),
            concat!(
                "CREATE TABLE t (id INT, k INT) PARTITION BY RANGE (id) ",
                "SUBPARTITION BY HASH (k) SUBPARTITIONS 4 (PARTITION p0 VALUES LESS THAN (10)) EXTRA_GARBAGE;",
            ),
        ] {
            let err = extract_partition_by(sql).unwrap().unwrap_err();
            assert_eq!(crate::protocol::postgres::handler::sqlstate_for_error(&err), "42601", "{sql}: {err}");
        }
        for sql in [
            "CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) PARTITIONS 4;",
            "CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) PARTITIONS 4 /* comment */;",
            "CREATE TABLE t (id INT, k INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10));",
            concat!(
                "CREATE TABLE t (id INT, k INT) PARTITION BY RANGE (id) ",
                "(PARTITION p0 VALUES LESS THAN (10)) /* comment */;",
            ),
        ] {
            let clause = extract_partition_by(sql).unwrap().unwrap();
            assert!(clause.mysql_inline.is_some(), "{sql}");
        }
    }

    #[test]
    fn mysql_inline_comments_quotes_and_per_partition_tails() {
        for (sql, expected_parts, expected_sub) in [
            (
                "CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) /* c */ PARTITIONS 4;",
                4,
                None,
            ),
            (
                "ALTER TABLE t PARTITION BY HASH (id) -- c\n PARTITIONS 4;",
                4,
                None,
            ),
            (
                "/* lead */ CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) \
                 SUBPARTITION BY HASH (k) SUBPARTITIONS 4 /* /* nested */ ok */ PARTITIONS 2;",
                2,
                Some(4),
            ),
            (
                "ALTER TABLE t PARTITION BY RANGE (id) /* ok */ (PARTITION p0 VALUES LESS THAN (10) /* ok */);",
                1,
                None,
            ),
        ] {
            let clause = extract_partition_by(sql).unwrap().unwrap();
            let inline = clause.mysql_inline.expect(sql);
            assert_eq!(inline.partitions.len(), expected_parts, "{sql}");
            assert_eq!(inline.subpartition.map(|s| s.count), expected_sub, "{sql}");
        }

        for (sql, code) in [
            (
                "CREATE TABLE t (id INT, k INT) PARTITION BY HASH (id) /* c */ \
                 PARTITIONS 4 SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4;",
                "0A000",
            ),
            (
                "ALTER TABLE t PARTITION BY HASH (id) /* c */ \
                 PARTITIONS 4 SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4;",
                "0A000",
            ),
            (
                "ALTER TABLE t PARTITION BY HASH (id) -- c\n \
                 PARTITIONS 4 SUBPARTITION BY HASH (k) SUBPARTITIONS 4;",
                "42601",
            ),
            (
                "ALTER TABLE t PARTITION BY RANGE (id) /* c */ (PARTITION p0 VALUES LESS THAN (10)) EXTRA_GARBAGE;",
                "42601",
            ),
            (
                "CREATE TABLE t (id INT) PARTITION BY RANGE (id) \
                 (PARTITION p0 VALUES LESS THAN (10) EXTRA_GARBAGE);",
                "42601",
            ),
            (
                "CREATE TABLE t (id INT) PARTITION BY RANGE (id) \
                 (PARTITION p0 VALUES LESS THAN MAXVALUE EXTRA_GARBAGE);",
                "42601",
            ),
            (
                "CREATE TABLE t (id INT) PARTITION BY RANGE (id) \
                 (PARTITION p0 VALUES LESS THAN (10) (SUBPARTITION s0));",
                "42601",
            ),
            (
                "CREATE TABLE t (id INT) PARTITION BY LIST (id) (PARTITION p0 VALUES IN (1, 2) EXTRA_GARBAGE);",
                "42601",
            ),
            (
                "CREATE TABLE t (id INT) PARTITION BY HASH (id) (PARTITION p0 EXTRA_GARBAGE, PARTITION p1);",
                "42601",
            ),
            (
                "ALTER TABLE t PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10) EXTRA_GARBAGE);",
                "42601",
            ),
        ] {
            let err = extract_partition_by(sql).unwrap().unwrap_err();
            assert_eq!(crate::protocol::postgres::handler::sqlstate_for_error(&err), code, "{sql}: {err}");
        }

        for sql in [
            "ALTER TABLE t /* PARTITION BY RANGE (id) */ ADD COLUMN x INT;",
            "/* PARTITION BY RANGE (id) */ CREATE TABLE t (id INT);",
        ] {
            assert!(partition_by_offset(sql).is_none(), "{sql}");
            assert!(extract_partition_by(sql).is_none(), "{sql}");
        }

        let real_sql = "/* PARTITION BY RANGE (id) */ CREATE TABLE t (id INT) PARTITION BY HASH (id) PARTITIONS 2;";
        let offset = partition_by_offset(real_sql).unwrap();
        assert!(real_sql[offset..].starts_with("PARTITION BY HASH"));
        assert_eq!(
            extract_partition_by(real_sql).unwrap().unwrap().mysql_inline.unwrap().partitions.len(),
            2
        );

        let lit_sql = "CREATE TABLE t (id INT, s TEXT) PARTITION BY LIST (s) \
                       (PARTITION \"p\"\"0\" VALUES IN ('/* keep */', '-- keep'));";
        let lit_inline = extract_partition_by(lit_sql).unwrap().unwrap().mysql_inline.unwrap();
        assert_eq!(lit_inline.partitions[0].name.as_deref(), Some("p\"0"));
        assert_eq!(lit_inline.partitions[0].bound_sql, "FOR VALUES IN ('/* keep */', '-- keep')");

        let ident_sql = "CREATE TABLE t (id INT, s TEXT) PARTITION BY LIST (s) \
                         (PARTITION \"p/*x*/\" VALUES IN ('a'));";
        let ident_inline = extract_partition_by(ident_sql).unwrap().unwrap().mysql_inline.unwrap();
        assert_eq!(ident_inline.partitions[0].name.as_deref(), Some("p/*x*/"));
    }

    #[test]
    fn strategy_b9_predicates_and_discriminants() {
        let cases = [
            (PartitionStrategy::Range, 0u32, "RANGE", "r", false, false, true),
            (PartitionStrategy::List, 1u32, "LIST", "l", false, false, true),
            (PartitionStrategy::Hash, 2u32, "HASH", "h", false, false, true),
            (PartitionStrategy::Vector, 3u32, "VECTOR", "v", true, true, false),
            (PartitionStrategy::Reference, 4u32, "REFERENCE", "f", true, false, false),
            (PartitionStrategy::Hilbert, 5u32, "HILBERT", "b", true, true, false),
            (PartitionStrategy::Zorder, 6u32, "ZORDER", "z", true, true, false),
            (PartitionStrategy::Community, 7u32, "COMMUNITY", "c", true, true, false),
        ];
        for (strat, disc, kw, pg, makes, moves, tells) in cases {
            assert_eq!(bincode::serialize(&strat).unwrap(), disc.to_le_bytes());
            assert_eq!(strat.keyword(), kw);
            assert_eq!(strat.pg_char(), pg);
            assert_eq!(PartitionStrategy::from_keyword(kw), Some(strat));
            assert_eq!(strat.makes_its_partitions(), makes);
            assert_eq!(strat.moves_rows_itself(), moves);
            assert_eq!(strat.bound_tells(), tells);
        }
        assert_eq!(PartitionStrategy::from_keyword("UNKNOWN"), None);
    }

    #[test]
    fn bound_discriminants_and_cluster_community_round_trips() {
        let bounds = [
            (
                PartitionBound::Range {
                    from: vec![RangeDatum::MinValue],
                    to: vec![RangeDatum::MaxValue],
                },
                0u32,
            ),
            (PartitionBound::List(vec![KeyDatum::Int(1)]), 1u32),
            (
                PartitionBound::Hash {
                    modulus: 4,
                    remainder: 1,
                },
                2u32,
            ),
            (PartitionBound::Default, 3u32),
            (PartitionBound::VectorCluster { cluster_id: 7 }, 4u32),
            (
                PartitionBound::Reference {
                    parent_partition: "p_0".to_string(),
                },
                5u32,
            ),
            (PartitionBound::Community { id: 3 }, 6u32),
        ];
        for (bound, disc) in bounds {
            let encoded = bincode::serialize(&bound).unwrap();
            assert_eq!(&encoded[..4], &disc.to_le_bytes(), "bound={bound:?}");
        }

        for strategy in [
            PartitionStrategy::Vector,
            PartitionStrategy::Hilbert,
            PartitionStrategy::Zorder,
        ] {
            let key = PartitionKey {
                strategy,
                columns: vec!["k".to_string()],
                elems: vec![PartitionKeyElem::plain("k")],
            };
            let parsed = parse_bound("FOR VALUES CLUSTER 7", &key, &[DataType::Int8]).unwrap();
            assert_eq!(parsed, PartitionBound::VectorCluster { cluster_id: 7 });
            assert_eq!(parsed.to_sql(), "FOR VALUES CLUSTER 7");
            assert!(parse_bound("FOR VALUES COMMUNITY 3", &key, &[DataType::Int8]).is_err());
        }

        let comm_key = PartitionKey {
            strategy: PartitionStrategy::Community,
            columns: vec!["ent".to_string()],
            elems: vec![PartitionKeyElem::plain("ent")],
        };
        let parsed = parse_bound("FOR VALUES COMMUNITY 3", &comm_key, &[DataType::Int8]).unwrap();
        assert_eq!(parsed, PartitionBound::Community { id: 3 });
        assert_eq!(parsed.to_sql(), "FOR VALUES COMMUNITY 3");
        assert!(parse_bound("FOR VALUES CLUSTER 3", &comm_key, &[DataType::Int8]).is_err());
    }
}
