//! Logical query plan structures
//!
//! This module defines the logical plan representation for SQL queries.
//! The logical plan is a tree of operators that represents the semantics
//! of a query without specifying how it should be executed.

#[cfg(feature = "ha-tier1")]
use crate::Column;
use crate::{DataType, Schema, Value};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use super::constraints::ConstraintEnforcement;
use super::explain_options::ExplainOptions;
use super::type_inference::TypeInference;

/// Helper module for `Arc<Schema>` serialization
mod arc_schema_serde {
    use super::*;
    use serde::{Deserializer, Serializer};

    pub fn serialize<S>(schema: &Arc<Schema>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        schema.as_ref().serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Arc<Schema>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let schema = Schema::deserialize(deserializer)?;
        Ok(Arc::new(schema))
    }
}

/// Trigger timing specification (BEFORE, AFTER, INSTEAD OF)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TriggerTiming {
    /// Fire before the operation
    Before,
    /// Fire after the operation
    After,
    /// Fire instead of the operation (views/tables only)
    InsteadOf,
}

/// Trigger event (INSERT, UPDATE, DELETE, TRUNCATE)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TriggerEvent {
    /// INSERT event
    Insert,
    /// UPDATE event (optionally restricted to columns)
    Update(Option<Vec<String>>),
    /// DELETE event
    Delete,
    /// TRUNCATE event (PostgreSQL: FOR EACH STATEMENT only)
    Truncate,
}

/// Trigger for each clause (ROW or STATEMENT)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TriggerFor {
    /// Fire once per affected row
    Row,
    /// Fire once per statement
    Statement,
}

/// Transition table reference for REFERENCING clause
/// Used in statement-level triggers to access all affected rows as a virtual table
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TransitionTable {
    /// OLD TABLE AS alias_name - access old row values (UPDATE/DELETE)
    OldTable { alias: String },
    /// NEW TABLE AS alias_name - access new row values (INSERT/UPDATE)
    NewTable { alias: String },
}

/// A single item in a RETURNING clause
///
/// Represents one expression in `RETURNING expr1, expr2, ...`
///
/// The variants are a LOWERING convenience for `Planner::convert_returning`;
/// they are not what decides an item's meaning. `sql::returning::
/// ReturningProjection::bind` reads the SHAPE of each item once per statement
/// (a `Column`, or an `Expression` that is a plain column reference under any
/// qualifier/alias, both bind to the catalog column; anything else is typed as
/// the SELECT list types it) and produces BOTH the output schema and the
/// projected values from the same bindings. Do not add a variant to fix a
/// type or value problem — fix `bind`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ReturningItem {
    /// Wildcard (`RETURNING *`) - return all columns
    Wildcard,
    /// A simple column reference (`RETURNING col_name`)
    Column(String),
    /// An arbitrary expression with an alias (`RETURNING expr AS alias`)
    Expression {
        /// The expression to evaluate
        expr: LogicalExpr,
        /// The output column name/alias
        alias: String,
    },
}

/// ON CONFLICT action for INSERT ... ON CONFLICT DO NOTHING / DO UPDATE
///
/// # The `conflict_target` (the ARBITER)
///
/// `ON CONFLICT (<cols>)` / `ON CONFLICT ON CONSTRAINT <name>` does not merely
/// document which constraint the author had in mind: in PostgreSQL it SELECTS
/// the constraint, and a collision on any OTHER constraint is an ordinary 23505
/// that the ON CONFLICT clause does not handle at all.
///
/// The planner used to validate the target (42P10 when it matched nothing) and
/// then THROW IT AWAY, so both executor families upserted on "whatever index
/// trips first" — with the PRIMARY KEY probed first. Two silent wrongs followed
/// from that: a PK collision on a statement targeting a UNIQUE column was
/// swallowed into an update instead of raising, and a row colliding on BOTH
/// updated the PK's row rather than the target's. Carrying the resolved column
/// set on the plan is what lets `ArtIndexManager::find_unique_conflict`
/// arbitrate on the constraint the statement actually named.
///
/// `None` means a TARGETLESS `ON CONFLICT` (and MySQL's
/// `ON DUPLICATE KEY UPDATE`), which really does mean "any unique constraint" —
/// the historical behaviour, and correct for that spelling only.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum OnConflictAction {
    /// ON CONFLICT DO NOTHING — silently skip conflicting rows
    DoNothing {
        /// The resolved arbiter columns, or `None` for a targetless clause.
        /// A conflict on a constraint OUTSIDE this set is raised, not skipped
        /// (PostgreSQL does the same): silently swallowing the rows of a
        /// mis-targeted statement is the worse of the two failures.
        conflict_target: Option<Vec<String>>,
    },
    /// ON CONFLICT DO UPDATE SET col = expr — upsert semantics
    DoUpdate {
        /// Column assignments (col_name, expression).
        /// Expressions may reference `EXCLUDED.col` for the proposed insert values.
        assignments: Vec<(String, LogicalExpr)>,
        /// Optional `WHERE` predicate for the `DO UPDATE` arm.
        /// May reference existing-row columns and `EXCLUDED.col`.
        selection: Option<LogicalExpr>,
        /// The resolved arbiter columns, or `None` for a targetless clause.
        /// A conflict on a constraint OUTSIDE this set is raised as 23505
        /// rather than upserted onto a row the statement never named.
        conflict_target: Option<Vec<String>>,
    },
}

/// Trigger type: Regular or Constraint
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum TriggerType {
    /// Regular trigger (default)
    #[default]
    Regular,
    /// Constraint trigger - always deferrable, fires at commit
    Constraint,
}

/// Trigger execution characteristics for deferred execution
/// PostgreSQL-compatible DEFERRABLE and INITIALLY DEFERRED/IMMEDIATE
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct TriggerCharacteristics {
    /// Whether the trigger can be deferred (DEFERRABLE vs NOT DEFERRABLE)
    pub deferrable: bool,
    /// Whether the trigger starts deferred (INITIALLY DEFERRED vs INITIALLY IMMEDIATE)
    pub initially_deferred: bool,
}

impl TriggerCharacteristics {
    /// Create default non-deferrable trigger characteristics
    pub fn new() -> Self {
        Self::default()
    }

    /// Create deferrable trigger that starts immediate
    pub fn deferrable() -> Self {
        Self {
            deferrable: true,
            initially_deferred: false,
        }
    }

    /// Create deferrable trigger that starts deferred
    pub fn deferrable_initially_deferred() -> Self {
        Self {
            deferrable: true,
            initially_deferred: true,
        }
    }
}

/// Logical plan node
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum LogicalPlan {
    /// Scan a table
    Scan {
        /// Table name
        table_name: String,
        /// Table alias (for JOIN disambiguation)
        alias: Option<String>,
        /// Schema of the table
        #[serde(with = "arc_schema_serde")]
        schema: Arc<Schema>,
        /// Optional projection (column indices)
        projection: Option<Vec<usize>>,
        /// Time-travel AS OF clause
        as_of: Option<AsOfClause>,
    },

    /// Scan with storage-level predicate pushdown
    /// This combines scanning and filtering at the storage layer for efficiency
    FilteredScan {
        /// Table name
        table_name: String,
        /// Table alias (for JOIN disambiguation)
        alias: Option<String>,
        /// Schema of the table
        #[serde(with = "arc_schema_serde")]
        schema: Arc<Schema>,
        /// Optional projection (column indices)
        projection: Option<Vec<usize>>,
        /// Predicate pushed down to storage layer
        predicate: Option<LogicalExpr>,
        /// Time-travel AS OF clause
        as_of: Option<AsOfClause>,
    },

    /// Filter rows based on a predicate
    Filter {
        /// Input plan
        input: Box<LogicalPlan>,
        /// Filter predicate
        predicate: LogicalExpr,
    },

    /// Project columns
    Project {
        /// Input plan
        input: Box<LogicalPlan>,
        /// Expressions to project
        exprs: Vec<LogicalExpr>,
        /// Aliases for projected columns
        aliases: Vec<String>,
        /// Whether to deduplicate results (DISTINCT)
        distinct: bool,
        /// DISTINCT ON expressions (PostgreSQL extension)
        distinct_on: Option<Vec<LogicalExpr>>,
        /// GH#29: the range-table alias this projection's OUTPUT is known by
        /// when it is a derived table or an expanded view in `FROM`
        /// (`FROM (SELECT …) AS s`, `FROM myview AS v`). `Some(alias)` makes
        /// [`LogicalPlan::schema`] and the executor stamp every output column
        /// with `source_table = alias` — the same thing `handle_scan` does for
        /// a base table — so a qualified reference `s.id` resolves AT RUNTIME
        /// even when another `FROM` entry carries an `id` of its own. `None`
        /// for every other projection (the plan shape and the output schema
        /// are then exactly what they were before GH#29).
        ///
        /// Not persisted: a materialized view's plan is stored as bincode,
        /// which is positional, so a new field would make every plan written
        /// by an earlier release undecodable. `#[serde(skip)]` keeps the
        /// layout byte-identical; the executor's `CREATE MATERIALIZED VIEW`
        /// path first rewrites the plan so it needs no stamp
        /// ([`LogicalPlan::destamp_source_aliases`]) and refuses only the
        /// shadowed shape that cannot be rewritten.
        #[serde(skip)]
        source_alias: Option<String>,
    },

    /// Aggregate
    Aggregate {
        /// Input plan
        input: Box<LogicalPlan>,
        /// Group by expressions
        group_by: Vec<LogicalExpr>,
        /// Aggregate expressions
        aggr_exprs: Vec<LogicalExpr>,
        /// HAVING clause (filter on aggregated results)
        having: Option<LogicalExpr>,
    },

    /// Join two plans
    Join {
        /// Left input
        left: Box<LogicalPlan>,
        /// Right input
        right: Box<LogicalPlan>,
        /// Join type
        join_type: JoinType,
        /// Join condition
        on: Option<LogicalExpr>,
        /// LATERAL join - right side can reference left side columns
        #[serde(default)]
        lateral: bool,
    },

    /// Sort
    Sort {
        /// Input plan
        input: Box<LogicalPlan>,
        /// Sort expressions
        exprs: Vec<LogicalExpr>,
        /// Ascending or descending for each expression
        asc: Vec<bool>,
    },

    /// Limit
    Limit {
        /// Input plan
        input: Box<LogicalPlan>,
        /// Number of rows to return (resolved at plan time when the
        /// SQL used a literal; set to `usize::MAX` as a sentinel when
        /// `LIMIT $N` was used — the executor resolves the real value
        /// from `limit_param` at execution time).
        limit: usize,
        /// Number of rows to skip (same semantics as `limit`).
        offset: usize,
        /// When `Some(n)`, the real LIMIT was `$n` — executor must
        /// resolve from parameters before running.
        #[serde(default)]
        limit_param: Option<usize>,
        /// When `Some(n)`, the real OFFSET was `$n` — executor must
        /// resolve from parameters before running.
        #[serde(default)]
        offset_param: Option<usize>,
    },

    /// UNION - combine results from two queries
    Union {
        /// Left input plan
        left: Box<LogicalPlan>,
        /// Right input plan
        right: Box<LogicalPlan>,
        /// If true, keep duplicates (UNION ALL)
        all: bool,
    },

    /// INTERSECT - rows that appear in both queries
    Intersect {
        /// Left input plan
        left: Box<LogicalPlan>,
        /// Right input plan
        right: Box<LogicalPlan>,
        /// If true, keep duplicates (INTERSECT ALL)
        all: bool,
    },

    /// EXCEPT - rows in left that don't appear in right
    Except {
        /// Left input plan
        left: Box<LogicalPlan>,
        /// Right input plan
        right: Box<LogicalPlan>,
        /// If true, keep duplicates (EXCEPT ALL)
        all: bool,
    },

    /// Insert values
    Insert {
        /// Table name
        table_name: String,
        /// Column names (if specified)
        columns: Option<Vec<String>>,
        /// Values to insert
        values: Vec<Vec<LogicalExpr>>,
        /// RETURNING clause (expressions to return from affected rows)
        returning: Option<Vec<ReturningItem>>,
        /// ON CONFLICT action (DO NOTHING or DO UPDATE)
        on_conflict: Option<OnConflictAction>,
    },

    /// Insert from a SELECT query (INSERT INTO ... SELECT ...)
    InsertSelect {
        /// Target table name
        table_name: String,
        /// Target column names (if specified)
        columns: Option<Vec<String>>,
        /// Source SELECT query plan
        source: Box<LogicalPlan>,
        /// RETURNING clause (expressions to return from affected rows)
        returning: Option<Vec<ReturningItem>>,
        /// ON CONFLICT action (DO NOTHING or DO UPDATE). `None` keeps the staged
        /// bulk path; `Some` runs through the `INSERT ... VALUES` conflict arms.
        on_conflict: Option<OnConflictAction>,
    },

    /// Create table
    CreateTable {
        /// Table name
        name: String,
        /// Column definitions
        columns: Vec<ColumnDef>,
        /// If table already exists, do nothing
        if_not_exists: bool,
        /// Table constraints (FK, CHECK, UNIQUE)
        #[serde(default)]
        constraints: Vec<TableConstraint>,
    },

    /// Drop table
    DropTable {
        /// Table name
        name: String,
        /// If table doesn't exist, do nothing
        if_exists: bool,
    },

    /// Multiple DROP operations in a single statement (`DROP TABLE a, b`).
    /// Each sub-plan is a single-object Drop (DropTable/DropView/…) executed
    /// in sequence.
    DropMulti {
        /// The individual drop plans to execute in order.
        drops: Vec<LogicalPlan>,
    },

    /// Truncate table (remove all rows)
    Truncate {
        /// Table name
        table_name: String,
    },

    /// Update rows
    Update {
        /// Table name
        table_name: String,
        /// Assignments (column name, value expression)
        assignments: Vec<(String, LogicalExpr)>,
        /// Optional WHERE clause
        selection: Option<LogicalExpr>,
        /// RETURNING clause (expressions to return from affected rows)
        returning: Option<Vec<ReturningItem>>,
        /// True when `UPDATE ONLY parent` skips descendant `INHERITS` tables.
        #[serde(default)]
        only: bool,
    },

    /// Delete rows
    Delete {
        /// Table name
        table_name: String,
        /// Optional WHERE clause
        selection: Option<LogicalExpr>,
        /// RETURNING clause (expressions to return from affected rows)
        returning: Option<Vec<ReturningItem>>,
        /// True when `DELETE FROM ONLY parent` skips descendant `INHERITS` tables.
        #[serde(default)]
        only: bool,
    },

    /// Create index
    CreateIndex {
        /// Index name
        name: String,
        /// Table name
        table_name: String,
        /// Column name
        column_name: String,
        /// Index type (e.g., "hnsw")
        index_type: Option<String>,
        /// Index options (e.g., quantization, pq_subquantizers, etc.)
        options: Vec<IndexOption>,
        /// If index already exists, do nothing
        if_not_exists: bool,
    },

    /// Create a named sequence (for nextval / currval / setval).
    ///
    /// HeliosDB's sequences are currently process-scoped in-memory
    /// counters (see `evaluator::sequences`). This is enough to unblock
    /// Prisma / Drizzle / Django migrations that emit
    /// `CREATE SEQUENCE` DDL but don't rely on cross-connection
    /// monotonicity. Persistent sequences are a follow-up.
    CreateSequence {
        /// Sequence name (already normalised)
        name: String,
        /// Silently succeed if the sequence already exists
        if_not_exists: bool,
        /// `AS <type>` — "smallint" | "integer" | "bigint" (None ⇒ bigint).
        data_type: Option<String>,
        /// `START WITH` value (None ⇒ type/sign default)
        start_value: Option<i64>,
        /// `INCREMENT BY` step (None ⇒ default 1)
        increment_by: Option<i64>,
        /// Explicit `MINVALUE n` (None ⇒ NO MINVALUE / type-or-sign default).
        min_value: Option<i64>,
        /// `NO MINVALUE` was written explicitly (forces the type/sign default
        /// even if a non-default could otherwise be inferred).
        no_minvalue: bool,
        /// Explicit `MAXVALUE n` (None ⇒ NO MAXVALUE / type-or-sign default).
        max_value: Option<i64>,
        /// `NO MAXVALUE` was written explicitly.
        no_maxvalue: bool,
        /// `CACHE n` (None ⇒ 1).
        cache: Option<i64>,
        /// `CYCLE` (true) / `NO CYCLE` (false, the default).
        cycle: bool,
        /// `OWNED BY <table>.<col>` (None ⇒ unowned / OWNED BY NONE).
        owned_by: Option<(String, String)>,
    },

    /// `ALTER SEQUENCE [IF EXISTS] <name> <actions...>` — parsed by a custom
    /// pre-sqlparser path (sqlparser 0.53 has no `AlterSequence` variant). The
    /// executor applies each present action to the persisted definition and,
    /// for RESTART, rewrites the durable high-water state.
    AlterSequence(crate::sql::parser::AlterSequenceAction),

    /// `DROP SEQUENCE [IF EXISTS] <name>` — removes both the definition and the
    /// high-water state record. (Previously `DROP SEQUENCE` fell through to
    /// `DROP TABLE`; the planner now routes `ObjectType::Sequence` here.)
    DropSequence {
        /// Sequence name (already normalised).
        name: String,
        /// Silently succeed if the sequence does not exist.
        if_exists: bool,
    },

    /// `CREATE TYPE <name> AS ENUM (label1, label2, …)` — KanttBan
    /// #20 (v3.31.0). Registers the labels in the catalog at
    /// `meta:enum_type:<name>`. Subsequent `CREATE TABLE` references
    /// to this type get rewritten to `TEXT` + an implicit `CHECK (col
    /// IN (labels…))` constraint at plan time, so the labels are
    /// enforced at the storage layer without runtime registry
    /// lookups. Composite / range / domain types are not supported
    /// and emit a clear error at parse time.
    CreateEnumType {
        /// Type name (already normalised).
        name: String,
        /// The enum's allowed labels, in declaration order.
        labels: Vec<String>,
    },

    /// `DROP TYPE <name>` — removes a registered enum or custom user type.
    DropEnumType {
        /// Type name (already normalised).
        name: String,
        /// Silently succeed if the type isn't registered.
        if_exists: bool,
    },

    /// PG 18 DDL/utility statement parsed by `pg_frontend::ddl`.
    PgUtilityDdl(crate::sql::pg_frontend::stmt::PgUtilityDdlPlan),

    /// `CREATE SCHEMA [IF NOT EXISTS] <name>` — accepted as a namespace
    /// no-op. HeliosDB stores tables in a single flat namespace and lets
    /// `schema.table` resolve as a composite table name, so this simply
    /// succeeds instead of erroring (`Statement not yet supported`). See the
    /// Token Dashboard outstanding item #5.
    CreateSchema {
        /// Schema name (already normalised).
        name: String,
        /// Silently succeed if the schema already exists.
        if_not_exists: bool,
    },

    /// `DROP SCHEMA [IF EXISTS] s1[, s2 …] [CASCADE|RESTRICT]`. Schema
    /// membership is a catalog prefix scan over `schema.table` keys (the
    /// namespacing makes it free — no separate member records). RESTRICT
    /// (`cascade == false`, the default) errors when a schema still has member
    /// tables; CASCADE drops every member through the ordinary DROP-table funnel
    /// (so Stage-0 partition-child cascade composes). A missing schema errors
    /// unless `if_exists`.
    DropSchema {
        /// Schema names to drop (already normalised, bare).
        names: Vec<String>,
        /// Silently succeed on a missing schema.
        if_exists: bool,
        /// CASCADE: drop member tables too. RESTRICT (false) errors if non-empty.
        cascade: bool,
    },

    /// `CREATE EXTENSION <name>` — install a named extension. For
    /// `hdb_code` this runs the code-graph bootstrap (see
    /// `src/code_graph/storage.rs::bootstrap_tables`). Unknown
    /// extension names return a clear error unless `if_not_exists`
    /// is set.
    CreateExtension {
        /// Extension name (already normalised, lower-case).
        name: String,
        /// Silently succeed if the extension is already installed or
        /// unrecognised in a known-safe way.
        if_not_exists: bool,
    },

    /// `CREATE DATABASE <name>` — registers a new tenant in the
    /// in-memory `TenantManager` with `IsolationMode::DatabasePerTenant`.
    /// Reserved names (`heliosdb`, `postgres`) are refused unless
    /// `IF NOT EXISTS` is set. This is the SQL surface for Bug 1 from
    /// the dashboard-migration triage; it intentionally wraps the
    /// existing tenant-management infrastructure rather than
    /// introducing a new storage layer.
    CreateDatabase {
        /// Database / tenant name (case-preserving, normalised below).
        name: String,
        /// Silently succeed if the name is already registered or is
        /// one of the reserved names.
        if_not_exists: bool,
    },

    /// `DROP DATABASE <name>` — removes a tenant from the
    /// `TenantManager`. Reserved names are always refused.
    DropDatabase {
        /// Database / tenant name.
        name: String,
        /// Silently succeed if the name doesn't exist.
        if_exists: bool,
    },

    /// `DROP EXTENSION <name>` — uninstall. Phase 1 drops the
    /// `_hdb_code_*` tables (cascade-style); future phases may keep
    /// data and only unregister functions.
    DropExtension { name: String, if_exists: bool },

    /// Alter column storage mode
    /// Changes per-column storage mode (Dictionary, Content-Addressed, Columnar)
    AlterColumnStorage {
        /// Table name
        table_name: String,
        /// Column name
        column_name: String,
        /// New storage mode
        storage_mode: crate::ColumnStorageMode,
    },

    // === ALTER TABLE operations ===
    /// Add a column to an existing table
    AlterTableAddColumn {
        /// Table name
        table_name: String,
        /// Column definition
        column_def: ColumnDef,
        /// IF NOT EXISTS
        if_not_exists: bool,
    },

    /// Drop a column from an existing table
    AlterTableDropColumn {
        /// Table name
        table_name: String,
        /// Column name to drop
        column_name: String,
        /// IF EXISTS
        if_exists: bool,
        /// CASCADE
        cascade: bool,
    },

    /// Rename a column in an existing table
    AlterTableRenameColumn {
        /// Table name
        table_name: String,
        /// Old column name
        old_column_name: String,
        /// New column name
        new_column_name: String,
    },

    /// Change a column's NULL / NOT NULL metadata.
    AlterTableAlterColumnNullability {
        /// Table name
        table_name: String,
        /// Column name
        column_name: String,
        /// Whether the column should allow NULL values
        nullable: bool,
    },

    /// Rename a table
    AlterTableRename {
        /// Current table name
        table_name: String,
        /// New table name
        new_table_name: String,
    },

    /// `ALTER TABLE [IF EXISTS] <name> SET SCHEMA <new_schema>` — move a table
    /// (or view) into another schema. Implemented as a rename of the storage
    /// key to `<new_schema>.<table>` (or the bare name when moving to `public`),
    /// reusing the RENAME-TABLE data/metadata migration. sqlparser 0.53 has no
    /// `SetSchema` operation, so this is produced by a custom pre-parse
    /// (mirroring `AlterSequence` / `AlterColumnStorage`).
    AlterTableSetSchema {
        /// Resolved storage key of the table to move (session `search_path`
        /// applied at plan time).
        table_name: String,
        /// Target schema name (`public` moves the table to the bare key-space).
        new_schema: String,
        /// IF EXISTS — a missing table is a no-op rather than an error.
        if_exists: bool,
    },

    /// Add a foreign-key constraint to an existing table.
    /// Mirrors the inline `REFERENCES …` form already supported in
    /// CREATE TABLE; persists FK metadata via
    /// `catalog.add_foreign_key` and creates the FK ART index.
    AlterTableAddForeignKey {
        /// Table name (owning the FK)
        table_name: String,
        /// Optional constraint name (auto-generated if absent)
        constraint_name: Option<String>,
        /// Local columns
        columns: Vec<String>,
        /// Referenced (parent) table
        references_table: String,
        /// Referenced (parent) columns
        references_columns: Vec<String>,
        /// ON DELETE action (logical-plan form, converted at executor time)
        on_delete: Option<ReferentialAction>,
        /// ON UPDATE action (logical-plan form, converted at executor time)
        on_update: Option<ReferentialAction>,
        /// DEFERRABLE
        deferrable: bool,
        /// INITIALLY DEFERRED
        initially_deferred: bool,
        /// Runtime enforcement mode
        enforcement: ConstraintEnforcement,
    },

    /// Change an existing FK constraint's enforcement mode.
    AlterTableAlterConstraintEnforcement {
        /// Table name owning the constraint
        table_name: String,
        /// Constraint name
        constraint_name: String,
        /// New enforcement mode
        enforcement: ConstraintEnforcement,
    },

    /// ALTER TABLE … DROP CONSTRAINT [IF EXISTS] name [CASCADE]
    AlterTableDropConstraint {
        /// Table name owning the constraint
        table_name: String,
        /// Constraint name to drop (FK / UNIQUE / CHECK)
        constraint_name: String,
        /// IF EXISTS — a missing constraint is a no-op rather than an error
        if_exists: bool,
    },

    /// Multiple ALTER TABLE operations in a single statement
    AlterTableMulti {
        /// The individual ALTER TABLE operations to execute sequentially
        operations: Vec<LogicalPlan>,
    },

    // === Phase 3: Database Branching ===
    /// Create a database branch
    CreateBranch {
        /// Branch name
        branch_name: String,
        /// If branch already exists, do nothing
        if_not_exists: bool,
        /// Parent branch (None = CURRENT)
        parent: Option<String>,
        /// Creation point
        as_of: AsOfClause,
        /// Branch options
        options: Vec<BranchOption>,
    },

    /// Drop a database branch
    DropBranch {
        /// Branch name
        branch_name: String,
        /// If branch doesn't exist, do nothing
        if_exists: bool,
    },

    /// Action for `ALTER [DATABASE] BRANCH <name> ...`
    AlterBranch {
        /// Branch name
        branch_name: String,
        /// Operation to apply (`DETACH ...` or `SET (...)`)
        action: AlterBranchAction,
    },

    /// Reset a branch's overlay deltas in `O(delta)` time (`N-L08`).
    ResetBranch {
        /// Target branch name (`None` = current session branch).
        branch_name: Option<String>,
        /// Preserve original fork snapshot & `bmeta:{id}:fork` when true.
        keep_snapshot: bool,
    },

    /// Merge a branch into another
    MergeBranch {
        /// Source branch
        source: String,
        /// Target branch
        target: String,
        /// Merge options
        options: Vec<MergeOption>,
    },

    /// Switch to a database branch
    UseBranch {
        /// Branch name to switch to
        branch_name: String,
    },

    /// List all database branches
    ShowBranches,

    // === Phase 3: Materialized Views ===
    /// Create materialized view
    CreateMaterializedView {
        /// View name
        name: String,
        /// Query definition
        query: Box<LogicalPlan>,
        /// Materialized view options
        options: Vec<MaterializedViewOption>,
        /// If view already exists, do nothing
        if_not_exists: bool,
    },

    /// Refresh materialized view
    RefreshMaterializedView {
        /// View name
        name: String,
        /// Concurrent refresh (doesn't block reads)
        concurrent: bool,
        /// Use incremental refresh (apply deltas instead of full recompute)
        incremental: bool,
    },

    /// Drop materialized view
    DropMaterializedView {
        /// View name
        name: String,
        /// If view doesn't exist, do nothing
        if_exists: bool,
    },

    /// Alter materialized view options
    AlterMaterializedView {
        /// View name
        name: String,
        /// Options to set (key-value pairs)
        options: std::collections::HashMap<String, String>,
    },

    // === Regular Views (non-materialized) ===
    /// Create a regular view (virtual table)
    CreateView {
        /// View name
        name: String,
        /// Query definition (stored as SQL string for expansion)
        query_sql: String,
        /// If view already exists, do nothing
        if_not_exists: bool,
        /// OR REPLACE - replace existing view
        or_replace: bool,
        /// The creating session's `search_path` schema (first non-`public`
        /// entry), captured at plan time so the view body binds at CREATE, not
        /// per-reader. `None` = created under `public`.
        creator_schema: Option<String>,
        /// `WITH (security_invoker = …)`; `None` when not given (the reader's
        /// rights, as with `true`).
        security_invoker: Option<bool>,
    },

    /// Drop a regular view
    DropView {
        /// View name
        name: String,
        /// If view doesn't exist, do nothing
        if_exists: bool,
    },

    // === Phase 3: System Views ===
    /// RETIRED. Never built: a system view plans as a [`LogicalPlan::Scan`]
    /// of its name. The variant keeps its place only because this enum is
    /// persisted positionally (the stored plan of a materialized view):
    /// removing it would renumber every variant after it. Executing one is an
    /// error.
    SystemView {
        /// View name
        name: String,
        /// Arguments (for function-like views)
        args: Vec<LogicalExpr>,
    },

    // === Table Functions ===
    /// Table-valued function (e.g., generate_series, unnest)
    ///
    /// Produces a virtual table from a function call in the FROM clause.
    /// For example: `SELECT * FROM generate_series(1, 10)`
    TableFunction {
        /// Function name (e.g., "generate_series", "unnest")
        function_name: String,
        /// Evaluated arguments as logical expressions
        args: Vec<LogicalExpr>,
        /// Optional alias for the virtual table
        alias: Option<String>,
        /// Optional column alias for the function's single output column,
        /// e.g. the `i` in `FROM generate_series(1, 10) g(i)`. Priority #6
        /// of the pgrust-corpus diagnosis: previously dropped entirely, so
        /// a `SELECT i FROM ... g(i)` referencing the aliased column name
        /// failed with "Column 'i' not found in schema" because the output
        /// column stayed named after the function itself
        /// (`generate_series`/`unnest`).
        column_alias: Option<String>,
    },

    /// Common Table Expression (WITH clause)
    With {
        /// CTE definitions (name -> query plan -> optional column aliases)
        /// Column aliases rename the output columns (e.g., `nums(n)` renames column to `n`)
        ctes: Vec<(String, Box<LogicalPlan>, Option<Vec<String>>)>,
        /// Main query plan
        query: Box<LogicalPlan>,
        /// Whether this is WITH RECURSIVE
        recursive: bool,
    },

    /// Create a trigger
    CreateTrigger {
        /// Trigger name
        name: String,
        /// Table name
        table_name: String,
        /// Trigger timing (BEFORE, AFTER, INSTEAD OF)
        timing: TriggerTiming,
        /// Trigger events (INSERT, UPDATE, DELETE)
        events: Vec<TriggerEvent>,
        /// For each row or statement
        for_each: TriggerFor,
        /// Optional WHEN clause condition
        when_condition: Option<Box<LogicalExpr>>,
        /// Trigger body statements
        body: Vec<LogicalPlan>,
        /// If trigger already exists, do nothing
        if_not_exists: bool,
        /// REFERENCING clause: transition table aliases for statement-level triggers
        referencing: Vec<TransitionTable>,
        /// DEFERRABLE characteristics (DEFERRABLE, INITIALLY DEFERRED/IMMEDIATE)
        characteristics: TriggerCharacteristics,
        /// Trigger type (Regular or Constraint)
        trigger_type: TriggerType,
        /// Referenced constraint name (for CONSTRAINT triggers with FROM clause)
        from_constraint: Option<String>,
        /// Name of the function invoked via `EXECUTE FUNCTION/PROCEDURE f()`.
        /// Used to resolve the trigger-function body for BEFORE-row NEW
        /// mutation (the `NEW.col = expr; RETURN NEW` pattern).
        function_name: Option<String>,
    },

    /// Drop a trigger
    DropTrigger {
        /// Trigger name
        name: String,
        /// Table name (optional for some databases)
        table_name: Option<String>,
        /// If trigger doesn't exist, do nothing
        if_exists: bool,
    },

    /// Explain a query plan
    Explain {
        /// The plan to explain
        input: Box<LogicalPlan>,
        /// EXPLAIN options (FORMAT, ANALYZE, VERBOSE, STORAGE, AI, etc.)
        options: ExplainOptions,
    },

    // === Transaction Control ===
    /// Start a transaction
    StartTransaction,

    /// Commit the current transaction
    Commit,

    /// Rollback the current transaction
    Rollback,

    /// Create a savepoint within a transaction
    Savepoint {
        /// Savepoint name
        name: String,
    },

    /// Release (commit) a savepoint
    ReleaseSavepoint {
        /// Savepoint name
        name: String,
    },

    /// Rollback to a savepoint
    RollbackToSavepoint {
        /// Savepoint name
        name: String,
    },

    // === Prepared Statements ===
    /// Prepare a statement for later execution
    Prepare {
        /// Statement name
        name: String,
        /// Parameter data types (optional)
        param_types: Vec<DataType>,
        /// The statement to prepare
        statement: Box<LogicalPlan>,
        /// Spec R5.6: the statement's text (as the parser renders it), to plan it again
        /// once a schema change of one of its tables leaves `statement` of an old layout.
        #[serde(default)]
        source_sql: String,
    },

    /// Execute a prepared statement
    Execute {
        /// Statement name
        name: String,
        /// Parameter values
        parameters: Vec<LogicalExpr>,
    },

    /// Deallocate (drop) a prepared statement
    Deallocate {
        /// Statement name (None = ALL)
        name: Option<String>,
    },

    /// SET CONSTRAINTS - change deferral mode for constraints/triggers
    SetConstraints {
        /// Constraint/trigger names (empty = ALL)
        names: Vec<String>,
        /// Whether to defer until commit
        deferred: bool,
    },

    // === Procedural ===
    /// Create a stored function
    CreateFunction {
        /// Function name
        name: String,
        /// Replace if exists
        or_replace: bool,
        /// Function parameters
        params: Vec<FunctionParam>,
        /// Return type
        return_type: Option<crate::types::DataType>,
        /// Function body (procedural code)
        body: String,
        /// Language (plpgsql, sql, etc.)
        language: String,
        /// Volatility (IMMUTABLE, STABLE, VOLATILE)
        volatility: Option<String>,
    },

    /// Create a stored procedure
    CreateProcedure {
        /// Procedure name
        name: String,
        /// Replace if exists
        or_replace: bool,
        /// Procedure parameters
        params: Vec<FunctionParam>,
        /// Procedure body (procedural code)
        body: String,
        /// Language (plpgsql, sql, etc.)
        language: String,
    },

    /// Drop a function
    DropFunction {
        /// Function name
        name: String,
        /// If exists clause
        if_exists: bool,
    },

    /// Drop a procedure
    DropProcedure {
        /// Procedure name
        name: String,
        /// If exists clause
        if_exists: bool,
    },

    /// Call a stored procedure
    Call {
        /// Procedure name
        name: String,
        /// Arguments
        args: Vec<LogicalExpr>,
    },

    // === Utility ===
    /// Dual scan for SELECT without FROM (like Oracle's DUAL)
    /// Returns a single row with no columns for expression evaluation
    DualScan,

    // === HA Operations ===
    /// Controlled switchover to a target standby node
    /// Example: SELECT helios_switchover('node-uuid')
    #[cfg(feature = "ha-tier1")]
    Switchover {
        /// Target node ID (UUID) to promote to primary
        target_node: String,
    },

    /// Check switchover preconditions before executing
    /// Example: SELECT helios_switchover_check('node-uuid')
    #[cfg(feature = "ha-tier1")]
    SwitchoverCheck {
        /// Target node ID (UUID) to check
        target_node: String,
    },

    /// Show HA cluster status (primary, standbys, lag, etc.)
    /// Example: SELECT * FROM helios_cluster_status()
    #[cfg(feature = "ha-tier1")]
    ClusterStatus,

    /// Set or remove a node alias
    /// Example: SET NODE ALIAS 'my-standby' FOR 'node-uuid'
    /// Example: SET NODE ALIAS NULL FOR 'node-uuid' (removes alias)
    #[cfg(feature = "ha-tier1")]
    SetNodeAlias {
        /// Node identifier (UUID or existing alias)
        node_id: String,
        /// New alias (None to remove)
        alias: Option<String>,
    },

    /// Show detailed cluster topology with health information
    /// Example: SHOW TOPOLOGY
    #[cfg(feature = "ha-tier1")]
    ShowTopology,

    /// Parse-and-accept no-op for statements HeliosDB deliberately does not
    /// enforce/implement yet, following the exact `CreateSchema` precedent
    /// elsewhere in this enum.
    ///
    /// NO LONGER USED BY `GRANT`/`REVOKE`. They used to plan to this variant
    /// and vanish while reporting success — a security-relevant
    /// misrepresentation, since a client could not tell a stored grant from a
    /// discarded one. They now plan to [`LogicalPlan::GrantPrivileges`] /
    /// [`LogicalPlan::RevokePrivileges`], which persist an ACL record that
    /// `crate::privileges` enforces. The variant itself is KEPT (it is
    /// still reachable for other accept-as-no-op statements, and removing it
    /// would shift every later variant's on-disk bincode discriminant).
    ///
    /// Deliberately APPENDED rather than grouped next to `CreateSchema` above:
    /// `LogicalPlan` derives `Serialize`/`Deserialize` and is persisted via
    /// bincode for materialized-view query plans
    /// (`storage/materialized_view.rs`, `query_plan_bytes`), which encodes enum
    /// variants by positional declaration index. Inserting a new variant in the
    /// middle would shift every later variant's on-disk discriminant and break
    /// deserialization of any materialized view persisted by an older binary;
    /// appending at the end preserves every existing variant's index. Every
    /// future variant must follow the same rule — `CreateTableAs` below was
    /// appended after this one for exactly that reason.
    Noop,

    /// `CREATE TABLE … AS <query>` (CTAS), and the top-level
    /// `SELECT … INTO <table>` spelling of the same statement.
    ///
    /// A distinct variant rather than an optional `query` field on
    /// [`LogicalPlan::CreateTable`]: an optional field would leave every
    /// existing `CreateTable { .. }` consumer compiling while silently
    /// discarding the query — the very defect this variant exists to fix,
    /// moved one level down. A new variant instead fails LOUD: the exhaustive
    /// matches (`schema()` here, the physical planner's DDL passthrough) stop
    /// compiling until each has an answer, and every executor catch-all errors
    /// rather than half-executing.
    ///
    /// Declared as the LAST variant for exactly the bincode reason documented
    /// on `Noop` above — grouping it next to `CreateTable` would shift every
    /// later variant's on-disk discriminant and break deserialization of any
    /// materialized-view plan persisted by an older binary.
    CreateTableAs {
        /// Target table name, already resolved through the session `search_path`.
        name: String,
        /// Explicit column-name list (`CREATE TABLE t (a, b) AS …`). Empty means
        /// "use the query's own output names".
        column_names: Vec<String>,
        /// `IF NOT EXISTS`: when the table already exists the WHOLE statement
        /// no-ops, population included — PostgreSQL skips the statement, it
        /// does not append to the existing table.
        if_not_exists: bool,
        /// The source query, already planned.
        query: Box<LogicalPlan>,
        /// `false` for `WITH NO DATA` — create the columns, insert nothing.
        with_data: bool,
    },

    /// `DROP ROLE [IF EXISTS] <name>` (and the `DROP ROLE a, b` comma list,
    /// which the planner composes into [`LogicalPlan::DropMulti`]).
    ///
    /// EXISTS TO CLOSE A DATA-LOSS PATH. Before this variant, the DROP
    /// planner's `_ => LogicalPlan::DropTable` fallback (`sql/planner.rs`)
    /// swallowed `ObjectType::Role`, so `DROP ROLE analyst` was planned and
    /// executed as `DROP TABLE analyst` — silently destroying a table that
    /// merely shared a name with the role the user meant to remove. The
    /// explicit arm exists so that statement can never reach a table again.
    ///
    /// Roles ARE persisted now (`meta:role:<name>`, see
    /// [`LogicalPlan::CreateRole`]), so the executor arm removes the real
    /// catalog record: it rejects the reserved built-ins, refuses a role that
    /// still holds grants (PostgreSQL semantics), errors loudly on an unknown
    /// name without `IF EXISTS`, and is a genuine no-op with it. It never
    /// touches any table, and it never claims a role was dropped when none was.
    ///
    /// (An earlier revision of this comment said "HeliosDB has NO SQL-level
    /// role catalog yet"; that stopped being true when the roles workstream
    /// landed in the same release.)
    ///
    /// APPENDED after every pre-existing variant, for the bincode reason
    /// documented on [`LogicalPlan::Noop`] and repeated on `CreateTableAs`
    /// above: `LogicalPlan` is persisted by bincode for materialized-view query
    /// plans (`storage/materialized_view.rs`, `query_plan_bytes`), which encodes
    /// enum variants by POSITIONAL declaration index. Inserting a variant
    /// anywhere but the end shifts every later variant's on-disk discriminant
    /// and corrupts every materialized-view plan written by an older binary.
    ///
    /// This is no longer the final variant — `CreateRole`, `AlterRole`,
    /// `GrantPrivileges` and `RevokePrivileges` were appended after it in the
    /// same release. Any future variant must be appended after the LAST one
    /// below, not here.
    DropRole {
        /// Role name, namespace-collapsed exactly like other non-table objects.
        name: String,
        /// `IF EXISTS`: absent role is not an error.
        if_exists: bool,
    },

    /// `CREATE ROLE <name> [WITH] <options…>` (and the `CREATE USER` spelling,
    /// which the parser rewrites to `CREATE ROLE … LOGIN`).
    ///
    /// The attribute bits below are persisted, reported by `pg_roles` /
    /// `pg_authid` / `pg_user`, and decide what the role may do
    /// (`crate::privileges`). `password` is stored as a verifier.
    ///
    /// APPEND-ONLY: declared after [`LogicalPlan::DropRole`] for the bincode
    /// reason documented on [`LogicalPlan::Noop`] — `LogicalPlan` is persisted
    /// positionally for materialized-view plans, so any future variant must go
    /// after the last one, never in the middle.
    CreateRole {
        /// Role name (planner-normalised).
        name: String,
        /// `IF NOT EXISTS`: an existing role is not an error.
        if_not_exists: bool,
        /// `LOGIN` / `NOLOGIN` (PostgreSQL default: NOLOGIN).
        login: bool,
        /// `SUPERUSER` / `NOSUPERUSER`. Recorded only.
        superuser: bool,
        /// `CREATEDB` / `NOCREATEDB`. Recorded only.
        createdb: bool,
        /// `CREATEROLE` / `NOCREATEROLE`. Recorded only.
        createrole: bool,
        /// `INHERIT` / `NOINHERIT` (PostgreSQL default: INHERIT).
        inherit: bool,
        /// `REPLICATION` / `NOREPLICATION`. Recorded only.
        replication: bool,
        /// `BYPASSRLS` / `NOBYPASSRLS`. Recorded only — HeliosDB RLS keys off
        /// `TenantContext`, not off SQL roles, so this bit changes nothing.
        bypassrls: bool,
        /// `CONNECTION LIMIT n` (`None` → unlimited / `-1`). Recorded only.
        conn_limit: Option<i64>,
        /// `VALID UNTIL '…'`, stored verbatim. Recorded only.
        valid_until: Option<String>,
        /// `PASSWORD '…'`, stored verbatim; `None` for `PASSWORD NULL` or an
        /// omitted clause. NEVER emitted by a catalog view.
        password: Option<String>,
    },

    /// `ALTER ROLE <name> WITH <options…>`. Every field is
    /// `Option<…>`: `None` means "the statement did not mention this
    /// attribute", so an ALTER only touches what it names.
    ///
    /// See [`LogicalPlan::CreateRole`].
    ///
    /// APPEND-ONLY — see [`LogicalPlan::Noop`].
    AlterRole {
        /// Role name (planner-normalised).
        name: String,
        set_login: Option<bool>,
        set_superuser: Option<bool>,
        set_createdb: Option<bool>,
        set_createrole: Option<bool>,
        set_inherit: Option<bool>,
        set_replication: Option<bool>,
        set_bypassrls: Option<bool>,
        /// Outer `None` = clause absent; inner `None` = unlimited.
        set_conn_limit: Option<Option<i64>>,
        /// Outer `None` = clause absent; inner `None` = `VALID UNTIL NULL`.
        set_valid_until: Option<Option<String>>,
        /// Outer `None` = clause absent; inner `None` = `PASSWORD NULL`.
        set_password: Option<Option<String>>,
    },

    /// `GRANT <privileges> ON <objects> TO <grantees> [WITH GRANT OPTION]`.
    ///
    /// Writes an ACL record, which `crate::privileges` enforces. This is the
    /// form the SQL parser understands (tables and sequences, no column list);
    /// every other grant is a [`LogicalPlan::AccessControl`].
    ///
    /// APPEND-ONLY — see [`LogicalPlan::Noop`].
    GrantPrivileges {
        /// Uppercase privilege names (`SELECT`, `INSERT`, …). Empty when
        /// `all_privileges` is set.
        privileges: Vec<String>,
        /// `GRANT ALL [PRIVILEGES]` — expanded per object type at execution.
        all_privileges: bool,
        /// `"table"` or `"sequence"`.
        object_type: String,
        /// Resolved object names (tables go through `search_path`).
        objects: Vec<String>,
        /// Role names; the literal `public` is the PUBLIC pseudo-role.
        grantees: Vec<String>,
        /// `WITH GRANT OPTION`.
        with_grant_option: bool,
    },

    /// `REVOKE <privileges> ON <objects> FROM <grantees>`.
    ///
    /// *** REMOVES A CATALOG RECORD, NOT AN ACCESS RIGHT *** — see
    /// [`LogicalPlan::GrantPrivileges`].
    ///
    /// No `grant_option_for` field: sqlparser 0.53 has no
    /// `REVOKE GRANT OPTION FOR …` grammar (its privilege-keyword list has no
    /// `GRANT`), so that spelling fails LOUD at parse time with 42601 and can
    /// never reach here. A field that could only ever be `false` would be
    /// exactly the "machinery nothing calls" this codebase keeps shipping.
    ///
    /// APPEND-ONLY — see [`LogicalPlan::Noop`].
    RevokePrivileges {
        /// Uppercase privilege names. Empty when `all_privileges` is set.
        privileges: Vec<String>,
        /// `REVOKE ALL [PRIVILEGES]`.
        all_privileges: bool,
        /// `"table"` or `"sequence"`.
        object_type: String,
        /// Resolved object names.
        objects: Vec<String>,
        /// Role names; `public` is the PUBLIC pseudo-role.
        grantees: Vec<String>,
    },

    /// `DROP INDEX [IF EXISTS] <name> [, …]`.
    ///
    /// The mirror of [`LogicalPlan::CreateIndex`], and the second half of
    /// roadmap §2.1. Before v4.21.0 every piece of the drop existed with NO
    /// CALLER — `Catalog::drop_index_definition`, `ArtManager::drop_index`,
    /// `VectorIndexManager::drop_index`, `StorageEngine::log_drop_index` and
    /// the `WalOperation::DropIndex` replay arm — while the statement itself
    /// fell through the planner's now-deleted `_ => DropTable` catch-all and
    /// DESTROYED a same-named table. v4.20.0 made that a loud error; this
    /// variant is the real implementation.
    ///
    /// There is no `on_table` field: HeliosDB's index namespace is GLOBAL
    /// (`meta:index:<name>`, one record per name), so — unlike MySQL, where
    /// index names are scoped per table — a name identifies exactly one index
    /// and a table qualifier cannot disambiguate anything. The MySQL spelling
    /// `DROP INDEX <i> ON <t>` is accepted by a parser rewrite that strips the
    /// qualifier; see `Parser::rewrite_drop_index_on`.
    ///
    /// APPEND-ONLY — see [`LogicalPlan::Noop`]. Declared after
    /// [`LogicalPlan::RevokePrivileges`], which was the last variant when this
    /// was added. `LogicalPlan` is POSITIONALLY bincode-encoded and PERSISTED
    /// (materialized-view plans, trigger definitions), so a new variant may
    /// only ever be appended here — never inserted, never reordered.
    DropIndex {
        /// Index name, normalized the same way every other non-table object
        /// name is (`normalize_nontable_name`).
        name: String,
        /// `IF EXISTS` — a missing index is then a genuine no-op success.
        if_exists: bool,
    },

    /// `ALTER TABLE <t> ADD [CONSTRAINT <name>] UNIQUE (<cols>)`.
    ///
    /// The sibling of [`LogicalPlan::AlterTableAddForeignKey`], and the last
    /// UNIQUE spelling that had no plan at all: the planner's ALTER arm rejected
    /// it with `Unsupported ALTER TABLE operation: AddConstraint(Unique …)`.
    /// Prisma, Drizzle, Flyway and Liquibase all emit unique constraints as a
    /// trailing ALTER step, so this was a hard migration stop.
    ///
    /// Unlike the inline spellings this one must VALIDATE the rows already in
    /// the table (PostgreSQL builds the index and fails with 23505 if the data
    /// violates it), which is why it is executed rather than merely recorded.
    ///
    /// APPEND-ONLY — see [`LogicalPlan::Noop`]. Declared after
    /// [`LogicalPlan::DropIndex`], which was the last variant when this was
    /// added.
    AlterTableAddUnique {
        /// Table the constraint is added to (already schema-resolved).
        table_name: String,
        /// `CONSTRAINT <name>` when the user named it; otherwise `None` and the
        /// executor derives PostgreSQL's `{table}_{cols}_key`.
        constraint_name: Option<String>,
        /// The constrained columns, normalized like every other identifier.
        columns: Vec<String>,
    },

    /// `ALTER TABLE <t> ADD [CONSTRAINT <name>] PRIMARY KEY (<cols>)`.
    ///
    /// # sprinter 885ffe24eab6
    ///
    /// Produced ONLY as the desugaring of `ALTER TABLE … ADD COLUMN <c> …
    /// PRIMARY KEY`, which used to copy the `primary_key` FLAG onto the new
    /// column and create nothing — so the key was enforced by nothing until a
    /// restart re-derived an index from the flag, and a table that already had
    /// a key silently acquired a second one. The standalone
    /// `ADD CONSTRAINT … PRIMARY KEY` spelling deliberately still reports the
    /// planner's not-supported error: on an EXISTING column it would have to
    /// build and backfill a PK index over live data, which is a different
    /// change with a different risk profile.
    ///
    /// APPEND-ONLY — see [`LogicalPlan::Noop`]. Declared after
    /// [`LogicalPlan::AlterTableAddUnique`], which was the last variant when
    /// this was added.
    AlterTableAddPrimaryKey {
        /// Table the constraint is added to (already schema-resolved).
        table_name: String,
        /// `CONSTRAINT <name>` when the user named it. Only a label: Nano
        /// records no `TableConstraints` row for a column-flag primary key,
        /// exactly as `CREATE TABLE t (id INT PRIMARY KEY)` records none.
        constraint_name: Option<String>,
        /// The key columns, normalized like every other identifier.
        columns: Vec<String>,
    },

    /// `ALTER TABLE <t> ADD [CONSTRAINT <name>] CHECK (<expr>)`.
    ///
    /// # sprinter 885ffe24eab6
    ///
    /// Produced ONLY as the desugaring of `ALTER TABLE … ADD COLUMN <c> …
    /// CHECK (…)`, whose predicate used to be dropped on the floor with no
    /// error at all (`sql_column_def_to_column_def` ignores
    /// `ColumnOption::Check`; `ColumnDef` has nowhere to put it).
    ///
    /// The expression is carried as a planned [`LogicalExpr`], not as text, so
    /// the executor stores the identical serde_json body `CREATE TABLE` stores
    /// and `parse_check_expression` reads back.
    ///
    /// APPEND-ONLY — see [`LogicalPlan::Noop`].
    AlterTableAddCheck {
        /// Table the constraint is added to (already schema-resolved).
        table_name: String,
        /// `CONSTRAINT <name>` when the user named it; otherwise `None` and the
        /// executor derives PostgreSQL's `{table}_{column}_check`.
        constraint_name: Option<String>,
        /// The predicate every row must satisfy.
        expression: LogicalExpr,
    },

    /// `DROP TABLE ... CASCADE`. Append-only: persisted plans encode the
    /// existing `DropTable` variant's fields and positional discriminant.
    DropTableCascade { name: String, if_exists: bool },

    /// GH#40: `LISTEN` / `UNLISTEN` / `NOTIFY`. No output rows.
    /// APPEND-ONLY — see [`LogicalPlan::Noop`].
    Notification(crate::notify::NotifyCommand),

    /// `CREATE` / `ALTER` / `DROP POLICY` and `ALTER TABLE … ROW LEVEL
    /// SECURITY`. No output rows. APPEND-ONLY — see [`LogicalPlan::Noop`].
    RowSecurity(crate::rls::RlsCommand),

    /// The body of a view created `WITH (security_invoker = false)`: the
    /// tables under it are read with the rights of the view's owner (`None`:
    /// the bootstrap superuser). Made only where the planner expands such a
    /// view; the row-level security rewrite replaces it by its filtered input
    /// (`crate::rls::view`). APPEND-ONLY — see [`LogicalPlan::Noop`].
    ViewAsOwner {
        input: Box<LogicalPlan>,
        view: String,
        owner: Option<String>,
    },
    /// `ALTER TABLE … ALTER COLUMN …` forms other than `DROP NOT NULL` /
    /// `SET NOT NULL` and `SET STORAGE` (see [`AlterColumnAction`]).
    /// APPEND-ONLY — see [`LogicalPlan::Noop`].
    AlterTableAlterColumn {
        /// Table (already schema-resolved).
        table_name: String,
        /// Column the clause names.
        column_name: String,
        /// What the clause does to it.
        action: AlterColumnAction,
    },
    /// An access-control statement the SQL parser has no grammar for, or that
    /// carries more than the plan-level `GRANT` can (column lists, `GRANTED
    /// BY`, `CASCADE`): grants on any object kind, role membership, `SET ROLE`,
    /// `SET SESSION AUTHORIZATION`, `ALTER … OWNER TO`, `ALTER ROLE … RENAME`.
    /// Appended last, like every variant since the materialized-view plans
    /// were first persisted.
    AccessControl(Box<crate::privileges::statement::AccessStatement>),
    /// `MERGE INTO target USING source ON … WHEN …` (the SQL-standard
    /// statement; see `crate::merge_into`). The statement is resolved against
    /// the catalog each time it runs, so the plan holds its text only.
    /// APPEND-ONLY — see [`LogicalPlan::Noop`].
    MergeInto {
        /// The statement as written.
        sql: String,
    },

    /// `DO [LANGUAGE l] $$ … $$`: an anonymous PL/pgSQL block, run by the
    /// procedural interpreter in the statement's transaction (see
    /// `crate::sql::do_block`). APPEND-ONLY — see [`LogicalPlan::Noop`].
    Do {
        /// The block's language (`plpgsql` is the only one run).
        language: String,
        /// The code between the quotes.
        body: String,
    },

    /// Multi-table `TRUNCATE a, b [RESTART IDENTITY | CONTINUE IDENTITY] [CASCADE | RESTRICT]`.
    /// APPEND-ONLY — see [`LogicalPlan::Noop`].
    TruncateTables {
        /// Resolved table keys.
        table_names: Vec<String>,
        /// Reset serial/identity counters and owned sequences (`RESTART IDENTITY`).
        restart_identity: bool,
        /// Cascade truncation to tables referencing these tables via foreign keys.
        cascade: bool,
    },

    /// Row-level locking clause (`SELECT ... FOR UPDATE / FOR SHARE [OF ...] [NOWAIT | SKIP LOCKED]`).
    /// APPEND-ONLY — see [`LogicalPlan::Noop`].
    LockRows {
        /// Underlying query plan (placed below `Limit` so `SKIP LOCKED` skips before `LIMIT` counts).
        input: Box<LogicalPlan>,
        /// Resolved base table names whose rows are locked.
        tables: Vec<String>,
        /// Lock strength (`Share` vs `Update`).
        mode: crate::storage::row_locks::RowLockMode,
        /// Contention policy (`Wait`, `NoWait`, `SkipLocked`).
        wait_policy: crate::storage::row_locks::RowLockWaitPolicy,
    },

    /// Sandboxed server-side `COPY rel [(cols)] FROM '/path'` or `COPY rel | (query) TO '/path'`.
    /// APPEND-ONLY — see [`LogicalPlan::Noop`].
    CopyFile {
        /// Resolved target/source relation when copying a table.
        table_name: Option<String>,
        /// Optional column list.
        columns: Vec<String>,
        /// Source query for `COPY (query) TO '/path'`.
        query: Option<Box<LogicalPlan>>,
        /// `true` = `TO '/path'`, `false` = `FROM '/path'`.
        to: bool,
        /// Server filesystem path requested by the SQL statement.
        filename: String,
        /// `true` = CSV, `false` = TEXT.
        csv: bool,
        /// Field delimiter character (`\t` default for TEXT, `,` default for CSV).
        delimiter: char,
        /// Whether first line is a header (`HEADER`).
        header: bool,
        /// Explicit `NULL '...'` string sentinel.
        null_str: Option<String>,
        /// CSV quote character (`"` default).
        quote: char,
        /// CSV escape character (`Some('"')` default in CSV).
        escape: Option<char>,
    },
}

/// What one `ALTER TABLE … ALTER COLUMN` clause does to its column.
/// APPEND-ONLY: plans are persisted by position.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AlterColumnAction {
    /// `SET DEFAULT expr`.
    SetDefault(Box<LogicalExpr>),
    /// `DROP DEFAULT`.
    DropDefault,
    /// `[SET DATA] TYPE type [USING expr]`.
    SetDataType {
        /// The new type.
        data_type: crate::types::DataType,
        /// `USING expr`, over the row as it is.
        using: Option<Box<LogicalExpr>>,
    },
    /// `ADD GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY`.
    AddIdentity,
    /// `DROP IDENTITY [IF EXISTS]`.
    DropIdentity {
        /// `IF EXISTS` was given.
        if_exists: bool,
    },
    /// `SET STATISTICS n` (`None`: `DEFAULT`, PostgreSQL's -1).
    SetStatistics(Option<i32>),
}

/// Function/Procedure parameter
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunctionParam {
    /// Parameter name
    pub name: String,
    /// Parameter data type
    pub data_type: crate::types::DataType,
    /// Parameter mode (IN, OUT, INOUT)
    pub mode: ParamMode,
    /// Default value expression
    pub default: Option<LogicalExpr>,
}

/// Parameter mode
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ParamMode {
    In,
    Out,
    InOut,
}

/// Logical expression
///
/// # APPEND-ONLY — this enum is PERSISTED
///
/// `LogicalExpr` is bincode-encoded by POSITION, and it reaches disk through
/// more than one namespace: materialized-view `query_plan_bytes`, the persisted
/// `TriggerDefinition.body: Vec<LogicalPlan>`, and the BEFORE-row rewrite
/// sidecar `trigger_rowmut:{table}:{trigger}` (`TriggerRowMutation` carries
/// `Vec<(String, LogicalExpr)>`). Inserting or reordering a variant silently
/// re-interprets every record an older binary wrote — a wrong expression, not a
/// decode error. New variants MUST be APPENDED at the end of this enum. Same
/// rule as `LogicalPlan` (see the note on `LogicalPlan::Noop`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum LogicalExpr {
    /// Column reference
    Column {
        /// Optional table alias or name for disambiguation in JOINs
        table: Option<String>,
        /// Column name
        name: String,
    },

    /// Literal value
    Literal(Value),

    /// Binary expression (a + b, a = b, etc.)
    BinaryExpr {
        /// Left expression
        left: Box<LogicalExpr>,
        /// Operator
        op: BinaryOperator,
        /// Right expression
        right: Box<LogicalExpr>,
    },

    /// Unary expression (NOT a, -a, etc.)
    UnaryExpr {
        /// Operator
        op: UnaryOperator,
        /// Expression
        expr: Box<LogicalExpr>,
    },

    /// Aggregate function
    AggregateFunction {
        /// Function name
        fun: AggregateFunction,
        /// Arguments
        args: Vec<LogicalExpr>,
        /// DISTINCT
        distinct: bool,
    },

    /// Scalar function
    ScalarFunction {
        /// Function name
        fun: String,
        /// Arguments
        args: Vec<LogicalExpr>,
    },

    /// CASE expression
    Case {
        /// Optional base expression for CASE expr WHEN ...
        expr: Option<Box<LogicalExpr>>,
        /// WHEN conditions and results
        when_then: Vec<(LogicalExpr, LogicalExpr)>,
        /// ELSE result
        else_result: Option<Box<LogicalExpr>>,
    },

    /// CAST expression
    Cast {
        /// Expression to cast
        expr: Box<LogicalExpr>,
        /// Target data type
        data_type: DataType,
    },

    /// IS NULL / IS NOT NULL
    IsNull {
        /// Expression to check
        expr: Box<LogicalExpr>,
        /// True for IS NULL, false for IS NOT NULL
        is_null: bool,
    },

    /// BETWEEN
    Between {
        /// Expression to test
        expr: Box<LogicalExpr>,
        /// Lower bound
        low: Box<LogicalExpr>,
        /// Upper bound
        high: Box<LogicalExpr>,
        /// True for BETWEEN, false for NOT BETWEEN
        negated: bool,
    },

    /// IN list
    InList {
        /// Expression to test
        expr: Box<LogicalExpr>,
        /// List of values
        list: Vec<LogicalExpr>,
        /// True for IN, false for NOT IN
        negated: bool,
    },

    /// IN set (HashSet for O(1) membership test, used for large IN lists)
    InSet {
        /// Expression to test
        expr: Box<LogicalExpr>,
        /// Set of values for fast lookup
        values: std::collections::HashSet<crate::Value>,
        /// True for NOT IN, false for IN
        negated: bool,
    },

    /// Scalar subquery: `(SELECT col FROM t WHERE ...)` appearing as
    /// a single expression. Yields the first column of the first row
    /// returned by the plan, or `NULL` if the plan returns no rows.
    /// Used in `UPDATE ... SET col = (SELECT ...)` and projection
    /// lists.
    ///
    /// Correlation (references to the outer row) is resolved at
    /// execute time by the caller (UPDATE executor substitutes outer
    /// columns with literals before running the plan).
    ScalarSubquery {
        /// The subquery plan
        subquery: Box<LogicalPlan>,
    },

    /// IN subquery: expr IN (SELECT ...)
    InSubquery {
        /// Expression to test
        expr: Box<LogicalExpr>,
        /// Subquery that returns a single column
        subquery: Box<LogicalPlan>,
        /// True for NOT IN, false for IN
        negated: bool,
    },

    /// EXISTS subquery: EXISTS (SELECT ...)
    Exists {
        /// Subquery to check for existence
        subquery: Box<LogicalPlan>,
        /// True for NOT EXISTS, false for EXISTS
        negated: bool,
    },

    /// `DEFAULT` keyword in an INSERT VALUES list. Signals to the
    /// INSERT executor that this slot should fall through to the
    /// column's declared DEFAULT expression (or NULL if none) —
    /// same path as a fully-omitted column. Stock PostgreSQL: any
    /// `DEFAULT` inside a VALUES row means "use the column's
    /// default", NOT "substitute NULL".
    DefaultValue,

    /// Wildcard (SELECT *)
    Wildcard,

    /// Parameter placeholder ($1, $2, etc.)
    Parameter {
        /// Parameter index (1-based, matching PostgreSQL convention)
        index: usize,
    },

    /// NEW context variable (trigger context - inserted/updated row)
    /// Used in trigger bodies to access the new row values
    /// Valid for INSERT and UPDATE triggers
    NewRow {
        /// Column name to access from NEW row
        column: String,
    },

    /// OLD context variable (trigger context - deleted/updated row)
    /// Used in trigger bodies to access the old row values
    /// Valid for UPDATE and DELETE triggers
    OldRow {
        /// Column name to access from OLD row
        column: String,
    },

    /// Array subscript operator: `arr[index]`
    ArraySubscript {
        /// Array expression
        array: Box<LogicalExpr>,
        /// Index expression (1-based for PostgreSQL compatibility)
        index: Box<LogicalExpr>,
    },

    /// Row/tuple constructor: `(expr1, expr2, ...)`.
    ///
    /// Enables keyset-style comparisons like
    /// `WHERE (created_at, id) < ($1, $2)` which are compared
    /// lexicographically element-by-element by the evaluator.
    Tuple {
        /// Elements of the tuple
        items: Vec<LogicalExpr>,
    },

    /// Window function: func(args) OVER (PARTITION BY ... ORDER BY ...)
    WindowFunction {
        /// Window function type
        fun: WindowFunctionType,
        /// Arguments to the function
        args: Vec<LogicalExpr>,
        /// PARTITION BY columns
        partition_by: Vec<LogicalExpr>,
        /// ORDER BY expressions and directions (expr, ascending)
        order_by: Vec<(LogicalExpr, bool)>,
        /// Window frame specification
        frame: Option<WindowFrame>,
    },

    /// Column reference pre-resolved to a tuple position (R3.5 item 1).
    ///
    /// Produced only by [`crate::sql::Evaluator::bind`] at *physical operator
    /// construction* time — never by the planner or optimizer, and never
    /// persisted. Replaces the per-row linear schema scan that a plain
    /// [`LogicalExpr::Column`] costs with a direct `tuple.get(index)`.
    ///
    /// NOTE: must stay the LAST variant — `LogicalExpr` is bincode-serialized
    /// in persisted artifacts (view definitions, column defaults) and bincode
    /// encodes enums by variant index.
    BoundColumn {
        /// Resolved positional index into the operator's input tuples
        index: usize,
        /// Original optional table qualifier (kept for error messages)
        table: Option<String>,
        /// Original column name (kept for error messages)
        name: String,
    },
}

impl LogicalExpr {
    /// Best-effort render of a column `DEFAULT` expression back to PostgreSQL
    /// SQL text, for catalog *readback* — `information_schema.columns
    /// .column_default`, `pg_attrdef.adsrc`, and `pg_get_expr`. Column defaults
    /// are stored as serialized `LogicalExpr` (for evaluation); this reverses
    /// that for introspection (pg_dump / ORM round-trips). It covers the shapes
    /// real defaults use — literals, `nextval('seq')` / `now()` / function
    /// calls, casts, negation — and is deliberately NOT a general SQL
    /// serializer; unusual shapes fall back to a debug rendering.
    pub fn to_default_sql(&self) -> String {
        match self {
            LogicalExpr::Literal(v) => render_default_literal(v),
            LogicalExpr::ScalarFunction { fun, args } => {
                let rendered: Vec<String> = args.iter().map(|a| a.to_default_sql()).collect();
                format!("{}({})", fun, rendered.join(", "))
            }
            LogicalExpr::Cast { expr, data_type } => {
                format!("{}::{}", expr.to_default_sql(), data_type)
            }
            LogicalExpr::Column { table: Some(t), name } => format!("{t}.{name}"),
            LogicalExpr::Column { table: None, name } => name.clone(),
            LogicalExpr::UnaryExpr { op, expr } => {
                let op_str = match op {
                    UnaryOperator::Not => "NOT ",
                    UnaryOperator::Minus => "-",
                    UnaryOperator::Plus => "+",
                };
                format!("{}{}", op_str, expr.to_default_sql())
            }
            // HC3: CHECK clauses are stored the same way column defaults are —
            // a serde_json `LogicalExpr` — and are read back through this same
            // renderer for `information_schema.check_constraints.check_clause`.
            // Almost every real CHECK is a binary/`IS NULL`/`BETWEEN`/`IN`
            // predicate, so without these arms readback produced Rust `Debug`
            // output (`BinaryExpr { left: Column { … } … }`) rather than SQL —
            // a wrong answer dressed as a right one. Parenthesised so nesting
            // and operator precedence survive the round trip.
            LogicalExpr::BinaryExpr { left, op, right } => {
                format!(
                    "({} {} {})",
                    left.to_default_sql(),
                    binary_operator_sql(*op),
                    right.to_default_sql()
                )
            }
            LogicalExpr::IsNull { expr, is_null } => {
                format!(
                    "({} IS {}NULL)",
                    expr.to_default_sql(),
                    if *is_null { "" } else { "NOT " }
                )
            }
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                format!(
                    "({} {}BETWEEN {} AND {})",
                    expr.to_default_sql(),
                    if *negated { "NOT " } else { "" },
                    low.to_default_sql(),
                    high.to_default_sql()
                )
            }
            LogicalExpr::InList { expr, list, negated } => {
                let rendered: Vec<String> = list.iter().map(|item| item.to_default_sql()).collect();
                format!(
                    "({} {}IN ({}))",
                    expr.to_default_sql(),
                    if *negated { "NOT " } else { "" },
                    rendered.join(", ")
                )
            }
            other => format!("{other:?}"),
        }
    }

    /// Render this expression as SQL a **dump** can re-import — the CHECK-body
    /// and column-DEFAULT renderer behind `dump_sql` (HDB-005).
    ///
    /// Deliberately NOT [`LogicalExpr::to_default_sql`], and deliberately not a
    /// reimplementation of it either — the two answer different questions:
    ///
    /// * `to_default_sql` is catalog READBACK (`information_schema`,
    ///   `pg_get_expr`). It is best-effort, infallible, renders identifiers
    ///   BARE, and falls back to a Rust `Debug` rendering for the variants it
    ///   does not cover. That is tolerable for a human-read catalog column.
    /// * `to_dump_sql` produces text that must PARSE AGAIN. Every identifier is
    ///   double-quoted through `sql_text::quote_ident` (a CHECK on `"a b"` or
    ///   on `"createdAt"` is unrestorable, or silently rebinds to a column that
    ///   does not exist, when written bare), every literal goes through
    ///   `sql_text::value_literal` (typed, one-line, `E'…'`-escaped), and every
    ///   variant this renderer cannot spell is an `Err` — so the exporter fails
    ///   loudly, naming the constraint, instead of writing a file that will not
    ///   load.
    ///
    /// The operator spellings come from the same `binary_operator_sql` table
    /// `to_default_sql` uses, so the two renderings cannot drift.
    pub(crate) fn to_dump_sql(&self) -> crate::Result<String> {
        use crate::storage::dump::sql_text::{quote_ident, value_literal};

        let rendered = match self {
            // A literal is typed against ITSELF: a CHECK body has no declared
            // column type to borrow, and `Value::data_type()` is exactly the
            // type the value re-parses back into.
            LogicalExpr::Literal(v) => value_literal(v, &v.data_type())?,
            LogicalExpr::Column { table: Some(t), name } => {
                format!("{}.{}", quote_ident(t), quote_ident(name))
            }
            LogicalExpr::Column { table: None, name } => quote_ident(name),
            LogicalExpr::ScalarFunction { fun, args } => {
                let rendered: Vec<String> = args
                    .iter()
                    .map(|a| a.to_dump_sql())
                    .collect::<crate::Result<Vec<_>>>()?;
                format!("{}({})", fun, rendered.join(", "))
            }
            LogicalExpr::Cast { expr, data_type } => {
                format!("{}::{}", expr.to_dump_sql()?, data_type)
            }
            LogicalExpr::UnaryExpr { op, expr } => {
                let op_str = match op {
                    UnaryOperator::Not => "NOT ",
                    UnaryOperator::Minus => "-",
                    UnaryOperator::Plus => "+",
                };
                format!("{}{}", op_str, expr.to_dump_sql()?)
            }
            LogicalExpr::BinaryExpr { left, op, right } => {
                format!(
                    "({} {} {})",
                    left.to_dump_sql()?,
                    binary_operator_sql(*op),
                    right.to_dump_sql()?
                )
            }
            LogicalExpr::IsNull { expr, is_null } => {
                format!(
                    "({} IS {}NULL)",
                    expr.to_dump_sql()?,
                    if *is_null { "" } else { "NOT " }
                )
            }
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated,
            } => format!(
                "({} {}BETWEEN {} AND {})",
                expr.to_dump_sql()?,
                if *negated { "NOT " } else { "" },
                low.to_dump_sql()?,
                high.to_dump_sql()?
            ),
            LogicalExpr::InList { expr, list, negated } => {
                let rendered: Vec<String> = list
                    .iter()
                    .map(|item| item.to_dump_sql())
                    .collect::<crate::Result<Vec<_>>>()?;
                format!(
                    "({} {}IN ({}))",
                    expr.to_dump_sql()?,
                    if *negated { "NOT " } else { "" },
                    rendered.join(", ")
                )
            }
            // Everything `to_default_sql` would have debug-printed. Listed by
            // name rather than caught by a `_` arm so a new variant is a
            // compile error here, not a `Case { operand: None, … }` in a dump
            // file. `InSet` is the optimizer's rewrite of a long `IN (…)` and
            // has no stable element order; `BoundColumn` is never persisted.
            LogicalExpr::AggregateFunction { .. }
            | LogicalExpr::Case { .. }
            | LogicalExpr::InSet { .. }
            | LogicalExpr::ScalarSubquery { .. }
            | LogicalExpr::InSubquery { .. }
            | LogicalExpr::Exists { .. }
            | LogicalExpr::DefaultValue
            | LogicalExpr::Wildcard
            | LogicalExpr::Parameter { .. }
            | LogicalExpr::NewRow { .. }
            | LogicalExpr::OldRow { .. }
            | LogicalExpr::ArraySubscript { .. }
            | LogicalExpr::Tuple { .. }
            | LogicalExpr::WindowFunction { .. }
            | LogicalExpr::BoundColumn { .. } => {
                return Err(crate::Error::storage(format!(
                    "the SQL exporter has no spelling for a {} expression",
                    self.dump_variant_name()
                )))
            }
        };
        Ok(rendered)
    }

    /// The variant name used in `to_dump_sql`'s error message. A plain word,
    /// not a `Debug` dump of the whole subtree — the error is read by a person
    /// deciding what to simplify.
    fn dump_variant_name(&self) -> &'static str {
        match self {
            LogicalExpr::Column { .. } => "column",
            LogicalExpr::Literal(_) => "literal",
            LogicalExpr::BinaryExpr { .. } => "binary",
            LogicalExpr::UnaryExpr { .. } => "unary",
            LogicalExpr::AggregateFunction { .. } => "aggregate",
            LogicalExpr::ScalarFunction { .. } => "function-call",
            LogicalExpr::Case { .. } => "CASE",
            LogicalExpr::Cast { .. } => "CAST",
            LogicalExpr::IsNull { .. } => "IS NULL",
            LogicalExpr::Between { .. } => "BETWEEN",
            LogicalExpr::InList { .. } => "IN-list",
            LogicalExpr::InSet { .. } => "IN-set",
            LogicalExpr::ScalarSubquery { .. } => "scalar-subquery",
            LogicalExpr::InSubquery { .. } => "IN-subquery",
            LogicalExpr::Exists { .. } => "EXISTS",
            LogicalExpr::DefaultValue => "DEFAULT",
            LogicalExpr::Wildcard => "wildcard",
            LogicalExpr::Parameter { .. } => "parameter",
            LogicalExpr::NewRow { .. } => "NEW-row",
            LogicalExpr::OldRow { .. } => "OLD-row",
            LogicalExpr::ArraySubscript { .. } => "array-subscript",
            LogicalExpr::Tuple { .. } => "tuple",
            LogicalExpr::WindowFunction { .. } => "window-function",
            LogicalExpr::BoundColumn { .. } => "bound-column",
        }
    }
}

/// PostgreSQL source text for a [`BinaryOperator`], for catalog readback
/// (`information_schema.check_constraints.check_clause`,
/// `information_schema.columns.column_default`, `pg_attrdef.adsrc`).
/// Exhaustive on purpose: a new operator must be given its spelling here rather
/// than silently rendering as debug output inside an otherwise-valid clause.
fn binary_operator_sql(op: BinaryOperator) -> &'static str {
    match op {
        BinaryOperator::Plus => "+",
        BinaryOperator::Minus => "-",
        BinaryOperator::Multiply => "*",
        BinaryOperator::Divide => "/",
        BinaryOperator::Modulo => "%",
        BinaryOperator::Eq => "=",
        BinaryOperator::NotEq => "<>",
        BinaryOperator::IsDistinctFrom => "IS DISTINCT FROM",
        BinaryOperator::IsNotDistinctFrom => "IS NOT DISTINCT FROM",
        BinaryOperator::Lt => "<",
        BinaryOperator::LtEq => "<=",
        BinaryOperator::Gt => ">",
        BinaryOperator::GtEq => ">=",
        BinaryOperator::And => "AND",
        BinaryOperator::Or => "OR",
        BinaryOperator::Like => "LIKE",
        BinaryOperator::NotLike => "NOT LIKE",
        BinaryOperator::ILike => "ILIKE",
        BinaryOperator::NotILike => "NOT ILIKE",
        BinaryOperator::RegexMatch => "~",
        BinaryOperator::RegexIMatch => "~*",
        BinaryOperator::NotRegexMatch => "!~",
        BinaryOperator::NotRegexIMatch => "!~*",
        BinaryOperator::SimilarTo => "SIMILAR TO",
        BinaryOperator::NotSimilarTo => "NOT SIMILAR TO",
        BinaryOperator::VectorL2Distance => "<->",
        BinaryOperator::VectorCosineDistance => "<=>",
        BinaryOperator::VectorInnerProduct => "<#>",
        BinaryOperator::JsonGet => "->",
        BinaryOperator::JsonGetText => "->>",
        BinaryOperator::JsonPathGet => "#>",
        BinaryOperator::JsonPathGetText => "#>>",
        BinaryOperator::JsonContains => "@>",
        BinaryOperator::JsonContainedBy => "<@",
        BinaryOperator::JsonExists => "?",
        BinaryOperator::JsonExistsAny => "?|",
        BinaryOperator::JsonExistsAll => "?&",
        BinaryOperator::ArrayConcat => "||",
        BinaryOperator::StringConcat => "||",
        BinaryOperator::TsMatch => "@@",
    }
}

/// Render a literal `Value` as a PostgreSQL SQL literal for default readback.
fn render_default_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Boolean(b) => {
            if *b {
                "true".to_string()
            } else {
                "false".to_string()
            }
        }
        Value::Int2(n) => n.to_string(),
        Value::Int4(n) => n.to_string(),
        Value::Int8(n) => n.to_string(),
        Value::Float4(n) => n.to_string(),
        Value::Float8(n) => n.to_string(),
        Value::Numeric(s) => s.clone(),
        Value::String(s) => format!("'{}'", s.replace('\'', "''")),
        Value::Uuid(u) => format!("'{u}'"),
        Value::Json(s) => format!("'{}'", s.replace('\'', "''")),
        other => format!("'{}'", format!("{other:?}").replace('\'', "''")),
    }
}

/// Deserialize a stored (serde_json) column default and render it to SQL text.
/// Returns `None` only if the string is neither valid `LogicalExpr` JSON — in
/// which case the caller should fall back to the raw stored string.
pub fn default_expr_json_to_sql(stored: &str) -> Option<String> {
    serde_json::from_str::<LogicalExpr>(stored)
        .ok()
        .map(|expr| expr.to_default_sql())
}

/// Window function type
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WindowFunctionType {
    /// ROW_NUMBER() - sequential row number within partition
    RowNumber,
    /// RANK() - rank with gaps for ties
    Rank,
    /// DENSE_RANK() - rank without gaps for ties
    DenseRank,
    /// PERCENT_RANK() - relative rank (0 to 1)
    PercentRank,
    /// CUME_DIST() - cumulative distribution
    CumeDist,
    /// NTILE(n) - divide into n buckets
    Ntile,
    /// LAG(expr, offset, default) - value from previous row
    Lag,
    /// LEAD(expr, offset, default) - value from next row
    Lead,
    /// FIRST_VALUE(expr) - first value in window frame
    FirstValue,
    /// LAST_VALUE(expr) - last value in window frame
    LastValue,
    /// NTH_VALUE(expr, n) - nth value in window frame
    NthValue,
    /// Aggregate function used as window function (SUM, AVG, etc.)
    Aggregate(AggregateFunction),
}

/// Window frame specification
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowFrame {
    /// Frame type (ROWS, RANGE, GROUPS)
    pub frame_type: WindowFrameType,
    /// Frame start bound
    pub start: WindowFrameBound,
    /// Frame end bound (None means CURRENT ROW for RANGE/ROWS BETWEEN)
    pub end: Option<WindowFrameBound>,
}

/// Window frame type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WindowFrameType {
    /// ROWS - physical rows
    Rows,
    /// RANGE - logical value ranges
    Range,
    /// GROUPS - peer groups (PostgreSQL 11+)
    Groups,
}

/// Window frame bound
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WindowFrameBound {
    /// UNBOUNDED PRECEDING
    UnboundedPreceding,
    /// n PRECEDING
    Preceding(u64),
    /// CURRENT ROW
    CurrentRow,
    /// n FOLLOWING
    Following(u64),
    /// UNBOUNDED FOLLOWING
    UnboundedFollowing,
}

/// Binary operator
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BinaryOperator {
    // Arithmetic
    Plus,
    Minus,
    Multiply,
    Divide,
    Modulo,

    // Comparison
    Eq,
    NotEq,
    IsDistinctFrom,
    IsNotDistinctFrom,
    Lt,
    LtEq,
    Gt,
    GtEq,

    // Logical
    And,
    Or,

    // String pattern matching
    Like,
    NotLike,
    /// Case-insensitive LIKE
    ILike,
    /// Case-insensitive NOT LIKE
    NotILike,
    /// Regular expression match (POSIX ~)
    RegexMatch,
    /// Case-insensitive regex match (~*)
    RegexIMatch,
    /// Negated regex match (!~)
    NotRegexMatch,
    /// Negated case-insensitive regex match (!~*)
    NotRegexIMatch,
    /// SQL standard SIMILAR TO
    SimilarTo,
    /// Negated SIMILAR TO
    NotSimilarTo,

    // Vector similarity operators (pgvector compatible)
    /// L2 distance (Euclidean): <->
    VectorL2Distance,
    /// Cosine distance: <=>
    VectorCosineDistance,
    /// Inner product (dot product): <#>
    VectorInnerProduct,

    // JSONB operators (PostgreSQL compatible)
    /// Get JSON object field as JSON: ->
    JsonGet,
    /// Get JSON object field as text: ->>
    JsonGetText,
    /// Contains JSON value: @>
    JsonContains,
    /// JSON value is contained in: <@
    JsonContainedBy,
    /// Key/element exists: ?
    JsonExists,
    /// Any key/element exists: ?|
    JsonExistsAny,
    /// All keys/elements exist: ?&
    JsonExistsAll,

    // Array operators (PostgreSQL compatible)
    /// Array concatenation: ||
    ArrayConcat,

    // String operators
    /// String concatenation: ||
    StringConcat,

    // Full-text search operators
    /// Text-search match: tsvector @@ tsquery → boolean
    TsMatch,

    // ── APPEND-ONLY BOUNDARY ────────────────────────────────────────────────
    // `BinaryOperator` is reached from `LogicalExpr::BinaryExpr`, which is
    // bincode-encoded POSITIONALLY and PERSISTED (materialized-view query
    // plans, view definitions, column defaults, the trigger row-mutation
    // sidecar). bincode writes an enum as its *discriminant index*, so
    // inserting a variant anywhere above this line renumbers every later
    // variant and silently reinterprets already-stored plans — an `@>` written
    // yesterday would decode as an unrelated operator today. New variants go
    // BELOW, never in the middle, no matter how much better they would read
    // next to their thematic neighbours.
    /// Extract JSON sub-object at a path: `#>` → jsonb.
    /// APPENDED after `TsMatch` (was the last variant at v4.22.0).
    JsonPathGet,
    /// Extract JSON sub-object at a path as text: `#>>` → text.
    /// APPENDED after `JsonPathGet`; same append-only rule.
    JsonPathGetText,
}

/// Unary operator
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnaryOperator {
    Not,
    Minus,
    Plus,
}

/// Aggregate function
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AggregateFunction {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    /// ANY_VALUE(expr) - return an arbitrary non-NULL value from the group
    AnyValue,
    JsonAgg,
    /// ARRAY_AGG - collect values into an array
    ArrayAgg,
    /// STRING_AGG(value, delimiter) - concatenate strings with delimiter
    StringAgg {
        delimiter: String,
    },
}

/// Join type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
    Cross,
}

/// Column definition for CREATE TABLE
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnDef {
    /// Column name
    pub name: String,
    /// Data type
    pub data_type: DataType,
    /// NOT NULL constraint
    pub not_null: bool,
    /// PRIMARY KEY constraint
    pub primary_key: bool,
    /// UNIQUE constraint
    pub unique: bool,
    /// DEFAULT value
    pub default: Option<LogicalExpr>,
    /// Storage mode for per-column optimization
    #[serde(default)]
    pub storage_mode: crate::ColumnStorageMode,
    /// KanttBan #23 (v3.31.1 phase 2): set when the column was
    /// declared `GENERATED [ALWAYS | BY DEFAULT] AS IDENTITY` or
    /// SERIAL / BIGSERIAL / SMALLSERIAL. The executor uses this to
    /// register the column with `Catalog::register_identity_columns`,
    /// which pg_sequences / pg_attrdef / information_schema.columns
    /// then surface to ORM introspection. Defaults to false so
    /// ColumnDefs deserialised from pre-v3.31.1 plans still work.
    #[serde(default)]
    pub is_identity: bool,
}

/// Table-level constraint for CREATE TABLE
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TableConstraint {
    /// PRIMARY KEY constraint
    PrimaryKey {
        /// Constraint name (optional)
        name: Option<String>,
        /// Columns forming the primary key
        columns: Vec<String>,
    },
    /// UNIQUE constraint
    Unique {
        /// Constraint name (optional)
        name: Option<String>,
        /// Columns that must be unique together
        columns: Vec<String>,
    },
    /// FOREIGN KEY constraint
    ForeignKey {
        /// Constraint name (optional)
        name: Option<String>,
        /// Foreign key columns in this table
        columns: Vec<String>,
        /// Referenced table name
        references_table: String,
        /// Referenced columns
        references_columns: Vec<String>,
        /// ON DELETE action
        on_delete: Option<ReferentialAction>,
        /// ON UPDATE action
        on_update: Option<ReferentialAction>,
        /// Whether constraint is deferrable
        deferrable: bool,
        /// If deferrable, whether initially deferred
        initially_deferred: bool,
        /// Runtime enforcement mode
        enforcement: ConstraintEnforcement,
    },
    /// CHECK constraint
    Check {
        /// Constraint name (optional)
        name: Option<String>,
        /// Expression that must evaluate to true
        expression: LogicalExpr,
    },
}

/// Referential action for foreign key ON DELETE / ON UPDATE
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReferentialAction {
    NoAction,
    Restrict,
    Cascade,
    SetNull,
    SetDefault,
}

impl Default for ReferentialAction {
    fn default() -> Self {
        ReferentialAction::NoAction
    }
}

// === Phase 3: Supporting Types ===

/// Time-travel AS OF clause
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AsOfClause {
    /// AS OF NOW - current time
    Now,
    /// AS OF TIMESTAMP '2025-11-15 06:00:00'
    Timestamp(String),
    /// AS OF TRANSACTION 987654
    Transaction(u64),
    /// AS OF SCN 123456789 (System Change Number)
    Scn(u64),
    /// AS OF COMMIT 'abc123def' (Git commit SHA)
    Commit(String),
    /// VERSIONS BETWEEN start AND end - returns all versions in range
    VersionsBetween {
        /// Start timestamp (inclusive)
        start: Box<AsOfClause>,
        /// End timestamp (inclusive)
        end: Box<AsOfClause>,
    },
    /// AS OF TIMESTAMP <expression>: `now() - interval '5 minutes'`,
    /// `CURRENT_TIMESTAMP`, a bound parameter. Evaluated once per statement,
    /// with its parameters, by the scan that reads history. Appended LAST:
    /// plans are bincode-encoded by variant position.
    TimestampExpr(Box<LogicalExpr>),
}

/// Index creation options
///
/// # APPEND-ONLY — this enum is PERSISTED
///
/// `IndexOption` is bincode-encoded by POSITION inside
/// `PersistedIndexDefinition.options` (`meta:index:<name>`) and inside
/// `WalOperation::CreateIndex.options`. Inserting or reordering a variant would
/// re-interpret every index record an older binary wrote. New variants MUST be
/// APPENDED at the end.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum IndexOption {
    /// quantization = 'product'
    Quantization(QuantizationType),
    /// pq_subquantizers = 8
    PqSubquantizers(usize),
    /// pq_centroids = 256
    PqCentroids(usize),
    /// m = 16 (HNSW M parameter)
    HnswM(usize),
    /// ef_construction = 200
    EfConstruction(usize),
    /// sharding_strategy = 'hash'
    ShardingStrategy(String),
    /// shard_count = 16
    ShardCount(usize),
    /// persistent = true
    Persistent(bool),
    /// metric = 'l2' | 'cosine' | 'inner_product'
    DistanceMetric(String),
    /// rerank_precision = 'f32' | 'f16' | 'i8'
    RerankPrecision(String),
    /// `CREATE UNIQUE INDEX` — the index enforces uniqueness.
    ///
    /// Carried as an option rather than as a new `LogicalPlan::CreateIndex`
    /// field so it reaches the two places that make the constraint OUTLIVE the
    /// statement for free: `PersistedIndexDefinition.options` (which
    /// `Catalog::rebuild_all_indexes` reads at open, to re-register the index as
    /// UNIQUE rather than as a plain secondary index) and
    /// `WalOperation::CreateIndex.options` (replicated to standbys). Before
    /// v4.31.0 the parser's `unique` flag was dropped on the floor by the
    /// planner, so `CREATE UNIQUE INDEX u4_v ON u4 (v)` — the statement Prisma
    /// emits for every `@unique` — built an ordinary index and enforced nothing.
    Unique(bool),
    /// The FULL column list of a multi-column index.
    ///
    /// `LogicalPlan::CreateIndex` carries a single `column_name` (the leading
    /// column), so the whole key of a multi-column index travels here and is
    /// persisted and replicated with it: alongside `Unique(true)` for a
    /// `CREATE UNIQUE INDEX`, alone for an ordinary one (since 5.0; a record
    /// written before holds the leading column only). The name is historical.
    /// Absent for the single-column case, where `column_name` is the whole key.
    UniqueColumns(Vec<String>),
    /// GH#34: an index whose key includes an EXPRESSION —
    /// `CREATE INDEX ON t ((payload->>'user_id'))`, `ON t (lower(email))`,
    /// `USING gin (to_tsvector('simple', body))`.
    ///
    /// Such an index is recorded under the `expression` index-type tag. One
    /// over a tree method (`btree`, `hash`) is built, kept on every write and
    /// read through (see `crate::storage::index_form`); one over `gin` / `gist`
    /// is only recorded: persisted, replicated, listed in `pg_indexes` and
    /// dropped like any other index, with no backing structure.
    /// `method` is the access method the user named (`btree` when none),
    /// `key` the rendered key list for `indexdef`, and `columns` the table
    /// columns the key refers to (checked against the table at CREATE).
    Expression {
        /// The access method of the `USING` clause, `btree` when omitted.
        method: String,
        /// The key list as `pg_indexes.indexdef` shows it.
        key: String,
        /// The table columns the key expressions read.
        columns: Vec<String>,
    },
    /// `CREATE INDEX … WHERE predicate`: a partial index. The index holds only
    /// the rows for which the predicate is true, a UNIQUE one enforces
    /// uniqueness among those rows only, and a query reads through it only when
    /// its own predicate implies this one (see `crate::storage::index_form`).
    Predicate {
        /// The predicate as SQL text.
        sql: String,
        /// The table columns the predicate reads.
        columns: Vec<String>,
    },
}

/// Quantization type for vector indexes
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuantizationType {
    /// No quantization
    None,
    /// Scalar quantization
    Scalar,
    /// Product quantization
    Product,
    /// Auto-detect based on index size
    Auto,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AlterBranchAction {
    /// Background (or synchronous with `wait = true`) full isolation of tables onto the branch.
    Detach { tables: Option<Vec<String>>, wait: bool },
    /// Online option/mode update (`ALTER BRANCH <name> SET (<k> = <v>, ...)`).
    Set(Vec<BranchOption>),
}

/// Branch creation/configuration options
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum BranchOption {
    /// replication_factor = 3
    ReplicationFactor(usize),
    /// region = 'us-west'
    Region(String),
    /// metadata key-value pairs
    Metadata(String, String),
}

/// Branch merge options
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MergeOption {
    /// conflict_resolution = 'branch_wins'
    ConflictResolution(ConflictResolution),
    /// delete_branch_after = true
    DeleteBranchAfter(bool),
    /// dry_run = true: report what the merge would do, change nothing
    DryRun(bool),
}

/// Conflict resolution strategy
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConflictResolution {
    /// Source branch wins
    BranchWins,
    /// Target branch wins
    TargetWins,
    /// Fail on conflict
    Fail,
}

/// Materialized view options
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MaterializedViewOption {
    /// auto_refresh = true
    AutoRefresh(bool),
    /// threshold_table_size = '1GB'
    ThresholdTableSize(String),
    /// threshold_dml_rate = 100 (DML operations per minute)
    ThresholdDmlRate(usize),
    /// max_cpu_percent = 15
    MaxCpuPercent(f32),
    /// lazy_update = true
    LazyUpdate(bool),
    /// lazy_catchup_window = '1 hour'
    LazyCatchupWindow(String),
    /// distribution = 'hash(user_id)'
    Distribution(String),
    /// replication_factor = 3
    ReplicationFactor(usize),
}

/// Diff level for branch/time-travel comparison
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum DiffLevel {
    /// Schema-only comparison (tables, columns, indexes)
    #[default]
    SchemaOnly,
    /// Schema plus sampled data comparison
    Sampled {
        /// Number of sample rows to compare
        sample_size: usize,
    },
    /// Full data comparison for all rows
    Full,
}

impl std::fmt::Display for DiffLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DiffLevel::SchemaOnly => write!(f, "SCHEMA ONLY"),
            DiffLevel::Sampled { sample_size } => write!(f, "SAMPLED ({})", sample_size),
            DiffLevel::Full => write!(f, "FULL"),
        }
    }
}

impl LogicalPlan {
    /// Get the variant name for tracing/debugging
    pub fn plan_type_name(&self) -> &'static str {
        match self {
            Self::Scan { .. } => "Scan",
            Self::FilteredScan { .. } => "FilteredScan",
            Self::Filter { .. } => "Filter",
            Self::Project { .. } => "Project",
            Self::Aggregate { .. } => "Aggregate",
            Self::Sort { .. } => "Sort",
            Self::Limit { .. } => "Limit",
            Self::LockRows { .. } => "LockRows",
            Self::Join { .. } => "Join",
            Self::Insert { .. } | Self::InsertSelect { .. } => "Insert",
            Self::Update { .. } => "Update",
            Self::Delete { .. } => "Delete",
            Self::CreateTable { .. } => "CreateTable",
            // This match has a `_ => "Other"` fallback, so the compiler does
            // NOT force this arm — a missing one degrades every CTAS trace to
            // "Other" silently.
            Self::CreateTableAs { .. } => "CreateTableAs",
            Self::DropTable { .. } | Self::DropTableCascade { .. } => "DropTable",
            Self::CreateIndex { .. } => "CreateIndex",
            Self::CreateSequence { .. } => "CreateSequence",
            Self::AlterSequence(_) => "AlterSequence",
            Self::DropSequence { .. } => "DropSequence",
            Self::DropRole { .. } => "DropRole",
            Self::CreateRole { .. } => "CreateRole",
            Self::AlterRole { .. } => "AlterRole",
            Self::GrantPrivileges { .. } => "GrantPrivileges",
            Self::RevokePrivileges { .. } => "RevokePrivileges",
            Self::AccessControl(_) => "AccessControl",
            Self::Do { .. } => "Do",
            Self::CopyFile { .. } => "Copy",
            Self::DropIndex { .. } => "DropIndex",
            Self::AlterTableAddUnique { .. } => "AlterTableAddUnique",
            Self::AlterTableAddPrimaryKey { .. } => "AlterTableAddPrimaryKey",
            Self::AlterTableAddCheck { .. } => "AlterTableAddCheck",
            Self::CreateExtension { .. } => "CreateExtension",
            Self::CreateDatabase { .. } => "CreateDatabase",
            Self::DropDatabase { .. } => "DropDatabase",
            Self::DropExtension { .. } => "DropExtension",
            Self::Explain { .. } => "Explain",
            Self::Union { .. } => "Union",
            Self::Intersect { .. } => "Intersect",
            Self::Except { .. } => "Except",
            Self::With { .. } => "CTE",
            Self::Truncate { .. } | Self::TruncateTables { .. } => "Truncate",
            Self::CreateBranch { .. } => "CreateBranch",
            Self::AlterBranch { .. } => "AlterBranch",
            Self::MergeBranch { .. } => "MergeBranch",
            Self::MergeInto { .. } => "MergeInto",
            Self::SystemView { .. } => "SystemView",
            Self::TableFunction { .. } => "TableFunction",
            Self::AlterTableMulti { .. } => "AlterTableMulti",
            Self::AlterTableDropConstraint { .. } => "AlterTableDropConstraint",
            Self::PgUtilityDdl(_) => "PgUtilityDdl",
            _ => "Other",
        }
    }

    /// Get the schema of this plan's output
    /// GH#29 (c3): rewrite this plan so it no longer depends on any
    /// `Project::source_alias` stamp — every unshadowed `alias.col` becomes
    /// the bare `col` and every stamp is cleared — so it can be persisted as
    /// a materialized view's plan and re-executed from its stored bytes.
    /// Refuses (0A000, workaround named) only a reference whose bare name
    /// another entry of the same input also carries. See
    /// [`super::mv_destamp`].
    pub fn destamp_source_aliases(self) -> crate::Result<LogicalPlan> {
        super::mv_destamp::destamp_source_aliases(self)
    }

    pub fn schema(&self) -> Arc<Schema> {
        match self {
            LogicalPlan::Scan { schema, projection, .. } => {
                if let Some(indices) = projection {
                    let columns: Vec<_> = indices.iter().filter_map(|&i| schema.columns.get(i).cloned()).collect();
                    Arc::new(Schema { columns })
                } else {
                    schema.clone()
                }
            }
            LogicalPlan::FilteredScan { schema, projection, .. } => {
                if let Some(indices) = projection {
                    let columns: Vec<_> = indices.iter().filter_map(|&i| schema.columns.get(i).cloned()).collect();
                    Arc::new(Schema { columns })
                } else {
                    schema.clone()
                }
            }
            LogicalPlan::Filter { input, .. } | LogicalPlan::ViewAsOwner { input, .. } => input.schema(),
            LogicalPlan::Project {
                input,
                exprs,
                aliases,
                source_alias,
                ..
            } => {
                use crate::sql::type_inference::TypeInference;
                let input_schema = input.schema();
                let columns = aliases
                    .iter()
                    .zip(exprs.iter())
                    .map(|(alias, expr)| {
                        // Use the new to_column method for complete type + nullability inference
                        let column = expr.to_column(alias.clone(), &input_schema);
                        match source_alias {
                            // GH#29: a derived table / expanded view is known
                            // by its alias at runtime (`SourceAliasOperator`
                            // stamps the executor's schema the same way).
                            Some(alias) => column.with_source_table(alias.clone()),
                            None => column,
                        }
                    })
                    .collect();
                Arc::new(Schema { columns })
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                ..
            } => {
                use crate::sql::type_inference::TypeInference;
                let input_schema = input.schema();
                let mut columns = Vec::new();

                // Add GROUP BY columns with complete type and nullability inference
                for (i, expr) in group_by.iter().enumerate() {
                    columns.push(expr.to_column(format!("group_{}", i), &input_schema));
                }

                // Add aggregate columns with complete type and nullability inference
                for (i, expr) in aggr_exprs.iter().enumerate() {
                    columns.push(expr.to_column(format!("agg_{}", i), &input_schema));
                }

                Arc::new(Schema { columns })
            }
            LogicalPlan::Sort { input, .. } => input.schema(),
            LogicalPlan::Limit { input, .. } => input.schema(),
            LogicalPlan::LockRows { input, .. } => input.schema(),
            // Set operations use left schema (both sides must have compatible schemas)
            LogicalPlan::Union { left, .. } => left.schema(),
            LogicalPlan::Intersect { left, .. } => left.schema(),
            LogicalPlan::Except { left, .. } => left.schema(),
            LogicalPlan::Join { left, right, .. } => {
                // Combine schemas from left and right
                let mut columns = left.schema().columns.clone();
                columns.extend(right.schema().columns.clone());
                Arc::new(Schema { columns })
            }
            LogicalPlan::Insert { .. } | LogicalPlan::InsertSelect { .. } => {
                // Insert doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::CreateTable { .. } => Arc::new(Schema { columns: vec![] }),
            // CTAS is DDL: the statement itself produces a command tag, not a
            // result set. The source query's schema — which becomes the new
            // table's shape — is read from `query` at execution time.
            LogicalPlan::CreateTableAs { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::DropTable { .. } | LogicalPlan::DropTableCascade { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::DropMulti { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::Truncate { .. } | LogicalPlan::TruncateTables { .. } => {
                // Truncate doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::Update { .. } => {
                // Update doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::Delete { .. } => {
                // Delete doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::CreateIndex { .. } => {
                // CreateIndex doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::CreateSequence { .. } | LogicalPlan::AlterSequence(_) | LogicalPlan::DropSequence { .. } => {
                // CREATE / ALTER / DROP SEQUENCE are DDL — no output schema.
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::CreateExtension { .. }
            | LogicalPlan::DropExtension { .. }
            | LogicalPlan::CreateDatabase { .. }
            | LogicalPlan::DropDatabase { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::AlterColumnStorage { .. } => {
                // AlterColumnStorage doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::AlterTableAddColumn { .. } => {
                // ALTER TABLE ADD COLUMN doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::AlterTableDropColumn { .. } => {
                // ALTER TABLE DROP COLUMN doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::AlterTableRenameColumn { .. } => {
                // ALTER TABLE RENAME COLUMN doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::AlterTableAlterColumnNullability { .. } | LogicalPlan::AlterTableAlterColumn { .. } => {
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::AlterTableRename { .. } => {
                // ALTER TABLE RENAME doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::AlterTableSetSchema { .. } => {
                // ALTER TABLE … SET SCHEMA doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::AlterTableAddForeignKey { .. }
            | LogicalPlan::AlterTableAlterConstraintEnforcement { .. }
            | LogicalPlan::AlterTableDropConstraint { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::AlterTableMulti { .. } => {
                // ALTER TABLE with multiple operations doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::CreateBranch { .. } => {
                // CreateBranch doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::DropBranch { .. }
            | LogicalPlan::AlterBranch { .. }
            | LogicalPlan::ResetBranch { .. } => {
                // DropBranch / AlterBranch / ResetBranch don't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::MergeBranch { .. } => {
                // MergeBranch doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::UseBranch { .. } => {
                // UseBranch doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::ShowBranches => {
                // ShowBranches returns a table with branch metadata + live/HWM storage telemetry
                use crate::DataType;
                let col = |name: &str, data_type: DataType, nullable: bool| crate::Column {
                    name: name.to_string(),
                    data_type,
                    nullable,
                    primary_key: false,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: Default::default(),
                };
                Arc::new(Schema {
                    columns: vec![
                        col("branch_name", DataType::Text, false),
                        col("branch_id", DataType::Int8, false),
                        col("parent_branch", DataType::Text, true),
                        col("created_at", DataType::Timestamp, true),
                        col("state", DataType::Text, false),
                        col("branch_mode", DataType::Text, false),
                        col("storage_status", DataType::Text, false),
                        col("live_bytes", DataType::Int8, false),
                        col("delta_bytes", DataType::Int8, true),
                        col("hwm_bytes", DataType::Int8, false),
                        col("modified_rows", DataType::Int8, true),
                    ],
                })
            }
            LogicalPlan::CreateMaterializedView { .. } => {
                // CreateMaterializedView doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::RefreshMaterializedView { .. } => {
                // RefreshMaterializedView doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::DropMaterializedView { .. } => {
                // DropMaterializedView doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::AlterMaterializedView { .. } => {
                // AlterMaterializedView doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::SystemView { .. } => {
                // Retired variant (see its declaration): it has no output.
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::TableFunction {
                function_name,
                args,
                alias,
                column_alias,
            } => {
                let decoded = crate::sql::procedural::srf::decode_column_alias(column_alias);
                let src = alias.clone().unwrap_or_else(|| function_name.clone());
                if function_name == "__hdb_json_table" || function_name == "json_table" {
                    let mut schema =
                        crate::sql::json_sql_std::json_table_schema_from_logical_args(args, alias.as_deref())
                            .unwrap_or_else(|_| Schema { columns: vec![] });
                    if decoded.with_ordinality {
                        crate::sql::procedural::srf::append_ordinality_column(&mut schema, &src);
                    }
                    return Arc::new(schema);
                }
                if let Some(mut schema) =
                    crate::sql::procedural::srf::show_routine_schema(function_name, alias.as_deref())
                {
                    if decoded.with_ordinality {
                        crate::sql::procedural::srf::append_ordinality_column(&mut schema, &src);
                    }
                    return Arc::new(schema);
                }
                if let Some(mut schema) = crate::sql::branch_diff_functions::schema(function_name, alias.as_deref()) {
                    if decoded.with_ordinality {
                        crate::sql::procedural::srf::append_ordinality_column(&mut schema, &src);
                    }
                    return Arc::new(schema);
                }
                if let Some(mut schema) = crate::sql::hybrid_search_fn::schema(function_name, alias.as_deref()) {
                    if decoded.with_ordinality {
                        crate::sql::procedural::srf::append_ordinality_column(&mut schema, &src);
                    }
                    return Arc::new(schema);
                }
                if let Some(mut schema) = crate::sql::graph_functions::schema(function_name, alias.as_deref()) {
                    if decoded.with_ordinality {
                        crate::sql::procedural::srf::append_ordinality_column(&mut schema, &src);
                    }
                    return Arc::new(schema);
                }
                if let Some(mut schema) = crate::sql::index_recommender::srf_schema(function_name, alias.as_deref()) {
                    if decoded.with_ordinality {
                        crate::sql::procedural::srf::append_ordinality_column(&mut schema, &src);
                    }
                    return Arc::new(schema);
                }
                if matches!(
                    function_name.as_str(),
                    "json_each" | "json_each_text" | "jsonb_each" | "jsonb_each_text"
                ) {
                    use crate::DataType;
                    let val_type = match function_name.as_str() {
                        "json_each" => DataType::Json,
                        "jsonb_each" => DataType::Jsonb,
                        _ => DataType::Text,
                    };
                    let mut schema = Schema {
                        columns: vec![
                            crate::Column::new("key", DataType::Text).with_source_table(&src),
                            crate::Column::new("value", val_type).with_source_table(&src),
                        ],
                    };
                    if decoded.with_ordinality {
                        crate::sql::procedural::srf::append_ordinality_column(&mut schema, &src);
                    }
                    return Arc::new(schema);
                }
                if !matches!(
                    function_name.as_str(),
                    "generate_series"
                        | "unnest"
                        | "pg_listening_channels"
                        | "jsonb_path_query"
                        | "pg_partition_tree"
                        | "pg_partition_ancestors"
                ) {
                    if let Some(schema) = crate::sql::procedural::srf::user_table_function_schema(
                        function_name,
                        alias.as_deref(),
                        &decoded,
                    ) {
                        return Arc::new(schema);
                    }
                }
                // Built-in single-column table functions
                use crate::DataType;
                if function_name == "pg_partition_tree" {
                    let src = alias.clone();
                    let schema = Schema {
                        columns: vec![
                            crate::Column {
                                name: "relid".to_string(),
                                data_type: DataType::Int4,
                                nullable: false,
                                primary_key: false,
                                source_table: src.clone(),
                                source_table_name: None,
                                default_expr: None,
                                unique: false,
                                storage_mode: Default::default(),
                            },
                            crate::Column {
                                name: "parentrelid".to_string(),
                                data_type: DataType::Int4,
                                nullable: true,
                                primary_key: false,
                                source_table: src.clone(),
                                source_table_name: None,
                                default_expr: None,
                                unique: false,
                                storage_mode: Default::default(),
                            },
                            crate::Column {
                                name: "isleaf".to_string(),
                                data_type: DataType::Boolean,
                                nullable: false,
                                primary_key: false,
                                source_table: src.clone(),
                                source_table_name: None,
                                default_expr: None,
                                unique: false,
                                storage_mode: Default::default(),
                            },
                            crate::Column {
                                name: "level".to_string(),
                                data_type: DataType::Int4,
                                nullable: false,
                                primary_key: false,
                                source_table: src,
                                source_table_name: None,
                                default_expr: None,
                                unique: false,
                                storage_mode: Default::default(),
                            },
                        ],
                    };
                    return Arc::new(schema);
                }
                if function_name == "pg_partition_ancestors" {
                    let schema = Schema {
                        columns: vec![crate::Column {
                            name: "relid".to_string(),
                            data_type: DataType::Int4,
                            nullable: false,
                            primary_key: false,
                            source_table: alias.clone(),
                            source_table_name: None,
                            default_expr: None,
                            unique: false,
                            storage_mode: Default::default(),
                        }],
                    };
                    return Arc::new(schema);
                }
                if function_name == "pg_input_error_info" {
                    let schema = Schema {
                        columns: vec![
                            crate::Column {
                                name: "message".to_string(),
                                data_type: DataType::Text,
                                nullable: true,
                                primary_key: false,
                                source_table: alias.clone(),
                                source_table_name: None,
                                default_expr: None,
                                unique: false,
                                storage_mode: Default::default(),
                            },
                            crate::Column {
                                name: "detail".to_string(),
                                data_type: DataType::Text,
                                nullable: true,
                                primary_key: false,
                                source_table: alias.clone(),
                                source_table_name: None,
                                default_expr: None,
                                unique: false,
                                storage_mode: Default::default(),
                            },
                            crate::Column {
                                name: "hint".to_string(),
                                data_type: DataType::Text,
                                nullable: true,
                                primary_key: false,
                                source_table: alias.clone(),
                                source_table_name: None,
                                default_expr: None,
                                unique: false,
                                storage_mode: Default::default(),
                            },
                            crate::Column {
                                name: "sql_error_code".to_string(),
                                data_type: DataType::Text,
                                nullable: true,
                                primary_key: false,
                                source_table: alias.clone(),
                                source_table_name: None,
                                default_expr: None,
                                unique: false,
                                storage_mode: Default::default(),
                            },
                        ],
                    };
                    return Arc::new(schema);
                }
                let default_col_name = match function_name.as_str() {
                    "generate_series" => "generate_series",
                    "unnest" => "unnest",
                    "jsonb_path_query" => "jsonb_path_query",
                    _ => function_name.as_str(),
                };
                let dt = if function_name == "pg_listening_channels" {
                    DataType::Text
                } else if function_name == "jsonb_path_query" {
                    DataType::Jsonb
                } else if function_name == "generate_series"
                    && args
                        .first()
                        .and_then(|e| e.infer_type(&Schema { columns: vec![] }).ok())
                        .is_some_and(|t| matches!(t, DataType::Date | DataType::Timestamp | DataType::Timestamptz))
                {
                    DataType::Timestamp
                } else {
                    DataType::Int8
                };
                let col_name = decoded
                    .single_alias
                    .or_else(|| alias.clone())
                    .unwrap_or_else(|| default_col_name.to_string());
                let mut schema = Schema {
                    columns: vec![crate::Column {
                        name: col_name,
                        data_type: dt,
                        nullable: function_name == "jsonb_path_query",
                        primary_key: false,
                        source_table: alias.clone(),
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: Default::default(),
                    }],
                };
                if decoded.with_ordinality {
                    crate::sql::procedural::srf::append_ordinality_column(&mut schema, &src);
                }
                Arc::new(schema)
            }
            LogicalPlan::With { query, .. } => {
                // With clause returns the schema of the inner query
                query.schema()
            }
            LogicalPlan::CreateTrigger { .. } => {
                // CreateTrigger doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::DropTrigger { .. } => {
                // DropTrigger doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::Explain { .. } => {
                // EXPLAIN returns a single text column with the query plan
                use crate::DataType;
                Arc::new(Schema {
                    columns: vec![crate::Column {
                        name: "QUERY PLAN".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: Default::default(),
                    }],
                })
            }
            // Transaction control - no output schema
            LogicalPlan::StartTransaction => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::Commit => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::Rollback => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::Savepoint { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::ReleaseSavepoint { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::RollbackToSavepoint { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::SetConstraints { .. } => Arc::new(Schema { columns: vec![] }),
            // Prepared statements - no output schema for DDL
            LogicalPlan::Prepare { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::Execute { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::Deallocate { .. } => Arc::new(Schema { columns: vec![] }),
            // Procedural statements - no output schema for DDL
            LogicalPlan::CreateFunction { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::CreateProcedure { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::DropFunction { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::DropProcedure { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::Call { name, .. } => {
                Arc::new(crate::sql::procedural::srf::procedure_out_schema(name))
            }
            // The RETURNING shape needs the catalog: `merge_returning_schema`.
            LogicalPlan::MergeInto { .. } => Arc::new(Schema { columns: vec![] }),
            LogicalPlan::Do { .. } => Arc::new(Schema { columns: vec![] }),
            // DualScan - empty schema (single row, no columns)
            // Used as input for SELECT without FROM, expressions are evaluated in Project
            LogicalPlan::DualScan => Arc::new(Schema { columns: vec![] }),

            // Regular Views
            LogicalPlan::CreateView { .. } => {
                // CreateView doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }
            LogicalPlan::DropView { .. } => {
                // DropView doesn't have output schema
                Arc::new(Schema { columns: vec![] })
            }

            // HA Operations
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::Switchover { .. } => {
                // Returns status message
                Arc::new(Schema {
                    columns: vec![Column::new("result", DataType::Text)],
                })
            }
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::SwitchoverCheck { .. } => {
                // Returns check results
                Arc::new(Schema {
                    columns: vec![
                        Column::new("can_proceed", DataType::Boolean),
                        Column::new("target_healthy", DataType::Boolean),
                        Column::new("target_lsn", DataType::Int8),
                        Column::new("primary_lsn", DataType::Int8),
                        Column::new("lag_bytes", DataType::Int8),
                        Column::new("warnings", DataType::Text),
                        Column::new("blockers", DataType::Text),
                    ],
                })
            }
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::ClusterStatus => {
                // Returns cluster status table
                Arc::new(Schema {
                    columns: vec![
                        Column::new("node_id", DataType::Text),
                        Column::new("role", DataType::Text),
                        Column::new("address", DataType::Text),
                        Column::new("is_healthy", DataType::Boolean),
                        Column::new("lsn", DataType::Int8),
                        Column::new("lag_ms", DataType::Int8),
                        Column::new("priority", DataType::Int4),
                    ],
                })
            }
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::SetNodeAlias { .. } => {
                // Returns confirmation message
                Arc::new(Schema {
                    columns: vec![Column::new("result", DataType::Text)],
                })
            }
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::ShowTopology => {
                // Returns detailed topology table
                Arc::new(Schema {
                    columns: vec![
                        Column::new("node_id", DataType::Text),
                        Column::new("alias", DataType::Text),
                        Column::new("role", DataType::Text),
                        Column::new("client_addr", DataType::Text),
                        Column::new("replication_addr", DataType::Text),
                        Column::new("healthy", DataType::Boolean),
                        Column::new("health_msg", DataType::Text),
                        Column::new("last_seen_secs", DataType::Int8),
                        Column::new("lsn", DataType::Int8),
                        Column::new("lag_ms", DataType::Int8),
                        Column::new("priority", DataType::Int4),
                        Column::new("weight", DataType::Int4),
                    ],
                })
            }
            LogicalPlan::CreateEnumType { .. }
            | LogicalPlan::DropEnumType { .. }
            | LogicalPlan::PgUtilityDdl(_)
            | LogicalPlan::CreateSchema { .. }
            | LogicalPlan::DropSchema { .. }
            | LogicalPlan::DropRole { .. }
            // Role / ACL DDL: no output rows. `GRANT`/`REVOKE` write a catalog
            // record and report a command tag; they never return a result set.
            | LogicalPlan::CreateRole { .. }
            | LogicalPlan::AlterRole { .. }
            | LogicalPlan::GrantPrivileges { .. }
            | LogicalPlan::RevokePrivileges { .. }
            | LogicalPlan::AccessControl(_)
            // DROP INDEX returns no rows, exactly like DROP TABLE.
            | LogicalPlan::DropIndex { .. }
            // ALTER TABLE … ADD [CONSTRAINT] UNIQUE / PRIMARY KEY / CHECK:
            // DDL, no output rows (sprinter 885ffe24eab6 for the latter two).
            | LogicalPlan::AlterTableAddUnique { .. }
            | LogicalPlan::AlterTableAddPrimaryKey { .. }
            | LogicalPlan::AlterTableAddCheck { .. }
            | LogicalPlan::Notification(_)
            | LogicalPlan::RowSecurity(_)
            | LogicalPlan::CopyFile { .. }
            | LogicalPlan::Noop => {
                // KanttBan #20 (v3.31.0): DDL — no output rows.
                Arc::new(Schema { columns: vec![] })
            }
        }
    }
}

/// Wrapper for an owned [`LogicalPlan`] that drops deeply nested plans and
/// expressions iteratively on a heap work stack rather than recursing down the
/// call stack.
#[derive(Debug, Clone, PartialEq)]
pub struct SafeLogicalPlan(pub Option<LogicalPlan>);

impl SafeLogicalPlan {
    /// Wrap an owned `LogicalPlan` for iterative drop.
    pub fn new(plan: LogicalPlan) -> Self {
        Self(Some(plan))
    }

    /// Unwrap the inner `LogicalPlan` without running the iterative dropper.
    pub fn into_inner(mut self) -> LogicalPlan {
        self.0.take().unwrap_or(LogicalPlan::DualScan)
    }

    /// Take ownership of the inner `LogicalPlan`, leaving `None`.
    pub fn take(&mut self) -> Option<LogicalPlan> {
        self.0.take()
    }
}

impl std::ops::Deref for SafeLogicalPlan {
    type Target = LogicalPlan;

    fn deref(&self) -> &Self::Target {
        static DUAL_SCAN: LogicalPlan = LogicalPlan::DualScan;
        self.0.as_ref().unwrap_or(&DUAL_SCAN)
    }
}

impl Drop for SafeLogicalPlan {
    fn drop(&mut self) {
        if let Some(ref mut plan) = self.0 {
            iterative_drop_logical_plan(plan);
        }
    }
}

fn push_returning_exprs(returning: Option<Vec<ReturningItem>>, expr_stack: &mut Vec<LogicalExpr>) {
    if let Some(items) = returning {
        for item in items {
            if let ReturningItem::Expression { expr, .. } = item {
                expr_stack.push(expr);
            }
        }
    }
}

fn push_on_conflict_exprs(on_conflict: Option<OnConflictAction>, expr_stack: &mut Vec<LogicalExpr>) {
    if let Some(OnConflictAction::DoUpdate {
        assignments,
        selection,
        ..
    }) = on_conflict
    {
        for (_, expr) in assignments {
            expr_stack.push(expr);
        }
        if let Some(sel) = selection {
            expr_stack.push(sel);
        }
    }
}

fn drain_logical_work(mut plan_stack: Vec<LogicalPlan>, mut expr_stack: Vec<LogicalExpr>) {
    while !plan_stack.is_empty() || !expr_stack.is_empty() {
        while let Some(node) = plan_stack.pop() {
            match node {
                LogicalPlan::Scan { .. }
                | LogicalPlan::DropTable { .. }
                | LogicalPlan::Truncate { .. }
                | LogicalPlan::CreateIndex { .. }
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
                | LogicalPlan::AlterTableDropColumn { .. }
                | LogicalPlan::AlterTableRenameColumn { .. }
                | LogicalPlan::AlterTableAlterColumnNullability { .. }
                | LogicalPlan::AlterTableRename { .. }
                | LogicalPlan::AlterTableSetSchema { .. }
                | LogicalPlan::AlterTableAddForeignKey { .. }
                | LogicalPlan::AlterTableAlterConstraintEnforcement { .. }
                | LogicalPlan::AlterTableDropConstraint { .. }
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
                | LogicalPlan::DropFunction { .. }
                | LogicalPlan::DropProcedure { .. }
                | LogicalPlan::DualScan
                | LogicalPlan::Noop
                | LogicalPlan::DropRole { .. }
                | LogicalPlan::CreateRole { .. }
                | LogicalPlan::AlterRole { .. }
                | LogicalPlan::GrantPrivileges { .. }
                | LogicalPlan::RevokePrivileges { .. }
                | LogicalPlan::DropIndex { .. }
                | LogicalPlan::AlterTableAddUnique { .. }
                | LogicalPlan::AlterTableAddPrimaryKey { .. }
                | LogicalPlan::DropTableCascade { .. }
                | LogicalPlan::Notification(_)
                | LogicalPlan::RowSecurity(_)
                | LogicalPlan::AccessControl(_)
                | LogicalPlan::MergeInto { .. }
                | LogicalPlan::Do { .. }
                | LogicalPlan::TruncateTables { .. } => {}
                #[cfg(feature = "ha-tier1")]
                LogicalPlan::Switchover { .. }
                | LogicalPlan::SwitchoverCheck { .. }
                | LogicalPlan::ClusterStatus
                | LogicalPlan::SetNodeAlias { .. }
                | LogicalPlan::ShowTopology => {}
                LogicalPlan::FilteredScan { predicate, .. } => {
                    if let Some(p) = predicate {
                        expr_stack.push(p);
                    }
                }
                LogicalPlan::Filter { input, predicate } => {
                    plan_stack.push(*input);
                    expr_stack.push(predicate);
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    distinct_on,
                    ..
                } => {
                    plan_stack.push(*input);
                    expr_stack.extend(exprs);
                    if let Some(don) = distinct_on {
                        expr_stack.extend(don);
                    }
                }
                LogicalPlan::Aggregate {
                    input,
                    group_by,
                    aggr_exprs,
                    having,
                } => {
                    plan_stack.push(*input);
                    expr_stack.extend(group_by);
                    expr_stack.extend(aggr_exprs);
                    if let Some(h) = having {
                        expr_stack.push(h);
                    }
                }
                LogicalPlan::Join { left, right, on, .. } => {
                    plan_stack.push(*left);
                    plan_stack.push(*right);
                    if let Some(e) = on {
                        expr_stack.push(e);
                    }
                }
                LogicalPlan::Sort { input, exprs, .. } => {
                    plan_stack.push(*input);
                    expr_stack.extend(exprs);
                }
                LogicalPlan::Limit { input, .. } => {
                    plan_stack.push(*input);
                }
                LogicalPlan::Union { left, right, .. }
                | LogicalPlan::Intersect { left, right, .. }
                | LogicalPlan::Except { left, right, .. } => {
                    plan_stack.push(*left);
                    plan_stack.push(*right);
                }
                LogicalPlan::Insert {
                    values,
                    returning,
                    on_conflict,
                    ..
                } => {
                    for row in values {
                        expr_stack.extend(row);
                    }
                    push_returning_exprs(returning, &mut expr_stack);
                    push_on_conflict_exprs(on_conflict, &mut expr_stack);
                }
                LogicalPlan::InsertSelect {
                    source,
                    returning,
                    on_conflict,
                    ..
                } => {
                    plan_stack.push(*source);
                    push_returning_exprs(returning, &mut expr_stack);
                    push_on_conflict_exprs(on_conflict, &mut expr_stack);
                }
                LogicalPlan::CreateTable {
                    columns, constraints, ..
                } => {
                    for col in columns {
                        if let Some(def) = col.default {
                            expr_stack.push(def);
                        }
                    }
                    for c in constraints {
                        if let TableConstraint::Check { expression, .. } = c {
                            expr_stack.push(expression);
                        }
                    }
                }
                LogicalPlan::DropMulti { drops } => {
                    plan_stack.extend(drops);
                }
                LogicalPlan::Update {
                    assignments,
                    selection,
                    returning,
                    ..
                } => {
                    for (_, expr) in assignments {
                        expr_stack.push(expr);
                    }
                    if let Some(sel) = selection {
                        expr_stack.push(sel);
                    }
                    push_returning_exprs(returning, &mut expr_stack);
                }
                LogicalPlan::Delete {
                    selection, returning, ..
                } => {
                    if let Some(sel) = selection {
                        expr_stack.push(sel);
                    }
                    push_returning_exprs(returning, &mut expr_stack);
                }
                LogicalPlan::AlterTableAddColumn { column_def, .. } => {
                    if let Some(def) = column_def.default {
                        expr_stack.push(def);
                    }
                }
                LogicalPlan::AlterTableMulti { operations } => {
                    plan_stack.extend(operations);
                }
                LogicalPlan::CreateMaterializedView { query, .. } => {
                    plan_stack.push(*query);
                }
                LogicalPlan::SystemView { args, .. } | LogicalPlan::TableFunction { args, .. } => {
                    expr_stack.extend(args);
                }
                LogicalPlan::With { ctes, query, .. } => {
                    for (_, cte_plan, _) in ctes {
                        plan_stack.push(*cte_plan);
                    }
                    plan_stack.push(*query);
                }
                LogicalPlan::CreateTrigger {
                    when_condition, body, ..
                } => {
                    if let Some(w) = when_condition {
                        expr_stack.push(*w);
                    }
                    plan_stack.extend(body);
                }
                LogicalPlan::Explain { input, .. } => {
                    plan_stack.push(*input);
                }
                LogicalPlan::Prepare { statement, .. } => {
                    plan_stack.push(*statement);
                }
                LogicalPlan::Execute { parameters, .. } => {
                    expr_stack.extend(parameters);
                }
                LogicalPlan::CreateFunction { params, .. } | LogicalPlan::CreateProcedure { params, .. } => {
                    for param in params {
                        if let Some(def) = param.default {
                            expr_stack.push(def);
                        }
                    }
                }
                LogicalPlan::Call { args, .. } => {
                    expr_stack.extend(args);
                }
                LogicalPlan::CreateTableAs { query, .. } => {
                    plan_stack.push(*query);
                }
                LogicalPlan::AlterTableAddCheck { expression, .. } => {
                    expr_stack.push(expression);
                }
                LogicalPlan::ViewAsOwner { input, .. } => {
                    plan_stack.push(*input);
                }
                LogicalPlan::AlterTableAlterColumn { action, .. } => match action {
                    AlterColumnAction::SetDefault(e) => expr_stack.push(*e),
                    AlterColumnAction::SetDataType { using: Some(e), .. } => expr_stack.push(*e),
                    AlterColumnAction::DropDefault
                    | AlterColumnAction::SetDataType { using: None, .. }
                    | AlterColumnAction::AddIdentity
                    | AlterColumnAction::DropIdentity { .. }
                    | AlterColumnAction::SetStatistics(_) => {}
                },
                LogicalPlan::LockRows { input, .. } => {
                    plan_stack.push(*input);
                }
                LogicalPlan::CopyFile { query, .. } => {
                    if let Some(q) = query {
                        plan_stack.push(*q);
                    }
                }
            }
        }

        while let Some(expr) = expr_stack.pop() {
            match expr {
                LogicalExpr::Column { .. }
                | LogicalExpr::Literal(_)
                | LogicalExpr::DefaultValue
                | LogicalExpr::Wildcard
                | LogicalExpr::Parameter { .. }
                | LogicalExpr::NewRow { .. }
                | LogicalExpr::OldRow { .. }
                | LogicalExpr::BoundColumn { .. } => {}
                LogicalExpr::BinaryExpr { left, right, .. } => {
                    expr_stack.push(*left);
                    expr_stack.push(*right);
                }
                LogicalExpr::UnaryExpr { expr, .. }
                | LogicalExpr::Cast { expr, .. }
                | LogicalExpr::IsNull { expr, .. }
                | LogicalExpr::InSet { expr, .. } => {
                    expr_stack.push(*expr);
                }
                LogicalExpr::AggregateFunction { args, .. } | LogicalExpr::ScalarFunction { args, .. } => {
                    expr_stack.extend(args);
                }
                LogicalExpr::Case {
                    expr,
                    when_then,
                    else_result,
                } => {
                    if let Some(e) = expr {
                        expr_stack.push(*e);
                    }
                    for (w, t) in when_then {
                        expr_stack.push(w);
                        expr_stack.push(t);
                    }
                    if let Some(e) = else_result {
                        expr_stack.push(*e);
                    }
                }
                LogicalExpr::Between { expr, low, high, .. } => {
                    expr_stack.push(*expr);
                    expr_stack.push(*low);
                    expr_stack.push(*high);
                }
                LogicalExpr::InList { expr, list, .. } => {
                    expr_stack.push(*expr);
                    expr_stack.extend(list);
                }
                LogicalExpr::ScalarSubquery { subquery } | LogicalExpr::Exists { subquery, .. } => {
                    plan_stack.push(*subquery);
                }
                LogicalExpr::InSubquery { expr, subquery, .. } => {
                    expr_stack.push(*expr);
                    plan_stack.push(*subquery);
                }
                LogicalExpr::ArraySubscript { array, index } => {
                    expr_stack.push(*array);
                    expr_stack.push(*index);
                }
                LogicalExpr::Tuple { items } => {
                    expr_stack.extend(items);
                }
                LogicalExpr::WindowFunction {
                    args,
                    partition_by,
                    order_by,
                    ..
                } => {
                    expr_stack.extend(args);
                    expr_stack.extend(partition_by);
                    for (e, _) in order_by {
                        expr_stack.push(e);
                    }
                }
            }
        }
    }
}

/// Iteratively drop a [`LogicalPlan`] tree without recursive stack frames.
pub fn iterative_drop_logical_plan(plan: &mut LogicalPlan) {
    let root = std::mem::replace(plan, LogicalPlan::DualScan);
    drain_logical_work(vec![root], Vec::new());
}

/// Iteratively drop a [`LogicalExpr`] tree without recursive stack frames.
pub fn iterative_drop_logical_expr(expr: &mut LogicalExpr) {
    let root = std::mem::replace(expr, LogicalExpr::DefaultValue);
    drain_logical_work(Vec::new(), vec![root]);
}

/// Iteratively drop a `Vec<LogicalExpr>` without recursive stack frames.
pub fn iterative_drop_logical_exprs(exprs: Vec<LogicalExpr>) {
    if !exprs.is_empty() {
        drain_logical_work(Vec::new(), exprs);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn test_scan_schema() {
        let schema = Arc::new(Schema {
            columns: vec![
                crate::Column {
                    name: "id".to_string(),
                    data_type: DataType::Int4,
                    nullable: false,
                    primary_key: false,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: Default::default(),
                },
                crate::Column {
                    name: "name".to_string(),
                    data_type: DataType::Text,
                    nullable: true,
                    primary_key: false,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: Default::default(),
                },
            ],
        });

        let plan = LogicalPlan::Scan {
            table_name: "users".to_string(),
            alias: None,
            schema: schema.clone(),
            projection: None,
            as_of: None,
        };

        assert_eq!(plan.schema().columns.len(), 2);
    }

    #[test]
    fn test_scan_with_projection() {
        let schema = Arc::new(Schema {
            columns: vec![
                crate::Column {
                    name: "id".to_string(),
                    data_type: DataType::Int4,
                    nullable: false,
                    primary_key: false,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: Default::default(),
                },
                crate::Column {
                    name: "name".to_string(),
                    data_type: DataType::Text,
                    nullable: true,
                    primary_key: false,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: Default::default(),
                },
            ],
        });

        let plan = LogicalPlan::Scan {
            table_name: "users".to_string(),
            alias: None,
            schema: schema.clone(),
            projection: Some(vec![0]), // Only id column
            as_of: None,
        };

        assert_eq!(plan.schema().columns.len(), 1);
        assert_eq!(plan.schema().columns[0].name, "id");
    }

    #[test]
    fn test_scan_with_time_travel() {
        let schema = Arc::new(Schema {
            columns: vec![crate::Column {
                name: "id".to_string(),
                data_type: DataType::Int4,
                nullable: false,
                primary_key: false,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: Default::default(),
            }],
        });

        let plan = LogicalPlan::Scan {
            table_name: "orders".to_string(),
            alias: None,
            schema: schema.clone(),
            projection: None,
            as_of: Some(AsOfClause::Timestamp("2025-11-15 06:00:00".to_string())),
        };

        assert_eq!(plan.schema().columns.len(), 1);
    }
}

/// Wire-format tripwire for [`BinaryOperator`].
///
/// `BinaryOperator` is reached from [`LogicalExpr::BinaryExpr`], which is
/// bincode-encoded and PERSISTED — materialized-view query plans
/// (`src/sql/executor/phase3.rs`), view definitions, column defaults, the
/// trigger row-mutation sidecar. bincode writes a fieldless enum as its
/// *declaration index*, so inserting a variant anywhere but the end renumbers
/// every later one and makes already-stored plans decode as a DIFFERENT
/// operator. There is no version tag on those bytes and no error when it
/// happens: an `@>` written yesterday would simply start meaning something
/// else.
///
/// The list below is the recorded on-disk order. Growing it at the END is the
/// only legal edit. Reordering, removing, or inserting into the middle fails
/// this test — which is the entire point.
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod binary_operator_wire_format_tests {
    use super::{binary_operator_sql, BinaryOperator};

    /// Declaration order as persisted. APPEND ONLY.
    const DECLARED_ORDER: [BinaryOperator; 40] = [
        BinaryOperator::Plus,
        BinaryOperator::Minus,
        BinaryOperator::Multiply,
        BinaryOperator::Divide,
        BinaryOperator::Modulo,
        BinaryOperator::Eq,
        BinaryOperator::NotEq,
        BinaryOperator::IsDistinctFrom,
        BinaryOperator::IsNotDistinctFrom,
        BinaryOperator::Lt,
        BinaryOperator::LtEq,
        BinaryOperator::Gt,
        BinaryOperator::GtEq,
        BinaryOperator::And,
        BinaryOperator::Or,
        BinaryOperator::Like,
        BinaryOperator::NotLike,
        BinaryOperator::ILike,
        BinaryOperator::NotILike,
        BinaryOperator::RegexMatch,
        BinaryOperator::RegexIMatch,
        BinaryOperator::NotRegexMatch,
        BinaryOperator::NotRegexIMatch,
        BinaryOperator::SimilarTo,
        BinaryOperator::NotSimilarTo,
        BinaryOperator::VectorL2Distance,
        BinaryOperator::VectorCosineDistance,
        BinaryOperator::VectorInnerProduct,
        BinaryOperator::JsonGet,
        BinaryOperator::JsonGetText,
        BinaryOperator::JsonContains,
        BinaryOperator::JsonContainedBy,
        BinaryOperator::JsonExists,
        BinaryOperator::JsonExistsAny,
        BinaryOperator::JsonExistsAll,
        BinaryOperator::ArrayConcat,
        BinaryOperator::StringConcat,
        BinaryOperator::TsMatch,
        // ── appended in v4.23 (item #98) ──
        BinaryOperator::JsonPathGet,
        BinaryOperator::JsonPathGetText,
    ];

    /// bincode 1.3's default configuration (`with_fixint_encoding`) writes a
    /// fieldless enum's variant as a fixed-width little-endian `u32`; see
    /// `serialize_unit_variant` in bincode's serializer. That is the byte the
    /// persisted plans carry.
    fn persisted_variant_index(op: BinaryOperator) -> u32 {
        let bytes = bincode::serialize(&op).expect("BinaryOperator derives Serialize");
        assert_eq!(
            bytes.len(),
            4,
            "bincode changed its fieldless-enum encoding for {op:?}; every persisted \
             LogicalExpr on disk is written with the old one"
        );
        u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }

    #[test]
    fn binary_operator_discriminants_are_append_only() {
        for (position, op) in DECLARED_ORDER.into_iter().enumerate() {
            assert_eq!(
                persisted_variant_index(op) as usize,
                position,
                "{op:?} moved to discriminant {} but every already-persisted plan was \
                 written with {position}. A BinaryOperator variant was inserted or \
                 removed in the middle of the enum — append instead.",
                persisted_variant_index(op)
            );
        }
    }

    #[test]
    fn every_binary_operator_round_trips_through_bincode() {
        for op in DECLARED_ORDER {
            let bytes = bincode::serialize(&op).unwrap();
            let decoded: BinaryOperator = bincode::deserialize(&bytes).unwrap();
            assert_eq!(decoded, op, "bincode round-trip lost {op:?}");
        }
    }

    /// `binary_operator_sql` is what view / default readback emits, so a
    /// missing spelling is a silently wrong `CREATE VIEW` body.
    #[test]
    fn every_binary_operator_has_a_sql_spelling() {
        for op in DECLARED_ORDER {
            assert!(
                !binary_operator_sql(op).is_empty(),
                "{op:?} renders as the empty string"
            );
        }
        assert_eq!(binary_operator_sql(BinaryOperator::JsonPathGet), "#>");
        assert_eq!(binary_operator_sql(BinaryOperator::JsonPathGetText), "#>>");
        // The v4.21.0 mishap in reverse: `#>` must never render as the vector
        // inner product's spelling, and `<#>` must stay with the vector op.
        assert_eq!(binary_operator_sql(BinaryOperator::VectorInnerProduct), "<#>");
    }
}
