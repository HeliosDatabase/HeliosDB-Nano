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
#[derive(Debug, Serialize, Deserialize)]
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
    /// An `UPDATE` or `DELETE` with `ORDER BY` or `LIMIT` is carried the same
    /// way (see `crate::limited_dml`).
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
    /// `ADD GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY [(options)]`.
    AddIdentity(IdentityClause),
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
    /// What `GENERATED … AS IDENTITY (…)` said. `None` for a SERIAL column and
    /// for a SQLite rowid alias. Not stored: plans are persisted by position.
    #[serde(skip)]
    pub identity: Option<IdentityClause>,
}

/// A `GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY [(options)]` clause. An
/// option that was not given is `None`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityClause {
    /// `ALWAYS`: an INSERT may not give the column a value.
    pub always: bool,
    /// `SEQUENCE NAME name`.
    pub sequence: Option<String>,
    /// `START [WITH] n`.
    pub start: Option<i64>,
    /// `INCREMENT [BY] n`.
    pub increment: Option<i64>,
    /// `MINVALUE n`.
    pub min_value: Option<i64>,
    /// `MAXVALUE n`.
    pub max_value: Option<i64>,
    /// `CACHE n`.
    pub cache: Option<i64>,
    /// `CYCLE`.
    pub cycle: bool,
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

    /// Combine `plans` into a balanced `LogicalPlan::Union` tree, preserving
    /// left-to-right branch order in O(log N) height.
    pub(crate) fn balanced_union(mut plans: Vec<LogicalPlan>, all: bool) -> LogicalPlan {
        if plans.is_empty() {
            return LogicalPlan::DualScan;
        }
        while plans.len() > 1 {
            let mut next = Vec::with_capacity(plans.len().div_ceil(2));
            let mut iter = plans.into_iter();
            while let Some(left) = iter.next() {
                if let Some(right) = iter.next() {
                    next.push(LogicalPlan::Union {
                        left: Box::new(left),
                        right: Box::new(right),
                        all,
                    });
                } else {
                    next.push(left);
                }
            }
            plans = next;
        }
        plans.pop().unwrap_or(LogicalPlan::DualScan)
    }

    pub fn schema(&self) -> Arc<Schema> {
        self.schema_iterative()
    }

    #[inline(never)]
    fn table_function_schema(
        function_name: &str,
        args: &[LogicalExpr],
        alias: &Option<String>,
        column_alias: &Option<String>,
    ) -> Arc<Schema> {
        let decoded = crate::sql::procedural::srf::decode_column_alias(column_alias);
        let src = alias.clone().unwrap_or_else(|| function_name.to_string());
        if function_name == "__hdb_json_table" || function_name == "json_table" {
            let mut schema = crate::sql::json_sql_std::json_table_schema_from_logical_args(args, alias.as_deref())
                .unwrap_or_else(|_| Schema { columns: vec![] });
            if decoded.with_ordinality {
                crate::sql::procedural::srf::append_ordinality_column(&mut schema, &src);
            }
            return Arc::new(schema);
        }
        if let Some(mut schema) = crate::sql::procedural::srf::show_routine_schema(function_name, alias.as_deref()) {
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
            function_name,
            "json_each" | "json_each_text" | "jsonb_each" | "jsonb_each_text"
        ) {
            let val_type = match function_name {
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
            function_name,
            "generate_series"
                | "unnest"
                | "pg_listening_channels"
                | "jsonb_path_query"
                | "pg_partition_tree"
                | "pg_partition_ancestors"
        ) {
            if let Some(schema) =
                crate::sql::procedural::srf::user_table_function_schema(function_name, alias.as_deref(), &decoded)
            {
                return Arc::new(schema);
            }
        }
        if function_name == "pg_partition_tree" {
            let src = alias.clone();
            let mk = |name: &str, data_type: DataType, nullable: bool| crate::Column {
                name: name.to_string(),
                data_type,
                nullable,
                primary_key: false,
                source_table: src.clone(),
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: Default::default(),
            };
            return Arc::new(Schema {
                columns: vec![
                    mk("relid", DataType::Int4, false),
                    mk("parentrelid", DataType::Int4, true),
                    mk("isleaf", DataType::Boolean, false),
                    mk("level", DataType::Int4, false),
                ],
            });
        }
        if function_name == "pg_partition_ancestors" {
            return Arc::new(Schema {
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
            });
        }
        if function_name == "pg_input_error_info" {
            let mk = |name: &str| crate::Column {
                name: name.to_string(),
                data_type: DataType::Text,
                nullable: true,
                primary_key: false,
                source_table: alias.clone(),
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: Default::default(),
            };
            return Arc::new(Schema {
                columns: vec![mk("message"), mk("detail"), mk("hint"), mk("sql_error_code")],
            });
        }
        let default_col_name = function_name;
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

    #[inline(never)]
    fn show_branches_schema() -> Arc<Schema> {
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

    #[inline(never)]
    fn explain_schema() -> Arc<Schema> {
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

    #[cfg(feature = "ha-tier1")]
    #[inline(never)]
    fn ha_schema(plan: &LogicalPlan) -> Arc<Schema> {
        match plan {
            LogicalPlan::Switchover { .. } | LogicalPlan::SetNodeAlias { .. } => Arc::new(Schema {
                columns: vec![Column::new("result", DataType::Text)],
            }),
            LogicalPlan::SwitchoverCheck { .. } => Arc::new(Schema {
                columns: vec![
                    Column::new("can_proceed", DataType::Boolean),
                    Column::new("target_healthy", DataType::Boolean),
                    Column::new("target_lsn", DataType::Int8),
                    Column::new("primary_lsn", DataType::Int8),
                    Column::new("lag_bytes", DataType::Int8),
                    Column::new("warnings", DataType::Text),
                    Column::new("blockers", DataType::Text),
                ],
            }),
            LogicalPlan::ClusterStatus => Arc::new(Schema {
                columns: vec![
                    Column::new("node_id", DataType::Text),
                    Column::new("role", DataType::Text),
                    Column::new("address", DataType::Text),
                    Column::new("is_healthy", DataType::Boolean),
                    Column::new("lsn", DataType::Int8),
                    Column::new("lag_ms", DataType::Int8),
                    Column::new("priority", DataType::Int4),
                ],
            }),
            LogicalPlan::ShowTopology => Arc::new(Schema {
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
            }),
            _ => Arc::new(Schema { columns: vec![] }),
        }
    }

    #[inline(never)]
    fn build_project_schema(
        input_schema: &Schema,
        exprs: &[LogicalExpr],
        aliases: &[String],
        source_alias: &Option<String>,
    ) -> Arc<Schema> {
        use crate::sql::type_inference::TypeInference;
        let columns = aliases
            .iter()
            .zip(exprs.iter())
            .map(|(alias, expr)| {
                let column = expr.to_column(alias.clone(), input_schema);
                match source_alias {
                    Some(alias) => column.with_source_table(alias.clone()),
                    None => column,
                }
            })
            .collect();
        Arc::new(Schema { columns })
    }

    #[inline(never)]
    fn build_aggregate_schema(
        input_schema: &Schema,
        group_by: &[LogicalExpr],
        aggr_exprs: &[LogicalExpr],
    ) -> Arc<Schema> {
        use crate::sql::type_inference::TypeInference;
        let mut columns = Vec::new();
        for (i, expr) in group_by.iter().enumerate() {
            columns.push(expr.to_column(format!("group_{}", i), input_schema));
        }
        for (i, expr) in aggr_exprs.iter().enumerate() {
            columns.push(expr.to_column(format!("agg_{}", i), input_schema));
        }
        Arc::new(Schema { columns })
    }

    #[inline(never)]
    fn schema_iterative(&self) -> Arc<Schema> {
        enum Step<'a> {
            Visit(&'a LogicalPlan),
            Project {
                exprs: &'a [LogicalExpr],
                aliases: &'a [String],
                source_alias: &'a Option<String>,
            },
            Aggregate {
                group_by: &'a [LogicalExpr],
                aggr_exprs: &'a [LogicalExpr],
            },
            Join,
        }

        let mut work = vec![Step::Visit(self)];
        let mut out: Vec<Arc<Schema>> = Vec::new();

        while let Some(step) = work.pop() {
            match step {
                Step::Visit(mut cur) => loop {
                    match cur {
                        LogicalPlan::Scan { schema, projection, .. }
                        | LogicalPlan::FilteredScan { schema, projection, .. } => {
                            if let Some(indices) = projection {
                                let columns: Vec<_> =
                                    indices.iter().filter_map(|&i| schema.columns.get(i).cloned()).collect();
                                out.push(Arc::new(Schema { columns }));
                            } else {
                                out.push(schema.clone());
                            }
                            break;
                        }
                        LogicalPlan::Filter { input, .. }
                        | LogicalPlan::ViewAsOwner { input, .. }
                        | LogicalPlan::Sort { input, .. }
                        | LogicalPlan::Limit { input, .. }
                        | LogicalPlan::LockRows { input, .. } => {
                            cur = input;
                        }
                        LogicalPlan::Union { left, .. }
                        | LogicalPlan::Intersect { left, .. }
                        | LogicalPlan::Except { left, .. } => {
                            cur = left;
                        }
                        LogicalPlan::With { query, .. } => {
                            cur = query;
                        }
                        LogicalPlan::Project {
                            input,
                            exprs,
                            aliases,
                            source_alias,
                            ..
                        } => {
                            work.push(Step::Project {
                                exprs,
                                aliases,
                                source_alias,
                            });
                            cur = input;
                        }
                        LogicalPlan::Aggregate {
                            input,
                            group_by,
                            aggr_exprs,
                            ..
                        } => {
                            work.push(Step::Aggregate { group_by, aggr_exprs });
                            cur = input;
                        }
                        LogicalPlan::Join { left, right, .. } => {
                            work.push(Step::Join);
                            work.push(Step::Visit(right));
                            cur = left;
                        }
                        LogicalPlan::TableFunction {
                            function_name,
                            args,
                            alias,
                            column_alias,
                        } => {
                            out.push(Self::table_function_schema(function_name, args, alias, column_alias));
                            break;
                        }
                        LogicalPlan::ShowBranches => {
                            out.push(Self::show_branches_schema());
                            break;
                        }
                        LogicalPlan::Explain { .. } => {
                            out.push(Self::explain_schema());
                            break;
                        }
                        LogicalPlan::Call { name, .. } => {
                            out.push(Arc::new(crate::sql::procedural::srf::procedure_out_schema(name)));
                            break;
                        }
                        #[cfg(feature = "ha-tier1")]
                        LogicalPlan::Switchover { .. }
                        | LogicalPlan::SwitchoverCheck { .. }
                        | LogicalPlan::ClusterStatus
                        | LogicalPlan::SetNodeAlias { .. }
                        | LogicalPlan::ShowTopology => {
                            out.push(Self::ha_schema(cur));
                            break;
                        }
                        _ => {
                            out.push(Arc::new(Schema { columns: vec![] }));
                            break;
                        }
                    }
                },
                Step::Project {
                    exprs,
                    aliases,
                    source_alias,
                } => {
                    if let Some(input_schema) = out.pop() {
                        out.push(Self::build_project_schema(&input_schema, exprs, aliases, source_alias));
                    }
                }
                Step::Aggregate { group_by, aggr_exprs } => {
                    if let Some(input_schema) = out.pop() {
                        out.push(Self::build_aggregate_schema(&input_schema, group_by, aggr_exprs));
                    }
                }
                Step::Join => {
                    if let (Some(right_schema), Some(left_schema)) = (out.pop(), out.pop()) {
                        let mut columns =
                            Vec::with_capacity(left_schema.columns.len() + right_schema.columns.len());
                        columns.extend(left_schema.columns.iter().cloned());
                        columns.extend(right_schema.columns.iter().cloned());
                        out.push(Arc::new(Schema { columns }));
                    }
                }
            }
        }

        out.pop().unwrap_or_else(|| Arc::new(Schema { columns: vec![] }))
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

fn push_as_of_expr(as_of: AsOfClause, expr_stack: &mut Vec<LogicalExpr>) {
    let mut stack = vec![as_of];
    while let Some(clause) = stack.pop() {
        match clause {
            AsOfClause::TimestampExpr(e) => expr_stack.push(*e),
            AsOfClause::VersionsBetween { start, end } => {
                stack.push(*start);
                stack.push(*end);
            }
            _ => {}
        }
    }
}

fn drain_logical_work(mut plan_stack: Vec<LogicalPlan>, mut expr_stack: Vec<LogicalExpr>) {
    while !plan_stack.is_empty() || !expr_stack.is_empty() {
        while let Some(mut node) = plan_stack.pop() {
            match &mut node {
                LogicalPlan::Scan { as_of, .. } => {
                    if let Some(a) = as_of.take() {
                        push_as_of_expr(a, &mut expr_stack);
                    }
                }
                LogicalPlan::CreateBranch { as_of, .. } => {
                    if let AsOfClause::TimestampExpr(e) = as_of {
                        expr_stack.push(std::mem::replace(e, LogicalExpr::DefaultValue));
                    }
                }
                LogicalPlan::DropTable { .. }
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
                LogicalPlan::FilteredScan { predicate, as_of, .. } => {
                    if let Some(p) = predicate.take() {
                        expr_stack.push(p);
                    }
                    if let Some(a) = as_of.take() {
                        push_as_of_expr(a, &mut expr_stack);
                    }
                }
                LogicalPlan::Filter { input, predicate } => {
                    plan_stack.push(std::mem::replace(input.as_mut(), LogicalPlan::Noop));
                    expr_stack.push(std::mem::replace(predicate, LogicalExpr::DefaultValue));
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    distinct_on,
                    ..
                } => {
                    plan_stack.push(std::mem::replace(input.as_mut(), LogicalPlan::Noop));
                    expr_stack.append(exprs);
                    if let Some(don) = distinct_on.take() {
                        expr_stack.extend(don);
                    }
                }
                LogicalPlan::Aggregate {
                    input,
                    group_by,
                    aggr_exprs,
                    having,
                } => {
                    plan_stack.push(std::mem::replace(input.as_mut(), LogicalPlan::Noop));
                    expr_stack.append(group_by);
                    expr_stack.append(aggr_exprs);
                    if let Some(h) = having.take() {
                        expr_stack.push(h);
                    }
                }
                LogicalPlan::Join { left, right, on, .. } => {
                    plan_stack.push(std::mem::replace(left.as_mut(), LogicalPlan::Noop));
                    plan_stack.push(std::mem::replace(right.as_mut(), LogicalPlan::Noop));
                    if let Some(e) = on.take() {
                        expr_stack.push(e);
                    }
                }
                LogicalPlan::Sort { input, exprs, .. } => {
                    plan_stack.push(std::mem::replace(input.as_mut(), LogicalPlan::Noop));
                    expr_stack.append(exprs);
                }
                LogicalPlan::Limit { input, .. } => {
                    plan_stack.push(std::mem::replace(input.as_mut(), LogicalPlan::Noop));
                }
                LogicalPlan::Union { left, right, .. }
                | LogicalPlan::Intersect { left, right, .. }
                | LogicalPlan::Except { left, right, .. } => {
                    plan_stack.push(std::mem::replace(left.as_mut(), LogicalPlan::Noop));
                    plan_stack.push(std::mem::replace(right.as_mut(), LogicalPlan::Noop));
                }
                LogicalPlan::Insert {
                    values,
                    returning,
                    on_conflict,
                    ..
                } => {
                    for row in values.drain(..) {
                        expr_stack.extend(row);
                    }
                    push_returning_exprs(returning.take(), &mut expr_stack);
                    push_on_conflict_exprs(on_conflict.take(), &mut expr_stack);
                }
                LogicalPlan::InsertSelect {
                    source,
                    returning,
                    on_conflict,
                    ..
                } => {
                    plan_stack.push(std::mem::replace(source.as_mut(), LogicalPlan::Noop));
                    push_returning_exprs(returning.take(), &mut expr_stack);
                    push_on_conflict_exprs(on_conflict.take(), &mut expr_stack);
                }
                LogicalPlan::CreateTable {
                    columns, constraints, ..
                } => {
                    for col in columns.drain(..) {
                        if let Some(def) = col.default {
                            expr_stack.push(def);
                        }
                    }
                    for c in constraints.drain(..) {
                        if let TableConstraint::Check { expression, .. } = c {
                            expr_stack.push(expression);
                        }
                    }
                }
                LogicalPlan::DropMulti { drops } => {
                    plan_stack.append(drops);
                }
                LogicalPlan::Update {
                    assignments,
                    selection,
                    returning,
                    ..
                } => {
                    for (_, expr) in assignments.drain(..) {
                        expr_stack.push(expr);
                    }
                    if let Some(sel) = selection.take() {
                        expr_stack.push(sel);
                    }
                    push_returning_exprs(returning.take(), &mut expr_stack);
                }
                LogicalPlan::Delete {
                    selection, returning, ..
                } => {
                    if let Some(sel) = selection.take() {
                        expr_stack.push(sel);
                    }
                    push_returning_exprs(returning.take(), &mut expr_stack);
                }
                LogicalPlan::AlterTableAddColumn { column_def, .. } => {
                    if let Some(def) = column_def.default.take() {
                        expr_stack.push(def);
                    }
                }
                LogicalPlan::AlterTableMulti { operations } => {
                    plan_stack.append(operations);
                }
                LogicalPlan::CreateMaterializedView { query, .. } => {
                    plan_stack.push(std::mem::replace(query.as_mut(), LogicalPlan::Noop));
                }
                LogicalPlan::SystemView { args, .. } | LogicalPlan::TableFunction { args, .. } => {
                    expr_stack.append(args);
                }
                LogicalPlan::With { ctes, query, .. } => {
                    for (_, cte_plan, _) in ctes.drain(..) {
                        plan_stack.push(*cte_plan);
                    }
                    plan_stack.push(std::mem::replace(query.as_mut(), LogicalPlan::Noop));
                }
                LogicalPlan::CreateTrigger {
                    when_condition, body, ..
                } => {
                    if let Some(w) = when_condition.take() {
                        expr_stack.push(*w);
                    }
                    plan_stack.append(body);
                }
                LogicalPlan::Explain { input, .. } => {
                    plan_stack.push(std::mem::replace(input.as_mut(), LogicalPlan::Noop));
                }
                LogicalPlan::Prepare { statement, .. } => {
                    plan_stack.push(std::mem::replace(statement.as_mut(), LogicalPlan::Noop));
                }
                LogicalPlan::Execute { parameters, .. } => {
                    expr_stack.append(parameters);
                }
                LogicalPlan::CreateFunction { params, .. } | LogicalPlan::CreateProcedure { params, .. } => {
                    for param in params.drain(..) {
                        if let Some(def) = param.default {
                            expr_stack.push(def);
                        }
                    }
                }
                LogicalPlan::Call { args, .. } => {
                    expr_stack.append(args);
                }
                LogicalPlan::CreateTableAs { query, .. } => {
                    plan_stack.push(std::mem::replace(query.as_mut(), LogicalPlan::Noop));
                }
                LogicalPlan::AlterTableAddCheck { expression, .. } => {
                    expr_stack.push(std::mem::replace(expression, LogicalExpr::DefaultValue));
                }
                LogicalPlan::ViewAsOwner { input, .. } => {
                    plan_stack.push(std::mem::replace(input.as_mut(), LogicalPlan::Noop));
                }
                LogicalPlan::AlterTableAlterColumn { action, .. } => match action {
                    AlterColumnAction::SetDefault(e) => {
                        expr_stack.push(std::mem::replace(e, LogicalExpr::DefaultValue));
                    }
                    AlterColumnAction::SetDataType { using: Some(e), .. } => {
                        expr_stack.push(std::mem::replace(e, LogicalExpr::DefaultValue));
                    }
                    AlterColumnAction::DropDefault
                    | AlterColumnAction::SetDataType { using: None, .. }
                    | AlterColumnAction::AddIdentity(_)
                    | AlterColumnAction::DropIdentity { .. }
                    | AlterColumnAction::SetStatistics(_) => {}
                },
                LogicalPlan::LockRows { input, .. } => {
                    plan_stack.push(std::mem::replace(input.as_mut(), LogicalPlan::Noop));
                }
                LogicalPlan::CopyFile { query, .. } => {
                    if let Some(q) = query.take() {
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

impl LogicalPlan {
    #[inline]
    pub(crate) fn take(&mut self) -> Self {
        std::mem::replace(self, Self::DualScan)
    }

    #[inline]
    fn is_fieldless_leaf(&self) -> bool {
        #[cfg(feature = "ha-tier1")]
        if matches!(self, Self::ClusterStatus | Self::ShowTopology) {
            return true;
        }
        matches!(
            self,
            Self::DualScan
                | Self::Noop
                | Self::StartTransaction
                | Self::Commit
                | Self::Rollback
                | Self::ShowBranches
        )
    }
}

impl Drop for LogicalPlan {
    fn drop(&mut self) {
        if self.is_fieldless_leaf() {
            return;
        }

        #[inline]
        fn take_boxed_plan(b: &mut Box<LogicalPlan>, plan_stack: &mut Vec<LogicalPlan>) {
            if !matches!(&**b, LogicalPlan::DualScan) {
                plan_stack.push(std::mem::replace(&mut **b, LogicalPlan::DualScan));
            }
        }

        #[inline]
        fn push_expr_slot(slot: &mut LogicalExpr, expr_stack: &mut Vec<LogicalExpr>) {
            if !matches!(slot, LogicalExpr::DefaultValue) {
                expr_stack.push(std::mem::replace(slot, LogicalExpr::DefaultValue));
            }
        }

        fn drain_exprs(expr_stack: &mut Vec<LogicalExpr>, plan_stack: &mut Vec<LogicalPlan>) {
            while let Some(expr) = expr_stack.pop() {
                match expr {
                    LogicalExpr::BinaryExpr { left, right, .. } => {
                        expr_stack.push(*right);
                        expr_stack.push(*left);
                    }
                    LogicalExpr::UnaryExpr { expr, .. }
                    | LogicalExpr::Cast { expr, .. }
                    | LogicalExpr::IsNull { expr, .. }
                    | LogicalExpr::InSet { expr, .. } => {
                        expr_stack.push(*expr);
                    }
                    LogicalExpr::AggregateFunction { args, .. }
                    | LogicalExpr::ScalarFunction { args, .. } => {
                        expr_stack.extend(args);
                    }
                    LogicalExpr::Tuple { items } => {
                        expr_stack.extend(items);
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
                    LogicalExpr::Between {
                        expr, low, high, ..
                    } => {
                        expr_stack.push(*expr);
                        expr_stack.push(*low);
                        expr_stack.push(*high);
                    }
                    LogicalExpr::InList { expr, list, .. } => {
                        expr_stack.push(*expr);
                        expr_stack.extend(list);
                    }
                    LogicalExpr::ArraySubscript { array, index } => {
                        expr_stack.push(*array);
                        expr_stack.push(*index);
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
                    LogicalExpr::ScalarSubquery { subquery }
                    | LogicalExpr::Exists { subquery, .. } => {
                        if !matches!(&*subquery, LogicalPlan::DualScan) {
                            plan_stack.push(*subquery);
                        }
                    }
                    LogicalExpr::InSubquery { expr, subquery, .. } => {
                        expr_stack.push(*expr);
                        if !matches!(&*subquery, LogicalPlan::DualScan) {
                            plan_stack.push(*subquery);
                        }
                    }
                    LogicalExpr::Column { .. }
                    | LogicalExpr::Literal(_)
                    | LogicalExpr::DefaultValue
                    | LogicalExpr::Wildcard
                    | LogicalExpr::Parameter { .. }
                    | LogicalExpr::NewRow { .. }
                    | LogicalExpr::OldRow { .. }
                    | LogicalExpr::BoundColumn { .. } => {}
                }
            }
        }

        fn drain_as_of_val(clause: AsOfClause, expr_stack: &mut Vec<LogicalExpr>) {
            let mut stack = vec![clause];
            while let Some(c) = stack.pop() {
                match c {
                    AsOfClause::TimestampExpr(e) => expr_stack.push(*e),
                    AsOfClause::VersionsBetween { start, end } => {
                        stack.push(*end);
                        stack.push(*start);
                    }
                    AsOfClause::Now
                    | AsOfClause::Timestamp(_)
                    | AsOfClause::Transaction(_)
                    | AsOfClause::Scn(_)
                    | AsOfClause::Commit(_) => {}
                }
            }
        }

        fn drain_as_of(as_of: &mut Option<AsOfClause>, expr_stack: &mut Vec<LogicalExpr>) {
            if let Some(a) = as_of.take() {
                drain_as_of_val(a, expr_stack);
            }
        }

        fn drain_returning(
            ret: &mut Option<Vec<ReturningItem>>,
            expr_stack: &mut Vec<LogicalExpr>,
        ) {
            if let Some(items) = ret.as_mut() {
                for item in items.drain(..) {
                    if let ReturningItem::Expression { expr, .. } = item {
                        expr_stack.push(expr);
                    }
                }
            }
        }

        fn drain_on_conflict(
            oc: &mut Option<OnConflictAction>,
            expr_stack: &mut Vec<LogicalExpr>,
        ) {
            if let Some(OnConflictAction::DoUpdate {
                assignments,
                selection,
                ..
            }) = oc.as_mut()
            {
                for (_, e) in assignments.drain(..) {
                    expr_stack.push(e);
                }
                if let Some(sel) = selection.take() {
                    expr_stack.push(sel);
                }
            }
        }

        fn drain_node_children(
            node: &mut LogicalPlan,
            plan_stack: &mut Vec<LogicalPlan>,
            expr_stack: &mut Vec<LogicalExpr>,
        ) {
            match node {
                LogicalPlan::Scan { as_of, .. } => {
                    drain_as_of(as_of, expr_stack);
                }
                LogicalPlan::FilteredScan {
                    predicate, as_of, ..
                } => {
                    if let Some(p) = predicate.take() {
                        expr_stack.push(p);
                    }
                    drain_as_of(as_of, expr_stack);
                }
                LogicalPlan::Filter { input, predicate } => {
                    take_boxed_plan(input, plan_stack);
                    push_expr_slot(predicate, expr_stack);
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    distinct_on,
                    ..
                } => {
                    take_boxed_plan(input, plan_stack);
                    expr_stack.append(exprs);
                    if let Some(d) = distinct_on.take() {
                        expr_stack.extend(d);
                    }
                }
                LogicalPlan::Aggregate {
                    input,
                    group_by,
                    aggr_exprs,
                    having,
                } => {
                    take_boxed_plan(input, plan_stack);
                    expr_stack.append(group_by);
                    expr_stack.append(aggr_exprs);
                    if let Some(h) = having.take() {
                        expr_stack.push(h);
                    }
                }
                LogicalPlan::Join {
                    left, right, on, ..
                } => {
                    take_boxed_plan(right, plan_stack);
                    take_boxed_plan(left, plan_stack);
                    if let Some(o) = on.take() {
                        expr_stack.push(o);
                    }
                }
                LogicalPlan::Sort { input, exprs, .. } => {
                    take_boxed_plan(input, plan_stack);
                    expr_stack.append(exprs);
                }
                LogicalPlan::Limit { input, .. }
                | LogicalPlan::Explain { input, .. }
                | LogicalPlan::ViewAsOwner { input, .. }
                | LogicalPlan::LockRows { input, .. } => {
                    take_boxed_plan(input, plan_stack);
                }
                LogicalPlan::Union { left, right, .. }
                | LogicalPlan::Intersect { left, right, .. }
                | LogicalPlan::Except { left, right, .. } => {
                    take_boxed_plan(right, plan_stack);
                    take_boxed_plan(left, plan_stack);
                }
                LogicalPlan::Insert {
                    values,
                    returning,
                    on_conflict,
                    ..
                } => {
                    for row in values.drain(..) {
                        expr_stack.extend(row);
                    }
                    drain_returning(returning, expr_stack);
                    drain_on_conflict(on_conflict, expr_stack);
                }
                LogicalPlan::InsertSelect {
                    source,
                    returning,
                    on_conflict,
                    ..
                } => {
                    take_boxed_plan(source, plan_stack);
                    drain_returning(returning, expr_stack);
                    drain_on_conflict(on_conflict, expr_stack);
                }
                LogicalPlan::CreateTable {
                    columns,
                    constraints,
                    ..
                } => {
                    for col in columns.iter_mut() {
                        if let Some(d) = col.default.take() {
                            expr_stack.push(d);
                        }
                    }
                    for c in constraints.drain(..) {
                        if let TableConstraint::Check { expression, .. } = c {
                            expr_stack.push(expression);
                        }
                    }
                }
                LogicalPlan::DropMulti { drops } => {
                    plan_stack.append(drops);
                }
                LogicalPlan::Update {
                    assignments,
                    selection,
                    returning,
                    ..
                } => {
                    for (_, e) in assignments.drain(..) {
                        expr_stack.push(e);
                    }
                    if let Some(s) = selection.take() {
                        expr_stack.push(s);
                    }
                    drain_returning(returning, expr_stack);
                }
                LogicalPlan::Delete {
                    selection,
                    returning,
                    ..
                } => {
                    if let Some(s) = selection.take() {
                        expr_stack.push(s);
                    }
                    drain_returning(returning, expr_stack);
                }
                LogicalPlan::AlterTableAddColumn { column_def, .. } => {
                    if let Some(d) = column_def.default.take() {
                        expr_stack.push(d);
                    }
                }
                LogicalPlan::AlterTableMulti { operations, .. } => {
                    plan_stack.append(operations);
                }
                LogicalPlan::CreateMaterializedView { query, .. }
                | LogicalPlan::CreateTableAs { query, .. } => {
                    take_boxed_plan(query, plan_stack);
                }
                LogicalPlan::SystemView { args, .. }
                | LogicalPlan::TableFunction { args, .. }
                | LogicalPlan::Execute {
                    parameters: args, ..
                }
                | LogicalPlan::Call { args, .. } => {
                    expr_stack.append(args);
                }
                LogicalPlan::With { ctes, query, .. } => {
                    take_boxed_plan(query, plan_stack);
                    for (_, cte_plan, _) in ctes.drain(..) {
                        if !matches!(&*cte_plan, LogicalPlan::DualScan) {
                            plan_stack.push(*cte_plan);
                        }
                    }
                }
                LogicalPlan::CreateTrigger {
                    when_condition,
                    body,
                    ..
                } => {
                    if let Some(w) = when_condition.take() {
                        expr_stack.push(*w);
                    }
                    plan_stack.append(body);
                }
                LogicalPlan::Prepare { statement, .. } => {
                    take_boxed_plan(statement, plan_stack);
                }
                LogicalPlan::CreateFunction { params, .. }
                | LogicalPlan::CreateProcedure { params, .. } => {
                    for p in params.iter_mut() {
                        if let Some(d) = p.default.take() {
                            expr_stack.push(d);
                        }
                    }
                }
                LogicalPlan::AlterTableAddCheck { expression, .. } => {
                    push_expr_slot(expression, expr_stack);
                }
                LogicalPlan::AlterTableAlterColumn { action, .. } => match action {
                    AlterColumnAction::SetDefault(e) => push_expr_slot(e, expr_stack),
                    AlterColumnAction::SetDataType { using: Some(e), .. } => {
                        push_expr_slot(e, expr_stack);
                    }
                    _ => {}
                },
                LogicalPlan::CopyFile { query, .. } => {
                    if let Some(q) = query.take() {
                        if !matches!(&*q, LogicalPlan::DualScan) {
                            plan_stack.push(*q);
                        }
                    }
                }
                LogicalPlan::DropTable { .. }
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
                LogicalPlan::CreateBranch { as_of, .. } => {
                    drain_as_of_val(std::mem::replace(as_of, AsOfClause::Now), expr_stack);
                }
                #[cfg(feature = "ha-tier1")]
                LogicalPlan::Switchover { .. }
                | LogicalPlan::SwitchoverCheck { .. }
                | LogicalPlan::ClusterStatus
                | LogicalPlan::SetNodeAlias { .. }
                | LogicalPlan::ShowTopology => {}
            }
        }

        let mut plan_stack: Vec<LogicalPlan> = Vec::new();
        let mut expr_stack: Vec<LogicalExpr> = Vec::new();
        drain_node_children(self, &mut plan_stack, &mut expr_stack);
        drain_exprs(&mut expr_stack, &mut plan_stack);
        if plan_stack.is_empty() {
            return;
        }
        while let Some(mut node) = plan_stack.pop() {
            drain_node_children(&mut node, &mut plan_stack, &mut expr_stack);
            drain_exprs(&mut expr_stack, &mut plan_stack);
        }
    }
}

impl Clone for LogicalPlan {
    fn clone(&self) -> Self {
        enum CloneShell<'a> {
            Filter(&'a LogicalExpr),
            Project {
                exprs: &'a [LogicalExpr],
                aliases: &'a [String],
                distinct: bool,
                distinct_on: &'a Option<Vec<LogicalExpr>>,
                source_alias: &'a Option<String>,
            },
            Aggregate {
                group_by: &'a [LogicalExpr],
                aggr_exprs: &'a [LogicalExpr],
                having: &'a Option<LogicalExpr>,
            },
            Join {
                join_type: JoinType,
                on: &'a Option<LogicalExpr>,
                lateral: bool,
            },
            Sort {
                exprs: &'a [LogicalExpr],
                asc: &'a [bool],
            },
            Limit {
                limit: usize,
                offset: usize,
                limit_param: Option<usize>,
                offset_param: Option<usize>,
            },
            LockRows {
                tables: &'a [String],
                mode: crate::storage::row_locks::RowLockMode,
                wait_policy: crate::storage::row_locks::RowLockWaitPolicy,
            },
            Union {
                all: bool,
            },
            Intersect {
                all: bool,
            },
            Except {
                all: bool,
            },
            InsertSelect {
                table_name: &'a str,
                columns: &'a Option<Vec<String>>,
                returning: &'a Option<Vec<ReturningItem>>,
                on_conflict: &'a Option<OnConflictAction>,
            },
            CreateTableAs {
                name: &'a str,
                column_names: &'a [String],
                if_not_exists: bool,
                with_data: bool,
            },
            ViewAsOwner {
                view: &'a str,
                owner: &'a Option<String>,
            },
            Explain {
                options: &'a ExplainOptions,
            },
            With {
                cte_meta: Vec<(&'a str, &'a Option<Vec<String>>)>,
                recursive: bool,
            },
        }
        enum Task<'a> {
            Visit(&'a LogicalPlan),
            Build(CloneShell<'a>),
        }

        let mut stack = vec![Task::Visit(self)];
        let mut out: Vec<LogicalPlan> = Vec::new();
        while let Some(task) = stack.pop() {
            match task {
                Task::Visit(node) => match node {
                    LogicalPlan::Filter { input, predicate } => {
                        stack.push(Task::Build(CloneShell::Filter(predicate)));
                        stack.push(Task::Visit(input));
                    }
                    LogicalPlan::Project {
                        input,
                        exprs,
                        aliases,
                        distinct,
                        distinct_on,
                        source_alias,
                    } => {
                        stack.push(Task::Build(CloneShell::Project {
                            exprs,
                            aliases,
                            distinct: *distinct,
                            distinct_on,
                            source_alias,
                        }));
                        stack.push(Task::Visit(input));
                    }
                    LogicalPlan::Aggregate {
                        input,
                        group_by,
                        aggr_exprs,
                        having,
                    } => {
                        stack.push(Task::Build(CloneShell::Aggregate {
                            group_by,
                            aggr_exprs,
                            having,
                        }));
                        stack.push(Task::Visit(input));
                    }
                    LogicalPlan::Join {
                        left,
                        right,
                        join_type,
                        on,
                        lateral,
                    } => {
                        stack.push(Task::Build(CloneShell::Join {
                            join_type: *join_type,
                            on,
                            lateral: *lateral,
                        }));
                        stack.push(Task::Visit(right));
                        stack.push(Task::Visit(left));
                    }
                    LogicalPlan::Sort { input, exprs, asc } => {
                        stack.push(Task::Build(CloneShell::Sort { exprs, asc }));
                        stack.push(Task::Visit(input));
                    }
                    LogicalPlan::Limit {
                        input,
                        limit,
                        offset,
                        limit_param,
                        offset_param,
                    } => {
                        stack.push(Task::Build(CloneShell::Limit {
                            limit: *limit,
                            offset: *offset,
                            limit_param: *limit_param,
                            offset_param: *offset_param,
                        }));
                        stack.push(Task::Visit(input));
                    }
                    LogicalPlan::LockRows {
                        input,
                        tables,
                        mode,
                        wait_policy,
                    } => {
                        stack.push(Task::Build(CloneShell::LockRows {
                            tables,
                            mode: *mode,
                            wait_policy: *wait_policy,
                        }));
                        stack.push(Task::Visit(input));
                    }
                    LogicalPlan::Union { left, right, all } => {
                        stack.push(Task::Build(CloneShell::Union { all: *all }));
                        stack.push(Task::Visit(right));
                        stack.push(Task::Visit(left));
                    }
                    LogicalPlan::Intersect { left, right, all } => {
                        stack.push(Task::Build(CloneShell::Intersect { all: *all }));
                        stack.push(Task::Visit(right));
                        stack.push(Task::Visit(left));
                    }
                    LogicalPlan::Except { left, right, all } => {
                        stack.push(Task::Build(CloneShell::Except { all: *all }));
                        stack.push(Task::Visit(right));
                        stack.push(Task::Visit(left));
                    }
                    LogicalPlan::InsertSelect {
                        table_name,
                        columns,
                        source,
                        returning,
                        on_conflict,
                    } => {
                        stack.push(Task::Build(CloneShell::InsertSelect {
                            table_name,
                            columns,
                            returning,
                            on_conflict,
                        }));
                        stack.push(Task::Visit(source));
                    }
                    LogicalPlan::CreateTableAs {
                        name,
                        column_names,
                        if_not_exists,
                        query,
                        with_data,
                    } => {
                        stack.push(Task::Build(CloneShell::CreateTableAs {
                            name,
                            column_names,
                            if_not_exists: *if_not_exists,
                            with_data: *with_data,
                        }));
                        stack.push(Task::Visit(query));
                    }
                    LogicalPlan::ViewAsOwner { input, view, owner } => {
                        stack.push(Task::Build(CloneShell::ViewAsOwner { view, owner }));
                        stack.push(Task::Visit(input));
                    }
                    LogicalPlan::Explain { input, options } => {
                        stack.push(Task::Build(CloneShell::Explain { options }));
                        stack.push(Task::Visit(input));
                    }
                    LogicalPlan::With { ctes, query, recursive } => {
                        let cte_meta = ctes
                            .iter()
                            .map(|(n, _, cols)| (n.as_str(), cols))
                            .collect::<Vec<_>>();
                        stack.push(Task::Build(CloneShell::With {
                            cte_meta,
                            recursive: *recursive,
                        }));
                        stack.push(Task::Visit(query));
                        for (_, cte_plan, _) in ctes.iter().rev() {
                            stack.push(Task::Visit(cte_plan));
                        }
                    }
                    other => out.push(Self::clone_non_spine(other)),
                },
                Task::Build(shell) => {
                    let built = match shell {
                        CloneShell::Filter(predicate) => LogicalPlan::Filter {
                            input: Box::new(out.pop().unwrap_or(LogicalPlan::DualScan)),
                            predicate: predicate.clone(),
                        },
                        CloneShell::Project {
                            exprs,
                            aliases,
                            distinct,
                            distinct_on,
                            source_alias,
                        } => LogicalPlan::Project {
                            input: Box::new(out.pop().unwrap_or(LogicalPlan::DualScan)),
                            exprs: exprs.to_vec(),
                            aliases: aliases.to_vec(),
                            distinct,
                            distinct_on: distinct_on.clone(),
                            source_alias: source_alias.clone(),
                        },
                        CloneShell::Aggregate {
                            group_by,
                            aggr_exprs,
                            having,
                        } => LogicalPlan::Aggregate {
                            input: Box::new(out.pop().unwrap_or(LogicalPlan::DualScan)),
                            group_by: group_by.to_vec(),
                            aggr_exprs: aggr_exprs.to_vec(),
                            having: having.clone(),
                        },
                        CloneShell::Join {
                            join_type,
                            on,
                            lateral,
                        } => {
                            let right = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                            let left = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                            LogicalPlan::Join {
                                left,
                                right,
                                join_type,
                                on: on.clone(),
                                lateral,
                            }
                        }
                        CloneShell::Sort { exprs, asc } => LogicalPlan::Sort {
                            input: Box::new(out.pop().unwrap_or(LogicalPlan::DualScan)),
                            exprs: exprs.to_vec(),
                            asc: asc.to_vec(),
                        },
                        CloneShell::Limit {
                            limit,
                            offset,
                            limit_param,
                            offset_param,
                        } => LogicalPlan::Limit {
                            input: Box::new(out.pop().unwrap_or(LogicalPlan::DualScan)),
                            limit,
                            offset,
                            limit_param,
                            offset_param,
                        },
                        CloneShell::LockRows {
                            tables,
                            mode,
                            wait_policy,
                        } => LogicalPlan::LockRows {
                            input: Box::new(out.pop().unwrap_or(LogicalPlan::DualScan)),
                            tables: tables.to_vec(),
                            mode,
                            wait_policy,
                        },
                        CloneShell::Union { all } => {
                            let right = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                            let left = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                            LogicalPlan::Union { left, right, all }
                        }
                        CloneShell::Intersect { all } => {
                            let right = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                            let left = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                            LogicalPlan::Intersect { left, right, all }
                        }
                        CloneShell::Except { all } => {
                            let right = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                            let left = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                            LogicalPlan::Except { left, right, all }
                        }
                        CloneShell::InsertSelect {
                            table_name,
                            columns,
                            returning,
                            on_conflict,
                        } => LogicalPlan::InsertSelect {
                            table_name: table_name.to_string(),
                            columns: columns.clone(),
                            source: Box::new(out.pop().unwrap_or(LogicalPlan::DualScan)),
                            returning: returning.clone(),
                            on_conflict: on_conflict.clone(),
                        },
                        CloneShell::CreateTableAs {
                            name,
                            column_names,
                            if_not_exists,
                            with_data,
                        } => LogicalPlan::CreateTableAs {
                            name: name.to_string(),
                            column_names: column_names.to_vec(),
                            if_not_exists,
                            query: Box::new(out.pop().unwrap_or(LogicalPlan::DualScan)),
                            with_data,
                        },
                        CloneShell::ViewAsOwner { view, owner } => LogicalPlan::ViewAsOwner {
                            input: Box::new(out.pop().unwrap_or(LogicalPlan::DualScan)),
                            view: view.to_string(),
                            owner: owner.clone(),
                        },
                        CloneShell::Explain { options } => LogicalPlan::Explain {
                            input: Box::new(out.pop().unwrap_or(LogicalPlan::DualScan)),
                            options: options.clone(),
                        },
                        CloneShell::With { cte_meta, recursive } => {
                            let query = Box::new(out.pop().unwrap_or(LogicalPlan::DualScan));
                            let start = out.len().saturating_sub(cte_meta.len());
                            let cte_plans: Vec<_> = out.drain(start..).collect();
                            let ctes = cte_meta
                                .into_iter()
                                .zip(cte_plans)
                                .map(|((name, cols), p)| (name.to_string(), Box::new(p), cols.clone()))
                                .collect();
                            LogicalPlan::With {
                                ctes,
                                query,
                                recursive,
                            }
                        }
                    };
                    out.push(built);
                }
            }
        }
        out.pop().unwrap_or(LogicalPlan::DualScan)
    }
}

impl LogicalPlan {
    #[inline(never)]
    fn clone_non_spine(&self) -> Self {
        match self {
            Self::Scan {
                table_name,
                alias,
                schema,
                projection,
                as_of,
            } => Self::Scan {
                table_name: table_name.clone(),
                alias: alias.clone(),
                schema: schema.clone(),
                projection: projection.clone(),
                as_of: as_of.clone(),
            },
            Self::FilteredScan {
                table_name,
                alias,
                schema,
                projection,
                predicate,
                as_of,
            } => Self::FilteredScan {
                table_name: table_name.clone(),
                alias: alias.clone(),
                schema: schema.clone(),
                projection: projection.clone(),
                predicate: predicate.clone(),
                as_of: as_of.clone(),
            },
            Self::Insert {
                table_name,
                columns,
                values,
                returning,
                on_conflict,
            } => Self::Insert {
                table_name: table_name.clone(),
                columns: columns.clone(),
                values: values.clone(),
                returning: returning.clone(),
                on_conflict: on_conflict.clone(),
            },
            Self::CreateTable {
                name,
                columns,
                if_not_exists,
                constraints,
            } => Self::CreateTable {
                name: name.clone(),
                columns: columns.clone(),
                if_not_exists: *if_not_exists,
                constraints: constraints.clone(),
            },
            Self::DropTable { name, if_exists } => Self::DropTable {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::DropMulti { drops } => Self::DropMulti { drops: drops.clone() },
            Self::Truncate { table_name } => Self::Truncate {
                table_name: table_name.clone(),
            },
            Self::Update {
                table_name,
                assignments,
                selection,
                returning,
                only,
            } => Self::Update {
                table_name: table_name.clone(),
                assignments: assignments.clone(),
                selection: selection.clone(),
                returning: returning.clone(),
                only: *only,
            },
            Self::Delete {
                table_name,
                selection,
                returning,
                only,
            } => Self::Delete {
                table_name: table_name.clone(),
                selection: selection.clone(),
                returning: returning.clone(),
                only: *only,
            },
            Self::CreateIndex {
                name,
                table_name,
                column_name,
                index_type,
                options,
                if_not_exists,
            } => Self::CreateIndex {
                name: name.clone(),
                table_name: table_name.clone(),
                column_name: column_name.clone(),
                index_type: index_type.clone(),
                options: options.clone(),
                if_not_exists: *if_not_exists,
            },
            Self::CreateSequence {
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
            } => Self::CreateSequence {
                name: name.clone(),
                if_not_exists: *if_not_exists,
                data_type: data_type.clone(),
                start_value: *start_value,
                increment_by: *increment_by,
                min_value: *min_value,
                no_minvalue: *no_minvalue,
                max_value: *max_value,
                no_maxvalue: *no_maxvalue,
                cache: *cache,
                cycle: *cycle,
                owned_by: owned_by.clone(),
            },
            Self::AlterSequence(a) => Self::AlterSequence(a.clone()),
            Self::DropSequence { name, if_exists } => Self::DropSequence {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::CreateEnumType { name, labels } => Self::CreateEnumType {
                name: name.clone(),
                labels: labels.clone(),
            },
            Self::DropEnumType { name, if_exists } => Self::DropEnumType {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::PgUtilityDdl(p) => Self::PgUtilityDdl(p.clone()),
            Self::CreateSchema { name, if_not_exists } => Self::CreateSchema {
                name: name.clone(),
                if_not_exists: *if_not_exists,
            },
            Self::DropSchema {
                names,
                if_exists,
                cascade,
            } => Self::DropSchema {
                names: names.clone(),
                if_exists: *if_exists,
                cascade: *cascade,
            },
            Self::CreateExtension { name, if_not_exists } => Self::CreateExtension {
                name: name.clone(),
                if_not_exists: *if_not_exists,
            },
            Self::CreateDatabase { name, if_not_exists } => Self::CreateDatabase {
                name: name.clone(),
                if_not_exists: *if_not_exists,
            },
            Self::DropDatabase { name, if_exists } => Self::DropDatabase {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::DropExtension { name, if_exists } => Self::DropExtension {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::AlterColumnStorage {
                table_name,
                column_name,
                storage_mode,
            } => Self::AlterColumnStorage {
                table_name: table_name.clone(),
                column_name: column_name.clone(),
                storage_mode: *storage_mode,
            },
            Self::AlterTableAddColumn {
                table_name,
                column_def,
                if_not_exists,
            } => Self::AlterTableAddColumn {
                table_name: table_name.clone(),
                column_def: column_def.clone(),
                if_not_exists: *if_not_exists,
            },
            Self::AlterTableDropColumn {
                table_name,
                column_name,
                if_exists,
                cascade,
            } => Self::AlterTableDropColumn {
                table_name: table_name.clone(),
                column_name: column_name.clone(),
                if_exists: *if_exists,
                cascade: *cascade,
            },
            Self::AlterTableRenameColumn {
                table_name,
                old_column_name,
                new_column_name,
            } => Self::AlterTableRenameColumn {
                table_name: table_name.clone(),
                old_column_name: old_column_name.clone(),
                new_column_name: new_column_name.clone(),
            },
            Self::AlterTableAlterColumnNullability {
                table_name,
                column_name,
                nullable,
            } => Self::AlterTableAlterColumnNullability {
                table_name: table_name.clone(),
                column_name: column_name.clone(),
                nullable: *nullable,
            },
            Self::AlterTableRename {
                table_name,
                new_table_name,
            } => Self::AlterTableRename {
                table_name: table_name.clone(),
                new_table_name: new_table_name.clone(),
            },
            Self::AlterTableSetSchema {
                table_name,
                new_schema,
                if_exists,
            } => Self::AlterTableSetSchema {
                table_name: table_name.clone(),
                new_schema: new_schema.clone(),
                if_exists: *if_exists,
            },
            Self::AlterTableAddForeignKey {
                table_name,
                constraint_name,
                columns,
                references_table,
                references_columns,
                on_delete,
                on_update,
                deferrable,
                initially_deferred,
                enforcement,
            } => Self::AlterTableAddForeignKey {
                table_name: table_name.clone(),
                constraint_name: constraint_name.clone(),
                columns: columns.clone(),
                references_table: references_table.clone(),
                references_columns: references_columns.clone(),
                on_delete: *on_delete,
                on_update: *on_update,
                deferrable: *deferrable,
                initially_deferred: *initially_deferred,
                enforcement: *enforcement,
            },
            Self::AlterTableAlterConstraintEnforcement {
                table_name,
                constraint_name,
                enforcement,
            } => Self::AlterTableAlterConstraintEnforcement {
                table_name: table_name.clone(),
                constraint_name: constraint_name.clone(),
                enforcement: *enforcement,
            },
            Self::AlterTableDropConstraint {
                table_name,
                constraint_name,
                if_exists,
            } => Self::AlterTableDropConstraint {
                table_name: table_name.clone(),
                constraint_name: constraint_name.clone(),
                if_exists: *if_exists,
            },
            Self::AlterTableMulti { operations } => Self::AlterTableMulti {
                operations: operations.clone(),
            },
            Self::CreateBranch {
                branch_name,
                if_not_exists,
                parent,
                as_of,
                options,
            } => Self::CreateBranch {
                branch_name: branch_name.clone(),
                if_not_exists: *if_not_exists,
                parent: parent.clone(),
                as_of: as_of.clone(),
                options: options.clone(),
            },
            Self::DropBranch { branch_name, if_exists } => Self::DropBranch {
                branch_name: branch_name.clone(),
                if_exists: *if_exists,
            },
            Self::AlterBranch { branch_name, action } => Self::AlterBranch {
                branch_name: branch_name.clone(),
                action: action.clone(),
            },
            Self::ResetBranch {
                branch_name,
                keep_snapshot,
            } => Self::ResetBranch {
                branch_name: branch_name.clone(),
                keep_snapshot: *keep_snapshot,
            },
            Self::MergeBranch {
                source,
                target,
                options,
            } => Self::MergeBranch {
                source: source.clone(),
                target: target.clone(),
                options: options.clone(),
            },
            Self::UseBranch { branch_name } => Self::UseBranch {
                branch_name: branch_name.clone(),
            },
            Self::ShowBranches => Self::ShowBranches,
            Self::CreateMaterializedView {
                name,
                query,
                options,
                if_not_exists,
            } => Self::CreateMaterializedView {
                name: name.clone(),
                query: query.clone(),
                options: options.clone(),
                if_not_exists: *if_not_exists,
            },
            Self::RefreshMaterializedView {
                name,
                concurrent,
                incremental,
            } => Self::RefreshMaterializedView {
                name: name.clone(),
                concurrent: *concurrent,
                incremental: *incremental,
            },
            Self::DropMaterializedView { name, if_exists } => Self::DropMaterializedView {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::AlterMaterializedView { name, options } => Self::AlterMaterializedView {
                name: name.clone(),
                options: options.clone(),
            },
            Self::CreateView {
                name,
                query_sql,
                if_not_exists,
                or_replace,
                creator_schema,
                security_invoker,
            } => Self::CreateView {
                name: name.clone(),
                query_sql: query_sql.clone(),
                if_not_exists: *if_not_exists,
                or_replace: *or_replace,
                creator_schema: creator_schema.clone(),
                security_invoker: *security_invoker,
            },
            Self::DropView { name, if_exists } => Self::DropView {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::SystemView { name, args } => Self::SystemView {
                name: name.clone(),
                args: args.clone(),
            },
            Self::TableFunction {
                function_name,
                args,
                alias,
                column_alias,
            } => Self::TableFunction {
                function_name: function_name.clone(),
                args: args.clone(),
                alias: alias.clone(),
                column_alias: column_alias.clone(),
            },
            Self::CreateTrigger {
                name,
                table_name,
                timing,
                events,
                for_each,
                when_condition,
                body,
                if_not_exists,
                referencing,
                characteristics,
                trigger_type,
                from_constraint,
                function_name,
            } => Self::CreateTrigger {
                name: name.clone(),
                table_name: table_name.clone(),
                timing: timing.clone(),
                events: events.clone(),
                for_each: for_each.clone(),
                when_condition: when_condition.clone(),
                body: body.clone(),
                if_not_exists: *if_not_exists,
                referencing: referencing.clone(),
                characteristics: characteristics.clone(),
                trigger_type: *trigger_type,
                from_constraint: from_constraint.clone(),
                function_name: function_name.clone(),
            },
            Self::DropTrigger {
                name,
                table_name,
                if_exists,
            } => Self::DropTrigger {
                name: name.clone(),
                table_name: table_name.clone(),
                if_exists: *if_exists,
            },
            Self::StartTransaction => Self::StartTransaction,
            Self::Commit => Self::Commit,
            Self::Rollback => Self::Rollback,
            Self::Savepoint { name } => Self::Savepoint { name: name.clone() },
            Self::ReleaseSavepoint { name } => Self::ReleaseSavepoint { name: name.clone() },
            Self::RollbackToSavepoint { name } => Self::RollbackToSavepoint { name: name.clone() },
            Self::Prepare {
                name,
                param_types,
                statement,
                source_sql,
            } => Self::Prepare {
                name: name.clone(),
                param_types: param_types.clone(),
                statement: statement.clone(),
                source_sql: source_sql.clone(),
            },
            Self::Execute { name, parameters } => Self::Execute {
                name: name.clone(),
                parameters: parameters.clone(),
            },
            Self::Deallocate { name } => Self::Deallocate { name: name.clone() },
            Self::SetConstraints { names, deferred } => Self::SetConstraints {
                names: names.clone(),
                deferred: *deferred,
            },
            Self::CreateFunction {
                name,
                or_replace,
                params,
                return_type,
                body,
                language,
                volatility,
            } => Self::CreateFunction {
                name: name.clone(),
                or_replace: *or_replace,
                params: params.clone(),
                return_type: return_type.clone(),
                body: body.clone(),
                language: language.clone(),
                volatility: volatility.clone(),
            },
            Self::CreateProcedure {
                name,
                or_replace,
                params,
                body,
                language,
            } => Self::CreateProcedure {
                name: name.clone(),
                or_replace: *or_replace,
                params: params.clone(),
                body: body.clone(),
                language: language.clone(),
            },
            Self::DropFunction { name, if_exists } => Self::DropFunction {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::DropProcedure { name, if_exists } => Self::DropProcedure {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::Call { name, args } => Self::Call {
                name: name.clone(),
                args: args.clone(),
            },
            Self::DualScan => Self::DualScan,
            #[cfg(feature = "ha-tier1")]
            Self::Switchover { target_node } => Self::Switchover {
                target_node: target_node.clone(),
            },
            #[cfg(feature = "ha-tier1")]
            Self::SwitchoverCheck { target_node } => Self::SwitchoverCheck {
                target_node: target_node.clone(),
            },
            #[cfg(feature = "ha-tier1")]
            Self::ClusterStatus => Self::ClusterStatus,
            #[cfg(feature = "ha-tier1")]
            Self::SetNodeAlias { node_id, alias } => Self::SetNodeAlias {
                node_id: node_id.clone(),
                alias: alias.clone(),
            },
            #[cfg(feature = "ha-tier1")]
            Self::ShowTopology => Self::ShowTopology,
            Self::Noop => Self::Noop,
            Self::DropRole { name, if_exists } => Self::DropRole {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::CreateRole {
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
            } => Self::CreateRole {
                name: name.clone(),
                if_not_exists: *if_not_exists,
                login: *login,
                superuser: *superuser,
                createdb: *createdb,
                createrole: *createrole,
                inherit: *inherit,
                replication: *replication,
                bypassrls: *bypassrls,
                conn_limit: *conn_limit,
                valid_until: valid_until.clone(),
                password: password.clone(),
            },
            Self::AlterRole {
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
            } => Self::AlterRole {
                name: name.clone(),
                set_login: *set_login,
                set_superuser: *set_superuser,
                set_createdb: *set_createdb,
                set_createrole: *set_createrole,
                set_inherit: *set_inherit,
                set_replication: *set_replication,
                set_bypassrls: *set_bypassrls,
                set_conn_limit: *set_conn_limit,
                set_valid_until: set_valid_until.clone(),
                set_password: set_password.clone(),
            },
            Self::GrantPrivileges {
                privileges,
                all_privileges,
                object_type,
                objects,
                grantees,
                with_grant_option,
            } => Self::GrantPrivileges {
                privileges: privileges.clone(),
                all_privileges: *all_privileges,
                object_type: object_type.clone(),
                objects: objects.clone(),
                grantees: grantees.clone(),
                with_grant_option: *with_grant_option,
            },
            Self::RevokePrivileges {
                privileges,
                all_privileges,
                object_type,
                objects,
                grantees,
            } => Self::RevokePrivileges {
                privileges: privileges.clone(),
                all_privileges: *all_privileges,
                object_type: object_type.clone(),
                objects: objects.clone(),
                grantees: grantees.clone(),
            },
            Self::DropIndex { name, if_exists } => Self::DropIndex {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::AlterTableAddUnique {
                table_name,
                constraint_name,
                columns,
            } => Self::AlterTableAddUnique {
                table_name: table_name.clone(),
                constraint_name: constraint_name.clone(),
                columns: columns.clone(),
            },
            Self::AlterTableAddPrimaryKey {
                table_name,
                constraint_name,
                columns,
            } => Self::AlterTableAddPrimaryKey {
                table_name: table_name.clone(),
                constraint_name: constraint_name.clone(),
                columns: columns.clone(),
            },
            Self::AlterTableAddCheck {
                table_name,
                constraint_name,
                expression,
            } => Self::AlterTableAddCheck {
                table_name: table_name.clone(),
                constraint_name: constraint_name.clone(),
                expression: expression.clone(),
            },
            Self::DropTableCascade { name, if_exists } => Self::DropTableCascade {
                name: name.clone(),
                if_exists: *if_exists,
            },
            Self::Notification(n) => Self::Notification(n.clone()),
            Self::RowSecurity(r) => Self::RowSecurity(r.clone()),
            Self::AlterTableAlterColumn {
                table_name,
                column_name,
                action,
            } => Self::AlterTableAlterColumn {
                table_name: table_name.clone(),
                column_name: column_name.clone(),
                action: action.clone(),
            },
            Self::AccessControl(a) => Self::AccessControl(a.clone()),
            Self::MergeInto { sql } => Self::MergeInto { sql: sql.clone() },
            Self::Do { language, body } => Self::Do {
                language: language.clone(),
                body: body.clone(),
            },
            Self::TruncateTables {
                table_names,
                restart_identity,
                cascade,
            } => Self::TruncateTables {
                table_names: table_names.clone(),
                restart_identity: *restart_identity,
                cascade: *cascade,
            },
            Self::CopyFile {
                table_name,
                columns,
                query,
                to,
                filename,
                csv,
                delimiter,
                header,
                null_str,
                quote,
                escape,
            } => Self::CopyFile {
                table_name: table_name.clone(),
                columns: columns.clone(),
                query: query.clone(),
                to: *to,
                filename: filename.clone(),
                csv: *csv,
                delimiter: *delimiter,
                header: *header,
                null_str: null_str.clone(),
                quote: *quote,
                escape: *escape,
            },
            Self::Filter { .. }
            | Self::Project { .. }
            | Self::Aggregate { .. }
            | Self::Join { .. }
            | Self::Sort { .. }
            | Self::Limit { .. }
            | Self::LockRows { .. }
            | Self::Union { .. }
            | Self::Intersect { .. }
            | Self::Except { .. }
            | Self::InsertSelect { .. }
            | Self::CreateTableAs { .. }
            | Self::ViewAsOwner { .. }
            | Self::Explain { .. }
            | Self::With { .. } => self.clone(),
        }
    }
}

impl PartialEq for LogicalPlan {
    fn eq(&self, other: &Self) -> bool {
        let mut stack = vec![(self, other)];
        while let Some((a, b)) = stack.pop() {
            match (a, b) {
                (
                    Self::Filter {
                        input: ia,
                        predicate: pa,
                    },
                    Self::Filter {
                        input: ib,
                        predicate: pb,
                    },
                ) => {
                    if pa != pb {
                        return false;
                    }
                    stack.push((ia, ib));
                }
                (
                    Self::Project {
                        input: ia,
                        exprs: ea,
                        aliases: aa,
                        distinct: da,
                        distinct_on: doa,
                        source_alias: saa,
                    },
                    Self::Project {
                        input: ib,
                        exprs: eb,
                        aliases: ab,
                        distinct: db,
                        distinct_on: dob,
                        source_alias: sab,
                    },
                ) => {
                    if da != db || aa != ab || saa != sab || ea != eb || doa != dob {
                        return false;
                    }
                    stack.push((ia, ib));
                }
                (
                    Self::Aggregate {
                        input: ia,
                        group_by: ga,
                        aggr_exprs: aa,
                        having: ha,
                    },
                    Self::Aggregate {
                        input: ib,
                        group_by: gb,
                        aggr_exprs: ab,
                        having: hb,
                    },
                ) => {
                    if ga != gb || aa != ab || ha != hb {
                        return false;
                    }
                    stack.push((ia, ib));
                }
                (
                    Self::Join {
                        left: la,
                        right: ra,
                        join_type: jta,
                        on: ona,
                        lateral: lata,
                    },
                    Self::Join {
                        left: lb,
                        right: rb,
                        join_type: jtb,
                        on: onb,
                        lateral: latb,
                    },
                ) => {
                    if jta != jtb || lata != latb || ona != onb {
                        return false;
                    }
                    stack.push((ra, rb));
                    stack.push((la, lb));
                }
                (
                    Self::Sort {
                        input: ia,
                        exprs: ea,
                        asc: aa,
                    },
                    Self::Sort {
                        input: ib,
                        exprs: eb,
                        asc: ab,
                    },
                ) => {
                    if aa != ab || ea != eb {
                        return false;
                    }
                    stack.push((ia, ib));
                }
                (
                    Self::Limit {
                        input: ia,
                        limit: la,
                        offset: oa,
                        limit_param: lpa,
                        offset_param: opa,
                    },
                    Self::Limit {
                        input: ib,
                        limit: lb,
                        offset: ob,
                        limit_param: lpb,
                        offset_param: opb,
                    },
                ) => {
                    if la != lb || oa != ob || lpa != lpb || opa != opb {
                        return false;
                    }
                    stack.push((ia, ib));
                }
                (
                    Self::LockRows {
                        input: ia,
                        tables: ta,
                        mode: ma,
                        wait_policy: wa,
                    },
                    Self::LockRows {
                        input: ib,
                        tables: tb,
                        mode: mb,
                        wait_policy: wb,
                    },
                ) => {
                    if ma != mb || wa != wb || ta != tb {
                        return false;
                    }
                    stack.push((ia, ib));
                }
                (
                    Self::Union {
                        left: la,
                        right: ra,
                        all: aa,
                    },
                    Self::Union {
                        left: lb,
                        right: rb,
                        all: ab,
                    },
                )
                | (
                    Self::Intersect {
                        left: la,
                        right: ra,
                        all: aa,
                    },
                    Self::Intersect {
                        left: lb,
                        right: rb,
                        all: ab,
                    },
                )
                | (
                    Self::Except {
                        left: la,
                        right: ra,
                        all: aa,
                    },
                    Self::Except {
                        left: lb,
                        right: rb,
                        all: ab,
                    },
                ) => {
                    if aa != ab {
                        return false;
                    }
                    stack.push((ra, rb));
                    stack.push((la, lb));
                }
                (
                    Self::InsertSelect {
                        table_name: ta,
                        columns: ca,
                        source: sa,
                        returning: ra,
                        on_conflict: oa,
                    },
                    Self::InsertSelect {
                        table_name: tb,
                        columns: cb,
                        source: sb,
                        returning: rb,
                        on_conflict: ob,
                    },
                ) => {
                    if ta != tb || ca != cb || ra != rb || oa != ob {
                        return false;
                    }
                    stack.push((sa, sb));
                }
                (
                    Self::CreateTableAs {
                        name: na,
                        column_names: ca,
                        if_not_exists: ia,
                        query: qa,
                        with_data: wa,
                    },
                    Self::CreateTableAs {
                        name: nb,
                        column_names: cb,
                        if_not_exists: ib,
                        query: qb,
                        with_data: wb,
                    },
                ) => {
                    if na != nb || ia != ib || wa != wb || ca != cb {
                        return false;
                    }
                    stack.push((qa, qb));
                }
                (
                    Self::ViewAsOwner {
                        input: ia,
                        view: va,
                        owner: oa,
                    },
                    Self::ViewAsOwner {
                        input: ib,
                        view: vb,
                        owner: ob,
                    },
                ) => {
                    if va != vb || oa != ob {
                        return false;
                    }
                    stack.push((ia, ib));
                }
                (
                    Self::Explain {
                        input: ia,
                        options: oa,
                    },
                    Self::Explain {
                        input: ib,
                        options: ob,
                    },
                ) => {
                    if oa != ob {
                        return false;
                    }
                    stack.push((ia, ib));
                }
                (
                    Self::With {
                        ctes: ca,
                        query: qa,
                        recursive: ra,
                    },
                    Self::With {
                        ctes: cb,
                        query: qb,
                        recursive: rb,
                    },
                ) => {
                    if ra != rb || ca.len() != cb.len() {
                        return false;
                    }
                    for ((na, pa, colsa), (nb, pb, colsb)) in ca.iter().zip(cb.iter()) {
                        if na != nb || colsa != colsb {
                            return false;
                        }
                        stack.push((pa, pb));
                    }
                    stack.push((qa, qb));
                }
                _ => {
                    if !Self::eq_non_spine(a, b) {
                        return false;
                    }
                }
            }
        }
        true
    }
}

impl LogicalPlan {
    #[inline(never)]
    fn eq_non_spine(a: &Self, b: &Self) -> bool {
        match (a, b) {
            (
                Self::Scan {
                    table_name: ta,
                    alias: aa,
                    schema: sa,
                    projection: pa,
                    as_of: aoa,
                },
                Self::Scan {
                    table_name: tb,
                    alias: ab,
                    schema: sb,
                    projection: pb,
                    as_of: aob,
                },
            ) => ta == tb && aa == ab && sa == sb && pa == pb && aoa == aob,
            (
                Self::FilteredScan {
                    table_name: ta,
                    alias: aa,
                    schema: sa,
                    projection: pa,
                    predicate: pra,
                    as_of: aoa,
                },
                Self::FilteredScan {
                    table_name: tb,
                    alias: ab,
                    schema: sb,
                    projection: pb,
                    predicate: prb,
                    as_of: aob,
                },
            ) => ta == tb && aa == ab && sa == sb && pa == pb && pra == prb && aoa == aob,
            (
                Self::Insert {
                    table_name: ta,
                    columns: ca,
                    values: va,
                    returning: ra,
                    on_conflict: oa,
                },
                Self::Insert {
                    table_name: tb,
                    columns: cb,
                    values: vb,
                    returning: rb,
                    on_conflict: ob,
                },
            ) => ta == tb && ca == cb && va == vb && ra == rb && oa == ob,
            (
                Self::CreateTable {
                    name: na,
                    columns: ca,
                    if_not_exists: ia,
                    constraints: coa,
                },
                Self::CreateTable {
                    name: nb,
                    columns: cb,
                    if_not_exists: ib,
                    constraints: cob,
                },
            ) => na == nb && ca == cb && ia == ib && coa == cob,
            (Self::DropTable { name: na, if_exists: ia }, Self::DropTable { name: nb, if_exists: ib }) => {
                na == nb && ia == ib
            }
            (Self::DropMulti { drops: da }, Self::DropMulti { drops: db }) => da == db,
            (Self::Truncate { table_name: ta }, Self::Truncate { table_name: tb }) => ta == tb,
            (
                Self::Update {
                    table_name: ta,
                    assignments: aa,
                    selection: sa,
                    returning: ra,
                    only: oa,
                },
                Self::Update {
                    table_name: tb,
                    assignments: ab,
                    selection: sb,
                    returning: rb,
                    only: ob,
                },
            ) => ta == tb && aa == ab && sa == sb && ra == rb && oa == ob,
            (
                Self::Delete {
                    table_name: ta,
                    selection: sa,
                    returning: ra,
                    only: oa,
                },
                Self::Delete {
                    table_name: tb,
                    selection: sb,
                    returning: rb,
                    only: ob,
                },
            ) => ta == tb && sa == sb && ra == rb && oa == ob,
            (
                Self::CreateIndex {
                    name: na,
                    table_name: ta,
                    column_name: ca,
                    index_type: ita,
                    options: oa,
                    if_not_exists: ia,
                },
                Self::CreateIndex {
                    name: nb,
                    table_name: tb,
                    column_name: cb,
                    index_type: itb,
                    options: ob,
                    if_not_exists: ib,
                },
            ) => na == nb && ta == tb && ca == cb && ita == itb && oa == ob && ia == ib,
            (
                Self::CreateSequence {
                    name: na,
                    if_not_exists: ia,
                    data_type: dta,
                    start_value: sva,
                    increment_by: iba,
                    min_value: mna,
                    no_minvalue: nmna,
                    max_value: mxa,
                    no_maxvalue: nmxa,
                    cache: ca,
                    cycle: cya,
                    owned_by: oba,
                },
                Self::CreateSequence {
                    name: nb,
                    if_not_exists: ib,
                    data_type: dtb,
                    start_value: svb,
                    increment_by: ibb,
                    min_value: mnb,
                    no_minvalue: nmnb,
                    max_value: mxb,
                    no_maxvalue: nmxb,
                    cache: cb,
                    cycle: cyb,
                    owned_by: obb,
                },
            ) => {
                na == nb
                    && ia == ib
                    && dta == dtb
                    && sva == svb
                    && iba == ibb
                    && mna == mnb
                    && nmna == nmnb
                    && mxa == mxb
                    && nmxa == nmxb
                    && ca == cb
                    && cya == cyb
                    && oba == obb
            }
            (Self::AlterSequence(a), Self::AlterSequence(b)) => a == b,
            (Self::DropSequence { name: na, if_exists: ia }, Self::DropSequence { name: nb, if_exists: ib }) => {
                na == nb && ia == ib
            }
            (Self::CreateEnumType { name: na, labels: la }, Self::CreateEnumType { name: nb, labels: lb }) => {
                na == nb && la == lb
            }
            (Self::DropEnumType { name: na, if_exists: ia }, Self::DropEnumType { name: nb, if_exists: ib }) => {
                na == nb && ia == ib
            }
            (Self::PgUtilityDdl(a), Self::PgUtilityDdl(b)) => a == b,
            (
                Self::CreateSchema {
                    name: na,
                    if_not_exists: ia,
                },
                Self::CreateSchema {
                    name: nb,
                    if_not_exists: ib,
                },
            ) => na == nb && ia == ib,
            (
                Self::DropSchema {
                    names: na,
                    if_exists: ia,
                    cascade: ca,
                },
                Self::DropSchema {
                    names: nb,
                    if_exists: ib,
                    cascade: cb,
                },
            ) => na == nb && ia == ib && ca == cb,
            (
                Self::CreateExtension {
                    name: na,
                    if_not_exists: ia,
                },
                Self::CreateExtension {
                    name: nb,
                    if_not_exists: ib,
                },
            ) => na == nb && ia == ib,
            (
                Self::CreateDatabase {
                    name: na,
                    if_not_exists: ia,
                },
                Self::CreateDatabase {
                    name: nb,
                    if_not_exists: ib,
                },
            ) => na == nb && ia == ib,
            (Self::DropDatabase { name: na, if_exists: ia }, Self::DropDatabase { name: nb, if_exists: ib }) => {
                na == nb && ia == ib
            }
            (Self::DropExtension { name: na, if_exists: ia }, Self::DropExtension { name: nb, if_exists: ib }) => {
                na == nb && ia == ib
            }
            (
                Self::AlterColumnStorage {
                    table_name: ta,
                    column_name: ca,
                    storage_mode: sa,
                },
                Self::AlterColumnStorage {
                    table_name: tb,
                    column_name: cb,
                    storage_mode: sb,
                },
            ) => ta == tb && ca == cb && sa == sb,
            (
                Self::AlterTableAddColumn {
                    table_name: ta,
                    column_def: cda,
                    if_not_exists: ia,
                },
                Self::AlterTableAddColumn {
                    table_name: tb,
                    column_def: cdb,
                    if_not_exists: ib,
                },
            ) => ta == tb && cda == cdb && ia == ib,
            (
                Self::AlterTableDropColumn {
                    table_name: ta,
                    column_name: ca,
                    if_exists: ia,
                    cascade: csa,
                },
                Self::AlterTableDropColumn {
                    table_name: tb,
                    column_name: cb,
                    if_exists: ib,
                    cascade: csb,
                },
            ) => ta == tb && ca == cb && ia == ib && csa == csb,
            (
                Self::AlterTableRenameColumn {
                    table_name: ta,
                    old_column_name: oa,
                    new_column_name: na,
                },
                Self::AlterTableRenameColumn {
                    table_name: tb,
                    old_column_name: ob,
                    new_column_name: nb,
                },
            ) => ta == tb && oa == ob && na == nb,
            (
                Self::AlterTableAlterColumnNullability {
                    table_name: ta,
                    column_name: ca,
                    nullable: na,
                },
                Self::AlterTableAlterColumnNullability {
                    table_name: tb,
                    column_name: cb,
                    nullable: nb,
                },
            ) => ta == tb && ca == cb && na == nb,
            (
                Self::AlterTableRename {
                    table_name: ta,
                    new_table_name: na,
                },
                Self::AlterTableRename {
                    table_name: tb,
                    new_table_name: nb,
                },
            ) => ta == tb && na == nb,
            (
                Self::AlterTableSetSchema {
                    table_name: ta,
                    new_schema: sa,
                    if_exists: ia,
                },
                Self::AlterTableSetSchema {
                    table_name: tb,
                    new_schema: sb,
                    if_exists: ib,
                },
            ) => ta == tb && sa == sb && ia == ib,
            (
                Self::AlterTableAddForeignKey {
                    table_name: ta,
                    constraint_name: cna,
                    columns: ca,
                    references_table: rta,
                    references_columns: rca,
                    on_delete: oda,
                    on_update: oua,
                    deferrable: da,
                    initially_deferred: ida,
                    enforcement: ea,
                },
                Self::AlterTableAddForeignKey {
                    table_name: tb,
                    constraint_name: cnb,
                    columns: cb,
                    references_table: rtb,
                    references_columns: rcb,
                    on_delete: odb,
                    on_update: oub,
                    deferrable: db,
                    initially_deferred: idb,
                    enforcement: eb,
                },
            ) => {
                ta == tb
                    && cna == cnb
                    && ca == cb
                    && rta == rtb
                    && rca == rcb
                    && oda == odb
                    && oua == oub
                    && da == db
                    && ida == idb
                    && ea == eb
            }
            (
                Self::AlterTableAlterConstraintEnforcement {
                    table_name: ta,
                    constraint_name: ca,
                    enforcement: ea,
                },
                Self::AlterTableAlterConstraintEnforcement {
                    table_name: tb,
                    constraint_name: cb,
                    enforcement: eb,
                },
            ) => ta == tb && ca == cb && ea == eb,
            (
                Self::AlterTableDropConstraint {
                    table_name: ta,
                    constraint_name: ca,
                    if_exists: ia,
                },
                Self::AlterTableDropConstraint {
                    table_name: tb,
                    constraint_name: cb,
                    if_exists: ib,
                },
            ) => ta == tb && ca == cb && ia == ib,
            (Self::AlterTableMulti { operations: oa }, Self::AlterTableMulti { operations: ob }) => oa == ob,
            (
                Self::CreateBranch {
                    branch_name: ba,
                    if_not_exists: ia,
                    parent: pa,
                    as_of: aoa,
                    options: oa,
                },
                Self::CreateBranch {
                    branch_name: bb,
                    if_not_exists: ib,
                    parent: pb,
                    as_of: aob,
                    options: ob,
                },
            ) => ba == bb && ia == ib && pa == pb && aoa == aob && oa == ob,
            (
                Self::DropBranch {
                    branch_name: ba,
                    if_exists: ia,
                },
                Self::DropBranch {
                    branch_name: bb,
                    if_exists: ib,
                },
            ) => ba == bb && ia == ib,
            (
                Self::AlterBranch {
                    branch_name: ba,
                    action: aa,
                },
                Self::AlterBranch {
                    branch_name: bb,
                    action: ab,
                },
            ) => ba == bb && aa == ab,
            (
                Self::ResetBranch {
                    branch_name: ba,
                    keep_snapshot: ka,
                },
                Self::ResetBranch {
                    branch_name: bb,
                    keep_snapshot: kb,
                },
            ) => ba == bb && ka == kb,
            (
                Self::MergeBranch {
                    source: sa,
                    target: ta,
                    options: oa,
                },
                Self::MergeBranch {
                    source: sb,
                    target: tb,
                    options: ob,
                },
            ) => sa == sb && ta == tb && oa == ob,
            (Self::UseBranch { branch_name: ba }, Self::UseBranch { branch_name: bb }) => ba == bb,
            (Self::ShowBranches, Self::ShowBranches) => true,
            (
                Self::CreateMaterializedView {
                    name: na,
                    query: qa,
                    options: oa,
                    if_not_exists: ia,
                },
                Self::CreateMaterializedView {
                    name: nb,
                    query: qb,
                    options: ob,
                    if_not_exists: ib,
                },
            ) => na == nb && qa == qb && oa == ob && ia == ib,
            (
                Self::RefreshMaterializedView {
                    name: na,
                    concurrent: ca,
                    incremental: ia,
                },
                Self::RefreshMaterializedView {
                    name: nb,
                    concurrent: cb,
                    incremental: ib,
                },
            ) => na == nb && ca == cb && ia == ib,
            (
                Self::DropMaterializedView {
                    name: na,
                    if_exists: ia,
                },
                Self::DropMaterializedView {
                    name: nb,
                    if_exists: ib,
                },
            ) => na == nb && ia == ib,
            (
                Self::AlterMaterializedView { name: na, options: oa },
                Self::AlterMaterializedView { name: nb, options: ob },
            ) => na == nb && oa == ob,
            (
                Self::CreateView {
                    name: na,
                    query_sql: qa,
                    if_not_exists: ia,
                    or_replace: ora,
                    creator_schema: csa,
                    security_invoker: sia,
                },
                Self::CreateView {
                    name: nb,
                    query_sql: qb,
                    if_not_exists: ib,
                    or_replace: orb,
                    creator_schema: csb,
                    security_invoker: sib,
                },
            ) => na == nb && qa == qb && ia == ib && ora == orb && csa == csb && sia == sib,
            (Self::DropView { name: na, if_exists: ia }, Self::DropView { name: nb, if_exists: ib }) => {
                na == nb && ia == ib
            }
            (Self::SystemView { name: na, args: aa }, Self::SystemView { name: nb, args: ab }) => {
                na == nb && aa == ab
            }
            (
                Self::TableFunction {
                    function_name: fa,
                    args: aa,
                    alias: ala,
                    column_alias: ca,
                },
                Self::TableFunction {
                    function_name: fb,
                    args: ab,
                    alias: alb,
                    column_alias: cb,
                },
            ) => fa == fb && aa == ab && ala == alb && ca == cb,
            (
                Self::CreateTrigger {
                    name: na,
                    table_name: ta,
                    timing: tia,
                    events: eva,
                    for_each: fea,
                    when_condition: wca,
                    body: ba,
                    if_not_exists: ia,
                    referencing: ra,
                    characteristics: cha,
                    trigger_type: tta,
                    from_constraint: fca,
                    function_name: fna,
                },
                Self::CreateTrigger {
                    name: nb,
                    table_name: tb,
                    timing: tib,
                    events: evb,
                    for_each: feb,
                    when_condition: wcb,
                    body: bb,
                    if_not_exists: ib,
                    referencing: rb,
                    characteristics: chb,
                    trigger_type: ttb,
                    from_constraint: fcb,
                    function_name: fnb,
                },
            ) => {
                na == nb
                    && ta == tb
                    && tia == tib
                    && eva == evb
                    && fea == feb
                    && wca == wcb
                    && ba == bb
                    && ia == ib
                    && ra == rb
                    && cha == chb
                    && tta == ttb
                    && fca == fcb
                    && fna == fnb
            }
            (
                Self::DropTrigger {
                    name: na,
                    table_name: ta,
                    if_exists: ia,
                },
                Self::DropTrigger {
                    name: nb,
                    table_name: tb,
                    if_exists: ib,
                },
            ) => na == nb && ta == tb && ia == ib,
            (Self::StartTransaction, Self::StartTransaction)
            | (Self::Commit, Self::Commit)
            | (Self::Rollback, Self::Rollback)
            | (Self::DualScan, Self::DualScan)
            | (Self::Noop, Self::Noop) => true,
            (Self::Savepoint { name: na }, Self::Savepoint { name: nb })
            | (Self::ReleaseSavepoint { name: na }, Self::ReleaseSavepoint { name: nb })
            | (Self::RollbackToSavepoint { name: na }, Self::RollbackToSavepoint { name: nb }) => na == nb,
            (
                Self::Prepare {
                    name: na,
                    param_types: pa,
                    statement: sa,
                    source_sql: sqa,
                },
                Self::Prepare {
                    name: nb,
                    param_types: pb,
                    statement: sb,
                    source_sql: sqb,
                },
            ) => na == nb && pa == pb && sa == sb && sqa == sqb,
            (Self::Execute { name: na, parameters: pa }, Self::Execute { name: nb, parameters: pb }) => {
                na == nb && pa == pb
            }
            (Self::Deallocate { name: na }, Self::Deallocate { name: nb }) => na == nb,
            (
                Self::SetConstraints {
                    names: na,
                    deferred: da,
                },
                Self::SetConstraints {
                    names: nb,
                    deferred: db,
                },
            ) => na == nb && da == db,
            (
                Self::CreateFunction {
                    name: na,
                    or_replace: oa,
                    params: pa,
                    return_type: ra,
                    body: ba,
                    language: la,
                    volatility: va,
                },
                Self::CreateFunction {
                    name: nb,
                    or_replace: ob,
                    params: pb,
                    return_type: rb,
                    body: bb,
                    language: lb,
                    volatility: vb,
                },
            ) => na == nb && oa == ob && pa == pb && ra == rb && ba == bb && la == lb && va == vb,
            (
                Self::CreateProcedure {
                    name: na,
                    or_replace: oa,
                    params: pa,
                    body: ba,
                    language: la,
                },
                Self::CreateProcedure {
                    name: nb,
                    or_replace: ob,
                    params: pb,
                    body: bb,
                    language: lb,
                },
            ) => na == nb && oa == ob && pa == pb && ba == bb && la == lb,
            (Self::DropFunction { name: na, if_exists: ia }, Self::DropFunction { name: nb, if_exists: ib }) => {
                na == nb && ia == ib
            }
            (Self::DropProcedure { name: na, if_exists: ia }, Self::DropProcedure { name: nb, if_exists: ib }) => {
                na == nb && ia == ib
            }
            (Self::Call { name: na, args: aa }, Self::Call { name: nb, args: ab }) => na == nb && aa == ab,
            #[cfg(feature = "ha-tier1")]
            (Self::Switchover { target_node: ta }, Self::Switchover { target_node: tb }) => ta == tb,
            #[cfg(feature = "ha-tier1")]
            (Self::SwitchoverCheck { target_node: ta }, Self::SwitchoverCheck { target_node: tb }) => ta == tb,
            #[cfg(feature = "ha-tier1")]
            (Self::ClusterStatus, Self::ClusterStatus) | (Self::ShowTopology, Self::ShowTopology) => true,
            #[cfg(feature = "ha-tier1")]
            (
                Self::SetNodeAlias { node_id: na, alias: aa },
                Self::SetNodeAlias { node_id: nb, alias: ab },
            ) => na == nb && aa == ab,
            (Self::DropRole { name: na, if_exists: ia }, Self::DropRole { name: nb, if_exists: ib }) => {
                na == nb && ia == ib
            }
            (
                Self::CreateRole {
                    name: na,
                    if_not_exists: ia,
                    login: la,
                    superuser: sa,
                    createdb: ca,
                    createrole: cra,
                    inherit: ina,
                    replication: ra,
                    bypassrls: ba,
                    conn_limit: cla,
                    valid_until: vua,
                    password: pa,
                },
                Self::CreateRole {
                    name: nb,
                    if_not_exists: ib,
                    login: lb,
                    superuser: sb,
                    createdb: cb,
                    createrole: crb,
                    inherit: inb,
                    replication: rb,
                    bypassrls: bb,
                    conn_limit: clb,
                    valid_until: vub,
                    password: pb,
                },
            ) => {
                na == nb
                    && ia == ib
                    && la == lb
                    && sa == sb
                    && ca == cb
                    && cra == crb
                    && ina == inb
                    && ra == rb
                    && ba == bb
                    && cla == clb
                    && vua == vub
                    && pa == pb
            }
            (
                Self::AlterRole {
                    name: na,
                    set_login: la,
                    set_superuser: sa,
                    set_createdb: ca,
                    set_createrole: cra,
                    set_inherit: ina,
                    set_replication: ra,
                    set_bypassrls: ba,
                    set_conn_limit: cla,
                    set_valid_until: vua,
                    set_password: pa,
                },
                Self::AlterRole {
                    name: nb,
                    set_login: lb,
                    set_superuser: sb,
                    set_createdb: cb,
                    set_createrole: crb,
                    set_inherit: inb,
                    set_replication: rb,
                    set_bypassrls: bb,
                    set_conn_limit: clb,
                    set_valid_until: vub,
                    set_password: pb,
                },
            ) => {
                na == nb
                    && la == lb
                    && sa == sb
                    && ca == cb
                    && cra == crb
                    && ina == inb
                    && ra == rb
                    && ba == bb
                    && cla == clb
                    && vua == vub
                    && pa == pb
            }
            (
                Self::GrantPrivileges {
                    privileges: pa,
                    all_privileges: apa,
                    object_type: ota,
                    objects: oa,
                    grantees: ga,
                    with_grant_option: wa,
                },
                Self::GrantPrivileges {
                    privileges: pb,
                    all_privileges: apb,
                    object_type: otb,
                    objects: ob,
                    grantees: gb,
                    with_grant_option: wb,
                },
            ) => pa == pb && apa == apb && ota == otb && oa == ob && ga == gb && wa == wb,
            (
                Self::RevokePrivileges {
                    privileges: pa,
                    all_privileges: apa,
                    object_type: ota,
                    objects: oa,
                    grantees: ga,
                },
                Self::RevokePrivileges {
                    privileges: pb,
                    all_privileges: apb,
                    object_type: otb,
                    objects: ob,
                    grantees: gb,
                },
            ) => pa == pb && apa == apb && ota == otb && oa == ob && ga == gb,
            (Self::DropIndex { name: na, if_exists: ia }, Self::DropIndex { name: nb, if_exists: ib }) => {
                na == nb && ia == ib
            }
            (
                Self::AlterTableAddUnique {
                    table_name: ta,
                    constraint_name: ca,
                    columns: coa,
                },
                Self::AlterTableAddUnique {
                    table_name: tb,
                    constraint_name: cb,
                    columns: cob,
                },
            )
            | (
                Self::AlterTableAddPrimaryKey {
                    table_name: ta,
                    constraint_name: ca,
                    columns: coa,
                },
                Self::AlterTableAddPrimaryKey {
                    table_name: tb,
                    constraint_name: cb,
                    columns: cob,
                },
            ) => ta == tb && ca == cb && coa == cob,
            (
                Self::AlterTableAddCheck {
                    table_name: ta,
                    constraint_name: ca,
                    expression: ea,
                },
                Self::AlterTableAddCheck {
                    table_name: tb,
                    constraint_name: cb,
                    expression: eb,
                },
            ) => ta == tb && ca == cb && ea == eb,
            (
                Self::DropTableCascade { name: na, if_exists: ia },
                Self::DropTableCascade { name: nb, if_exists: ib },
            ) => na == nb && ia == ib,
            (Self::Notification(a), Self::Notification(b)) => a == b,
            (Self::RowSecurity(a), Self::RowSecurity(b)) => a == b,
            (
                Self::AlterTableAlterColumn {
                    table_name: ta,
                    column_name: ca,
                    action: aa,
                },
                Self::AlterTableAlterColumn {
                    table_name: tb,
                    column_name: cb,
                    action: ab,
                },
            ) => ta == tb && ca == cb && aa == ab,
            (Self::AccessControl(a), Self::AccessControl(b)) => a == b,
            (Self::MergeInto { sql: sa }, Self::MergeInto { sql: sb }) => sa == sb,
            (
                Self::Do {
                    language: la,
                    body: ba,
                },
                Self::Do {
                    language: lb,
                    body: bb,
                },
            ) => la == lb && ba == bb,
            (
                Self::TruncateTables {
                    table_names: ta,
                    restart_identity: ra,
                    cascade: ca,
                },
                Self::TruncateTables {
                    table_names: tb,
                    restart_identity: rb,
                    cascade: cb,
                },
            ) => ta == tb && ra == rb && ca == cb,
            (
                Self::CopyFile {
                    table_name: ta,
                    columns: ca,
                    query: qa,
                    to: toa,
                    filename: fa,
                    csv: csa,
                    delimiter: da,
                    header: ha,
                    null_str: na,
                    quote: qta,
                    escape: ea,
                },
                Self::CopyFile {
                    table_name: tb,
                    columns: cb,
                    query: qb,
                    to: tob,
                    filename: fb,
                    csv: csb,
                    delimiter: db,
                    header: hb,
                    null_str: nb,
                    quote: qtb,
                    escape: eb,
                },
            ) => {
                ta == tb
                    && ca == cb
                    && qa == qb
                    && toa == tob
                    && fa == fb
                    && csa == csb
                    && da == db
                    && ha == hb
                    && na == nb
                    && qta == qtb
                    && ea == eb
            }
            _ => false,
        }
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
