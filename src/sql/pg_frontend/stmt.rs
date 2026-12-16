//! Typed DDL & Utility AST produced by the pure-Rust PG 18 recursive-descent
//! parser (`ddl.rs`) and executed via `LogicalPlan::PgUtilityDdl`.
//!
//! Compiled unconditionally (even when `pg18-parser` feature is disabled) so
//! `LogicalPlan` and `Executor` match arms remain identical across build profiles.

use serde::{Deserialize, Serialize};
use sqlparser::ast::{Expr, Ident, Statement, Value as SqlValue};

/// Internal `Statement::Execute` target name carrying a serialized `PgParsedItem`.
pub const PG_FRONTEND_STMT_MARKER: &str = "__hdb_pg_frontend_v1";

/// Field inside `CREATE TYPE name AS (field type [COLLATE c], ...)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgCompositeFieldSpec {
    /// Column/field name.
    pub name: String,
    /// SQL data type string.
    pub type_sql: String,
    /// Optional collation name.
    pub collation: Option<String>,
}

/// Specification of `CREATE TYPE name ...`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgTypeCreateSpec {
    /// Enum type (`AS ENUM (...)`).
    Enum { labels: Vec<String> },
    /// Forward-declared shell type (`CREATE TYPE t;`).
    Shell,
    /// Base I/O type (`CREATE TYPE t (INPUT = ..., OUTPUT = ...)`).
    Base { options: Vec<(String, String)> },
    /// Composite row type (`CREATE TYPE t AS (col type, ...)`).
    Composite { fields: Vec<PgCompositeFieldSpec> },
    /// Range type (`CREATE TYPE t AS RANGE (SUBTYPE = ..., ...)`).
    Range {
        subtype: String,
        options: Vec<(String, String)>,
    },
}

/// Operation in `ALTER TYPE name ...`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgAlterTypeOp {
    /// `ADD VALUE [IF NOT EXISTS] 'val' [{BEFORE|AFTER} 'ref']`
    AddValue {
        value: String,
        if_not_exists: bool,
        before: Option<String>,
        after: Option<String>,
    },
    /// `RENAME VALUE 'old' TO 'new'`
    RenameValue { old_value: String, new_value: String },
    /// `OWNER TO new_owner`
    OwnerTo { new_owner: String },
    /// `SET SCHEMA new_schema`
    SetSchema { new_schema: String },
    /// `RENAME TO new_name`
    RenameTo { new_name: String },
}

/// Operation in `ALTER DOMAIN name ...`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgAlterDomainOp {
    /// `SET DEFAULT expr`
    SetDefault(String),
    /// `DROP DEFAULT`
    DropDefault,
    /// `SET NOT NULL`
    SetNotNull,
    /// `DROP NOT NULL`
    DropNotNull,
    /// `ADD [CONSTRAINT name] CHECK (expr) [NOT VALID]`
    AddCheck {
        name: Option<String>,
        expr_sql: String,
        not_valid: bool,
    },
    /// `DROP CONSTRAINT [IF EXISTS] name [CASCADE | RESTRICT]`
    DropConstraint {
        name: String,
        if_exists: bool,
        cascade: bool,
    },
    /// `VALIDATE CONSTRAINT name`
    ValidateConstraint(String),
    /// `OWNER TO new_owner`
    OwnerTo(String),
    /// `RENAME TO new_name`
    RenameTo(String),
    /// `RENAME CONSTRAINT old TO new`
    RenameConstraint { old_name: String, new_name: String },
    /// `SET SCHEMA new_schema`
    SetSchema(String),
}

/// Extended PG `ALTER TABLE` action modeled by `PgUtilityDdlPlan::AlterTablePg`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgAlterTableOp {
    /// `INHERIT parent`
    Inherit(String),
    /// `NO INHERIT parent`
    NoInherit(String),
    /// `CLUSTER ON index_name`
    ClusterOn(String),
    /// `SET WITHOUT CLUSTER`
    SetWithoutCluster,
    /// `SET WITHOUT OIDS`
    SetWithoutOids,
    /// `SET LOGGED`
    SetLogged,
    /// `SET UNLOGGED`
    SetUnlogged,
    /// `REPLICA IDENTITY DEFAULT`
    ReplicaIdentityDefault,
    /// `REPLICA IDENTITY FULL`
    ReplicaIdentityFull,
    /// `REPLICA IDENTITY NOTHING`
    ReplicaIdentityNothing,
    /// `REPLICA IDENTITY USING INDEX index_name`
    ReplicaIdentityUsingIndex(String),
    /// `SET (k = v, ...)` at table level
    SetRelOptions(Vec<(String, String)>),
    /// `RESET (k, ...)` at table level
    ResetRelOptions(Vec<String>),
    /// `VALIDATE CONSTRAINT name`
    ValidateConstraint(String),
    /// `ENABLE [REPLICA | ALWAYS] RULE rule_name` (`mode`: `'O'|'R'|'A'`)
    EnableRule { mode: char, rule_name: String },
    /// `DISABLE RULE rule_name`
    DisableRule(String),
    /// `ENABLE [REPLICA | ALWAYS] TRIGGER target`
    EnableTrigger { mode: char, target: String },
    /// `DISABLE TRIGGER target`
    DisableTrigger(String),
    /// `ALTER [COLUMN] col SET COMPRESSION method`
    ColumnSetCompression { column: String, method: String },
    /// `ALTER [COLUMN] col SET (k = v, ...)`
    ColumnSetOptions {
        column: String,
        options: Vec<(String, String)>,
    },
    /// `ALTER [COLUMN] col RESET (k, ...)`
    ColumnResetOptions { column: String, names: Vec<String> },
    /// Explicitly refused unmodeled form (`0A000`): `SET TABLESPACE`,
    /// `SET ACCESS METHOD`, `OF type`, `NOT OF`, `SET GENERATED`, etc.
    UnsupportedForm(String),
}

/// Unified PG 18 DDL/utility logical plan executed cleanly through `Executor`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgUtilityDdlPlan {
    /// `CREATE TYPE ...`
    CreateType {
        name: String,
        spec: PgTypeCreateSpec,
    },
    /// `ALTER TYPE ...`
    AlterType {
        name: String,
        op: PgAlterTypeOp,
    },
    /// Multi-target `DROP TYPE [IF EXISTS] t1, t2 [CASCADE | RESTRICT]`
    DropTypes {
        names: Vec<String>,
        if_exists: bool,
        cascade: bool,
    },
    /// `CREATE DOMAIN ...`
    CreateDomain {
        name: String,
        base_type_sql: String,
        collation: Option<String>,
        default_sql: Option<String>,
        not_null: bool,
        checks: Vec<(Option<String>, String)>,
    },
    /// `ALTER DOMAIN ...`
    AlterDomain {
        name: String,
        op: PgAlterDomainOp,
    },
    /// `DROP DOMAIN [IF EXISTS] d1, ... [CASCADE | RESTRICT]`
    DropDomains {
        names: Vec<String>,
        if_exists: bool,
        cascade: bool,
    },
    /// `CREATE [OR REPLACE] RULE ...`
    CreateRule {
        or_replace: bool,
        name: String,
        event: String,
        table_name: String,
        where_sql: Option<String>,
        instead: bool,
        actions_sql: Vec<String>,
    },
    /// `DROP RULE [IF EXISTS] name ON table [CASCADE | RESTRICT]`
    DropRule {
        name: String,
        table_name: String,
        if_exists: bool,
        cascade: bool,
    },
    /// `CREATE STATISTICS ...`
    CreateStatistics {
        name: Option<String>,
        if_not_exists: bool,
        kinds: Vec<String>,
        columns_sql: Vec<String>,
        table_name: String,
    },
    /// `ALTER STATISTICS ...`
    AlterStatistics {
        name: String,
        target: Option<i32>,
        new_name: Option<String>,
        new_schema: Option<String>,
        owner: Option<String>,
    },
    /// `DROP STATISTICS [IF EXISTS] s1, ... [CASCADE | RESTRICT]`
    DropStatistics {
        names: Vec<String>,
        if_exists: bool,
        cascade: bool,
    },
    /// `CREATE PUBLICATION ...`
    CreatePublication {
        name: String,
        all_tables: bool,
        tables: Vec<String>,
        publish_ops: String,
    },
    /// `ALTER PUBLICATION ...`
    AlterPublication {
        name: String,
        add_tables: Vec<String>,
        drop_tables: Vec<String>,
        set_tables: Option<Vec<String>>,
        all_tables: Option<bool>,
        publish_ops: Option<String>,
        new_name: Option<String>,
        owner: Option<String>,
    },
    /// `DROP PUBLICATION [IF EXISTS] p1, ... [CASCADE | RESTRICT]`
    DropPublication {
        names: Vec<String>,
        if_exists: bool,
        cascade: bool,
    },
    /// `CREATE COLLATION ...`
    CreateCollation {
        name: String,
        if_not_exists: bool,
        provider: Option<String>,
        locale: Option<String>,
        lc_collate: Option<String>,
        lc_ctype: Option<String>,
        deterministic: bool,
        from_collation: Option<String>,
    },
    /// `DROP COLLATION [IF EXISTS] c1, ... [CASCADE | RESTRICT]`
    DropCollation {
        names: Vec<String>,
        if_exists: bool,
        cascade: bool,
    },
    /// `CREATE EXTENSION [IF NOT EXISTS] name [[WITH] SCHEMA s] [VERSION v] [CASCADE]`
    CreateExtension {
        name: String,
        if_not_exists: bool,
        schema: Option<String>,
        version: Option<String>,
        cascade: bool,
    },
    /// `DROP EXTENSION [IF EXISTS] e1, ... [CASCADE | RESTRICT]`
    DropExtensions {
        names: Vec<String>,
        if_exists: bool,
        cascade: bool,
    },
    /// `LOCK [TABLE] ...`
    LockTable {
        tables: Vec<String>,
        mode: String,
        nowait: bool,
    },
    /// `CLUSTER ...`
    Cluster {
        verbose: bool,
        table_name: Option<String>,
        index_name: Option<String>,
    },
    /// Extended `ALTER TABLE` operations parsed by `pg18-parser`.
    AlterTablePg {
        table_name: String,
        if_exists: bool,
        ops: Vec<PgAlterTableOp>,
        /// Optional SQL for standard subclauses mixed in the same multi-action `ALTER TABLE`.
        standard_alter_sql: Option<String>,
    },
}

/// Wrap a parsed `PgUtilityDdlPlan` inside `sqlparser::ast::Statement::Execute` so
/// `Parser::parse() -> Result<Vec<Statement>>` stays API-compatible everywhere.
pub fn encode_marker_statement(plan: &PgUtilityDdlPlan) -> Option<Statement> {
    let payload = serde_json::to_string(plan).ok()?;
    Some(Statement::Execute {
        name: sqlparser::ast::ObjectName(vec![Ident::new(PG_FRONTEND_STMT_MARKER)]),
        parameters: vec![Expr::Value(SqlValue::SingleQuotedString(payload))],
        has_parentheses: false,
        using: Vec::new(),
    })
}

/// Decode a `PgUtilityDdlPlan` carried inside `Statement::Execute` if present.
pub fn decode_marker_statement(
    name: &str,
    parameters: &[Expr],
) -> Option<std::result::Result<PgUtilityDdlPlan, String>> {
    if name != PG_FRONTEND_STMT_MARKER {
        return None;
    }
    let Some(Expr::Value(SqlValue::SingleQuotedString(json))) = parameters.first() else {
        return Some(Err("malformed pg_frontend statement payload".to_string()));
    };
    Some(serde_json::from_str::<PgUtilityDdlPlan>(json).map_err(|e| e.to_string()))
}
