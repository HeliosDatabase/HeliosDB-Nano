//! sprinter 6bc4a4040eb7 (phase B3): schema DDL on a branch.
//!
//! Plan `docs/plans/BRANCH_ISOLATION.md` D4, spec
//! `docs/plans/specs/B3_branch_schema.md`. On a branch:
//!
//! * `CREATE TABLE` / `CREATE TABLE … AS` (and `IF NOT EXISTS`) define the
//!   table in the branch's catalog overlay (`storage::branch_catalog`),
//!   isolated: its rows live on the branch only, its PRIMARY KEY / UNIQUE
//!   rules are the definition's, enforced by the branch view;
//! * `DROP TABLE` (and `IF EXISTS`, and the comma list) writes a tombstone in
//!   the overlay and deletes the branch's own rows of the table — main's
//!   table and rows, and every other branch, are untouched (this was item 1:
//!   a branch `DROP TABLE` dropped main's table);
//! * `ALTER TABLE … ADD COLUMN` (one, or a multi-op statement of nothing but
//!   ADD COLUMNs) computes the new definition exactly as main does,
//!   materializes every row the branch sees into its own overlay under it
//!   (main's rule for an existing row, `storage::row_shape::ColumnFill`) and
//!   writes the definition, isolated — all in one atomic batch;
//! * every OTHER schema statement is refused (SQLSTATE 0A000) before it
//!   changes anything, naming the alternative.
//!
//! [`EmbeddedDatabase::branch_schema_ddl`] is the ONE gate: both DML executor
//! families call it on every plan right after planning (text:
//! `execute_in_transaction_inner_body`; params:
//! `execute_plan_with_params_inner`), and the pre-plan DDL entry points
//! (`CREATE SCHEMA … <elements>`) refuse on a branch themselves. Behind it,
//! the executor's `plan_to_operator` refuses every schema plan that reaches it
//! on a branch ([`schema_statement_name`]), and main's catalog mutators refuse
//! a branch session (`StorageEngine::refuse_main_catalog_write_on_branch`) —
//! three layers, so a path that slips past one still fails closed.
//!
//! DDL on this engine is not transactional, on main or on a branch: a branch
//! DDL applies at once. Inside a transaction it is refused when the
//! transaction already wrote the table on the branch (its staged rows would
//! commit under a definition they were not written for).
//!
//! # A schema statement runs on the branch alone (B3 fix pass)
//!
//! Every branch DDL that is not a no-op holds the branch's exclusive section
//! ([`crate::storage::BranchDrains::exclusive`]) for its whole duration (a
//! `CREATE TABLE … AS` through its population): other statements on the branch
//! finish first, new ones wait for it, and a `CREATE BRANCH … PARENT` of the
//! branch waits too. It re-reads what it decided on, and refuses:
//!
//! * 55006, a table another open transaction has staged writes of: those rows
//!   would commit under a definition they were not written for;
//! * 55006, a table an unfinished MERGE BRANCH into this branch is changing.
//!
//! A live descendant, through merged branches too, reads through the branch, so it
//! first becomes self-contained for the table: every row it sees and the definition
//! go into its own overlay, marked as copies, on its own, in chunks
//! (`StorageEngine::freeze_table_into_children`, phase B4), under the descendant's
//! own writer lock on the table. 55006 when it cannot be alone within the budget, or
//! holds staged writes of the table.
//!
//! On MAIN, [`EmbeddedDatabase::main_ddl_statement_guard`] takes the tables a schema
//! statement names exclusively (spec R5.1, `storage::table_locks`) for its whole
//! duration: writers wait for it, it waits for them, and a merge takes the same locks.
//! Before them it enters the fork fence (phase B4, `storage::branch_freeze`,
//! "Definitions"), so a new branch of main is wholly before or after it. It refuses
//! (55006) one on a table an unfinished merge holds, which is what outlives a crash,
//! when nobody holds a lock. Past that check the statement is not refused again: a
//! merge is waiting for its lock, and a refusal half way would tear what it already
//! did. The catalog funnels take the same locks and refuse only what no statement
//! guard above them looked at (`StorageEngine::main_catalog_write`), so a route that
//! does not come through a planned statement is covered too.
//!
//! Plans carry schemas, so a branch session neither reads nor fills the
//! shared SQL-text-keyed plan caches (`EmbeddedDatabase::current_schema_is_set`).

use crate::sql::logical_plan::{ColumnDef, LogicalPlan};
use crate::storage::branch_catalog::{
    added_column, derive_unique_rules, fresh_table_incarnation, known_incarnation, BranchAddedColumn,
    BranchTableDefinition, BranchTableRecord, BranchTableResolution, BranchTableState, MainDdlGuard,
};
use crate::storage::row_shape::ColumnFill;
use crate::storage::table_locks::{BoundLockOwner, ExclusiveTableLocks, StatementLockScope};
use crate::storage::{BranchExclusiveGuard, BranchView, StorageEngine, Transaction, BRANCH_DRAIN_TIMEOUT};
use crate::{sql, EmbeddedDatabase, Error, Result, Schema, Value};
use rocksdb::WriteBatch;
use std::sync::Arc;

/// What a branch does with one plan.
enum BranchDdl<'p> {
    /// Not a schema statement: it runs as it would anyway.
    NotSchema,
    /// A schema statement the branch catalog does not scope: refused.
    Refuse(&'static str),
    /// `CREATE TABLE`.
    CreateTable,
    /// `CREATE TABLE … AS` / `SELECT … INTO`.
    CreateTableAs {
        name: &'p str,
        column_names: &'p [String],
        if_not_exists: bool,
        query: &'p LogicalPlan,
        with_data: bool,
    },
    /// `DROP TABLE` (one, or the comma list): (name, IF EXISTS).
    DropTables(Vec<(&'p str, bool, bool)>),
    /// `ALTER TABLE t ADD COLUMN …` (every op of the statement): the table and
    /// (column, IF NOT EXISTS) in statement order.
    AddColumns {
        table: &'p str,
        columns: Vec<(&'p ColumnDef, bool)>,
    },
}

/// What `ALTER TABLE t ADD COLUMN …` makes of a table on a branch.
struct AddColumnsPlan {
    /// The table's schema as the branch sees it now.
    current: Schema,
    /// The definition it derives from.
    base: BranchTableDefinition,
    /// The level's own record of the table, if it has one.
    own: Option<Arc<BranchTableRecord>>,
    /// The new schema.
    schema: Schema,
    /// The columns the statement really adds.
    added: Vec<BranchAddedColumn>,
}

/// sprinter 6bc4a4040eb7 (phase B3): the name of every SCHEMA statement — a
/// plan that changes a catalog — for the refusals. `None` for everything
/// else: queries and DML, `TRUNCATE` (a branch empties its own view — B2),
/// the branch statements themselves, transaction control, the accept-and-
/// ignore no-ops (`CREATE EXTENSION` of an unknown extension, `DROP
/// EXTENSION`), and `CREATE` / `REFRESH MATERIALIZED VIEW`, which phase B2
/// already refuses on a branch with its own marker before anything is
/// written, and whose handlers take the statement guard themselves
/// (`sql::executor::phase3`).
pub fn schema_statement_name(plan: &LogicalPlan) -> Option<&'static str> {
    Some(match plan {
        LogicalPlan::CreateTable { .. } => "CREATE TABLE",
        LogicalPlan::CreateTableAs { .. } => "CREATE TABLE … AS",
        LogicalPlan::DropTable { .. } | LogicalPlan::DropTableCascade { .. } => "DROP TABLE",
        LogicalPlan::DropMulti { drops } => return drops.iter().find_map(schema_statement_name).or(Some("DROP")),
        LogicalPlan::AlterTableAddColumn { .. } => "ALTER TABLE … ADD COLUMN",
        LogicalPlan::AlterTableMulti { operations } => {
            return operations
                .iter()
                .find(|op| !matches!(op, LogicalPlan::AlterTableAddColumn { .. }))
                .and_then(schema_statement_name)
                .or(Some("ALTER TABLE"))
        }
        LogicalPlan::AlterTableDropColumn { .. } => "ALTER TABLE … DROP COLUMN",
        LogicalPlan::AlterTableRenameColumn { .. } => "ALTER TABLE … RENAME COLUMN",
        LogicalPlan::AlterTableRename { .. } => "ALTER TABLE … RENAME TO",
        LogicalPlan::AlterTableSetSchema { .. } => "ALTER TABLE … SET SCHEMA",
        LogicalPlan::AlterTableAlterColumnNullability { .. } => "ALTER TABLE … ALTER COLUMN … NOT NULL",
        LogicalPlan::AlterTableAlterColumn { .. } => "ALTER TABLE … ALTER COLUMN",
        LogicalPlan::AlterColumnStorage { .. } => "ALTER TABLE … ALTER COLUMN … SET STORAGE",
        LogicalPlan::AlterTableAddForeignKey { .. } => "ALTER TABLE … ADD FOREIGN KEY",
        LogicalPlan::AlterTableAddUnique { .. } => "ALTER TABLE … ADD CONSTRAINT … UNIQUE",
        LogicalPlan::AlterTableAddPrimaryKey { .. } => "ALTER TABLE … ADD PRIMARY KEY",
        LogicalPlan::AlterTableAddCheck { .. } => "ALTER TABLE … ADD CONSTRAINT … CHECK",
        LogicalPlan::AlterTableAlterConstraintEnforcement { .. } => "ALTER TABLE … ALTER CONSTRAINT",
        LogicalPlan::AlterTableDropConstraint { .. } => "ALTER TABLE … DROP CONSTRAINT",
        LogicalPlan::CreateIndex { .. } => "CREATE INDEX",
        LogicalPlan::DropIndex { .. } => "DROP INDEX",
        LogicalPlan::CreateSequence { .. } => "CREATE SEQUENCE",
        LogicalPlan::AlterSequence(_) => "ALTER SEQUENCE",
        LogicalPlan::DropSequence { .. } => "DROP SEQUENCE",
        LogicalPlan::CreateEnumType { .. } => "CREATE TYPE",
        LogicalPlan::DropEnumType { .. } => "DROP TYPE",
        LogicalPlan::PgUtilityDdl(plan) => {
            use crate::sql::pg_frontend::stmt::PgUtilityDdlPlan as Pg;
            match plan {
                Pg::CreateType { .. } => "CREATE TYPE",
                Pg::AlterType { .. } => "ALTER TYPE",
                Pg::DropTypes { .. } => "DROP TYPE",
                Pg::CreateDomain { .. } => "CREATE DOMAIN",
                Pg::AlterDomain { .. } => "ALTER DOMAIN",
                Pg::DropDomains { .. } => "DROP DOMAIN",
                Pg::CreateRule { .. } => "CREATE RULE",
                Pg::DropRule { .. } => "DROP RULE",
                Pg::CreateStatistics { .. } => "CREATE STATISTICS",
                Pg::AlterStatistics { .. } => "ALTER STATISTICS",
                Pg::DropStatistics { .. } => "DROP STATISTICS",
                Pg::CreatePublication { .. } => "CREATE PUBLICATION",
                Pg::AlterPublication { .. } => "ALTER PUBLICATION",
                Pg::DropPublication { .. } => "DROP PUBLICATION",
                Pg::CreateCollation { .. } => "CREATE COLLATION",
                Pg::DropCollation { .. } => "DROP COLLATION",
                Pg::AlterTablePg { .. } => "ALTER TABLE",
                Pg::CreateExtension { name, .. } if name.eq_ignore_ascii_case("hdb_code") => {
                    "CREATE EXTENSION hdb_code"
                }
                Pg::CreateExtension { .. } | Pg::DropExtensions { .. } | Pg::LockTable { .. } | Pg::Cluster { .. } => {
                    return None
                }
            }
        }
        LogicalPlan::CreateSchema { .. } => "CREATE SCHEMA",
        LogicalPlan::DropSchema { .. } => "DROP SCHEMA",
        // `hdb_code` creates the code-graph tables in main's catalog; every
        // other name is an accept-and-ignore no-op.
        LogicalPlan::CreateExtension { name, .. } if name == "hdb_code" => "CREATE EXTENSION hdb_code",
        LogicalPlan::DropMaterializedView { .. } => "DROP MATERIALIZED VIEW",
        LogicalPlan::AlterMaterializedView { .. } => "ALTER MATERIALIZED VIEW",
        LogicalPlan::CreateView { .. } => "CREATE VIEW",
        LogicalPlan::DropView { .. } => "DROP VIEW",
        LogicalPlan::CreateTrigger { .. } => "CREATE TRIGGER",
        LogicalPlan::DropTrigger { .. } => "DROP TRIGGER",
        LogicalPlan::CreateFunction { .. } => "CREATE FUNCTION",
        LogicalPlan::CreateProcedure { .. } => "CREATE PROCEDURE",
        LogicalPlan::DropFunction { .. } => "DROP FUNCTION",
        LogicalPlan::DropProcedure { .. } => "DROP PROCEDURE",
        LogicalPlan::CreateRole { .. } => "CREATE ROLE",
        LogicalPlan::AlterRole { .. } => "ALTER ROLE",
        LogicalPlan::DropRole { .. } => "DROP ROLE",
        LogicalPlan::GrantPrivileges { .. } => "GRANT",
        LogicalPlan::RevokePrivileges { .. } => "REVOKE",
        LogicalPlan::AccessControl(stmt) => match stmt.as_ref() {
            crate::privileges::statement::AccessStatement::Grant(_)
            | crate::privileges::statement::AccessStatement::GrantRole { .. } => "GRANT",
            crate::privileges::statement::AccessStatement::Revoke(_)
            | crate::privileges::statement::AccessStatement::RevokeRole { .. } => "REVOKE",
            crate::privileges::statement::AccessStatement::AlterOwner { .. } => "ALTER OWNER",
            crate::privileges::statement::AccessStatement::RenameRole { .. }
            | crate::privileges::statement::AccessStatement::SetRoleLimits { .. }
            | crate::privileges::statement::AccessStatement::ResetRoleLimits { .. } => "ALTER ROLE",
            crate::privileges::statement::AccessStatement::SetRole(_)
            | crate::privileges::statement::AccessStatement::SetSessionAuthorization(_) => return None,
        },
        LogicalPlan::RowSecurity(command) => command.tag(),
        _ => return None,
    })
}

/// sprinter 6bc4a4040eb7 (B3 fix pass, spec R5.1): the tables a schema plan changes:
/// what it locks exclusively, and what is refused when an unfinished MERGE BRANCH into
/// main is changing it. `DROP INDEX` names an index, resolved here through main's index
/// registry. Foreign-key DDL also holds the table on the other end, which it validates
/// against or whose reverse-FK answer it changes. `CREATE TABLE IF NOT EXISTS` of a
/// table that exists is a no-op and takes nothing (the funnel takes it if the table
/// went away meanwhile). Every plan that names no table is not listed: it cannot touch
/// a merge's rows, and it reads no rows it rewrites.
fn schema_plan_tables(storage: &StorageEngine, plan: &LogicalPlan) -> Vec<String> {
    match plan {
        LogicalPlan::CreateTable {
            name,
            if_not_exists,
            constraints,
            ..
        } => {
            if *if_not_exists && storage.catalog().main_table_exists(name).unwrap_or(false) {
                return Vec::new();
            }
            let mut tables = vec![name.clone()];
            tables.extend(constraints.iter().filter_map(|constraint| match constraint {
                crate::sql::logical_plan::TableConstraint::ForeignKey { references_table, .. } => {
                    Some(references_table.clone())
                }
                _ => None,
            }));
            tables
        }
        LogicalPlan::CreateTableAs { name, .. } => vec![name.clone()],
        // A drop takes the table's partition children with it, in writes of its
        // own (B3 third fix pass): they are refused or held here, up front, never
        // half way through the drop. And the tables on the other end of its foreign
        // keys: a parent's DELETE reads what references it.
        LogicalPlan::DropTable { name, .. } | LogicalPlan::DropTableCascade { name, .. } => {
            let mut tables = storage.catalog().with_partition_descendants(vec![name.clone()]);
            let neighbours: Vec<String> = tables.iter().flat_map(|table| fk_neighbours(storage, table)).collect();
            tables.extend(neighbours);
            tables
        }
        LogicalPlan::DropMulti { drops } => drops
            .iter()
            .flat_map(|drop| schema_plan_tables(storage, drop))
            .collect(),
        LogicalPlan::AlterTableMulti { operations } => operations
            .iter()
            .flat_map(|operation| schema_plan_tables(storage, operation))
            .collect(),
        // These clauses also replace inbound foreign-key records. Lock their
        // owners before loading those records, or a concurrent ALTER of a child
        // can be overwritten by the parent's stale copy at publication.
        LogicalPlan::AlterTableDropColumn { table_name, .. }
        | LogicalPlan::AlterTableRenameColumn { table_name, .. } => {
            let mut tables = vec![table_name.clone()];
            tables.extend(fk_neighbours(storage, table_name));
            tables
        }
        LogicalPlan::AlterTableAddColumn { table_name, .. }
        | LogicalPlan::AlterTableAlterColumnNullability { table_name, .. }
        | LogicalPlan::AlterTableAlterColumn { table_name, .. }
        | LogicalPlan::AlterColumnStorage { table_name, .. }
        | LogicalPlan::AlterTableAddUnique { table_name, .. }
        | LogicalPlan::AlterTableAddPrimaryKey { table_name, .. }
        | LogicalPlan::AlterTableAddCheck { table_name, .. }
        | LogicalPlan::AlterTableAlterConstraintEnforcement { table_name, .. }
        | LogicalPlan::CreateIndex { table_name, .. }
        | LogicalPlan::CreateTrigger { table_name, .. }
        | LogicalPlan::AlterTableSetSchema { table_name, .. } => vec![table_name.clone()],
        LogicalPlan::DropMaterializedView { name, .. } | LogicalPlan::AlterMaterializedView { name, .. } => {
            vec![crate::storage::MaterializedViewCatalog::mv_data_table_name(name)]
        }
        LogicalPlan::DropTrigger { table_name, .. } => table_name.iter().cloned().collect(),
        // It validates its rows against the parent's keys, and a parent's DELETE must
        // not take one away meanwhile.
        LogicalPlan::AlterTableAddForeignKey {
            table_name,
            references_table,
            ..
        } => vec![table_name.clone(), references_table.clone()],
        LogicalPlan::AlterTableDropConstraint { table_name, .. } => {
            let mut tables = vec![table_name.clone()];
            tables.extend(fk_neighbours(storage, table_name));
            tables
        }
        // The children's constraint records name the table, and move with it.
        LogicalPlan::AlterTableRename {
            table_name,
            new_table_name,
        } => {
            let mut tables = vec![table_name.clone(), new_table_name.clone()];
            tables.extend(fk_neighbours(storage, table_name));
            tables
        }
        // CASCADE takes every member with it.
        LogicalPlan::DropSchema { names, .. } => storage.catalog().with_partition_descendants(
            names
                .iter()
                .filter_map(|name| storage.catalog().schema_members(name).ok())
                .flatten()
                .collect(),
        ),
        LogicalPlan::DropIndex { name, .. } => storage
            .catalog()
            .get_index_definition(name)
            .ok()
            .flatten()
            .map(|definition| definition.table_name)
            .into_iter()
            .collect(),
        _ => Vec::new(),
    }
}

/// The tables on the other end of `table`'s foreign keys, in both directions (spec
/// R5.1). Asked only by schema statements, and from the catalog's caches.
fn fk_neighbours(storage: &StorageEngine, table: &str) -> Vec<String> {
    let catalog = storage.catalog();
    let mut tables: Vec<String> = catalog
        .load_table_constraints(table)
        .map(|constraints| {
            constraints
                .foreign_keys
                .iter()
                .map(|fk| fk.references_table.clone())
                .collect()
        })
        .unwrap_or_default();
    if let Ok(referencing) = catalog.get_referencing_fks(table) {
        tables.extend(referencing.into_iter().map(|fk| fk.table_name));
    }
    tables
}

fn table_drop_requests(plan: &LogicalPlan) -> Option<Vec<(&str, bool, bool)>> {
    match plan {
        LogicalPlan::DropTable { name, if_exists } => Some(vec![(name, *if_exists, false)]),
        LogicalPlan::DropTableCascade { name, if_exists } => Some(vec![(name, *if_exists, true)]),
        LogicalPlan::DropMulti { drops } => drops
            .iter()
            .map(table_drop_requests)
            .collect::<Option<Vec<_>>>()
            .map(|sets| sets.into_iter().flatten().collect()),
        _ => None,
    }
}

/// Classify `plan` for a statement on a branch.
fn classify(plan: &LogicalPlan) -> BranchDdl<'_> {
    match plan {
        LogicalPlan::CreateTable { .. } => BranchDdl::CreateTable,
        LogicalPlan::CreateTableAs {
            name,
            column_names,
            if_not_exists,
            query,
            with_data,
        } => BranchDdl::CreateTableAs {
            name,
            column_names,
            if_not_exists: *if_not_exists,
            query,
            with_data: *with_data,
        },
        LogicalPlan::DropTable { name, if_exists } => BranchDdl::DropTables(vec![(name.as_str(), *if_exists, false)]),
        LogicalPlan::DropTableCascade { name, if_exists } => {
            BranchDdl::DropTables(vec![(name.as_str(), *if_exists, true)])
        }
        LogicalPlan::DropMulti { drops } => {
            let mut tables = Vec::with_capacity(drops.len());
            for drop in drops {
                match drop {
                    LogicalPlan::DropTable { name, if_exists } => tables.push((name.as_str(), *if_exists, false)),
                    LogicalPlan::DropTableCascade { name, if_exists } => tables.push((name.as_str(), *if_exists, true)),
                    other => return BranchDdl::Refuse(schema_statement_name(other).unwrap_or("DROP")),
                }
            }
            BranchDdl::DropTables(tables)
        }
        LogicalPlan::AlterTableAddColumn {
            table_name,
            column_def,
            if_not_exists,
        } => add_columns(std::iter::once((table_name.as_str(), column_def, *if_not_exists))),
        LogicalPlan::AlterTableMulti { operations } => {
            let mut adds = Vec::with_capacity(operations.len());
            for op in operations {
                match op {
                    LogicalPlan::AlterTableAddColumn {
                        table_name,
                        column_def,
                        if_not_exists,
                    } => adds.push((table_name.as_str(), column_def, *if_not_exists)),
                    other => return BranchDdl::Refuse(schema_statement_name(other).unwrap_or("ALTER TABLE")),
                }
            }
            add_columns(adds.into_iter())
        }
        other => match schema_statement_name(other) {
            Some(statement) => BranchDdl::Refuse(statement),
            None => BranchDdl::NotSchema,
        },
    }
}

/// `ADD COLUMN`s of one table, each column a plain one: an inline PRIMARY KEY
/// / UNIQUE is a constraint (the planner desugars them into their own ops,
/// which refuse; a flag that survived on the column is refused here too).
fn add_columns<'p>(adds: impl Iterator<Item = (&'p str, &'p ColumnDef, bool)>) -> BranchDdl<'p> {
    let mut table: Option<&'p str> = None;
    let mut columns = Vec::new();
    for (name, column, if_not_exists) in adds {
        if column.primary_key {
            return BranchDdl::Refuse("ALTER TABLE … ADD COLUMN … PRIMARY KEY");
        }
        if column.unique {
            return BranchDdl::Refuse("ALTER TABLE … ADD COLUMN … UNIQUE");
        }
        match table {
            None => table = Some(name),
            Some(first) if first == name => {}
            Some(_) => return BranchDdl::Refuse("ALTER TABLE of several tables"),
        }
        columns.push((column, if_not_exists));
    }
    match table {
        Some(table) => BranchDdl::AddColumns { table, columns },
        None => BranchDdl::NotSchema,
    }
}

/// The chain of a view's PARENT level (the view's chain without its own
/// level) — where a level's first entry for a table takes its
/// `parent_fingerprint` from.
pub(crate) fn parent_chain<'v>(view: &'v BranchView<'_>) -> &'v [u64] {
    view.chain().split_last().map_or(&[][..], |(_, parents)| parents)
}

impl EmbeddedDatabase {
    /// sprinter 6bc4a4040eb7 (phase B3): THE branch DDL gate — see the module
    /// docs. `Ok(None)`: not on a branch (one thread-local read), or `plan` is
    /// not a schema statement; run it as usual. `Ok(Some(rows))`: the
    /// statement was applied to the branch's catalog overlay. `Err`: refused
    /// (0A000 for a schema statement a branch does not scope) or failed —
    /// before anything changed, unless said otherwise.
    ///
    /// `txn` is the transaction the statement runs in (the text family's
    /// implicit or explicit one, the params family's session transaction);
    /// `original_sql` the statement text (the `PARTITION OF` detection); `params`
    /// the statement's bound parameters (a `CREATE TABLE … AS` source may use them).
    pub(crate) fn branch_schema_ddl(
        &self,
        plan: &LogicalPlan,
        txn: Option<&Transaction>,
        original_sql: Option<&str>,
        params: &[Value],
    ) -> Result<Option<u64>> {
        if !self.storage.is_branch_active() {
            return Ok(None);
        }
        let ddl = classify(plan);
        if matches!(ddl, BranchDdl::NotSchema) {
            return Ok(None);
        }
        // A binding whose branch was dropped or merged is refused (3D000)
        // rather than read as main.
        let Some(view) = self.storage.branch_view()? else {
            return Ok(None);
        };
        if let BranchDdl::Refuse(statement) = ddl {
            return Err(Error::branch_schema_unsupported(statement, view.name()));
        }
        let rows = match ddl {
            BranchDdl::NotSchema | BranchDdl::Refuse(_) => return Ok(None),
            BranchDdl::CreateTable => self.branch_create_table(&view, plan, txn, original_sql)?,
            BranchDdl::CreateTableAs {
                name,
                column_names,
                if_not_exists,
                query,
                with_data,
            } => {
                self.branch_create_table_as(&view, name, column_names, if_not_exists, query, with_data, txn, params)?
            }
            BranchDdl::DropTables(targets) => self.branch_drop_tables(&view, &targets, txn)?,
            BranchDdl::AddColumns { table, columns } => self.branch_add_columns(&view, table, &columns, txn)?,
        };
        Ok(Some(rows))
    }

    /// sprinter 6bc4a4040eb7 (phase B3): refuse (0A000) a pre-plan schema
    /// entry point (`CREATE SCHEMA … CREATE TABLE …`) on a branch, before it
    /// runs any of its parts.
    pub(crate) fn refuse_schema_entry_on_branch(&self, statement: &str) -> Result<()> {
        if !self.storage.is_branch_active() {
            return Ok(());
        }
        let name = self
            .storage
            .active_branch()
            .map_or_else(|| "?".to_string(), |binding| binding.name.clone());
        Err(Error::branch_schema_unsupported(statement, &name))
    }

    /// sprinter 6bc4a4040eb7 (B3 second fix pass, spec R5.1): a schema statement on
    /// main starts: it holds its tables exclusively until the guard drops, and is
    /// refused (55006) when it touches a table an unfinished merge holds. `None` for
    /// anything else, and on a branch, whose own statements answer to
    /// `branch_schema_ddl`. Both executor families and the query path hold this for
    /// the statement's whole duration. A statement in a transaction binds it first
    /// (`bind_statement_transaction`), so it counts as that transaction's.
    pub(crate) fn main_ddl_statement_guard(&self, plan: &LogicalPlan) -> Result<Option<MainDdlGuard>> {
        if self.storage.is_branch_active() {
            return Ok(None);
        }
        let Some(statement) = schema_statement_name(plan) else {
            return Ok(None);
        };
        let schema_members = if let LogicalPlan::DropSchema {
            names, cascade: true, ..
        } = plan
        {
            let mut members = Vec::new();
            for name in names {
                members.extend(self.storage.catalog().schema_members(name)?);
            }
            Some(members)
        } else {
            None
        };
        let requested = schema_members
            .as_ref()
            .map(|members| members.iter().map(|name| (name.as_str(), true, true)).collect())
            .or_else(|| table_drop_requests(plan));
        let tables = if let Some(requested) = requested {
            let catalog = self.storage.catalog();
            let targets = catalog.collect_main_drop_targets(&requested)?;
            catalog.main_drop_table_owners(&targets)?
        } else {
            let tables = schema_plan_tables(&self.storage, plan);
            if statement.starts_with("ALTER TABLE") || statement == "CREATE TABLE" {
                self.storage.catalog().main_constraint_result_owners(tables)?
            } else {
                tables
            }
        };
        let tables: Vec<&str> = tables.iter().map(String::as_str).collect();
        self.storage.enter_main_statement(&tables, statement).map(Some)
    }

    /// Spec R5.1: may this statement write, or hold locks for a statement inside it?
    /// One discriminant match, so a read pays nothing else.
    #[inline]
    pub(crate) fn plan_may_write(plan: &LogicalPlan) -> bool {
        matches!(
            plan,
            LogicalPlan::Insert { .. }
                | LogicalPlan::InsertSelect { .. }
                | LogicalPlan::Update { .. }
                | LogicalPlan::Delete { .. }
                | LogicalPlan::Truncate { .. }
                | LogicalPlan::TruncateTables { .. }
                | LogicalPlan::CopyFile { to: false, .. }
                | LogicalPlan::Call { .. }
                | LogicalPlan::MergeInto { .. }
                | LogicalPlan::Do { .. }
                | LogicalPlan::MergeBranch { .. }
        ) || schema_statement_name(plan).is_some()
    }

    /// Spec R5.1: the statement on this thread acts for `txn`, or with none given for
    /// this caller's own global transaction, so what it locks stays locked until that
    /// transaction ends. With neither it binds nothing: the statement's own scope is
    /// the owner. Under `execute()`'s in-transaction branch (`GLOBAL_TXN_LOCK_HELD`)
    /// the slot cannot be locked, and that branch bound it already.
    pub(crate) fn bind_statement_transaction(&self, txn: Option<&Transaction>) -> BoundLockOwner {
        match txn {
            Some(txn) => txn.bind_table_locks(),
            None if self.global_txn_visible() && !crate::GLOBAL_TXN_LOCK_HELD.with(std::cell::Cell::get) => {
                let guard = self.lock_owned_global_txn();
                guard
                    .as_ref()
                    .and_then(|slot| slot.as_ref())
                    .map_or_else(BoundLockOwner::inert, Transaction::bind_table_locks)
            }
            None => BoundLockOwner::inert(),
        }
    }

    /// Spec R5.1: the locks a statement takes from its plan, before it reads anything
    /// it will change: its target table shared, on its branch's level; TRUNCATE's
    /// exclusive, since it empties the table whole. They stay until the scope's end,
    /// or the transaction's when one is bound. Schema statements take theirs through
    /// `main_ddl_statement_guard` and `branch_schema_ddl`, and a merge its own.
    #[inline]
    pub(crate) fn statement_table_locks(&self, plan: &LogicalPlan) -> Result<StatementLockScope<'_>> {
        let scope = self.storage.table_locks().statement_scope();
        self.partition_lock_noted(&scope)?;
        match plan {
            LogicalPlan::Update {
                table_name,
                assignments,
                ..
            }
            | LogicalPlan::Insert {
                table_name,
                on_conflict: Some(crate::sql::logical_plan::OnConflictAction::DoUpdate { assignments, .. }),
                ..
            } => {
                let columns: Vec<String> = assignments.iter().map(|(name, _)| name.clone()).collect();
                let tables = self.fk_update_lock_tables(table_name, &columns)?;
                let level = self.storage.statement_lock_level();
                if tables.is_empty() {
                    scope.lock_shared(level, table_name)?;
                } else {
                    for table in &tables {
                        scope.lock_exclusive(level, table, "FK ON UPDATE")?;
                    }
                }
                // A newly declared incoming FK between discovery and locking
                // must not turn into an unprotected child write. No row was
                // staged yet; refuse for a retry under the current graph.
                if self
                    .fk_update_lock_tables(table_name, &columns)?
                    .iter()
                    .any(|table| !tables.contains(table))
                {
                    return Err(Error::concurrent_update(table_name));
                }
            }
            LogicalPlan::Insert { table_name, .. } | LogicalPlan::InsertSelect { table_name, .. } => {
                scope.lock_shared(self.storage.statement_lock_level(), table_name)?;
            }
            LogicalPlan::Delete { table_name, .. } => {
                let level = self.storage.statement_lock_level();
                let tables = self.cascade_lock_tables(table_name)?;
                if tables.is_empty() {
                    scope.lock_shared(level, table_name)?;
                } else {
                    for table in &tables {
                        scope.lock_exclusive(level, table, "FK ON DELETE")?;
                    }
                }
                if self
                    .cascade_lock_tables(table_name)?
                    .iter()
                    .any(|table| !tables.contains(table))
                {
                    return Err(Error::concurrent_update(table_name));
                }
            }
            LogicalPlan::Truncate { table_name } => {
                let targets = crate::sql::truncate_plan::expand_truncate_targets(
                    &self.storage,
                    std::slice::from_ref(table_name),
                    false,
                )?;
                let mut refs: Vec<&str> = targets.iter().map(String::as_str).collect();
                refs.sort_unstable();
                refs.dedup();
                let level = self.storage.statement_lock_level();
                for table in refs {
                    scope.lock_exclusive(level, table, "TRUNCATE")?;
                }
            }
            LogicalPlan::TruncateTables {
                table_names, cascade, ..
            } => {
                let targets = crate::sql::truncate_plan::expand_truncate_targets(&self.storage, table_names, *cascade)?;
                let mut refs: Vec<&str> = targets.iter().map(String::as_str).collect();
                refs.sort_unstable();
                refs.dedup();
                let level = self.storage.statement_lock_level();
                for table in refs {
                    scope.lock_exclusive(level, table, "TRUNCATE")?;
                }
            }
            LogicalPlan::CopyFile {
                table_name: Some(table_name),
                to: false,
                ..
            } => {
                let level = self.storage.statement_lock_level();
                scope.lock_shared(level, table_name)?;
            }
            _ => {}
        }
        Ok(scope)
    }

    /// sprinter 6bc4a4040eb7 (B3 second and third fix passes): a statement that
    /// arrived on a query route. A schema statement is the same statement there:
    /// on a branch it applies to the branch's catalog (`true`: done, no rows; it
    /// used to reach the executor's backstop and get a wrong 0A000), on main it holds
    /// its tables and is checked like both executor families' (`Some` guard, to hold
    /// for the rest of the statement, whose plan must not go in the plan cache: a hit
    /// would skip all this). `(None, false)` for anything else.
    pub(crate) fn schema_statement_on_query_path(
        &self,
        plan: &LogicalPlan,
        txn: Option<&Transaction>,
        sql: &str,
    ) -> Result<(Option<MainDdlGuard>, bool)> {
        if let LogicalPlan::MergeBranch {
            source,
            target,
            options,
        } = plan
        {
            self.execute_merge_branch_with_fk_policy(source, target, options)?;
            return Ok((None, true));
        }
        // Spec R5.1: a TRUNCATE arriving here is `ddl::handle_truncate`'s, which writes
        // at once. Its guard ends with the statement, and this keeps its plan out of
        // the plan cache, whose hit would skip the lock.
        match plan {
            LogicalPlan::Truncate { table_name } => {
                let bound = self.bind_statement_transaction(txn);
                let targets = crate::sql::truncate_plan::expand_truncate_targets(
                    &self.storage,
                    std::slice::from_ref(table_name),
                    false,
                )?;
                let mut refs: Vec<&str> = targets.iter().map(String::as_str).collect();
                refs.sort_unstable();
                refs.dedup();
                let level = self.storage.statement_lock_level();
                let locks = self.storage.lock_tables_exclusive(level, &refs, "TRUNCATE")?;
                return Ok((Some(MainDdlGuard::holding(locks, bound)), false));
            }
            LogicalPlan::TruncateTables {
                table_names, cascade, ..
            } => {
                let bound = self.bind_statement_transaction(txn);
                let targets = crate::sql::truncate_plan::expand_truncate_targets(&self.storage, table_names, *cascade)?;
                let mut refs: Vec<&str> = targets.iter().map(String::as_str).collect();
                refs.sort_unstable();
                refs.dedup();
                let level = self.storage.statement_lock_level();
                let locks = self.storage.lock_tables_exclusive(level, &refs, "TRUNCATE")?;
                return Ok((Some(MainDdlGuard::holding(locks, bound)), false));
            }
            _ => {}
        }
        if schema_statement_name(plan).is_none() {
            return Ok((None, false));
        }
        let bound = self.bind_statement_transaction(txn);
        let guard = self.main_ddl_statement_guard(plan)?;
        // No parameters on this route: a `CREATE TABLE … AS` arriving with some is
        // handed to `execute_plan_with_params`, with them, before it gets here.
        let handled = self.branch_schema_ddl(plan, txn, Some(sql), &[])?.is_some();
        Ok((guard.map(|guard| guard.bound_to(bound)), handled))
    }

    /// sprinter 6bc4a4040eb7 (B3 fix pass): this schema statement runs on the
    /// branch alone until the guard drops. See the module docs.
    pub(crate) fn branch_ddl_section(&self, view: &BranchView<'_>) -> Result<BranchExclusiveGuard> {
        self.storage
            .branch_drains()
            .exclusive(view.branch_id(), view.name(), BRANCH_DRAIN_TIMEOUT)
    }

    /// The refusals of a schema statement that is not a no-op, inside its
    /// exclusive section: this transaction's own staged writes of `table`,
    /// another transaction's staged writes of `table`, and an unfinished merge into
    /// the branch that is changing `table`. Then the table's writer lock on this level
    /// (spec R5.1), for the statement: the section already keeps other statements out,
    /// and what is left to wait for is a transaction that holds the table with nothing
    /// staged. Then, under it, what the branch's live descendants read of `table` is
    /// made theirs (phase B4): nothing below this changes anything they see.
    pub(crate) fn branch_ddl_preflight(
        &self,
        view: &BranchView<'_>,
        txn: Option<&Transaction>,
        table: &str,
        statement: &str,
    ) -> Result<ExclusiveTableLocks> {
        self.refuse_branch_ddl_after_writes(view, txn, table, statement)?;
        if crate::storage::branch_view::pending_writers(self.storage.instance_id(), view.branch_id(), table) > 0 {
            return Err(Error::branch_table_busy(table, view.name()));
        }
        self.storage.refuse_ddl_on_merging_table(view.branch_id(), table)?;
        let locks = self
            .storage
            .lock_tables_exclusive(view.branch_id(), &[table], statement)?;
        self.storage.freeze_table_into_children(view.branch_id(), table)?;
        Ok(locks)
    }

    /// A branch DDL on `table` is refused when the transaction it runs in has
    /// already staged writes of `table` on the branch: they would commit under
    /// a definition they were not written for (DDL applies at once). With no
    /// session transaction, the embedded handle's global one is asked — never
    /// by taking its lock when this thread already holds it.
    pub(crate) fn refuse_branch_ddl_after_writes(
        &self,
        view: &BranchView<'_>,
        txn: Option<&Transaction>,
        table: &str,
        statement: &str,
    ) -> Result<()> {
        let wrote = match txn {
            Some(txn) => view.has_staged_writes(txn, table),
            None if self.global_txn_visible() && !crate::GLOBAL_TXN_LOCK_HELD.with(std::cell::Cell::get) => {
                let guard = self.lock_owned_global_txn();
                guard
                    .as_ref()
                    .and_then(|slot| slot.as_ref())
                    .is_some_and(|txn| view.has_staged_writes(txn, table))
            }
            None => false,
        };
        if wrote {
            return Err(Error::query_execution(format!(
                "{statement} of table '{table}' after the open transaction wrote it {} (branch \"{}\"): COMMIT \
                 or ROLLBACK first",
                crate::error::BRANCH_WRITE_UNSUPPORTED_MARKER,
                view.name()
            )));
        }
        Ok(())
    }

    /// The `parent_fingerprint` level `view`'s new entry for `table` records:
    /// its existing entry's, when it has one (the FIRST change is what MERGE
    /// compares against), else the fingerprint of the definition its parent
    /// sees now (`None`: the parent has no such table).
    fn branch_parent_fingerprint(
        &self,
        view: &BranchView<'_>,
        own: Option<&BranchTableRecord>,
        table: &str,
    ) -> Result<Option<u64>> {
        match own {
            Some(record) => Ok(record.parent_fingerprint),
            None => Ok(self
                .storage
                .chain_table_definition(parent_chain(view), table)?
                .map(|(_, fingerprint)| fingerprint)),
        }
    }

    /// The `parent_incarnation` level `view`'s new entry for `table` records —
    /// taken exactly as [`Self::branch_parent_fingerprint`] takes its answer.
    fn branch_parent_incarnation(
        &self,
        view: &BranchView<'_>,
        own: Option<&BranchTableRecord>,
        table: &str,
    ) -> Result<Option<u64>> {
        match own {
            Some(record) => Ok(record.parent_incarnation),
            None => self.storage.chain_table_incarnation(parent_chain(view), table),
        }
    }

    /// `CREATE TABLE` on a branch: the definition main would create (same
    /// columns, defaults, constraint records, PRIMARY KEY / UNIQUE rules,
    /// identity columns), written to the branch's catalog overlay, isolated.
    fn branch_create_table(
        &self,
        view: &BranchView<'_>,
        plan: &LogicalPlan,
        txn: Option<&Transaction>,
        original_sql: Option<&str>,
    ) -> Result<u64> {
        let LogicalPlan::CreateTable {
            name,
            columns,
            constraints,
            if_not_exists,
        } = plan
        else {
            return Err(Error::internal(
                "branch_create_table called with a non-CREATE-TABLE plan",
            ));
        };
        crate::storage::Catalog::refuse_unstorable_table_name(name)?;
        if sql::temp_tables::is_temp_key(name) {
            return Err(Error::branch_schema_unsupported("CREATE TEMPORARY TABLE", view.name()));
        }
        let spec = original_sql.and_then(sql::Parser::extract_partition_of);
        let by_clause = original_sql
            .and_then(sql::partition::extract_partition_by)
            .transpose()?;
        if by_clause
            .as_ref()
            .is_some_and(|clause| clause.strategy.makes_its_partitions() || clause.vector_subpartition.is_some())
        {
            return Err(sql::partition::unsupported(
                "creating a self-partitioning table on a branch",
            ));
        }
        let catalog = self.storage.catalog();
        let exists = |catalog: &crate::storage::Catalog<'_>| -> Result<Option<u64>> {
            if !catalog.table_exists(name)? {
                return Ok(None);
            }
            if *if_not_exists {
                return Ok(Some(0));
            }
            Err(Error::query_execution(format!("Table '{}' already exists", name)))
        };
        // A no-op takes no section (two concurrent ones would refuse each other);
        // the question is asked again once the branch is this statement's alone.
        if let Some(rows) = exists(&catalog)? {
            return Ok(rows);
        }
        let _section = self.branch_ddl_section(view)?;
        if let Some(rows) = exists(&catalog)? {
            return Ok(rows);
        }
        let parent_for_lock = spec.as_ref().map(|s| self.partition_planner_name(&s.parent));
        let mut lock_tables: Vec<String> = vec![name.clone()];
        if let Some(ref p) = parent_for_lock {
            lock_tables.push(p.clone());
        }
        lock_tables.sort_unstable();
        lock_tables.dedup();
        let _table_locks: Vec<_> = lock_tables
            .iter()
            .map(|t| self.branch_ddl_preflight(view, txn, t, "CREATE TABLE"))
            .collect::<Result<Vec<_>>>()?;

        let mut new_columns = columns.to_vec();
        let mut new_constraints = constraints.to_vec();
        let partition_of: Option<(String, String)> = if let (Some(spec), Some(parent)) = (&spec, parent_for_lock) {
            let Some(table) = crate::storage::partition_catalog::partitioned_table(&self.storage, &parent)? else {
                return Err(sql::partition::wrong_object(format!(
                    "\"{}\" is not partitioned. Declare its partition key first: ALTER TABLE {} PARTITION BY …",
                    crate::partition_exec::display_name(&parent),
                    crate::partition_exec::display_name(&parent)
                )));
            };
            self.partition_refuse_change_on_branch(&table)?;
            let bound = sql::partition::parse_bound(&spec.bound, &table.key, &table.key_types)?;
            sql::partition::validate_new_bound_with(
                crate::partition_exec::display_name(name),
                &bound,
                table
                    .partitions
                    .iter()
                    .map(|p| (crate::partition_exec::display_name(&p.name), &p.bound)),
                &table.key_collations,
            )?;
            self.partition_default_has_no_row_for(&table, &bound, txn)?;

            let parent_schema = catalog.get_table_schema(&parent)?;
            let parent_constraints = catalog.load_table_constraints(&parent)?;
            let parent_keys = crate::partition_exec::table_keys(&parent_schema, &parent_constraints);
            let in_key = |column: &str, primary: bool, single: bool| {
                parent_keys.iter().any(|(cols, is_primary)| {
                    *is_primary == primary
                        && (!single || cols.len() == 1)
                        && cols.iter().any(|c| c.eq_ignore_ascii_case(column))
                })
            };
            for column in &mut new_columns {
                let Some(source) = parent_schema.columns.iter().find(|c| c.name == column.name) else {
                    continue;
                };
                column.primary_key = in_key(&column.name, true, false);
                column.unique = !column.primary_key && in_key(&column.name, false, true);
                if column.default.is_none() {
                    if let Some(json) = &source.default_expr {
                        column.default = Some(serde_json::from_str::<sql::LogicalExpr>(json).map_err(|e| {
                            Error::query_execution(format!(
                                "default of column \"{}\" of \"{}\" cannot be copied to the partition: {e}",
                                source.name,
                                crate::partition_exec::display_name(&parent)
                            ))
                        })?);
                    }
                }
            }
            for (cols, primary) in &parent_keys {
                if cols.len() == 1 {
                    continue;
                }
                let constraint_name = format!(
                    "{}_{}_{}",
                    crate::partition_exec::display_name(name),
                    cols.join("_"),
                    if *primary { "pkey" } else { "key" }
                );
                new_constraints.push(if *primary {
                    sql::logical_plan::TableConstraint::PrimaryKey {
                        name: Some(constraint_name),
                        columns: cols.clone(),
                    }
                } else {
                    sql::logical_plan::TableConstraint::Unique {
                        name: Some(constraint_name),
                        columns: cols.clone(),
                    }
                });
            }
            for check in &parent_constraints.check_constraints {
                if sql::partition::is_internal_constraint(&check.name) {
                    continue;
                }
                let expression = serde_json::from_str::<sql::LogicalExpr>(&check.expression).map_err(|_| {
                    sql::partition::unsupported(format!(
                        "copying CHECK constraint \"{}\" of \"{}\" to a new partition",
                        check.name,
                        crate::partition_exec::display_name(&parent)
                    ))
                })?;
                new_constraints.push(sql::logical_plan::TableConstraint::Check {
                    name: Some(check.name.clone()),
                    expression,
                });
            }
            for fk in &parent_constraints.foreign_keys {
                new_constraints.push(sql::logical_plan::TableConstraint::ForeignKey {
                    name: Some(fk.name.clone()),
                    columns: fk.columns.clone(),
                    references_table: fk.references_table.clone(),
                    references_columns: fk.references_columns.clone(),
                    on_delete: Some(crate::partition_exec::to_logical_referential_action(fk.on_delete)),
                    on_update: Some(crate::partition_exec::to_logical_referential_action(fk.on_update)),
                    deferrable: fk.deferrable,
                    initially_deferred: fk.initially_deferred,
                    enforcement: fk.enforcement,
                });
            }
            let key_columns =
                crate::storage::partition_catalog::ancestor_key_columns(&self.storage, &parent, &table.key)?;
            new_constraints.push(sql::logical_plan::TableConstraint::Check {
                name: Some(sql::partition::BOUND_CONSTRAINT_NAME.to_string()),
                expression: sql::partition::bound_check_expr(name, &key_columns),
            });
            Some((parent, bound.to_sql()))
        } else {
            None
        };

        let new_sequences =
            crate::serial_columns::plan_new_table(&self.storage, name, &mut new_columns, by_clause.is_some())?;
        let schema = Schema::new(Self::create_table_schema_columns(&new_columns));
        let key_record = if let Some(clause) = &by_clause {
            let record = Self::build_partition_key_record(clause, &schema)?;
            let placing = record.key.placing_columns();
            let admit = |columns: &[String], what: &str| {
                Self::partition_refuse_unique_for(&record.key, columns, what)?;
                match &placing {
                    Some(placing) if !crate::partition_exec::contains_columns(columns, placing) => {
                        Err(crate::partition_exec::unique_key_shared_on_branch(what))
                    }
                    _ => Ok(()),
                }
            };
            let primary: Vec<String> = new_columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
            if !primary.is_empty() {
                admit(&primary, "PRIMARY KEY")?;
            }
            for column in &new_columns {
                if column.unique && !column.primary_key {
                    admit(std::slice::from_ref(&column.name), "UNIQUE")?;
                }
            }
            for constraint in &new_constraints {
                match constraint {
                    sql::logical_plan::TableConstraint::PrimaryKey { columns, .. } => admit(columns, "PRIMARY KEY")?,
                    sql::logical_plan::TableConstraint::Unique { columns, .. } => admit(columns, "UNIQUE")?,
                    sql::logical_plan::TableConstraint::ForeignKey { .. }
                    | sql::logical_plan::TableConstraint::Check { .. } => {}
                }
            }
            new_constraints.push(sql::logical_plan::TableConstraint::Check {
                name: Some(sql::partition::PARENT_CONSTRAINT_NAME.to_string()),
                expression: sql::LogicalExpr::Literal(Value::Boolean(true)),
            });
            Some(record)
        } else {
            None
        };

        // FOREIGN KEY targets first, as main does (42P01 / 42703 / 42704 /
        // 42830) — through the branch's catalog.
        Self::validate_create_table_fk_targets(&catalog, name, &new_columns, &new_constraints, None)?;

        let level = view.branch_id();
        let previous = self.storage.branch_table_record(level, name)?;
        let parent_fingerprint = self.branch_parent_fingerprint(view, previous.as_deref(), name)?;
        let parent_incarnation = self.branch_parent_incarnation(view, previous.as_deref(), name)?;
        let incarnation = fresh_table_incarnation();
        let identity_columns = crate::serial_columns::record_for(&new_columns);
        let record = |set: sql::TableConstraints| BranchTableRecord {
            state: BranchTableState::Defined(BranchTableDefinition {
                unique_rules: derive_unique_rules(name, &schema, &set),
                schema: schema.clone(),
                constraints: set,
                identity_columns: identity_columns.clone(),
                incarnation,
            }),
            isolated: true,
            frozen: false,
            parent_fingerprint,
            parent_incarnation,
            created: true,
            added_columns: Vec::new(),
        };
        // Phase 1, as main orders it (`catalog.create_table` before the
        // constraint records): the table exists on the branch, so a
        // list-less self-REFERENCES binds to its PRIMARY KEY. Any rows the
        // level still held under the name (a table it inherited and main has
        // since dropped) go with this write: a new table starts empty.
        self.storage.put_branch_table_record(
            level,
            name,
            &record(sql::TableConstraints::default()),
            WriteBatch::default(),
            true,
        )?;
        // Phase 2: the constraint record + any branch partition metadata in one batch.
        let built = if new_constraints.is_empty() {
            Ok(None)
        } else {
            Self::create_table_statement_constraints(&catalog, name, &new_constraints, None).map(Some)
        };
        let final_constraints = built.map(|statement| {
            match Self::create_table_column_constraints(name, &new_columns, &new_constraints, statement.clone()) {
                Some(merged) => merged,
                None => statement.unwrap_or_default(),
            }
        });
        let commit_res = final_constraints.and_then(|set| {
            crate::serial_columns::create_sequences_now(&catalog, &new_sequences)?;
            let mut batch = WriteBatch::default();
            let wrote_partition = key_record.is_some() || partition_of.is_some();
            if let Some(ref kr) = key_record {
                crate::storage::partition_catalog::stage_branch_partkey(
                    &self.storage,
                    level,
                    name,
                    Some(kr),
                    &mut batch,
                )?;
                crate::storage::partition_catalog::stage_branch_partchild(&self.storage, level, name, &[], &mut batch)?;
            }
            if let Some((ref parent, ref bound_sql)) = partition_of {
                let pchain = parent_chain(view);
                crate::storage::partition_catalog::stage_branch_partbase_if_absent(
                    &self.storage,
                    level,
                    parent,
                    pchain,
                    &mut batch,
                )?;
                let mut children = crate::storage::partition_catalog::child_list_active(&self.storage, parent)?;
                if !children.iter().any(|c| c == name) {
                    children.push(name.clone());
                }
                crate::storage::partition_catalog::stage_branch_partbound(
                    &self.storage,
                    level,
                    name,
                    Some(bound_sql),
                    &mut batch,
                )?;
                crate::storage::partition_catalog::stage_branch_partparent(
                    &self.storage,
                    level,
                    name,
                    Some(parent),
                    &mut batch,
                )?;
                crate::storage::partition_catalog::stage_branch_partchild(
                    &self.storage,
                    level,
                    parent,
                    &children,
                    &mut batch,
                )?;
            }
            self.storage
                .put_branch_table_record(level, name, &record(set), batch, false)?;
            if wrote_partition {
                crate::storage::partition_catalog::publish_branch_partition(&self.storage, level);
            }
            Ok(())
        });
        match commit_res {
            Ok(()) => {
                if let Some(inline) = by_clause.as_ref().and_then(|c| c.mysql_inline.as_ref()) {
                    // Release branch exclusive section + table locks before executing inline child CREATEs.
                    drop(_table_locks);
                    drop(_section);
                    self.partition_materialize_mysql_inline(name, inline)?;
                }
                Ok(1)
            }
            Err(e) => {
                // Leave no half-created table behind.
                if let Err(unwind) = self
                    .storage
                    .restore_branch_table_record(level, name, previous.as_deref(), true)
                {
                    tracing::warn!(
                        "CREATE TABLE '{}' on branch '{}' unwind failed: {}",
                        name,
                        view.name(),
                        unwind
                    );
                }
                Err(e)
            }
        }
    }

    /// `CREATE TABLE … AS` on a branch: the table defined on the branch from
    /// the query's static columns (as main does), then populated through the
    /// same `INSERT … SELECT` arm main uses — on a branch that arm writes the
    /// branch's overlay. A failed population leaves no table behind.
    #[allow(clippy::too_many_arguments)]
    fn branch_create_table_as(
        &self,
        view: &BranchView<'_>,
        name: &str,
        column_names: &[String],
        if_not_exists: bool,
        query: &LogicalPlan,
        with_data: bool,
        txn: Option<&Transaction>,
        params: &[Value],
    ) -> Result<u64> {
        crate::storage::Catalog::refuse_unstorable_table_name(name)?;
        if sql::temp_tables::is_temp_key(name) {
            return Err(Error::branch_schema_unsupported(
                "CREATE TEMPORARY TABLE … AS",
                view.name(),
            ));
        }
        let catalog = self.storage.catalog();
        let exists = |catalog: &crate::storage::Catalog<'_>| -> Result<Option<u64>> {
            if !catalog.table_exists(name)? {
                return Ok(None);
            }
            if if_not_exists {
                return Ok(Some(0));
            }
            Err(Error::query_execution(format!("Table '{}' already exists", name)))
        };
        if let Some(rows) = exists(&catalog)? {
            return Ok(rows);
        }
        // Through the population.
        let _section = self.branch_ddl_section(view)?;
        if let Some(rows) = exists(&catalog)? {
            return Ok(rows);
        }
        let _table_lock = self.branch_ddl_preflight(view, txn, name, "CREATE TABLE … AS")?;
        let schema = Schema::new(sql::Planner::ctas_target_columns(&query.schema(), column_names)?);
        let constraints = sql::TableConstraints::default();
        let level = view.branch_id();
        let previous = self.storage.branch_table_record(level, name)?;
        let parent_fingerprint = self.branch_parent_fingerprint(view, previous.as_deref(), name)?;
        let parent_incarnation = self.branch_parent_incarnation(view, previous.as_deref(), name)?;
        let record = BranchTableRecord {
            state: BranchTableState::Defined(BranchTableDefinition {
                unique_rules: derive_unique_rules(name, &schema, &constraints),
                schema,
                constraints,
                identity_columns: Vec::new(),
                incarnation: fresh_table_incarnation(),
            }),
            isolated: true,
            frozen: false,
            parent_fingerprint,
            parent_incarnation,
            created: true,
            added_columns: Vec::new(),
        };
        self.storage
            .put_branch_table_record(level, name, &record, WriteBatch::default(), true)?;
        if !with_data {
            return Ok(0);
        }
        // The SAME population main's CTAS runs (`execute_create_table_as`):
        // optimize the source, then the InsertSelect arm — branch-aware since
        // phase B2, so the rows land on this branch only.
        let populated = self
            .cold_optimizer()
            .optimize_recursive(query.clone())
            .and_then(|source| {
                let insert = LogicalPlan::InsertSelect {
                    table_name: name.to_string(),
                    columns: None,
                    source: Box::new(source),
                    returning: None,
                    on_conflict: None,
                };
                self.execute_plan_with_params(&insert, params, None)
                    .map(|(count, _returned)| count)
            });
        match populated {
            Ok(count) => Ok(count),
            Err(e) => {
                if let Err(unwind) = self
                    .storage
                    .restore_branch_table_record(level, name, previous.as_deref(), true)
                {
                    tracing::warn!(
                        "CREATE TABLE '{}' AS on branch '{}': population failed and the unwind failed too: {}",
                        name,
                        view.name(),
                        unwind
                    );
                }
                Err(e)
            }
        }
    }

    /// `DROP TABLE` on a branch: for every target (all checked first, so a
    /// missing one drops nothing), a tombstone in the branch's catalog
    /// overlay and the deletion of the branch's own rows of the table, in one
    /// batch per table. Main's table, its rows, and every other branch are
    /// untouched; a child branch of this one stops seeing the table too.
    fn branch_drop_tables(
        &self,
        view: &BranchView<'_>,
        targets: &[(&str, bool, bool)],
        txn: Option<&Transaction>,
    ) -> Result<u64> {
        let catalog = self.storage.catalog();
        // Which targets exist, all checked first. Asked twice: a statement that
        // drops nothing takes no section.
        let existing = |catalog: &crate::storage::Catalog<'_>| -> Result<Vec<String>> {
            let mut dropping: Vec<String> = Vec::with_capacity(targets.len());
            for (name, if_exists, _) in targets {
                if !catalog.table_exists(name)? {
                    if *if_exists {
                        continue;
                    }
                    return Err(Error::query_execution(format!("Table '{}' does not exist", name)));
                }
                if sql::temp_tables::is_temp_key(name) {
                    return Err(Error::branch_schema_unsupported(
                        "DROP TABLE of a temporary table",
                        view.name(),
                    ));
                }
                if !dropping.iter().any(|seen| seen == name) {
                    dropping.push((*name).to_string());
                }
            }
            Ok(dropping)
        };
        if existing(&catalog)?.is_empty() {
            return Ok(0);
        }
        let _section = self.branch_ddl_section(view)?;
        // A partitioned table takes its children with it, as main's DROP does
        // (`ddl::drop_table_and_partition_children`, B3 second fix pass). The
        // registry is main's: a branch cannot create a partition.
        let mut dropping = existing(&catalog)?;
        let mut next = 0;
        while let Some(name) = dropping.get(next).cloned() {
            next += 1;
            for child in catalog.partition_children(&name)? {
                if catalog.table_exists(&child)? && !dropping.contains(&child) {
                    dropping.push(child);
                }
            }
        }
        // The branch's surviving child definitions live in its overlay. Do
        // not mutate main's constraint records or leave an orphan definition.
        // Cascading those overlay definitions is not supported yet; refuse
        // before descendant materialization or the first tombstone write.
        for name in &dropping {
            for fk in catalog.get_referencing_fks(name)? {
                if dropping.contains(&fk.table_name) {
                    continue;
                }
                if targets.iter().any(|(_, _, cascade)| *cascade) {
                    return Err(Error::branch_schema_unsupported(
                        "DROP TABLE CASCADE with incoming foreign keys",
                        view.name(),
                    ));
                }
                return Err(Error::table_drop_has_dependents(name, &fk.name, &fk.table_name));
            }
            for child in crate::storage::partition_catalog::reference_children(&self.storage, name)? {
                if !dropping.contains(&child) && catalog.table_exists(&child)? {
                    return Err(Error::query_execution(format!(
                        "table \"{name}\" cannot be dropped because some objects depend on it: table \"{child}\" is \
                         partitioned by reference to it; drop that table first"
                    )));
                }
            }
            for user in crate::storage::partition_catalog::community_edge_users(&self.storage, name)? {
                if !dropping.contains(&user) && catalog.table_exists(&user)? {
                    return Err(Error::query_execution(format!(
                        "table \"{name}\" cannot be dropped because some objects depend on it: table \"{user}\" uses \
                         it for PARTITION BY COMMUNITY; drop that table first"
                    )));
                }
            }
        }
        // Sorted: the locks of a statement that takes several (spec R5.1).
        let mut surviving_parents: Vec<String> = Vec::new();
        for name in &dropping {
            if let Some(parent) = crate::storage::partition_catalog::parent_of(&self.storage, name)? {
                if !dropping.contains(&parent) && !surviving_parents.contains(&parent) {
                    if let Some(table) = crate::storage::partition_catalog::partitioned_table(&self.storage, &parent)? {
                        self.partition_refuse_change_on_branch(&table)?;
                    }
                    surviving_parents.push(parent);
                }
            }
        }
        let mut preflight_order: Vec<&String> = dropping.iter().chain(surviving_parents.iter()).collect();
        preflight_order.sort_unstable();
        preflight_order.dedup();
        let mut held = Vec::with_capacity(preflight_order.len());
        for name in preflight_order {
            held.push(self.branch_ddl_preflight(view, txn, name, "DROP TABLE")?);
        }
        let level = view.branch_id();
        let pchain = parent_chain(view);
        let mut touched_partition = false;
        for name in &dropping {
            let name = name.as_str();
            let previous = self.storage.branch_table_record(level, name)?;
            let parent_fingerprint = self.branch_parent_fingerprint(view, previous.as_deref(), name)?;
            let parent_incarnation = self.branch_parent_incarnation(view, previous.as_deref(), name)?;
            let tombstone = BranchTableRecord {
                state: BranchTableState::Dropped,
                isolated: true,
                frozen: false,
                parent_fingerprint,
                parent_incarnation,
                created: false,
                added_columns: Vec::new(),
            };
            let mut batch = WriteBatch::default();
            if crate::storage::partition_catalog::key_record(&self.storage, name)?.is_some() {
                crate::storage::partition_catalog::stage_branch_partkey(
                    &self.storage,
                    level,
                    name,
                    None,
                    &mut batch,
                )?;
                crate::storage::partition_catalog::stage_branch_partchild(
                    &self.storage,
                    level,
                    name,
                    &[],
                    &mut batch,
                )?;
                touched_partition = true;
            }
            if let Some(parent) = crate::storage::partition_catalog::parent_of(&self.storage, name)? {
                crate::storage::partition_catalog::stage_branch_partbound(
                    &self.storage,
                    level,
                    name,
                    None,
                    &mut batch,
                )?;
                crate::storage::partition_catalog::stage_branch_partparent(
                    &self.storage,
                    level,
                    name,
                    None,
                    &mut batch,
                )?;
                if !dropping.iter().any(|d| d == &parent) {
                    crate::storage::partition_catalog::stage_branch_partbase_if_absent(
                        &self.storage,
                        level,
                        &parent,
                        pchain,
                        &mut batch,
                    )?;
                    let mut children = crate::storage::partition_catalog::child_list_active(&self.storage, &parent)?;
                    children.retain(|c| c != name);
                    crate::storage::partition_catalog::stage_branch_partchild(
                        &self.storage,
                        level,
                        &parent,
                        &children,
                        &mut batch,
                    )?;
                }
                touched_partition = true;
            }
            self.storage
                .put_branch_table_record(level, name, &tombstone, batch, true)?;
        }
        if touched_partition {
            crate::storage::partition_catalog::publish_branch_partition(&self.storage, level);
        }
        Ok(0)
    }

    /// What `ALTER TABLE t ADD COLUMN …` would make of the table as the branch
    /// sees it now.
    fn plan_branch_add_columns(
        &self,
        view: &BranchView<'_>,
        table: &str,
        adds: &[(&ColumnDef, bool)],
    ) -> Result<AddColumnsPlan> {
        let catalog = self.storage.catalog();
        // The branch's current definition (main's message when it has none).
        let current = catalog.get_table_schema(table)?;
        let level = view.branch_id();
        let resolution = self.storage.resolve_branch_table(view.chain(), table)?;
        let (base, own) = match &resolution {
            BranchTableResolution::Defined { level: at, record, .. } => {
                (record.definition().cloned(), (*at == level).then(|| Arc::clone(record)))
            }
            BranchTableResolution::Dropped { .. } => (None, None),
            BranchTableResolution::Inherited => (
                self.storage
                    .main_table_definition(table)?
                    .map(|(definition, _)| definition),
                None,
            ),
        };
        let base = base.ok_or_else(|| Error::query_execution(format!("Table '{}' does not exist", table)))?;

        let mut schema = base.schema.clone();
        let mut added: Vec<BranchAddedColumn> = Vec::new();
        for (definition, if_not_exists) in adds {
            if schema.columns.iter().any(|column| column.name == definition.name) {
                if *if_not_exists {
                    continue;
                }
                return Err(Error::query_execution(format!(
                    "Column '{}' already exists in table '{}'",
                    definition.name, table
                )));
            }
            let column = added_column(table, definition);
            schema.columns.push(column.clone());
            added.push(BranchAddedColumn {
                column,
                default: definition.default.clone(),
                definition: (*definition).clone(),
            });
        }
        Ok(AddColumnsPlan {
            current,
            base,
            own,
            schema,
            added,
        })
    }

    /// `ALTER TABLE t ADD COLUMN …` on a branch: the new definition exactly as
    /// main computes it (`alter_table_add_column`: the same `Column`, the same
    /// "already exists" refusal, `IF NOT EXISTS` honoured), every row the
    /// branch sees rewritten into its own overlay under it with main's
    /// backfill value, and the definition written isolated, last
    /// ([`BranchView::materialize`], in chunks). A row the level did not already
    /// hold is marked a COPY, so MERGE does not carry it. Returns the rows
    /// rewritten (main's count). O(rows the branch sees).
    fn branch_add_columns(
        &self,
        view: &BranchView<'_>,
        table: &str,
        adds: &[(&ColumnDef, bool)],
        txn: Option<&Transaction>,
    ) -> Result<u64> {
        if sql::temp_tables::is_temp_key(table) {
            return Err(Error::branch_schema_unsupported(
                "ALTER TABLE … ADD COLUMN of a temporary table",
                view.name(),
            ));
        }
        // A statement that adds nothing (IF NOT EXISTS) takes no section; the
        // definition is read again once the branch is this statement's alone.
        if self.plan_branch_add_columns(view, table, adds)?.added.is_empty() {
            return Ok(0);
        }
        let _section = self.branch_ddl_section(view)?;
        let mut targets: Vec<String> = vec![table.to_string()];
        let mut cursor = 0;
        let catalog = self.storage.catalog();
        while let Some(cur) = targets.get(cursor).cloned() {
            cursor += 1;
            for child in catalog.partition_children(&cur)? {
                if catalog.table_exists(&child)? && !targets.contains(&child) {
                    targets.push(child);
                }
            }
        }
        let mut sorted_targets: Vec<&str> = targets.iter().map(String::as_str).collect();
        sorted_targets.sort_unstable();
        let _table_locks: Vec<_> = sorted_targets
            .into_iter()
            .map(|t| self.branch_ddl_preflight(view, txn, t, "ALTER TABLE … ADD COLUMN"))
            .collect::<Result<Vec<_>>>()?;
        let mut definitions: Vec<(ColumnDef, bool)> = adds
            .iter()
            .map(|(definition, if_not_exists)| ((*definition).clone(), *if_not_exists))
            .collect();
        let existing = catalog.get_table_schema(table)?;
        let mut new_sequences = Vec::new();
        let mut new_identities = Vec::new();
        for (definition, _) in &mut definitions {
            if existing.columns.iter().any(|column| column.name == definition.name)
                || !crate::serial_columns::wants_values(table, definition)?
            {
                continue;
            }
            let sequence = crate::serial_columns::new_sequence(
                &self.storage,
                table,
                &definition.name,
                &definition.data_type,
                definition.identity.as_ref(),
            )?;
            definition.default = Some(crate::serial_columns::nextval_of(&sequence.definition.name));
            definition.not_null = true;
            new_identities.extend(crate::serial_columns::entries_for(
                &definition.name,
                definition.identity.as_ref(),
            ));
            new_sequences.push(sequence);
        }
        let adds_refs: Vec<(&ColumnDef, bool)> = definitions
            .iter()
            .map(|(definition, if_not_exists)| (definition, *if_not_exists))
            .collect();
        crate::serial_columns::create_sequences_now(&catalog, &new_sequences)?;
        let mut total_rewritten = 0u64;
        for (idx, target) in targets.iter().enumerate() {
            let ids = if idx == 0 { new_identities.as_slice() } else { &[] };
            total_rewritten += self.branch_add_columns_single(view, target, &adds_refs, ids)?;
        }
        Ok(total_rewritten)
    }

    fn branch_add_columns_single(
        &self,
        view: &BranchView<'_>,
        table: &str,
        adds: &[(&ColumnDef, bool)],
        new_identities: &[String],
    ) -> Result<u64> {
        let AddColumnsPlan {
            current,
            base,
            own,
            schema,
            mut added,
        } = self.plan_branch_add_columns(view, table, &adds)?;
        if added.is_empty() {
            return Ok(0);
        }


        // Spec R5.2: main's rule for what an existing row gets: a stable default
        // evaluated once (and that one value kept in the record, so a MERGE gives
        // main's rows what the branch's copies hold), a volatile one per row, and
        // no NULL in a NOT NULL column. A branch still materializes its copies.
        let fills = added
            .iter()
            .map(|column| {
                ColumnFill::for_default(column.default.as_ref(), &column.column.data_type).map(|fill| {
                    (
                        fill,
                        column.column.data_type.clone(),
                        !column.column.nullable,
                        column.column.name.clone(),
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;
        for (column, (fill, ..)) in added.iter_mut().zip(&fills) {
            if let (ColumnFill::Constant(value), true) = (fill, column.default.is_some()) {
                column.default = Some(sql::LogicalExpr::Literal(value.clone()));
            }
        }
        for (fill, _, not_null, name) in &fills {
            if *not_null
                && matches!(fill, ColumnFill::Constant(Value::Null))
                && !view.scan(None, table, &current)?.is_empty()
            {
                return Err(Error::add_column_null_on_existing_rows(table, name));
            }
        }
        let backfill = || -> Result<Vec<Value>> {
            fills
                .iter()
                .map(|(fill, data_type, not_null, name)| -> Result<Value> {
                    let value = fill.next_value(data_type)?;
                    if *not_null && matches!(value, Value::Null) {
                        return Err(Error::add_column_null_on_existing_rows(table, name));
                    }
                    Ok(value)
                })
                .collect()
        };
        let parent_fingerprint = self.branch_parent_fingerprint(view, own.as_deref(), table)?;
        let parent_incarnation = self.branch_parent_incarnation(view, own.as_deref(), table)?;
        let (created, added_columns) = match own.as_deref() {
            Some(record) if record.created => (true, Vec::new()),
            Some(record) => {
                let mut columns = record.added_columns.clone();
                columns.extend(added);
                (false, columns)
            }
            None => (false, added),
        };
        let mut identity_columns = base.identity_columns;
        identity_columns.extend(new_identities.iter().cloned());
        let record = BranchTableRecord {
            state: BranchTableState::Defined(BranchTableDefinition {
                schema,
                constraints: base.constraints,
                unique_rules: base.unique_rules,
                identity_columns,
                // The base's: it is the same table. A main table with no id yet
                // (a failed backfill) still gets a real one: it salts the key
                // index, and an unknown id compares as unknown either way.
                incarnation: known_incarnation(base.incarnation).unwrap_or_else(fresh_table_incarnation),
            }),
            isolated: true,
            frozen: false,
            parent_fingerprint,
            parent_incarnation,
            created,
            added_columns,
        };
        let rewritten = view.materialize_with(table, &current, &record, &backfill)?;
        tracing::info!(
            "Added {} column(s) to table '{}' on branch '{}', materialized {} rows",
            adds.len(),
            table,
            view.name(),
            rewritten
        );
        Ok(rewritten)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use crate::EmbeddedDatabase;

    /// The reverse-FK answer of a branch is served from its cache: asked once per
    /// deleted row, it decodes every record of every level to compute. The next
    /// schema change on the branch invalidates it.
    #[test]
    fn a_merged_table_over_the_write_group_limit_is_refused_before_anything_changes() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").unwrap();
        db.execute("INSERT INTO t VALUES (1, 'main')").unwrap();
        db.execute("CREATE BRANCH r AS OF NOW").unwrap();
        db.with_request_branch_scope("r", || {
            db.execute("UPDATE t SET v = 'branch' WHERE id = 1")?;
            db.execute("INSERT INTO t VALUES (2, 'branch')")
        })
        .unwrap();

        crate::storage::branch_view::FINAL_BATCH_LIMIT_OVERRIDE.with(|limit| limit.set(Some(16)));
        let refused = db.execute("MERGE BRANCH r INTO main");
        crate::storage::branch_view::FINAL_BATCH_LIMIT_OVERRIDE.with(|limit| limit.set(None));
        let message = refused.expect_err("one write group cannot hold it").to_string();
        assert!(
            message.contains(crate::error::BRANCH_MATERIALIZE_TOO_LARGE_MARKER) && message.contains("table t"),
            "{message}"
        );
        assert_eq!(
            db.storage.get_branch("r").unwrap().state,
            crate::storage::BranchState::Active,
            "nothing changed"
        );
        assert!(db.storage.branch_merge_intents().unwrap().is_empty(), "no intent");
        assert_eq!(db.query("SELECT v FROM t WHERE id = 1", &[]).unwrap().len(), 1);
        assert_eq!(db.query("SELECT id FROM t", &[]).unwrap().len(), 1);

        db.execute("MERGE BRANCH r INTO main").unwrap();
        assert_eq!(db.query("SELECT id FROM t", &[]).unwrap().len(), 2);
    }

    #[test]
    fn a_branch_reverse_fk_answer_is_cached_until_its_ddl() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE parent (id INT PRIMARY KEY)").unwrap();
        db.execute("CREATE BRANCH r AS OF NOW").unwrap();
        db.with_request_branch_scope("r", || {
            db.execute("CREATE TABLE child (id INT PRIMARY KEY, pid INT REFERENCES parent(id))")
        })
        .unwrap();
        let branch = db.storage.get_branch("r").unwrap().branch_id;
        let cached = |db: &EmbeddedDatabase| {
            db.storage
                .cached_branch_referencing_fks(branch, "parent", db.storage.schema_generation())
        };
        // B3 third fix pass: count the hits, because an answer that is stored but
        // never read would look the same from outside.
        let hits = || crate::storage::BRANCH_FK_CACHE_HITS.with(std::cell::Cell::get);
        assert!(cached(&db).is_none(), "not asked yet");
        let before = hits();
        let answer = db
            .with_request_branch_scope("r", || db.storage.catalog().get_referencing_fks("parent"))
            .unwrap();
        assert_eq!(answer.len(), 1);
        assert_eq!(hits(), before, "the first question is a miss");
        assert_eq!(cached(&db).map(|fks| fks.len()), Some(1), "and it stores the answer");
        let again = db
            .with_request_branch_scope("r", || db.storage.catalog().get_referencing_fks("parent"))
            .unwrap();
        assert_eq!(again.len(), 1);
        assert_eq!(hits(), before + 1, "the second question reads the cache");

        db.with_request_branch_scope("r", || db.execute("DROP TABLE child"))
            .unwrap();
        assert!(cached(&db).is_none(), "a branch DDL moves the schema generation");
        let answer = db
            .with_request_branch_scope("r", || db.storage.catalog().get_referencing_fks("parent"))
            .unwrap();
        assert!(answer.is_empty());
        assert_eq!(hits(), before + 1, "and the question after it is a miss again");
    }
}
