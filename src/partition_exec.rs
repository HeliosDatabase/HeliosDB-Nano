//! Statements on partitioned tables: the DDL that declares them, and the DML
//! that goes through them.
//!
//! * `CREATE TABLE … PARTITION BY`, `CREATE TABLE … PARTITION OF`,
//!   `ALTER TABLE … ATTACH | DETACH PARTITION` write the partition catalog
//!   (`storage::partition_catalog`) in the statement's own DDL batch.
//! * `INSERT`, `UPDATE`, `DELETE` and `TRUNCATE` whose target is a partitioned
//!   table are turned into statements on its partitions
//!   ([`EmbeddedDatabase::partition_dml`]): an inserted row goes to the
//!   partition its key routes to, an update or delete runs on every partition
//!   its WHERE clause does not exclude, an update of the partition key moves
//!   the row. The statements on the partitions run in the caller's
//!   transaction, so the whole statement commits or fails as one.
//! * `ALTER TABLE t PARTITION BY …` turns an existing table into a partitioned
//!   one whose rows stay where they are until `ALTER TABLE t REDISTRIBUTE`
//!   moves them into partitions.
//!
//! A write straight to a partition is checked by the partition's implicit
//! bound constraint (`sql::partition::eval_partition_check`).

use std::cell::{Cell, RefCell};
use std::sync::Arc;

use crate::sql::logical_plan::{IndexOption, LogicalExpr, LogicalPlan, ReturningItem, TableConstraint};
use crate::sql::partition::{
    self, extract_partition_by, parse_bound, KeyDatum, PartitionBound, PartitionKey, RelationNames,
    BOUND_CONSTRAINT_NAME, PARENT_CONSTRAINT_NAME,
};
use crate::storage::partition_catalog::{self as catalog, PartitionKeyRecord, PartitionedTable};
use crate::{sql, storage, EmbeddedDatabase, Error, Result, Schema, SessionNotice, Tuple, Value};

thread_local! {
    /// Tables whose own storage the running statement addresses: a statement
    /// on one of them is not turned into statements on its partitions.
    static OWN_STORAGE: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    /// The next statement on a partitioned table is `ALTER TABLE … REDISTRIBUTE`.
    static REDISTRIBUTE: Cell<bool> = const { Cell::new(false) };
    /// True while a partitioned table's DDL is propagating to its child partitions.
    static PROPAGATING: Cell<bool> = const { Cell::new(false) };
    /// Root partitioned table name when `ON CONFLICT DO UPDATE` runs through a parent.
    static PARTITION_UPSERT_ROOT: RefCell<Option<String>> = const { RefCell::new(None) };
    /// Suppress delete-side FK enforcement/actions while a cross-partition move
    /// (`UPDATE` changing the partition key, `REDISTRIBUTE`, or `ON CONFLICT DO UPDATE`
    /// move) deletes the row from its source partition before reinserting it.
    static SUPPRESS_DELETE_FK_FOR_PARTITION_MOVE: Cell<bool> = const { Cell::new(false) };
}

struct SuppressDeleteFkForPartitionMoveGuard(bool);

impl SuppressDeleteFkForPartitionMoveGuard {
    fn enter() -> Self {
        Self(SUPPRESS_DELETE_FK_FOR_PARTITION_MOVE.with(|f| f.replace(true)))
    }
}

impl Drop for SuppressDeleteFkForPartitionMoveGuard {
    fn drop(&mut self) {
        SUPPRESS_DELETE_FK_FOR_PARTITION_MOVE.with(|f| f.set(self.0));
    }
}

/// True while a cross-partition row move is removing the row from its source partition.
pub(crate) fn is_suppress_delete_fk_for_partition_move() -> bool {
    SUPPRESS_DELETE_FK_FOR_PARTITION_MOVE.with(Cell::get)
}

pub(crate) fn to_logical_referential_action(
    action: sql::constraints::ReferentialAction,
) -> sql::logical_plan::ReferentialAction {
    match action {
        sql::constraints::ReferentialAction::NoAction => sql::logical_plan::ReferentialAction::NoAction,
        sql::constraints::ReferentialAction::Restrict => sql::logical_plan::ReferentialAction::Restrict,
        sql::constraints::ReferentialAction::Cascade => sql::logical_plan::ReferentialAction::Cascade,
        sql::constraints::ReferentialAction::SetNull => sql::logical_plan::ReferentialAction::SetNull,
        sql::constraints::ReferentialAction::SetDefault => sql::logical_plan::ReferentialAction::SetDefault,
    }
}

fn same_fk_definition(a: &sql::ForeignKeyConstraint, b: &sql::ForeignKeyConstraint) -> bool {
    a.references_table.eq_ignore_ascii_case(&b.references_table)
        && a.columns.len() == b.columns.len()
        && a.columns
            .iter()
            .zip(b.columns.iter())
            .all(|(x, y)| x.eq_ignore_ascii_case(y))
        && a.references_columns.len() == b.references_columns.len()
        && a.references_columns
            .iter()
            .zip(b.references_columns.iter())
            .all(|(x, y)| x.eq_ignore_ascii_case(y))
        && a.on_delete == b.on_delete
        && a.on_update == b.on_update
}

fn non_colliding_fk_name(constraints: &sql::TableConstraints, table: &str, desired: &str) -> String {
    let exists = |cand: &str| {
        constraints
            .foreign_keys
            .iter()
            .map(|c| c.name.as_str())
            .chain(constraints.check_constraints.iter().map(|c| c.name.as_str()))
            .chain(constraints.unique_constraints.iter().map(|c| c.name.as_str()))
            .any(|name| name.eq_ignore_ascii_case(cand))
    };
    if !exists(desired) {
        return desired.to_string();
    }
    for n in 1u32.. {
        let candidate = format!("{}_{}_{n}", display_name(table), desired);
        if !exists(&candidate) {
            return candidate;
        }
    }
    unreachable!()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DetachMode {
    Plain,
    Concurrently,
    Finalize,
}

struct PartitionUpsertRootGuard(Option<String>);

impl PartitionUpsertRootGuard {
    fn enter(root: String) -> Self {
        let prev = PARTITION_UPSERT_ROOT.with(|r| r.replace(Some(root)));
        Self(prev)
    }
}

impl Drop for PartitionUpsertRootGuard {
    fn drop(&mut self) {
        let prev = self.0.take();
        PARTITION_UPSERT_ROOT.with(|r| *r.borrow_mut() = prev);
    }
}

pub(crate) fn active_partition_upsert_root() -> Option<String> {
    PARTITION_UPSERT_ROOT.with(|r| r.borrow().clone())
}

struct OwnStorage;

impl OwnStorage {
    fn enter(table: &str) -> Self {
        OWN_STORAGE.with(|t| t.borrow_mut().push(table.to_string()));
        OwnStorage
    }

    fn is(table: &str) -> bool {
        OWN_STORAGE.with(|t| t.borrow().iter().any(|n| n == table))
    }
}

impl Drop for OwnStorage {
    fn drop(&mut self) {
        OWN_STORAGE.with(|t| {
            t.borrow_mut().pop();
        });
    }
}

struct Propagating(bool);

impl Propagating {
    fn enter() -> Self {
        Propagating(PROPAGATING.with(|p| p.replace(true)))
    }
}

impl Drop for Propagating {
    fn drop(&mut self) {
        PROPAGATING.with(|p| p.set(self.0));
    }
}

/// True while a partitioned table's DDL is propagating to its child partitions.
pub(crate) fn is_propagating_partition_ddl() -> bool {
    PROPAGATING.with(Cell::get)
}

/// What a `CREATE TABLE` adds to the partition catalog.
pub struct PartitionCreate<'a> {
    /// The statement's plan with the partition's inherited definitions and
    /// the implicit constraint.
    pub(crate) plan: LogicalPlan,
    key: Option<PartitionKeyRecord>,
    partition_of: Option<(String, String)>,
    /// Inherited foreign keys to link in `meta:partfk:` on commit: `(child_fk, parent_table, parent_fk)`.
    inherited_fks: Vec<(String, String, String)>,
    /// `… PARTITION OF parent`: the parent's catalog lock, taken before the
    /// bound is checked against the other partitions and held until this
    /// value drops, after the statement's records are written. Concurrent
    /// statements that add or remove partitions of the parent wait for it.
    _parent_lock: Option<ParentLock<'a>>,
}

impl PartitionCreate<'_> {
    pub(crate) fn is_partition_child(&self) -> bool {
        self.partition_of.is_some()
    }

    pub(crate) fn parent_table(&self) -> Option<&str> {
        self.partition_of.as_ref().map(|(p, _)| p.as_str())
    }
}

/// A table's catalog lock, held by a statement that changes its partitions.
struct ParentLock<'a> {
    // In this order: the lock is let go before the scope that owns it ends.
    _guard: storage::branch_catalog::MainDdlGuard,
    _scope: storage::table_locks::StatementLockScope<'a>,
}

fn remap_partition_targets(targets: &mut [usize], prev: &PartitionedTable, next: &PartitionedTable) {
    for t in targets {
        if let Some(old_name) = prev.partitions.get(*t).map(|p| p.name.as_str()) {
            if let Some(new_idx) = next.partitions.iter().position(|p| p.name == old_name) {
                *t = new_idx;
            }
        }
    }
}

fn quote_ident(name: &str) -> String {
    name.split('.')
        .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(".")
}

pub(crate) fn display_name(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

/// Name of the index a partition gets for index `index` of its partitioned table.
fn partition_index_name(partition: &str, index: &str) -> String {
    format!("{}_{}", display_name(partition), index)
}

/// The whole key of a `CREATE UNIQUE INDEX`, `None` for an index that is not unique.
fn unique_index_key(options: &[IndexOption], column_name: &str) -> Option<Vec<String>> {
    if !options.iter().any(|o| matches!(o, IndexOption::Unique(true))) {
        return None;
    }
    options
        .iter()
        .find_map(|o| match o {
            IndexOption::UniqueColumns(columns) if !columns.is_empty() => Some(columns.clone()),
            _ => None,
        })
        .or_else(|| Some(vec![column_name.to_string()]))
}

pub(crate) fn same_columns(a: &[String], b: &[String]) -> bool {
    a.len() == b.len() && a.iter().all(|x| b.iter().any(|y| y.eq_ignore_ascii_case(x)))
}

/// The keys a table enforces, as `(columns, is the primary key)`. A key is
/// recorded with the table's constraints, or only on its columns (a key added
/// by `ALTER TABLE … ADD PRIMARY KEY` is): both are read.
pub(crate) fn table_keys(schema: &Schema, constraints: &sql::TableConstraints) -> Vec<(Vec<String>, bool)> {
    let mut keys: Vec<(Vec<String>, bool)> = Vec::new();
    let flagged: Vec<String> = schema
        .columns
        .iter()
        .filter(|c| c.primary_key)
        .map(|c| c.name.clone())
        .collect();
    let primary = constraints
        .unique_constraints
        .iter()
        .filter(|u| u.is_primary_key)
        .max_by_key(|u| u.columns.len());
    match primary {
        Some(pk) if pk.columns.len() >= flagged.len() => keys.push((pk.columns.clone(), true)),
        _ if !flagged.is_empty() => keys.push((flagged, true)),
        Some(pk) => keys.push((pk.columns.clone(), true)),
        None => {}
    }
    let others = constraints
        .unique_constraints
        .iter()
        .filter(|u| !u.is_primary_key)
        .map(|u| u.columns.clone())
        .chain(
            schema
                .columns
                .iter()
                .filter(|c| c.unique && !c.primary_key)
                .map(|c| vec![c.name.clone()]),
        );
    for columns in others {
        if !keys.iter().any(|(known, _)| same_columns(known, &columns)) {
            keys.push((columns, false));
        }
    }
    keys
}

fn plan_table_name(plan: &LogicalPlan) -> Option<String> {
    let value = serde_json::to_value(plan).ok()?;
    let (_, body) = value.as_object()?.iter().next()?;
    body.get("table_name")?.as_str().map(str::to_string)
}

fn plan_with_table_name(plan: &LogicalPlan, table: &str) -> Result<LogicalPlan> {
    let mut value = serde_json::to_value(plan).map_err(|e| Error::internal(format!("plan encode: {e}")))?;
    if let Some(body) = value.as_object_mut().and_then(|o| o.values_mut().next()) {
        if let Some(slot) = body.get_mut("table_name") {
            *slot = serde_json::Value::String(table.to_string());
        }
    }
    serde_json::from_value(value).map_err(|e| Error::internal(format!("plan decode: {e}")))
}

/// Does the subquery `plan` (a plan in its serialized form) have a relation
/// of its own named `name`? Then `name.column` inside it is its own column,
/// not the outer row's. A plan that does not decode counts as having one: its
/// references are left as they are.
fn subquery_shadows(plan: &serde_json::Value, name: &str) -> bool {
    serde_json::from_value::<LogicalPlan>(plan.clone())
        .map(|plan| EmbeddedDatabase::subquery_has_relation_named(&plan, name))
        .unwrap_or(true)
}

/// Does `expr` hold a subquery? The structural walk, and the debug form for
/// the expression kinds that walk does not enter.
fn has_subquery(expr: &LogicalExpr) -> bool {
    match expr {
        LogicalExpr::Literal(_)
        | LogicalExpr::Column { .. }
        | LogicalExpr::Parameter { .. }
        | LogicalExpr::DefaultValue => false,
        _ => {
            sql::Executor::expr_contains_subquery(expr) || {
                let text = format!("{expr:?}");
                text.contains("ScalarSubquery {") || text.contains("InSubquery {") || text.contains("Exists {")
            }
        }
    }
}

/// Every `table_name` a plan or expression (in its serialized form) names.
fn table_names_in(value: &serde_json::Value, out: &mut Vec<String>) {
    match value {
        serde_json::Value::Object(map) => {
            for (key, child) in map {
                match (key.as_str(), child.as_str()) {
                    ("table_name", Some(name)) => out.push(name.to_string()),
                    _ => table_names_in(child, out),
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                table_names_in(item, out);
            }
        }
        _ => {}
    }
}

/// Replace the qualifier `from` of column references by `to`, in every
/// expression of `plan` that refers to the statement's own table: a subquery
/// with a relation of its own named `from` keeps its references.
fn requalify(plan: LogicalPlan, from: &str, to: &str) -> LogicalPlan {
    fn walk(value: &mut serde_json::Value, from: &str, to: &str) {
        match value {
            serde_json::Value::Object(map) => {
                if let Some(column) = map.get_mut("Column").and_then(|c| c.as_object_mut()) {
                    if column.get("table").and_then(|t| t.as_str()) == Some(from) {
                        column.insert("table".to_string(), serde_json::Value::String(to.to_string()));
                    }
                }
                for (key, child) in map.iter_mut() {
                    if key == "subquery" && subquery_shadows(child, from) {
                        continue;
                    }
                    walk(child, from, to);
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    walk(item, from, to);
                }
            }
            _ => {}
        }
    }
    let needle = format!("table: Some({from:?})");
    if !format!("{plan:?}").contains(&needle) {
        return plan;
    }
    let Ok(mut value) = serde_json::to_value(&plan) else {
        return plan;
    };
    walk(&mut value, from, to);
    serde_json::from_value(value).unwrap_or(plan)
}

/// What follows the partition's name in `ALTER TABLE … ATTACH | DETACH
/// PARTITION name …`.
fn text_after_partition_name(statement: &str) -> &str {
    let lower = statement.to_ascii_lowercase();
    let Some(verb) = lower.find("attach").or_else(|| lower.find("detach")) else {
        return "";
    };
    let Some(keyword) = lower.get(verb..).and_then(|rest| rest.find("partition")) else {
        return "";
    };
    let after = statement.get(verb + keyword + "partition".len()..).unwrap_or_default();
    let after = after.trim_start();
    // The name: one word, a quoted span kept whole.
    let mut quoted = false;
    let mut end = after.len();
    for (index, ch) in after.char_indices() {
        if ch == '"' {
            quoted = !quoted;
        } else if ch.is_whitespace() && !quoted {
            end = index;
            break;
        }
    }
    after.get(end..).unwrap_or_default().trim().trim_end_matches(';').trim()
}

fn expr_mentions_default(expr: &LogicalExpr) -> bool {
    format!("{expr:?}").contains("DefaultValue")
}

/// At open: name the tables an operator has to look at. Reads only.
pub fn warn_at_open(storage: &storage::StorageEngine) {
    if let Ok(tables) = catalog::schema_only_parents(storage) {
        if !tables.is_empty() {
            tracing::warn!(
                "tables with partitions declared by an older, schema-only release: {}. They are ordinary tables \
                     holding their own rows; nothing is routed to or read from their partitions. To partition one: \
                     ALTER TABLE t PARTITION BY …, ALTER TABLE t ATTACH PARTITION p FOR VALUES … for each \
                     partition, then ALTER TABLE t REDISTRIBUTE",
                tables.join(", ")
            );
        }
    }
    if let Ok(tables) = catalog::tables_with_unrouted_rows(storage) {
        if !tables.is_empty() {
            tracing::warn!(
                "partitioned tables that still hold rows of their own: {}. Reads include them; ALTER TABLE t \
                     REDISTRIBUTE moves them into partitions",
                tables.join(", ")
            );
        }
    }
}

impl EmbeddedDatabase {
    /// Is `table` a partitioned table or a partition of one? Two cached lookups.
    pub(crate) fn partition_involved(&self, table: &str) -> bool {
        catalog::partitioned_table(&self.storage, table)
            .map(|t| t.is_some())
            .unwrap_or(true)
            || catalog::parent_of(&self.storage, table)
                .map(|p| p.is_some())
                .unwrap_or(true)
    }

    /// Is `table` a partitioned table? Its own storage holds no rows, so a
    /// read path that looks only there must step aside.
    pub(crate) fn partition_is_parent(&self, table: &str) -> bool {
        catalog::partitioned_table(&self.storage, table)
            .map(|t| t.is_some())
            .unwrap_or(true)
    }

    /// The partitioned table at the top of `table`'s hierarchy, else `table`
    /// itself.
    pub(crate) fn partition_root(&self, table: &str) -> String {
        let mut current = table.to_string();
        for _ in 0..64 {
            match catalog::parent_of(&self.storage, &current) {
                Ok(Some(parent)) => current = parent,
                _ => break,
            }
        }
        current
    }

    pub(crate) fn partition_planner_name(&self, raw: &str) -> String {
        let meta = self.storage.catalog();
        sql::Planner::with_catalog(&meta)
            .with_current_schema(self.current_schema())
            .with_search_path(self.current_search_path())
            .resolve_partition_name(raw)
    }

    fn partition_notice(&self, severity: &str, message: String) {
        if let Some(state) = crate::session_scoped_state_tls() {
            state.push_notice(SessionNotice {
                severity: severity.to_string(),
                code: if severity == "WARNING" { "01000" } else { "00000" }.to_string(),
                message,
            });
        }
    }

    /// Every row of `table`'s own storage, as the running statement sees it.
    pub(crate) fn partition_table_rows(
        &self,
        table: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<(Vec<Tuple>, Schema)> {
        let schema = self.storage.catalog().get_table_schema(table)?;
        let plan = LogicalPlan::Scan {
            table_name: table.to_string(),
            alias: None,
            schema: Arc::new(schema.clone()),
            projection: None,
            as_of: None,
        };
        let mut executor = sql::Executor::with_storage(&self.storage);
        if let Some(t) = txn {
            executor = executor.with_transaction(t);
        }
        Ok((executor.execute(&plan)?, schema))
    }

    /// The key of `row` (a row of a table with `schema`) for partitioned table `table`.
    pub(crate) fn partition_key_of_row(
        table: &PartitionedTable,
        schema: &Schema,
        row: &Tuple,
    ) -> Result<Vec<KeyDatum>> {
        let mut key = Vec::with_capacity(table.key.len());
        if table.is_all_plain_cols {
            for (column, data_type) in table.key.columns.iter().zip(table.key_types.iter()) {
                let index = schema
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(column))
                    .ok_or_else(|| Error::query_execution(format!("column \"{column}\" does not exist")))?;
                let value = row.values.get(index).unwrap_or(&Value::Null);
                key.push(KeyDatum::from_value(value, data_type)?);
            }
        } else {
            let evaluator = sql::Evaluator::new(Arc::new(schema.clone()));
            for (idx, data_type) in table.key_types.iter().enumerate() {
                let value = if let Some(Some(expr)) = table.key_exprs.get(idx) {
                    evaluator.evaluate(expr, row)?
                } else {
                    let col = table.key.columns.get(idx).map(String::as_str).unwrap_or_default();
                    let col_idx = schema
                        .columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(col))
                        .ok_or_else(|| Error::query_execution(format!("column \"{col}\" does not exist")))?;
                    row.values.get(col_idx).cloned().unwrap_or(Value::Null)
                };
                key.push(KeyDatum::from_value(&value, data_type)?);
            }
        }
        Ok(key)
    }

    pub(crate) fn build_partition_key_record(
        clause: &partition::PartitionByClause,
        schema: &Schema,
    ) -> Result<PartitionKeyRecord> {
        let mut columns = Vec::with_capacity(clause.items.len());
        let mut elems = Vec::with_capacity(clause.items.len());
        let mut seen_plain = Vec::new();
        for item in &clause.items {
            if let Some(coll) = &item.collation {
                sql::collation::resolve_collation_spec(coll)?;
            }
            if let Some(wanted) = &item.column {
                let column = schema
                    .columns
                    .iter()
                    .find(|c| c.name == *wanted)
                    .or_else(|| schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case(wanted)))
                    .ok_or_else(|| {
                        Error::query_execution(format!("column \"{wanted}\" named in partition key does not exist"))
                    })?;
                if !partition::key_type_supported(&column.data_type) {
                    return Err(partition::unsupported(format!(
                        "a partition key column of type {} (column \"{}\")",
                        column.data_type, column.name
                    )));
                }
                if seen_plain.contains(&column.name) {
                    return Err(Error::query_execution(format!(
                        "column \"{}\" appears more than once in partition key",
                        column.name
                    )));
                }
                seen_plain.push(column.name.clone());
                columns.push(column.name.clone());
                elems.push(partition::PartitionKeyElem {
                    column: Some(column.name.clone()),
                    expr_sql: None,
                    expr_json: None,
                    collation: item.collation.clone(),
                    opclass: item.opclass.clone(),
                });
            } else {
                let expr_sql = item.expr_sql.as_deref().unwrap_or_default();
                let (expr, ty) = partition::compile_key_expr(expr_sql, schema)?;
                if !partition::key_type_supported(&ty) {
                    return Err(partition::unsupported(format!(
                        "a partition key expression of type {ty} (\"{expr_sql}\")"
                    )));
                }
                let expr_json = serde_json::to_string(&expr)
                    .map_err(|e| Error::internal(format!("serialize partition key expression: {e}")))?;
                columns.push(String::new());
                elems.push(partition::PartitionKeyElem {
                    column: None,
                    expr_sql: Some(expr_sql.to_string()),
                    expr_json: Some(expr_json),
                    collation: item.collation.clone(),
                    opclass: item.opclass.clone(),
                });
            }
        }
        if let Some(ref auto_spec) = clause.auto_spec {
            let key_types: Vec<crate::DataType> = elems
                .iter()
                .map(|elem| {
                    if let Some(col) = &elem.column {
                        schema
                            .columns
                            .iter()
                            .find(|c| c.name.eq_ignore_ascii_case(col))
                            .map(|c| c.data_type.clone())
                            .unwrap_or(crate::DataType::Text)
                    } else {
                        let expr_sql = elem.expr_sql.as_deref().unwrap_or_default();
                        partition::compile_key_expr(expr_sql, schema)
                            .map(|(_, ty)| ty)
                            .unwrap_or(crate::DataType::Text)
                    }
                })
                .collect();
            let temp_key = PartitionKey {
                strategy: clause.strategy,
                columns: columns.clone(),
                elems: elems.clone(),
            };
            partition::validate_auto_spec_for_key(auto_spec, &temp_key, &key_types)?;
        }
        Ok(PartitionKeyRecord {
            key: PartitionKey {
                strategy: clause.strategy,
                columns,
                elems,
            },
            unrouted_rows: false,
            hash_mode: sql::params::partition_hash_mode(),
            auto_spec: clause.auto_spec.clone(),
        })
    }

    pub(crate) fn partition_materialize_mysql_inline(
        &self,
        parent: &str,
        inline: &partition::MySqlInlineSpec,
    ) -> Result<()> {
        let run = || {
            let parent_disp = display_name(parent);
            for (idx, p) in inline.partitions.iter().enumerate() {
                let child_name = p
                    .name
                    .clone()
                    .unwrap_or_else(|| format!("{parent_disp}_p{idx}"));
                let sql = if let Some(sp) = &inline.subpartition {
                    format!(
                        "CREATE TABLE {} PARTITION OF {} {} PARTITION BY {} ({})",
                        quote_ident(&child_name),
                        quote_ident(parent),
                        p.bound_sql,
                        sp.strategy.keyword(),
                        sp.columns.join(", ")
                    )
                } else {
                    format!(
                        "CREATE TABLE {} PARTITION OF {} {}",
                        quote_ident(&child_name),
                        quote_ident(parent),
                        p.bound_sql
                    )
                };
                self.execute(&sql)?;
                if let Some(sp) = &inline.subpartition {
                    for s in 0..sp.count {
                        let sp_name = format!("{child_name}_sp{s}");
                        let sp_sql = format!(
                            "CREATE TABLE {} PARTITION OF {} FOR VALUES WITH (modulus {}, remainder {s})",
                            quote_ident(&sp_name),
                            quote_ident(&child_name),
                            sp.count
                        );
                        self.execute(&sp_sql)?;
                    }
                }
            }
            Ok(())
        };
        if self.storage.is_branch_active() {
            run()
        } else {
            storage::ddl_journal::run_atomic_ddl(&self.storage, run)
        }
    }

    /// Every table that holds rows of `name`: `name` itself when it is not
    /// partitioned, else the leaves below it.
    fn partition_row_holders(&self, name: &str) -> Result<Vec<String>> {
        let mut holders = catalog::leaves(&self.storage, name)?;
        if let Some(table) = catalog::partitioned_table(&self.storage, name)? {
            if table.unrouted_rows {
                holders.push(table.name.clone());
            }
        }
        Ok(holders)
    }

    /// Refuse when the DEFAULT partition of `table` holds a row that the new
    /// bound claims.
    pub(crate) fn partition_default_has_no_row_for(
        &self,
        table: &PartitionedTable,
        bound: &PartitionBound,
    ) -> Result<()> {
        if bound.is_default() {
            return Ok(());
        }
        let Some(default) = table.partitions.iter().find(|p| p.bound.is_default()) else {
            return Ok(());
        };
        for holder in self.partition_row_holders(&default.name)? {
            let (rows, schema) = self.partition_table_rows(&holder, None)?;
            for row in &rows {
                let key = Self::partition_key_of_row(table, &schema, row)?;
                if bound.contains_with(&key, &table.key_types, table.hash_mode, &table.key_collations) {
                    return Err(Error::constraint_violation(format!(
                        "updated partition constraint for default partition \"{}\" {}",
                        display_name(&default.name),
                        partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn partition_refuse_unique_without_key(
        key_columns: &[String],
        unique_columns: &[String],
        what: &str,
    ) -> Result<()> {
        let missing = key_columns
            .iter()
            .find(|k| !unique_columns.iter().any(|u| u.eq_ignore_ascii_case(k)));
        match missing {
            Some(column) => Err(partition::unsupported(format!(
                "{what} constraint on a partitioned table must include all partitioning columns (column \"{column}\" \
                 is part of the partition key and missing from the constraint)"
            ))),
            None => Ok(()),
        }
    }

    /// What a `CREATE TABLE` statement means for the partition catalog.
    /// `None` for a statement that neither creates a partitioned table nor a
    /// partition. Everything the statement can be refused for is refused
    /// here, before anything is staged.
    pub(crate) fn partition_prepare_create(
        &self,
        plan: &LogicalPlan,
        original_sql: Option<&str>,
    ) -> Result<Option<PartitionCreate<'_>>> {
        let LogicalPlan::CreateTable {
            name,
            columns,
            if_not_exists,
            constraints,
        } = plan
        else {
            return Ok(None);
        };
        let Some(sql_text) = original_sql else {
            return Ok(None);
        };
        let spec = sql::Parser::extract_partition_of(sql_text);
        let by_clause = extract_partition_by(sql_text).transpose()?;
        if spec.is_none() && by_clause.is_none() {
            return Ok(None);
        }
        let meta = self.storage.catalog();
        if *if_not_exists && meta.table_exists(name).unwrap_or(false) {
            return Ok(None);
        }
        if self.storage.is_branch_active() {
            return Err(partition::unsupported(
                "creating a partitioned table or a partition on a branch",
            ));
        }
        let mut new_columns = columns.clone();
        let mut new_constraints = constraints.clone();
        let mut inherited_fks: Vec<(String, String, String)> = Vec::new();
        let mut parent_lock = None;
        let partition_of = if let Some(spec) = &spec {
            let parent = self.partition_planner_name(&spec.parent);
            if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
                gate.require_relation_owner(&parent)?;
            }
            // The bound is checked against the partitions the parent has while
            // no other statement can add one. Include `name` and any FK
            // referenced tables in sorted order so `stage_table_constraints`
            // sees every owner lock already held by this statement.
            let mut lock_tables: Vec<String> = vec![parent.clone(), name.clone()];
            if let Ok(pc) = meta.load_table_constraints(&parent) {
                for fk in &pc.foreign_keys {
                    lock_tables.push(fk.references_table.clone());
                }
            }
            for c in constraints {
                if let TableConstraint::ForeignKey { references_table, .. } = c {
                    lock_tables.push(references_table.clone());
                }
            }
            let lock_refs: Vec<&str> = lock_tables.iter().map(String::as_str).collect();
            parent_lock = Some(self.partition_lock(&lock_refs, "CREATE TABLE … PARTITION OF")?);
            let Some(table) = catalog::partitioned_table(&self.storage, &parent)? else {
                return Err(partition::wrong_object(format!(
                    "\"{}\" is not partitioned. A table that was given partitions by an older release has no \
                     partition key: declare it with ALTER TABLE {} PARTITION BY …, then attach the partitions",
                    display_name(&parent),
                    display_name(&parent)
                )));
            };
            let bound = parse_bound(&spec.bound, &table.key, &table.key_types)?;
            partition::validate_new_bound_with(
                display_name(name),
                &bound,
                table.partitions.iter().map(|p| (display_name(&p.name), &p.bound)),
                &table.key_collations,
            )?;
            self.partition_default_has_no_row_for(&table, &bound)?;
            // The names the partition's copies of the parent's indexes need.
            for (index, _, _) in self.partition_indexes_to_inherit(&parent, name)? {
                if meta.get_index_definition(&index)?.is_some() {
                    return Err(Error::query_execution(format!(
                        "relation \"{index}\" already exists: partition \"{}\" needs that name for its copy of an index \
                         of \"{}\"",
                        display_name(name),
                        display_name(&parent)
                    )));
                }
            }

            // The partition takes the parent's keys, defaults and checks.
            let parent_schema = meta.get_table_schema(&parent)?;
            let parent_constraints = meta.load_table_constraints(&parent)?;
            let parent_keys = table_keys(&parent_schema, &parent_constraints);
            let in_key = |column: &str, primary: bool, single: bool| {
                parent_keys.iter().any(|(columns, is_primary)| {
                    *is_primary == primary
                        && (!single || columns.len() == 1)
                        && columns.iter().any(|c| c.eq_ignore_ascii_case(column))
                })
            };
            for column in new_columns.iter_mut() {
                let Some(source) = parent_schema.columns.iter().find(|c| c.name == column.name) else {
                    continue;
                };
                // As a CREATE TABLE that declares the same keys marks them:
                // every primary key column, and a column that is a key alone.
                column.primary_key = in_key(&column.name, true, false);
                column.unique = !column.primary_key && in_key(&column.name, false, true);
                if column.default.is_none() {
                    if let Some(json) = &source.default_expr {
                        column.default = Some(serde_json::from_str::<LogicalExpr>(json).map_err(|e| {
                            Error::query_execution(format!(
                                "default of column \"{}\" of \"{}\" cannot be copied to the partition: {e}",
                                source.name,
                                display_name(&parent)
                            ))
                        })?);
                    }
                }
            }
            for (columns, primary) in &parent_keys {
                if columns.len() == 1 {
                    // Declared on the column above.
                    continue;
                }
                let constraint_name = format!(
                    "{}_{}_{}",
                    display_name(name),
                    columns.join("_"),
                    if *primary { "pkey" } else { "key" }
                );
                new_constraints.push(if *primary {
                    TableConstraint::PrimaryKey {
                        name: Some(constraint_name),
                        columns: columns.clone(),
                    }
                } else {
                    TableConstraint::Unique {
                        name: Some(constraint_name),
                        columns: columns.clone(),
                    }
                });
            }
            for check in &parent_constraints.check_constraints {
                if partition::is_internal_constraint(&check.name) {
                    continue;
                }
                let expression = serde_json::from_str::<LogicalExpr>(&check.expression).map_err(|_| {
                    partition::unsupported(format!(
                        "copying CHECK constraint \"{}\" of \"{}\" to a new partition",
                        check.name,
                        display_name(&parent)
                    ))
                })?;
                new_constraints.push(TableConstraint::Check {
                    name: Some(check.name.clone()),
                    expression,
                });
            }
            // Inherit parent foreign keys (keeping references_table unchanged, including self-refs).
            for fk in &parent_constraints.foreign_keys {
                new_constraints.push(TableConstraint::ForeignKey {
                    name: Some(fk.name.clone()),
                    columns: fk.columns.clone(),
                    references_table: fk.references_table.clone(),
                    references_columns: fk.references_columns.clone(),
                    on_delete: Some(to_logical_referential_action(fk.on_delete)),
                    on_update: Some(to_logical_referential_action(fk.on_update)),
                    deferrable: fk.deferrable,
                    initially_deferred: fk.initially_deferred,
                    enforcement: fk.enforcement,
                });
                inherited_fks.push((fk.name.clone(), parent.clone(), fk.name.clone()));
            }
            let key_columns = catalog::ancestor_key_columns(&self.storage, &parent, &table.key)?;
            new_constraints.push(TableConstraint::Check {
                name: Some(BOUND_CONSTRAINT_NAME.to_string()),
                expression: partition::bound_check_expr(name, &key_columns),
            });
            Some((parent, bound.to_sql()))
        } else {
            None
        };

        let key_record = if let Some(clause) = by_clause {
            let temp_schema = Schema {
                columns: new_columns
                    .iter()
                    .map(|c| crate::Column {
                        name: c.name.clone(),
                        data_type: c.data_type.clone(),
                        nullable: !c.not_null,
                        primary_key: c.primary_key,
                        unique: c.unique,
                        default_expr: None,
                        storage_mode: crate::ColumnStorageMode::Default,
                        source_table_name: None,
                        source_table: None,
                    })
                    .collect(),
            };
            let record = Self::build_partition_key_record(&clause, &temp_schema)?;
            let is_all_plain = record.key.is_all_plain_cols();
            let key_columns = record.key.columns.clone();
            // The columns marked as the primary key are one key together.
            let primary: Vec<String> = new_columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
            if !primary.is_empty() {
                if !is_all_plain {
                    return Err(partition::unsupported(
                        "PRIMARY KEY constraint on a table partitioned by an expression",
                    ));
                }
                Self::partition_refuse_unique_without_key(&key_columns, &primary, "PRIMARY KEY")?;
            }
            for column in &new_columns {
                if column.unique && !column.primary_key {
                    if !is_all_plain {
                        return Err(partition::unsupported(
                            "UNIQUE constraint on a table partitioned by an expression",
                        ));
                    }
                    Self::partition_refuse_unique_without_key(
                        &key_columns,
                        std::slice::from_ref(&column.name),
                        "UNIQUE",
                    )?;
                }
            }
            for constraint in &new_constraints {
                match constraint {
                    TableConstraint::PrimaryKey { columns, .. } => {
                        if !is_all_plain {
                            return Err(partition::unsupported(
                                "PRIMARY KEY constraint on a table partitioned by an expression",
                            ));
                        }
                        Self::partition_refuse_unique_without_key(&key_columns, columns, "PRIMARY KEY")?;
                    }
                    TableConstraint::Unique { columns, .. } => {
                        if !is_all_plain {
                            return Err(partition::unsupported(
                                "UNIQUE constraint on a table partitioned by an expression",
                            ));
                        }
                        Self::partition_refuse_unique_without_key(&key_columns, columns, "UNIQUE")?;
                    }
                    TableConstraint::ForeignKey { .. } | TableConstraint::Check { .. } => {}
                }
            }
            new_constraints.push(TableConstraint::Check {
                name: Some(PARENT_CONSTRAINT_NAME.to_string()),
                expression: LogicalExpr::Literal(Value::Boolean(true)),
            });
            Some(record)
        } else {
            None
        };

        Ok(Some(PartitionCreate {
            plan: LogicalPlan::CreateTable {
                name: name.clone(),
                columns: new_columns,
                if_not_exists: *if_not_exists,
                constraints: new_constraints,
            },
            key: key_record,
            partition_of,
            inherited_fks,
            _parent_lock: parent_lock,
        }))
    }

    /// The catalog locks of `tables`, for a statement that changes the
    /// partitions of one of them: taken before it reads the partitions it
    /// checks against, held until the value drops.
    fn partition_lock(&self, tables: &[&str], statement: &str) -> Result<ParentLock<'_>> {
        let mut sorted: Vec<&str> = tables.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        let scope = self.storage.table_locks().statement_scope();
        let guard = self.storage.main_catalog_write(&sorted, statement)?;
        Ok(ParentLock {
            _guard: guard,
            _scope: scope,
        })
    }

    /// Stage the partition records of a `CREATE TABLE` into its DDL batch.
    pub(crate) fn partition_stage_create(
        &self,
        create: &PartitionCreate<'_>,
        name: &str,
        ddl: &mut storage::DdlBatch<'_>,
    ) -> Result<()> {
        if let Some(record) = &create.key {
            catalog::stage_key_record(name, record, ddl)?;
        }
        if let Some((parent, bound_sql)) = &create.partition_of {
            catalog::stage_partition(parent, name, bound_sql, ddl)?;
        }
        for (fk_name, parent_table, parent_fk_name) in &create.inherited_fks {
            catalog::stage_fk_parent(name, fk_name, parent_table, parent_fk_name, ddl)?;
        }
        Ok(())
    }

    fn partition_after_ddl(&self) {
        catalog::forget(&self.storage);
        self.invalidate_plan_cache();
        self.invalidate_result_cache();
    }

    /// `ALTER TABLE parent ATTACH PARTITION child { FOR VALUES … | DEFAULT }`.
    pub(crate) fn partition_attach(&self, parent: &str, child: &str, statement: &str) -> Result<u64> {
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(parent)?;
            gate.require_relation_owner(child)?;
        }
        let bound_text = text_after_partition_name(statement);
        let meta = self.storage.catalog();
        if self.storage.is_branch_active() {
            return self.partition_attach_on_branch(parent, child, bound_text);
        }
        // Both tables are locked before the partitions and rows are checked, so
        // no other statement adds a partition or a row in between.
        let _lock = self.partition_lock(&[parent, child], "ALTER TABLE … ATTACH PARTITION")?;
        let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
            return Err(partition::wrong_object(format!(
                "\"{}\" is not partitioned. Declare its partition key first: ALTER TABLE {} PARTITION BY …",
                display_name(parent),
                display_name(parent)
            )));
        };
        if catalog::detach_pending_ts(&self.storage, child)?.is_some() {
            return Err(partition::object_not_in_prerequisite_state(format!(
                "cannot attach \"{}\" while it is pending detach; run DETACH PARTITION ... FINALIZE first",
                display_name(child)
            )));
        }
        if catalog::parent_of(&self.storage, child)?.is_some() {
            return Err(partition::wrong_object(format!(
                "\"{}\" is already a partition",
                display_name(child)
            )));
        }
        if crate::storage::shard_catalog::key_record(&self.storage, child)?.is_some() {
            return Err(Error::sql_state(
                "42809",
                format!(
                    "cannot attach \"{}\" because it declares its own SHARD KEY; drop its SHARD KEY first",
                    display_name(child)
                ),
            ));
        }
        if let Some(root_sk) = crate::storage::shard_catalog::shard_key_info(&self.storage, parent)? {
            crate::shard::ddl::check_no_active_move_for_ddl(&self.storage, "ATTACH PARTITION on a sharded table")?;
            crate::shard::ddl::validate_existing_rows_served(&self.storage, child, &root_sk.columns)?;
        }
        // A table cannot become a partition of itself, at any distance.
        let mut above = parent.to_string();
        for _ in 0..64 {
            if above == child {
                return Err(partition::wrong_object(format!(
                    "\"{}\" cannot become a partition of \"{}\": that would make it a partition of itself",
                    display_name(child),
                    display_name(parent)
                )));
            }
            match catalog::parent_of(&self.storage, &above)? {
                Some(next) => above = next,
                None => break,
            }
        }
        let parent_schema = meta.get_table_schema(parent)?;
        let child_schema = meta.get_table_schema(child)?;
        let same_shape = parent_schema.columns.len() == child_schema.columns.len()
            && parent_schema
                .columns
                .iter()
                .zip(child_schema.columns.iter())
                .all(|(p, c)| p.name == c.name && p.data_type == c.data_type);
        if !same_shape {
            return Err(partition::unsupported(format!(
                "attaching \"{}\": its columns must have the names, types and order of the columns of \"{}\"",
                display_name(child),
                display_name(parent)
            )));
        }
        let mut constraints = meta.load_table_constraints(child)?;
        let parent_constraints = meta.load_table_constraints(parent)?;
        let child_keys = table_keys(&child_schema, &constraints);
        for (columns, primary) in table_keys(&parent_schema, &parent_constraints) {
            if !child_keys.iter().any(|(known, _)| same_columns(known, &columns)) {
                return Err(partition::unsupported(format!(
                    "attaching \"{}\": it needs a {} constraint on ({}) like the one of \"{}\"",
                    display_name(child),
                    if primary { "PRIMARY KEY" } else { "UNIQUE" },
                    columns.join(", "),
                    display_name(parent)
                )));
            }
        }
        let bound = parse_bound(bound_text, &table.key, &table.key_types)?;
        partition::validate_new_bound_with(
            display_name(child),
            &bound,
            table.partitions.iter().map(|p| (display_name(&p.name), &p.bound)),
            &table.key_collations,
        )?;
        // The rows the table already holds (in its partitions, when it is
        // itself partitioned) must fit the bound.
        let others: Vec<&PartitionBound> = table.partitions.iter().map(|p| &p.bound).collect();
        for holder in self.partition_row_holders(child)? {
            let (rows, schema) = self.partition_table_rows(&holder, None)?;
            for row in &rows {
                let key = Self::partition_key_of_row(&table, &schema, row)?;
                let fits = if bound.is_default() {
                    !others.iter().any(|b| b.contains(&key))
                } else {
                    bound.contains(&key)
                };
                if !fits {
                    return Err(Error::constraint_violation(format!(
                        "partition constraint of relation \"{}\" {}",
                        display_name(child),
                        partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                    )));
                }
            }
        }
        self.partition_default_has_no_row_for(&table, &bound)?;

        // Validate parent foreign keys against existing rows of `child` (and link/clone them).
        let mut fk_links: Vec<(String, String, String, String)> = Vec::new();
        let mut child_fk_specs: Vec<(String, sql::ForeignKeyConstraint)> = Vec::new();
        for pfk in &parent_constraints.foreign_keys {
            if let Some(existing) = constraints
                .foreign_keys
                .iter()
                .find(|cfk| same_fk_definition(cfk, pfk))
            {
                fk_links.push((child.to_string(), existing.name.clone(), parent.to_string(), pfk.name.clone()));
                child_fk_specs.push((existing.name.clone(), pfk.clone()));
            } else {
                self.partition_validate_fk_rows(
                    child,
                    &pfk.columns,
                    &pfk.references_table,
                    &pfk.references_columns,
                    pfk.enforcement,
                )?;
                let cloned_name = non_colliding_fk_name(&constraints, child, &pfk.name);
                let mut cloned = pfk.clone();
                cloned.name = cloned_name.clone();
                cloned.table_name = child.to_string();
                constraints.foreign_keys.push(cloned);
                fk_links.push((child.to_string(), cloned_name.clone(), parent.to_string(), pfk.name.clone()));
                child_fk_specs.push((cloned_name, pfk.clone()));
            }
        }

        let key_columns = catalog::ancestor_key_columns(&self.storage, parent, &table.key)?;
        constraints
            .check_constraints
            .retain(|c| c.name != BOUND_CONSTRAINT_NAME);
        constraints.add_check(sql::CheckConstraint::new(
            BOUND_CONSTRAINT_NAME.to_string(),
            child.to_string(),
            serde_json::to_string(&partition::bound_check_expr(child, &key_columns)).unwrap_or_default(),
        ));
        // The partitions below the attached table, at every level: their bound
        // constraints now also have to see the key columns of the tables above it,
        // and any inherited parent FKs propagate downward too.
        let mut below: Vec<(String, sql::TableConstraints)> = Vec::new();
        let mut frontier: Vec<(String, Vec<(String, sql::ForeignKeyConstraint)>)> =
            vec![(child.to_string(), child_fk_specs)];
        while let Some((name, parent_fks)) = frontier.pop() {
            let Some(level) = catalog::partitioned_table(&self.storage, &name)? else {
                continue;
            };
            let mut columns = catalog::ancestor_key_columns(&self.storage, &name, &level.key)?;
            for column in &key_columns {
                if !columns.iter().any(|c| c.eq_ignore_ascii_case(column)) {
                    columns.push(column.clone());
                }
            }
            for partition in &level.partitions {
                let mut theirs = meta.load_table_constraints(&partition.name)?;
                theirs.check_constraints.retain(|c| c.name != BOUND_CONSTRAINT_NAME);
                theirs.add_check(sql::CheckConstraint::new(
                    BOUND_CONSTRAINT_NAME.to_string(),
                    partition.name.clone(),
                    serde_json::to_string(&partition::bound_check_expr(&partition.name, &columns)).unwrap_or_default(),
                ));
                let mut next_fks = Vec::new();
                for (parent_fk_name, pfk) in &parent_fks {
                    if let Some(existing) = theirs
                        .foreign_keys
                        .iter()
                        .find(|cfk| same_fk_definition(cfk, pfk))
                    {
                        fk_links.push((
                            partition.name.clone(),
                            existing.name.clone(),
                            name.clone(),
                            parent_fk_name.clone(),
                        ));
                        next_fks.push((existing.name.clone(), pfk.clone()));
                    } else {
                        let cloned_name = non_colliding_fk_name(&theirs, &partition.name, parent_fk_name);
                        let mut cloned = pfk.clone();
                        cloned.name = cloned_name.clone();
                        cloned.table_name = partition.name.clone();
                        theirs.foreign_keys.push(cloned);
                        fk_links.push((
                            partition.name.clone(),
                            cloned_name.clone(),
                            name.clone(),
                            parent_fk_name.clone(),
                        ));
                        next_fks.push((cloned_name, pfk.clone()));
                    }
                }
                below.push((partition.name.clone(), theirs));
                frontier.push((partition.name.clone(), next_fks));
            }
        }
        // Gap H: index inheritance, trigger inheritance, bound constraints, FK links, and catalog link commit atomically.
        storage::ddl_journal::run_atomic_ddl(&self.storage, || {
            self.partition_inherit_indexes(parent, child, None)?;
            self.inherit_row_triggers_to_partition(parent, child)?;
            let mut ddl = storage::DdlBatch::new(&self.storage);
            // Every table whose records this statement writes, locked together in sorted order.
            let scope = self.storage.table_locks().statement_scope();
            ddl.hold_until_published(scope);
            let mut written: Vec<&str> = vec![parent, child];
            written.extend(below.iter().map(|(name, _)| name.as_str()));
            for fk in &constraints.foreign_keys {
                written.push(fk.references_table.as_str());
            }
            for (_, theirs) in &below {
                for fk in &theirs.foreign_keys {
                    written.push(fk.references_table.as_str());
                }
            }
            written.sort_unstable();
            written.dedup();
            let guard = self
                .storage
                .main_catalog_write(&written, "ALTER TABLE … ATTACH PARTITION")?;
            ddl.hold_until_published(guard);
            catalog::stage_partition(parent, child, &bound.to_sql(), &mut ddl)?;
            meta.stage_table_constraints(child, &constraints, &mut ddl)?;
            for (name, theirs) in &below {
                meta.stage_table_constraints(name, theirs, &mut ddl)?;
            }
            for (child_tbl, child_fk, parent_tbl, parent_fk) in &fk_links {
                catalog::stage_fk_parent(child_tbl, child_fk, parent_tbl, parent_fk, &mut ddl)?;
            }
            ddl.commit()?.wait_replicated();
            Ok(())
        })?;
        self.partition_after_ddl();
        Ok(0)
    }

    /// `ALTER TABLE parent ATTACH PARTITION child ...` scoped to the active branch overlay.
    fn partition_attach_on_branch(&self, parent: &str, child: &str, bound_text: &str) -> Result<u64> {
        let Some(view) = self.storage.branch_view()? else {
            return Err(partition::unsupported("ATTACH PARTITION on an inactive branch"));
        };
        let _section = self.branch_ddl_section(&view)?;
        let mut lock_order = [parent, child];
        lock_order.sort_unstable();
        let _locks: Vec<_> = lock_order
            .into_iter()
            .map(|t| self.branch_ddl_preflight(&view, None, t, "ALTER TABLE … ATTACH PARTITION"))
            .collect::<Result<Vec<_>>>()?;

        let meta = self.storage.catalog();
        let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
            return Err(partition::wrong_object(format!(
                "\"{}\" is not partitioned. Declare its partition key first: ALTER TABLE {} PARTITION BY …",
                display_name(parent),
                display_name(parent)
            )));
        };
        if catalog::parent_of(&self.storage, child)?.is_some() {
            return Err(partition::wrong_object(format!(
                "\"{}\" is already a partition",
                display_name(child)
            )));
        }
        let mut above = parent.to_string();
        for _ in 0..64 {
            if above == child {
                return Err(partition::wrong_object(format!(
                    "\"{}\" cannot become a partition of \"{}\": that would make it a partition of itself",
                    display_name(child),
                    display_name(parent)
                )));
            }
            match catalog::parent_of(&self.storage, &above)? {
                Some(next) => above = next,
                None => break,
            }
        }
        let parent_schema = meta.get_table_schema(parent)?;
        let child_schema = meta.get_table_schema(child)?;
        let same_shape = parent_schema.columns.len() == child_schema.columns.len()
            && parent_schema
                .columns
                .iter()
                .zip(child_schema.columns.iter())
                .all(|(p, c)| p.name == c.name && p.data_type == c.data_type);
        if !same_shape {
            return Err(partition::unsupported(format!(
                "attaching \"{}\": its columns must have the names, types and order of the columns of \"{}\"",
                display_name(child),
                display_name(parent)
            )));
        }
        let constraints = meta.load_table_constraints(child)?;
        let parent_constraints = meta.load_table_constraints(parent)?;
        let child_keys = table_keys(&child_schema, &constraints);
        for (columns, primary) in table_keys(&parent_schema, &parent_constraints) {
            if !child_keys.iter().any(|(known, _)| same_columns(known, &columns)) {
                return Err(partition::unsupported(format!(
                    "attaching \"{}\": it needs a {} constraint on ({}) like the one of \"{}\"",
                    display_name(child),
                    if primary { "PRIMARY KEY" } else { "UNIQUE" },
                    columns.join(", "),
                    display_name(parent)
                )));
            }
        }
        let bound = parse_bound(bound_text, &table.key, &table.key_types)?;
        partition::validate_new_bound_with(
            display_name(child),
            &bound,
            table.partitions.iter().map(|p| (display_name(&p.name), &p.bound)),
            &table.key_collations,
        )?;
        let others: Vec<&PartitionBound> = table.partitions.iter().map(|p| &p.bound).collect();
        for holder in self.partition_row_holders(child)? {
            let (rows, schema) = self.partition_table_rows(&holder, None)?;
            for row in &rows {
                let key = Self::partition_key_of_row(&table, &schema, row)?;
                let fits = if bound.is_default() {
                    !others
                        .iter()
                        .any(|b| b.contains_with(&key, &table.key_types, table.hash_mode, &table.key_collations))
                } else {
                    bound.contains_with(&key, &table.key_types, table.hash_mode, &table.key_collations)
                };
                if !fits {
                    return Err(Error::constraint_violation(format!(
                        "partition constraint of relation \"{}\" {}",
                        display_name(child),
                        partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                    )));
                }
            }
        }
        self.partition_default_has_no_row_for(&table, &bound)?;

        let level = view.branch_id();
        let pchain = crate::branch_schema::parent_chain(&view);
        let mut children = catalog::child_list_active(&self.storage, parent)?;
        if !children.iter().any(|c| c == child) {
            children.push(child.to_string());
        }
        let mut batch = rocksdb::WriteBatch::default();
        catalog::stage_branch_partbase_if_absent(&self.storage, level, parent, pchain, &mut batch)?;
        catalog::stage_branch_partbound(&self.storage, level, child, Some(&bound.to_sql()), &mut batch)?;
        catalog::stage_branch_partparent(&self.storage, level, child, Some(parent), &mut batch)?;
        catalog::stage_branch_partchild(&self.storage, level, parent, &children, &mut batch)?;
        catalog::commit_branch_partition_batch(&self.storage, level, batch)?;
        Ok(0)
    }

    /// `ALTER TABLE parent DETACH PARTITION child` scoped to the active branch overlay.
    fn partition_detach_on_branch(&self, parent: &str, child: &str, mode: DetachMode) -> Result<u64> {
        if mode == DetachMode::Finalize {
            return Err(partition::object_not_in_prerequisite_state(format!(
                "partition \"{}\" is not pending detach on this branch",
                display_name(child)
            )));
        }
        if mode == DetachMode::Concurrently {
            self.partition_notice(
                "NOTICE",
                "DETACH PARTITION CONCURRENTLY on a branch runs as plain DETACH PARTITION (branch DDL is exclusive)"
                    .to_string(),
            );
        }
        let Some(view) = self.storage.branch_view()? else {
            return Err(partition::unsupported("DETACH PARTITION on an inactive branch"));
        };
        let _section = self.branch_ddl_section(&view)?;
        let mut lock_order = [parent, child];
        lock_order.sort_unstable();
        let _locks: Vec<_> = lock_order
            .into_iter()
            .map(|t| self.branch_ddl_preflight(&view, None, t, "ALTER TABLE … DETACH PARTITION"))
            .collect::<Result<Vec<_>>>()?;

        if catalog::parent_of(&self.storage, child)?.as_deref() != Some(parent) {
            return Err(Error::query_execution(format!(
                "relation \"{}\" is not a partition of relation \"{}\"",
                display_name(child),
                display_name(parent)
            )));
        }
        self.partition_check_detach_inbound_fks(parent, child)?;

        let level = view.branch_id();
        let pchain = crate::branch_schema::parent_chain(&view);
        let mut children = catalog::child_list_active(&self.storage, parent)?;
        children.retain(|c| c != child);
        let mut batch = rocksdb::WriteBatch::default();
        catalog::stage_branch_partbase_if_absent(&self.storage, level, parent, pchain, &mut batch)?;
        catalog::stage_branch_partbound(&self.storage, level, child, None, &mut batch)?;
        catalog::stage_branch_partparent(&self.storage, level, child, None, &mut batch)?;
        catalog::stage_branch_partchild(&self.storage, level, parent, &children, &mut batch)?;
        catalog::commit_branch_partition_batch(&self.storage, level, batch)?;
        Ok(0)
    }
    /// against an outbound foreign key (MATCH SIMPLE: rows with any NULL key column pass).
    fn partition_validate_fk_rows(
        &self,
        table_or_child: &str,
        fk_columns: &[String],
        references_table: &str,
        references_columns: &[String],
        enforcement: sql::ConstraintEnforcement,
    ) -> Result<()> {
        if enforcement == sql::ConstraintEnforcement::NotEnforced
            || self.session_fk_mode() == crate::FkValidationMode::Off
            || *self.fk_validation_source.read() == crate::FkValidationSource::Proxy
        {
            return Ok(());
        }
        let catalog = self.storage.catalog();
        let ref_cols = Self::resolve_fk_referenced_columns(&catalog, references_table, references_columns)?;
        for holder in self.partition_row_holders(table_or_child)? {
            let (rows, schema) = self.partition_table_rows(&holder, None)?;
            for row in &rows {
                let mut probe = Vec::with_capacity(fk_columns.len());
                let mut has_null = false;
                for col in fk_columns {
                    let Some(idx) = schema.get_column_index(col) else {
                        return Err(Self::fk_column_does_not_exist(col));
                    };
                    let val = row.values.get(idx).cloned().unwrap_or(Value::Null);
                    if matches!(val, Value::Null) {
                        has_null = true;
                        break;
                    }
                    probe.push(val);
                }
                if has_null {
                    continue;
                }
                if !self.check_referencing_rows_exist(references_table, &ref_cols, &probe, None)? {
                    return Err(Error::constraint_violation(format!(
                        "foreign key constraint on table \"{}\" referencing \"{}\" violated by existing row",
                        display_name(table_or_child),
                        display_name(references_table)
                    )));
                }
            }
        }
        Ok(())
    }

    /// Refuse `DETACH PARTITION` if any inbound FK referencing `parent` (or its
    /// ancestors) still has referencing rows matching rows held in `child`.
    fn partition_check_detach_inbound_fks(&self, parent: &str, child: &str) -> Result<()> {
        if self.session_fk_mode() == crate::FkValidationMode::Off
            || *self.fk_validation_source.read() == crate::FkValidationSource::Proxy
        {
            return Ok(());
        }
        let referencing = self.storage.catalog().get_referencing_fks_with_ancestors(parent)?;
        if referencing.is_empty() {
            return Ok(());
        }
        let mut child_tree: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut frontier = vec![child.to_string()];
        while let Some(cur) = frontier.pop() {
            if child_tree.insert(cur.clone()) {
                if let Some(pt) = catalog::partitioned_table(&self.storage, &cur)? {
                    frontier.extend(pt.partitions.iter().map(|p| p.name.clone()));
                }
            }
        }
        let holders = self.partition_row_holders(child)?;
        for fk in &referencing {
            if fk.enforcement == sql::ConstraintEnforcement::NotEnforced
                || child_tree.contains(&fk.table_name)
            {
                continue;
            }
            if let Some(pt) = catalog::partitioned_table(&self.storage, &fk.table_name)? {
                if !pt.unrouted_rows {
                    continue;
                }
            }
            for holder in &holders {
                let (rows, schema) = self.partition_table_rows(holder, None)?;
                for row in &rows {
                    let mut ref_vals = Vec::with_capacity(fk.references_columns.len());
                    let mut has_null = false;
                    for col in &fk.references_columns {
                        let val = schema
                            .get_column_index(col)
                            .and_then(|idx| row.values.get(idx).cloned())
                            .unwrap_or(Value::Null);
                        if matches!(val, Value::Null) {
                            has_null = true;
                            break;
                        }
                        ref_vals.push(val);
                    }
                    if has_null {
                        continue;
                    }
                    if self.check_referencing_rows_exist(&fk.table_name, &fk.columns, &ref_vals, None)? {
                        return Err(Error::constraint_violation(format!(
                            "removing partition \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
                            display_name(child),
                            fk.name,
                            display_name(&fk.table_name)
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    fn partition_wait_detach_snapshots(&self, child: &str, step1a_commit_ts: u64) -> Result<()> {
        let timeout_ms = crate::session_lock_timeout_tls()
            .filter(|&ms| ms > 0)
            .or_else(|| self.effective_statement_timeout_ms());
        let started = std::time::Instant::now();
        let conflict = self.storage.conflict_registry();
        while conflict.has_active_snapshot_at_or_below(step1a_commit_ts) {
            if crate::session_take_cancel_request() {
                return Err(Error::query_cancelled("DETACH PARTITION CONCURRENTLY cancelled"));
            }
            let waited = started.elapsed();
            if let Some(limit_ms) = timeout_ms {
                if waited >= std::time::Duration::from_millis(limit_ms) {
                    return Err(Error::table_lock_timeout(
                        child,
                        "an active transaction holds a snapshot from before DETACH CONCURRENTLY",
                        waited,
                    ));
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        Ok(())
    }

    /// `ALTER TABLE parent DETACH PARTITION child [CONCURRENTLY | FINALIZE]`:
    /// the partition becomes an ordinary table again and keeps its rows.
    /// `CONCURRENTLY` executes the PostgreSQL 2-phase protocol using
    /// `meta:partdetach:<child>` and `WriteConflictRegistry::has_active_snapshot_at_or_below`.
    pub(crate) fn partition_detach(&self, parent: &str, child: &str, statement: &str) -> Result<u64> {
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(parent)?;
        }
        let tail = text_after_partition_name(statement);
        let mode = if tail.is_empty() {
            DetachMode::Plain
        } else if tail.eq_ignore_ascii_case("CONCURRENTLY") {
            DetachMode::Concurrently
        } else if tail.eq_ignore_ascii_case("FINALIZE") {
            DetachMode::Finalize
        } else {
            return Err(Error::sql_parse(format!(
                "unexpected text after DETACH PARTITION: {tail}"
            )));
        };
        if self.storage.is_branch_active() {
            return self.partition_detach_on_branch(parent, child, mode);
        }
        let meta = self.storage.catalog();
        if catalog::parent_of(&self.storage, child)?.as_deref() != Some(parent) {
            return Err(Error::query_execution(format!(
                "relation \"{}\" is not a partition of relation \"{}\"",
                display_name(child),
                display_name(parent)
            )));
        }
        let pending_ts = catalog::detach_pending_ts(&self.storage, child)?;
        match (mode, pending_ts) {
            (DetachMode::Plain | DetachMode::Concurrently, Some(_)) => {
                return Err(partition::object_not_in_prerequisite_state(format!(
                    "partition \"{}\" is already pending detach; run ALTER TABLE {} DETACH PARTITION {} FINALIZE",
                    display_name(child),
                    display_name(parent),
                    display_name(child)
                )));
            }
            (DetachMode::Finalize, None) => {
                return Err(partition::object_not_in_prerequisite_state(format!(
                    "partition \"{}\" is not pending detach",
                    display_name(child)
                )));
            }
            _ => {}
        }

        // Phase 1a + 1b for CONCURRENTLY / FINALIZE.
        match mode {
            DetachMode::Plain => {
                self.partition_check_detach_inbound_fks(parent, child)?;
            }
            DetachMode::Concurrently => {
                self.partition_check_detach_inbound_fks(parent, child)?;
                let step1a_commit_ts = storage::ddl_journal::run_atomic_ddl(&self.storage, || {
                    let mut ddl = storage::DdlBatch::new(&self.storage);
                    let scope = self.storage.table_locks().statement_scope();
                    ddl.hold_until_published(scope);
                    let mut tables_lock = [parent, child];
                    tables_lock.sort_unstable();
                    let guard = self
                        .storage
                        .main_catalog_write(&tables_lock, "ALTER TABLE … DETACH PARTITION CONCURRENTLY")?;
                    ddl.hold_until_published(guard);
                    let ts = self.storage.current_timestamp();
                    let _ = self.storage.next_timestamp();
                    catalog::stage_detach_pending(child, ts, &mut ddl)?;
                    ddl.commit()?.wait_replicated();
                    Ok(ts)
                })?;
                self.partition_after_ddl();
                // Wait outside any catalog lock; on timeout meta:partdetach:<child> stays persisted.
                self.partition_wait_detach_snapshots(child, step1a_commit_ts)?;
            }
            DetachMode::Finalize => {
                if let Some(ts) = pending_ts {
                    self.partition_wait_detach_snapshots(child, ts)?;
                }
            }
        }

        // Phase 2: finalize detach atomically.
        storage::ddl_journal::run_atomic_ddl(&self.storage, || {
            self.partition_check_detach_inbound_fks(parent, child)?;
            let mut ddl = storage::DdlBatch::new(&self.storage);
            let scope = self.storage.table_locks().statement_scope();
            ddl.hold_until_published(scope);
            let fk_refs: Vec<String> = meta
                .load_table_constraints(child)?
                .foreign_keys
                .into_iter()
                .map(|fk| fk.references_table)
                .collect();
            let mut tables_lock: Vec<&str> = vec![parent, child];
            for r in &fk_refs {
                tables_lock.push(r.as_str());
            }
            tables_lock.sort_unstable();
            tables_lock.dedup();
            let guard = self
                .storage
                .main_catalog_write(&tables_lock, "ALTER TABLE … DETACH PARTITION")?;
            ddl.hold_until_published(guard);
            if !catalog::stage_detach(parent, child, &mut ddl)? {
                return Err(Error::query_execution(format!(
                    "relation \"{}\" is not a partition of relation \"{}\"",
                    display_name(child),
                    display_name(parent)
                )));
            }
            catalog::stage_detach_pending_clear(child, &mut ddl);
            let mut constraints = meta.load_table_constraints(child)?;
            let before = constraints.check_constraints.len();
            constraints
                .check_constraints
                .retain(|c| c.name != BOUND_CONSTRAINT_NAME);
            if constraints.check_constraints.len() != before {
                meta.stage_table_constraints(child, &constraints, &mut ddl)?;
            }
            // Detached partition keeps its indexes as independent standalone indexes.
            for (idx_name, def) in meta.list_index_definitions()? {
                if def.table_name == child && catalog::index_parent(&self.storage, &idx_name)?.is_some() {
                    catalog::stage_index_parent_delete(&idx_name, &mut ddl);
                }
            }
            // Detached partition keeps its foreign keys as standalone FKs.
            for (fk_name, _, _) in catalog::all_fk_parents_for_table(&self.storage, child)? {
                catalog::stage_fk_parent_delete(child, &fk_name, &mut ddl);
            }
            ddl.commit()?.wait_replicated();
            // Gap G: remove inherited row triggers linked to this parent.
            self.detach_inherited_triggers_from_partition(parent, child)?;
            Ok(())
        })?;
        self.partition_after_ddl();
        Ok(0)
    }

    /// `ALTER TABLE t PARTITION BY …` and `ALTER TABLE t REDISTRIBUTE`: `None`
    /// for any other statement.
    pub(crate) fn partition_alter_statement(&self, sql_text: &str) -> Result<Option<u64>> {
        let trimmed = sql_text.trim().trim_end_matches(';').trim_end();
        if !crate::starts_with_icase(trimmed, "ALTER TABLE") {
            return Ok(None);
        }
        let mut words = trimmed.split_whitespace().skip(2).peekable();
        if words.peek().is_some_and(|w| w.eq_ignore_ascii_case("IF")) {
            words.next();
            words.next();
        }
        if words.peek().is_some_and(|w| w.eq_ignore_ascii_case("ONLY")) {
            words.next();
        }
        let (Some(raw_name), Some(verb)) = (words.next(), words.next()) else {
            return Ok(None);
        };
        let redistribute = verb.eq_ignore_ascii_case("REDISTRIBUTE") && words.peek().is_none();
        let partition_by =
            verb.eq_ignore_ascii_case("PARTITION") && words.peek().is_some_and(|w| w.eq_ignore_ascii_case("BY"));
        // Wave P6 (Gap O): SET PARTITION TIER / SET PARTITION LIFECYCLE / DROP PARTITION LIFECYCLE / RUN PARTITION LIFECYCLE.
        let rest_tokens: Vec<&str> = words.collect();
        let set_tier = verb.eq_ignore_ascii_case("SET")
            && rest_tokens.len() >= 3
            && rest_tokens.first().is_some_and(|w| w.eq_ignore_ascii_case("PARTITION"))
            && rest_tokens.get(1).is_some_and(|w| w.eq_ignore_ascii_case("TIER"));
        let set_lifecycle = verb.eq_ignore_ascii_case("SET")
            && rest_tokens.len() >= 2
            && rest_tokens.first().is_some_and(|w| w.eq_ignore_ascii_case("PARTITION"))
            && rest_tokens.get(1).is_some_and(|w| w.eq_ignore_ascii_case("LIFECYCLE"));
        let drop_lifecycle = verb.eq_ignore_ascii_case("DROP")
            && rest_tokens.len() == 2
            && rest_tokens.first().is_some_and(|w| w.eq_ignore_ascii_case("PARTITION"))
            && rest_tokens.get(1).is_some_and(|w| w.eq_ignore_ascii_case("LIFECYCLE"));
        let run_lifecycle = verb.eq_ignore_ascii_case("RUN")
            && rest_tokens.len() >= 2
            && rest_tokens.first().is_some_and(|w| w.eq_ignore_ascii_case("PARTITION"))
            && rest_tokens.get(1).is_some_and(|w| w.eq_ignore_ascii_case("LIFECYCLE"));
        if !redistribute && !partition_by && !set_tier && !set_lifecycle && !drop_lifecycle && !run_lifecycle {
            return Ok(None);
        }
        let name = self.partition_planner_name(raw_name);
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(&name)?;
        }
        let meta = self.storage.catalog();
        if !meta.table_exists(&name)? {
            return Err(Error::query_execution(format!(
                "relation \"{}\" does not exist",
                raw_name.trim_matches('"')
            )));
        }
        if self.storage.is_branch_active() {
            return Err(partition::unsupported(
                "changing the partitioning of a table on a branch",
            ));
        }
        if set_tier {
            let tier_tok = rest_tokens.get(2).copied().unwrap_or_default();
            let tier = partition::PartitionTier::parse(tier_tok)
                .ok_or_else(|| Error::sql_state("22023", format!("unknown partition tier \"{tier_tok}\"")))?;
            let prec = if rest_tokens.get(3).is_some_and(|w| w.eq_ignore_ascii_case("PRECISION")) {
                let ptok = rest_tokens.get(4).copied().unwrap_or_default();
                Some(
                    partition::TierPrecision::parse(ptok)
                        .ok_or_else(|| Error::sql_state("22023", format!("unknown precision \"{ptok}\"")))?,
                )
            } else {
                None
            };
            self.set_partition_tier(&name, tier, prec)?;
            return Ok(Some(0));
        }
        if set_lifecycle {
            let pos = trimmed
                .to_ascii_uppercase()
                .find("LIFECYCLE")
                .ok_or_else(|| Error::sql_parse("missing LIFECYCLE clause"))?;
            let after = trimmed.get(pos + "LIFECYCLE".len()..).unwrap_or_default().trim();
            let inner = after
                .strip_prefix('(')
                .and_then(|s| s.strip_suffix(')'))
                .ok_or_else(|| Error::sql_parse("LIFECYCLE requires parentheses (...)"))?;
            let policy = partition::parse_lifecycle_clause(inner)?;
            if catalog::partitioned_table(&self.storage, &name)?.is_none() {
                return Err(partition::wrong_object(format!("\"{}\" is not partitioned", display_name(&name))));
            }
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_lifecycle_policy(&name, Some(&policy), &mut ddl)?;
            ddl.commit()?.wait_replicated();
            return Ok(Some(0));
        }
        if drop_lifecycle {
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_lifecycle_policy(&name, None, &mut ddl)?;
            ddl.commit()?.wait_replicated();
            return Ok(Some(0));
        }
        if run_lifecycle {
            let ref_ts = if rest_tokens.len() >= 5
                && rest_tokens.get(2).is_some_and(|w| w.eq_ignore_ascii_case("AS"))
                && rest_tokens.get(3).is_some_and(|w| w.eq_ignore_ascii_case("OF"))
            {
                let lit = rest_tokens.get(4..).unwrap_or_default().join(" ");
                partition::parse_timestamp_unix_secs(&lit)?
            } else {
                chrono::Utc::now().timestamp()
            };
            let report = self.run_partition_lifecycle(Some(&name), ref_ts)?;
            return Ok(Some(report.total() as u64));
        }
        if redistribute {
            return self.partition_redistribute(&name).map(Some);
        }

        // ALTER TABLE t PARTITION BY …
        if catalog::partitioned_table(&self.storage, &name)?.is_some() {
            return Err(partition::wrong_object(format!(
                "\"{}\" is already partitioned",
                display_name(&name)
            )));
        }
        if catalog::parent_of(&self.storage, &name)?.is_some() {
            return Err(partition::unsupported(format!(
                "partitioning \"{}\", which is a partition",
                display_name(&name)
            )));
        }
        let Some(clause) = extract_partition_by(trimmed).transpose()? else {
            return Ok(None);
        };
        let schema = meta.get_table_schema(&name)?;
        let mut record = Self::build_partition_key_record(&clause, &schema)?;
        record.unrouted_rows = true;
        let is_all_plain = record.key.is_all_plain_cols();
        let key_columns = record.key.columns.clone();
        let mut constraints = meta.load_table_constraints(&name)?;
        for (columns, primary) in table_keys(&schema, &constraints) {
            if !is_all_plain {
                return Err(partition::unsupported(format!(
                    "{} constraint on a table partitioned by an expression",
                    if primary { "PRIMARY KEY" } else { "UNIQUE" }
                )));
            }
            Self::partition_refuse_unique_without_key(
                &key_columns,
                &columns,
                if primary { "PRIMARY KEY" } else { "UNIQUE" },
            )?;
        }
        for (_, definition) in meta.list_index_definitions()? {
            if definition.table_name != name {
                continue;
            }
            if let Some(columns) = unique_index_key(&definition.options, &definition.column_name) {
                if !is_all_plain {
                    return Err(partition::unsupported(
                        "UNIQUE index on a table partitioned by an expression",
                    ));
                }
                Self::partition_refuse_unique_without_key(&key_columns, &columns, "UNIQUE")?;
            }
        }
        if self.trigger_registry.has_triggers_for_table(&name) {
            return Err(partition::unsupported(format!(
                "partitioning \"{}\", which has triggers",
                display_name(&name)
            )));
        }
        constraints
            .check_constraints
            .retain(|c| c.name != PARENT_CONSTRAINT_NAME);
        constraints.add_check(sql::CheckConstraint::new(
            PARENT_CONSTRAINT_NAME.to_string(),
            name.clone(),
            serde_json::to_string(&LogicalExpr::Literal(Value::Boolean(true))).unwrap_or_default(),
        ));
        let mut ddl = storage::DdlBatch::new(&self.storage);
        catalog::stage_key_record(&name, &record, &mut ddl)?;
        meta.stage_table_constraints(&name, &constraints, &mut ddl)?;
        ddl.commit()?.wait_replicated();
        self.partition_after_ddl();
        if let Some(inline) = &clause.mysql_inline {
            self.partition_materialize_mysql_inline(&name, inline)?;
            self.partition_redistribute(&name)?;
            return Ok(Some(0));
        }
        self.partition_notice(
            "NOTICE",
            format!(
                "table \"{}\" is now partitioned; the rows it holds stay readable through it and are moved into \
                 partitions by ALTER TABLE {} REDISTRIBUTE",
                display_name(&name),
                display_name(&name)
            ),
        );
        Ok(Some(0))
    }

    /// `ALTER TABLE t REDISTRIBUTE`: move the rows the table itself still
    /// holds into its partitions, all or none.
    fn partition_redistribute(&self, name: &str) -> Result<u64> {
        let Some(table) = catalog::partitioned_table(&self.storage, name)? else {
            return Err(partition::wrong_object(format!(
                "\"{}\" is not partitioned",
                display_name(name)
            )));
        };
        if !table.unrouted_rows {
            return Ok(0);
        }
        let plan = LogicalPlan::Delete {
            table_name: name.to_string(),
            selection: None,
            returning: None,
            only: false,
        };
        REDISTRIBUTE.with(|r| r.set(true));
        let moved = self.execute_plan_with_params_checked(&plan, &[], None, None, None);
        REDISTRIBUTE.with(|r| r.set(false));
        let (count, _) = moved?;
        let record = PartitionKeyRecord {
            key: table.key.clone(),
            unrouted_rows: false,
            hash_mode: table.hash_mode,
            auto_spec: table.auto_spec.clone(),
        };
        let mut ddl = storage::DdlBatch::new(&self.storage);
        catalog::stage_key_record(name, &record, &mut ddl)?;
        ddl.commit()?.wait_replicated();
        self.partition_after_ddl();
        Ok(count)
    }

    // -----------------------------------------------------------------
    // DML through a partitioned table
    // -----------------------------------------------------------------

    /// Does `expr` read a table of the hierarchy whose top is `root`?
    fn partition_expr_reads(&self, expr: &LogicalExpr, root: &str) -> bool {
        let Ok(value) = serde_json::to_value(expr) else {
            return true;
        };
        let mut names = Vec::new();
        table_names_in(&value, &mut names);
        names.iter().any(|name| self.partition_root(name) == root)
    }

    /// The statement on a partitioned table runs once per partition, in one
    /// transaction, so a subquery left in it would be answered again for
    /// each partition, after the earlier partitions were written. Each
    /// subquery is answered here once instead, before anything is written,
    /// and stands in the statement as its value. `None`: `expr` stays as it
    /// is (no subquery, or a correlated one that reads no table of this
    /// hierarchy). A correlated subquery that reads one is refused (0A000):
    /// it cannot be answered once and would see the statement's own writes.
    fn partition_freeze_expr(
        &self,
        table: &PartitionedTable,
        schema: &Schema,
        expr: &LogicalExpr,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<LogicalExpr>> {
        if !has_subquery(expr) {
            return Ok(None);
        }
        let root = self.partition_root(&table.name);
        let refused = || {
            partition::unsupported(format!(
                "a subquery that reads partitioned table \"{}\" and refers to the row being changed, in a statement \
                 that changes that table",
                display_name(&root)
            ))
        };
        let correlated = Self::dml_predicate_is_correlated(expr, schema, &table.name)
            || Self::dml_predicate_is_correlated(expr, schema, display_name(&table.name));
        if correlated {
            if self.partition_expr_reads(expr, &root) {
                return Err(refused());
            }
            return Ok(None);
        }
        let filtered = if self.has_effective_tenant_context() {
            Some(self.apply_rls_to_expr(expr.clone())?)
        } else {
            None
        };
        let probe = Tuple::new(vec![Value::Null; schema.columns.len()]);
        let frozen = self.materialize_scalar_subqueries_for_row(
            filtered.as_ref().unwrap_or(expr),
            &probe,
            schema,
            &table.name,
            params,
            txn,
        )?;
        if has_subquery(&frozen) && self.partition_expr_reads(&frozen, &root) {
            return Err(refused());
        }
        Ok(Some(frozen))
    }

    /// `plan` (an UPDATE or DELETE on `table`) with its subqueries answered
    /// once ([`Self::partition_freeze_expr`]); `None` when nothing changes.
    fn partition_freeze_plan(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<LogicalPlan>> {
        let (assignments, selection, returning) = match plan {
            LogicalPlan::Update {
                assignments,
                selection,
                returning,
                ..
            } => (assignments.as_slice(), selection, returning),
            LogicalPlan::Delete {
                selection, returning, ..
            } => (&[][..], selection, returning),
            _ => return Ok(None),
        };
        let returned = returning.iter().flatten().filter_map(|item| match item {
            ReturningItem::Expression { expr, .. } => Some(expr),
            _ => None,
        });
        let mut all = assignments
            .iter()
            .map(|(_, expr)| expr)
            .chain(selection)
            .chain(returned);
        if !all.any(has_subquery) {
            return Ok(None);
        }
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let freeze = |expr: &LogicalExpr| -> Result<LogicalExpr> {
            Ok(self
                .partition_freeze_expr(table, &schema, expr, params, txn)?
                .unwrap_or_else(|| expr.clone()))
        };
        let selection = selection.as_ref().map(&freeze).transpose()?;
        let returning = returning
            .as_ref()
            .map(|items| {
                items
                    .iter()
                    .map(|item| match item {
                        ReturningItem::Expression { expr, alias } => Ok(ReturningItem::Expression {
                            expr: freeze(expr)?,
                            alias: alias.clone(),
                        }),
                        other => Ok(other.clone()),
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        Ok(Some(match plan {
            LogicalPlan::Update { table_name, only, .. } => LogicalPlan::Update {
                table_name: table_name.clone(),
                assignments: assignments
                    .iter()
                    .map(|(column, expr)| Ok((column.clone(), freeze(expr)?)))
                    .collect::<Result<Vec<_>>>()?,
                selection,
                returning,
                only: *only,
            },
            LogicalPlan::Delete { table_name, only, .. } => LogicalPlan::Delete {
                table_name: table_name.clone(),
                selection,
                returning,
                only: *only,
            },
            _ => return Ok(None),
        }))
    }

    /// The rows of an INSERT through `table`, with every subquery in them
    /// answered once, before the first partition is written.
    fn partition_freeze_rows(
        &self,
        table: &PartitionedTable,
        rows: &mut [Vec<LogicalExpr>],
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let empty = Schema { columns: vec![] };
        for cell in rows.iter_mut().flatten() {
            if !has_subquery(cell) {
                continue;
            }
            if let Some(frozen) = self.partition_freeze_expr(table, &empty, cell, params, txn)? {
                *cell = frozen;
            }
        }
        Ok(())
    }

    fn partition_run(
        &self,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        self.execute_plan_with_params_inner(plan, params, txn, None, None)
    }

    /// Run the statements of one partitioned statement; when one fails inside
    /// a transaction, what the earlier ones staged is taken back.
    fn partition_atomic<T>(&self, txn: Option<&storage::Transaction>, body: impl FnOnce() -> Result<T>) -> Result<T> {
        let Some(txn) = txn else {
            return body();
        };
        let snapshot = txn.savepoint_snapshot();
        let undo_len = self.art_undo_len_for(txn);
        match body() {
            Ok(out) => Ok(out),
            Err(e) => {
                txn.rollback_to_savepoint_with_index_undo(&snapshot, || {
                    self.rollback_art_undo_to(txn, undo_len);
                });
                Err(e)
            }
        }
    }

    /// The text family's entry: a statement on a partitioned table runs
    /// through [`Self::partition_dml`] on the statement's transaction.
    #[inline(never)]
    pub(crate) fn partition_text_statement(
        &self,
        plan: &LogicalPlan,
        txn: &storage::Transaction,
        autocommit: bool,
    ) -> Result<Option<u64>> {
        if !matches!(
            plan,
            LogicalPlan::Insert { .. }
                | LogicalPlan::InsertSelect { .. }
                | LogicalPlan::Update { .. }
                | LogicalPlan::Delete { .. }
        ) {
            return self
                .partition_dml(plan, &[], Some(txn))
                .map(|done| done.map(|(n, _)| n));
        }
        let Some(target) = plan_table_name(plan) else {
            return Ok(None);
        };
        if OwnStorage::is(&target) || catalog::partitioned_table(&self.storage, &target)?.is_none() {
            return Ok(None);
        }
        if autocommit {
            // The statements on the partitions stage their rows; the commit logs them.
            txn.log_staged_writes_at_commit(self.storage.logical_wal_per_statement());
        }
        self.partition_dml(plan, &[], Some(txn))
            .map(|done| done.map(|(n, _)| n))
    }

    /// A statement whose target is a partitioned table, run as statements on
    /// its partitions. `None`: not such a statement, the caller runs it.
    #[inline(never)]
    pub(crate) fn partition_dml(
        &self,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<Option<(u64, Vec<Tuple>)>> {
        match plan {
            LogicalPlan::Insert { table_name, .. }
            | LogicalPlan::InsertSelect { table_name, .. }
            | LogicalPlan::Update { table_name, .. }
            | LogicalPlan::Delete { table_name, .. } => {
                if OwnStorage::is(table_name) {
                    return Ok(None);
                }
                let Some(table) = catalog::partitioned_table(&self.storage, table_name)? else {
                    return Ok(None);
                };
                if txn.is_none() && !self.global_txn_visible() {
                    // More than one table is written: the statement needs a
                    // transaction of its own.
                    return self
                        .execute_plan_with_params_in_implicit_transaction(plan, params, None, None)
                        .map(Some);
                }
                let operation = match plan {
                    LogicalPlan::Insert { .. } | LogicalPlan::InsertSelect { .. } => "INSERT",
                    LogicalPlan::Update { .. } => "UPDATE",
                    _ => "DELETE",
                };
                if REDISTRIBUTE.with(|r| r.replace(false)) {
                    return self.partition_move_own_rows(&table, params, txn).map(Some);
                }
                if matches!(
                    plan,
                    LogicalPlan::Update { only: true, .. } | LogicalPlan::Delete { only: true, .. }
                ) {
                    if !table.unrouted_rows {
                        return Ok(Some((0, Vec::new())));
                    }
                    let _rls_scope = crate::rls::rewrite::RlsPartitionScopeGuard::enter(
                        crate::rls::rewrite::RlsPartitionScope {
                            policy_table: table.name.clone(),
                            command_override: None,
                            skip_using: false,
                            skip_with_check: false,
                        },
                    );
                    return self.partition_run_on(&table, plan, &table.name, true, params, txn).map(Some);
                }
                // Gap G: open parent statement-level trigger guard once before fan-out.
                let trig_schema = self.storage.catalog().get_table_schema(&table.name)?;
                let (trig_op, trig_cols) = match plan {
                    LogicalPlan::Insert { .. } | LogicalPlan::InsertSelect { .. } => {
                        (crate::sql::trigger_exec::TriggerOp::Insert, Vec::new())
                    }
                    LogicalPlan::Update { assignments, .. } => (
                        crate::sql::trigger_exec::TriggerOp::Update,
                        assignments.iter().map(|(c, _)| c.clone()).collect(),
                    ),
                    LogicalPlan::Delete { .. } => (crate::sql::trigger_exec::TriggerOp::Delete, Vec::new()),
                    LogicalPlan::Truncate { .. } => (crate::sql::trigger_exec::TriggerOp::Truncate, Vec::new()),
                    _ => (crate::sql::trigger_exec::TriggerOp::Delete, Vec::new()),
                };
                let _stmt_trig = self.open_partition_statement_gate(
                    &table.name,
                    trig_op,
                    &trig_cols,
                    &trig_schema,
                    txn,
                )?;
                // Gap E: enforce parent's RLS policies (ignoring child policies) across fan-out.
                let _rls_scope = crate::rls::rewrite::RlsPartitionScopeGuard::enter(
                    crate::rls::rewrite::RlsPartitionScope {
                        policy_table: table.name.clone(),
                        command_override: None,
                        skip_using: false,
                        skip_with_check: false,
                    },
                );
                let _ = operation;
                match plan {
                    LogicalPlan::Insert {
                        columns,
                        values,
                        returning,
                        on_conflict,
                        ..
                    } => self
                        .partition_insert(&table, columns.as_deref(), values, returning, on_conflict, params, txn)
                        .map(Some),
                    LogicalPlan::InsertSelect {
                        columns,
                        source,
                        returning,
                        on_conflict,
                        ..
                    } => {
                        let filtered = if self.has_effective_tenant_context() {
                            Some(self.apply_rls_to_plan((**source).clone())?)
                        } else {
                            None
                        };
                        let source_plan: &LogicalPlan = filtered.as_ref().unwrap_or(source);
                        let mut executor = sql::Executor::with_storage(&self.storage)
                            .with_timeout(self.effective_statement_timeout_ms())
                            .with_parameters(params.to_vec());
                        if let Some(t) = txn {
                            executor = executor.with_transaction(t);
                        }
                        let values: Vec<Vec<LogicalExpr>> = executor
                            .execute(source_plan)?
                            .into_iter()
                            .map(|row| row.values.into_iter().map(LogicalExpr::Literal).collect())
                            .collect();
                        self.partition_insert(&table, columns.as_deref(), &values, returning, on_conflict, params, txn)
                            .map(Some)
                    }
                    LogicalPlan::Update { .. } | LogicalPlan::Delete { .. } => {
                        self.partition_update_or_delete(&table, plan, params, txn).map(Some)
                    }
                    _ => self.partition_each_source(&table, plan, None, params, txn).map(Some),
                }
            }
            LogicalPlan::CreateIndex { table_name, .. } => {
                if PROPAGATING.with(Cell::get) {
                    return Ok(None);
                }
                // The copy a partition already has of an index of its table.
                if self.partition_index_copy_exists(plan)? {
                    return Ok(Some((0, Vec::new())));
                }
                if let Some(table) = catalog::partitioned_table(&self.storage, table_name)? {
                    if self.storage.is_branch_active() {
                        return Err(partition::unsupported(
                            "CREATE INDEX on a partitioned table on a branch",
                        ));
                    }
                    // Gap H: all child indexes + parent index + meta:partidx:* commit as ONE atomic DDL group.
                    let run_res = storage::ddl_journal::run_atomic_ddl(&self.storage, || {
                        self.partition_create_index(&table, plan, params, txn)?;
                        let _propagating = Propagating::enter();
                        self.partition_run(plan, params, txn)
                    })?;
                    self.partition_after_ddl();
                    return Ok(Some(run_res));
                }
                Ok(None)
            }
            LogicalPlan::DropIndex { name, .. } => {
                if PROPAGATING.with(Cell::get) {
                    return Ok(None);
                }
                let is_part_root = self
                    .storage
                    .catalog()
                    .get_index_definition(name)?
                    .map(|d| catalog::partitioned_table(&self.storage, &d.table_name))
                    .transpose()?
                    .flatten()
                    .is_some();
                if is_part_root {
                    let run_res = storage::ddl_journal::run_atomic_ddl(&self.storage, || {
                        self.partition_drop_index(name, params, txn)?;
                        let _propagating = Propagating::enter();
                        self.partition_run(plan, params, txn)
                    })?;
                    self.partition_after_ddl();
                    return Ok(Some(run_res));
                }
                Ok(None)
            }
            LogicalPlan::AlterTableAddForeignKey { .. }
            | LogicalPlan::AlterTableAddColumn { .. }
            | LogicalPlan::AlterTableDropColumn { .. }
            | LogicalPlan::AlterTableRenameColumn { .. }
            | LogicalPlan::AlterTableAlterColumnNullability { .. }
            | LogicalPlan::AlterTableAlterColumn { .. }
            | LogicalPlan::AlterColumnStorage { .. }
            | LogicalPlan::AlterTableAddUnique { .. }
            | LogicalPlan::AlterTableAddPrimaryKey { .. }
            | LogicalPlan::AlterTableAddCheck { .. }
            | LogicalPlan::AlterTableDropConstraint { .. }
            | LogicalPlan::AlterTableMulti { .. }
            | LogicalPlan::CreateTrigger { .. } => {
                if PROPAGATING.with(Cell::get) {
                    return Ok(None);
                }
                if self.partition_schema_change_handles_atomically(plan)? {
                    let ddl_txn = txn.filter(|t| !t.is_statement_scoped());
                    let _lock_scope = self.storage.table_locks().statement_scope();
                    let root = plan_table_name(plan).or_else(|| match plan {
                        LogicalPlan::AlterTableMulti { operations } => operations.first().and_then(plan_table_name),
                        _ => None,
                    });
                    if let Some(root) = root {
                        let mut lock_targets = vec![root.clone()];
                        let mut frontier = vec![root];
                        while let Some(cur) = frontier.pop() {
                            if let Ok(tc) = self.storage.catalog().load_table_constraints(&cur) {
                                for fk in &tc.foreign_keys {
                                    lock_targets.push(fk.references_table.clone());
                                }
                            }
                            if let Some(pt) = catalog::partitioned_table(&self.storage, &cur)? {
                                for p in &pt.partitions {
                                    lock_targets.push(p.name.clone());
                                    frontier.push(p.name.clone());
                                }
                            }
                        }
                        match plan {
                            LogicalPlan::AlterTableAddForeignKey { references_table, .. } => {
                                lock_targets.push(references_table.clone());
                            }
                            LogicalPlan::AlterTableMulti { operations } => {
                                for op in operations {
                                    if let LogicalPlan::AlterTableAddForeignKey { references_table, .. } = op {
                                        lock_targets.push(references_table.clone());
                                    }
                                }
                            }
                            _ => {}
                        }
                        lock_targets.sort();
                        lock_targets.dedup();
                        let level = self.storage.statement_lock_level();
                        for tbl in &lock_targets {
                            _lock_scope.lock_exclusive(level, tbl, "ALTER TABLE")?;
                        }
                    }
                    let run_res = storage::ddl_journal::run_atomic_ddl(&self.storage, || {
                        self.partition_schema_change(plan, params, ddl_txn)?;
                        let _propagating = Propagating::enter();
                        self.partition_run(plan, params, ddl_txn)
                    })?;
                    self.partition_after_ddl();
                    return Ok(Some(run_res));
                }
                self.partition_schema_change(plan, params, txn)?;
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    /// The tables a statement on `table` runs on: the partitions `selection`
    /// does not exclude, and the table's own storage while it holds rows.
    fn partition_sources(
        &self,
        table: &PartitionedTable,
        selection: Option<&LogicalExpr>,
        params: &[Value],
    ) -> Vec<(String, bool)> {
        let bounds: Vec<&PartitionBound> = table.partitions.iter().map(|p| &p.bound).collect();
        let keep = match selection {
            Some(predicate) => partition::prune_with(
                &table.key,
                &table.key_exprs,
                &table.key_types,
                table.hash_mode,
                &table.key_collations,
                &bounds,
                &[predicate],
                &RelationNames::new([table.name.clone(), display_name(&table.name).to_string()]),
                params,
            ),
            None => vec![true; bounds.len()],
        };
        let mut sources: Vec<(String, bool)> = Vec::new();
        if table.unrouted_rows {
            sources.push((table.name.clone(), true));
        }
        let reader_ts = catalog::current_read_snapshot_ts();
        for (partition, kept) in table.partitions.iter().zip(keep.iter()) {
            if !*kept {
                continue;
            }
            if partition.detach_pending {
                let visible =
                    reader_ts.is_some_and(|ts| partition.detach_commit_ts.is_none_or(|cts| ts <= cts));
                if !visible {
                    continue;
                }
            }
            sources.push((partition.name.clone(), false));
        }
        sources
    }

    fn partition_run_on(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        source: &str,
        own_storage: bool,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        if own_storage {
            let _own = OwnStorage::enter(source);
            return self.partition_run(plan, params, txn);
        }
        let on_partition = plan_with_table_name(plan, source)?;
        let on_partition = requalify(on_partition, &table.name, source);
        let on_partition = requalify(on_partition, display_name(&table.name), source);
        self.partition_run(&on_partition, params, txn)
    }

    /// UPDATE or DELETE through `table`: its subqueries answered once, then
    /// the statement on the partitions.
    fn partition_update_or_delete(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let frozen = self.partition_freeze_plan(table, plan, params, txn)?;
        let plan = frozen.as_ref().unwrap_or(plan);
        match plan {
            LogicalPlan::Update {
                assignments,
                selection,
                returning,
                ..
            } => self.partition_update(table, plan, assignments, selection, returning, params, txn),
            LogicalPlan::Delete { selection, .. } => {
                self.partition_each_source(table, plan, selection.as_ref(), params, txn)
            }
            _ => Err(Error::internal("partition_update_or_delete: not an UPDATE or DELETE")),
        }
    }

    /// UPDATE without a key change, DELETE, TRUNCATE: the same statement on
    /// every source.
    fn partition_each_source(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        selection: Option<&LogicalExpr>,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let sources = self.partition_sources(table, selection, params);
        let run = || {
            let mut count = 0u64;
            let mut rows = Vec::new();
            for (source, own_storage) in &sources {
                let (n, mut returned) = self.partition_run_on(table, plan, source, *own_storage, params, txn)?;
                count += n;
                rows.append(&mut returned);
            }
            Ok((count, rows))
        };
        if sources.len() > 1 {
            self.partition_atomic(txn, run)
        } else {
            run()
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn partition_update(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        assignments: &[(String, LogicalExpr)],
        selection: &Option<LogicalExpr>,
        returning: &Option<Vec<ReturningItem>>,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let ref_cols = table.key.referenced_columns();
        let changes_key = assignments
            .iter()
            .any(|(column, _)| ref_cols.iter().any(|k| k.eq_ignore_ascii_case(column)));
        if !changes_key {
            return self.partition_each_source(table, plan, selection.as_ref(), params, txn);
        }
        // The partition key changes: each row leaves its partition and is
        // stored again where its new key routes to.
        if assignments.iter().any(|(_, expr)| expr_mentions_default(expr)) {
            return Err(partition::unsupported(
                "SET … = DEFAULT in an UPDATE that changes the partition key",
            ));
        }
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let has_inbound_fks = !self
            .storage
            .catalog()
            .get_referencing_fks_with_ancestors(&table.name)?
            .is_empty();
        let mut returning_exprs: Vec<ReturningItem> = schema
            .columns
            .iter()
            .map(|column| {
                let expr = assignments
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case(&column.name))
                    .map(|(_, expr)| expr.clone())
                    .unwrap_or_else(|| LogicalExpr::Column {
                        table: None,
                        name: column.name.clone(),
                    });
                ReturningItem::Expression {
                    expr,
                    alias: column.name.clone(),
                }
            })
            .collect();
        if has_inbound_fks {
            returning_exprs.extend(schema.columns.iter().map(|column| ReturningItem::Expression {
                expr: LogicalExpr::Column {
                    table: None,
                    name: column.name.clone(),
                },
                alias: format!("_old_{}", column.name),
            }));
        }
        let take = LogicalPlan::Delete {
            table_name: table.name.clone(),
            selection: selection.clone(),
            returning: Some(returning_exprs),
            only: false,
        };
        let sources = self.partition_sources(table, selection.as_ref(), params);
        let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
        let width = schema.columns.len();
        self.partition_atomic(txn, || {
            let mut moved: Vec<Vec<LogicalExpr>> = Vec::new();
            let mut fk_changes: Vec<(u64, Tuple, Tuple)> = Vec::new();
            {
                let _suppress_fk = SuppressDeleteFkForPartitionMoveGuard::enter();
                // Gap E: take-phase evaluates parent UPDATE USING (not DELETE USING).
                let _rls_take = crate::rls::rewrite::RlsPartitionScopeGuard::enter(
                    crate::rls::rewrite::RlsPartitionScope {
                        policy_table: table.name.clone(),
                        command_override: Some("UPDATE"),
                        skip_using: false,
                        skip_with_check: true,
                    },
                );
                for (source, own_storage) in &sources {
                    let (_, rows) = self.partition_run_on(table, &take, source, *own_storage, params, txn)?;
                    for row in rows {
                        if has_inbound_fks && row.values.len() >= width * 2 {
                            let mut vals = row.values;
                            let old_vals = vals.split_off(width);
                            let idx = fk_changes.len() as u64;
                            fk_changes.push((idx, Tuple::new(old_vals), Tuple::new(vals.clone())));
                            moved.push(vals.into_iter().map(LogicalExpr::Literal).collect());
                        } else {
                            moved.push(row.values.into_iter().map(LogicalExpr::Literal).collect());
                        }
                    }
                }
            }
            if moved.is_empty() {
                return Ok((0, Vec::new()));
            }
            // Gap E: reinsert-phase evaluates parent UPDATE WITH CHECK (+ SELECT USING).
            let res = {
                let _rls_put = crate::rls::rewrite::RlsPartitionScopeGuard::enter(
                    crate::rls::rewrite::RlsPartitionScope {
                        policy_table: table.name.clone(),
                        command_override: Some("UPDATE"),
                        skip_using: true,
                        skip_with_check: false,
                    },
                );
                self.partition_insert(table, Some(columns.as_slice()), &moved, returning, &None, &[], txn)?
            };
            if !fk_changes.is_empty() {
                if let Some(t) = txn {
                    self.apply_fk_parent_updates(t, &table.name, &schema, &fk_changes)?;
                }
            }
            Ok(res)
        })
    }

    /// `ALTER TABLE … REDISTRIBUTE`: the table's own rows, stored again
    /// through the table.
    fn partition_move_own_rows(
        &self,
        table: &PartitionedTable,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
        let take = LogicalPlan::Delete {
            table_name: table.name.clone(),
            selection: None,
            returning: Some(vec![ReturningItem::Wildcard]),
            only: false,
        };
        self.partition_atomic(txn, || {
            let rows = {
                let _suppress_fk = SuppressDeleteFkForPartitionMoveGuard::enter();
                self.partition_run_on(table, &take, &table.name, true, params, txn)?.1
            };
            if rows.is_empty() {
                return Ok((0, Vec::new()));
            }
            let moved: Vec<Vec<LogicalExpr>> = rows
                .into_iter()
                .map(|row| row.values.into_iter().map(LogicalExpr::Literal).collect())
                .collect();
            self.partition_insert(table, Some(columns.as_slice()), &moved, &None, &None, &[], txn)
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn partition_insert(
        &self,
        table: &PartitionedTable,
        columns: Option<&[String]>,
        values: &[Vec<LogicalExpr>],
        returning: &Option<Vec<ReturningItem>>,
        on_conflict: &Option<sql::logical_plan::OnConflictAction>,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<(u64, Vec<Tuple>)> {
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let width = values.first().map(Vec::len).unwrap_or(0);
        let mut column_list: Vec<String> = match columns {
            Some(list) => list.to_vec(),
            None => {
                if width > schema.columns.len() {
                    return Err(Error::query_execution(format!(
                        "INSERT has more expressions than target columns ({width} for {})",
                        schema.columns.len()
                    )));
                }
                schema.columns.iter().take(width).map(|c| c.name.clone()).collect()
            }
        };
        let mut rows: Vec<Vec<LogicalExpr>> = values.to_vec();
        self.partition_freeze_rows(table, &mut rows, params, txn)?;
        if rows.iter().any(|row| row.len() != column_list.len()) {
            return Err(Error::query_execution(format!(
                "INSERT has {} target columns but a row with a different number of expressions",
                column_list.len()
            )));
        }
        let evaluator = sql::Evaluator::with_parameters(Arc::new(Schema { columns: vec![] }), params.to_vec());
        let empty = Tuple::new(vec![]);

        // Gap G: if parent has BEFORE INSERT row triggers, fire them before routing
        // so NEW.<key_col> mutations affect destination partition (and RETURN NULL skips).
        let mut fired_parent_bi = false;
        let has_parent_bi = self
            .trigger_registry
            .firing_triggers(&table.name)
            .is_some_and(|set| {
                set.triggers.iter().any(|t| {
                    t.definition.timing == sql::logical_plan::TriggerTiming::Before
                        && t.definition.for_each == sql::logical_plan::TriggerFor::Row
                        && t.definition
                            .events
                            .iter()
                            .any(|e| matches!(e, sql::logical_plan::TriggerEvent::Insert))
                })
            });
        let mut kept_rows = Vec::with_capacity(rows.len());
        if has_parent_bi {
            fired_parent_bi = true;
            for row in rows {
                let mut tuple_vals = Vec::with_capacity(schema.columns.len());
                for col in &schema.columns {
                    let v = match column_list.iter().position(|c| c.eq_ignore_ascii_case(&col.name)) {
                        Some(pos) => match row.get(pos).unwrap_or(&LogicalExpr::DefaultValue) {
                            LogicalExpr::DefaultValue => col
                                .default_expr
                                .as_ref()
                                .and_then(|j| serde_json::from_str::<LogicalExpr>(j).ok())
                                .and_then(|e| evaluator.evaluate(&e, &empty).ok())
                                .unwrap_or(Value::Null),
                            LogicalExpr::Literal(v) => v.clone(),
                            expr => evaluator.evaluate(expr, &empty)?,
                        },
                        None => col
                            .default_expr
                            .as_ref()
                            .and_then(|j| serde_json::from_str::<LogicalExpr>(j).ok())
                            .and_then(|e| evaluator.evaluate(&e, &empty).ok())
                            .unwrap_or(Value::Null),
                    };
                    tuple_vals.push(v);
                }
                let mut tuple = Tuple::new(tuple_vals);
                if self.fire_partition_before_insert_row(&table.name, &schema, &mut tuple, txn)? == Some(false) {
                    continue;
                }
                let mut updated_row = Vec::with_capacity(schema.columns.len());
                for (i, col) in schema.columns.iter().enumerate() {
                    let val = tuple.values.get(i).cloned().unwrap_or(Value::Null);
                    let _ = col;
                    updated_row.push(LogicalExpr::Literal(val));
                }
                kept_rows.push(updated_row);
            }
            column_list = schema.columns.iter().map(|c| c.name.clone()).collect();
            rows = kept_rows;
            if rows.is_empty() {
                return Ok((0, Vec::new()));
            }
        }

        // Wave P6 (Gap N): materialize an AUTO LIST or INTERVAL child partition on routing miss.
        let mut current_table = std::borrow::Cow::Borrowed(table);
        // Evaluate each row's key once; plain-column keys bypass `Evaluator` over full rows.
        let mut targets: Vec<usize> = Vec::with_capacity(rows.len());
        if current_table.is_all_plain_cols {
            let mut key_slots: Vec<(usize, Option<LogicalExpr>)> = Vec::with_capacity(current_table.key.columns.len());
            for key_column in &current_table.key.columns {
                let default = schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(key_column))
                    .and_then(|c| c.default_expr.as_ref())
                    .map(|json| {
                        serde_json::from_str::<LogicalExpr>(json).map_err(|e| {
                            Error::query_execution(format!(
                                "default of partition key column \"{key_column}\" cannot be read: {e}"
                            ))
                        })
                    })
                    .transpose()?;
                let slot = match column_list.iter().position(|c| c.eq_ignore_ascii_case(key_column)) {
                    Some(slot) => slot,
                    None => {
                        column_list.push(key_column.clone());
                        for row in rows.iter_mut() {
                            row.push(LogicalExpr::DefaultValue);
                        }
                        column_list.len() - 1
                    }
                };
                key_slots.push((slot, default));
            }
            for row in rows.iter_mut() {
                let mut key = Vec::with_capacity(key_slots.len());
                for ((slot, default), data_type) in key_slots.iter().zip(current_table.key_types.iter()) {
                    let Some(cell) = row.get_mut(*slot) else {
                        return Err(Error::internal("partition key slot outside the row"));
                    };
                    let value = match (&*cell, default) {
                        (LogicalExpr::DefaultValue, Some(expr)) => evaluator.evaluate(expr, &empty)?,
                        (LogicalExpr::DefaultValue, None) => Value::Null,
                        (LogicalExpr::Literal(v), _) => v.clone(),
                        (expr, _) => evaluator.evaluate(expr, &empty)?,
                    };
                    key.push(KeyDatum::from_value(&value, data_type)?);
                    *cell = LogicalExpr::Literal(value);
                }
                match current_table.route_active_write(&key) {
                    Some(index) => targets.push(index),
                    None if current_table.auto_spec.is_some() => {
                        let reloaded = self.partition_ensure_auto_child(&current_table, &key, txn)?;
                        remap_partition_targets(&mut targets, &current_table, &reloaded);
                        let index = reloaded.route_active_write(&key).ok_or_else(|| {
                            partition::no_partition_error(
                                display_name(&reloaded.name),
                                &reloaded.key.columns,
                                &key,
                            )
                        })?;
                        current_table = std::borrow::Cow::Owned((*reloaded).clone());
                        targets.push(index);
                    }
                    None => {
                        return Err(partition::no_partition_error(
                            display_name(&current_table.name),
                            &current_table.key.columns,
                            &key,
                        ))
                    }
                }
            }
        } else {
            let row_eval = sql::Evaluator::with_parameters(Arc::new(schema.clone()), params.to_vec());
            let key_labels: Vec<String> = current_table
                .key
                .effective_elems()
                .into_iter()
                .map(|e| e.column.or(e.expr_sql).unwrap_or_default())
                .collect();
            for row in rows.iter() {
                let mut values = Vec::with_capacity(schema.columns.len());
                for col in &schema.columns {
                    let val = match column_list.iter().position(|c| c.eq_ignore_ascii_case(&col.name)) {
                        Some(pos) => match row.get(pos) {
                            Some(LogicalExpr::Literal(v)) => v.clone(),
                            Some(LogicalExpr::DefaultValue) | None => match &col.default_expr {
                                Some(json) => {
                                    let expr: LogicalExpr = serde_json::from_str(json)
                                        .map_err(|e| Error::query_execution(format!("default of \"{}\": {e}", col.name)))?;
                                    evaluator.evaluate(&expr, &empty)?
                                }
                                None => Value::Null,
                            },
                            Some(expr) => evaluator.evaluate(expr, &empty)?,
                        },
                        None => match &col.default_expr {
                            Some(json) => {
                                let expr: LogicalExpr = serde_json::from_str(json)
                                    .map_err(|e| Error::query_execution(format!("default of \"{}\": {e}", col.name)))?;
                                evaluator.evaluate(&expr, &empty)?
                            }
                            None => Value::Null,
                        },
                    };
                    values.push(val);
                }
                let tuple = Tuple::new(values);
                let mut key = Vec::with_capacity(current_table.key_types.len());
                for (idx, data_type) in current_table.key_types.iter().enumerate() {
                    let value = if let Some(Some(expr)) = current_table.key_exprs.get(idx) {
                        row_eval.evaluate(expr, &tuple)?
                    } else {
                        let col = current_table.key.columns.get(idx).map(String::as_str).unwrap_or_default();
                        let pos = schema
                            .columns
                            .iter()
                            .position(|c| c.name.eq_ignore_ascii_case(col))
                            .ok_or_else(|| Error::query_execution(format!("column \"{col}\" does not exist")))?;
                        tuple.values.get(pos).cloned().unwrap_or(Value::Null)
                    };
                    key.push(KeyDatum::from_value(&value, data_type)?);
                }
                match current_table.route_active_write(&key) {
                    Some(index) => targets.push(index),
                    None if current_table.auto_spec.is_some() => {
                        let reloaded = self.partition_ensure_auto_child(&current_table, &key, txn)?;
                        remap_partition_targets(&mut targets, &current_table, &reloaded);
                        let index = reloaded.route_active_write(&key).ok_or_else(|| {
                            partition::no_partition_error(display_name(&reloaded.name), &key_labels, &key)
                        })?;
                        current_table = std::borrow::Cow::Owned((*reloaded).clone());
                        targets.push(index);
                    }
                    None => {
                        return Err(partition::no_partition_error(
                            display_name(&current_table.name),
                            &key_labels,
                            &key,
                        ))
                    }
                }
            }
        }

        // Group the rows by partition. With RETURNING the rows keep the order
        // they were written in, so only neighbours are grouped.
        let mut groups: Vec<(usize, Vec<Vec<LogicalExpr>>)> = Vec::new();
        for (row, target) in rows.into_iter().zip(targets) {
            let slot = if returning.is_some() {
                match groups.last_mut() {
                    Some(last) if last.0 == target => Some(last),
                    _ => None,
                }
            } else {
                groups.iter_mut().find(|g| g.0 == target)
            };
            match slot {
                Some(group) => group.1.push(row),
                None => groups.push((target, vec![row])),
            }
        }
        let do_update_may_move = match on_conflict {
            Some(sql::logical_plan::OnConflictAction::DoUpdate { assignments, .. }) => {
                let anc = catalog::ancestor_key_columns(&self.storage, &table.name, &table.key)?;
                assignments
                    .iter()
                    .any(|(col, _)| anc.iter().any(|k| k.eq_ignore_ascii_case(col)))
            }
            _ => false,
        };
        let several = groups.len() > 1 || do_update_may_move;
        let run = || {
            let mut count = 0u64;
            let mut returned = Vec::new();
            let _suppress_bi = crate::trigger_runtime::SuppressChildBeforeInsertGuard::enter(fired_parent_bi);
            let _upsert_root = if do_update_may_move {
                Some(PartitionUpsertRootGuard::enter(table.name.clone()))
            } else {
                None
            };
            for (target, group) in groups {
                let Some(target) = current_table.partitions.get(target) else {
                    return Err(Error::internal("routed to a partition that is not there"));
                };
                let insert = LogicalPlan::Insert {
                    table_name: target.name.clone(),
                    columns: Some(column_list.clone()),
                    values: group,
                    returning: returning.clone(),
                    on_conflict: on_conflict.clone(),
                };
                let insert = requalify(insert, &current_table.name, &target.name);
                let (n, mut tuples) = self.partition_run(&insert, params, txn)?;
                count += n;
                returned.append(&mut tuples);
            }
            Ok((count, returned))
        };
        if several {
            self.partition_atomic(txn, run)
        } else {
            run()
        }
    }

    /// Wave P6 (Gap N): auto-materialize a missing child partition for `AUTO LIST` / `INTERVAL`.
    /// Runs via `execute_plan_with_params_inner` so explicit `BEGIN ... INSERT ... COMMIT` never
    /// deadlocks on `global_txn`, and handles concurrent creators by reloading the parent.
    fn partition_ensure_auto_child(
        &self,
        table: &PartitionedTable,
        key: &[KeyDatum],
        txn: Option<&storage::Transaction>,
    ) -> Result<Arc<PartitionedTable>> {
        let Some(auto_spec) = &table.auto_spec else {
            return Err(partition::no_partition_error(
                display_name(&table.name),
                &table.key.columns,
                key,
            ));
        };
        let (child_bare, bound) = match partition::auto_child_spec(
            display_name(&table.name),
            auto_spec,
            key,
            &table.key_types,
        ) {
            Ok(pair) => pair,
            Err(_) => {
                return Err(partition::no_partition_error(
                    display_name(&table.name),
                    &table.key.columns,
                    key,
                ));
            }
        };
        let child_full = match table.name.rsplit_once('.') {
            Some((schema, _)) => format!("{schema}.{child_bare}"),
            None => child_bare,
        };
        let sql = format!(
            "CREATE TABLE IF NOT EXISTS {} PARTITION OF {} {}",
            quote_ident(&child_full),
            quote_ident(&table.name),
            bound.to_sql()
        );
        let stmt = sql::Parser::new().parse_one(&sql)?;
        let plan = {
            let meta = self.storage.catalog();
            sql::Planner::with_catalog(&meta)
                .with_sql(sql.clone())
                .with_current_schema(self.current_schema())
                .with_search_path(self.current_search_path())
                .statement_to_plan(stmt)?
        };
        let create_res = self.execute_plan_with_params_inner(&plan, &[], txn, Some(&sql), None);
        if let Err(err) = create_res {
            // Concurrent writer may have just created the same bucket/value child.
            let reloaded = catalog::partitioned_table(&self.storage, &table.name)?;
            if let Some(pt) = reloaded {
                if pt.route_active_write(key).is_some() {
                    return Ok(pt);
                }
            }
            return Err(err);
        }
        if !self.storage.is_branch_active() {
            if let Some(policy) = catalog::lifecycle_policy(&self.storage, &table.name)? {
                let state = partition::PartitionTierState {
                    tier: partition::PartitionTier::Hot,
                    precision: policy.hot_precision,
                    updated_at_unix_secs: chrono::Utc::now().timestamp(),
                };
                let mut ddl = storage::DdlBatch::new(&self.storage);
                catalog::stage_partition_tier(&child_full, Some(&state), &mut ddl)?;
                ddl.commit()?.wait_replicated();
            }
        }
        catalog::partitioned_table(&self.storage, &table.name)?
            .ok_or_else(|| Error::internal("auto-partitioned parent disappeared after child creation"))
    }

    /// `CREATE INDEX` on a partitioned table: the same index on every
    /// partition, under the partition's name for it. The caller then creates
    /// the index on the table itself, where it is the definition partitions
    /// created later take ([`Self::partition_inherit_indexes`]). A unique
    /// index must include the partition key: each partition enforces it alone.
    fn partition_create_index(
        &self,
        table: &PartitionedTable,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let LogicalPlan::CreateIndex {
            name,
            column_name,
            index_type,
            options,
            ..
        } = plan
        else {
            return Ok(());
        };
        if let Some(columns) = unique_index_key(options, column_name) {
            Self::partition_refuse_unique_without_key(&table.key.columns, &columns, "UNIQUE")?;
        } else {
            let shape = storage::index_form::IndexShape::of(column_name, index_type.as_deref(), options);
            if shape.unique {
                if shape.expression {
                    return Err(partition::unsupported(
                        "UNIQUE expression index on a partitioned table must include all partitioning columns",
                    ));
                }
                Self::partition_refuse_unique_without_key(&table.key.columns, &shape.parts, "UNIQUE")?;
            }
        }
        let meta = self.storage.catalog();
        // The index is there already: the caller answers (IF NOT EXISTS, or the error).
        if meta.get_index_definition(name)?.is_some() {
            return Ok(());
        }
        let mut sorted_parts: Vec<&crate::storage::partition_catalog::Partition> = table.partitions.iter().collect();
        sorted_parts.sort_by(|a, b| a.name.cmp(&b.name));
        let linked: Vec<(String, String)> = catalog::all_index_parents(&self.storage)?;
        for partition in sorted_parts {
            let existing_child = linked.iter().find(|(child_idx, parent_idx)| {
                parent_idx == name
                    && meta
                        .get_index_definition(child_idx)
                        .ok()
                        .flatten()
                        .is_some_and(|d| d.table_name == partition.name)
            });
            if existing_child.is_some() {
                continue;
            }
            let index = partition_index_name(&partition.name, name);
            if meta
                .get_index_definition(&index)?
                .is_some_and(|d| d.table_name == partition.name)
            {
                let mut ddl = storage::DdlBatch::new(&self.storage);
                catalog::stage_index_parent(&index, name, &mut ddl)?;
                ddl.commit()?.wait_replicated();
                continue;
            }
            let on_partition = LogicalPlan::CreateIndex {
                name: index.clone(),
                table_name: partition.name.clone(),
                column_name: column_name.clone(),
                index_type: index_type.clone(),
                options: options.clone(),
                if_not_exists: false,
            };
            // Recurse into sub-partitioned children BEFORE creating the child's own record.
            if let Some(sub) = catalog::partitioned_table(&self.storage, &partition.name)? {
                self.partition_create_index(&sub, &on_partition, params, txn)?;
            }
            {
                let _propagating = Propagating::enter();
                self.partition_run(&on_partition, params, txn)?;
            }
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_index_parent(&index, name, &mut ddl)?;
            ddl.commit()?.wait_replicated();
        }
        Ok(())
    }

    /// Is this `CREATE INDEX` on a partition the copy the partition already
    /// has of an index of its partitioned table (same name, same column)? A
    /// dump lists the copies next to the index they copy, so a restore creates
    /// both, in either order: the second one is then already there.
    fn partition_index_copy_exists(&self, plan: &LogicalPlan) -> Result<bool> {
        let LogicalPlan::CreateIndex {
            name,
            table_name,
            column_name,
            ..
        } = plan
        else {
            return Ok(false);
        };
        let Some(parent) = catalog::parent_of(&self.storage, table_name)? else {
            return Ok(false);
        };
        let meta = self.storage.catalog();
        let Some(existing) = meta.get_index_definition(name)? else {
            return Ok(false);
        };
        if existing.table_name != *table_name || existing.column_name != *column_name {
            return Ok(false);
        }
        if let Some(parent_idx) = catalog::index_parent(&self.storage, name)? {
            return Ok(meta
                .get_index_definition(&parent_idx)?
                .is_some_and(|d| d.table_name == parent && d.column_name == *column_name));
        }
        let Some(copied) = name.strip_prefix(&format!("{}_", display_name(table_name))) else {
            return Ok(false);
        };
        Ok(meta
            .get_index_definition(copied)?
            .is_some_and(|d| d.table_name == parent && d.column_name == *column_name))
    }

    /// `DROP INDEX` of an index of a partitioned table: the partitions' copies
    /// go first.
    fn partition_drop_index(&self, name: &str, params: &[Value], txn: Option<&storage::Transaction>) -> Result<()> {
        let meta = self.storage.catalog();
        let Some(definition) = meta.get_index_definition(name)? else {
            return Ok(());
        };
        let Some(table) = catalog::partitioned_table(&self.storage, &definition.table_name)? else {
            return Ok(());
        };
        let mut to_drop: Vec<String> = catalog::child_indexes_of_parent_index(&self.storage, name)?;
        for partition in &table.partitions {
            let legacy = partition_index_name(&partition.name, name);
            if !to_drop.contains(&legacy)
                && meta
                    .get_index_definition(&legacy)?
                    .is_some_and(|d| d.table_name == partition.name)
            {
                to_drop.push(legacy);
            }
        }
        to_drop.sort();
        to_drop.dedup();
        for index in to_drop {
            self.partition_drop_index(&index, params, txn)?;
            let drop = LogicalPlan::DropIndex {
                name: index,
                if_exists: true,
            };
            let _propagating = Propagating::enter();
            self.partition_run(&drop, params, txn)?;
        }
        Ok(())
    }

    /// The names the indexes of `parent` get on its partition `child`, with
    /// `(child_index_name, parent_index_name, definition)`.
    fn partition_indexes_to_inherit(
        &self,
        parent: &str,
        child: &str,
    ) -> Result<Vec<(String, String, storage::PersistedIndexDefinition)>> {
        Ok(self
            .storage
            .catalog()
            .list_index_definitions()?
            .into_iter()
            .filter(|(_, definition)| definition.table_name == parent)
            .map(|(index, definition)| (partition_index_name(child, &index), index, definition))
            .collect())
    }

    /// Give `child`, a new partition of `parent`, the indexes declared on
    /// `parent`. An index `child` already owns for that parent index is kept.
    fn partition_inherit_indexes(&self, parent: &str, child: &str, txn: Option<&storage::Transaction>) -> Result<()> {
        let meta = self.storage.catalog();
        let existing_links = catalog::all_index_parents(&self.storage)?;
        for (index, parent_index, definition) in self.partition_indexes_to_inherit(parent, child)? {
            let already_linked = existing_links.iter().any(|(ci, pi)| {
                pi == &parent_index
                    && meta
                        .get_index_definition(ci)
                        .ok()
                        .flatten()
                        .is_some_and(|d| d.table_name == child)
            });
            if already_linked {
                continue;
            }
            if meta
                .get_index_definition(&index)?
                .is_some_and(|d| d.table_name == child)
            {
                let mut ddl = storage::DdlBatch::new(&self.storage);
                catalog::stage_index_parent(&index, &parent_index, &mut ddl)?;
                ddl.commit()?.wait_replicated();
                continue;
            }
            let plan = LogicalPlan::CreateIndex {
                name: index.clone(),
                table_name: child.to_string(),
                column_name: definition.column_name,
                index_type: definition.index_type,
                options: definition.options,
                if_not_exists: false,
            };
            {
                let _propagating = Propagating::enter();
                match txn {
                    Some(_) => self.partition_run(&plan, &[], txn)?,
                    None => self.execute_plan_with_params_checked(&plan, &[], None, None, None)?,
                };
            }
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_index_parent(&index, &parent_index, &mut ddl)?;
            ddl.commit()?.wait_replicated();
        }
        Ok(())
    }

    /// `ALTER INDEX parent_idx ATTACH PARTITION child_idx`.
    pub(crate) fn partition_alter_index_attach(&self, parent_idx: &str, child_idx: &str) -> Result<u64> {
        let meta = self.storage.catalog();
        let Some(p_def) = meta.get_index_definition(parent_idx)? else {
            return Err(Error::query_execution(format!("index \"{parent_idx}\" does not exist")));
        };
        let Some(c_def) = meta.get_index_definition(child_idx)? else {
            return Err(Error::query_execution(format!("index \"{child_idx}\" does not exist")));
        };
        if catalog::partitioned_table(&self.storage, &p_def.table_name)?.is_none() {
            return Err(partition::wrong_object(format!(
                "\"{parent_idx}\" is not a partitioned index"
            )));
        }
        let child_parent = catalog::parent_of(&self.storage, &c_def.table_name)?;
        if child_parent.as_deref() != Some(p_def.table_name.as_str()) {
            return Err(partition::wrong_object(format!(
                "table \"{}\" is not a partition of \"{}\"",
                display_name(&c_def.table_name),
                display_name(&p_def.table_name)
            )));
        }
        let p_unique = p_def.options.iter().any(|o| matches!(o, IndexOption::Unique(true)));
        let c_unique = c_def.options.iter().any(|o| matches!(o, IndexOption::Unique(true)));
        if p_def.column_name != c_def.column_name || p_unique != c_unique {
            return Err(Error::query_execution(format!(
                "index \"{child_idx}\" is not compatible with partitioned index \"{parent_idx}\""
            )));
        }
        storage::ddl_journal::run_atomic_ddl(&self.storage, || {
            let mut ddl = storage::DdlBatch::new(&self.storage);
            catalog::stage_index_parent(child_idx, parent_idx, &mut ddl)?;
            ddl.commit()?.wait_replicated();
            Ok(())
        })?;
        self.partition_after_ddl();
        Ok(0)
    }

    /// `ALTER INDEX old_idx RENAME TO new_idx` (updates `meta:partidx:*` links atomically).
    pub(crate) fn partition_alter_index_rename(&self, old_idx: &str, new_idx: &str) -> Result<u64> {
        let meta = self.storage.catalog();
        let Some(def) = meta.get_index_definition(old_idx)? else {
            return Err(Error::query_execution(format!("index \"{old_idx}\" does not exist")));
        };
        if meta.get_index_definition(new_idx)?.is_some() {
            return Err(Error::query_execution(format!("relation \"{new_idx}\" already exists")));
        }
        let is_part_root = catalog::partitioned_table(&self.storage, &def.table_name)?.is_some();
        let own_parent = catalog::index_parent(&self.storage, old_idx)?;
        let child_links = if is_part_root {
            catalog::child_indexes_of_parent_index(&self.storage, old_idx)?
        } else {
            Vec::new()
        };
        storage::ddl_journal::run_atomic_ddl(&self.storage, || {
            let mut ddl = storage::DdlBatch::new(&self.storage);
            let scope = self.storage.table_locks().statement_scope();
            ddl.hold_until_published(scope);
            let guard = self
                .storage
                .main_catalog_write(&[def.table_name.as_str()], "ALTER INDEX … RENAME TO")?;
            ddl.hold_until_published(guard);
            ddl.affect_table(&def.table_name);
            storage::Catalog::stage_index_definition_drop(old_idx, &mut ddl);
            meta.stage_index_definition(new_idx, &def, &mut ddl)?;
            if let Some(parent_name) = own_parent {
                catalog::stage_index_parent_delete(old_idx, &mut ddl);
                catalog::stage_index_parent(new_idx, &parent_name, &mut ddl)?;
            }
            for child_idx in child_links {
                catalog::stage_index_parent(&child_idx, new_idx, &mut ddl)?;
            }
            ddl.commit()?.wait_replicated();
            Ok(())
        })?;
        self.partition_after_ddl();
        // Keep in-RAM ART index registry aligned with renamed index key.
        let _ = self.storage.art_indexes().drop_index(old_idx);
        let _ = meta.rebuild_all_indexes();
        Ok(0)
    }

    /// Move an `ON CONFLICT DO UPDATE` row that escaped `source_partition`'s bound
    /// through `root_table`, deleting the old row from `source_partition` and
    /// re-inserting into `root_table` without a second `ON CONFLICT`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn move_upsert_row_across_partitions(
        &self,
        root_table: &str,
        source_partition: &str,
        source_schema: &Schema,
        existing_row_id: u64,
        pre_update_tuple: &Tuple,
        updated_tuple: &Tuple,
        txn: &storage::Transaction,
        run_parent_fk_updates: bool,
    ) -> Result<()> {
        let Some(root_pt) = catalog::partitioned_table(&self.storage, root_table)? else {
            return Err(Error::internal("upsert root is not a partitioned table"));
        };
        let _suppress_fk = SuppressDeleteFkForPartitionMoveGuard::enter();
        // Delete old row from source partition + ART + columnar/vector state.
        let key = self.storage.branch_aware_data_key(source_partition, existing_row_id);
        txn.delete(key)?;
        if !self.storage.is_branch_active() {
            let mut old_cols = std::collections::HashMap::with_capacity(source_schema.columns.len());
            for (i, col) in source_schema.columns.iter().enumerate() {
                if let Some(v) = pre_update_tuple.values.get(i) {
                    old_cols.insert(col.name.clone(), v.clone());
                }
            }
            txn.note_index_key_removal(source_partition);
            txn.note_pk_index_key_removal(source_partition);
            let _ = self.remove_index_entries_held(txn, source_partition, existing_row_id, &old_cols);
            self.push_art_undo(
                txn,
                crate::ArtUndoOp::RestoreDeleted {
                    table_name: source_partition.to_string(),
                    row_id: existing_row_id,
                    col_values: old_cols,
                },
            );
        }
        let col_names: Vec<String> = source_schema.columns.iter().map(|c| c.name.clone()).collect();
        let row_literals: Vec<LogicalExpr> = updated_tuple
            .values
            .iter()
            .cloned()
            .map(LogicalExpr::Literal)
            .collect();
        // Suppress recursive upsert-root tracking and parent BEFORE INSERT re-run on destination.
        let _clear_upsert = PARTITION_UPSERT_ROOT.with(|r| r.replace(None));
        let res = self.partition_insert(
            &root_pt,
            Some(&col_names),
            &[row_literals],
            &None,
            &None,
            &[],
            Some(txn),
        );
        PARTITION_UPSERT_ROOT.with(|r| *r.borrow_mut() = _clear_upsert);
        res?;
        if run_parent_fk_updates {
            self.apply_fk_parent_updates(
                txn,
                &root_pt.name,
                source_schema,
                &[(existing_row_id, pre_update_tuple.clone(), updated_tuple.clone())],
            )?;
        }
        Ok(())
    }

    /// True if `plan` is a schema change targeting a partitioned table (wrapped atomically in `partition_dml`).
    fn partition_schema_change_handles_atomically(&self, plan: &LogicalPlan) -> Result<bool> {
        let target = match plan_table_name(plan) {
            Some(t) => Some(t),
            None => match plan {
                LogicalPlan::AlterTableMulti { operations } => operations.first().and_then(plan_table_name),
                _ => None,
            },
        };
        let Some(target) = target else {
            return Ok(false);
        };
        Ok(catalog::partitioned_table(&self.storage, &target)?.is_some())
    }

    /// Rows given as values in the order of `schema`'s columns, inserted into
    /// `table` (a partitioned table or a partition) through one `INSERT`
    /// statement, so each row is routed to its partition, or checked against
    /// the partition's bound, all or nothing. For the REST insert route, which
    /// otherwise writes rows straight to a table's storage.
    pub(crate) fn partition_insert_values(&self, table: &str, schema: &Schema, rows: Vec<Vec<Value>>) -> Result<u64> {
        if rows.is_empty() {
            return Ok(0);
        }
        let columns: Vec<String> = schema.columns.iter().map(|c| quote_ident(&c.name)).collect();
        let mut params: Vec<Value> = Vec::with_capacity(rows.len() * columns.len());
        let mut tuples: Vec<String> = Vec::with_capacity(rows.len());
        for row in rows {
            if row.len() != columns.len() {
                return Err(Error::query_execution(format!(
                    "a row of {} values for the {} columns of \"{}\"",
                    row.len(),
                    columns.len(),
                    display_name(table)
                )));
            }
            let first = params.len();
            let placeholders: Vec<String> = (1..=row.len()).map(|i| format!("${}", first + i)).collect();
            tuples.push(format!("({})", placeholders.join(", ")));
            params.extend(row);
        }
        let sql = format!(
            "INSERT INTO {} ({}) VALUES {}",
            crate::storage::dump::sql_text::quote_table_name(table),
            columns.join(", "),
            tuples.join(", ")
        );
        self.execute_params(&sql, &params)
    }

    /// Before `MERGE BRANCH source`: every row `source` holds in a partition
    /// must still belong there under the partitions the tables have now (a
    /// partition added, detached or dropped since the branch was made can
    /// claim a row the branch put in another one). The merge copies rows
    /// table by table and routes none, so a row that no longer belongs is
    /// refused here (23514) and nothing is merged.
    pub(crate) fn partition_check_merge(&self, source: &str, target: &str) -> Result<()> {
        if !self.storage.has_partitions() || source.eq_ignore_ascii_case("main") {
            return Ok(());
        }
        let Ok(binding) = self.storage.resolve_active_branch(source).map(Arc::new) else {
            return Ok(());
        };
        let target_is_main = target.eq_ignore_ascii_case("main");
        let target_binding = if target_is_main {
            None
        } else {
            match self.storage.resolve_active_branch(target).map(Arc::new) {
                Ok(b) => Some(b),
                Err(_) => return Ok(()),
            }
        };
        let target_chain: Vec<u64> = match &target_binding {
            None => Vec::new(),
            Some(tb) => self.storage.get_branch_chain(tb.branch_id)?,
        };
        let source_chain = self.storage.get_branch_chain(binding.branch_id)?;
        let overlay = catalog::load_branch_partition_overlay(&self.storage, binding.branch_id)?;

        // Defer topology divergence to `plan_branch_merge` so callers receive SQLSTATE 55000 (not spurious 23514).
        for (parent, base_fp) in &overlay.partbases {
            if catalog::partition_topology_fingerprint(&self.storage, &target_chain, parent)? != *base_fp {
                return Ok(());
            }
        }

        // Check A: any partition added/attached by `source` must not claim an existing row in `target`'s DEFAULT.
        if !overlay.partparents.is_empty() {
            let target_tables_to_check: Vec<(String, String, String)> = overlay
                .partparents
                .iter()
                .filter_map(|(child, parent_opt)| {
                    let parent = parent_opt.as_ref()?;
                    let bound_sql = overlay.partbounds.get(child)?.as_ref()?;
                    Some((child.clone(), parent.clone(), bound_sql.clone()))
                })
                .collect();
            for (_child, parent, bound_sql) in target_tables_to_check {
                let already_on_target = catalog::parent_of_for_chain(&self.storage, &target_chain, &_child)?
                    .as_deref()
                    == Some(parent.as_str());
                if already_on_target {
                    continue;
                }
                let Some(target_pt) = catalog::partitioned_table_for_chain(&self.storage, &target_chain, &parent)?
                else {
                    continue;
                };
                let Some(default_part) = target_pt.partitions.iter().find(|p| p.bound.is_default()) else {
                    continue;
                };
                let new_bound = partition::parse_bound(&bound_sql, &target_pt.key, &target_pt.key_types)?;
                let target_rows = if let Some(tb) = &target_binding {
                    let thold = self.storage.enter_branch(tb)?;
                    self.storage.validate_branch_binding(tb)?;
                    let _on_target = crate::BranchStatementScope::install(
                        crate::StatementBranch {
                            engine_instance: self.storage.instance_id(),
                            binding: Some(Arc::clone(tb)),
                        },
                        thold,
                    );
                    let mut all = Vec::new();
                    for holder in self.partition_row_holders(&default_part.name)? {
                        all.push(self.partition_table_rows(&holder, None)?);
                    }
                    all
                } else {
                    let _main = crate::main_statement_scope(self.storage.instance_id());
                    let mut all = Vec::new();
                    for holder in self.partition_row_holders(&default_part.name)? {
                        all.push(self.partition_table_rows(&holder, None)?);
                    }
                    all
                };
                for (rows, schema) in target_rows {
                    for row in &rows {
                        let key = Self::partition_key_of_row(&target_pt, &schema, row)?;
                        if new_bound.contains_with(&key, &target_pt.key_types, target_pt.hash_mode, &target_pt.key_collations) {
                            return Err(Error::constraint_violation(format!(
                                "MERGE BRANCH {source} INTO {target}: updated partition constraint for default \
                                 partition \"{}\" {}",
                                display_name(&default_part.name),
                                partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                            )));
                        }
                    }
                }
            }
        }

        // Check B: validate source rows of target's existing leaves (unless detached or re-parented by source).
        let target_table_names: Vec<String> = if target_is_main {
            self.storage.catalog().list_main_tables()?
        } else {
            let mut set: std::collections::BTreeSet<String> =
                self.storage.catalog().list_main_tables()?.into_iter().collect();
            set.extend(self.storage.branch_tables_in_chain(&target_chain)?.into_keys());
            set.into_iter().collect()
        };
        let mut leaves: Vec<String> = Vec::new();
        for name in target_table_names {
            if let Some(table) = catalog::partitioned_table_for_chain(&self.storage, &target_chain, &name)? {
                for p in &table.partitions {
                    if catalog::partitioned_table_for_chain(&self.storage, &target_chain, &p.name)?.is_none() {
                        if matches!(overlay.partparents.get(&p.name), Some(None)) {
                            continue;
                        }
                        leaves.push(p.name.clone());
                    }
                }
            }
        }
        if leaves.is_empty() {
            return Ok(());
        }
        // Choose effective chain for checking each leaf: if source modified the leaf's parent topology,
        // validate against source_chain (which passed source's own attach/write checks); otherwise validate
        // against target_chain so concurrent target partition additions refuse stale source rows (23514).
        let hold = self.storage.enter_branch(&binding)?;
        self.storage.validate_branch_binding(&binding)?;
        let _on_source = crate::BranchStatementScope::install(
            crate::StatementBranch {
                engine_instance: self.storage.instance_id(),
                binding: Some(binding),
            },
            hold,
        );
        let meta = self.storage.catalog();
        for leaf in &leaves {
            if !meta.table_exists(leaf)? {
                continue;
            }
            let effective_chain = match catalog::parent_of_for_chain(&self.storage, &target_chain, leaf)? {
                Some(p) if overlay.partchildren.contains_key(&p) => source_chain.as_slice(),
                _ => target_chain.as_slice(),
            };
            let schema = meta.get_table_schema(leaf)?;
            for row in self.storage.scan_table_branch_aware_with_schema(leaf, &schema)? {
                let mut cur = leaf.clone();
                for _ in 0..64 {
                    let Some(parent) = catalog::parent_of_for_chain(&self.storage, effective_chain, &cur)? else {
                        break;
                    };
                    let Some(pt) = catalog::partitioned_table_for_chain(&self.storage, effective_chain, &parent)?
                    else {
                        break;
                    };
                    let key = Self::partition_key_of_row(&pt, &schema, &row)?;
                    let Some(dest_idx) = pt.route_active_write(&key) else {
                        return Err(Error::constraint_violation(format!(
                            "MERGE BRANCH {source}: a row of partition \"{}\" on the branch no longer belongs in it \
                             (the partitions changed since the branch was made); {}. Move or delete the row on the \
                             branch, then merge again",
                            display_name(leaf),
                            partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                        )));
                    };
                    if pt.partitions.get(dest_idx).map(|p| p.name.as_str()) != Some(cur.as_str()) {
                        return Err(Error::constraint_violation(format!(
                            "MERGE BRANCH {source}: a row of partition \"{}\" on the branch no longer belongs in it \
                             (the partitions changed since the branch was made); {}. Move or delete the row on the \
                             branch, then merge again",
                            display_name(leaf),
                            partition::PARTITION_CONSTRAINT_VIOLATED_BY_ROW
                        )));
                    }
                    cur = parent;
                }
            }
        }
        Ok(())
    }

    /// Before `MERGE BRANCH`: validate that every row on the `source` branch targeting
    /// a sharded or reference table passes `ShardGuard::check_insert` against the current
    /// shard map (Section 8.2 & 15.1), so any refusal stops the merge before writing a byte.
    pub(crate) fn shard_check_merge(&self, source: &str) -> Result<()> {
        if !self.storage.shard_state().is_sharded_node() {
            return Ok(());
        }
        if source.eq_ignore_ascii_case("main") {
            return Ok(());
        }
        let Ok(binding) = self.storage.resolve_active_branch(source).map(Arc::new) else {
            return Ok(());
        };
        let hold = self.storage.enter_branch(&binding)?;
        self.storage.validate_branch_binding(&binding)?;
        let _on_source = crate::BranchStatementScope::install(
            crate::StatementBranch {
                engine_instance: self.storage.instance_id(),
                binding: Some(binding),
            },
            hold,
        );
        let meta = self.storage.catalog();
        for table in meta.list_tables()? {
            if storage::internal_relations::is_internal_relation(&table).is_some()
                || sql::temp_tables::is_temp_key(&table)
            {
                continue;
            }
            if let Some(pt) = catalog::partitioned_table(&self.storage, &table)? {
                if !pt.unrouted_rows {
                    continue;
                }
            }
            let Some(guard) = crate::shard::guard::ShardGuard::for_write(&self.storage, &table)? else {
                continue;
            };
            let schema = meta.get_table_schema(&table)?;
            for row in self.storage.scan_table_branch_aware_with_schema(&table, &schema)? {
                guard.check_insert(&row, None)?;
            }
        }
        Ok(())
    }

    /// After a `CREATE TABLE`: a new partition gets the indexes and row triggers
    /// of its partitioned table; a MySQL-style inline partitioned table materializes
    /// its declared child partitions (and subpartitions) atomically.
    pub(crate) fn partition_after_create(
        &self,
        plan: &LogicalPlan,
        txn: Option<&storage::Transaction>,
        original_sql: Option<&str>,
    ) -> Result<()> {
        let LogicalPlan::CreateTable {
            name, if_not_exists, ..
        } = plan
        else {
            return Ok(());
        };
        if let Some(parent) = catalog::parent_of(&self.storage, name)? {
            storage::ddl_journal::run_atomic_ddl(&self.storage, || {
                self.partition_inherit_indexes(&parent, name, txn)?;
                self.inherit_row_triggers_to_partition(&parent, name)
            })?;
        }
        if let Some(sql_text) = original_sql {
            if let Some(Ok(clause)) = extract_partition_by(sql_text) {
                if let Some(policy) = &clause.lifecycle {
                    if !self.storage.is_branch_active() {
                        let already_set = *if_not_exists
                            && catalog::lifecycle_policy(&self.storage, name)?.is_some();
                        if !already_set {
                            let mut ddl = storage::DdlBatch::new(&self.storage);
                            catalog::stage_lifecycle_policy(name, Some(policy), &mut ddl)?;
                            ddl.commit()?.wait_replicated();
                        }
                    }
                }
                if let Some(inline) = &clause.mysql_inline {
                    let already_materialized = *if_not_exists
                        && catalog::partitioned_table(&self.storage, name)?
                            .is_some_and(|pt| !pt.partitions.is_empty());
                    if !already_materialized {
                        self.partition_materialize_mysql_inline(name, inline)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// A schema change aimed at a partitioned table or at a partition:
    /// refuse what would break the partitioning, and apply to the partitions
    /// what the parent's definition gives them.
    fn partition_schema_change(
        &self,
        plan: &LogicalPlan,
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        if PROPAGATING.with(Cell::get) {
            return Ok(());
        }
        let Some(target) = plan_table_name(plan) else {
            if let LogicalPlan::AlterTableMulti { operations } = plan {
                // Every clause names the same table.
                if let Some(first) = operations.first().and_then(plan_table_name) {
                    return self.partition_schema_change_on(&first, plan, operations, params, txn);
                }
            }
            return Ok(());
        };
        self.partition_schema_change_on(&target, plan, std::slice::from_ref(plan), params, txn)
    }

    fn partition_schema_change_on(
        &self,
        target: &str,
        statement: &LogicalPlan,
        clauses: &[LogicalPlan],
        params: &[Value],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let is_partition = catalog::parent_of(&self.storage, target)?.is_some();
        let table = catalog::partitioned_table(&self.storage, target)?;
        if !is_partition && table.is_none() {
            return Ok(());
        }
        for clause in clauses {
            match clause {
                LogicalPlan::CreateTrigger { for_each, .. } if table.is_some() => {
                    // Gap G: statement triggers stay on the parent ONLY (do not clone onto children).
                    if matches!(for_each, sql::logical_plan::TriggerFor::Statement) {
                        return Ok(());
                    }
                }
                LogicalPlan::AlterTableAddColumn { .. }
                | LogicalPlan::AlterTableDropColumn { .. }
                | LogicalPlan::AlterTableRenameColumn { .. }
                    if is_partition =>
                {
                    return Err(partition::wrong_object(format!(
                        "cannot add, drop or rename a column of partition \"{}\"; change the partitioned table",
                        display_name(target)
                    )));
                }
                LogicalPlan::AlterTableDropConstraint { constraint_name, .. }
                    if partition::is_internal_constraint(constraint_name) =>
                {
                    return Err(partition::wrong_object(
                        "the partition constraint is dropped by DETACH PARTITION, not by DROP CONSTRAINT",
                    ));
                }
                LogicalPlan::AlterTableDropConstraint { constraint_name, .. } if is_partition => {
                    if let Some((_, parent_tbl, _)) = catalog::all_fk_parents_for_table(&self.storage, target)?
                        .into_iter()
                        .find(|(fk_name, _, _)| fk_name.eq_ignore_ascii_case(constraint_name))
                    {
                        return Err(partition::wrong_object(format!(
                            "cannot drop inherited constraint \"{constraint_name}\" of partition \"{}\"; drop it from \"{}\"",
                            display_name(target),
                            display_name(&parent_tbl)
                        )));
                    }
                }
                _ => {}
            }
            let Some(table) = &table else {
                continue;
            };
            match clause {
                LogicalPlan::AlterTableDropColumn { column_name, .. }
                | LogicalPlan::AlterTableRenameColumn {
                    old_column_name: column_name,
                    ..
                } => {
                    if table
                        .key
                        .referenced_columns()
                        .iter()
                        .any(|k| k.eq_ignore_ascii_case(column_name))
                    {
                        return Err(partition::unsupported(format!(
                            "dropping or renaming partition key column \"{column_name}\" of \"{}\"",
                            display_name(target)
                        )));
                    }
                }
                LogicalPlan::AlterTableAddUnique { columns, .. } => {
                    if !table.is_all_plain_cols {
                        return Err(partition::unsupported(
                            "UNIQUE constraint on a table partitioned by an expression",
                        ));
                    }
                    Self::partition_refuse_unique_without_key(&table.key.columns, columns, "UNIQUE")?;
                }
                LogicalPlan::AlterTableAddPrimaryKey { columns, .. } => {
                    if !table.is_all_plain_cols {
                        return Err(partition::unsupported(
                            "PRIMARY KEY constraint on a table partitioned by an expression",
                        ));
                    }
                    Self::partition_refuse_unique_without_key(&table.key.columns, columns, "PRIMARY KEY")?;
                }
                LogicalPlan::AlterTableAddForeignKey {
                    columns,
                    references_table,
                    references_columns,
                    enforcement,
                    ..
                } => {
                    self.partition_validate_fk_rows(
                        target,
                        columns,
                        references_table,
                        references_columns,
                        *enforcement,
                    )?;
                }
                _ => {}
            }
        }
        let Some(table) = table else {
            return Ok(());
        };
        // Propagate FK ADD / DROP clauses with exact link tracking; handle other clauses normally.
        let _propagating = Propagating::enter();
        let has_fk_or_drop_clause = clauses.iter().any(|c| {
            matches!(
                c,
                LogicalPlan::AlterTableAddForeignKey { .. } | LogicalPlan::AlterTableDropConstraint { .. }
            )
        });
        if has_fk_or_drop_clause {
            let mut existing_parent_fks: Vec<String> = self
                .storage
                .catalog()
                .load_table_constraints(target)?
                .foreign_keys
                .into_iter()
                .map(|f| f.name)
                .collect();
            for clause in clauses {
                match clause {
                    LogicalPlan::AlterTableAddForeignKey {
                        constraint_name,
                        columns,
                        references_table,
                        references_columns,
                        on_delete,
                        on_update,
                        deferrable,
                        initially_deferred,
                        enforcement,
                        ..
                    } => {
                        let resolved_name = constraint_name.clone().unwrap_or_else(|| {
                            sql::ForeignKeyConstraint::generate_unique_name(
                                target,
                                columns,
                                references_table,
                                &existing_parent_fks,
                            )
                        });
                        existing_parent_fks.push(resolved_name.clone());
                        let mut frontier: Vec<(String, String)> = table
                            .partitions
                            .iter()
                            .map(|p| (target.to_string(), p.name.clone()))
                            .collect();
                        while let Some((cur_parent, cur_child)) = frontier.pop() {
                            let child_plan = LogicalPlan::AlterTableAddForeignKey {
                                table_name: cur_child.clone(),
                                constraint_name: Some(resolved_name.clone()),
                                columns: columns.clone(),
                                references_table: references_table.clone(),
                                references_columns: references_columns.clone(),
                                on_delete: *on_delete,
                                on_update: *on_update,
                                deferrable: *deferrable,
                                initially_deferred: *initially_deferred,
                                enforcement: *enforcement,
                            };
                            self.partition_run(&child_plan, params, txn)?;
                            let mut ddl = storage::DdlBatch::new(&self.storage);
                            catalog::stage_fk_parent(
                                &cur_child,
                                &resolved_name,
                                &cur_parent,
                                &resolved_name,
                                &mut ddl,
                            )?;
                            ddl.commit()?.wait_replicated();
                            if let Some(sub) = catalog::partitioned_table(&self.storage, &cur_child)? {
                                for p in &sub.partitions {
                                    frontier.push((cur_child.clone(), p.name.clone()));
                                }
                            }
                        }
                    }
                    LogicalPlan::AlterTableDropConstraint {
                        constraint_name,
                        if_exists,
                        ..
                    } => {
                        let is_parent_fk = self
                            .storage
                            .catalog()
                            .load_table_constraints(target)?
                            .foreign_keys
                            .iter()
                            .any(|fk| fk.name.eq_ignore_ascii_case(constraint_name));
                        if is_parent_fk {
                            let mut frontier: Vec<(String, String, String)> = table
                                .partitions
                                .iter()
                                .map(|p| (target.to_string(), constraint_name.clone(), p.name.clone()))
                                .collect();
                            while let Some((cur_parent, cur_fk, cur_child)) = frontier.pop() {
                                let linked = catalog::all_fk_parents_for_table(&self.storage, &cur_child)?
                                    .into_iter()
                                    .find(|(_, ptbl, pfk)| {
                                        ptbl == &cur_parent && pfk.eq_ignore_ascii_case(&cur_fk)
                                    });
                                let Some((child_fk, _, _)) = linked else {
                                    continue;
                                };
                                let drop_child = LogicalPlan::AlterTableDropConstraint {
                                    table_name: cur_child.clone(),
                                    constraint_name: child_fk.clone(),
                                    if_exists: true,
                                };
                                self.partition_run(&drop_child, params, txn)?;
                                let mut ddl = storage::DdlBatch::new(&self.storage);
                                catalog::stage_fk_parent_delete(&cur_child, &child_fk, &mut ddl);
                                ddl.commit()?.wait_replicated();
                                if let Some(sub) = catalog::partitioned_table(&self.storage, &cur_child)? {
                                    for p in &sub.partitions {
                                        frontier.push((cur_child.clone(), child_fk.clone(), p.name.clone()));
                                    }
                                }
                            }
                        } else {
                            let _ = if_exists;
                            let mut below: Vec<String> = Vec::new();
                            let mut frontier: Vec<String> =
                                table.partitions.iter().map(|p| p.name.clone()).collect();
                            while let Some(name) = frontier.pop() {
                                if let Some(sub) = catalog::partitioned_table(&self.storage, &name)? {
                                    frontier.extend(sub.partitions.iter().map(|p| p.name.clone()));
                                }
                                below.push(name);
                            }
                            below.sort();
                            below.dedup();
                            for partition_name in below {
                                let on_partition = plan_with_table_name(clause, &partition_name)?;
                                self.partition_run(&on_partition, params, txn)?;
                            }
                        }
                    }
                    other => {
                        let mut below: Vec<String> = Vec::new();
                        let mut frontier: Vec<String> = table.partitions.iter().map(|p| p.name.clone()).collect();
                        while let Some(name) = frontier.pop() {
                            if let Some(sub) = catalog::partitioned_table(&self.storage, &name)? {
                                frontier.extend(sub.partitions.iter().map(|p| p.name.clone()));
                            }
                            below.push(name);
                        }
                        below.sort();
                        below.dedup();
                        for partition_name in below {
                            let on_partition = plan_with_table_name(other, &partition_name)?;
                            self.partition_run(&on_partition, params, txn)?;
                        }
                    }
                }
            }
            return Ok(());
        }
        // The partitions first, then (by the caller) the table itself.
        let mut below: Vec<String> = Vec::new();
        let mut frontier: Vec<String> = table.partitions.iter().map(|p| p.name.clone()).collect();
        while let Some(name) = frontier.pop() {
            if let Some(sub) = catalog::partitioned_table(&self.storage, &name)? {
                frontier.extend(sub.partitions.iter().map(|p| p.name.clone()));
            }
            below.push(name);
        }
        below.sort();
        below.dedup();
        for partition_name in below {
            if let LogicalPlan::CreateTrigger { name: trig_name, .. } = statement {
                // Gap G: clone row trigger definition/exec/recipe and link meta:parttrig:.
                let _ = (trig_name,);
                let on_partition = plan_with_table_name(statement, &partition_name)?;
                self.partition_run(&on_partition, params, txn)?;
                let mut ddl = storage::DdlBatch::new(&self.storage);
                catalog::stage_trigger_parent(&partition_name, trig_name, target, trig_name, &mut ddl)?;
                ddl.commit()?.wait_replicated();
                continue;
            }
            let on_partition = match statement {
                LogicalPlan::AlterTableMulti { operations } => LogicalPlan::AlterTableMulti {
                    operations: operations
                        .iter()
                        .map(|op| plan_with_table_name(op, &partition_name))
                        .collect::<Result<Vec<_>>>()?,
                },
                other => plan_with_table_name(other, &partition_name)?,
            };
            self.partition_run(&on_partition, params, txn)?;
        }
        Ok(())
    }
}
