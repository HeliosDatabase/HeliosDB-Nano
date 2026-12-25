//! `PARTITION BY REFERENCE (fk)`: a table without partition key columns of its own. Each
//! partition mirrors one partition of the table its foreign key points to, and a row
//! goes where its parent row is.
//!
//! * The foreign key must hold for every row at all times (enforced, not deferrable, no
//!   NULLs), or a row would have no place.
//! * The referenced columns must identify one parent row. Where they are not a key of
//!   their own, they become one: a unique index in every partition of the parent and a
//!   look at the others for each new row (`partition_keys_exec`).
//! * When a parent row moves to another partition, its rows here follow in the same
//!   transaction ([`EmbeddedDatabase::reference_follow`]).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::partition_exec::{internal_name, quote_ident, RowsWithout};
use crate::partition_move_exec::LeftRows;
use crate::privileges::access;
use crate::sql::logical_plan::LogicalExpr;
use crate::sql::partition::{self, PartitionBound, ReferencePartitionSpec};
use crate::storage::partition_catalog::{self as catalog, PartitionedTable};
use crate::{sql, storage, EmbeddedDatabase, Error, LockedRow, Result, Schema, Tuple, Value};

fn short(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

impl EmbeddedDatabase {
    /// The values an INSERT gives `column`, one per row, as the column stores them. They
    /// replace what the rows say (`DEFAULT`, an expression), so that nothing is
    /// evaluated twice.
    pub(crate) fn partition_routing_values(
        schema: &Schema,
        column: &str,
        columns: &mut Vec<String>,
        rows: &mut [Vec<LogicalExpr>],
        evaluator: &sql::Evaluator,
    ) -> Result<Vec<Value>> {
        let definition = schema
            .columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(column))
            .ok_or_else(|| Error::query_execution(format!("column \"{column}\" does not exist")))?;
        let slot = match columns.iter().position(|c| c.eq_ignore_ascii_case(column)) {
            Some(slot) => slot,
            None => {
                columns.push(definition.name.clone());
                for row in rows.iter_mut() {
                    row.push(LogicalExpr::DefaultValue);
                }
                columns.len().saturating_sub(1)
            }
        };
        let no_row = Tuple::new(Vec::new());
        let mut values = Vec::with_capacity(rows.len());
        for row in rows {
            let cell = row
                .get_mut(slot)
                .ok_or_else(|| Error::internal("partition key slot outside the row"))?;
            let value = match &*cell {
                LogicalExpr::Literal(value) => value.clone(),
                LogicalExpr::DefaultValue => match &definition.default_expr {
                    Some(json) => {
                        let default: LogicalExpr = serde_json::from_str(json).map_err(|e| {
                            Error::query_execution(format!("default of column \"{column}\" cannot be read: {e}"))
                        })?;
                        evaluator.evaluate(&default, &no_row)?
                    }
                    None => Value::Null,
                },
                expr => evaluator.evaluate(expr, &no_row)?,
            };
            let value = match value {
                Value::Null => Value::Null,
                value => evaluator.cast_value(value, &definition.data_type)?,
            };
            *cell = LogicalExpr::Literal(value.clone());
            values.push(value);
        }
        Ok(values)
    }

    /// The position of the partition each row of an INSERT goes to. A mirror that is
    /// missing is created, which changes `table`.
    pub(crate) fn reference_route(
        &self,
        table: &mut Cow<'_, PartitionedTable>,
        schema: &Schema,
        columns: &mut Vec<String>,
        rows: &mut [Vec<LogicalExpr>],
        evaluator: &sql::Evaluator,
        txn: Option<&storage::Transaction>,
    ) -> Result<Vec<usize>> {
        let spec = table
            .reference_spec
            .clone()
            .ok_or_else(|| Error::internal("REFERENCE-partitioned table is missing reference_spec"))?;
        let mut keys: Vec<Vec<Value>> = vec![Vec::with_capacity(spec.fk_columns.len()); rows.len()];
        for column in &spec.fk_columns {
            let values = Self::partition_routing_values(schema, column, columns, rows, evaluator)?;
            for (key, value) in keys.iter_mut().zip(values) {
                if matches!(value, Value::Null) {
                    return Err(Error::constraint_violation(format!(
                        "null value in column \"{column}\" of relation \"{}\" {}",
                        short(&table.name),
                        crate::error::NOT_NULL_VIOLATION_MARKER
                    )));
                }
                key.push(value);
            }
        }
        // The rows of one parent come together as a rule.
        let mut known: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut targets = Vec::with_capacity(keys.len());
        for key in keys {
            let encoded = storage::ArtIndexManager::encode_key(&key);
            if let Some(target) = known.get(&encoded) {
                targets.push(*target);
                continue;
            }
            let leaf = self
                .partition_leaf_with_key(&spec.parent_table, &spec.ref_columns, &key, txn)?
                .ok_or_else(|| {
                    Error::constraint_violation(format!(
                        "insert or update on table \"{}\" violates foreign key constraint \"{}\"",
                        short(&table.name),
                        spec.fk_name
                    ))
                })?;
            let target = match table.mirror_of(&leaf) {
                Some(target) => target,
                None => {
                    let with_mirror = self.reference_create_mirror(&table.name, &leaf, txn)?;
                    // Partitions keep their names, not their positions.
                    let moved = |at: usize| {
                        let name = &table.partitions.get(at)?.name;
                        with_mirror.partitions.iter().position(|p| p.name == *name)
                    };
                    let gone = || Error::internal("a partition disappeared while a mirror was created");
                    for target in &mut targets {
                        *target = moved(*target).ok_or_else(gone)?;
                    }
                    for target in known.values_mut() {
                        *target = moved(*target).ok_or_else(gone)?;
                    }
                    *table = Cow::Owned((*with_mirror).clone());
                    table
                        .mirror_of(&leaf)
                        .ok_or_else(|| Error::internal("REFERENCE mirror partition missing after create"))?
                }
            };
            known.insert(encoded, target);
            targets.push(target);
        }
        Ok(targets)
    }

    /// Create the partition of `parent` that mirrors `leaf`.
    pub(crate) fn reference_create_mirror(
        &self,
        parent: &str,
        leaf: &str,
        txn: Option<&storage::Transaction>,
    ) -> Result<std::sync::Arc<PartitionedTable>> {
        let bare = format!("{}_ref_{}", short(parent), short(leaf));
        let base = match parent.rsplit_once('.') {
            Some((schema, _)) => format!("{schema}.{bare}"),
            None => bare,
        };
        // Leaves of two schemas can have one name, and a table of the user's this one.
        let mut name = base.clone();
        let mut attempt = 0_u32;
        while self.storage.catalog().table_exists(&name)? {
            if let Some(table) = catalog::partitioned_table(&self.storage, parent)? {
                if table.mirror_of(leaf).is_some() {
                    return Ok(table);
                }
            }
            attempt = attempt.saturating_add(1);
            name = format!("{base}_{attempt}");
        }
        let bound = PartitionBound::Reference {
            parent_partition: leaf.to_string(),
        };
        let rows = RowsWithout::Mirror(leaf.to_string());
        self.partition_make_for_rows(parent, &name, &bound, rows, txn)
            .map(|(table, _)| table)
    }

    /// The mirrors of the partitions at and under `partition` of `parent`, in the tables
    /// that follow `parent` or a table above it.
    pub(crate) fn reference_mirrors_under(&self, parent: &str, partition: &str) -> Result<Vec<String>> {
        let leaves = catalog::leaves(&self.storage, partition)?;
        let mut mirrors = Vec::new();
        for child in self.reference_children_of(parent)? {
            let Some(table) = catalog::partitioned_table(&self.storage, &child)? else {
                continue;
            };
            for leaf in &leaves {
                mirrors.extend(
                    table
                        .mirror_of(leaf)
                        .and_then(|at| Some(table.partitions.get(at)?.name.clone())),
                );
            }
        }
        Ok(mirrors)
    }

    /// The table partitioned by reference to `column` of `table`, if there is one.
    pub(crate) fn reference_child_over(&self, table: &str, column: &str) -> Result<Option<String>> {
        for child in catalog::reference_children(&self.storage, table)? {
            let over = catalog::partitioned_table(&self.storage, &child)?
                .and_then(|child| child.reference_spec.clone())
                .is_some_and(|spec| spec.ref_columns.iter().any(|c| c.eq_ignore_ascii_case(column)));
            if over {
                return Ok(Some(child));
            }
        }
        Ok(None)
    }

    /// The REFERENCE tables whose rows are placed by rows of `table`: they refer to it or to
    /// a table it is a partition of.
    pub(crate) fn reference_children_of(&self, table: &str) -> Result<Vec<String>> {
        let mut children = catalog::reference_children(&self.storage, table)?;
        for above in catalog::tables_above(&self.storage, table)? {
            children.extend(catalog::reference_children(&self.storage, &above)?);
        }
        Ok(children)
    }

    /// Rows went from one partition to another (`moves`: the partition each was in, and the
    /// row as it is now, with the columns of `schema`): the rows of REFERENCE tables that point to them go
    /// where they went. These keep their values, so nobody changed them
    /// ([`Self::relocate_row`]).
    pub(crate) fn reference_follow(
        &self,
        schema: &Schema,
        moves: &[(String, Tuple)],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let left: BTreeSet<&str> = moves.iter().map(|(from, _)| from.as_str()).collect();
        let mut children = BTreeSet::new();
        for partition in left {
            children.extend(self.reference_children_of(partition)?);
        }
        for child in children {
            let txn = txn.ok_or_else(|| Error::internal("a row moves outside a transaction"))?;
            self.reference_bring_rows(&child, schema, moves, txn)?;
        }
        Ok(())
    }

    /// [`Self::reference_follow`] for one table that follows.
    fn reference_bring_rows(
        &self,
        child: &str,
        parent_schema: &Schema,
        moves: &[(String, Tuple)],
        txn: &storage::Transaction,
    ) -> Result<()> {
        let level = self.storage.statement_lock_level();
        let locks = self.storage.table_locks().statement_scope();
        locks.lock_shared(level, child)?;
        let Some(mut table) = catalog::partitioned_table(&self.storage, child)? else {
            return Ok(());
        };
        let Some(spec) = table.reference_spec.clone() else {
            return Ok(());
        };
        // Which keys to look for in which mirror, and the partition their parent row is in.
        let mut wanted: BTreeMap<String, Vec<(Vec<Value>, Option<String>)>> = BTreeMap::new();
        for (from, now) in moves {
            let key: Option<Vec<Value>> = spec
                .ref_columns
                .iter()
                .map(|column| now.values.get(parent_schema.get_column_index(column)?).cloned())
                .collect();
            let Some(key) = key.filter(|key| !key.iter().any(|v| matches!(v, Value::Null))) else {
                continue;
            };
            let home = self.partition_leaf_with_key(&spec.parent_table, &spec.ref_columns, &key, Some(txn))?;
            for leaf in catalog::leaves(&self.storage, from)? {
                if home.as_ref() == Some(&leaf) {
                    continue;
                }
                if let Some(mirror) = table.mirror_of(&leaf).and_then(|at| table.partitions.get(at)) {
                    wanted
                        .entry(mirror.name.clone())
                        .or_default()
                        .push((key.clone(), home.clone()));
                }
            }
        }
        if wanted.is_empty() {
            return Ok(());
        }
        let branch = self.storage.active_branch();
        let view = branch
            .as_ref()
            .map(|b| storage::BranchView::from_binding(&self.storage, b));
        if view.is_none() {
            self.partition_rows_move(child, txn)?;
        }
        let _shared_afterwards = self.partition_locks_shared_afterwards();
        self.storage
            .table_locks()
            .partition_was_expected(storage::table_locks::MAIN_LEVEL, child);
        let shared_keys = self.partition_shared_keys(&table)?;
        let child_schema = self.storage.catalog().get_table_schema(child)?;
        let left = LeftRows::watch();
        let mut followed: Vec<(String, Tuple)> = Vec::new();
        for (mirror, keys) in wanted {
            locks.lock_shared(level, &mirror)?;
            self.partition_rows_leave(&mirror, txn)?;
            let schema = self.storage.catalog().get_table_schema(&mirror)?;
            let epoch = self.row_epoch_for(view.as_ref(), &mirror);
            let mut stored = crate::fk_update::rows_by_key(&self.storage, txn, branch.as_deref(), &mirror, &schema)?;
            for (key, home) in keys {
                let key = Self::coerce_fk_probe_values(&schema, &spec.fk_columns, &key);
                for row in stored.with_key(&schema, &spec.fk_columns, &key) {
                    let row = match self.lock_row_for_change_on(txn, view.as_ref(), &mirror, &schema, row, epoch)? {
                        LockedRow::Same(row) => row,
                        LockedRow::Moved(row)
                            if crate::fk_update::matches_key(&schema, &row, &spec.fk_columns, &key) =>
                        {
                            row
                        }
                        LockedRow::Moved(_) | LockedRow::Gone => continue,
                    };
                    let Some(leaf) = &home else {
                        return Err(Error::constraint_violation(format!(
                            "update on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
                            short(&spec.parent_table),
                            spec.fk_name,
                            short(child)
                        )));
                    };
                    if table.mirror_of(leaf).is_none() {
                        table = self.reference_create_mirror(child, leaf, Some(txn))?;
                    }
                    let target = table
                        .mirror_of(leaf)
                        .and_then(|at| table.partitions.get(at))
                        .ok_or_else(|| Error::internal("REFERENCE mirror partition missing"))?;
                    locks.lock_shared(level, &target.name)?;
                    let target_schema = self.storage.catalog().get_table_schema(&target.name)?;
                    shared_keys.hold(txn, &schema, &row)?;
                    self.partition_note_left_rows(&mirror, Some(child), &schema, std::iter::once(&row))?;
                    self.relocate_row(
                        txn,
                        view.as_ref(),
                        (&mirror, &schema),
                        (&target.name, &target_schema),
                        &row,
                    )?;
                    followed.push((
                        mirror.clone(),
                        Tuple::new(crate::partition_move_exec::in_columns_of(&schema, &child_schema, &row)?),
                    ));
                }
            }
        }
        self.partition_check_left_rows(&left, Some(txn))?;
        self.reference_follow(&child_schema, &followed, Some(txn))
    }

    /// Can `parent` place the rows of a table that references `spec.ref_columns` of it?
    /// Refuse what cannot work before anything is created.
    pub(crate) fn reference_check_parent(&self, table: &str, spec: &ReferencePartitionSpec) -> Result<()> {
        let mut level = vec![spec.parent_table.clone()];
        while let Some(name) = level.pop() {
            let Some(parent) = catalog::partitioned_table(&self.storage, &name)? else {
                continue;
            };
            if parent.vector_spec.is_some() || parent.vector_subpartition.is_some() {
                return Err(partition::unsupported(format!(
                    "PARTITION BY REFERENCE to \"{}\", whose rows move between vector clusters,",
                    short(&spec.parent_table)
                )));
            }
            if parent.unrouted_rows {
                return Err(partition::unsupported(format!(
                    "PARTITION BY REFERENCE to \"{}\" before ALTER TABLE {} REDISTRIBUTE",
                    short(&spec.parent_table),
                    short(&name)
                )));
            }
            level.extend(parent.partitions.iter().map(|p| p.name.clone()));
        }
        if spec.parent_table == table {
            return Err(partition::unsupported("PARTITION BY REFERENCE to the table itself"));
        }
        Ok(())
    }

    /// Refuse to drop the unique constraint or index `name` of `table` while a REFERENCE
    /// table is placed by the key it is.
    pub(crate) fn reference_keep_key(&self, table: &str, name: &str) -> Result<()> {
        let children = catalog::reference_children(&self.storage, table)?;
        if children.is_empty() {
            return Ok(());
        }
        let meta = self.storage.catalog();
        let constraints = meta.load_table_constraints(table)?;
        let columns = match constraints
            .unique_constraints
            .iter()
            .find(|constraint| constraint.name.eq_ignore_ascii_case(name))
        {
            Some(constraint) => constraint.columns.clone(),
            None => match meta.get_index_definition(name)? {
                Some(index) => {
                    storage::index_form::IndexShape::of(&index.column_name, index.index_type.as_deref(), &index.options)
                        .parts
                }
                None => return Ok(()),
            },
        };
        for child in children {
            let Some(child) = catalog::partitioned_table(&self.storage, &child)? else {
                continue;
            };
            let Some(spec) = &child.reference_spec else {
                continue;
            };
            if crate::partition_exec::same_columns(&spec.ref_columns, &columns) {
                return Err(Error::query_execution(format!(
                    "cannot drop \"{name}\" because other objects depend on it: table \"{}\" is partitioned by \
                     reference to the key ({}) of \"{}\"",
                    short(&child.name),
                    columns.join(", "),
                    short(table)
                )));
            }
        }
        Ok(())
    }

    /// Make the columns a REFERENCE table points to a key of `parent`, unless they are.
    pub(crate) fn reference_key_of_parent(
        &self,
        spec: &ReferencePartitionSpec,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let parent = spec.parent_table.as_str();
        let same = |columns: &Vec<String>| {
            columns.len() == spec.ref_columns.len()
                && columns
                    .iter()
                    .all(|c| spec.ref_columns.iter().any(|r| r.eq_ignore_ascii_case(c)))
        };
        if self.storage.art_indexes().unique_column_sets(parent).iter().any(same) {
            return Ok(());
        }
        // The key stays on the table and holds for everybody who writes to it.
        if let Some(gate) = crate::privileges::gate::Gate::current(&self.storage)? {
            gate.require_relation_owner(parent)?;
        }
        // No row may come between the check and the key: into any partition by its own name
        // either.
        let (_locked, ()) = self.partition_lock_found("CREATE TABLE … PARTITION BY REFERENCE", || {
            let below = catalog::tables_below(&self.storage, parent)?;
            Ok((below.into_iter().chain([parent.to_string()]).collect(), ()))
        })?;
        // Another statement that made it held the locks.
        if self.storage.art_indexes().unique_column_sets(parent).iter().any(same) {
            return Ok(());
        }
        self.partition_refuse_key_twice(parent, &spec.ref_columns, txn)?;
        let columns: Vec<String> = spec.ref_columns.iter().map(|c| quote_ident(c)).collect();
        // Tables of two schemas have one name, and a table that was renamed keeps its index.
        let base = format!("{}_{}_ref_key", short(parent), spec.ref_columns.join("_"));
        let mut name = base.clone();
        let mut attempt = 0_u32;
        while self.storage.catalog().get_index_definition(&name)?.is_some()
            || self.storage.art_indexes().index_exists(&name)
        {
            attempt = attempt.saturating_add(1);
            name = format!("{base}_{attempt}");
        }
        let create = format!(
            "CREATE UNIQUE INDEX {} ON {} ({})",
            quote_ident(&name),
            internal_name(parent),
            columns.join(", ")
        );
        let _as_the_system = access::act_as(access::Principal::Unrestricted);
        let plan = self.partition_internal_plan(&create)?;
        let _any_key = crate::partition_exec::KeyWithoutPartitionColumns::allow();
        self.execute_plan_with_params_inner(&plan, &[], txn, Some(&create), None)?;
        Ok(())
    }

    /// Refuse to make `columns` a key of partitioned table `table` when two of its rows
    /// have them in common, which no index of one partition would tell. The caller has the
    /// table and its partitions to itself.
    pub(crate) fn partition_refuse_key_twice(
        &self,
        table: &str,
        columns: &[String],
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        let refused = |key: &[Value]| {
            let key: Vec<String> = key.iter().map(ToString::to_string).collect();
            Error::constraint_violation(format!(
                "Duplicate key value violates UNIQUE constraint: ({}) cannot identify one row of \"{}\", which has \
                 ({}) more than once",
                columns.join(", "),
                short(table),
                key.join(", ")
            ))
        };
        let holders = self.partition_row_holders(table)?;
        if txn.is_some_and(|txn| holders.iter().any(|holder| txn.has_staged_changes(holder))) {
            // The rows as they are now, those of this transaction among them.
            let mut seen: HashSet<Vec<u8>> = HashSet::new();
            for holder in &holders {
                let (rows, schema) = self.partition_rows_now(holder, txn)?;
                for row in &rows {
                    let key: Option<Vec<Value>> = columns
                        .iter()
                        .map(|column| row.values.get(schema.get_column_index(column)?).cloned())
                        .collect();
                    let Some(key) = key.filter(|key| !key.iter().any(|v| matches!(v, Value::Null))) else {
                        continue;
                    };
                    if !seen.insert(storage::ArtIndexManager::encode_key(&key)) {
                        return Err(refused(&key));
                    }
                }
            }
            return Ok(());
        }
        let names: Vec<String> = columns.iter().map(|c| quote_ident(c)).collect();
        let present: Vec<String> = names.iter().map(|c| format!("{c} IS NOT NULL")).collect();
        let list = names.join(", ");
        let twice = format!(
            "SELECT {list} FROM {} WHERE {} GROUP BY {list} HAVING count(*) > 1 LIMIT 1",
            internal_name(table),
            present.join(" AND ")
        );
        let _as_the_system = access::act_as(access::Principal::Unrestricted);
        let plan = self.partition_internal_plan(&twice)?;
        let rows = sql::Executor::with_storage(&self.storage).execute(&plan)?;
        match rows.first() {
            Some(row) => Err(refused(&row.values)),
            None => Ok(()),
        }
    }
}
