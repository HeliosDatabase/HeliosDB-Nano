//! Row-level locking operator (`SELECT ... FOR UPDATE / FOR SHARE [NOWAIT | SKIP LOCKED]`).
//!
//! Acquires per-row exclusive (`Update`) or shared (`Share`) locks on the target base table,
//! applying `Wait`, `NoWait` (`SQLSTATE 55P03`), or `SkipLocked`, and performs `EvalPlanQual`
//! re-reading + predicate/projection re-evaluation under `READ COMMITTED` (or `SQLSTATE 40001`
//! serialization failure under `REPEATABLE READ` / `SERIALIZABLE`) when the table's row-change
//! epoch advances before the lock is held.

use std::sync::Arc;

use super::scan::ScanOperator;
use super::{Executor, PhysicalOperator};
use crate::sql::{Evaluator, LogicalExpr, LogicalPlan};
use crate::storage::row_locks::{statement_owner, RowKey, RowLockMode, RowLockOutcome, RowLockWaitPolicy};
use crate::storage::{StorageEngine, Transaction};
use crate::{Error, Result, Schema, Tuple, Value};

/// Extracted single-table scan/filter/project metadata for `READ COMMITTED` `EvalPlanQual`
/// re-evaluation when a row changes while waiting for its lock.
pub struct EpqRecheck {
    base_schema: Arc<Schema>,
    predicates: Vec<LogicalExpr>,
    projection_exprs: Option<Vec<LogicalExpr>>,
    parameters: Vec<Value>,
}

impl EpqRecheck {
    /// Extract `EvalPlanQual` recheck state from `LockRows`'s input plan when it is a
    /// single-table scan/filter/sort/project pipeline.
    pub fn from_plan(plan: &LogicalPlan, parameters: &[Value]) -> Option<Self> {
        let mut cur = plan;
        let mut projection_exprs: Option<Vec<LogicalExpr>> = None;
        let mut predicates: Vec<LogicalExpr> = Vec::new();

        loop {
            match cur {
                LogicalPlan::Sort { input, .. } | LogicalPlan::Limit { input, .. } => {
                    cur = input.as_ref();
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    distinct: false,
                    distinct_on: None,
                    ..
                } if projection_exprs.is_none() => {
                    projection_exprs = Some(exprs.clone());
                    cur = input.as_ref();
                }
                LogicalPlan::Filter { input, predicate } => {
                    predicates.push(predicate.clone());
                    cur = input.as_ref();
                }
                LogicalPlan::Scan {
                    table_name,
                    alias,
                    schema,
                    as_of: None,
                    ..
                } => {
                    let source_name = alias.as_ref().unwrap_or(table_name);
                    let stamped = super::scan::schema_with_source(schema.as_ref(), source_name, table_name);
                    return Some(Self {
                        base_schema: Arc::new(stamped),
                        predicates,
                        projection_exprs,
                        parameters: parameters.to_vec(),
                    });
                }
                LogicalPlan::FilteredScan {
                    table_name,
                    alias,
                    schema,
                    predicate,
                    as_of: None,
                    ..
                } => {
                    if let Some(pred) = predicate {
                        predicates.push(pred.clone());
                    }
                    let source_name = alias.as_ref().unwrap_or(table_name);
                    let stamped = super::scan::schema_with_source(schema.as_ref(), source_name, table_name);
                    return Some(Self {
                        base_schema: Arc::new(stamped),
                        predicates,
                        projection_exprs,
                        parameters: parameters.to_vec(),
                    });
                }
                _ => return None,
            }
        }
    }

    fn evaluate_row(&self, base_tuple: &Tuple) -> Result<Option<Tuple>> {
        let eval = Evaluator::with_parameters(Arc::clone(&self.base_schema), self.parameters.clone());
        for pred in &self.predicates {
            match eval.evaluate(pred, base_tuple)? {
                Value::Boolean(true) => {}
                _ => return Ok(None),
            }
        }
        if let Some(exprs) = &self.projection_exprs {
            let mut projected = Vec::with_capacity(exprs.len());
            for expr in exprs {
                if matches!(expr, LogicalExpr::Wildcard) {
                    projected.extend(base_tuple.values.iter().cloned());
                } else {
                    projected.push(eval.evaluate(expr, base_tuple)?);
                }
            }
            let mut out = Tuple::new(projected);
            out.row_id = base_tuple.row_id;
            Ok(Some(out))
        } else {
            Ok(Some(base_tuple.clone()))
        }
    }
}

fn reread_and_recheck(
    storage: &StorageEngine,
    txn: Option<&Transaction>,
    table: &str,
    row_id: u64,
    original: Tuple,
    epq: Option<&EpqRecheck>,
) -> Result<Option<Tuple>> {
    let Some(epq) = epq else {
        return Ok(Some(original));
    };

    if let Some(view) = storage.branch_view()? {
        let current = view.get(txn, table, row_id, &epq.base_schema)?;
        if let Some(txn_ref) = txn.filter(|t| t.validates_writes()) {
            let committed_head = view.get(None, table, row_id, &epq.base_schema)?;
            if committed_head.as_ref().map(|r| &r.values) != current.as_ref().map(|r| &r.values)
                && !view.has_staged_writes(txn_ref, table)
            {
                return Err(Error::concurrent_update(table));
            }
        }
        let Some(mut latest) = current else {
            if txn.is_some_and(Transaction::validates_writes) {
                return Err(Error::concurrent_update(table));
            }
            return Ok(None);
        };
        latest.row_id = Some(row_id);
        return epq.evaluate_row(&latest);
    }

    let key = storage.branch_aware_data_key(table, row_id);
    let latest_raw = match txn {
        Some(t) => t.get_latest(&key)?,
        None => storage.get(&key)?,
    };

    if let Some(t) = txn.filter(|t| t.validates_writes()) {
        let snap_raw = t.get(&key)?;
        if snap_raw != latest_raw {
            return Err(Error::concurrent_update(table));
        }
        return Ok(Some(original));
    }

    let Some(raw) = latest_raw else {
        return Ok(None);
    };
    let mut latest: Tuple = crate::storage::row_format_v2::decode_row_auto(&raw)
        .map_err(|e| Error::storage(format!("Failed to deserialize tuple during FOR UPDATE recheck: {e}")))?;
    storage.resolve_column_storage_refs(table, &epq.base_schema, row_id, &mut latest)?;
    storage.shape_row(table, epq.base_schema.columns.len(), &mut latest)?;
    latest.row_id = Some(row_id);
    epq.evaluate_row(&latest)
}

/// Pull rows from `input`, locking each qualifying row (up to optional `(offset, limit)` window)
/// and returning a materialized `ScanOperator` carrying the locked result tuples.
pub(super) fn execute_lock_rows(
    executor: &mut Executor<'_>,
    input: &LogicalPlan,
    tables: &[String],
    mode: RowLockMode,
    wait_policy: RowLockWaitPolicy,
    window: Option<(usize, usize)>,
) -> Result<Box<dyn PhysicalOperator>> {
    let epq = EpqRecheck::from_plan(input, executor.parameters());
    let timeout_ctx = executor.timeout_ctx();
    let storage = executor.storage;
    let txn = executor.transaction;
    if txn.is_some_and(Transaction::is_read_only_mode) {
        return Err(Error::read_only_sql_transaction("SELECT FOR UPDATE/SHARE"));
    }
    if storage.is_some_and(StorageEngine::is_physical_standby) {
        return Err(Error::physical_standby_write_refused("SELECT"));
    }
    let _bound_table_locks = txn.map(Transaction::bind_table_locks);
    let _table_lock_scope = if let Some(s) = storage {
        let scope = s.table_locks().statement_scope();
        let level = s.statement_lock_level();
        for tbl in tables {
            scope.lock_shared(level, tbl)?;
        }
        Some(scope)
    } else {
        None
    };
    let table_name = tables.first().cloned();
    let branch_level = match storage {
        Some(s) => s.branch_view()?.map(|v| v.branch_id()),
        None => None,
    };
    let initial_epoch = match (storage, table_name.as_deref()) {
        (Some(s), Some(tbl)) => match branch_level {
            Some(level) => s.row_locks().table_epoch_on_level(level, tbl),
            None => s.row_locks().table_epoch(tbl),
        },
        _ => 0,
    };

    let mut child = executor.plan_to_operator(input)?;
    let output_schema = child.schema();

    let (offset_target, limit_target) = window.unwrap_or((0, usize::MAX));
    if limit_target == 0 && offset_target == 0 {
        return Ok(Box::new(
            ScanOperator::new("lock_rows".to_string(), output_schema, None, Vec::new(), Vec::new())
                .with_timeout(timeout_ctx),
        ));
    }

    let mut skipped_offset = 0usize;
    let mut out_tuples = Vec::new();

    while out_tuples.len() < limit_target {
        if let Some(ctx) = &timeout_ctx {
            ctx.check_timeout()?;
        }
        let Some(tuple) = child.next()? else {
            break;
        };

        let locked_tuple = match (storage, table_name.as_deref(), tuple.row_id) {
            (Some(s), Some(tbl), Some(row_id)) => {
                let epoch_moved = || match branch_level {
                    Some(level) => s.row_locks().changed_since_on_level(level, tbl, initial_epoch),
                    None => s.row_locks().changed_since(tbl, initial_epoch),
                };

                if let Some(t) = txn {
                    if !t.lock_row_for_select(branch_level, tbl, row_id, mode, wait_policy)? {
                        continue;
                    }
                    if !epoch_moved() && !t.validates_writes() {
                        tuple
                    } else {
                        match reread_and_recheck(s, Some(t), tbl, row_id, tuple, epq.as_ref())? {
                            Some(fresh) => fresh,
                            None => {
                                t.unlock_row_for_select(branch_level, tbl, row_id);
                                continue;
                            }
                        }
                    }
                } else {
                    let owner = statement_owner();
                    let key = match branch_level {
                        Some(level) => RowKey::on_level(level, tbl, row_id),
                        None => RowKey::new(tbl, row_id),
                    };
                    let bounds = s.table_locks().row_lock_bounds();
                    let outcome =
                        s.row_locks()
                            .lock_key_with_mode(owner, key, tbl, row_id, mode, wait_policy, bounds)?;
                    if outcome == RowLockOutcome::Skipped {
                        continue;
                    }
                    let checked = if epoch_moved() {
                        reread_and_recheck(s, None, tbl, row_id, tuple, epq.as_ref())
                    } else {
                        Ok(Some(tuple))
                    };
                    if outcome == RowLockOutcome::Acquired {
                        s.row_locks().unlock(owner, key);
                    }
                    match checked? {
                        Some(fresh) => fresh,
                        None => continue,
                    }
                }
            }
            _ => tuple,
        };

        if skipped_offset < offset_target {
            skipped_offset += 1;
            continue;
        }
        out_tuples.push(locked_tuple);
    }

    Ok(Box::new(
        ScanOperator::new("lock_rows".to_string(), output_schema, None, out_tuples, Vec::new())
            .with_timeout(timeout_ctx),
    ))
}
