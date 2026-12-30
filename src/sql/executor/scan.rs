//! Table and index scanning operators
//!
//! This module provides operators for reading data from tables and indexes.

#![allow(elided_lifetimes_in_paths)]

use super::{Executor, PhysicalOperator, TimeoutContext};
use crate::sql::logical_plan::LogicalExpr;
use crate::sql::LogicalPlan;
use crate::storage::predicate_pushdown::AnalyzedPredicate;
use crate::{DataType, Error, Result, Schema, Tuple, Value};
use std::collections::HashSet;
use std::sync::Arc;

#[cfg(test)]
struct ScanLayoutCheckHook {
    table: &'static str,
    call: Box<dyn FnOnce() -> Result<()>>,
}

#[cfg(test)]
thread_local! {
    static NEXT_SCAN_LAYOUT_CHECK: std::cell::RefCell<Option<ScanLayoutCheckHook>> = const {
        std::cell::RefCell::new(None)
    };
}

/// Arm one real scan on this thread, after its schema/key selection and before
/// row fetch. Test closures run outside the hook's RefCell borrow.
#[cfg(test)]
fn next_after_scan_layout_check(table: &'static str, call: impl FnOnce() -> Result<()> + 'static) -> Result<()> {
    NEXT_SCAN_LAYOUT_CHECK.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.is_some() {
            return Err(Error::internal("a scan-layout test hook is already armed"));
        }
        *slot = Some(ScanLayoutCheckHook {
            table,
            call: Box::new(call),
        });
        Ok(())
    })
}

#[cfg(test)]
fn after_scan_layout_check(table: &str) -> Result<()> {
    let next = NEXT_SCAN_LAYOUT_CHECK.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.as_ref().is_some_and(|hook| hook.table == table) {
            slot.take()
        } else {
            None
        }
    });
    if let Some(hook) = next {
        (hook.call)()?;
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ScanDecodeHint {
    Prefix(usize),
    Columns(Vec<usize>),
}

/// Compute a conservative single-table prefix-decode hint for a read plan (issue #1
/// follow-up). `Some((table, prefix_len))` means every column the plan references in
/// `table` lives at an index `< prefix_len`, so a scan of `table` only needs to decode
/// that many leading columns. Returns `None` (→ full decode) on anything uncertain:
/// more than one distinct table, a wildcard (`SELECT *`), any subquery, an unresolved
/// column, or an unrecognized plan node. The `LogicalExpr` match is intentionally
/// exhaustive so a newly added expression variant is a compile error here (forcing a
/// correctness review) rather than a silent miss.
pub(super) fn compute_scan_prefix_hint(plan: &LogicalPlan) -> Option<(String, usize)> {
    let (table_name, indices, _total_cols) = collect_single_table_column_indices(plan)?;
    let prefix_len = indices.last().map(|idx| idx + 1).unwrap_or(0);
    Some((table_name, prefix_len))
}

/// Compute the row-decode strategy for a single-table read plan. Prefix decode is
/// fastest when all required columns are early. Selected-column decode handles the
/// common analytics shape where a query needs a few later columns but should still
/// skip unrelated leading/middle/tail values.
pub(super) fn compute_scan_decode_hint(plan: &LogicalPlan) -> Option<(String, ScanDecodeHint)> {
    let (table_name, indices, total_cols) = collect_single_table_column_indices(plan)?;
    choose_scan_decode_hint(&indices, total_cols).map(|hint| (table_name, hint))
}

/// Compute row-decode hints for every table in a read plan. This extends the
/// single-table fast path to joins only when column references can be mapped
/// unambiguously to a scan table/alias. Anything uncertain falls back to full
/// decode for the whole plan.
pub(super) fn compute_scan_decode_hints(plan: &LogicalPlan) -> Vec<(String, ScanDecodeHint)> {
    if let Some(hint) = compute_scan_decode_hint(plan) {
        return vec![hint];
    }

    let mut tables = Vec::new();
    let mut bail = false;
    collect_scan_tables(plan, &mut tables, &mut bail);
    if bail || tables.len() < 2 || !table_qualifiers_are_unique(&tables) {
        return Vec::new();
    }

    let mut needed: Vec<HashSet<usize>> = (0..tables.len()).map(|_| HashSet::new()).collect();
    collect_plan_columns_by_table(plan, &tables, &mut needed, &mut bail, true);
    if bail {
        return Vec::new();
    }

    let mut hints = Vec::new();
    for (idx, table) in tables.iter().enumerate() {
        let mut indices: Vec<usize> = needed[idx].iter().copied().collect();
        indices.sort_unstable();
        if let Some(hint) = choose_scan_decode_hint(&indices, table.schema.columns.len()) {
            hints.push((table.table_name.clone(), hint));
        }
    }
    hints
}

fn choose_scan_decode_hint(indices: &[usize], total_cols: usize) -> Option<ScanDecodeHint> {
    let prefix_len = indices.last().map(|idx| idx + 1).unwrap_or(0);

    if is_prefix_contiguous(indices) && should_use_prefix_decode(prefix_len, total_cols) {
        return Some(ScanDecodeHint::Prefix(prefix_len));
    }

    if should_use_selected_decode(indices, total_cols) {
        return Some(ScanDecodeHint::Columns(indices.to_vec()));
    }

    None
}

fn columnar_scan_columns(
    schema: &Schema,
    projection: Option<&Vec<usize>>,
    hint: Option<&ScanDecodeHint>,
) -> Option<Vec<usize>> {
    if let Some(hint) = hint {
        let indices = match hint {
            ScanDecodeHint::Prefix(prefix_len) => (0..*prefix_len).collect(),
            ScanDecodeHint::Columns(columns) => columns.clone(),
        };
        if indices_are_columnar(schema, &indices) {
            return Some(indices);
        }
        return None;
    }

    let indices: Vec<usize> = if let Some(projection) = projection {
        projection.clone()
    } else if schema
        .columns
        .iter()
        .all(|column| column.storage_mode == crate::ColumnStorageMode::Columnar)
    {
        (0..schema.columns.len()).collect()
    } else {
        return None;
    };

    indices_are_columnar(schema, &indices).then_some(indices)
}

fn columnar_scan_columns_with_predicates(
    schema: &Schema,
    projection: Option<&Vec<usize>>,
    hint: Option<&ScanDecodeHint>,
    predicates: &[AnalyzedPredicate],
) -> Option<Vec<usize>> {
    let mut indices = columnar_scan_columns(schema, projection, hint)?;
    indices.extend(predicates.iter().map(|predicate| predicate.column_index));
    indices.sort_unstable();
    indices.dedup();
    indices_are_columnar(schema, &indices).then_some(indices)
}

fn indices_are_columnar(schema: &Schema, indices: &[usize]) -> bool {
    indices.iter().all(|&idx| {
        schema.columns.get(idx).map_or(false, |column| {
            column.storage_mode == crate::ColumnStorageMode::Columnar
        })
    })
}

fn should_apply_columnar_predicates(predicates: &[AnalyzedPredicate]) -> bool {
    predicates.len() > 1
        || predicates.iter().any(|predicate| {
            matches!(
                predicate.op,
                crate::storage::predicate_pushdown::PredicateOp::Eq
                    | crate::storage::predicate_pushdown::PredicateOp::Lt
                    | crate::storage::predicate_pushdown::PredicateOp::LtEq
                    | crate::storage::predicate_pushdown::PredicateOp::Gt
                    | crate::storage::predicate_pushdown::PredicateOp::GtEq
                    | crate::storage::predicate_pushdown::PredicateOp::In
                    | crate::storage::predicate_pushdown::PredicateOp::IsNull
            )
        })
}

/// W2.5: base tuples for an in-transaction read of `actual_table_name`.
///
/// Every in-transaction read otherwise routes through
/// `scan_table_at_transaction_snapshot`, which walks the table's `data:` keyspace and does
/// a per-row `read_at_snapshot` version probe (a global-`Mutex` LRU) — the
/// 30-150x-vs-autocommit cost the perf analysis measured. When the table's
/// committed-write watermark is at or below the reader's snapshot (no commit
/// touched it since) AND the transaction has no own staged writes to it, the
/// current `data:` image is row-for-row identical to `scan_table_at_transaction_snapshot`
/// (and `merge_with_write_set` is a no-op), so serve it directly.
///
/// Correctness under concurrency: a committer raises the watermark to its
/// commit timestamp BEFORE its batch becomes visible, so re-reading the
/// watermark AFTER the scan and requiring it to still be <= the snapshot
/// discards any scan that could have observed a commit newer than the
/// snapshot (that commit's bump is then visible and exceeds the snapshot).
/// Default-closed: an absent watermark, an MV target (`actual_table_name !=
/// table_name`), AS OF, own writes, or a session on a BRANCH all fall back to
/// the exact prior snapshot+merge path. The branch term is explicit since
/// sprinter 6bc4a4040eb7 (B1): it used to hold implicitly because the
/// (engine-wide) branch switch cleared the watermark map, and with the branch
/// per session there is no switch to clear it — the watermarks are main's.
fn txn_base_tuples(
    storage: &crate::storage::StorageEngine,
    txn: &crate::storage::Transaction,
    actual_table_name: &str,
    table_name: &str,
    schema: &Schema,
    as_of_absent: bool,
) -> Result<Vec<Tuple>> {
    // sprinter 6bc4a4040eb7 (phase B2): on a branch an in-transaction read is
    // the branch view with this transaction's staged branch writes merged in
    // (read-your-own-writes). B1 refused every in-transaction statement on a
    // branch because this function then read MAIN's snapshot and write set.
    if let Some(view) = storage.branch_view()? {
        return view.scan(Some(txn), actual_table_name, schema);
    }
    if let Some(view) = txn.store_view() {
        let base_tuples = storage.scan_table_in_view(actual_table_name, &view)?;
        let shape = storage.row_shape(actual_table_name, schema.columns.len())?;
        return txn.merge_with_write_set_shaped(actual_table_name, base_tuples, &shape);
    }
    let snapshot = txn.snapshot_id();
    if as_of_absent
        && actual_table_name == table_name
        && !storage.is_branch_active()
        && !txn.has_writes_for_table(actual_table_name)
        && storage.table_unchanged_since(actual_table_name, snapshot)
    {
        let tuples = storage.scan_table_branch_aware_with_schema(actual_table_name, schema)?;
        // Re-validate: a commit that raced this scan bumped the watermark
        // above `snapshot` before its rows became visible, so a still-<=
        // watermark proves the scan observed no commit newer than `snapshot`.
        if storage.table_unchanged_since(actual_table_name, snapshot) {
            return Ok(tuples);
        }
    }
    // Spec R5.5: a snapshot older than a cut of the table's history reads nothing
    // right, unless this transaction's own rename made the cut.
    if !txn.made_history_cut(actual_table_name) {
        storage.refuse_history_before_cuts(actual_table_name, snapshot)?;
    }
    let base_tuples = storage.scan_table_at_transaction_snapshot(actual_table_name, snapshot)?;
    let shape = storage.row_shape(actual_table_name, schema.columns.len())?;
    txn.merge_with_write_set_shaped(actual_table_name, base_tuples, &shape)
}

/// Rows `offset + 1` to `offset + limit` of a table, for a `LIMIT` that nothing
/// sorts or filters, where the rows of now may not be the ones to read: `AS OF`
/// names a time, or the transaction has a view of its own. Reads no further than
/// it has to.
pub(super) fn first_rows_of_view(
    executor: &Executor,
    storage: &crate::storage::StorageEngine,
    table_name: &str,
    plan_schema: &Schema,
    as_of: Option<&crate::sql::logical_plan::AsOfClause>,
    offset: usize,
    limit: usize,
) -> Result<Vec<Tuple>> {
    let actual_table_name = executor.fast_path_storage_table_name(table_name)?;
    if let Some(txn) = transaction_for_scan(executor, as_of) {
        let schema = storage.catalog().get_table_schema(&actual_table_name)?;
        refuse_plan_of_another_layout(storage, table_name, &actual_table_name, plan_schema, &schema)?;
        let rows = first_txn_tuples(storage, txn, &actual_table_name, table_name, &schema, offset, limit)?;
        if let Some(ser) = txn.serializable_txn() {
            ser.record_whole(crate::storage::table_locks::MAIN_LEVEL, &actual_table_name, false);
        }
        return Ok(rows);
    }
    let Some(as_of) = as_of else {
        return storage.scan_table_with_offset_limit(&actual_table_name, offset, limit);
    };
    let as_of = evaluate_as_of_anchor(as_of, &executor.parameters)?;
    if !storage.time_travel_enabled() {
        return Err(Error::query_execution(
            "AS OF / time-travel queries require time_travel_enabled = true",
        ));
    }
    let snapshot = storage.snapshot_manager().resolve_as_of(&as_of)?;
    let _gc_pin = storage.pin_historical_snapshot(snapshot)?;
    if limit == 0 {
        return Ok(Vec::new());
    }
    let rows = storage.scan_first_at_snapshot(&actual_table_name, snapshot, offset.saturating_add(limit))?;
    Ok(rows.into_iter().skip(offset).take(limit).collect())
}

/// [`txn_base_tuples`] for the rows after `offset`, up to `limit`. Not on a branch.
///
/// The rows of the table come first, in the order of their keys, and the rows the
/// transaction added after them.
fn first_txn_tuples(
    storage: &crate::storage::StorageEngine,
    txn: &crate::storage::Transaction,
    actual_table_name: &str,
    table_name: &str,
    schema: &Schema,
    offset: usize,
    limit: usize,
) -> Result<Vec<Tuple>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let snapshot = txn.snapshot_id();
    // The rows of now are the rows of the snapshot: asked before and after the
    // read, for the reason `txn_base_tuples` gives.
    let unchanged = || {
        actual_table_name == table_name
            && !txn.has_writes_for_table(actual_table_name)
            && storage.table_unchanged_since(actual_table_name, snapshot)
    };
    if unchanged() {
        let tuples = storage.scan_table_with_offset_limit(actual_table_name, offset, limit)?;
        if unchanged() {
            return Ok(tuples);
        }
    }
    if !txn.made_history_cut(actual_table_name) {
        storage.refuse_history_before_cuts(actual_table_name, snapshot)?;
    }
    let shape = storage.row_shape(actual_table_name, schema.columns.len())?;
    let wanted = offset.saturating_add(limit);
    let mut most = wanted;
    loop {
        let base = storage.scan_first_at_transaction_snapshot(actual_table_name, snapshot, most)?;
        let rows = if base.len() < most {
            // That was the whole table.
            txn.merge_with_write_set_shaped(actual_table_name, base, &shape)?
        } else {
            let rows = txn.staged_view_of_rows(actual_table_name, base, &shape)?;
            if rows.len() < wanted {
                // The transaction deleted some of them.
                most = most.saturating_mul(4);
                continue;
            }
            rows
        };
        return Ok(rows.into_iter().skip(offset).take(limit).collect());
    }
}

/// The transaction a table scan reads through, or `None` when the scan reads
/// history.
///
/// `AS OF TIMESTAMP / TRANSACTION / SCN / COMMIT` and `VERSIONS BETWEEN` name
/// committed state of the past. A transaction on the executor does not change
/// what that state is, so the scan is answered from version history and nothing
/// staged is merged into it. This matters outside `BEGIN` too: since statements
/// became atomic, the source of `CREATE TABLE … AS SELECT` and of
/// `INSERT … SELECT` runs under the statement's own transaction, and a scan that
/// took the transaction first read today's rows for
/// `CREATE TABLE restored AS SELECT * FROM t AS OF …` and reported success.
///
/// `AS OF NOW` is the reader's present. Inside a transaction that is the
/// transaction's view, staged rows included, so it keeps the transaction.
fn transaction_for_scan<'a>(
    executor: &Executor<'a>,
    as_of: Option<&crate::sql::logical_plan::AsOfClause>,
) -> Option<&'a crate::storage::Transaction> {
    match as_of {
        None | Some(crate::sql::logical_plan::AsOfClause::Now) => executor.transaction(),
        Some(_) => None,
    }
}

/// `AS OF TIMESTAMP <expression>` evaluated once, with the statement's
/// parameters, to the literal form the snapshot lookup resolves (and refuses
/// below the GC horizon, or before the first snapshot, exactly as a literal).
/// Every other clause is returned as it is.
pub(crate) fn evaluate_as_of_anchor(
    clause: &crate::sql::logical_plan::AsOfClause,
    parameters: &[crate::Value],
) -> Result<crate::sql::logical_plan::AsOfClause> {
    use crate::sql::logical_plan::AsOfClause;
    let AsOfClause::TimestampExpr(expr) = clause else {
        return Ok(clause.clone());
    };
    let evaluator =
        crate::sql::Evaluator::with_parameters(std::sync::Arc::new(Schema::new(Vec::new())), parameters.to_vec());
    let value = evaluator.evaluate(expr, &crate::Tuple::new(Vec::new()))?;
    let text = match value {
        crate::Value::Timestamp(ts) => ts.to_rfc3339(),
        crate::Value::String(text) => text,
        crate::Value::Null => {
            return Err(crate::Error::query_execution("AS OF TIMESTAMP expression is NULL"));
        }
        other => {
            return Err(crate::Error::query_execution(format!(
                "AS OF TIMESTAMP expression must be a timestamp, got {}",
                other.data_type()
            )));
        }
    };
    Ok(AsOfClause::Timestamp(text))
}

pub(crate) fn storage_predicates_are_sql_safe(schema: &Schema, predicates: &[AnalyzedPredicate]) -> bool {
    predicates.iter().all(|predicate| {
        let Some(column) = schema.columns.get(predicate.column_index) else {
            return false;
        };
        match predicate.op {
            crate::storage::predicate_pushdown::PredicateOp::IsNull
            | crate::storage::predicate_pushdown::PredicateOp::IsNotNull => true,
            crate::storage::predicate_pushdown::PredicateOp::Between => {
                storage_filter_value_matches_type(&column.data_type, &predicate.value)
                    && predicate
                        .value2
                        .as_ref()
                        .is_some_and(|value| storage_filter_value_matches_type(&column.data_type, value))
            }
            crate::storage::predicate_pushdown::PredicateOp::In => predicate
                .value_list
                .iter()
                .all(|value| storage_filter_value_matches_type(&column.data_type, value)),
            // A comparison bound (Eq/NotEq/Lt/LtEq/Gt/GtEq) that resolved to
            // NULL only reaches here via a parameterized predicate whose $n was
            // NULL at runtime — literal NULLs are rejected at plan time in
            // `can_push_predicate`. SQL three-valued logic makes `col <op> NULL`
            // UNKNOWN → zero rows, but the SIMD/columnar kernels compare NULL
            // structurally (`FilterPredicate::compare_eq(NULL, NULL) == true`),
            // so they must not evaluate it. Marking it unsafe routes the whole
            // predicate back to the executor's NULL-correct evaluator
            // (`filter_tuples_with_evaluator`), which drops UNKNOWN rows exactly
            // like the literal `= NULL` path. Mirrors the NULL rejection in
            // `rowstore_aggregate_predicates_are_sql_safe`.
            _ => {
                !matches!(predicate.value, Value::Null)
                    && storage_filter_value_matches_type(&column.data_type, &predicate.value)
            }
        }
    })
}

fn storage_filter_value_matches_type(data_type: &DataType, value: &Value) -> bool {
    if matches!(value, Value::Null) {
        return true;
    }

    match data_type {
        DataType::Int2 | DataType::Int4 | DataType::Int8 => {
            matches!(value, Value::Int2(_) | Value::Int4(_) | Value::Int8(_))
        }
        DataType::Float4 | DataType::Float8 => {
            matches!(value, Value::Float4(f) if !f.is_nan()) || matches!(value, Value::Float8(f) if !f.is_nan())
        }
        DataType::Text | DataType::Varchar(_) | DataType::Char(_) => {
            matches!(value, Value::String(_))
        }
        DataType::Boolean => matches!(value, Value::Boolean(_)),
        DataType::Bytea => matches!(value, Value::Bytes(_)),
        DataType::Uuid => matches!(value, Value::Uuid(_)),
        DataType::Date => matches!(value, Value::Date(_)),
        DataType::Timestamp | DataType::Timestamptz => matches!(value, Value::Timestamp(_)),
        DataType::Time => matches!(value, Value::Time(_)),
        DataType::Interval => matches!(value, Value::Interval(_)),
        DataType::Numeric => matches!(value, Value::Numeric(_)),
        DataType::Json | DataType::Jsonb => matches!(value, Value::Json(_)),
        DataType::Vector(_) => matches!(value, Value::Vector(_)),
        // HDB-002: tsvector/tsquery are stored as the JSON token array, so
        // they accept exactly what json/jsonb accepts here.
        DataType::TsVector | DataType::TsQuery => matches!(value, Value::Json(_)),
        DataType::Array(_) => matches!(value, Value::Array(_)),
        dt => matches!(value, Value::PgScalar(sc) if sc.0.data_type() == *dt),
    }
}

/// Borrowed-source variant of [`filter_tuples_with_evaluator`] for
/// Arc-shared CTE tuples (R3.5 item 5): clones ONLY the rows that pass the
/// predicate instead of deep-cloning the whole materialized set first.
fn filter_shared_tuples_with_evaluator(
    tuples: &[Tuple],
    schema: Arc<Schema>,
    predicate: &LogicalExpr,
    parameters: &[Value],
) -> Result<Vec<Tuple>> {
    let evaluator = crate::sql::Evaluator::with_parameters(schema, parameters.to_vec());
    let predicate = evaluator.bind(predicate.clone());
    let mut filtered = Vec::new();
    for tuple in tuples {
        match evaluator.evaluate(&predicate, tuple)? {
            Value::Boolean(true) => filtered.push(tuple.clone()),
            Value::Boolean(false) | Value::Null => {}
            result => {
                return Err(Error::query_execution(format!(
                    "Filter predicate must evaluate to boolean, got: {:?}",
                    result
                )));
            }
        }
    }
    Ok(filtered)
}

fn filter_tuples_with_evaluator(
    tuples: Vec<Tuple>,
    schema: Arc<Schema>,
    predicate: &LogicalExpr,
    parameters: &[Value],
) -> Result<Vec<Tuple>> {
    let evaluator = crate::sql::Evaluator::with_parameters(schema, parameters.to_vec());
    let mut filtered = Vec::with_capacity(tuples.len());
    for tuple in tuples {
        match evaluator.evaluate(predicate, &tuple)? {
            Value::Boolean(true) => filtered.push(tuple),
            Value::Boolean(false) | Value::Null => {}
            result => {
                return Err(Error::query_execution(format!(
                    "Filter predicate must evaluate to boolean, got: {:?}",
                    result
                )));
            }
        }
    }
    Ok(filtered)
}

/// Correlated predicates need the current candidate row. Keep them intact
/// while choosing an index bound; only uncorrelated subqueries can be run once.
pub(super) fn materialize_scan_predicate(
    executor: &Executor,
    predicate: &LogicalExpr,
    schema: &Schema,
    source_name: &str,
    table_name: &str,
) -> Result<(LogicalExpr, Option<Arc<Schema>>)> {
    if !Executor::expr_contains_subquery(predicate) {
        // Preserve the ordinary probe path: no full schema clone/stamp until
        // eligibility succeeds and its fetched rows need an output schema.
        return Ok((executor.materialize_subqueries(predicate)?, None));
    }
    let schema = Arc::new(schema_with_source(schema, source_name, table_name));
    let predicate = if executor.expr_has_correlated_subquery(predicate, &schema) {
        predicate.clone()
    } else {
        executor.materialize_subqueries(predicate)?
    };
    Ok((predicate, Some(schema)))
}

fn correlated_candidate_matches(
    executor: &Executor,
    evaluator: &crate::sql::Evaluator,
    schema: &Schema,
    predicate: &LogicalExpr,
    tuple: &Tuple,
) -> Result<bool> {
    if let Some(context) = executor.timeout_ctx() {
        context.check_timeout()?;
    }
    let bound = executor.materialize_subqueries_with_outer(predicate, schema, tuple)?;
    is_true(evaluator.evaluate(&bound, tuple)?)
}

/// What a condition says about a row.
fn is_true(answer: Value) -> Result<bool> {
    match answer {
        Value::Boolean(true) => Ok(true),
        Value::Boolean(false) | Value::Null => Ok(false),
        result => Err(Error::query_execution(format!(
            "Filter predicate must evaluate to boolean, got: {result:?}"
        ))),
    }
}

/// A long `AND` list with a correlated subquery in it.
///
/// Binding a subquery to a row runs it, whatever the other parts say about the row.
/// A short list is a filter for each part, so the parts without a subquery remove
/// rows before one runs. The optimizer keeps a longer list in one filter, and this
/// evaluates its parts in that order: first the ones that need no subquery, then
/// the ones whose subquery has one answer for all rows, then the others one by one,
/// each group as it was written.
pub(super) struct LongCondition<'p> {
    whole: &'p LogicalExpr,
    plain: Vec<LogicalExpr>,
    /// Parts with subqueries that do not depend on the row. The first row that gets
    /// this far runs them, and they are in `answered` from then on.
    once: Vec<&'p LogicalExpr>,
    answered: Vec<LogicalExpr>,
    each_row: Vec<&'p LogicalExpr>,
}

impl<'p> LongCondition<'p> {
    /// `None` for a condition the optimizer splits.
    pub(super) fn new(
        executor: &Executor,
        evaluator: &crate::sql::Evaluator,
        schema: &Schema,
        whole: &'p LogicalExpr,
    ) -> Option<Self> {
        let mut parts = Vec::new();
        flatten_and(whole, &mut parts);
        if parts.len() <= crate::optimizer::rules::SelectionPushdownRule::MOST_PARTS {
            return None;
        }
        let mut condition = Self {
            whole,
            plain: Vec::new(),
            once: Vec::new(),
            answered: Vec::new(),
            each_row: Vec::new(),
        };
        for part in parts {
            if !Executor::expr_contains_subquery(part) {
                condition.plain.push(evaluator.bind(part.clone()));
            } else if executor.expr_has_correlated_subquery(part, schema) {
                condition.each_row.push(part);
            } else {
                condition.once.push(part);
            }
        }
        Some(condition)
    }

    pub(super) fn matches(
        &mut self,
        executor: &Executor,
        evaluator: &crate::sql::Evaluator,
        schema: &Schema,
        tuple: &Tuple,
    ) -> Result<bool> {
        for part in &self.plain {
            match evaluator.evaluate(part, tuple) {
                Ok(Value::Boolean(true)) => {}
                Ok(Value::Boolean(false) | Value::Null) => return Ok(false),
                // A part written before this one may keep the row away from it.
                _ => return correlated_candidate_matches(executor, evaluator, schema, self.whole, tuple),
            }
        }
        for part in std::mem::take(&mut self.once) {
            let answered = executor.materialize_subqueries_with_outer(part, schema, tuple)?;
            self.answered.push(match answered {
                // As `materialize_subqueries` does: a set finds a value at once.
                LogicalExpr::InList { expr, list, negated }
                    if matches!(part, LogicalExpr::InSubquery { .. }) && list.len() > 16 =>
                {
                    let values = list
                        .into_iter()
                        .filter_map(|item| match item {
                            LogicalExpr::Literal(value) => Some(value),
                            _ => None,
                        })
                        .collect();
                    LogicalExpr::InSet { expr, values, negated }
                }
                other => other,
            });
        }
        for part in &self.answered {
            if !is_true(evaluator.evaluate(part, tuple)?)? {
                return Ok(false);
            }
        }
        for part in &self.each_row {
            if !correlated_candidate_matches(executor, evaluator, schema, part, tuple)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

pub(super) fn filter_scan_candidates(
    executor: &Executor,
    tuples: Vec<Tuple>,
    schema: Arc<Schema>,
    predicate: &LogicalExpr,
) -> Result<Vec<Tuple>> {
    if !executor.expr_has_correlated_subquery(predicate, &schema) {
        return filter_tuples_with_evaluator(tuples, schema, predicate, executor.parameters());
    }
    let evaluator = crate::sql::Evaluator::with_parameters(schema.clone(), executor.parameters().to_vec());
    let mut long = LongCondition::new(executor, &evaluator, &schema, predicate);
    let mut filtered = Vec::with_capacity(tuples.len());
    for tuple in tuples {
        let keep = match &mut long {
            Some(condition) => condition.matches(executor, &evaluator, &schema, &tuple)?,
            None => correlated_candidate_matches(executor, &evaluator, &schema, predicate, &tuple)?,
        };
        if keep {
            filtered.push(tuple);
        }
    }
    Ok(filtered)
}

/// Can an EMPTY ART probe on `table` be reported as "no such row"?
///
/// Only when no transaction has REMOVED an index entry for that table. The
/// indexes are maintained EAGERLY, so a `DELETE` inside an explicit transaction
/// strips its key at statement time — long before (and possibly instead of)
/// COMMIT — and so does an `UPDATE` that moves an indexed value. A probe for
/// that key then misses even though the row is still committed and still
/// visible to everyone but the writer, and the caller reports "no rows".
///
/// Deliberately narrow in two directions, because this sits on the hot indexed
/// read path:
///
/// * A staged INSERT is irrelevant. It can only ADD a key, never turn a present
///   key into an absent one, so it cannot cause a miss — hence
///   `has_uncommitted_index_removals_for_table` and not "any staged write".
/// * A staged removal on ANOTHER table is irrelevant.
///
/// A HIT needs no rule in either direction: rows are fetched from row storage,
/// which has no uncommitted rows, so another transaction's staged INSERT
/// contributes a key whose row simply fetches nothing.
///
/// Same shape as the NUMERIC miss rule the point-lookup path already applies —
/// a miss the probe cannot vouch for declines to the filtered scan, which reads
/// committed rows (and, inside a transaction, the write-set-merging scan). One
/// `Acquire` load when nothing is staged anywhere, and only on the miss path.
pub(super) fn index_miss_is_authoritative(storage: &crate::storage::StorageEngine, table_name: &str) -> bool {
    !storage.has_uncommitted_index_removals_for_table(table_name)
}

fn index_miss_is_authoritative_for_executor(
    storage: &crate::storage::StorageEngine,
    executor: &Executor,
    table_name: &str,
) -> bool {
    if let Some(txn) = executor.transaction() {
        if txn.serializable_txn().is_none() && executor.txn_supports_index_probe() {
            return !storage.has_foreign_uncommitted_index_removals_for_table(table_name, txn);
        }
    }
    index_miss_is_authoritative(storage, table_name)
}

fn probe_slow_txn_rows(
    storage: &crate::storage::StorageEngine,
    executor: &Executor,
    table_name: &str,
    schema: &Schema,
    row_ids: &[u64],
) -> Result<Option<Vec<Tuple>>> {
    let Some(txn) = executor.transaction() else {
        return Ok(None);
    };
    if txn.serializable_txn().is_some() {
        crate::storage::serializable::snapshot_probe::probe_rows_at_snapshot(storage, txn, table_name, row_ids)
    } else if executor.txn_supports_index_probe() {
        crate::storage::serializable::snapshot_probe::probe_rows_statement_fresh(
            storage, txn, table_name, schema, row_ids,
        )
    } else {
        Ok(None)
    }
}

enum AsOfProbeSetup {
    Ready {
        snapshot_ts: u64,
        _gc_pin: crate::storage::conflict::GcPinGuard,
        reader: crate::storage::AsOfSnapshotReader,
    },
    Fallback,
}

fn prepare_as_of_probe_setup(
    storage: &crate::storage::StorageEngine,
    executor: &Executor,
    table_name: &str,
    schema_len: usize,
    as_of: Option<&crate::sql::logical_plan::AsOfClause>,
) -> Result<Option<AsOfProbeSetup>> {
    let Some(clause) = as_of else {
        return Ok(None);
    };
    if !storage.time_travel_enabled()
        || matches!(
            clause,
            crate::sql::logical_plan::AsOfClause::Now | crate::sql::logical_plan::AsOfClause::VersionsBetween { .. }
        )
        || storage.branch_view()?.is_some()
        || storage.has_uncommitted_index_removals_for_table(table_name)
    {
        return Ok(Some(AsOfProbeSetup::Fallback));
    }
    let evaluated = evaluate_as_of_anchor(clause, executor.parameters())?;
    if matches!(
        evaluated,
        crate::sql::logical_plan::AsOfClause::Now | crate::sql::logical_plan::AsOfClause::VersionsBetween { .. }
    ) {
        return Ok(Some(AsOfProbeSetup::Fallback));
    }
    let snapshot_ts = storage.snapshot_manager().resolve_as_of(&evaluated)?;
    let gc_pin = storage.pin_historical_snapshot(snapshot_ts)?;
    let Some(reader) = storage.prepare_as_of_snapshot_reader(table_name, snapshot_ts, schema_len)? else {
        return Ok(Some(AsOfProbeSetup::Fallback));
    };
    Ok(Some(AsOfProbeSetup::Ready {
        snapshot_ts,
        _gc_pin: gc_pin,
        reader,
    }))
}

pub(super) fn try_index_point_lookup_for_scan(
    executor: &Executor,
    input: &LogicalPlan,
    predicate: &LogicalExpr,
) -> Result<Option<Box<dyn PhysicalOperator>>> {
    let storage = match executor.storage() {
        Some(storage) => storage,
        None => return Ok(None),
    };

    let LogicalPlan::Scan {
        table_name,
        alias,
        schema,
        projection,
        as_of,
    } = input
    else {
        return Ok(None);
    };

    if let Some(view) = storage.branch_view()? {
        if as_of.is_some()
            || executor.get_cte(table_name).is_some()
            || storage.cached_table_kind(table_name)? != crate::storage::TableKind::Table
        {
            return Ok(None);
        }
        let source_name = alias.as_ref().unwrap_or(table_name);
        let (materialized_predicate, actual_schema) =
            materialize_scan_predicate(executor, predicate, schema.as_ref(), source_name, table_name)?;
        let Some((col_name, lookup_value)) = branch_equality_lookup(
            storage,
            table_name,
            schema.as_ref(),
            &materialized_predicate,
            executor.parameters(),
        ) else {
            return Ok(None);
        };
        let live_schema = storage.catalog().get_table_schema(table_name)?;
        refuse_plan_of_another_layout(storage, table_name, table_name, schema.as_ref(), &live_schema)?;
        if matches!(lookup_value, Value::Null) {
            return Ok(None);
        }
        let tuples = view.rows_with_key(
            executor.transaction(),
            table_name,
            schema.as_ref(),
            std::slice::from_ref(&col_name),
            std::slice::from_ref(&lookup_value),
        )?;
        let actual_schema =
            actual_schema.unwrap_or_else(|| Arc::new(schema_with_source(schema.as_ref(), source_name, table_name)));
        let tuples = filter_scan_candidates(executor, tuples, actual_schema.clone(), &materialized_predicate)?;
        if let Some(txn) = executor.transaction() {
            if let Some(ser) = txn.serializable_txn() {
                ser.record_whole(view.branch_id(), table_name, true);
            }
        }
        return Ok(Some(Box::new(
            ScanOperator::new(
                table_name.clone(),
                actual_schema,
                projection.clone(),
                tuples,
                executor.parameters().to_vec(),
            )
            .with_timeout(executor.timeout_ctx()),
        )));
    }
    let as_of_setup = prepare_as_of_probe_setup(storage, executor, table_name, schema.columns.len(), as_of.as_ref())?;
    if matches!(as_of_setup, Some(AsOfProbeSetup::Fallback)) {
        return Ok(None);
    }
    let slow_txn = as_of_setup.is_none() && executor.txn_forces_slow_reads_for_table(table_name);
    if slow_txn && !executor.txn_supports_index_probe() {
        return Ok(None);
    }
    if executor.get_cte(table_name).is_some()
        || storage.cached_table_kind(table_name)? != crate::storage::TableKind::Table
    {
        return Ok(None);
    }

    let source_name = alias.as_ref().unwrap_or(table_name);
    let (materialized_predicate, actual_schema) =
        materialize_scan_predicate(executor, predicate, schema.as_ref(), source_name, table_name)?;
    let Some((index_name, lookup_value)) = indexed_equality_lookup(
        storage,
        table_name,
        schema.as_ref(),
        &materialized_predicate,
        executor.parameters(),
    ) else {
        return Ok(None);
    };
    if as_of_setup.is_none() {
        let live_schema = storage.catalog().get_table_schema(table_name)?;
        refuse_plan_of_another_layout(storage, table_name, table_name, schema.as_ref(), &live_schema)?;
    }

    let key = crate::storage::ArtIndexManager::encode_key_from_values(std::iter::once(&lookup_value));
    let unchanged_before = match &as_of_setup {
        Some(AsOfProbeSetup::Ready { snapshot_ts, .. }) => storage.table_unchanged_since(table_name, *snapshot_ts),
        _ => false,
    };
    let mut row_ids = storage.art_indexes().index_get_all(&index_name, &key);
    let tuples = if let Some(AsOfProbeSetup::Ready {
        snapshot_ts,
        _gc_pin: _,
        reader,
    }) = as_of_setup
    {
        if storage.has_uncommitted_index_removals_for_table(table_name) {
            return Ok(None);
        }
        if !(unchanged_before && storage.table_unchanged_since(table_name, snapshot_ts)) {
            let Some(modified) = storage.snapshot_manager().rows_modified_after(table_name, snapshot_ts, 1024)?
            else {
                return Ok(None);
            };
            row_ids.extend(modified);
            row_ids.sort_unstable();
            row_ids.dedup();
        }
        let mut out = Vec::with_capacity(row_ids.len());
        for row_id in row_ids {
            if let Some(tuple) = storage.read_row_version_with_reader(&reader, row_id)? {
                out.push(tuple);
            }
        }
        out
    } else {
        if row_ids.is_empty() && !index_miss_is_authoritative_for_executor(storage, executor, table_name) {
            return Ok(None);
        }
        // The point shortcut has selected its key and row IDs under the plan's
        // schema, but has not fetched a row or acquired its storage scan lock.
        #[cfg(test)]
        after_scan_layout_check(table_name)?;
        if slow_txn {
            let Some(probed) = probe_slow_txn_rows(storage, executor, table_name, schema.as_ref(), &row_ids)? else {
                return Ok(None);
            };
            probed
        } else {
            let decode_hint = executor.scan_decode_hint_for(table_name);
            let mut tuples = Vec::with_capacity(row_ids.len());
            for row_id in row_ids {
                if let Some(tuple) = fetch_row_with_decode_hint(storage, table_name, row_id, schema.as_ref(), decode_hint)?
                {
                    tuples.push(tuple);
                }
            }
            tuples
        }
    };

    let actual_schema =
        actual_schema.unwrap_or_else(|| Arc::new(schema_with_source(schema.as_ref(), source_name, table_name)));
    let tuples = filter_scan_candidates(executor, tuples, actual_schema.clone(), &materialized_predicate)?;
    if as_of.is_none() {
        if let Some(txn) = executor.transaction() {
            if let Some(ser) = txn.serializable_txn() {
                let matched: Option<Vec<u64>> =
                    (tuples.len() <= 256).then(|| tuples.iter().filter_map(|t| t.row_id).collect());
                ser.record_filter(
                    crate::storage::table_locks::MAIN_LEVEL,
                    table_name,
                    schema.as_ref(),
                    Some(&materialized_predicate),
                    executor.parameters(),
                    matched.as_deref(),
                    false,
                );
            }
        }
    }

    Ok(Some(Box::new(
        ScanOperator::new(
            table_name.clone(),
            actual_schema,
            projection.clone(),
            tuples,
            executor.parameters().to_vec(),
        )
        .with_timeout(executor.timeout_ctx()),
    )))
}

/// Locate a `col IN (v1, v2, …)` on an ART-indexed single column anywhere in an
/// AND-tree, resolving each element (Literal / Parameter / Cast) to a coerced
/// lookup value. `NOT IN` and any non-resolvable element (column, NULL,
/// expression, subquery) → `None` (fall back to the filtered scan). Mirrors
/// `indexed_equality_lookup` for the multi-value case.
pub(crate) fn indexed_in_list_lookup(
    storage: &crate::storage::StorageEngine,
    table_name: &str,
    schema: &Schema,
    predicate: &LogicalExpr,
    parameters: &[Value],
) -> Option<(String, Vec<Value>)> {
    use crate::sql::BinaryOperator;
    match predicate {
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::And,
            right,
        } => indexed_in_list_lookup(storage, table_name, schema, left, parameters)
            .or_else(|| indexed_in_list_lookup(storage, table_name, schema, right, parameters)),
        LogicalExpr::InList {
            expr,
            list,
            negated: false,
        } => {
            let LogicalExpr::Column { table, name } = expr.as_ref() else {
                return None;
            };
            if list.is_empty() {
                return None;
            }
            let column_idx = schema
                .get_qualified_column_index(table.as_deref(), name)
                .or_else(|| schema.get_column_index(name))?;
            let column = schema.columns.get(column_idx)?;
            let index_name = storage.art_indexes().find_column_index(table_name, &column.name)?;
            let mut values = Vec::with_capacity(list.len());
            for item in list {
                // Every element must resolve to a concrete indexed value, else
                // the probe set is incomplete and would drop matching rows.
                let raw = lookup_bound_value(item, parameters)?;
                values.push(super::coerce_literal_to_column_type(raw, &column.data_type)?);
            }
            Some((index_name, values))
        }
        _ => None,
    }
}

/// `col IN (v1, v2, …)` on an ART-indexed column becomes N index probes (one
/// per distinct value) unioned, instead of a full scan + per-row membership
/// filter. Works identically for literal and parameterized (A2-normalized) IN
/// lists — value resolution goes through `lookup_bound_value`, so a cached
/// `IN ($1,$2,$3,$3)` plan is as fast as a fresh literal one. Duplicate values
/// (arity padding or a user's `IN (5,5)`) collapse via row-id dedup.
pub(super) fn try_index_in_list_for_scan(
    executor: &Executor,
    input: &LogicalPlan,
    predicate: &LogicalExpr,
) -> Result<Option<Box<dyn PhysicalOperator>>> {
    let storage = match executor.storage() {
        Some(storage) => storage,
        None => return Ok(None),
    };
    let LogicalPlan::Scan {
        table_name,
        alias,
        schema,
        projection,
        as_of,
    } = input
    else {
        return Ok(None);
    };
    if let Some(view) = storage.branch_view()? {
        if as_of.is_some()
            || executor.get_cte(table_name).is_some()
            || storage.cached_table_kind(table_name)? != crate::storage::TableKind::Table
        {
            return Ok(None);
        }
        let source_name = alias.as_ref().unwrap_or(table_name);
        let (materialized_predicate, actual_schema) =
            materialize_scan_predicate(executor, predicate, schema.as_ref(), source_name, table_name)?;
        let Some((col_name, lookup_values)) = branch_in_list_lookup(
            storage,
            table_name,
            schema.as_ref(),
            &materialized_predicate,
            executor.parameters(),
        ) else {
            return Ok(None);
        };
        let live_schema = storage.catalog().get_table_schema(table_name)?;
        refuse_plan_of_another_layout(storage, table_name, table_name, schema.as_ref(), &live_schema)?;
        let mut seen = std::collections::HashSet::new();
        let mut tuples = Vec::new();
        for value in &lookup_values {
            if matches!(value, Value::Null) {
                continue;
            }
            let matched = view.rows_with_key(
                executor.transaction(),
                table_name,
                schema.as_ref(),
                std::slice::from_ref(&col_name),
                std::slice::from_ref(value),
            )?;
            for t in matched {
                if let Some(rid) = t.row_id {
                    if seen.insert(rid) {
                        tuples.push(t);
                    }
                } else {
                    tuples.push(t);
                }
            }
        }
        let actual_schema =
            actual_schema.unwrap_or_else(|| Arc::new(schema_with_source(schema.as_ref(), source_name, table_name)));
        let tuples = filter_scan_candidates(executor, tuples, actual_schema.clone(), &materialized_predicate)?;
        if let Some(txn) = executor.transaction() {
            if let Some(ser) = txn.serializable_txn() {
                ser.record_whole(view.branch_id(), table_name, true);
            }
        }
        return Ok(Some(Box::new(
            ScanOperator::new(
                table_name.clone(),
                actual_schema,
                projection.clone(),
                tuples,
                executor.parameters().to_vec(),
            )
            .with_timeout(executor.timeout_ctx()),
        )));
    }
    let as_of_setup = prepare_as_of_probe_setup(storage, executor, table_name, schema.columns.len(), as_of.as_ref())?;
    if matches!(as_of_setup, Some(AsOfProbeSetup::Fallback)) {
        return Ok(None);
    }
    let slow_txn = as_of_setup.is_none() && executor.txn_forces_slow_reads_for_table(table_name);
    if slow_txn && !executor.txn_supports_index_probe() {
        return Ok(None);
    }
    if executor.get_cte(table_name).is_some()
        || storage.cached_table_kind(table_name)? != crate::storage::TableKind::Table
    {
        return Ok(None);
    }

    let source_name = alias.as_ref().unwrap_or(table_name);
    let (materialized_predicate, actual_schema) =
        materialize_scan_predicate(executor, predicate, schema.as_ref(), source_name, table_name)?;
    let Some((index_name, lookup_values)) = indexed_in_list_lookup(
        storage,
        table_name,
        schema.as_ref(),
        &materialized_predicate,
        executor.parameters(),
    ) else {
        return Ok(None);
    };
    if as_of_setup.is_none() {
        let live_schema = storage.catalog().get_table_schema(table_name)?;
        refuse_plan_of_another_layout(storage, table_name, table_name, schema.as_ref(), &live_schema)?;
    }

    let unchanged_before = match &as_of_setup {
        Some(AsOfProbeSetup::Ready { snapshot_ts, .. }) => storage.table_unchanged_since(table_name, *snapshot_ts),
        _ => false,
    };
    // Probe once per value; union the row ids (dedup handles duplicate values
    // and the arity-padding repeat), preserving first-seen order.
    let mut seen = std::collections::HashSet::new();
    let mut row_ids = Vec::new();
    for value in &lookup_values {
        let key = crate::storage::ArtIndexManager::encode_key_from_values(std::iter::once(value));
        let probed = storage.art_indexes().index_get_all(&index_name, &key);
        if as_of_setup.is_none()
            && probed.is_empty()
            && !index_miss_is_authoritative_for_executor(storage, executor, table_name)
        {
            return Ok(None);
        }
        for row_id in probed {
            if seen.insert(row_id) {
                row_ids.push(row_id);
            }
        }
    }

    let tuples = if let Some(AsOfProbeSetup::Ready {
        snapshot_ts,
        _gc_pin: _,
        reader,
    }) = as_of_setup
    {
        if storage.has_uncommitted_index_removals_for_table(table_name) {
            return Ok(None);
        }
        if !(unchanged_before && storage.table_unchanged_since(table_name, snapshot_ts)) {
            let Some(modified) = storage.snapshot_manager().rows_modified_after(table_name, snapshot_ts, 1024)?
            else {
                return Ok(None);
            };
            for row_id in modified {
                if seen.insert(row_id) {
                    row_ids.push(row_id);
                }
            }
        }
        let mut out = Vec::with_capacity(row_ids.len());
        for row_id in row_ids {
            if let Some(tuple) = storage.read_row_version_with_reader(&reader, row_id)? {
                out.push(tuple);
            }
        }
        out
    } else if slow_txn {
        let Some(probed) = probe_slow_txn_rows(storage, executor, table_name, schema.as_ref(), &row_ids)? else {
            return Ok(None);
        };
        probed
    } else {
        let decode_hint = executor.scan_decode_hint_for(table_name);
        let mut tuples = Vec::with_capacity(row_ids.len());
        for row_id in row_ids {
            if let Some(tuple) = fetch_row_with_decode_hint(storage, table_name, row_id, schema.as_ref(), decode_hint)?
            {
                tuples.push(tuple);
            }
        }
        tuples
    };

    // Re-filter with the full predicate: an `IN (…) AND other` keeps `other`,
    // and this is the correctness backstop for the index probe.
    let actual_schema =
        actual_schema.unwrap_or_else(|| Arc::new(schema_with_source(schema.as_ref(), source_name, table_name)));
    let tuples = filter_scan_candidates(executor, tuples, actual_schema.clone(), &materialized_predicate)?;
    if as_of.is_none() {
        if let Some(txn) = executor.transaction() {
            if let Some(ser) = txn.serializable_txn() {
                let matched: Option<Vec<u64>> =
                    (tuples.len() <= 256).then(|| tuples.iter().filter_map(|t| t.row_id).collect());
                ser.record_filter(
                    crate::storage::table_locks::MAIN_LEVEL,
                    table_name,
                    schema.as_ref(),
                    Some(&materialized_predicate),
                    executor.parameters(),
                    matched.as_deref(),
                    false,
                );
            }
        }
    }

    Ok(Some(Box::new(
        ScanOperator::new(
            table_name.clone(),
            actual_schema,
            projection.clone(),
            tuples,
            executor.parameters().to_vec(),
        )
        .with_timeout(executor.timeout_ctx()),
    )))
}

// ═══════════════════════════════════════════════════════════════════════════
// R4.4: index range scans — `col > / >= / < / <= / BETWEEN bound` predicates
// on a single-column ART-indexed column become an ordered, bounded index
// iteration (seek + bounded iterate) instead of a full scan + filter.
// ═══════════════════════════════════════════════════════════════════════════

/// Detected index range scan: encoded bounds plus display strings for EXPLAIN.
#[allow(clippy::redundant_pub_crate)]
pub(crate) struct IndexRangeSpec {
    pub(crate) index_name: String,
    pub(crate) column_name: String,
    /// Encoded `(bound, inclusive)` — `None` = unbounded on that side.
    pub(crate) lower: Option<(Vec<u8>, bool)>,
    pub(crate) upper: Option<(Vec<u8>, bool)>,
    /// Human-readable bound description, e.g. `score > 10 AND score <= 90`.
    pub(super) display: String,
}

/// Diagnostic / safety kill switch for the index range scan and ordered
/// index top-k fast paths (mirrors `HELIOS_KNN_FAST_OFF`).
#[allow(clippy::redundant_pub_crate)]
pub(crate) fn index_range_fast_path_disabled() -> bool {
    std::env::var_os("HELIOS_INDEX_RANGE_OFF").is_some()
}

/// Column types whose v2 key encoding is order-preserving, i.e. byte order of
/// encoded keys == SQL value order. Range scans are only planned for these.
#[allow(clippy::redundant_pub_crate)]
pub(crate) fn range_scannable_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int2
            | DataType::Int4
            | DataType::Int8
            | DataType::Float4
            | DataType::Float8
            | DataType::Numeric
            | DataType::Text
            | DataType::Varchar(_)
            | DataType::Char(_)
    )
}

pub(super) fn flatten_and<'a>(expr: &'a LogicalExpr, out: &mut Vec<&'a LogicalExpr>) {
    use crate::sql::BinaryOperator;
    if let LogicalExpr::BinaryExpr {
        left,
        op: BinaryOperator::And,
        right,
    } = expr
    {
        flatten_and(left, out);
        flatten_and(right, out);
    } else {
        out.push(expr);
    }
}

fn flatten_or<'a>(expr: &'a LogicalExpr, out: &mut Vec<&'a LogicalExpr>) {
    use crate::sql::BinaryOperator;
    if let LogicalExpr::BinaryExpr {
        left,
        op: BinaryOperator::Or,
        right,
    } = expr
    {
        flatten_or(left, out);
        flatten_or(right, out);
    } else {
        out.push(expr);
    }
}

/// Flatten a pure single-column `OR` disjunction (`col = v1 OR col IS NULL`) into
/// per-branch `AnalyzedPredicate`s for SMFI low-cardinality bitmap / hash execution.
pub(super) fn flatten_or_for_smfi(
    storage: &crate::storage::StorageEngine,
    expr: &LogicalExpr,
    schema: &Schema,
    parameters: &[Value],
) -> Option<Vec<AnalyzedPredicate>> {
    let mut branches = Vec::new();
    flatten_or(expr, &mut branches);
    if branches.len() < 2 {
        return None;
    }
    let mut analyzed = Vec::with_capacity(branches.len());
    let mut common_col: Option<usize> = None;
    for branch in branches {
        if Executor::expr_contains_subquery(branch) {
            return None;
        }
        let mut conj = Vec::new();
        flatten_and(branch, &mut conj);
        if conj.len() != 1 {
            return None;
        }
        let preds = storage
            .predicate_pushdown()
            .analyze_predicate(branch, schema, parameters);
        if preds.len() != 1 {
            return None;
        }
        let pred = preds.into_iter().next()?;
        match common_col {
            None => common_col = Some(pred.column_index),
            Some(c) if c != pred.column_index => return None,
            _ => {}
        }
        analyzed.push(pred);
    }
    Some(analyzed)
}

/// True when `spec` enforces *all* conjuncts on its indexed `NOT NULL` integer column
/// and every conjunct in the predicate was analyzed (so skipping post-filter is exact
/// once all residual conjuncts are also exact).
pub(super) fn spec_covers_all_col_conjuncts_exact(
    schema: &Schema,
    spec: &IndexRangeSpec,
    total_conjuncts: usize,
    analyzed: &[AnalyzedPredicate],
) -> bool {
    use crate::storage::predicate_pushdown::PredicateOp;
    if analyzed.len() != total_conjuncts {
        return false;
    }
    let Some(col) = schema.get_column(&spec.column_name) else {
        return false;
    };
    if (col.nullable && !col.primary_key) || !matches!(col.data_type, DataType::Int2 | DataType::Int4 | DataType::Int8)
    {
        return false;
    }
    analyzed
        .iter()
        .filter(|p| {
            schema
                .columns
                .get(p.column_index)
                .is_some_and(|c| c.name == spec.column_name)
        })
        .all(|p| {
            matches!(
                p.op,
                PredicateOp::Gt | PredicateOp::GtEq | PredicateOp::Lt | PredicateOp::LtEq | PredicateOp::Between
            )
        })
}

fn range_column_ref<'a>(schema: &'a Schema, expr: &LogicalExpr) -> Option<&'a crate::Column> {
    let LogicalExpr::Column { table, name } = expr else {
        return None;
    };
    let idx = schema
        .get_qualified_column_index(table.as_deref(), name)
        .or_else(|| schema.get_column_index(name))?;
    schema.columns.get(idx)
}

#[derive(Default)]
struct RawColumnBounds {
    /// `(bound value, inclusive)`
    lowers: Vec<(Value, bool)>,
    uppers: Vec<(Value, bool)>,
}

/// Analyze an (already materialized) predicate for range constraints on a
/// single-column-indexed, range-scannable column. Returns the spec with
/// encoded + tightened bounds, or `None` when no conjunct qualifies (mixed /
/// uncoercible bound types simply fall back to the normal scan path).
#[allow(clippy::redundant_pub_crate)]
pub(crate) fn indexed_range_lookup(
    storage: &crate::storage::StorageEngine,
    table_name: &str,
    schema: &Schema,
    predicate: &LogicalExpr,
    parameters: &[Value],
) -> Option<IndexRangeSpec> {
    use crate::sql::BinaryOperator;

    let mut conjuncts = Vec::new();
    flatten_and(predicate, &mut conjuncts);

    let mut by_column: std::collections::HashMap<String, RawColumnBounds> = std::collections::HashMap::new();
    for conjunct in &conjuncts {
        match conjunct {
            LogicalExpr::BinaryExpr { left, op, right } => {
                let (column, value_expr, op) = if let Some(col) = range_column_ref(schema, left) {
                    (col, right.as_ref(), *op)
                } else if let Some(col) = range_column_ref(schema, right) {
                    // `bound < col` ≡ `col > bound`: flip the comparison.
                    let flipped = match op {
                        BinaryOperator::Lt => BinaryOperator::Gt,
                        BinaryOperator::LtEq => BinaryOperator::GtEq,
                        BinaryOperator::Gt => BinaryOperator::Lt,
                        BinaryOperator::GtEq => BinaryOperator::LtEq,
                        other => *other,
                    };
                    (col, left.as_ref(), flipped)
                } else {
                    continue;
                };
                let Some(raw) = lookup_bound_value(value_expr, parameters) else {
                    continue;
                };
                if matches!(raw, Value::Null) {
                    continue;
                }
                let bounds = by_column.entry(column.name.clone()).or_default();
                match op {
                    BinaryOperator::Gt => bounds.lowers.push((raw, false)),
                    BinaryOperator::GtEq => bounds.lowers.push((raw, true)),
                    BinaryOperator::Lt => bounds.uppers.push((raw, false)),
                    BinaryOperator::LtEq => bounds.uppers.push((raw, true)),
                    _ => {}
                }
            }
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                let Some(column) = range_column_ref(schema, expr) else {
                    continue;
                };
                let (Some(low), Some(high)) = (
                    lookup_bound_value(low, parameters),
                    lookup_bound_value(high, parameters),
                ) else {
                    continue;
                };
                if matches!(low, Value::Null) || matches!(high, Value::Null) {
                    continue;
                }
                let bounds = by_column.entry(column.name.clone()).or_default();
                bounds.lowers.push((low, true));
                bounds.uppers.push((high, true));
            }
            _ => {}
        }
    }
    if by_column.is_empty() {
        return None;
    }

    // Choose the first qualifying column in schema order (deterministic).
    for column in &schema.columns {
        let Some(raw_bounds) = by_column.get(&column.name) else {
            continue;
        };
        if !range_scannable_type(&column.data_type) {
            continue;
        }
        let Some(index_name) = storage.art_indexes().find_column_index(table_name, &column.name) else {
            continue;
        };

        // Coerce every bound to the column type; any failure (mixed types
        // the evaluator may still accept or reject) disqualifies the column
        // and falls back to the normal scan path.
        let mut encoded_lowers: Vec<(Vec<u8>, bool, String)> = Vec::new();
        let mut encoded_uppers: Vec<(Vec<u8>, bool, String)> = Vec::new();
        let mut ok = true;
        for (raw, inclusive) in &raw_bounds.lowers {
            match super::coerce_literal_to_column_type(raw.clone(), &column.data_type) {
                Some(v) if !matches!(v, Value::Null) => {
                    let key = crate::storage::ArtIndexManager::encode_key_from_values(std::iter::once(&v));
                    encoded_lowers.push((key, *inclusive, format!("{v}")));
                }
                _ => {
                    ok = false;
                    break;
                }
            }
        }
        if ok {
            for (raw, inclusive) in &raw_bounds.uppers {
                match super::coerce_literal_to_column_type(raw.clone(), &column.data_type) {
                    Some(v) if !matches!(v, Value::Null) => {
                        let key = crate::storage::ArtIndexManager::encode_key_from_values(std::iter::once(&v));
                        encoded_uppers.push((key, *inclusive, format!("{v}")));
                    }
                    _ => {
                        ok = false;
                        break;
                    }
                }
            }
        }
        if !ok || (encoded_lowers.is_empty() && encoded_uppers.is_empty()) {
            continue;
        }

        // Tighten: max lower / min upper (exclusive beats inclusive on ties).
        // Encoded byte order == value order for range-scannable types, so the
        // comparison happens on the encoded form.
        let lower = encoded_lowers
            .into_iter()
            .max_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)))
            .map(|(key, inclusive, text)| (key, inclusive, text));
        let upper = encoded_uppers
            .into_iter()
            .min_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)))
            .map(|(key, inclusive, text)| (key, inclusive, text));

        let mut parts = Vec::new();
        if let Some((_, inclusive, text)) = &lower {
            parts.push(format!(
                "{} {} {}",
                column.name,
                if *inclusive { ">=" } else { ">" },
                text
            ));
        }
        if let Some((_, inclusive, text)) = &upper {
            parts.push(format!(
                "{} {} {}",
                column.name,
                if *inclusive { "<=" } else { "<" },
                text
            ));
        }
        let display = parts.join(" AND ");

        // Fixed-width types: synthesize an unbounded-side lower bound at the
        // type minimum so the 1-byte NULL key (0x00) is never visited.
        let lower = lower.map(|(key, inclusive, _)| (key, inclusive)).or_else(|| {
            if matches!(column.data_type, DataType::Numeric) {
                return Some((vec![0x01], true));
            }
            let width = match column.data_type {
                DataType::Int2 => Some(2),
                DataType::Int4 => Some(4),
                DataType::Int8 | DataType::Float8 => Some(8),
                DataType::Float4 => Some(4),
                _ => None,
            };
            width.map(|w| (vec![0u8; w], true))
        });
        let upper = upper.map(|(key, inclusive, _)| (key, inclusive));

        return Some(IndexRangeSpec {
            index_name,
            column_name: column.name.clone(),
            lower,
            upper,
            display,
        });
    }
    None
}

/// True when the entire `predicate` consists solely of `>` / `>=` / `<` / `<=` / `BETWEEN`
/// comparisons against `column_name` with non-null constant/parameter bounds (so an index
/// range scan on `column_name` enforces every conjunct without residual re-evaluation).
pub(super) fn range_predicate_is_exact_for_column(
    schema: &Schema,
    column_name: &str,
    predicate: &LogicalExpr,
    parameters: &[Value],
) -> bool {
    use crate::sql::BinaryOperator;

    let mut conjuncts = Vec::new();
    flatten_and(predicate, &mut conjuncts);
    if conjuncts.is_empty() {
        return false;
    }
    for conjunct in conjuncts {
        match conjunct {
            LogicalExpr::BinaryExpr { left, op, right } => {
                if !matches!(
                    op,
                    BinaryOperator::Gt | BinaryOperator::GtEq | BinaryOperator::Lt | BinaryOperator::LtEq
                ) {
                    return false;
                }
                let matched_col = if let Some(c) = range_column_ref(schema, left) {
                    lookup_bound_value(right, parameters)
                        .is_some_and(|v| !matches!(v, Value::Null) && c.name == column_name)
                } else if let Some(c) = range_column_ref(schema, right) {
                    lookup_bound_value(left, parameters)
                        .is_some_and(|v| !matches!(v, Value::Null) && c.name == column_name)
                } else {
                    false
                };
                if !matched_col {
                    return false;
                }
            }
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                let matched_col = range_column_ref(schema, expr).is_some_and(|c| c.name == column_name)
                    && lookup_bound_value(low, parameters).is_some_and(|v| !matches!(v, Value::Null))
                    && lookup_bound_value(high, parameters).is_some_and(|v| !matches!(v, Value::Null));
                if !matched_col {
                    return false;
                }
            }
            _ => return false,
        }
    }
    true
}

/// Range lookup accepted ONLY when the entire `predicate` consists solely of
/// comparisons / `BETWEEN` on the single chosen `NOT NULL` indexed column (no
/// residual conjuncts left un-checked) and the index covers every row in the table.
pub(crate) fn exact_indexed_range_for_topk(
    storage: &crate::storage::StorageEngine,
    table_name: &str,
    schema: &Schema,
    predicate: &LogicalExpr,
    parameters: &[Value],
) -> Result<Option<IndexRangeSpec>> {
    let Some(spec) = indexed_range_lookup(storage, table_name, schema, predicate, parameters) else {
        return Ok(None);
    };
    let Some(col) = schema.get_column(&spec.column_name) else {
        return Ok(None);
    };
    if col.nullable && !col.primary_key {
        return Ok(None);
    }
    if !range_predicate_is_exact_for_column(schema, &spec.column_name, predicate, parameters) {
        return Ok(None);
    }

    let art = storage.art_indexes();
    let Some(entry_count) = art.index_entry_count(&spec.index_name) else {
        return Ok(None);
    };
    let table_rows = match (!storage.is_branch_active()
        && !storage.has_uncommitted_writes_for_table(table_name)
        && storage.cardinality_read_epoch(table_name).is_some())
    .then(|| art.pk_index_len(table_name))
    .flatten()
    {
        Some(n) => n as u64,
        None => storage.count_table_rows(table_name)? as u64,
    };
    if entry_count != table_rows {
        return Ok(None);
    }
    Ok(Some(spec))
}

/// Execute a `Filter`/`FilteredScan` predicate over a base table as an index
/// range scan when one qualifies. Candidate rows are fetched by row id in
/// index (== value) order, then the FULL predicate is re-applied — so NULL
/// handling, residual conjuncts, and exact bound semantics are byte-for-byte
/// identical to the scan path the planner would have used.
pub(super) fn try_index_range_scan_for_scan(
    executor: &Executor,
    input: &LogicalPlan,
    predicate: &LogicalExpr,
) -> Result<Option<Box<dyn PhysicalOperator>>> {
    try_index_range_scan_for_scan_with_output_cols(executor, input, predicate, None)
}

pub(super) fn try_index_range_scan_for_scan_with_output_cols(
    executor: &Executor,
    input: &LogicalPlan,
    predicate: &LogicalExpr,
    output_cols: Option<&[usize]>,
) -> Result<Option<Box<dyn PhysicalOperator>>> {
    if index_range_fast_path_disabled() {
        return Ok(None);
    }
    let storage = match executor.storage() {
        Some(storage) => storage,
        None => return Ok(None),
    };
    let LogicalPlan::Scan {
        table_name,
        alias,
        schema,
        projection,
        as_of,
    } = input
    else {
        return Ok(None);
    };
    let as_of_setup = prepare_as_of_probe_setup(storage, executor, table_name, schema.columns.len(), as_of.as_ref())?;
    if matches!(as_of_setup, Some(AsOfProbeSetup::Fallback)) {
        return Ok(None);
    }

    // Detect a qualifying range FIRST: pure in-memory predicate analysis, so
    // queries whose WHERE carries no indexed range bound pay (almost)
    // nothing here. The catalog/MV/transaction gates below involve storage
    // reads and only run once a range was actually found. Detection needs no
    // subquery materialization — only literals, parameters, and casts
    // qualify as bounds.
    let Some(spec) = indexed_range_lookup(storage, table_name, schema.as_ref(), predicate, executor.parameters())
    else {
        return Ok(None);
    };

    if storage.is_branch_active() {
        return Ok(None);
    }
    let slow_txn = as_of_setup.is_none() && executor.txn_forces_slow_reads_for_table(table_name);
    if slow_txn && !executor.txn_supports_index_probe() {
        return Ok(None);
    }
    if executor.get_cte(table_name).is_some()
        || storage.cached_table_kind(table_name)? != crate::storage::TableKind::Table
    {
        return Ok(None);
    }
    if as_of_setup.is_none() {
        let live_schema = storage.catalog().get_table_schema(table_name)?;
        refuse_plan_of_another_layout(storage, table_name, table_name, schema.as_ref(), &live_schema)?;
    }

    let source_name = alias.as_ref().unwrap_or(table_name);
    let (materialized_predicate, actual_schema) =
        materialize_scan_predicate(executor, predicate, schema.as_ref(), source_name, table_name)?;

    let clean_autocommit = as_of_setup.is_none() && !slow_txn && executor.transaction().is_none();
    let before_stamp = clean_autocommit
        .then(|| crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(storage, table_name))
        .flatten();
    let unchanged_before = match &as_of_setup {
        Some(AsOfProbeSetup::Ready { snapshot_ts, .. }) => storage.table_unchanged_since(table_name, *snapshot_ts),
        _ => false,
    };

    let Some(mut row_ids) = guarded_range_row_ids(storage, &spec) else {
        return Ok(None);
    };

    // Fetch candidates in ROW-ID order, not index-key order: storage data
    // keys are row-id ordered, so sorted access turns random block reads
    // into near-sequential ones and stops LRU row-cache thrash on large
    // ranges. This path carries no ordering contract — the full predicate is
    // re-applied below, and any ORDER BY is a separate plan node above this
    // scan (the ordered top-k fast path does its own bounded iteration).
    row_ids.sort_unstable();

    let mut used_smfi_stamp: Option<(u64, u64)> = None;
    let mut skip_post_filter = false;
    if clean_autocommit
        && !storage.has_uncommitted_writes_for_table(table_name)
        && !Executor::expr_contains_subquery(&materialized_predicate)
    {
        let mut conjuncts = Vec::new();
        flatten_and(&materialized_predicate, &mut conjuncts);
        let analyzed = storage.predicate_pushdown().analyze_predicate(
            &materialized_predicate,
            schema.as_ref(),
            executor.parameters(),
        );
        let residual_preds: Vec<AnalyzedPredicate> = analyzed
            .iter()
            .filter(|p| {
                schema
                    .columns
                    .get(p.column_index)
                    .is_some_and(|c| c.name != spec.column_name)
            })
            .cloned()
            .collect();
        if !residual_preds.is_empty() {
            storage.implicit_smfi().observe_and_maybe_prepare_scan(
                storage,
                table_name,
                schema.as_ref(),
                &residual_preds,
            );
            if analyzed.len() == conjuncts.len() {
                if let Some((smfi_stamp, pruned_ids, residual_exact)) = storage
                    .implicit_smfi()
                    .try_prune_sorted_candidates(storage, table_name, schema.as_ref(), &residual_preds, &row_ids)
                {
                    if before_stamp == Some(smfi_stamp) {
                        row_ids = pruned_ids;
                        used_smfi_stamp = Some(smfi_stamp);
                        skip_post_filter = residual_exact
                            && spec_covers_all_col_conjuncts_exact(schema.as_ref(), &spec, conjuncts.len(), &analyzed);
                    }
                }
            }
        }
    }

    // Adaptive cold-storage abort: point gets are µs-scale when rows sit in
    // the row cache / memtable but can be ms-scale per get on cold blocks
    // (R4.1 keyspace reality: zero bloom selectivity, one shared CF). For
    // large fetch sets, give the fetch a time budget comparable to one
    // sequential scan; if it blows the budget, hand the query back to the
    // scan path (`Ok(None)`), whose cost is bounded by table size. Small
    // fetch sets never abort — their worst case is already bounded. EXPLAIN
    // shows the planned index path; this abort is a runtime fallback only.
    const ABORT_MIN_ROWS: usize = 256;
    const ABORT_BUDGET: std::time::Duration = std::time::Duration::from_millis(100);
    let fetch_started = std::time::Instant::now();

    let tuples = if let Some(AsOfProbeSetup::Ready {
        snapshot_ts,
        _gc_pin: _,
        reader,
    }) = as_of_setup
    {
        if storage.has_uncommitted_index_removals_for_table(table_name) {
            return Ok(None);
        }
        if !(unchanged_before && storage.table_unchanged_since(table_name, snapshot_ts)) {
            let Some(modified) = storage.snapshot_manager().rows_modified_after(table_name, snapshot_ts, 1024)?
            else {
                return Ok(None);
            };
            row_ids.extend(modified);
            row_ids.sort_unstable();
            row_ids.dedup();
        }
        let mut out = Vec::with_capacity(row_ids.len());
        for (i, row_id) in row_ids.iter().enumerate() {
            if row_ids.len() >= ABORT_MIN_ROWS && i & 0x3F == 0x3F && fetch_started.elapsed() > ABORT_BUDGET {
                return Ok(None);
            }
            if let Some(tuple) = storage.read_row_version_with_reader(&reader, *row_id)? {
                out.push(tuple);
            }
        }
        out
    } else if slow_txn {
        let Some(probed) = probe_slow_txn_rows(storage, executor, table_name, schema.as_ref(), &row_ids)? else {
            return Ok(None);
        };
        probed
    } else if row_ids.is_empty() {
        Vec::new()
    } else {
        let batch_cols: Option<Vec<usize>> = if projection.is_none() {
            if skip_post_filter {
                output_cols
                    .map(|c| c.to_vec())
                    .or_else(|| match executor.scan_decode_hint_for(table_name) {
                        Some(ScanDecodeHint::Columns(c)) => Some(c.clone()),
                        Some(ScanDecodeHint::Prefix(p)) => Some((0..*p).collect()),
                        None => None,
                    })
                    .filter(|c| !c.is_empty() && c.len() < schema.columns.len())
            } else if let Some(out_c) = output_cols {
                let mut merged = out_c.to_vec();
                if super::collect_simple_expr_cols(&materialized_predicate, schema.as_ref(), &mut merged) {
                    merged.sort_unstable();
                    merged.dedup();
                    (merged.len() < schema.columns.len()).then_some(merged)
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        if let Some(cols) = batch_cols.as_deref() {
            storage
                .get_rows_by_ids_projected_batch(table_name, &row_ids, schema.as_ref(), Some(cols), None)?
                .into_iter()
                .flatten()
                .collect()
        } else {
            let mut tuples = Vec::with_capacity(row_ids.len());
            let decode_hint = executor.scan_decode_hint_for(table_name);
            for (i, row_id) in row_ids.iter().enumerate() {
                if row_ids.len() >= ABORT_MIN_ROWS && i & 0x3F == 0x3F && fetch_started.elapsed() > ABORT_BUDGET {
                    tracing::debug!(
                        "index range scan aborted after {} of {} fetches in {:?} (cold storage); \
                         falling back to sequential scan for '{}' on {} ({})",
                        i + 1,
                        row_ids.len(),
                        fetch_started.elapsed(),
                        spec.index_name,
                        table_name,
                        spec.display,
                    );
                    return Ok(None);
                }
                if let Some(tuple) =
                    fetch_row_with_decode_hint(storage, table_name, *row_id, schema.as_ref(), decode_hint)?
                {
                    tuples.push(tuple);
                }
            }
            tuples
        }
    };

    if let Some(stamp) = used_smfi_stamp {
        if crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(storage, table_name) != Some(stamp) {
            return Ok(None);
        }
    }

    let actual_schema =
        actual_schema.unwrap_or_else(|| Arc::new(schema_with_source(schema.as_ref(), source_name, table_name)));
    let tuples = if skip_post_filter || tuples.is_empty() {
        tuples
    } else {
        filter_scan_candidates(executor, tuples, actual_schema.clone(), &materialized_predicate)?
    };
    if as_of.is_none() {
        if let Some(txn) = executor.transaction() {
            if let Some(ser) = txn.serializable_txn() {
                let matched: Option<Vec<u64>> =
                    (tuples.len() <= 256).then(|| tuples.iter().filter_map(|t| t.row_id).collect());
                ser.record_filter(
                    crate::storage::table_locks::MAIN_LEVEL,
                    table_name,
                    schema.as_ref(),
                    Some(&materialized_predicate),
                    executor.parameters(),
                    matched.as_deref(),
                    false,
                );
            }
        }
    }

    tracing::debug!(
        "index range scan: '{}' on {}.{} ({}) served {} rows",
        spec.index_name,
        table_name,
        spec.column_name,
        spec.display,
        tuples.len(),
    );

    Ok(Some(Box::new(
        ScanOperator::new(
            table_name.clone(),
            actual_schema,
            projection.clone(),
            tuples,
            executor.parameters().to_vec(),
        )
        .with_timeout(executor.timeout_ctx()),
    )))
}

/// Implicit SMFI 2.0 scan acceleration for `Filter(Scan)` plans (notably
/// parameterized `WHERE unindexed_col = $1` / `IN (...)` / range predicates
/// that remain `Filter(Scan)` after optimizer passes).
///
/// Preserves exact SQL semantics:
/// - Only active on clean autocommit reads of real base tables (no active
///   branch, transaction, CTE, MV, correlated subquery, or uncommitted table write).
/// - Requires every `AND` conjunct (or single-column `OR` disjunction) in the
///   predicate to resolve cleanly and pass strict column-type compatibility so
///   invalid casts (`int_col = 'abc'`) and missing `$n` parameters always reach `Evaluator`.
/// - Re-verifies `(schema_generation, table_epoch)` after fetching candidate
///   `RowId`s and re-runs `filter_scan_candidates` unless SMFI proved all predicates exact.
/// Accelerate JSONB (`@>`, `?`, `?|`, `?&`) and FTS (`@@`) scans via
/// `GinIndexManager` when a clean GIN index covers the predicate.
pub(super) fn try_gin_index_for_scan(
    executor: &Executor,
    input: &LogicalPlan,
    predicate: &LogicalExpr,
) -> Result<Option<Box<dyn PhysicalOperator>>> {
    let Some(storage) = executor.storage() else {
        return Ok(None);
    };
    let LogicalPlan::Scan {
        table_name,
        alias,
        schema,
        projection,
        as_of,
    } = input
    else {
        return Ok(None);
    };
    if as_of.is_some()
        || storage.is_branch_active()
        || executor.transaction().is_some()
        || storage.has_uncommitted_writes_for_table(table_name)
        || executor.get_cte(table_name).is_some()
        || !storage.gin_indexes().has_table_indexes(table_name)
        || storage.cached_table_kind(table_name)? != crate::storage::TableKind::Table
    {
        return Ok(None);
    }

    let live_schema = storage.catalog().get_table_schema(table_name)?;
    refuse_plan_of_another_layout(storage, table_name, table_name, schema.as_ref(), &live_schema)?;

    let source_name = alias.as_ref().unwrap_or(table_name);
    let (materialized_predicate, actual_schema) =
        materialize_scan_predicate(executor, predicate, &live_schema, source_name, table_name)?;
    if Executor::expr_contains_subquery(&materialized_predicate) {
        return Ok(None);
    }

    let Some(cands) = storage.gin_indexes().candidate_row_ids_for_predicate(
        table_name,
        &materialized_predicate,
        &live_schema,
        executor.parameters(),
    ) else {
        return Ok(None);
    };

    let decode_hint = executor.scan_decode_hint_for(table_name);
    let mut rows = Vec::with_capacity(cands.len());
    for rid in cands {
        if let Some(tuple) = fetch_row_with_decode_hint(storage, table_name, rid, &live_schema, decode_hint)? {
            rows.push(tuple);
        }
    }

    let actual_schema =
        actual_schema.unwrap_or_else(|| Arc::new(schema_with_source(&live_schema, source_name, table_name)));
    let tuples = if rows.is_empty() {
        rows
    } else {
        filter_scan_candidates(executor, rows, actual_schema.clone(), &materialized_predicate)?
    };

    Ok(Some(Box::new(
        ScanOperator::new(
            table_name.clone(),
            actual_schema,
            projection.clone(),
            tuples,
            executor.parameters().to_vec(),
        )
        .with_timeout(executor.timeout_ctx()),
    )))
}

pub(super) fn try_smfi_for_filter_scan(
    executor: &Executor,
    input: &LogicalPlan,
    predicate: &LogicalExpr,
) -> Result<Option<Box<dyn PhysicalOperator>>> {
    try_smfi_for_filter_scan_with_limit(executor, input, predicate, None, None)
}

pub(super) fn try_smfi_for_filter_scan_with_limit(
    executor: &Executor,
    input: &LogicalPlan,
    predicate: &LogicalExpr,
    max_rows: Option<usize>,
    output_cols: Option<&[usize]>,
) -> Result<Option<Box<dyn PhysicalOperator>>> {
    let Some(storage) = executor.storage() else {
        return Ok(None);
    };
    let LogicalPlan::Scan {
        table_name,
        alias,
        schema,
        projection,
        as_of,
    } = input
    else {
        return Ok(None);
    };
    if as_of.is_some()
        || storage.is_branch_active()
        || executor.transaction().is_some()
        || storage.has_uncommitted_writes_for_table(table_name)
        || executor.get_cte(table_name).is_some()
        || storage.cached_table_kind(table_name)? != crate::storage::TableKind::Table
    {
        return Ok(None);
    }

    let live_schema = storage.catalog().get_table_schema(table_name)?;
    refuse_plan_of_another_layout(storage, table_name, table_name, schema.as_ref(), &live_schema)?;

    let source_name = alias.as_ref().unwrap_or(table_name);
    let (materialized_predicate, actual_schema) =
        materialize_scan_predicate(executor, predicate, &live_schema, source_name, table_name)?;
    if Executor::expr_contains_subquery(&materialized_predicate) {
        return Ok(None);
    }

    let mut conjuncts = Vec::new();
    flatten_and(&materialized_predicate, &mut conjuncts);
    if conjuncts.is_empty() {
        return Ok(None);
    }
    let analyzed =
        storage
            .predicate_pushdown()
            .analyze_predicate(&materialized_predicate, &live_schema, executor.parameters());

    let (smfi_stamp, smfi_plan, all_exact, known_const_col) = if !analyzed.is_empty()
        && analyzed.len() == conjuncts.len()
    {
        storage
            .implicit_smfi()
            .observe_and_maybe_prepare_scan(storage, table_name, &live_schema, &analyzed);
        let Some(planned) =
            storage
                .implicit_smfi()
                .try_plan_scan_limited(storage, table_name, &live_schema, &analyzed, max_rows)
        else {
            return Ok(None);
        };
        let const_col = if planned.2 {
            analyzed.iter().find_map(|p| {
                if p.op != crate::storage::predicate_pushdown::PredicateOp::Eq || matches!(p.value, Value::Null) {
                    return None;
                }
                let col = live_schema.columns.get(p.column_index)?;
                if !matches!(
                    col.data_type,
                    DataType::Int2
                        | DataType::Int4
                        | DataType::Int8
                        | DataType::Boolean
                        | DataType::Text
                        | DataType::Varchar(_)
                ) {
                    return None;
                }
                super::coerce_literal_to_column_type(p.value.clone(), &col.data_type)
                    .filter(|v| !matches!(v, Value::Null))
                    .map(|v| (p.column_index, v))
            })
        } else {
            None
        };
        (planned.0, planned.1, planned.2, const_col)
    } else if let Some(or_preds) =
        flatten_or_for_smfi(storage, &materialized_predicate, &live_schema, executor.parameters())
    {
        storage
            .implicit_smfi()
            .observe_and_maybe_prepare_scan(storage, table_name, &live_schema, &or_preds);
        let Some((stamp, plan)) =
            storage
                .implicit_smfi()
                .try_plan_or_scan_limited(storage, table_name, &live_schema, &or_preds, max_rows)
        else {
            return Ok(None);
        };
        (stamp, plan, true, None)
    } else {
        return Ok(None);
    };

    let tuples = match smfi_plan {
        crate::storage::implicit_smfi::SmfiScanPlan::Empty => {
            if crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(storage, table_name)
                != Some(smfi_stamp)
            {
                return Ok(None);
            }
            Vec::new()
        }
        crate::storage::implicit_smfi::SmfiScanPlan::CandidateRowIds(cands) => {
            if !(max_rows.is_some() && all_exact) {
                let approx_total = storage.art_indexes().pk_index_len(table_name).unwrap_or(usize::MAX);
                if cands.len() > 1_024 && cands.len().saturating_mul(2) > approx_total {
                    return Ok(None);
                }
            }
            let fetched: Vec<Tuple> = if all_exact
                && projection.is_none()
                && output_cols.is_some_and(|cols| !cols.is_empty() && cols.len() < live_schema.columns.len())
            {
                storage
                    .get_rows_by_ids_projected_batch_with_const(
                        table_name,
                        &cands,
                        &live_schema,
                        output_cols,
                        None,
                        known_const_col,
                    )?
                    .into_iter()
                    .flatten()
                    .collect()
            } else {
                const ABORT_MIN_ROWS: usize = 256;
                const ABORT_BUDGET: std::time::Duration = std::time::Duration::from_millis(100);
                let fetch_started = std::time::Instant::now();
                let decode_hint = executor.scan_decode_hint_for(table_name);
                let mut rows = Vec::with_capacity(cands.len());
                for (i, rid) in cands.iter().enumerate() {
                    if cands.len() >= ABORT_MIN_ROWS && i & 0x3F == 0x3F && fetch_started.elapsed() > ABORT_BUDGET {
                        return Ok(None);
                    }
                    if let Some(tuple) =
                        fetch_row_with_decode_hint(storage, table_name, *rid, &live_schema, decode_hint)?
                    {
                        rows.push(tuple);
                    }
                }
                rows
            };
            if crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(storage, table_name)
                != Some(smfi_stamp)
            {
                return Ok(None);
            }
            fetched
        }
    };

    let actual_schema =
        actual_schema.unwrap_or_else(|| Arc::new(schema_with_source(&live_schema, source_name, table_name)));
    let tuples = if all_exact || tuples.is_empty() {
        tuples
    } else {
        filter_scan_candidates(executor, tuples, actual_schema.clone(), &materialized_predicate)?
    };

    Ok(Some(Box::new(
        ScanOperator::new(
            table_name.clone(),
            actual_schema,
            projection.clone(),
            tuples,
            executor.parameters().to_vec(),
        )
        .with_timeout(executor.timeout_ctx()),
    )))
}

/// Run the bounded index scan for `spec` with the selectivity guard applied:
/// point-fetching more than 25% of the table loses to one sequential scan, so
/// dense integer primary keys reject in O(1) via `DenseIntStats::count_range`
/// and other indexes cap the walk at `total/4 + 1` entries (`None` = "use the
/// normal scan path"). Returning only `RowId`s avoids cloning `Vec<u8>` keys.
pub(super) fn guarded_range_row_ids(
    storage: &crate::storage::StorageEngine,
    spec: &IndexRangeSpec,
) -> Option<Vec<crate::storage::RowId>> {
    storage.art_indexes().index_guarded_range_row_ids(
        &spec.index_name,
        spec.lower.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
        spec.upper.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
    )
}

/// Pair-returning sibling of [`guarded_range_row_ids`] for callers (such as
/// EXPLAIN) that share the same O(1) dense-int / 25% selectivity guard.
pub(super) fn guarded_range_pairs(
    storage: &crate::storage::StorageEngine,
    spec: &IndexRangeSpec,
) -> Option<Vec<(Vec<u8>, crate::storage::RowId)>> {
    storage.art_indexes().index_guarded_range_pairs(
        &spec.index_name,
        spec.lower.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
        spec.upper.as_ref().map(|(key, inclusive)| (key.as_slice(), *inclusive)),
    )
}

/// `pub(crate)` for `EmbeddedDatabase::plan_is_bounded_point_read` (sprinter
/// ccebc95977f1), which must resolve a point probe exactly as this executor
/// does to know it stays one probe.
pub(crate) fn indexed_equality_lookup(
    storage: &crate::storage::StorageEngine,
    table_name: &str,
    schema: &Schema,
    predicate: &LogicalExpr,
    parameters: &[Value],
) -> Option<(String, Value)> {
    use crate::sql::BinaryOperator;

    match predicate {
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::And,
            right,
        } => indexed_equality_lookup(storage, table_name, schema, left, parameters)
            .or_else(|| indexed_equality_lookup(storage, table_name, schema, right, parameters)),
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::Eq,
            right,
        } => equality_lookup_from_sides(storage, table_name, schema, left, right, parameters)
            .or_else(|| equality_lookup_from_sides(storage, table_name, schema, right, left, parameters)),
        _ => None,
    }
}

fn equality_lookup_from_sides(
    storage: &crate::storage::StorageEngine,
    table_name: &str,
    schema: &Schema,
    column_expr: &LogicalExpr,
    value_expr: &LogicalExpr,
    parameters: &[Value],
) -> Option<(String, Value)> {
    let LogicalExpr::Column { table, name } = column_expr else {
        return None;
    };
    let column_idx = schema
        .get_qualified_column_index(table.as_deref(), name)
        .or_else(|| schema.get_column_index(name))?;
    let column = schema.columns.get(column_idx)?;
    let index_name = storage.art_indexes().find_column_index(table_name, &column.name)?;
    let raw_value = lookup_bound_value(value_expr, parameters)?;
    // `None` = this literal has no valid encoding for this column, so any probe
    // key built from it is a guaranteed miss. Declining here makes
    // `indexed_equality_lookup` return `None`, and `try_index_lookup_for_scan`
    // then returns `Ok(None)` so an ordinary filtered scan is planned. It must
    // never be turned into an empty row set — see the doc block on
    // `coerce_literal_to_column_type`.
    let lookup_value = super::coerce_literal_to_column_type(raw_value, &column.data_type)?;
    Some((index_name, lookup_value))
}

fn lookup_bound_value(expr: &LogicalExpr, parameters: &[Value]) -> Option<Value> {
    use crate::sql::BinaryOperator;

    match expr {
        LogicalExpr::Literal(value) => Some(value.clone()),
        LogicalExpr::Parameter { index } if *index > 0 => parameters.get(index - 1).cloned(),
        LogicalExpr::Cast { expr, .. } => lookup_bound_value(expr, parameters),
        LogicalExpr::BinaryExpr { left, op, right }
            if matches!(
                op,
                BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Multiply
            ) =>
        {
            let lv = lookup_bound_value(left, parameters)?;
            let rv = lookup_bound_value(right, parameters)?;
            match (&lv, &rv) {
                (Value::Int2(_) | Value::Int4(_), Value::Int2(_) | Value::Int4(_)) => {
                    let a = match lv {
                        Value::Int2(v) => i32::from(v),
                        Value::Int4(v) => v,
                        _ => return None,
                    };
                    let b = match rv {
                        Value::Int2(v) => i32::from(v),
                        Value::Int4(v) => v,
                        _ => return None,
                    };
                    let res = match op {
                        BinaryOperator::Plus => a.checked_add(b)?,
                        BinaryOperator::Minus => a.checked_sub(b)?,
                        BinaryOperator::Multiply => a.checked_mul(b)?,
                        _ => return None,
                    };
                    Some(Value::Int4(res))
                }
                (
                    Value::Int2(_) | Value::Int4(_) | Value::Int8(_),
                    Value::Int2(_) | Value::Int4(_) | Value::Int8(_),
                ) => {
                    let a = match lv {
                        Value::Int2(v) => i64::from(v),
                        Value::Int4(v) => i64::from(v),
                        Value::Int8(v) => v,
                        _ => return None,
                    };
                    let b = match rv {
                        Value::Int2(v) => i64::from(v),
                        Value::Int4(v) => i64::from(v),
                        Value::Int8(v) => v,
                        _ => return None,
                    };
                    let res = match op {
                        BinaryOperator::Plus => a.checked_add(b)?,
                        BinaryOperator::Minus => a.checked_sub(b)?,
                        BinaryOperator::Multiply => a.checked_mul(b)?,
                        _ => return None,
                    };
                    Some(Value::Int8(res))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

pub(super) fn fetch_row_with_decode_hint(
    storage: &crate::storage::StorageEngine,
    table_name: &str,
    row_id: u64,
    schema: &Schema,
    hint: Option<&ScanDecodeHint>,
) -> Result<Option<Tuple>> {
    match hint {
        Some(ScanDecodeHint::Prefix(prefix_len)) => {
            storage.get_row_by_id_projected(table_name, row_id, schema, Some(*prefix_len), None)
        }
        Some(ScanDecodeHint::Columns(cols)) => {
            storage.get_row_by_id_projected(table_name, row_id, schema, None, Some(cols))
        }
        None => storage.get_row_by_id(table_name, row_id, schema),
    }
}

fn branch_column_is_indexed(storage: &crate::storage::StorageEngine, table_name: &str, column: &crate::Column) -> bool {
    column.primary_key
        || column.unique
        || storage
            .art_indexes()
            .find_column_index(table_name, &column.name)
            .is_some()
}

fn branch_equality_lookup(
    storage: &crate::storage::StorageEngine,
    table_name: &str,
    schema: &Schema,
    predicate: &LogicalExpr,
    parameters: &[Value],
) -> Option<(String, Value)> {
    use crate::sql::BinaryOperator;
    match predicate {
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::And,
            right,
        } => branch_equality_lookup(storage, table_name, schema, left, parameters)
            .or_else(|| branch_equality_lookup(storage, table_name, schema, right, parameters)),
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::Eq,
            right,
        } => branch_eq_sides(storage, table_name, schema, left, right, parameters)
            .or_else(|| branch_eq_sides(storage, table_name, schema, right, left, parameters)),
        _ => None,
    }
}

fn branch_eq_sides(
    storage: &crate::storage::StorageEngine,
    table_name: &str,
    schema: &Schema,
    column_expr: &LogicalExpr,
    value_expr: &LogicalExpr,
    parameters: &[Value],
) -> Option<(String, Value)> {
    let LogicalExpr::Column { table, name } = column_expr else {
        return None;
    };
    let column_idx = schema
        .get_qualified_column_index(table.as_deref(), name)
        .or_else(|| schema.get_column_index(name))?;
    let column = schema.columns.get(column_idx)?;
    if !branch_column_is_indexed(storage, table_name, column) {
        return None;
    }
    let raw_value = lookup_bound_value(value_expr, parameters)?;
    let lookup_value = super::coerce_literal_to_column_type(raw_value, &column.data_type)?;
    Some((column.name.clone(), lookup_value))
}

fn branch_in_list_lookup(
    storage: &crate::storage::StorageEngine,
    table_name: &str,
    schema: &Schema,
    predicate: &LogicalExpr,
    parameters: &[Value],
) -> Option<(String, Vec<Value>)> {
    use crate::sql::BinaryOperator;
    match predicate {
        LogicalExpr::BinaryExpr {
            left,
            op: BinaryOperator::And,
            right,
        } => branch_in_list_lookup(storage, table_name, schema, left, parameters)
            .or_else(|| branch_in_list_lookup(storage, table_name, schema, right, parameters)),
        LogicalExpr::InList {
            expr,
            list,
            negated: false,
        } => {
            let LogicalExpr::Column { table, name } = expr.as_ref() else {
                return None;
            };
            if list.is_empty() {
                return None;
            }
            let column_idx = schema
                .get_qualified_column_index(table.as_deref(), name)
                .or_else(|| schema.get_column_index(name))?;
            let column = schema.columns.get(column_idx)?;
            if !branch_column_is_indexed(storage, table_name, column) {
                return None;
            }
            let mut values = Vec::with_capacity(list.len());
            for item in list {
                let raw = lookup_bound_value(item, parameters)?;
                values.push(super::coerce_literal_to_column_type(raw, &column.data_type)?);
            }
            Some((column.name.clone(), values))
        }
        _ => None,
    }
}

pub(super) fn schema_with_source(schema: &Schema, source_name: &str, table_name: &str) -> Schema {
    Schema {
        columns: schema
            .columns
            .iter()
            .cloned()
            .map(|mut col| {
                col.source_table = Some(source_name.to_string());
                col.source_table_name = Some(table_name.to_string());
                col
            })
            .collect(),
    }
}

fn collect_single_table_column_indices(plan: &LogicalPlan) -> Option<(String, Vec<usize>, usize)> {
    let mut cols: HashSet<String> = HashSet::new();
    let mut tables: Vec<(String, Arc<Schema>)> = Vec::new();
    let mut bail = false;
    collect_plan_columns(plan, &mut cols, &mut tables, &mut bail, true);
    if bail {
        return None;
    }
    // Exactly one distinct table (a repeated table implies a join/union, already bailed).
    let mut names: Vec<&str> = tables.iter().map(|(n, _)| n.as_str()).collect();
    names.sort_unstable();
    names.dedup();
    if names.len() != 1 {
        return None;
    }
    let (table_name, schema) = &tables[0];
    let mut indices = Vec::new();
    for c in &cols {
        // A name that doesn't resolve to a base column is a *derived* column — an
        // aggregate output (`agg_0`) or a projection alias referenced by a node above
        // the one that produced it. Its base-column dependencies were already collected
        // at the producing node's expression, so skipping it here is safe (and never
        // under-counts the prefix). Only base columns widen the prefix.
        if let Some(idx) = resolve_col_index(schema, c) {
            indices.push(idx);
        }
    }
    indices.sort_unstable();
    indices.dedup();
    Some((table_name.clone(), indices, schema.columns.len()))
}

fn resolve_col_index(schema: &Schema, name: &str) -> Option<usize> {
    // Match the bare column (after any "table."/"alias." qualifier), preferring
    // exact case before case-insensitive fallback so `"id"` and `"ID"` do not collide.
    let bare = name.rsplit('.').next().unwrap_or(name);
    schema
        .columns
        .iter()
        .position(|c| c.name == bare)
        .or_else(|| schema.columns.iter().position(|c| c.name.eq_ignore_ascii_case(bare)))
}

fn should_use_prefix_decode(prefix_len: usize, total_columns: usize) -> bool {
    // Prefix decoding has its own branch/deserialization overhead. It wins on
    // COUNT(*) and early-column plans, but measured slower when it only skips a
    // narrow suffix. Keep it conservative until column-width stats can guide this.
    prefix_len < total_columns && prefix_len.saturating_mul(2) <= total_columns
}

fn is_prefix_contiguous(indices: &[usize]) -> bool {
    indices
        .iter()
        .copied()
        .enumerate()
        .all(|(expected, idx)| idx == expected)
}

fn should_use_selected_decode(indices: &[usize], total_columns: usize) -> bool {
    if total_columns == 0 || indices.len() >= total_columns {
        return false;
    }
    if indices.is_empty() {
        return true;
    }

    let skips_leading = indices.first().copied().unwrap_or(0) > 0;
    let skipped_columns = total_columns.saturating_sub(indices.len());
    let sparse = indices.len().saturating_mul(2) <= total_columns;

    skips_leading || sparse || skipped_columns >= 2
}

#[derive(Clone)]
struct ScanTableRef {
    table_name: String,
    qualifiers: HashSet<String>,
    schema: Arc<Schema>,
}

fn collect_scan_tables(plan: &LogicalPlan, tables: &mut Vec<ScanTableRef>, bail: &mut bool) {
    if *bail {
        return;
    }
    match plan {
        LogicalPlan::Scan {
            table_name,
            alias,
            schema,
            ..
        }
        | LogicalPlan::FilteredScan {
            table_name,
            alias,
            schema,
            ..
        } => {
            let mut qualifiers = HashSet::new();
            qualifiers.insert(table_name.to_ascii_lowercase());
            if let Some(alias) = alias {
                qualifiers.insert(alias.to_ascii_lowercase());
            }
            tables.push(ScanTableRef {
                table_name: table_name.clone(),
                qualifiers,
                schema: schema.clone(),
            });
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::LockRows { input, .. } => collect_scan_tables(input, tables, bail),
        LogicalPlan::Join {
            left, right, lateral, ..
        } => {
            if *lateral {
                *bail = true;
                return;
            }
            collect_scan_tables(left, tables, bail);
            collect_scan_tables(right, tables, bail);
        }
        _ => *bail = true,
    }
}

fn table_qualifiers_are_unique(tables: &[ScanTableRef]) -> bool {
    let mut table_names = HashSet::new();
    let mut qualifiers = HashSet::new();
    for table in tables {
        if !table_names.insert(table.table_name.to_ascii_lowercase()) {
            return false;
        }
        for qualifier in &table.qualifiers {
            if !qualifiers.insert(qualifier.clone()) {
                return false;
            }
        }
    }
    true
}

fn collect_plan_columns_by_table(
    plan: &LogicalPlan,
    tables: &[ScanTableRef],
    needed: &mut [HashSet<usize>],
    bail: &mut bool,
    output_required: bool,
) {
    if *bail {
        return;
    }
    match plan {
        LogicalPlan::Scan {
            table_name,
            schema,
            projection,
            ..
        } => {
            if let Some(table_idx) = find_scan_table_index(tables, table_name) {
                collect_projection_indices(schema, projection.as_ref(), &mut needed[table_idx], bail);
                if output_required && projection.is_none() {
                    collect_all_schema_indices(schema, &mut needed[table_idx]);
                }
            } else {
                *bail = true;
            }
        }
        LogicalPlan::FilteredScan {
            table_name,
            schema,
            projection,
            predicate,
            ..
        } => {
            if let Some(table_idx) = find_scan_table_index(tables, table_name) {
                collect_projection_indices(schema, projection.as_ref(), &mut needed[table_idx], bail);
                if output_required && projection.is_none() {
                    collect_all_schema_indices(schema, &mut needed[table_idx]);
                }
                if let Some(predicate) = predicate {
                    collect_expr_columns_by_table(predicate, tables, needed, bail);
                }
            } else {
                *bail = true;
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            collect_expr_columns_by_table(predicate, tables, needed, bail);
            collect_plan_columns_by_table(input, tables, needed, bail, output_required);
        }
        LogicalPlan::Project {
            input,
            exprs,
            distinct_on,
            ..
        } => {
            for expr in exprs {
                collect_expr_columns_by_table(expr, tables, needed, bail);
            }
            if let Some(distinct_on) = distinct_on {
                for expr in distinct_on {
                    collect_expr_columns_by_table(expr, tables, needed, bail);
                }
            }
            collect_plan_columns_by_table(input, tables, needed, bail, false);
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => {
            for expr in group_by {
                collect_expr_columns_by_table(expr, tables, needed, bail);
            }
            for expr in aggr_exprs {
                collect_expr_columns_by_table(expr, tables, needed, bail);
            }
            if let Some(having) = having {
                collect_expr_columns_by_table(having, tables, needed, bail);
            }
            collect_plan_columns_by_table(input, tables, needed, bail, false);
        }
        LogicalPlan::Sort { input, exprs, .. } => {
            for expr in exprs {
                collect_expr_columns_by_table(expr, tables, needed, bail);
            }
            collect_plan_columns_by_table(input, tables, needed, bail, output_required);
        }
        LogicalPlan::Limit { input, .. } | LogicalPlan::LockRows { input, .. } => {
            collect_plan_columns_by_table(input, tables, needed, bail, output_required)
        }
        LogicalPlan::Join {
            left,
            right,
            on,
            lateral,
            ..
        } => {
            if *lateral {
                *bail = true;
                return;
            }
            if let Some(on) = on {
                collect_expr_columns_by_table(on, tables, needed, bail);
            }
            collect_plan_columns_by_table(left, tables, needed, bail, output_required);
            collect_plan_columns_by_table(right, tables, needed, bail, output_required);
        }
        _ => *bail = true,
    }
}

fn find_scan_table_index(tables: &[ScanTableRef], table_name: &str) -> Option<usize> {
    let table_name = table_name.to_ascii_lowercase();
    tables
        .iter()
        .position(|table| table.table_name.eq_ignore_ascii_case(&table_name))
}

fn collect_projection_indices(
    schema: &Schema,
    projection: Option<&Vec<usize>>,
    needed: &mut HashSet<usize>,
    bail: &mut bool,
) {
    if let Some(indices) = projection {
        for &idx in indices {
            if idx < schema.columns.len() {
                needed.insert(idx);
            } else {
                *bail = true;
                return;
            }
        }
    }
}

fn collect_all_schema_indices(schema: &Schema, needed: &mut HashSet<usize>) {
    needed.extend(0..schema.columns.len());
}

fn collect_expr_columns_by_table(
    expr: &LogicalExpr,
    tables: &[ScanTableRef],
    needed: &mut [HashSet<usize>],
    bail: &mut bool,
) {
    if *bail {
        return;
    }
    match expr {
        LogicalExpr::Column { table, name } => {
            if let Some((table_idx, column_idx)) = resolve_table_column(tables, table.as_deref(), name, bail) {
                needed[table_idx].insert(column_idx);
            }
        }
        LogicalExpr::NewRow { .. } | LogicalExpr::OldRow { .. } => *bail = true,
        // Physical-only node (R3.5): never present in plan expressions, which
        // is what this collector walks. Bail to a full decode if ever seen.
        LogicalExpr::BoundColumn { .. } => *bail = true,
        LogicalExpr::Wildcard => {
            for (table_idx, table) in tables.iter().enumerate() {
                collect_all_schema_indices(&table.schema, &mut needed[table_idx]);
            }
        }
        LogicalExpr::ScalarSubquery { .. } | LogicalExpr::InSubquery { .. } | LogicalExpr::Exists { .. } => {
            *bail = true;
        }
        LogicalExpr::BinaryExpr { left, right, .. } => {
            collect_expr_columns_by_table(left, tables, needed, bail);
            collect_expr_columns_by_table(right, tables, needed, bail);
        }
        LogicalExpr::UnaryExpr { expr, .. } => collect_expr_columns_by_table(expr, tables, needed, bail),
        LogicalExpr::AggregateFunction {
            fun: crate::sql::logical_plan::AggregateFunction::Count,
            args,
            ..
        } if args.iter().all(|arg| matches!(arg, LogicalExpr::Wildcard)) => {}
        LogicalExpr::AggregateFunction { args, .. } | LogicalExpr::ScalarFunction { args, .. } => {
            for arg in args {
                collect_expr_columns_by_table(arg, tables, needed, bail);
            }
        }
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => {
            if let Some(expr) = expr {
                collect_expr_columns_by_table(expr, tables, needed, bail);
            }
            for (when, then) in when_then {
                collect_expr_columns_by_table(when, tables, needed, bail);
                collect_expr_columns_by_table(then, tables, needed, bail);
            }
            if let Some(expr) = else_result {
                collect_expr_columns_by_table(expr, tables, needed, bail);
            }
        }
        LogicalExpr::Cast { expr, .. } => collect_expr_columns_by_table(expr, tables, needed, bail),
        LogicalExpr::IsNull { expr, .. } => collect_expr_columns_by_table(expr, tables, needed, bail),
        LogicalExpr::Between { expr, low, high, .. } => {
            collect_expr_columns_by_table(expr, tables, needed, bail);
            collect_expr_columns_by_table(low, tables, needed, bail);
            collect_expr_columns_by_table(high, tables, needed, bail);
        }
        LogicalExpr::InList { expr, list, .. } => {
            collect_expr_columns_by_table(expr, tables, needed, bail);
            for item in list {
                collect_expr_columns_by_table(item, tables, needed, bail);
            }
        }
        LogicalExpr::InSet { expr, .. } => collect_expr_columns_by_table(expr, tables, needed, bail),
        LogicalExpr::ArraySubscript { array, index } => {
            collect_expr_columns_by_table(array, tables, needed, bail);
            collect_expr_columns_by_table(index, tables, needed, bail);
        }
        LogicalExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args {
                collect_expr_columns_by_table(arg, tables, needed, bail);
            }
            for expr in partition_by {
                collect_expr_columns_by_table(expr, tables, needed, bail);
            }
            for (expr, _) in order_by {
                collect_expr_columns_by_table(expr, tables, needed, bail);
            }
        }
        LogicalExpr::Tuple { items } => {
            for item in items {
                collect_expr_columns_by_table(item, tables, needed, bail);
            }
        }
        LogicalExpr::Literal(_) | LogicalExpr::Parameter { .. } | LogicalExpr::DefaultValue => {}
    }
}

fn resolve_table_column(
    tables: &[ScanTableRef],
    qualifier: Option<&str>,
    name: &str,
    bail: &mut bool,
) -> Option<(usize, usize)> {
    if let Some(qualifier) = qualifier {
        let qualifier = qualifier.to_ascii_lowercase();
        let Some(table_idx) = tables.iter().position(|table| table.qualifiers.contains(&qualifier)) else {
            // Derived or outer-reference column; no base table decode needed here.
            return None;
        };
        if let Some(column_idx) = resolve_col_index(&tables[table_idx].schema, name) {
            return Some((table_idx, column_idx));
        }
        *bail = true;
        return None;
    }

    let mut found = None;
    for (table_idx, table) in tables.iter().enumerate() {
        if let Some(column_idx) = resolve_col_index(&table.schema, name) {
            if found.is_some() {
                *bail = true;
                return None;
            }
            found = Some((table_idx, column_idx));
        }
    }
    found
}

fn collect_plan_columns(
    plan: &LogicalPlan,
    cols: &mut HashSet<String>,
    tables: &mut Vec<(String, Arc<Schema>)>,
    bail: &mut bool,
    output_required: bool,
) {
    if *bail {
        return;
    }
    match plan {
        LogicalPlan::Scan {
            table_name,
            schema,
            projection,
            ..
        } => {
            tables.push((table_name.clone(), schema.clone()));
            collect_projection_columns(schema, projection.as_ref(), cols, bail);
            if output_required && projection.is_none() {
                collect_all_schema_columns(schema, cols);
            }
        }
        LogicalPlan::FilteredScan {
            table_name,
            schema,
            projection,
            predicate,
            ..
        } => {
            tables.push((table_name.clone(), schema.clone()));
            collect_projection_columns(schema, projection.as_ref(), cols, bail);
            if output_required && projection.is_none() {
                collect_all_schema_columns(schema, cols);
            }
            if let Some(p) = predicate {
                collect_expr_columns(p, cols, bail);
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            collect_expr_columns(predicate, cols, bail);
            collect_plan_columns(input, cols, tables, bail, output_required);
        }
        LogicalPlan::Project {
            input,
            exprs,
            distinct_on,
            ..
        } => {
            for e in exprs {
                collect_expr_columns(e, cols, bail);
            }
            if let Some(d) = distinct_on {
                for e in d {
                    collect_expr_columns(e, cols, bail);
                }
            }
            collect_plan_columns(input, cols, tables, bail, false);
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => {
            for e in group_by {
                collect_expr_columns(e, cols, bail);
            }
            for e in aggr_exprs {
                collect_expr_columns(e, cols, bail);
            }
            if let Some(h) = having {
                collect_expr_columns(h, cols, bail);
            }
            collect_plan_columns(input, cols, tables, bail, false);
        }
        LogicalPlan::Sort { input, exprs, .. } => {
            for e in exprs {
                collect_expr_columns(e, cols, bail);
            }
            collect_plan_columns(input, cols, tables, bail, output_required);
        }
        LogicalPlan::Limit { input, .. } | LogicalPlan::LockRows { input, .. } => {
            collect_plan_columns(input, cols, tables, bail, output_required)
        }
        // Joins, set ops, DML, and anything else: don't optimize (full decode).
        _ => *bail = true,
    }
}

fn collect_all_schema_columns(schema: &Schema, cols: &mut HashSet<String>) {
    for col in &schema.columns {
        cols.insert(col.name.clone());
    }
}

fn collect_projection_columns(
    schema: &Schema,
    projection: Option<&Vec<usize>>,
    cols: &mut HashSet<String>,
    bail: &mut bool,
) {
    if let Some(indices) = projection {
        for &idx in indices {
            match schema.columns.get(idx) {
                Some(col) => {
                    cols.insert(col.name.clone());
                }
                None => {
                    *bail = true;
                    return;
                }
            }
        }
    }
}

fn collect_expr_columns(expr: &LogicalExpr, cols: &mut HashSet<String>, bail: &mut bool) {
    if *bail {
        return;
    }
    match expr {
        LogicalExpr::Column { name, .. } | LogicalExpr::BoundColumn { name, .. } => {
            cols.insert(name.clone());
        }
        LogicalExpr::NewRow { column } | LogicalExpr::OldRow { column } => {
            cols.insert(column.clone());
        }
        // Reading every column / correlated columns we can't bound → full decode.
        LogicalExpr::Wildcard
        | LogicalExpr::ScalarSubquery { .. }
        | LogicalExpr::InSubquery { .. }
        | LogicalExpr::Exists { .. } => *bail = true,
        LogicalExpr::BinaryExpr { left, right, .. } => {
            collect_expr_columns(left, cols, bail);
            collect_expr_columns(right, cols, bail);
        }
        LogicalExpr::UnaryExpr { expr, .. } => collect_expr_columns(expr, cols, bail),
        LogicalExpr::AggregateFunction {
            fun: crate::sql::logical_plan::AggregateFunction::Count,
            args,
            ..
        } if args.iter().all(|arg| matches!(arg, LogicalExpr::Wildcard)) => {}
        LogicalExpr::AggregateFunction { args, .. } | LogicalExpr::ScalarFunction { args, .. } => {
            for a in args {
                collect_expr_columns(a, cols, bail);
            }
        }
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => {
            if let Some(e) = expr {
                collect_expr_columns(e, cols, bail);
            }
            for (w, t) in when_then {
                collect_expr_columns(w, cols, bail);
                collect_expr_columns(t, cols, bail);
            }
            if let Some(e) = else_result {
                collect_expr_columns(e, cols, bail);
            }
        }
        LogicalExpr::Cast { expr, .. } => collect_expr_columns(expr, cols, bail),
        LogicalExpr::IsNull { expr, .. } => collect_expr_columns(expr, cols, bail),
        LogicalExpr::Between { expr, low, high, .. } => {
            collect_expr_columns(expr, cols, bail);
            collect_expr_columns(low, cols, bail);
            collect_expr_columns(high, cols, bail);
        }
        LogicalExpr::InList { expr, list, .. } => {
            collect_expr_columns(expr, cols, bail);
            for i in list {
                collect_expr_columns(i, cols, bail);
            }
        }
        LogicalExpr::InSet { expr, .. } => collect_expr_columns(expr, cols, bail),
        LogicalExpr::ArraySubscript { array, index } => {
            collect_expr_columns(array, cols, bail);
            collect_expr_columns(index, cols, bail);
        }
        LogicalExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for a in args {
                collect_expr_columns(a, cols, bail);
            }
            for p in partition_by {
                collect_expr_columns(p, cols, bail);
            }
            for (o, _) in order_by {
                collect_expr_columns(o, cols, bail);
            }
        }
        LogicalExpr::Tuple { items } => {
            for i in items {
                collect_expr_columns(i, cols, bail);
            }
        }
        LogicalExpr::Literal(_) | LogicalExpr::Parameter { .. } | LogicalExpr::DefaultValue => {}
    }
}

/// Tuple source for [`ScanOperator`] (R3.5 item 5).
///
/// `Owned` is the historical mode: the operator owns the materialized rows
/// and serves them destructively (`mem::take`, zero copies). `Shared` serves
/// an `Arc`-shared materialization (CTE results) by cloning each row as it
/// is emitted — same total clone count as the old upfront
/// `cte_data.tuples.clone()` when fully consumed, but no second resident
/// copy, nothing cloned for rows a LIMIT/TopK never pulls, and N references
/// to the same CTE share one materialization.
enum ScanTuples {
    Owned(Vec<Tuple>),
    Shared(Arc<Vec<Tuple>>),
}

impl ScanTuples {
    fn len(&self) -> usize {
        match self {
            Self::Owned(tuples) => tuples.len(),
            Self::Shared(tuples) => tuples.len(),
        }
    }

    /// Serve the tuple at `index`: move it out of an owned source, clone it
    /// from a shared one.
    fn serve(&mut self, index: usize) -> Option<Tuple> {
        match self {
            Self::Owned(tuples) => tuples.get_mut(index).map(std::mem::take),
            Self::Shared(tuples) => tuples.get(index).cloned(),
        }
    }
}

/// Table scan operator
///
/// Reads tuples from a table.
pub struct ScanOperator {
    table_name: String,
    schema: Arc<Schema>,
    projection: Option<Vec<usize>>,
    projection_move_max_index: Option<usize>,
    tuples: ScanTuples,
    current_index: usize,
    timeout_ctx: Option<TimeoutContext>,
    #[allow(dead_code)]
    parameters: Vec<crate::Value>,
}

impl ScanOperator {
    pub fn new(
        table_name: String,
        schema: Arc<Schema>,
        projection: Option<Vec<usize>>,
        tuples: Vec<Tuple>,
        parameters: Vec<crate::Value>,
    ) -> Self {
        Self::with_source(table_name, schema, projection, ScanTuples::Owned(tuples), parameters)
    }

    /// Construct over an `Arc`-shared materialization without deep-cloning it
    /// (R3.5 item 5; used for CTE references).
    pub(super) fn new_shared(
        table_name: String,
        schema: Arc<Schema>,
        projection: Option<Vec<usize>>,
        tuples: Arc<Vec<Tuple>>,
        parameters: Vec<crate::Value>,
    ) -> Self {
        Self::with_source(table_name, schema, projection, ScanTuples::Shared(tuples), parameters)
    }

    fn with_source(
        table_name: String,
        schema: Arc<Schema>,
        projection: Option<Vec<usize>>,
        tuples: ScanTuples,
        parameters: Vec<crate::Value>,
    ) -> Self {
        let projection_move_max_index = projection
            .as_deref()
            .and_then(|indices| projection_move_max_index(indices, schema.columns.len()));
        Self {
            table_name,
            schema,
            projection,
            projection_move_max_index,
            tuples,
            current_index: 0,
            timeout_ctx: None,
            parameters,
        }
    }

    pub fn with_timeout(mut self, timeout_ctx: Option<TimeoutContext>) -> Self {
        self.timeout_ctx = timeout_ctx;
        self
    }
}

impl PhysicalOperator for ScanOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        // Check timeout before processing
        if let Some(ref ctx) = self.timeout_ctx {
            ctx.check_timeout()?;
        }

        if self.current_index >= self.tuples.len() {
            return Ok(None);
        }

        let mut tuple = self
            .tuples
            .serve(self.current_index)
            .ok_or_else(|| Error::query_execution("Scan index out of bounds"))?;
        self.current_index += 1;

        // Apply projection if specified
        if let Some(indices) = &self.projection {
            let projected_values = if self
                .projection_move_max_index
                .is_some_and(|max_idx| max_idx < tuple.values.len())
            {
                let mut values = Vec::with_capacity(indices.len());
                for &idx in indices {
                    values.push(std::mem::replace(&mut tuple.values[idx], Value::Null));
                }
                values
            } else {
                indices.iter().filter_map(|&i| tuple.get(i).cloned()).collect()
            };
            let mut projected_tuple = Tuple::new(projected_values);
            // Preserve row_id through projection for DML operations
            projected_tuple.row_id = tuple.row_id;
            Ok(Some(projected_tuple))
        } else {
            Ok(Some(tuple))
        }
    }

    fn schema(&self) -> Arc<Schema> {
        if let Some(indices) = &self.projection {
            let columns: Vec<_> = indices
                .iter()
                .filter_map(|&i| self.schema.columns.get(i).cloned())
                .collect();
            Arc::new(Schema { columns })
        } else {
            self.schema.clone()
        }
    }
}

fn projection_move_max_index(indices: &[usize], schema_len: usize) -> Option<usize> {
    let mut max_idx: Option<usize> = None;
    for (pos, &idx) in indices.iter().enumerate() {
        if idx >= schema_len || indices[..pos].contains(&idx) {
            return None;
        }
        max_idx = Some(max_idx.map_or(idx, |max| max.max(idx)));
    }
    max_idx
}

/// Vector similarity search operator (k-NN search using HNSW index)
///
/// Performs efficient nearest neighbor search using HNSW indexes.
/// This operator is used when a query has the pattern:
/// ```sql
/// SELECT * FROM table ORDER BY embedding <-> query_vector LIMIT k
/// ```
pub struct VectorScanOperator {
    table_name: String,
    schema: Arc<Schema>,
    /// Pre-computed k-NN results (row_id, distance)
    results: Vec<(u64, f32)>,
    /// Full tuples from storage
    tuples: Vec<Tuple>,
    /// Current iteration index
    current_index: usize,
    /// Optional pre-filter predicate.  When set, tuples are tested
    /// BEFORE being emitted — callers that want "semantic pre-filter
    /// before the vector search" semantics over-fetch candidates and
    /// let this rejection step drop the ones that don't qualify.
    ///
    /// `None` = no pre-filter (equivalent to the pre-3.17.1 behaviour).
    prefilter: Option<crate::sql::LogicalExpr>,
    /// Cached evaluator used to apply `prefilter` to each tuple.
    /// Built lazily on first `next()` so operator construction stays
    /// cheap.
    evaluator: Option<crate::sql::Evaluator>,
}

impl VectorScanOperator {
    /// Create a new vector scan operator.  No pre-filter.
    pub fn new(table_name: String, schema: Arc<Schema>, results: Vec<(u64, f32)>, tuples: Vec<Tuple>) -> Self {
        Self {
            table_name,
            schema,
            results,
            tuples,
            current_index: 0,
            prefilter: None,
            evaluator: None,
        }
    }

    /// Construct with an optional pre-filter predicate.  The expected
    /// usage pattern is: the caller asks the upstream HNSW search
    /// for `over_fetch_multiplier × k` candidates, hands them to
    /// this operator, and lets `prefilter` drop the ones that fail
    /// the scalar predicate.  Composes cleanly with `LIMIT k`
    /// downstream to guarantee the correct final count.
    pub fn with_prefilter(mut self, predicate: crate::sql::LogicalExpr) -> Self {
        self.prefilter = Some(predicate);
        self
    }

    /// Get the distance for the current tuple (if available).
    #[allow(dead_code)]
    pub fn current_distance(&self) -> Option<f32> {
        if self.current_index > 0 && self.current_index <= self.results.len() {
            self.results.get(self.current_index - 1).map(|r| r.1)
        } else {
            None
        }
    }
}

impl PhysicalOperator for VectorScanOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        loop {
            if self.current_index >= self.tuples.len() {
                return Ok(None);
            }
            let tuple = self
                .tuples
                .get(self.current_index)
                .cloned()
                .ok_or_else(|| Error::query_execution("Vector scan index out of bounds"))?;
            self.current_index += 1;
            // Fast path: no pre-filter.
            let Some(pred) = &self.prefilter else {
                return Ok(Some(tuple));
            };
            if self.evaluator.is_none() {
                // sprinter a3a6cc7c59d6 (`Evaluator::new` audit): no `$n` can
                // reach `prefilter` today — `with_prefilter` has NO caller in
                // this crate, so `prefilter` is always `None` and this line is
                // unreachable. A future caller that pushes a predicate down
                // here MUST take the parameters alongside it and switch this to
                // `Evaluator::with_parameters` (and fix the `Err(_) => false`
                // arm below, which is the same swallow the HAVING filter had).
                self.evaluator = Some(crate::sql::Evaluator::new(self.schema.clone()));
            }
            let pass = match self.evaluator.as_ref() {
                Some(ev) => match ev.evaluate(pred, &tuple) {
                    Ok(crate::Value::Boolean(b)) => b,
                    Ok(_) => false,
                    Err(_) => false,
                },
                None => true,
            };
            if pass {
                return Ok(Some(tuple));
            }
            // Otherwise loop — drop the tuple and try the next one.
        }
    }

    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

/// Materialized operator
///
/// Holds pre-computed tuples in memory, useful for system views and subqueries.
/// Similar to ScanOperator but without table_name or projection support.
pub struct MaterializedOperator {
    schema: Arc<Schema>,
    tuples: Vec<Tuple>,
    current_index: usize,
}

impl MaterializedOperator {
    /// Create a new materialized operator with pre-computed tuples
    pub fn new(tuples: Vec<Tuple>, schema: Arc<Schema>) -> Self {
        Self {
            schema,
            tuples,
            current_index: 0,
        }
    }
}

impl PhysicalOperator for MaterializedOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        if self.current_index >= self.tuples.len() {
            return Ok(None);
        }

        let tuple = std::mem::take(
            self.tuples
                .get_mut(self.current_index)
                .ok_or_else(|| Error::query_execution("Materialized index out of bounds"))?,
        );
        self.current_index += 1;

        Ok(Some(tuple))
    }

    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

/// Handle Scan logical plan node
/// Spec R5.6: a scan reads its table under the layout the catalog holds now, while the
/// plan it runs was built under the layout of when it was planned: its expressions name
/// the columns it resolved then, and its decode hints (`compute_scan_decode_hints`) say
/// which of them a row is decoded for. The two differ only when a schema statement
/// landed between the planning and this scan, and a plan run over a layout it does not
/// describe answers wrongly and quietly: `SELECT count(*), count(u)` planned before
/// `ADD COLUMN u` (an aggregate's argument is not resolved at plan time) decoded no
/// column of the new layout and counted `u` NULL in every row, on a primary and, for
/// the whole publication of the change, on a physical standby. Refused here with the
/// statement's layout-change error (40001), which the statement entries retry by
/// planning again; a cached or pinned plan of the old layout is not served again
/// (`storage::layout_epochs`). Also records the epoch of a materialized view's data
/// table, including a direct executor whose caller did not resolve the view.
pub(super) fn refuse_plan_of_another_layout(
    storage: &crate::storage::StorageEngine,
    table_name: &str,
    actual_table_name: &str,
    planned: &Schema,
    now: &Schema,
) -> Result<()> {
    if actual_table_name != table_name {
        crate::storage::layout_epochs::note_table(storage.layout_epochs(), actual_table_name);
    }
    let same = planned.columns.len() == now.columns.len()
        && planned.columns.iter().zip(&now.columns).all(|(planned, now)| {
            planned.name == now.name && planned.data_type == now.data_type && planned.storage_mode == now.storage_mode
        });
    if same {
        Ok(())
    } else {
        Err(crate::storage::layout_epochs::layout_changed(table_name))
    }
}

pub(super) fn handle_scan(executor: &Executor, plan: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
    if let LogicalPlan::Scan {
        table_name,
        alias,
        schema: plan_schema,
        projection,
        as_of,
    } = plan
    {
        // Use alias for column source_table (for JOIN disambiguation), fallback to table_name
        let source_name = alias.as_ref().unwrap_or(table_name);
        // First, check if this table name is a CTE reference
        if let Some(cte_data) = executor.get_cte(table_name) {
            // Return the materialized CTE data
            let mut schema_with_source = (*cte_data.schema).clone();
            for col in &mut schema_with_source.columns {
                col.source_table = Some(source_name.clone());
                col.source_table_name = Some(table_name.clone());
            }

            // R3.5 item 5: serve the Arc-shared materialization — no deep
            // clone of the whole CTE result per reference.
            return Ok(Box::new(
                ScanOperator::new_shared(
                    table_name.clone(),
                    Arc::new(schema_with_source),
                    projection.clone(),
                    Arc::clone(&cte_data.tuples),
                    executor.parameters().to_vec(),
                )
                .with_timeout(executor.timeout_ctx()),
            ));
        }

        // KanttBan #22 (v3.31.0): system-view source (pg_namespace,
        // pg_class, pg_attribute, …). The planner rewrites
        // `pg_catalog.<view>` → `<view>` and emits Scan; we materialise
        // the rows from the Phase 3 registry here so Project / Filter /
        // Join compose on top exactly like a user table.
        use crate::sql::phase3::SystemViewRegistry;
        let registry = SystemViewRegistry::shared();
        let dictionary_name = crate::sql::dict::reserved::canonical_scan_target(table_name).unwrap_or(table_name);
        if registry.is_system_view(dictionary_name)
            && crate::sql::dict::reserved::names_dictionary_view_in(table_name, executor.storage())
        {
            let storage = executor
                .storage()
                .ok_or_else(|| Error::query_execution("system view requires storage context".to_string()))?;
            let mut schema = registry
                .get_schema(dictionary_name)
                .cloned()
                .unwrap_or_else(|| Schema { columns: vec![] });
            for col in &mut schema.columns {
                col.source_table = Some(source_name.clone());
                col.source_table_name = Some(dictionary_name.to_string());
            }
            let tuples = registry.execute(dictionary_name, &crate::sql::dict::DictContext::for_engine(storage))?;
            return Ok(Box::new(
                ScanOperator::new(
                    table_name.clone(),
                    Arc::new(schema),
                    projection.clone(),
                    tuples,
                    executor.parameters().to_vec(),
                )
                .with_timeout(executor.timeout_ctx()),
            ));
        }

        // Fetch actual schema from storage and scan table
        let (actual_schema, scan_tuples) = if let Some(storage) = executor.storage() {
            let catalog = storage.catalog();
            let mv_catalog = storage.mv_catalog();

            // First check if it's a materialized view
            // We need to do this first because MVs are stored in __mv_<name> tables
            let (schema, actual_table_name) = if mv_catalog.view_exists(table_name)? {
                let mv_data_table = crate::storage::MaterializedViewCatalog::mv_data_table_name(table_name);

                // Check if MV data table exists (view has been refreshed)
                if !catalog.table_exists(&mv_data_table)? {
                    return Err(Error::query_execution(format!(
                        "Materialized view '{}' exists but has never been refreshed. Run: REFRESH MATERIALIZED VIEW {}",
                        table_name, table_name
                    )));
                }

                (catalog.get_table_schema(&mv_data_table)?, mv_data_table)
            } else if !matches!(
                as_of,
                None | Some(crate::sql::logical_plan::AsOfClause::Now)
                    | Some(crate::sql::logical_plan::AsOfClause::VersionsBetween { .. })
            ) {
                ((**plan_schema).clone(), table_name.clone())
            } else {
                // Not an MV, try regular table
                match catalog.get_table_schema(table_name) {
                    Ok(schema) => (schema, table_name.clone()),
                    Err(e) => return Err(e),
                }
            };
            refuse_plan_of_another_layout(storage, table_name, &actual_table_name, plan_schema, &schema)?;
            #[cfg(test)]
            after_scan_layout_check(table_name)?;

            let can_use_recursive_cache = executor.recursive_scan_cache_active()
                && as_of.is_none()
                && executor.transaction().is_none()
                && !storage.is_branch_active()
                && actual_table_name == *table_name;

            // Handle time-travel or transactional queries. A clause that names the
            // past is answered from history whether or not the executor carries a
            // transaction: see `transaction_for_scan`.
            let tuples = if let Some(txn) = transaction_for_scan(executor, as_of.as_ref()) {
                // Transactional scan: at the txn snapshot (W2.5 fast-outs to a
                // direct current-`data:` read for tables unchanged since it).
                let rows = txn_base_tuples(storage, txn, &actual_table_name, table_name, &schema, as_of.is_none())?;
                if let Some(ser) = txn.serializable_txn() {
                    if let Some(view) = storage.branch_view()? {
                        ser.record_whole(view.branch_id(), &actual_table_name, true);
                    } else {
                        ser.record_whole(crate::storage::table_locks::MAIN_LEVEL, &actual_table_name, false);
                    }
                }
                ScanTuples::Owned(rows)
            } else if let Some(as_of_clause) = as_of {
                let as_of_clause = &evaluate_as_of_anchor(as_of_clause, executor.parameters())?;
                // P0#1: AS OF / historical queries require version history.
                // With time_travel_enabled=false the commit path writes no
                // versions, so honoring AS OF would silently return current
                // state. Error clearly instead of returning a wrong answer.
                if !storage.time_travel_enabled() {
                    return Err(crate::Error::query_execution(
                        "AS OF / time-travel queries require time_travel_enabled = true",
                    ));
                }
                tracing::debug!(
                    "Time-travel query on table '{}' (actual: '{}') with AS OF clause: {:?}",
                    table_name,
                    actual_table_name,
                    as_of_clause
                );

                let snapshot_mgr = storage.snapshot_manager();

                // Handle VERSIONS BETWEEN separately - returns all versions in range
                if let crate::sql::logical_plan::AsOfClause::VersionsBetween { start, end } = as_of_clause {
                    storage.refuse_statement_on_branch("SELECT … VERSIONS BETWEEN")?;
                    tracing::debug!("VERSIONS BETWEEN query: start={:?}, end={:?}", start, end);

                    // Resolve start and end to internal LSN timestamps for version lookup
                    let start_ts = snapshot_mgr.resolve_timestamp_for_range(start, true)?;
                    let end_ts = snapshot_mgr.resolve_timestamp_for_range(end, false)?;

                    tracing::debug!("Resolved VERSIONS BETWEEN timestamps: {} to {}", start_ts, end_ts);

                    // R4.3: pin the range start so version GC cannot prune
                    // inside the range while it is being scanned.
                    let _gc_pin = storage.pin_historical_snapshot(start_ts)?;

                    // Scan all versions in range (including pre-rename epochs in `meta:table_lineage:`).
                    let tuples = storage.scan_versions_between_tuples(
                        &actual_table_name,
                        start_ts,
                        end_ts,
                        schema.columns.len(),
                    )?;

                    tracing::debug!(
                        "VERSIONS BETWEEN scan returned {} versions from table '{}'",
                        tuples.len(),
                        table_name
                    );

                    ScanTuples::Owned(tuples)
                } else {
                    // Regular AS OF query - single point in time
                    // Resolve AS OF clause to snapshot timestamp
                    // Supports: AS OF TIMESTAMP '...', AS OF TRANSACTION <id>, AS OF SCN <id>
                    let snapshot_ts = snapshot_mgr.resolve_as_of(as_of_clause).map_err(|e| {
                        tracing::error!(
                            "Failed to resolve AS OF clause {:?} for table '{}': {}",
                            as_of_clause,
                            table_name,
                            e
                        );
                        e
                    })?;

                    tracing::debug!(
                        "Resolved AS OF clause to snapshot timestamp {} for table '{}'",
                        snapshot_ts,
                        table_name
                    );

                    // R4.3: pin the snapshot so the version GC cannot
                    // advance past it while this statement reads history.
                    let _gc_pin = storage.pin_historical_snapshot(snapshot_ts)?;

                    // Scan at historical snapshot (branch-aware when session is on a branch)
                    let result = if let Some(view) = storage.branch_view()? {
                        view.scan_at_snapshot(&actual_table_name, &schema, snapshot_ts)?
                    } else {
                        storage.scan_table_at_snapshot(&actual_table_name, snapshot_ts)?
                    };

                    tracing::debug!(
                        "Time-travel scan returned {} tuples from table '{}' at snapshot {}",
                        result.len(),
                        table_name,
                        snapshot_ts
                    );

                    ScanTuples::Owned(result)
                }
            } else {
                // Normal scan (current data) with branch isolation.
                // Use actual_table_name to support materialized views.
                // Pass pre-fetched schema to avoid duplicate lookup inside scan_table.
                // Issue #1 follow-up: when the executor's needed-column analysis is
                // certain (single regular table, no wildcard/subquery), decode only the
                // leading columns and skip the costly tail.
                let decode_hint = executor.scan_decode_hint_for(table_name);
                let owned_proj_hint = if decode_hint.is_none() {
                    projection.as_deref().and_then(|proj| {
                        let total_cols = schema.columns.len();
                        if proj.len() >= total_cols {
                            return None;
                        }
                        if proj.is_empty() {
                            return Some(ScanDecodeHint::Prefix(0));
                        }
                        let mut sorted = proj.to_vec();
                        sorted.sort_unstable();
                        sorted.dedup();
                        if sorted.len() >= total_cols {
                            return None;
                        }
                        let &max_idx = sorted.last()?;
                        if max_idx >= total_cols {
                            return None;
                        }
                        if sorted.len() == max_idx + 1 {
                            Some(ScanDecodeHint::Prefix(max_idx + 1))
                        } else {
                            Some(ScanDecodeHint::Columns(sorted))
                        }
                    })
                } else {
                    None
                };
                let effective_hint = decode_hint.or(owned_proj_hint.as_ref());
                if can_use_recursive_cache {
                    if let Some(cached) = executor.lookup_recursive_scan_cache(&actual_table_name, effective_hint) {
                        ScanTuples::Shared(cached)
                    } else {
                        let loaded = if let Some(columns) =
                            columnar_scan_columns(&schema, projection.as_ref(), effective_hint)
                        {
                            storage.scan_table_branch_aware_with_schema_columnar_columns(
                                &actual_table_name,
                                &schema,
                                &columns,
                            )?
                        } else {
                            match effective_hint {
                                Some(ScanDecodeHint::Prefix(prefix_len)) => storage
                                    .scan_table_branch_aware_with_schema_prefix(
                                        &actual_table_name,
                                        &schema,
                                        *prefix_len,
                                    )?,
                                Some(ScanDecodeHint::Columns(columns)) => storage
                                    .scan_table_branch_aware_with_schema_columns(
                                        &actual_table_name,
                                        &schema,
                                        columns,
                                    )?,
                                _ => storage.scan_table_branch_aware_with_schema(&actual_table_name, &schema)?,
                            }
                        };
                        let shared = Arc::new(loaded);
                        executor.store_recursive_scan_cache(&actual_table_name, effective_hint, Arc::clone(&shared));
                        ScanTuples::Shared(shared)
                    }
                } else if actual_table_name == *table_name {
                    if let Some(columns) = columnar_scan_columns(&schema, projection.as_ref(), effective_hint) {
                        ScanTuples::Owned(storage.scan_table_branch_aware_with_schema_columnar_columns(
                            &actual_table_name,
                            &schema,
                            &columns,
                        )?)
                    } else {
                        ScanTuples::Owned(match effective_hint {
                            Some(ScanDecodeHint::Prefix(prefix_len)) => storage
                                .scan_table_branch_aware_with_schema_prefix(&actual_table_name, &schema, *prefix_len)?,
                            Some(ScanDecodeHint::Columns(columns)) => storage
                                .scan_table_branch_aware_with_schema_columns(&actual_table_name, &schema, columns)?,
                            _ => storage.scan_table_branch_aware_with_schema(&actual_table_name, &schema)?,
                        })
                    }
                } else {
                    ScanTuples::Owned(storage.scan_table_branch_aware_with_schema(&actual_table_name, &schema)?)
                }
            };

            // Set source_table (alias) and source_table_name (actual) on each column for JOIN disambiguation
            // This allows both `e.name` (alias) and `employees.name` (full name) syntax in queries
            let schema_with_source = Schema {
                columns: schema
                    .columns
                    .into_iter()
                    .map(|mut col| {
                        col.source_table = Some(source_name.clone());
                        col.source_table_name = Some(table_name.clone());
                        col
                    })
                    .collect(),
            };
            (Arc::new(schema_with_source), tuples)
        } else {
            // No storage, use placeholder schema from plan
            (plan_schema.clone(), ScanTuples::Owned(Vec::new()))
        };

        Ok(Box::new(
            ScanOperator::with_source(
                table_name.clone(),
                actual_schema,
                projection.clone(),
                scan_tuples,
                executor.parameters().to_vec(),
            )
            .with_timeout(executor.timeout_ctx()),
        ))
    } else {
        Err(Error::query_execution("Expected Scan plan node"))
    }
}

/// Handle FilteredScan logical plan node
///
/// This handles scans with storage-level predicate pushdown, using bloom filters,
/// zone maps, and SIMD-accelerated filtering for improved performance.
fn exact_information_schema_table_name(
    predicate: &LogicalExpr,
    table_name: &str,
    alias: Option<&str>,
    parameters: &[Value],
) -> Option<String> {
    fn matches_table_column(expr: &LogicalExpr, table_name: &str, alias: Option<&str>) -> bool {
        let LogicalExpr::Column { table, name } = expr else {
            return false;
        };
        if !name.eq_ignore_ascii_case("table_name") {
            return false;
        }
        table.as_deref().is_none_or(|qualifier| {
            qualifier.eq_ignore_ascii_case(table_name)
                || qualifier.eq_ignore_ascii_case("columns")
                || alias.is_some_and(|alias| qualifier.eq_ignore_ascii_case(alias))
        })
    }

    fn string_value(expr: &LogicalExpr, parameters: &[Value]) -> Option<String> {
        match expr {
            LogicalExpr::Literal(Value::String(value)) => Some(value.clone()),
            LogicalExpr::Parameter { index } => parameters.get(index.checked_sub(1)?).and_then(|value| match value {
                Value::String(value) => Some(value.clone()),
                _ => None,
            }),
            _ => None,
        }
    }

    match predicate {
        LogicalExpr::BinaryExpr {
            left,
            op: crate::sql::logical_plan::BinaryOperator::And,
            right,
        } => exact_information_schema_table_name(left, table_name, alias, parameters)
            .or_else(|| exact_information_schema_table_name(right, table_name, alias, parameters)),
        LogicalExpr::BinaryExpr {
            left,
            op: crate::sql::logical_plan::BinaryOperator::Eq,
            right,
        } if matches_table_column(left, table_name, alias) => string_value(right, parameters),
        LogicalExpr::BinaryExpr {
            left,
            op: crate::sql::logical_plan::BinaryOperator::Eq,
            right,
        } if matches_table_column(right, table_name, alias) => string_value(left, parameters),
        _ => None,
    }
}

pub(super) fn handle_filtered_scan(executor: &Executor, plan: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
    if let LogicalPlan::FilteredScan {
        table_name,
        alias,
        schema: plan_schema,
        projection,
        predicate,
        as_of,
    } = plan
    {
        // Use alias for column source_table (for JOIN disambiguation), fallback to table_name
        let source_name = alias.as_ref().unwrap_or(table_name);
        if let Some(predicate) = predicate
            .as_ref()
            .filter(|predicate| Executor::expr_contains_subquery(predicate))
        {
            let outer = schema_with_source(plan_schema.as_ref(), source_name, table_name);
            if executor.expr_has_correlated_subquery(predicate, &outer) {
                // Do not push a correlated expression into storage or evaluate it
                // before a row exists. Read the full outer row, then apply the
                // requested scan projection after evaluating its predicate.
                let scan = LogicalPlan::Scan {
                    table_name: table_name.clone(),
                    alias: alias.clone(),
                    schema: plan_schema.clone(),
                    projection: None,
                    as_of: as_of.clone(),
                };
                let mut input = handle_scan(executor, &scan)?;
                let schema = input.schema();
                let evaluator = crate::sql::Evaluator::with_parameters(schema.clone(), executor.parameters().to_vec());
                let mut long = LongCondition::new(executor, &evaluator, &schema, predicate);
                let mut tuples = Vec::new();
                while let Some(tuple) = input.next()? {
                    let keep = match &mut long {
                        Some(condition) => condition.matches(executor, &evaluator, &schema, &tuple)?,
                        None => correlated_candidate_matches(executor, &evaluator, &schema, predicate, &tuple)?,
                    };
                    if keep {
                        tuples.push(tuple);
                    }
                }
                return Ok(Box::new(
                    ScanOperator::new(
                        table_name.clone(),
                        schema,
                        projection.clone(),
                        tuples,
                        executor.parameters().to_vec(),
                    )
                    .with_timeout(executor.timeout_ctx()),
                ));
            }
        }
        let materialized_predicate = predicate
            .as_ref()
            .map(|pred| executor.materialize_subqueries(pred))
            .transpose()?;

        // First, check if this table name is a CTE reference
        if let Some(cte_data) = executor.get_cte(table_name) {
            // Return the materialized CTE data with filter applied
            let mut schema_with_source = (*cte_data.schema).clone();
            for col in &mut schema_with_source.columns {
                col.source_table = Some(source_name.clone());
                col.source_table_name = Some(table_name.clone());
            }

            // R3.5 item 5: filter against the Arc-shared materialization,
            // cloning only the rows that pass the predicate; without a
            // predicate, serve the shared materialization directly.
            let schema_arc = Arc::new(schema_with_source);
            let scan_op: Box<dyn PhysicalOperator> = if let Some(pred) = &materialized_predicate {
                let tuples = filter_shared_tuples_with_evaluator(
                    &cte_data.tuples,
                    schema_arc.clone(),
                    pred,
                    executor.parameters(),
                )?;
                Box::new(
                    ScanOperator::new(
                        table_name.clone(),
                        schema_arc.clone(),
                        projection.clone(),
                        tuples,
                        executor.parameters().to_vec(),
                    )
                    .with_timeout(executor.timeout_ctx()),
                )
            } else {
                Box::new(
                    ScanOperator::new_shared(
                        table_name.clone(),
                        schema_arc.clone(),
                        projection.clone(),
                        Arc::clone(&cte_data.tuples),
                        executor.parameters().to_vec(),
                    )
                    .with_timeout(executor.timeout_ctx()),
                )
            };

            return Ok(scan_op);
        }

        use crate::sql::phase3::SystemViewRegistry;
        let registry = SystemViewRegistry::shared();
        let dictionary_name = crate::sql::dict::reserved::canonical_scan_target(table_name).unwrap_or(table_name);
        if registry.is_system_view(dictionary_name)
            && crate::sql::dict::reserved::names_dictionary_view_in(table_name, executor.storage())
        {
            let storage = executor
                .storage()
                .ok_or_else(|| Error::query_execution("system view requires storage context".to_string()))?;
            let mut schema = registry
                .get_schema(dictionary_name)
                .cloned()
                .unwrap_or_else(|| Schema { columns: vec![] });
            for col in &mut schema.columns {
                col.source_table = Some(source_name.clone());
                col.source_table_name = Some(dictionary_name.to_string());
            }
            let schema_arc = Arc::new(schema);
            let filtered_columns_table = if dictionary_name == "information_schema.columns" {
                materialized_predicate.as_ref().and_then(|predicate| {
                    exact_information_schema_table_name(
                        predicate,
                        dictionary_name,
                        alias.as_deref(),
                        executor.parameters(),
                    )
                })
            } else {
                None
            };
            let dict_context = crate::sql::dict::DictContext::for_engine(storage);
            let tuples = match filtered_columns_table.as_deref() {
                Some(table_filter) => {
                    registry.execute_information_schema_columns_for_table(&dict_context, table_filter)?
                }
                None => registry.execute(dictionary_name, &dict_context)?,
            };
            let tuples = if let Some(pred) = &materialized_predicate {
                filter_tuples_with_evaluator(tuples, schema_arc.clone(), pred, executor.parameters())?
            } else {
                tuples
            };
            return Ok(Box::new(
                ScanOperator::new(
                    table_name.clone(),
                    schema_arc,
                    projection.clone(),
                    tuples,
                    executor.parameters().to_vec(),
                )
                .with_timeout(executor.timeout_ctx()),
            ));
        }

        // Fetch actual schema from storage and scan table with filtering
        let mut row_projection_applied = false;
        let (actual_schema, tuples) = if let Some(storage) = executor.storage() {
            let catalog = storage.catalog();
            let mv_catalog = storage.mv_catalog();

            // First check if it's a materialized view
            let (schema, actual_table_name) = if mv_catalog.view_exists(table_name)? {
                let mv_data_table = crate::storage::MaterializedViewCatalog::mv_data_table_name(table_name);

                // Check if MV data table exists (view has been refreshed)
                if !catalog.table_exists(&mv_data_table)? {
                    return Err(Error::query_execution(format!(
                        "Materialized view '{}' exists but has never been refreshed. Run: REFRESH MATERIALIZED VIEW {}",
                        table_name, table_name
                    )));
                }

                (catalog.get_table_schema(&mv_data_table)?, mv_data_table)
            } else if !matches!(
                as_of,
                None | Some(crate::sql::logical_plan::AsOfClause::Now)
                    | Some(crate::sql::logical_plan::AsOfClause::VersionsBetween { .. })
            ) {
                ((**plan_schema).clone(), table_name.clone())
            } else {
                // Not an MV, try regular table
                match catalog.get_table_schema(table_name) {
                    Ok(schema) => (schema, table_name.clone()),
                    Err(e) => return Err(e),
                }
            };
            refuse_plan_of_another_layout(storage, table_name, &actual_table_name, plan_schema, &schema)?;
            #[cfg(test)]
            after_scan_layout_check(table_name)?;

            // Analyze the predicate for storage-level pushdown
            let analyzed_predicates = if let Some(ref pred) = materialized_predicate {
                storage
                    .predicate_pushdown()
                    .analyze_predicate(pred, &schema, executor.parameters())
            } else {
                Vec::new()
            };
            // W1.4 review: `can_push_predicate` now accepts `(Column, Parameter)`,
            // so a conjunct can carry a `$n` whose index is out of range of the
            // bound params (e.g. `WHERE note = $2` with one param). At runtime
            // `resolve_pushdown_value` returns None, `extract_comparison` drops
            // that conjunct, and `analyzed_predicates` ends up SHORTER than the
            // predicate — a (possibly empty) set that `storage_predicates_are_sql_safe`
            // calls vacuously safe, which would skip the evaluator re-filter below
            // and return the dropped conjunct's rows unfiltered. Extraction yields
            // at most one `AnalyzedPredicate` per And-flattened conjunct, so fewer
            // analyzed than conjuncts means a conjunct was silently dropped: treat
            // the pushdown as unsafe so the re-filter re-applies the FULL predicate
            // (reproducing the pre-widening `Parameter $n not provided` error, and
            // healing latent extract_* misses like a non-string LIKE pattern). A
            // no-op for fully-resolvable plans, where every conjunct extracts.
            let extraction_complete = match materialized_predicate {
                Some(ref pred) => {
                    let mut conjuncts = Vec::new();
                    flatten_and(pred, &mut conjuncts);
                    analyzed_predicates.len() == conjuncts.len()
                }
                None => true,
            };
            let storage_predicates_safe =
                extraction_complete && storage_predicates_are_sql_safe(&schema, &analyzed_predicates);
            let pushed_predicates = if storage_predicates_safe {
                analyzed_predicates.as_slice()
            } else {
                &[]
            };

            tracing::debug!(
                "FilteredScan on table '{}': analyzed {} predicates for pushdown",
                table_name,
                analyzed_predicates.len()
            );

            // Handle time-travel or transactional queries with filtered scan
            let tuples = if let Some(txn) = transaction_for_scan(executor, as_of.as_ref()) {
                // Transactional scan (W2.5 fast-outs to a direct current-`data:`
                // read for tables unchanged since the txn snapshot), then apply
                // the same storage-level pushdown filtering.
                let merged_tuples =
                    txn_base_tuples(storage, txn, &actual_table_name, table_name, &schema, as_of.is_none())?;

                // sprinter 6bc4a4040eb7 (B2): a branch's rows are not main's —
                // filter them without main's bloom / zone-map pruning.
                if storage.is_branch_active() {
                    storage.predicate_pushdown().filter_without_pruning(
                        &actual_table_name,
                        merged_tuples,
                        pushed_predicates,
                        &schema,
                        None,
                    )
                } else {
                    storage.predicate_pushdown().scan_with_pushdown(
                        &actual_table_name,
                        merged_tuples,
                        pushed_predicates,
                        &schema,
                        None,
                    )
                }
            } else if let Some(as_of_clause) = as_of {
                let as_of_clause = &evaluate_as_of_anchor(as_of_clause, executor.parameters())?;
                // P0#1: AS OF requires version history (see above).
                if !storage.time_travel_enabled() {
                    return Err(crate::Error::query_execution(
                        "AS OF / time-travel queries require time_travel_enabled = true",
                    ));
                }
                tracing::debug!(
                    "Time-travel FilteredScan on table '{}' with AS OF clause: {:?}",
                    table_name,
                    as_of_clause
                );

                let snapshot_mgr = storage.snapshot_manager();

                let versions_range = match as_of_clause {
                    crate::sql::logical_plan::AsOfClause::VersionsBetween { start, end } => {
                        storage.refuse_statement_on_branch("SELECT … VERSIONS BETWEEN")?;
                        Some((
                            snapshot_mgr.resolve_timestamp_for_range(start, true)?,
                            snapshot_mgr.resolve_timestamp_for_range(end, false)?,
                        ))
                    }
                    _ => None,
                };

                // R4.3: pin the snapshot so the version GC cannot advance
                // past it while this statement reads version history. For a
                // range it is the LOW end that must not be collected.
                let pin_ts = match versions_range {
                    Some((start_ts, _)) => start_ts,
                    None => snapshot_mgr.resolve_as_of(as_of_clause)?,
                };
                let _gc_pin = storage.pin_historical_snapshot(pin_ts)?;

                // Scan at historical snapshot (or across the version range),
                // then apply filtering.
                let base_tuples = if let Some((start_ts, end_ts)) = versions_range {
                    storage.scan_versions_between_tuples(&actual_table_name, start_ts, end_ts, schema.columns.len())?
                } else if let Some(view) = storage.branch_view()? {
                    let base_tuples = view.scan_at_snapshot(&actual_table_name, &schema, pin_ts)?;
                    storage.predicate_pushdown().filter_without_pruning(
                        &actual_table_name,
                        base_tuples,
                        pushed_predicates,
                        &schema,
                        None,
                    )
                } else if storage_predicates_safe && !pushed_predicates.is_empty() {
                    let filter_preds =
                        crate::storage::predicate_pushdown::PredicatePushdownManager::compile_filter_predicates(
                            pushed_predicates,
                        );
                    if filter_preds.len() == pushed_predicates.len() {
                        let mut pred_fn = |tuple: &Tuple| -> Result<bool> {
                            Ok(filter_preds.iter().all(|fp| {
                                tuple
                                    .values
                                    .get(fp.column_index)
                                    .is_some_and(|v| fp.evaluate(v))
                            }))
                        };
                        storage.scan_table_at_snapshot_filtered(&actual_table_name, pin_ts, Some(&mut pred_fn))?
                    } else {
                        let base_tuples = storage.scan_table_at_snapshot(&actual_table_name, pin_ts)?;
                        storage.predicate_pushdown().filter_without_pruning(
                            &actual_table_name,
                            base_tuples,
                            pushed_predicates,
                            &schema,
                            None,
                        )
                    }
                } else if let Some(pred) = materialized_predicate
                    .as_ref()
                    .filter(|p| !Executor::expr_contains_subquery(p))
                {
                    let eval_schema = Arc::new(schema_with_source(&schema, source_name, table_name));
                    let evaluator = crate::sql::Evaluator::with_parameters(eval_schema, executor.parameters().to_vec());
                    let bound = evaluator.bind(pred.clone());
                    let mut pred_fn = |tuple: &Tuple| -> Result<bool> {
                        match evaluator.evaluate(&bound, tuple)? {
                            Value::Boolean(true) => Ok(true),
                            Value::Boolean(false) | Value::Null => Ok(false),
                            other => Err(Error::query_execution(format!(
                                "Filter predicate must evaluate to boolean, got: {:?}",
                                other
                            ))),
                        }
                    };
                    storage.scan_table_at_snapshot_filtered(&actual_table_name, pin_ts, Some(&mut pred_fn))?
                } else {
                    storage.scan_table_at_snapshot(&actual_table_name, pin_ts)?
                };

                // Apply storage-level filtering. For VERSIONS BETWEEN, avoid
                // current-table bloom/zone-map pruning which can drop older row values.
                if versions_range.is_some() {
                    storage.predicate_pushdown().filter_without_pruning(
                        &actual_table_name,
                        base_tuples,
                        pushed_predicates,
                        &schema,
                        None,
                    )
                } else {
                    storage.predicate_pushdown().scan_with_pushdown(
                        &actual_table_name,
                        base_tuples,
                        pushed_predicates,
                        &schema,
                        None, // No limit at storage level
                    )
                }
            } else {
                // Normal filtered scan (current data) with branch isolation
                let decode_hint = executor.scan_decode_hint_for(table_name);
                let mut columnar_predicates_applied = false;
                let mut row_predicates_applied = false;
                let base_tuples = if actual_table_name == *table_name {
                    if let Some(columns) = columnar_scan_columns_with_predicates(
                        &schema,
                        projection.as_ref(),
                        decode_hint,
                        pushed_predicates,
                    ) {
                        let apply_columnar_predicates = should_apply_columnar_predicates(pushed_predicates);
                        columnar_predicates_applied = apply_columnar_predicates && !storage.is_branch_active();
                        let pushed_predicates = if apply_columnar_predicates {
                            pushed_predicates
                        } else {
                            &[]
                        };
                        let projected_columnar = if apply_columnar_predicates {
                            projection.as_deref().and_then(|projection| {
                                storage
                                    .scan_table_with_schema_columnar_projected_filtered(
                                        &actual_table_name,
                                        &schema,
                                        projection,
                                        pushed_predicates,
                                    )
                                    .transpose()
                            })
                        } else {
                            None
                        };
                        if let Some(projected) = projected_columnar.transpose()? {
                            columnar_predicates_applied = true;
                            row_projection_applied = true;
                            projected
                        } else {
                            storage.scan_table_branch_aware_with_schema_columnar_columns_filtered(
                                &actual_table_name,
                                &schema,
                                &columns,
                                pushed_predicates,
                            )?
                        }
                    } else if !pushed_predicates.is_empty() || (extraction_complete && !analyzed_predicates.is_empty())
                    {
                        let smfi_preds = if !pushed_predicates.is_empty() {
                            pushed_predicates
                        } else {
                            analyzed_predicates.as_slice()
                        };
                        let smfi_accelerated: Option<Vec<Tuple>> = if !storage.is_branch_active()
                            && executor.transaction().is_none()
                        {
                            storage.implicit_smfi().observe_and_maybe_prepare_scan(
                                storage,
                                &actual_table_name,
                                &schema,
                                smfi_preds,
                            );
                            if let Some((smfi_stamp, smfi_plan)) =
                                storage
                                    .implicit_smfi()
                                    .try_plan_scan(storage, &actual_table_name, &schema, smfi_preds)
                            {
                                match smfi_plan {
                                    crate::storage::implicit_smfi::SmfiScanPlan::Empty => {
                                        (crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(
                                            storage,
                                            &actual_table_name,
                                        ) == Some(smfi_stamp))
                                        .then(Vec::new)
                                    }
                                    crate::storage::implicit_smfi::SmfiScanPlan::CandidateRowIds(cands) => {
                                        let batch_cols: Option<Vec<usize>> = (cands.len() <= 256)
                                            .then(|| match decode_hint {
                                                Some(ScanDecodeHint::Columns(cols)) => Some(cols.clone()),
                                                Some(ScanDecodeHint::Prefix(prefix_len)) => {
                                                    Some((0..*prefix_len).collect())
                                                }
                                                None => None,
                                            })
                                            .flatten()
                                            .and_then(|mut cols| {
                                                cols.sort_unstable();
                                                cols.dedup();
                                                let all_default = !cols.is_empty()
                                                    && cols.len() < schema.columns.len()
                                                    && cols.iter().all(|&idx| {
                                                        schema.columns.get(idx).is_some_and(|c| {
                                                            c.storage_mode == crate::ColumnStorageMode::Default
                                                        })
                                                    });
                                                all_default.then_some(cols)
                                            });
                                        let fetched = if let Some(cols) = batch_cols.as_deref() {
                                            storage
                                                .get_rows_by_ids_projected_batch_with_const(
                                                    &actual_table_name,
                                                    &cands,
                                                    &schema,
                                                    Some(cols),
                                                    None,
                                                    None,
                                                )?
                                                .into_iter()
                                                .flatten()
                                                .collect()
                                        } else {
                                            let mut rows = Vec::with_capacity(cands.len());
                                            for rid in cands {
                                                if let Some(t) = fetch_row_with_decode_hint(
                                                    storage,
                                                    &actual_table_name,
                                                    rid,
                                                    &schema,
                                                    decode_hint,
                                                )? {
                                                    rows.push(t);
                                                }
                                            }
                                            rows
                                        };
                                        (crate::storage::implicit_smfi::ImplicitSmfiManager::current_clean_stamp(
                                            storage,
                                            &actual_table_name,
                                        ) == Some(smfi_stamp))
                                        .then_some(fetched)
                                    }
                                }
                            } else {
                                None
                            }
                        } else {
                            None
                        };

                        if let Some(smfi_tuples) = smfi_accelerated {
                            smfi_tuples
                        } else if let Some(gin_cands) = (!storage.is_branch_active()
                            && executor.transaction().is_none()
                            && !storage.has_uncommitted_writes_for_table(&actual_table_name))
                        .then(|| {
                            materialized_predicate.as_ref().and_then(|pred| {
                                storage.gin_indexes().candidate_row_ids_for_predicate(
                                    &actual_table_name,
                                    pred,
                                    &schema,
                                    executor.parameters(),
                                )
                            })
                        })
                        .flatten()
                        {
                            let mut rows = Vec::with_capacity(gin_cands.len());
                            for rid in gin_cands {
                                if let Some(t) = fetch_row_with_decode_hint(
                                    storage,
                                    &actual_table_name,
                                    rid,
                                    &schema,
                                    decode_hint,
                                )? {
                                    rows.push(t);
                                }
                            }
                            rows
                        } else {
                            let selected_columns: Option<Vec<usize>> = match decode_hint {
                                Some(ScanDecodeHint::Prefix(prefix_len)) => Some((0..*prefix_len).collect()),
                                Some(ScanDecodeHint::Columns(columns)) => Some(columns.clone()),
                                None => None,
                            };
                            let projected_filtered = if storage_predicates_safe || materialized_predicate.is_none() {
                                if let Some(projection) = projection.as_deref() {
                                    storage.scan_table_with_schema_projected_filtered(
                                        &actual_table_name,
                                        &schema,
                                        projection,
                                        pushed_predicates,
                                    )?
                                } else {
                                    None
                                }
                            } else {
                                None
                            };
                            if let Some(projected) = projected_filtered {
                                row_predicates_applied = true;
                                row_projection_applied = true;
                                projected
                            } else if let Some(tuples) = storage.scan_table_with_schema_columns_filtered(
                                &actual_table_name,
                                &schema,
                                selected_columns.as_deref(),
                                pushed_predicates,
                            )? {
                                row_predicates_applied = true;
                                tuples
                            } else {
                                match decode_hint {
                                    Some(ScanDecodeHint::Prefix(prefix_len)) => storage
                                        .scan_table_branch_aware_with_schema_prefix(
                                            &actual_table_name,
                                            &schema,
                                            *prefix_len,
                                        )?,
                                    Some(ScanDecodeHint::Columns(columns)) => storage
                                        .scan_table_branch_aware_with_schema_columns(
                                            &actual_table_name,
                                            &schema,
                                            columns,
                                        )?,
                                    _ => storage.scan_table_branch_aware_with_schema(&actual_table_name, &schema)?,
                                }
                            }
                        }
                    } else if let Some(gin_cands) = (!storage.is_branch_active()
                        && executor.transaction().is_none()
                        && !storage.has_uncommitted_writes_for_table(&actual_table_name))
                    .then(|| {
                        materialized_predicate.as_ref().and_then(|pred| {
                            storage.gin_indexes().candidate_row_ids_for_predicate(
                                &actual_table_name,
                                pred,
                                &schema,
                                executor.parameters(),
                            )
                        })
                    })
                    .flatten()
                    {
                        let mut rows = Vec::with_capacity(gin_cands.len());
                        for rid in gin_cands {
                            if let Some(t) =
                                fetch_row_with_decode_hint(storage, &actual_table_name, rid, &schema, decode_hint)?
                            {
                                rows.push(t);
                            }
                        }
                        rows
                    } else {
                        match decode_hint {
                            Some(ScanDecodeHint::Prefix(prefix_len)) => storage
                                .scan_table_branch_aware_with_schema_prefix(&actual_table_name, &schema, *prefix_len)?,
                            Some(ScanDecodeHint::Columns(columns)) => storage
                                .scan_table_branch_aware_with_schema_columns(&actual_table_name, &schema, columns)?,
                            _ => storage.scan_table_branch_aware_with_schema(&actual_table_name, &schema)?,
                        }
                    }
                } else {
                    storage.scan_table_branch_aware_with_schema(&actual_table_name, &schema)?
                };

                // Apply storage-level filtering through predicate pushdown manager
                if columnar_predicates_applied || row_predicates_applied {
                    base_tuples
                } else if storage.is_branch_active() {
                    // sprinter 6bc4a4040eb7 (B2): the branch view's rows —
                    // main's bloom filters and zone maps do not describe them.
                    storage.predicate_pushdown().filter_without_pruning(
                        &actual_table_name,
                        base_tuples,
                        pushed_predicates,
                        &schema,
                        None,
                    )
                } else {
                    storage.predicate_pushdown().scan_with_pushdown(
                        &actual_table_name,
                        base_tuples,
                        pushed_predicates,
                        &schema,
                        None, // No limit at storage level
                    )
                }
            };

            tracing::debug!("FilteredScan returned {} tuples after predicate pushdown", tuples.len());

            // Set source_table (alias) and source_table_name (actual) on each column for JOIN disambiguation
            // This allows both `e.name` (alias) and `employees.name` (full name) syntax in queries
            let scan_columns: Vec<_> = if row_projection_applied {
                projection
                    .as_deref()
                    .unwrap_or(&[])
                    .iter()
                    .filter_map(|&idx| schema.columns.get(idx).cloned())
                    .collect()
            } else {
                schema.columns.clone()
            };
            let schema_with_source = Schema {
                columns: scan_columns
                    .into_iter()
                    .map(|mut col| {
                        col.source_table = Some(source_name.clone());
                        col.source_table_name = Some(table_name.clone());
                        col
                    })
                    .collect(),
            };
            let actual_schema = Arc::new(schema_with_source);
            let tuples = if !storage_predicates_safe {
                if let Some(pred) = &materialized_predicate {
                    filter_tuples_with_evaluator(tuples, actual_schema.clone(), pred, executor.parameters())?
                } else {
                    tuples
                }
            } else {
                tuples
            };
            if let Some(txn) = transaction_for_scan(executor, as_of.as_ref()) {
                if let Some(ser) = txn.serializable_txn() {
                    if let Some(view) = storage.branch_view()? {
                        ser.record_whole(view.branch_id(), &actual_table_name, true);
                    } else if actual_table_name != *table_name {
                        ser.record_whole(crate::storage::table_locks::MAIN_LEVEL, &actual_table_name, false);
                    } else {
                        let matched: Option<Vec<u64>> =
                            (tuples.len() <= 256).then(|| tuples.iter().filter_map(|t| t.row_id).collect());
                        ser.record_filter(
                            crate::storage::table_locks::MAIN_LEVEL,
                            &actual_table_name,
                            &schema,
                            materialized_predicate.as_ref(),
                            executor.parameters(),
                            matched.as_deref(),
                            false,
                        );
                    }
                }
            }
            (actual_schema, tuples)
        } else {
            // No storage, use placeholder schema from plan
            (plan_schema.clone(), Vec::new())
        };

        Ok(Box::new(
            ScanOperator::new(
                table_name.clone(),
                actual_schema,
                if row_projection_applied {
                    None
                } else {
                    projection.clone()
                },
                tuples,
                executor.parameters().to_vec(),
            )
            .with_timeout(executor.timeout_ctx()),
        ))
    } else {
        Err(Error::query_execution("Expected FilteredScan plan node"))
    }
}

/// Generate series operator
///
/// Produces sequential integer values from start to stop (inclusive),
/// with an optional step value. Implements PostgreSQL's `generate_series` function.
///
/// Examples:
/// - `generate_series(1, 5)` produces: 1, 2, 3, 4, 5
/// - `generate_series(1, 10, 2)` produces: 1, 3, 5, 7, 9
/// - `generate_series(5, 1, -1)` produces: 5, 4, 3, 2, 1
pub struct GenerateSeriesOperator {
    /// Current value in the series
    current: i64,
    /// End value (inclusive)
    stop: i64,
    /// Step increment
    step: i64,
    /// Whether the series has been exhausted
    exhausted: bool,
    /// Output schema
    schema: Arc<Schema>,
}

impl GenerateSeriesOperator {
    /// Create a new generate_series operator
    pub fn new(start: i64, stop: i64, step: i64, schema: Arc<Schema>) -> Self {
        // Series is immediately exhausted if step direction doesn't match range direction
        let exhausted = match step.cmp(&0) {
            std::cmp::Ordering::Equal => true, // Zero step would be infinite loop
            std::cmp::Ordering::Greater => start > stop,
            std::cmp::Ordering::Less => start < stop,
        };

        Self {
            current: start,
            stop,
            step,
            exhausted,
            schema,
        }
    }
}

impl PhysicalOperator for GenerateSeriesOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        if self.exhausted {
            return Ok(None);
        }

        let value = self.current;

        // Advance to next value
        self.current = self.current.saturating_add(self.step);

        // Check if we've passed the stop value
        if self.step > 0 && self.current > self.stop {
            self.exhausted = true;
        } else if self.step < 0 && self.current < self.stop {
            self.exhausted = true;
        }

        Ok(Some(Tuple::new(vec![crate::Value::Int8(value)])))
    }

    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

/// Unnest operator
///
/// Expands an array expression into a set of rows.
/// Implements PostgreSQL's `unnest` function.
pub struct UnnestOperator {
    /// Pre-materialized values to return
    values: Vec<crate::Value>,
    /// Current index
    current_index: usize,
    /// Output schema
    schema: Arc<Schema>,
}

impl UnnestOperator {
    /// Create a new unnest operator from pre-evaluated values
    pub fn new(values: Vec<crate::Value>, schema: Arc<Schema>) -> Self {
        Self {
            values,
            current_index: 0,
            schema,
        }
    }
}

impl PhysicalOperator for UnnestOperator {
    fn next(&mut self) -> Result<Option<Tuple>> {
        if self.current_index >= self.values.len() {
            return Ok(None);
        }

        let value = self
            .values
            .get(self.current_index)
            .cloned()
            .ok_or_else(|| Error::query_execution("Unnest index out of bounds"))?;
        self.current_index += 1;

        Ok(Some(Tuple::new(vec![value])))
    }

    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

/// Build a table function schema with source table information
///
/// `column_alias` is the explicit output-column rename from
/// `FROM generate_series(1, 10) g(i)` (the `i`). Priority #6 of the
/// pgrust-corpus diagnosis: previously always dropped, so the schema's
/// column stayed named after the function itself and a `SELECT i FROM
/// ... g(i)` referencing the aliased name failed with "Column 'i' not
/// found in schema".
#[cold]
#[inline(never)]
fn build_table_function_schema(col_name: &str, alias: &Option<String>, column_alias: &Option<String>) -> Arc<Schema> {
    let source_name = alias.as_deref().unwrap_or(col_name);
    // PostgreSQL: a table function returning one scalar column names that column
    // after the explicit column list if given (`g(i)` -> `i`), else after the
    // table alias (`AS g` -> `g`), else after the function (`generate_series`).
    // Before v4.31 the alias only became the source-table name, so
    // `SELECT g FROM generate_series(1, 3) AS g` failed with "Column 'g' not
    // found" (PGConf.Brasil #10).
    let output_col_name = column_alias.as_deref().or(alias.as_deref()).unwrap_or(col_name);
    Arc::new(Schema {
        columns: vec![crate::Column {
            name: output_col_name.to_string(),
            data_type: crate::DataType::Int8,
            nullable: false,
            primary_key: false,
            source_table: Some(source_name.to_string()),
            source_table_name: Some(col_name.to_string()),
            default_expr: None,
            unique: false,
            storage_mode: crate::ColumnStorageMode::Default,
        }],
    })
}

/// Evaluate a LogicalExpr argument to an i64 value for table functions
fn eval_table_function_arg(expr: &crate::sql::LogicalExpr, params: &[crate::Value]) -> Result<i64> {
    use crate::sql::LogicalExpr;
    match expr {
        LogicalExpr::Literal(crate::Value::Int4(v)) => Ok(i64::from(*v)),
        LogicalExpr::Literal(crate::Value::Int8(v)) => Ok(*v),
        LogicalExpr::Literal(crate::Value::Int2(v)) => Ok(i64::from(*v)),
        LogicalExpr::Literal(crate::Value::Float4(v)) => Ok(*v as i64),
        LogicalExpr::Literal(crate::Value::Float8(v)) => Ok(*v as i64),
        LogicalExpr::UnaryExpr {
            op: crate::sql::UnaryOperator::Minus,
            expr: inner,
        } => {
            let val = eval_table_function_arg(inner, params)?;
            Ok(-val)
        }
        LogicalExpr::Parameter { index } => {
            if *index == 0 || *index > params.len() {
                return Err(Error::query_execution(format!("Parameter ${} out of range", index)));
            }
            // Safety: index validated in range 1..=params.len() above
            #[allow(clippy::indexing_slicing)]
            match &params[*index - 1] {
                crate::Value::Int4(v) => Ok(i64::from(*v)),
                crate::Value::Int8(v) => Ok(*v),
                crate::Value::Int2(v) => Ok(i64::from(*v)),
                other => Err(Error::query_execution(format!(
                    "Expected integer parameter for table function, got {:?}",
                    other
                ))),
            }
        }
        other => {
            let empty_schema = Arc::new(crate::Schema { columns: vec![] });
            let eval = crate::sql::Evaluator::with_parameters(empty_schema, params.to_vec());
            match eval.evaluate(other, &Tuple::new(vec![]))? {
                crate::Value::Int2(v) => Ok(i64::from(v)),
                crate::Value::Int4(v) => Ok(i64::from(v)),
                crate::Value::Int8(v) => Ok(v),
                crate::Value::Float4(v) => Ok(v as i64),
                crate::Value::Float8(v) => Ok(v as i64),
                v => Err(Error::query_execution(format!(
                    "Table function argument must evaluate to an integer, got {:?}",
                    v
                ))),
            }
        }
    }
}

/// Handle TableFunction logical plan node
///
/// `#[cold]`: table functions are rare next to the scan/filter/aggregate loops
/// that share this module; keeping this path out of the hot text keeps their
/// layout stable (measured: a code-size change here moved `group_by_status`
/// by ~8% with no semantic connection).
#[cold]
#[inline(never)]
pub(super) fn handle_table_function(executor: &Executor, plan: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
    if let LogicalPlan::TableFunction {
        function_name,
        args,
        alias,
        column_alias,
    } = plan
    {
        let decoded = crate::sql::procedural::srf::decode_column_alias(column_alias);
        let single_col_alias = decoded.single_alias.clone();
        let src_name = alias.clone().unwrap_or_else(|| function_name.clone());

        let base_op: Box<dyn PhysicalOperator> = match function_name.as_str() {
            "generate_series" => {
                if args.len() < 2 || args.len() > 3 {
                    return Err(Error::query_execution(
                        "generate_series requires 2 or 3 arguments: generate_series(start, stop[, step])",
                    ));
                }
                let params = executor.parameters();
                if args.len() == 3
                    && !matches!(
                        args.first(),
                        Some(crate::sql::LogicalExpr::Literal(
                            crate::Value::Int2(_) | crate::Value::Int4(_) | crate::Value::Int8(_)
                        ))
                    )
                {
                    let empty_schema = Arc::new(crate::Schema { columns: vec![] });
                    let eval = crate::sql::Evaluator::with_parameters(empty_schema, params.to_vec());
                    let empty_tuple = Tuple::new(vec![]);
                    let mut evaluated = Vec::with_capacity(args.len());
                    for arg in args {
                        evaluated.push(eval.evaluate(arg, &empty_tuple)?);
                    }
                    if let Some(res) = crate::sql::pg_compat_funcs::eval_temporal_generate_series(&evaluated) {
                        let (mut schema, rows) = res?;
                        let col_name = single_col_alias
                            .as_deref()
                            .or(alias.as_deref())
                            .unwrap_or("generate_series")
                            .to_string();
                        if let Some(first_col) = schema.columns.first_mut() {
                            first_col.name = col_name;
                            first_col.source_table = Some(src_name.clone());
                        }
                        if decoded.with_ordinality {
                            crate::sql::procedural::srf::append_ordinality_column(&mut schema, &src_name);
                            let ord_rows = crate::sql::procedural::srf::append_ordinality_values(rows);
                            return Ok(Box::new(MaterializedOperator::new(ord_rows, Arc::new(schema))));
                        }
                        return Ok(Box::new(MaterializedOperator::new(rows, Arc::new(schema))));
                    }
                }
                let start = eval_table_function_arg(
                    args.first()
                        .ok_or_else(|| Error::query_execution("Missing start argument"))?,
                    params,
                )?;
                let stop = eval_table_function_arg(
                    args.get(1)
                        .ok_or_else(|| Error::query_execution("Missing stop argument"))?,
                    params,
                )?;
                let step = if let Some(step_expr) = args.get(2) {
                    let s = eval_table_function_arg(step_expr, params)?;
                    if s == 0 {
                        return Err(Error::query_execution("generate_series step cannot be zero"));
                    }
                    s
                } else {
                    1
                };

                let schema = build_table_function_schema("generate_series", alias, &single_col_alias);
                Box::new(GenerateSeriesOperator::new(start, stop, step, schema))
            }
            "unnest" => {
                if args.is_empty() {
                    return Err(Error::query_execution("unnest requires at least one argument"));
                }
                let empty_schema = Arc::new(crate::Schema { columns: vec![] });
                let evaluator = crate::sql::Evaluator::with_parameters(empty_schema, executor.parameters().to_vec());
                let empty_tuple = Tuple::new(vec![]);
                let mut values = Vec::new();
                for arg in args {
                    match evaluator.evaluate(arg, &empty_tuple)? {
                        crate::Value::Array(arr) => {
                            values.extend(arr.into_iter());
                        }
                        crate::Value::Null => {}
                        v => {
                            values.push(v);
                        }
                    }
                }

                let schema = build_table_function_schema("unnest", alias, &single_col_alias);
                Box::new(UnnestOperator::new(values, schema))
            }
            // GH#40: the channels this session LISTENs on (committed ones:
            // a LISTEN inside an open block shows after its COMMIT), sorted.
            "pg_listening_channels" => {
                if !args.is_empty() {
                    return Err(Error::query_execution("pg_listening_channels takes no arguments"));
                }
                let values: Vec<crate::Value> = crate::notify::current_pid()
                    .map(|pid| crate::notify::hub().listening_channels(pid))
                    .unwrap_or_default()
                    .into_iter()
                    .map(crate::Value::String)
                    .collect();
                let mut schema =
                    (*build_table_function_schema("pg_listening_channels", alias, &single_col_alias)).clone();
                for column in &mut schema.columns {
                    column.data_type = crate::DataType::Text;
                }
                Box::new(UnnestOperator::new(values, Arc::new(schema)))
            }
            "json_each" | "json_each_text" | "jsonb_each" | "jsonb_each_text" => {
                let [arg] = args.as_slice() else {
                    return Err(Error::query_execution(format!(
                        "{function_name} requires exactly 1 argument"
                    )));
                };
                let empty_schema = Arc::new(crate::Schema { columns: vec![] });
                let evaluator = crate::sql::Evaluator::with_parameters(empty_schema, executor.parameters().to_vec());
                let val = evaluator.evaluate(arg, &Tuple::new(vec![]))?;
                let json_text = match val {
                    crate::Value::Null => None,
                    crate::Value::Json(s) | crate::Value::String(s) => Some(s),
                    other => {
                        return Err(Error::query_execution(format!(
                            "{function_name} argument must be JSON/JSONB, got {other:?}"
                        )));
                    }
                };
                let is_text = matches!(function_name.as_str(), "json_each_text" | "jsonb_each_text");
                let mut rows = Vec::new();
                if let Some(s) = json_text {
                    let parsed: serde_json::Value = serde_json::from_str(&s)
                        .map_err(|e| Error::query_execution(format!("invalid input syntax for type json: {e}")))?;
                    let obj = parsed.as_object().ok_or_else(|| {
                        Error::query_execution(format!("cannot call {function_name} on a non-object"))
                    })?;
                    for (k, v) in obj {
                        let out_val = if is_text {
                            match v {
                                serde_json::Value::Null => crate::Value::Null,
                                serde_json::Value::String(text) => crate::Value::String(text.clone()),
                                other => crate::Value::String(other.to_string()),
                            }
                        } else {
                            crate::Value::Json(v.to_string())
                        };
                        rows.push(Tuple::new(vec![crate::Value::String(k.clone()), out_val]));
                    }
                }
                let val_type = match function_name.as_str() {
                    "json_each" => crate::DataType::Json,
                    "jsonb_each" => crate::DataType::Jsonb,
                    _ => crate::DataType::Text,
                };
                let schema = crate::Schema {
                    columns: vec![
                        crate::Column::new("key", crate::DataType::Text).with_source_table(&src_name),
                        crate::Column::new("value", val_type).with_source_table(&src_name),
                    ],
                };
                Box::new(MaterializedOperator::new(rows, Arc::new(schema)))
            }
            "jsonb_path_query" => {
                let empty_schema = Arc::new(crate::Schema { columns: vec![] });
                let evaluator = crate::sql::Evaluator::with_parameters(empty_schema, executor.parameters().to_vec());
                let empty_tuple = Tuple::new(vec![]);
                let mut arg_values = Vec::with_capacity(args.len());
                for arg in args {
                    let materialized = executor.materialize_subqueries(arg)?;
                    arg_values.push(evaluator.evaluate(&materialized, &empty_tuple)?);
                }
                let rows = match crate::sql::json_sql_std::eval_pg_jsonpath_items(&arg_values, "jsonb_path_query")? {
                    Some((items, _)) => items
                        .into_iter()
                        .map(|v| Tuple::new(vec![crate::Value::Json(v.to_string())]))
                        .collect(),
                    None => Vec::new(),
                };
                let mut schema = (*build_table_function_schema("jsonb_path_query", alias, &single_col_alias)).clone();
                for column in &mut schema.columns {
                    column.data_type = crate::DataType::Jsonb;
                    column.nullable = true;
                }
                Box::new(MaterializedOperator::new(rows, Arc::new(schema)))
            }
            "pg_partition_tree" => {
                let storage = executor
                    .storage()
                    .ok_or_else(|| Error::execution("No storage engine available"))?;
                let empty_schema = Arc::new(crate::Schema { columns: vec![] });
                let evaluator = crate::sql::Evaluator::with_parameters(empty_schema, executor.parameters().to_vec());
                let arg_val = match args.first() {
                    Some(arg) => {
                        let materialized = executor.materialize_subqueries(arg)?;
                        Some(evaluator.evaluate(&materialized, &Tuple::new(vec![]))?)
                    }
                    None => {
                        return Err(Error::query_execution(
                            "pg_partition_tree requires exactly 1 argument",
                        ));
                    }
                };
                let rows = crate::sql::partition::partition_tree_rows(storage, arg_val.as_ref())?;
                let schema = crate::Schema {
                    columns: vec![
                        crate::Column::new("relid", crate::DataType::Int4).with_source_table(&src_name),
                        crate::Column::new("parentrelid", crate::DataType::Int4).with_source_table(&src_name),
                        crate::Column::new("isleaf", crate::DataType::Boolean).with_source_table(&src_name),
                        crate::Column::new("level", crate::DataType::Int4).with_source_table(&src_name),
                    ],
                };
                Box::new(MaterializedOperator::new(rows, Arc::new(schema)))
            }
            "pg_partition_ancestors" => {
                let storage = executor
                    .storage()
                    .ok_or_else(|| Error::execution("No storage engine available"))?;
                let empty_schema = Arc::new(crate::Schema { columns: vec![] });
                let evaluator = crate::sql::Evaluator::with_parameters(empty_schema, executor.parameters().to_vec());
                let arg_val = match args.first() {
                    Some(arg) => {
                        let materialized = executor.materialize_subqueries(arg)?;
                        Some(evaluator.evaluate(&materialized, &Tuple::new(vec![]))?)
                    }
                    None => {
                        return Err(Error::query_execution(
                            "pg_partition_ancestors requires exactly 1 argument",
                        ));
                    }
                };
                let rows = crate::sql::partition::partition_ancestors_rows(storage, arg_val.as_ref())?;
                let schema = crate::Schema {
                    columns: vec![
                        crate::Column::new("relid", crate::DataType::Int4).with_source_table(&src_name),
                    ],
                };
                Box::new(MaterializedOperator::new(rows, Arc::new(schema)))
            }
            "pg_input_error_info" => {
                let empty_schema = Arc::new(crate::Schema { columns: vec![] });
                let evaluator = crate::sql::Evaluator::with_parameters(empty_schema, executor.parameters().to_vec());
                let empty_tuple = Tuple::new(vec![]);
                let mut arg_values = Vec::with_capacity(args.len());
                for arg in args {
                    let materialized = executor.materialize_subqueries(arg)?;
                    arg_values.push(evaluator.evaluate(&materialized, &empty_tuple)?);
                }
                let row = crate::sql::pg_compat_funcs::eval_pg_input_error_info_row(&arg_values)?;
                let schema = crate::Schema {
                    columns: vec![
                        crate::Column::new("message", crate::DataType::Text).with_source_table(&src_name),
                        crate::Column::new("detail", crate::DataType::Text).with_source_table(&src_name),
                        crate::Column::new("hint", crate::DataType::Text).with_source_table(&src_name),
                        crate::Column::new("sql_error_code", crate::DataType::Text).with_source_table(&src_name),
                    ],
                };
                Box::new(MaterializedOperator::new(vec![Tuple::new(row)], Arc::new(schema)))
            }
            "__hdb_json_table" | "json_table" => {
                let empty_schema = Arc::new(crate::Schema { columns: vec![] });
                let evaluator = crate::sql::Evaluator::with_parameters(empty_schema, executor.parameters().to_vec());
                let empty_tuple = Tuple::new(vec![]);
                let mut arg_values = Vec::with_capacity(args.len());
                for arg in args {
                    let materialized = executor.materialize_subqueries(arg)?;
                    arg_values.push(evaluator.evaluate(&materialized, &empty_tuple)?);
                }
                let (mut schema, rows) = crate::sql::json_sql_std::eval_json_table_rows(&arg_values)?;
                for col in &mut schema.columns {
                    col.source_table = Some(src_name.clone());
                }
                Box::new(MaterializedOperator::new(rows, Arc::new(schema)))
            }
            name if crate::sql::procedural::srf::is_show_routine_table_function(name) => {
                let storage = executor
                    .storage()
                    .ok_or_else(|| Error::execution("No storage engine available"))?;
                let rows =
                    crate::sql::procedural::srf::execute_show_routine(storage, name, args, executor.parameters())?;
                let schema = crate::sql::procedural::srf::show_routine_schema(name, alias.as_deref())
                    .ok_or_else(|| Error::query_execution(format!("Unknown table function: {name}")))?;
                Box::new(MaterializedOperator::new(rows, Arc::new(schema)))
            }
            name if crate::sql::branch_diff_functions::is_branch_diff_function(name) => {
                let storage = executor
                    .storage()
                    .ok_or_else(|| Error::execution("No storage engine available"))?;
                let rows = crate::sql::branch_diff_functions::rows(storage, name, args, executor.parameters())?;
                let schema = crate::sql::branch_diff_functions::schema(name, alias.as_deref())
                    .ok_or_else(|| Error::query_execution(format!("Unknown table function: {name}")))?;
                Box::new(MaterializedOperator::new(rows, Arc::new(schema)))
            }
            name if crate::sql::hybrid_search_fn::is_hybrid_search_function(name) => {
                let rows = crate::sql::hybrid_search_fn::execute(executor.storage(), args, executor.parameters())?;
                let schema = crate::sql::hybrid_search_fn::schema(name, alias.as_deref())
                    .ok_or_else(|| Error::query_execution(format!("Unknown table function: {name}")))?;
                Box::new(MaterializedOperator::new(rows, Arc::new(schema)))
            }
            name if crate::sql::graph_functions::is_graph_table_function(name) => {
                let rows = crate::sql::graph_functions::execute(executor.storage(), name, args, executor.parameters())?;
                let schema = crate::sql::graph_functions::schema(name, alias.as_deref())
                    .ok_or_else(|| Error::query_execution(format!("Unknown table function: {name}")))?;
                Box::new(MaterializedOperator::new(rows, Arc::new(schema)))
            }
            name if crate::sql::index_recommender::is_recommender_table_function(name) => {
                let rows = crate::sql::index_recommender::execute_srf(
                    executor.storage(),
                    args,
                    executor.parameters(),
                )?;
                let schema = crate::sql::index_recommender::srf_schema(name, alias.as_deref())
                    .ok_or_else(|| Error::query_execution(format!("Unknown table function: {name}")))?;
                Box::new(MaterializedOperator::new(rows, Arc::new(schema)))
            }
            _ => {
                let (rows, schema) = crate::sql::procedural::srf::execute_user_table_function(
                    executor,
                    function_name,
                    args,
                    alias.as_deref(),
                    &decoded,
                )?;
                return Ok(Box::new(MaterializedOperator::new(rows, Arc::new(schema))));
            }
        };

        if decoded.with_ordinality {
            let mut op = base_op;
            let mut schema = (*op.schema()).clone();
            crate::sql::procedural::srf::append_ordinality_column(&mut schema, &src_name);
            let mut rows = Vec::new();
            while let Some(tuple) = op.next()? {
                rows.push(tuple);
            }
            let ord_rows = crate::sql::procedural::srf::append_ordinality_values(rows);
            return Ok(Box::new(MaterializedOperator::new(ord_rows, Arc::new(schema))));
        }

        Ok(base_op)
    } else {
        Err(Error::query_execution("Expected TableFunction plan node"))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::Column;
    use crate::DataType;
    use crate::Value;

    /// The rows `sql` answers with, and how many rows a scan of a snapshot went over
    /// for them.
    fn rows_and_reads(
        db: &crate::EmbeddedDatabase,
        session: crate::session::SessionId,
        sql: &str,
    ) -> (Vec<i32>, usize) {
        crate::storage::SNAPSHOT_ROWS_READ.with(|count| count.set(0));
        let (rows, _) = db.query_with_columns_for_session(session, sql).unwrap();
        let ids = rows
            .iter()
            .map(|row| match row.values.first() {
                Some(Value::Int4(id)) => *id,
                other => unreachable!("{sql}: {other:?}"),
            })
            .collect();
        (ids, crate::storage::SNAPSHOT_ROWS_READ.with(std::cell::Cell::get))
    }

    /// A LIMIT that nothing sorts or filters reads the rows it needs and not the
    /// table, also in a transaction whose view is not the rows of now, and its pages
    /// fit together there.
    #[test]
    fn a_limit_in_a_transaction_does_not_read_the_whole_table() {
        const ROWS: usize = 3_000;
        let db = crate::EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE big (id INT PRIMARY KEY, v INT)").unwrap();
        db.execute(&format!(
            "INSERT INTO big SELECT g, g FROM generate_series(1, {ROWS}) g"
        ))
        .unwrap();

        // A snapshot that another transaction has gone past.
        let session = db
            .create_session("reader", crate::session::IsolationLevel::RepeatableRead)
            .unwrap();
        db.begin_transaction_for_session(session).unwrap();
        assert_eq!(rows_and_reads(&db, session, "SELECT id FROM big").0.len(), ROWS);
        db.execute("DELETE FROM big WHERE id = 1").unwrap();
        db.execute("INSERT INTO big VALUES (900000, 0)").unwrap();

        let (all, reads) = rows_and_reads(&db, session, "SELECT id FROM big");
        assert_eq!(all.len(), ROWS);
        assert!(reads >= ROWS - 1, "{reads}: the count of rows read is not kept");
        let mut paged = Vec::new();
        for page in 0..5 {
            let sql = format!("SELECT id FROM big LIMIT 10 OFFSET {}", page * 10);
            let (rows, reads) = rows_and_reads(&db, session, &sql);
            assert!(reads <= 60, "{sql}: {reads} rows read");
            paged.extend(rows);
        }
        assert_eq!(paged, all.iter().copied().take(50).collect::<Vec<_>>());
        for sql in ["SELECT * FROM big LIMIT 10", "SELECT DISTINCT id FROM big LIMIT 10"] {
            let (rows, reads) = rows_and_reads(&db, session, sql);
            assert_eq!(rows.len(), 10, "{sql}");
            assert!(reads <= 20, "{sql}: {reads} rows read");
        }
        // The row deleted since is one of the snapshot, and the new one is not.
        let (rows, _) = rows_and_reads(&db, session, "SELECT id FROM big LIMIT 100000");
        assert_eq!(rows, all);
        assert!(rows.contains(&1) && !rows.contains(&900_000));
        assert_eq!(
            rows_and_reads(&db, session, "SELECT id FROM big LIMIT 0").0,
            Vec::<i32>::new()
        );

        // Its own writes: what it deleted is out and what it added is in.
        db.execute_for_session(session, "DELETE FROM big WHERE id BETWEEN 2 AND 21")
            .unwrap();
        db.execute_for_session(session, "INSERT INTO big VALUES (800000, 0)")
            .unwrap();
        let (rows, reads) = rows_and_reads(&db, session, "SELECT id FROM big LIMIT 10");
        assert_eq!(rows.len(), 10);
        assert!(!rows.iter().any(|id| (2..=21).contains(id)), "{rows:?}");
        assert!(reads < ROWS / 2, "{reads} rows read");
        let (rows, _) = rows_and_reads(&db, session, "SELECT id FROM big LIMIT 100000");
        assert_eq!(rows.len(), ROWS - 20 + 1);
        assert!(rows.contains(&800_000));
        db.rollback_transaction_for_session(session).unwrap();
        db.destroy_session(session).unwrap();

        // The scan that AS OF uses.
        let now = db.storage.current_timestamp();
        crate::storage::SNAPSHOT_ROWS_READ.with(|count| count.set(0));
        let rows = db.storage.scan_first_at_snapshot("big", now, 10).unwrap();
        assert_eq!(rows.len(), 10);
        assert!(crate::storage::SNAPSHOT_ROWS_READ.with(std::cell::Cell::get) <= 20);
    }

    #[test]
    fn correlated_filtered_scan_binds_qualified_outer_rows_before_output_projection() {
        let db = crate::EmbeddedDatabase::new_in_memory().unwrap();
        for sql in [
            "CREATE TABLE customers (id INT PRIMARY KEY, name TEXT)",
            "CREATE TABLE orders (order_id INT PRIMARY KEY, customer_id INT)",
            "INSERT INTO customers VALUES (1,'a'),(2,'b'),(3,'c')",
            "INSERT INTO orders VALUES (10,1),(11,2),(12,NULL)",
        ] {
            db.execute(sql).unwrap();
        }
        let catalog = db.storage.catalog();
        let outer_schema = Arc::new(catalog.get_table_schema("customers").unwrap());
        let inner_schema = Arc::new(catalog.get_table_schema("orders").unwrap());
        let executor = Executor::with_storage(&db.storage);
        for negated in [false, true] {
            let subquery = LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Scan {
                    table_name: "orders".into(),
                    alias: Some("o".into()),
                    schema: inner_schema.clone(),
                    projection: None,
                    as_of: None,
                }),
                predicate: LogicalExpr::BinaryExpr {
                    left: Box::new(LogicalExpr::Column {
                        table: Some("o".into()),
                        name: "customer_id".into(),
                    }),
                    op: crate::sql::BinaryOperator::Eq,
                    right: Box::new(LogicalExpr::Column {
                        table: Some("c".into()),
                        name: "id".into(),
                    }),
                },
            };
            let exists = LogicalExpr::Exists {
                subquery: Box::new(subquery),
                negated,
            };
            let predicates = [
                exists.clone(),
                LogicalExpr::Cast {
                    expr: Box::new(exists.clone()),
                    data_type: DataType::Boolean,
                },
                LogicalExpr::ScalarFunction {
                    fun: "coalesce".into(),
                    args: vec![exists.clone(), LogicalExpr::Literal(Value::Boolean(false))],
                },
                LogicalExpr::InSet {
                    expr: Box::new(exists),
                    values: std::collections::HashSet::from([Value::Boolean(true)]),
                    negated: false,
                },
            ];
            for predicate in predicates {
                let plan = LogicalPlan::FilteredScan {
                    table_name: "customers".into(),
                    alias: Some("c".into()),
                    schema: outer_schema.clone(),
                    projection: Some(vec![1]),
                    predicate: Some(predicate),
                    as_of: None,
                };
                // Directly require the fused handler; the test cannot pass by an
                // optimizer declining the plan or choosing Filter(Scan) instead.
                let mut operator = handle_filtered_scan(&executor, &plan).unwrap();
                assert_eq!(operator.schema().columns.len(), 1);
                assert_eq!(operator.schema().columns.first().unwrap().name, "name");
                let mut rows = Vec::new();
                while let Some(row) = operator.next().unwrap() {
                    rows.push(row.values);
                }
                assert_eq!(
                    rows,
                    if negated {
                        vec![vec![Value::String("c".into())]]
                    } else {
                        vec![vec![Value::String("a".into())], vec![Value::String("b".into())]]
                    }
                );
            }
        }
    }

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema {
            columns: vec![
                Column {
                    name: "id".to_string(),
                    data_type: DataType::Int4,
                    nullable: false,
                    primary_key: true,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: crate::ColumnStorageMode::Default,
                },
                Column {
                    name: "k".to_string(),
                    data_type: DataType::Text,
                    nullable: true,
                    primary_key: false,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: crate::ColumnStorageMode::Default,
                },
                Column {
                    name: "payload".to_string(),
                    data_type: DataType::Text,
                    nullable: true,
                    primary_key: false,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: crate::ColumnStorageMode::Default,
                },
                Column {
                    name: "note".to_string(),
                    data_type: DataType::Text,
                    nullable: true,
                    primary_key: false,
                    source_table: None,
                    source_table_name: None,
                    default_expr: None,
                    unique: false,
                    storage_mode: crate::ColumnStorageMode::Default,
                },
            ],
        })
    }

    fn id_eq_seven() -> LogicalExpr {
        LogicalExpr::BinaryExpr {
            left: Box::new(LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }),
            op: crate::sql::logical_plan::BinaryOperator::Eq,
            right: Box::new(LogicalExpr::Literal(Value::Int4(7))),
        }
    }

    fn count_star() -> LogicalExpr {
        LogicalExpr::AggregateFunction {
            fun: crate::sql::logical_plan::AggregateFunction::Count,
            args: vec![LogicalExpr::Wildcard],
            distinct: false,
        }
    }

    fn col(table: &str, name: &str) -> LogicalExpr {
        LogicalExpr::Column {
            table: Some(table.to_string()),
            name: name.to_string(),
        }
    }

    fn eq(left: LogicalExpr, right: LogicalExpr) -> LogicalExpr {
        LogicalExpr::BinaryExpr {
            left: Box::new(left),
            op: crate::sql::logical_plan::BinaryOperator::Eq,
            right: Box::new(right),
        }
    }

    fn scan_with_alias(table_name: &str, alias: &str) -> LogicalPlan {
        LogicalPlan::Scan {
            table_name: table_name.to_string(),
            alias: Some(alias.to_string()),
            schema: test_schema(),
            projection: None,
            as_of: None,
        }
    }

    #[test]
    fn test_scan_operator_empty() {
        let schema = Arc::new(Schema {
            columns: vec![Column {
                name: "id".to_string(),
                data_type: DataType::Int4,
                nullable: false,
                primary_key: true,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            }],
        });

        let mut scan = ScanOperator::new("test".to_string(), schema.clone(), None, Vec::new(), Vec::new());
        assert!(scan.next().expect("Failed to execute scan").is_none());
    }

    #[test]
    fn filtered_scan_prefix_hint_includes_projection_and_predicate() {
        let schema = test_schema();
        let plan = LogicalPlan::FilteredScan {
            table_name: "w".to_string(),
            alias: None,
            schema,
            projection: Some(vec![1]),
            predicate: Some(id_eq_seven()),
            as_of: None,
        };

        assert_eq!(compute_scan_prefix_hint(&plan), Some(("w".to_string(), 2)));
    }

    #[test]
    fn filtered_scan_prefix_hint_widens_for_tail_projection() {
        let schema = test_schema();
        let plan = LogicalPlan::FilteredScan {
            table_name: "w".to_string(),
            alias: None,
            schema,
            projection: Some(vec![3]),
            predicate: Some(id_eq_seven()),
            as_of: None,
        };

        assert_eq!(compute_scan_prefix_hint(&plan), Some(("w".to_string(), 4)));
    }

    #[test]
    fn scan_prefix_hint_includes_scan_projection() {
        let schema = test_schema();
        let plan = LogicalPlan::Scan {
            table_name: "w".to_string(),
            alias: None,
            schema,
            projection: Some(vec![2]),
            as_of: None,
        };

        assert_eq!(compute_scan_prefix_hint(&plan), Some(("w".to_string(), 3)));
    }

    #[test]
    fn prefix_decode_gate_requires_meaningful_suffix_skip() {
        assert!(should_use_prefix_decode(0, 5));
        assert!(should_use_prefix_decode(2, 4));
        assert!(!should_use_prefix_decode(4, 5));
        assert!(!should_use_prefix_decode(5, 5));
    }

    #[test]
    fn selected_decode_hint_handles_sparse_later_columns() {
        let schema = test_schema();
        let plan = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Scan {
                table_name: "w".to_string(),
                alias: None,
                schema,
                projection: None,
                as_of: None,
            }),
            group_by: vec![LogicalExpr::Column {
                table: None,
                name: "note".to_string(),
            }],
            aggr_exprs: vec![LogicalExpr::AggregateFunction {
                fun: crate::sql::logical_plan::AggregateFunction::Sum,
                args: vec![LogicalExpr::Column {
                    table: None,
                    name: "payload".to_string(),
                }],
                distinct: false,
            }],
            having: None,
        };

        assert_eq!(
            compute_scan_decode_hint(&plan),
            Some(("w".to_string(), ScanDecodeHint::Columns(vec![2, 3])))
        );
    }

    #[test]
    fn selected_decode_hint_allows_two_skipped_columns() {
        assert!(should_use_selected_decode(&[0, 1, 3], 5));
    }

    #[test]
    fn join_decode_hints_resolve_qualified_columns_per_table() {
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(scan_with_alias("left_table", "l")),
                right: Box::new(scan_with_alias("right_table", "r")),
                join_type: crate::sql::JoinType::Inner,
                on: Some(eq(col("l", "id"), col("r", "id"))),
                lateral: false,
            }),
            exprs: vec![col("l", "k"), col("r", "note")],
            aliases: vec!["k".to_string(), "note".to_string()],
            distinct: false,
            distinct_on: None,
            source_alias: None,
        };

        assert_eq!(
            compute_scan_decode_hints(&plan),
            vec![
                ("left_table".to_string(), ScanDecodeHint::Prefix(2)),
                ("right_table".to_string(), ScanDecodeHint::Columns(vec![0, 3])),
            ]
        );
    }

    #[test]
    fn join_decode_hints_reject_ambiguous_unqualified_columns() {
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(scan_with_alias("left_table", "l")),
                right: Box::new(scan_with_alias("right_table", "r")),
                join_type: crate::sql::JoinType::Inner,
                on: Some(eq(col("l", "id"), col("r", "id"))),
                lateral: false,
            }),
            exprs: vec![LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            }],
            aliases: vec!["id".to_string()],
            distinct: false,
            distinct_on: None,
            source_alias: None,
        };

        assert!(compute_scan_decode_hints(&plan).is_empty());
    }

    #[test]
    fn join_decode_hints_reject_self_join_by_table_name() {
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(scan_with_alias("same_table", "l")),
                right: Box::new(scan_with_alias("same_table", "r")),
                join_type: crate::sql::JoinType::Inner,
                on: Some(eq(col("l", "id"), col("r", "id"))),
                lateral: false,
            }),
            exprs: vec![col("l", "k")],
            aliases: vec!["k".to_string()],
            distinct: false,
            distinct_on: None,
            source_alias: None,
        };

        assert!(compute_scan_decode_hints(&plan).is_empty());
    }

    #[test]
    fn root_filtered_scan_without_projection_needs_full_row() {
        let schema = test_schema();
        let plan = LogicalPlan::FilteredScan {
            table_name: "w".to_string(),
            alias: None,
            schema,
            projection: None,
            predicate: Some(id_eq_seven()),
            as_of: None,
        };

        assert_eq!(compute_scan_prefix_hint(&plan), Some(("w".to_string(), 4)));
    }

    #[test]
    fn project_over_filter_keeps_prefix_narrow() {
        let schema = test_schema();
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Scan {
                    table_name: "w".to_string(),
                    alias: None,
                    schema,
                    projection: None,
                    as_of: None,
                }),
                predicate: id_eq_seven(),
            }),
            exprs: vec![LogicalExpr::Column {
                table: None,
                name: "k".to_string(),
            }],
            aliases: vec!["k".to_string()],
            distinct: false,
            distinct_on: None,
            source_alias: None,
        };

        assert_eq!(compute_scan_prefix_hint(&plan), Some(("w".to_string(), 2)));
    }

    #[test]
    fn count_star_without_filter_needs_no_columns() {
        let schema = test_schema();
        let plan = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Scan {
                table_name: "w".to_string(),
                alias: None,
                schema,
                projection: None,
                as_of: None,
            }),
            group_by: vec![],
            aggr_exprs: vec![count_star()],
            having: None,
        };

        assert_eq!(compute_scan_prefix_hint(&plan), Some(("w".to_string(), 0)));
    }

    #[test]
    fn count_star_filter_uses_predicate_columns_only() {
        let schema = test_schema();
        let plan = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Scan {
                    table_name: "w".to_string(),
                    alias: None,
                    schema,
                    projection: None,
                    as_of: None,
                }),
                predicate: id_eq_seven(),
            }),
            group_by: vec![],
            aggr_exprs: vec![count_star()],
            having: None,
        };

        assert_eq!(compute_scan_prefix_hint(&plan), Some(("w".to_string(), 1)));
    }
}

#[cfg(test)]
#[path = "../../layout_error_retry_tests.rs"]
mod layout_error_retry_tests;

#[cfg(test)]
#[path = "../../layout_error_boundary_tests.rs"]
mod layout_error_boundary_tests;
