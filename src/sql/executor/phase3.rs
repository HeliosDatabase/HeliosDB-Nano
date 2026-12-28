//! Phase 3 features: Branching, Materialized Views, and System Views
//!
//! This module handles execution of Phase 3 advanced database features.

#![allow(elided_lifetimes_in_paths)]

use super::scan::{MaterializedOperator, ScanOperator};
use super::{Executor, PhysicalOperator};
use crate::sql::LogicalPlan;
use crate::{Error, Result};
use std::sync::Arc;

/// Optimize a materialized-view query the same way the direct query path does
/// (`EmbeddedDatabase::query_with_columns`) before materializing it.
///
/// Without this, the MV path ran `plan_to_operator` on the *raw* (unoptimized)
/// plan, which undercounts aggregates at scale — issue #2 / Quirk J: on a
/// 448k-row table, `COUNT(DISTINCT session_id)` materialized as 4 instead of 265
/// (and `COUNT(*)+SUM` as ~407) because the optimized plan (notably projection
/// pruning) is what produces a correct full-table scan for the aggregate input.
fn optimize_view_query(plan: &LogicalPlan) -> Result<LogicalPlan> {
    use crate::optimizer;
    let stats = optimizer::cost::StatsCatalog::new();
    let rules: Vec<Box<dyn optimizer::rules::OptimizationRule>> = vec![
        Box::new(optimizer::rules::ConstantFoldingRule::new()),
        Box::new(optimizer::rules::SelectionPushdownRule::new()),
        Box::new(optimizer::rules::JoinPredicatePushdownRule::new()),
        Box::new(optimizer::rules::ProjectionPruningRule::new()),
        Box::new(optimizer::rules::StorageFilterPushdownRule::new()),
    ];
    let opt = optimizer::Optimizer::with_rules(stats, rules, optimizer::OptimizerConfig::default());
    opt.optimize_recursive(plan.clone())
}

/// Rebind the stored definition's physical scan layouts while retaining its
/// declared output. SELECT * expands when the view is defined, not on REFRESH.
/// Names/types must still exist; source storage-mode changes and appended columns
/// can be read with the current decoder without altering the view's columns.
fn rebind_view_layouts(plan: &mut LogicalPlan, storage: &crate::storage::StorageEngine) -> Result<()> {
    use crate::sql::{LogicalExpr as E, LogicalPlan as P};
    use std::collections::HashSet;
    fn expression(expr: &mut E, storage: &crate::storage::StorageEngine, ctes: &HashSet<String>) -> Result<()> {
        match expr {
            E::BinaryExpr { left, right, .. }
            | E::ArraySubscript {
                array: left,
                index: right,
            } => {
                expression(left, storage, ctes)?;
                expression(right, storage, ctes)?;
            }
            E::UnaryExpr { expr, .. } | E::Cast { expr, .. } | E::IsNull { expr, .. } | E::InSet { expr, .. } => {
                expression(expr, storage, ctes)?
            }
            E::AggregateFunction { args, .. } | E::ScalarFunction { args, .. } | E::Tuple { items: args } => {
                for arg in args {
                    expression(arg, storage, ctes)?;
                }
            }
            E::Case {
                expr,
                when_then,
                else_result,
            } => {
                if let Some(expr) = expr {
                    expression(expr, storage, ctes)?;
                }
                for (when, then) in when_then {
                    expression(when, storage, ctes)?;
                    expression(then, storage, ctes)?;
                }
                if let Some(expr) = else_result {
                    expression(expr, storage, ctes)?;
                }
            }
            E::Between { expr, low, high, .. } => {
                expression(expr, storage, ctes)?;
                expression(low, storage, ctes)?;
                expression(high, storage, ctes)?;
            }
            E::InList { expr, list, .. } => {
                expression(expr, storage, ctes)?;
                for value in list {
                    expression(value, storage, ctes)?;
                }
            }
            E::ScalarSubquery { subquery } | E::Exists { subquery, .. } => visit(subquery, storage, ctes)?,
            E::InSubquery { expr, subquery, .. } => {
                expression(expr, storage, ctes)?;
                visit(subquery, storage, ctes)?;
            }
            E::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                for expr in args.iter_mut().chain(partition_by.iter_mut()) {
                    expression(expr, storage, ctes)?;
                }
                for (expr, _) in order_by {
                    expression(expr, storage, ctes)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    fn visit(plan: &mut P, storage: &crate::storage::StorageEngine, ctes: &HashSet<String>) -> Result<()> {
        match plan {
            P::Scan {
                table_name,
                alias,
                schema,
                projection,
                ..
            }
            | P::FilteredScan {
                table_name,
                alias,
                schema,
                projection,
                ..
            } => {
                if ctes.contains(table_name) {
                    return Ok(());
                }
                let current = storage.catalog().get_table_schema(table_name)?;
                // Scan predicates can contain physical positions in older plans.
                // Keep their original order; append/storage changes are safe.
                if current.columns.len() < schema.columns.len()
                    || !schema
                        .columns
                        .iter()
                        .zip(&current.columns)
                        .all(|(old, now)| old.name == now.name && old.data_type == now.data_type)
                {
                    return Err(Error::query_execution(format!("materialized view definition depends on columns of '{table_name}' whose names, positions or types changed; recreate the view")));
                }
                let original_output = if current.columns.len() != schema.columns.len() {
                    let positions = projection
                        .clone()
                        .unwrap_or_else(|| (0..schema.columns.len()).collect());
                    let mut output = Vec::with_capacity(positions.len());
                    for index in positions {
                        output.push(
                            schema
                                .columns
                                .get(index)
                                .ok_or_else(|| Error::storage("stored materialized-view projection is out of bounds"))?
                                .clone(),
                        );
                    }
                    let source = alias.as_ref().unwrap_or(table_name).clone();
                    // Use a real Project node, not just Scan.projection: all
                    // logical as well as physical operator schemas retain N
                    // columns when the source now has N+1 (including CTEs).
                    *projection = None;
                    Some((output, source))
                } else {
                    None
                };
                if original_output.is_some()
                    || schema
                        .columns
                        .iter()
                        .zip(&current.columns)
                        .any(|(old, now)| old.storage_mode != now.storage_mode)
                {
                    *schema = Arc::new(current);
                }
                if let P::FilteredScan {
                    predicate: Some(predicate),
                    ..
                } = plan
                {
                    expression(predicate, storage, ctes)?;
                }
                if let Some((columns, source)) = original_output {
                    let input = Box::new(std::mem::replace(plan, P::Noop));
                    *plan = P::Project {
                        input,
                        exprs: columns
                            .iter()
                            .map(|column| E::Column {
                                table: Some(source.clone()),
                                name: column.name.clone(),
                            })
                            .collect(),
                        aliases: columns.iter().map(|column| column.name.clone()).collect(),
                        distinct: false,
                        distinct_on: None,
                        source_alias: None,
                    };
                }
            }
            P::Filter { input, predicate } => {
                visit(input, storage, ctes)?;
                expression(predicate, storage, ctes)?;
            }
            P::Project {
                input,
                exprs,
                distinct_on,
                ..
            } => {
                visit(input, storage, ctes)?;
                for expr in exprs {
                    expression(expr, storage, ctes)?;
                }
                if let Some(exprs) = distinct_on {
                    for expr in exprs {
                        expression(expr, storage, ctes)?;
                    }
                }
            }
            P::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => {
                visit(input, storage, ctes)?;
                for expr in group_by.iter_mut().chain(aggr_exprs.iter_mut()) {
                    expression(expr, storage, ctes)?;
                }
                if let Some(expr) = having {
                    expression(expr, storage, ctes)?;
                }
            }
            P::Sort { input, exprs, .. } => {
                visit(input, storage, ctes)?;
                for expr in exprs {
                    expression(expr, storage, ctes)?;
                }
            }
            P::Limit { input, .. } => visit(input, storage, ctes)?,
            P::Join { left, right, on, .. } => {
                visit(left, storage, ctes)?;
                visit(right, storage, ctes)?;
                if let Some(expr) = on {
                    expression(expr, storage, ctes)?;
                }
            }
            P::Union { left, right, .. } | P::Intersect { left, right, .. } | P::Except { left, right, .. } => {
                visit(left, storage, ctes)?;
                visit(right, storage, ctes)?;
            }
            P::With {
                ctes: definitions,
                query,
                recursive,
            } => {
                let mut names = ctes.clone();
                // Match executor visibility: a nonrecursive definition can
                // still read a real table bearing its own/later sibling's name.
                for (name, definition, _) in definitions {
                    if *recursive {
                        names.insert(name.clone());
                    }
                    visit(definition, storage, &names)?;
                    names.insert(name.clone());
                }
                visit(query, storage, &names)?;
            }
            P::TableFunction { args, .. } => {
                for expr in args {
                    expression(expr, storage, ctes)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    visit(plan, storage, &HashSet::new())
}

/// Handle Phase 3 logical plan operations
pub(super) fn handle_phase3_operation(
    executor: &mut Executor,
    plan: &LogicalPlan,
) -> Result<Box<dyn PhysicalOperator>> {
    match plan {
        LogicalPlan::CreateBranch {
            branch_name,
            if_not_exists,
            parent,
            as_of,
            options,
        } => handle_create_branch(executor, branch_name, *if_not_exists, parent, as_of, options),
        LogicalPlan::DropBranch { branch_name, if_exists } => handle_drop_branch(executor, branch_name, *if_exists),
        LogicalPlan::AlterBranch { branch_name, action } => handle_alter_branch(executor, branch_name, action),
        LogicalPlan::ResetBranch {
            branch_name,
            keep_snapshot,
        } => handle_reset_branch(executor, branch_name.as_deref(), *keep_snapshot),
        LogicalPlan::MergeBranch {
            source,
            target,
            options,
        } => handle_merge_branch(executor, source, target, options),
        LogicalPlan::UseBranch { branch_name } => handle_use_branch(executor, branch_name),
        LogicalPlan::ShowBranches => handle_show_branches(executor),
        LogicalPlan::CreateMaterializedView {
            name,
            query,
            options,
            if_not_exists,
        } => handle_create_materialized_view(executor, name, query, options, *if_not_exists),
        LogicalPlan::RefreshMaterializedView {
            name,
            concurrent,
            incremental,
        } => handle_refresh_materialized_view(executor, name, *concurrent, *incremental),
        LogicalPlan::DropMaterializedView { name, if_exists } => {
            handle_drop_materialized_view(executor, name, *if_exists)
        }
        LogicalPlan::AlterMaterializedView { name, options } => handle_alter_materialized_view(executor, name, options),
        LogicalPlan::SystemView { name, .. } => Err(Error::query_execution(format!(
            "internal: the retired system-view plan node was reached for '{name}'; a system view is read as a scan"
        ))),
        LogicalPlan::CreateView {
            name,
            query_sql,
            if_not_exists,
            or_replace,
            creator_schema,
            security_invoker,
        } => handle_create_view(
            executor,
            name,
            query_sql,
            *if_not_exists,
            *or_replace,
            creator_schema.clone(),
            *security_invoker,
        ),
        LogicalPlan::DropView { name, if_exists } => handle_drop_view(executor, name, *if_exists),
        _ => Err(Error::query_execution("Unsupported advanced operation")),
    }
}

/// Handle CREATE BRANCH
fn handle_create_branch(
    executor: &Executor,
    branch_name: &str,
    if_not_exists: bool,
    parent: &Option<String>,
    as_of: &crate::sql::logical_plan::AsOfClause,
    options: &[crate::sql::logical_plan::BranchOption],
) -> Result<Box<dyn PhysicalOperator>> {
    use crate::storage::BranchOptions;

    tracing::info!(
        "Executing CREATE BRANCH {} (IF NOT EXISTS: {}) FROM {:?} AS OF {:?} WITH {:?}",
        branch_name,
        if_not_exists,
        parent,
        as_of,
        options
    );

    if let Some(storage) = executor.storage() {
        // sprinter 6bc4a4040eb7 (B1): "exists" means ACTIVE — the same
        // definition the binding resolver uses. A dropped branch's name is free:
        // `IF NOT EXISTS` over it creates a fresh branch (new id, none of the
        // old rows) instead of no-opping onto the dropped branch's overlay.
        if if_not_exists && storage.active_branch_exists(branch_name) {
            tracing::info!("Branch '{}' already exists (IF NOT EXISTS specified)", branch_name);
            return Ok(empty_phase3_result(executor));
        }

        // Parse branch options
        let mut branch_opts = BranchOptions::default();
        for option in options {
            use crate::sql::logical_plan::BranchOption;
            match option {
                BranchOption::ReplicationFactor(rf) => {
                    branch_opts.replication_factor = Some(*rf as usize);
                }
                BranchOption::Region(region) => {
                    branch_opts.region = Some(region.clone());
                }
                BranchOption::Metadata(key, value) if key == crate::sql::phase3::branching::EXPIRES_IN_MS => {
                    // v10.7: the deadline is wall-clock, fixed at creation.
                    let ms: i64 = value
                        .parse()
                        .map_err(|_| Error::query_execution(format!("invalid expires_in: {value}")))?;
                    let at = chrono::Utc::now().timestamp_millis().saturating_add(ms);
                    branch_opts
                        .metadata
                        .insert(crate::storage::BRANCH_EXPIRES_AT_UNIX_MS.to_string(), at.to_string());
                }
                BranchOption::Metadata(key, value) => {
                    branch_opts.metadata.insert(key.clone(), value.clone());
                }
            }
        }

        // Resolve AS OF clause to actual snapshot ID
        let mut _gc_pin = None;
        let snapshot_id = match as_of {
            crate::sql::logical_plan::AsOfClause::Now => {
                // Use current timestamp (latest snapshot)
                None
            }
            other_as_of => {
                // Resolve timestamp/transaction/SCN to snapshot ID.
                // R4.3: resolve_as_of errors when the anchor lies below the
                // version-GC low watermark (history already collected), and
                // the pin guard keeps GC from advancing past the anchor
                // until the branch is created. Sprinter 6bc4a4040eb7 (B4): from
                // then on it holds what it needs in its own overlay, and pins
                // nothing.
                let snapshot_manager = storage.snapshot_manager();
                let resolved_snapshot = snapshot_manager.resolve_as_of(other_as_of)?;
                _gc_pin = Some(storage.pin_historical_snapshot(resolved_snapshot)?);

                tracing::debug!("Resolved AS OF {:?} to snapshot ID {}", other_as_of, resolved_snapshot);

                Some(resolved_snapshot)
            }
        };

        // Resolve parent branch:
        // - If explicitly specified, use that
        // - Otherwise, the branch THIS SESSION is on (sprinter 6bc4a4040eb7, B1
        //   — it was the engine-wide selector, i.e. whichever branch some other
        //   connection last switched to). A binding whose branch has since gone
        //   is refused rather than read as main.
        let resolved_parent = match parent {
            Some(p) => Some(p.clone()),
            None => storage.check_active_branch()?.map(|binding| binding.name.clone()),
        };

        // Create the branch at the resolved snapshot
        let branch_id =
            storage.create_branch_at_snapshot(branch_name, resolved_parent.as_deref(), snapshot_id, branch_opts)?;

        tracing::info!(
            "Successfully created branch '{}' with ID {} at snapshot {:?}",
            branch_name,
            branch_id,
            snapshot_id
        );

        // v10.7: an embedded database needs no background thread — expired
        // branches are reaped here and at open. A reap failure never fails the
        // CREATE that triggered it; what was kept is logged.
        let _ = storage.reap_expired_branches();
        if let Ok(live) = storage.list_branches() {
            let live = live.iter().filter(|b| b.name != "main").count();
            if live > WARN_LIVE_BRANCHES {
                tracing::warn!(
                    "{live} live branches: every write to a parent is slower for each live branch; \
                     drop the ones you no longer need or create them WITH (expires_in = '…')"
                );
            }
        }
    } else {
        return Err(Error::execution("No storage engine available"));
    }

    // Return empty result set for DDL
    Ok(empty_phase3_result(executor))
}

/// Handle ALTER [DATABASE] BRANCH
fn handle_alter_branch(
    executor: &Executor,
    branch_name: &str,
    action: &crate::sql::logical_plan::AlterBranchAction,
) -> Result<Box<dyn PhysicalOperator>> {
    use crate::sql::logical_plan::AlterBranchAction;
    let storage = executor
        .storage()
        .ok_or_else(|| Error::execution("No storage engine available"))?;
    match action {
        AlterBranchAction::Detach { tables, wait } => {
            storage.alter_branch_detach(branch_name, tables.clone(), *wait)?;
        }
        AlterBranchAction::Set(options) => {
            storage.alter_branch_set_options(branch_name, options)?;
        }
    }
    Ok(empty_phase3_result(executor))
}

fn handle_reset_branch(
    executor: &Executor,
    branch_name: Option<&str>,
    keep_snapshot: bool,
) -> Result<Box<dyn PhysicalOperator>> {
    let storage = executor
        .storage()
        .ok_or_else(|| Error::execution("No storage engine available"))?;
    let resolved = match branch_name {
        Some(name) => name.to_string(),
        None => storage
            .active_branch()
            .map(|b| b.name.clone())
            .ok_or_else(|| Error::query_execution("cannot RESET main branch"))?,
    };
    storage.reset_branch(&resolved, keep_snapshot)?;
    Ok(empty_phase3_result(executor))
}

fn empty_phase3_result(executor: &Executor) -> Box<dyn PhysicalOperator> {
    Box::new(
        ScanOperator::new(
            "".to_string(),
            Arc::new(crate::Schema { columns: vec![] }),
            None,
            vec![],
            vec![],
        )
        .with_timeout(executor.timeout_ctx()),
    )
}

/// v10.7: above this many live branches, CREATE BRANCH logs a warning.
const WARN_LIVE_BRANCHES: usize = 16;

/// Handle DROP BRANCH
fn handle_drop_branch(executor: &Executor, branch_name: &str, if_exists: bool) -> Result<Box<dyn PhysicalOperator>> {
    tracing::info!("Executing DROP BRANCH {} (IF EXISTS: {})", branch_name, if_exists);

    if let Some(storage) = executor.storage() {
        // sprinter 6bc4a4040eb7 (B1): PostgreSQL refuses to drop the database
        // the session is connected to (55006 `cannot drop the currently open
        // database`); a branch is refused the same way for the session bound to
        // it. Other sessions bound to it do not block the drop — they fail
        // closed on their next statement instead.
        if storage
            .active_branch()
            .is_some_and(|binding| binding.name == branch_name)
        {
            return Err(Error::branch_in_use(branch_name));
        }
        // Drop the branch
        storage.drop_branch(branch_name, if_exists)?;

        tracing::info!("Successfully dropped branch '{}'", branch_name);
    } else {
        return Err(Error::execution("No storage engine available"));
    }

    // Return empty result set for DDL
    Ok(Box::new(
        ScanOperator::new(
            "".to_string(),
            Arc::new(crate::Schema { columns: vec![] }),
            None,
            vec![],
            vec![],
        )
        .with_timeout(executor.timeout_ctx()),
    ))
}

/// Handle MERGE BRANCH
fn handle_merge_branch(
    executor: &Executor,
    source: &str,
    target: &str,
    options: &[crate::sql::logical_plan::MergeOption],
) -> Result<Box<dyn PhysicalOperator>> {
    tracing::info!("Executing MERGE BRANCH {} INTO {} WITH {:?}", source, target, options);

    if let Some(storage) = executor.storage() {
        // A dry run reports what the merge would carry and its conflicts, and
        // changes nothing.
        if crate::sql::branch_diff_functions::is_dry_run(options) {
            let (schema, rows) = crate::sql::branch_diff_functions::dry_run(storage, source, target)?;
            return Ok(Box::new(MaterializedOperator::new(rows, schema)));
        }

        // Determine merge strategy from options
        let strategy = crate::sql::branch_diff_functions::merge_strategy(options);

        // Perform the merge. Sprinter 6bc4a4040eb7 (B4 fix pass): a drop that would be
        // refused is refused before the merge lands, under the merge's close of the
        // source, where no child can appear.
        let result = if should_delete_branch_after_merge(options) {
            storage.merge_branch_to_drop_source(source, target, strategy)?
        } else {
            storage.merge_branch(source, target, strategy)?
        };

        // Log results
        if result.completed {
            tracing::info!(
                "Merge completed: {} keys merged, {} conflicts resolved",
                result.merged_keys,
                result.conflicts.len()
            );

            // Check if DELETE_SOURCE option is set and delete source branch after successful merge
            if should_delete_branch_after_merge(options) {
                tracing::info!(
                    "Deleting source branch '{}' after successful merge (DELETE_BRANCH_AFTER option set)",
                    source
                );
                storage.drop_branch(source, false)?;
                tracing::info!("Successfully deleted source branch '{}'", source);
            }
        } else {
            tracing::warn!(
                "Merge failed due to {} conflicts (manual resolution required)",
                result.conflicts.len()
            );

            // Return error with conflict details
            return Err(Error::storage(format!(
                "Merge failed: {} conflicts detected. Use conflict_resolution='branch_wins', 'target_wins', or remove the option for auto resolution.",
                result.conflicts.len()
            )));
        }
    } else {
        return Err(Error::execution("No storage engine available"));
    }

    // Return empty result set for DDL
    Ok(Box::new(
        ScanOperator::new(
            "".to_string(),
            Arc::new(crate::Schema { columns: vec![] }),
            None,
            vec![],
            vec![],
        )
        .with_timeout(executor.timeout_ctx()),
    ))
}

/// Handle CREATE MATERIALIZED VIEW
fn handle_create_materialized_view(
    executor: &mut Executor,
    name: &str,
    query: &LogicalPlan,
    options: &[crate::sql::logical_plan::MaterializedViewOption],
    if_not_exists: bool,
) -> Result<Box<dyn PhysicalOperator>> {
    tracing::info!(
        "CREATE MATERIALIZED VIEW {} (IF NOT EXISTS: {}) WITH {:?}",
        name,
        if_not_exists,
        options
    );

    // First check: verify storage exists and view doesn't already exist
    // We do this separately to avoid borrow conflicts
    {
        let storage = executor
            .storage()
            .ok_or_else(|| Error::execution("No storage engine available"))?;
        // sprinter 6bc4a4040eb7 (B2 fix pass): a materialized view lives in
        // main's catalog and its rows in main's data table; until phase B3
        // scopes it to a branch, creating one from a branch is refused before
        // anything is registered.
        storage.refuse_statement_on_branch("CREATE MATERIALIZED VIEW")?;
        let mv_catalog = storage.mv_catalog();

        // Check if view already exists
        if mv_catalog.view_exists(name)? {
            if if_not_exists {
                tracing::info!("Materialized view '{}' already exists (IF NOT EXISTS specified)", name);
                return Ok(Box::new(
                    ScanOperator::new(
                        "".to_string(),
                        Arc::new(crate::Schema { columns: vec![] }),
                        None,
                        vec![],
                        vec![],
                    )
                    .with_timeout(executor.timeout_ctx()),
                ));
            } else {
                return Err(Error::query_execution(format!(
                    "Materialized view '{}' already exists",
                    name
                )));
            }
        }
    } // Storage borrow ends here

    // Sprinter 6bc4a4040eb7 (B4 fix pass): before anything is registered: a name the
    // data table cannot have, and a statement that registers a view and fills its table
    // in several writes, wholly before a fork of main or wholly after it.
    crate::storage::Catalog::refuse_unstorable_table_name(name)?;
    let _main_ddl = executor
        .storage()
        .ok_or_else(|| Error::execution("No storage engine available"))?
        .enter_main_statement(
            &[crate::storage::MaterializedViewCatalog::mv_data_table_name(name).as_str()],
            "CREATE MATERIALIZED VIEW",
        )?;

    // Optimize the view query the same way direct queries are (issue #2 / Quirk J):
    // the raw plan undercounts aggregates at scale. Materialize AND persist the
    // optimized plan so REFRESH stays correct too.
    let optimized_query = optimize_view_query(query)?;
    // GH#29 (c3): the plan is persisted below as bincode, which cannot carry
    // `Project::source_alias` (the stamp a derived table's / view's alias
    // resolves through at runtime). Rewrite it first so it needs no stamp —
    // every unshadowed `alias.col` becomes the bare `col`, every stamp is
    // cleared — and refuse (0A000, workaround named) only the shadowed shape
    // the rewrite cannot express. The SAME rewritten plan is materialized
    // below and stored, so CREATE and REFRESH execute byte-identical plans:
    // a shape the rewrite gets wrong fails here, never at a later refresh.
    let optimized_query = optimized_query.destamp_source_aliases()?;
    // Materialize against the current (branch-aware) view via a FRESH executor — NOT
    // the CREATE statement's executor/transaction. Issue #2 / Quirk J: the inherited
    // transaction's snapshot under-counts at scale (COUNT(DISTINCT) materialized as 4
    // instead of 265 on a 448k-row table; COUNT(*)+SUM as ~407), because the
    // materialization ran under the DDL statement's transaction snapshot rather than
    // the full current table. A fresh executor with no active txn scans the whole
    // table, exactly like a direct autocommit query.
    let storage_arc = executor
        .storage()
        .ok_or_else(|| Error::execution("No storage engine available"))?;
    let init_start = std::time::Instant::now();
    let pre_scan_delta_id = storage_arc.mv_delta_tracker().current_delta_id();
    let mut mat_exec = Executor::with_storage(storage_arc);
    let mut query_operator = mat_exec.plan_to_operator(&optimized_query)?;
    let schema = query_operator.schema();

    // Extract base tables from the query (including FilteredScan / set ops)
    let mut base_tables = extract_base_tables(&optimized_query);
    if base_tables.is_empty() {
        base_tables = extract_base_tables(query);
    }

    // Serialize the OPTIMIZED query plan for re-execution during REFRESH
    let query_plan_bytes = bincode::serialize(&optimized_query)
        .map_err(|e| Error::execution(format!("Failed to serialize query plan: {}", e)))?;

    // Store a human-readable query text for display/debugging
    let query_text = format!("{:?}", query);

    // Create metadata seeded from [materialized_views] defaults before explicit WITH (...) options.
    let mut metadata = crate::storage::MaterializedViewMetadata::new(
        name.to_string(),
        query_text,
        query_plan_bytes,
        base_tables.clone(),
        (*schema).clone(),
    );
    let creator_sp = crate::sql::functions::active_search_path_schemas();
    if let Ok(encoded) = serde_json::to_string(&creator_sp) {
        metadata.metadata.insert(
            crate::storage::MaterializedViewMetadata::CREATOR_SEARCH_PATH_KEY.to_string(),
            encoded,
        );
    }
    {
        let mv_cfg = &storage_arc.config().materialized_views;
        metadata
            .metadata
            .insert("auto_refresh".to_string(), mv_cfg.auto_refresh_default.to_string());
        if mv_cfg.auto_refresh_default {
            metadata.refresh_strategy = "auto".to_string();
        }
        metadata.metadata.insert(
            "max_cpu_percent".to_string(),
            mv_cfg.default_max_cpu_percent.to_string(),
        );
        metadata.metadata.insert(
            "refresh_interval_secs".to_string(),
            mv_cfg.refresh_check_interval_secs.max(1).to_string(),
        );
        if mv_cfg.enable_incremental {
            metadata.enable_incremental();
            if mv_cfg.auto_refresh_default {
                metadata.refresh_strategy = "auto".to_string();
            }
        }
    }

    // Process WITH options.
    //
    // CONTRACT: the auto-refresh runtime gate reads `metadata.metadata["auto_refresh"]`
    // (storage/mv_auto_refresh.rs `perform_staleness_check`), and so does the status view
    // (storage/mv_system_views.rs). `metadata.refresh_strategy` is DISPLAY-ONLY — it is
    // surfaced by `pg_matviews` and nothing gates on it. Writing only the strategy (what
    // this loop used to do) meant `WITH (auto_refresh = true)` never enabled anything.
    //
    // Every option now lands in the metadata map so ALTER round-trips and system views
    // stay honest; the ones with no consumer yet are recorded as such below.
    use crate::sql::logical_plan::MaterializedViewOption as Opt;
    for option in options {
        match option {
            Opt::AutoRefresh(enabled) => {
                // Stored explicitly (including "false") so the value round-trips rather
                // than relying on the reader's `unwrap_or(false)` for absence.
                metadata
                    .metadata
                    .insert("auto_refresh".to_string(), enabled.to_string());
                if *enabled {
                    metadata.refresh_strategy = "auto".to_string();
                }
            }
            // Stored, but throttling is governed by the GLOBAL `AutoRefreshConfig` /
            // `SchedulerConfig` CPU limits — there is no per-view CPU gate yet.
            Opt::MaxCpuPercent(pct) => {
                metadata.metadata.insert("max_cpu_percent".to_string(), pct.to_string());
            }
            // Stored; staleness scheduling is time-based, so no consumer yet.
            Opt::ThresholdDmlRate(rate) => {
                metadata
                    .metadata
                    .insert("threshold_dml_rate".to_string(), rate.to_string());
            }
            Opt::ThresholdTableSize(v) => {
                metadata.metadata.insert("threshold_table_size".to_string(), v.clone());
            }
            Opt::LazyUpdate(b) => {
                metadata.metadata.insert("lazy_update".to_string(), b.to_string());
            }
            Opt::LazyCatchupWindow(v) => {
                metadata.metadata.insert("lazy_catchup_window".to_string(), v.clone());
            }
            Opt::Distribution(v) => {
                metadata.metadata.insert("distribution".to_string(), v.clone());
            }
            Opt::ReplicationFactor(rf) => {
                metadata
                    .metadata
                    .insert("replication_factor".to_string(), rf.to_string());
            }
        }
    }

    // Initial population: Execute query and store results
    tracing::info!("Populating initial data for materialized view '{}'", name);
    let mut tuples = Vec::new();
    while let Some(tuple) = query_operator.next()? {
        tuples.push(tuple);
    }
    let post_scan_delta_id = storage_arc.mv_delta_tracker().current_delta_id();
    let init_duration_ms = init_start.elapsed().as_millis();

    // Now access storage again to store the data (mutable borrow is done)
    {
        let storage = executor
            .storage()
            .ok_or_else(|| Error::execution("No storage engine available"))?;
        let mv_catalog = storage.mv_catalog();

        metadata.last_full_refresh = Some(chrono::Utc::now());
        metadata
            .metadata
            .insert("last_refresh_duration_ms".to_string(), init_duration_ms.to_string());
        metadata
            .metadata
            .insert("last_refresh_mode".to_string(), "full (initial)".to_string());
        metadata
            .metadata
            .insert("last_delta_id".to_string(), pre_scan_delta_id.to_string());
        if post_scan_delta_id != pre_scan_delta_id {
            metadata
                .metadata
                .insert("needs_full_refresh".to_string(), "true".to_string());
        }
        stamp_next_refresh_at(&mut metadata);

        // The definition, populated table, refreshed record and all logical WAL
        // entries become durable together. A failure publishes no partial view.
        let row_count = mv_catalog.create_view_with_data(metadata, &tuples)?;

        // Initialize delta tracking for base tables
        // This will enable incremental refresh for this materialized view
        tracing::debug!("Initializing delta tracking for base tables: {:?}", base_tables);
        for table_name in &base_tables {
            tracing::debug!(
                "Delta tracking enabled for table '{}' (used by MV '{}')",
                table_name,
                name
            );
            // Note: Delta tracking is automatically handled by the MvDeltaTracker
            // which captures all table changes. No explicit registration needed here.
        }

        tracing::info!(
            "Successfully created materialized view '{}' with {} rows (delta tracking active)",
            name,
            row_count
        );
    }

    // Return empty result set for DDL
    Ok(Box::new(
        ScanOperator::new(
            "".to_string(),
            Arc::new(crate::Schema { columns: vec![] }),
            None,
            vec![],
            vec![],
        )
        .with_timeout(executor.timeout_ctx()),
    ))
}

/// Handle REFRESH MATERIALIZED VIEW
fn handle_refresh_materialized_view(
    executor: &mut Executor,
    name: &str,
    concurrent: bool,
    incremental_requested: bool,
) -> Result<Box<dyn PhysicalOperator>> {
    tracing::info!(
        "REFRESH MATERIALIZED VIEW {} (CONCURRENT: {}, INCREMENTALLY: {})",
        name,
        concurrent,
        incremental_requested
    );

    // Sprinter 6bc4a4040eb7 (B4 fix pass): a refresh replaces the view's rows in several
    // writes, so it is wholly before a fork of main or wholly after it. Here, not in the
    // statement funnels: the auto-refresh worker gets here too, with no statement of its
    // own. On a branch it is refused just below, before it could write.
    let _main_ddl = {
        let storage = executor
            .storage()
            .ok_or_else(|| Error::execution("No storage engine available"))?;
        storage.refuse_statement_on_branch("REFRESH MATERIALIZED VIEW")?;
        storage.enter_main_statement(
            &[crate::storage::MaterializedViewCatalog::mv_data_table_name(name).as_str()],
            "REFRESH MATERIALIZED VIEW",
        )?
    };

    let refresh_start = std::time::Instant::now();
    let storage_arc = executor
        .storage()
        .ok_or_else(|| Error::execution("No storage engine available"))?;
    storage_arc.refuse_statement_on_branch("REFRESH MATERIALIZED VIEW")?;
    let mv_catalog = storage_arc.mv_catalog();
    let metadata = mv_catalog.get_view(name)?;
    tracing::debug!(
        "Refreshing materialized view '{}' with query: {}",
        name,
        metadata.query_text
    );

    let mut sorted_bases = metadata.base_tables.clone();
    sorted_bases.sort();
    sorted_bases.dedup();
    let pre_incarnations: Vec<(String, Option<u64>)> = sorted_bases
        .iter()
        .map(|base| Ok((base.clone(), storage_arc.catalog().main_table_incarnation(base)?)))
        .collect::<Result<Vec<_>>>()?;
    let verify_base_incarnations = || -> Result<()> {
        for (base, pre_inc) in &pre_incarnations {
            let cur_inc = storage_arc.catalog().main_table_incarnation(base)?;
            if cur_inc != *pre_inc {
                return Err(Error::concurrent_update(base));
            }
        }
        Ok(())
    };

    let query_plan = match metadata.get_query_plan().and_then(|mut p| {
        rebind_view_layouts(&mut p, storage_arc)?;
        Ok(p)
    }) {
        Ok(plan) => plan,
        Err(err) => {
            let mut failed = metadata;
            failed.metadata.insert("last_error".to_string(), err.to_string());
            let _ = mv_catalog.update_view_locked(&failed);
            return Err(err);
        }
    };
    let schema = Arc::new(metadata.schema.clone());

    let incremental_enabled = incremental_requested
        || metadata.incremental_enabled
        || storage_arc.config().materialized_views.enable_incremental;
    let forced_full = metadata.metadata.get("needs_full_refresh").is_some_and(|v| v == "true");
    let last_delta_id = metadata
        .metadata
        .get("last_delta_id")
        .and_then(|s| s.parse::<u64>().ok());

    let mut fallback_reason: Option<&'static str> = None;

    if incremental_enabled && !concurrent && metadata.last_refresh.is_some() && !forced_full {
        match crate::storage::mv_delta_apply::check_incremental_plan_support(&query_plan) {
            Err(reason) => {
                fallback_reason = Some(reason);
            }
            Ok(()) => {
                if let Some(after_id) = last_delta_id {
                    let (max_seen_id, delta_map) = storage_arc
                        .mv_delta_tracker()
                        .get_deltas_after_id(&metadata.base_tables, after_id)?;
                    if delta_map.is_empty() {
                        let mut updated = metadata.clone();
                        updated.mark_refreshed(metadata.row_count.unwrap_or(0));
                        updated.metadata.remove("last_error");
                        updated.metadata.insert(
                            "last_refresh_duration_ms".to_string(),
                            refresh_start.elapsed().as_millis().to_string(),
                        );
                        updated
                            .metadata
                            .insert("last_refresh_mode".to_string(), "incremental (noop)".to_string());
                        updated
                            .metadata
                            .insert("last_delta_id".to_string(), max_seen_id.to_string());
                        stamp_next_refresh_at(&mut updated);
                        verify_base_incarnations()?;
                        mv_catalog.refresh_metadata_in_one_group(&updated, concurrent, incremental_requested)?;
                        return Ok(Box::new(ScanOperator::new(
                            "".to_string(),
                            Arc::new(crate::Schema { columns: vec![] }),
                            None,
                            vec![],
                            vec![],
                        )));
                    }

                    match crate::storage::mv_delta_apply::apply_incremental_refresh(
                        storage_arc,
                        name,
                        &query_plan,
                        &schema,
                        &delta_map,
                    ) {
                        Ok(crate::storage::mv_delta_apply::IncrementalOutcome::Applied {
                            tuples,
                            deltas_processed,
                        }) => {
                            let row_count = tuples.len() as u64;
                            let mut refreshed = metadata;
                            refreshed.mark_incremental_refreshed(deltas_processed);
                            refreshed.row_count = Some(row_count);
                            refreshed.metadata.remove("last_error");
                            refreshed.metadata.insert(
                                "last_refresh_duration_ms".to_string(),
                                refresh_start.elapsed().as_millis().to_string(),
                            );
                            refreshed
                                .metadata
                                .insert("last_refresh_mode".to_string(), "incremental".to_string());
                            refreshed
                                .metadata
                                .insert("last_delta_id".to_string(), max_seen_id.to_string());
                            stamp_next_refresh_at(&mut refreshed);

                            let refresh_entry = crate::storage::WalOperation::RefreshMaterializedView {
                                name: name.to_string(),
                                concurrent: false,
                                incremental: true,
                            };
                            verify_base_incarnations()?;
                            mv_catalog.refresh_view_in_one_group(name, &tuples, &schema, &refreshed, refresh_entry)?;
                            tracing::info!(
                                "Incremental refresh completed for MV '{}': {} rows (processed {} deltas)",
                                name,
                                row_count,
                                deltas_processed
                            );
                            return Ok(Box::new(ScanOperator::new(
                                "".to_string(),
                                Arc::new(crate::Schema { columns: vec![] }),
                                None,
                                vec![],
                                vec![],
                            )));
                        }
                        Ok(crate::storage::mv_delta_apply::IncrementalOutcome::Fallback(reason)) => {
                            fallback_reason = Some(reason);
                        }
                        Err(err) => {
                            let mut failed = metadata;
                            failed.metadata.insert("last_error".to_string(), err.to_string());
                            let _ = mv_catalog.update_view_locked(&failed);
                            return Err(err);
                        }
                    }
                } else {
                    fallback_reason = Some("missing_delta_watermark");
                }
            }
        }
    }

    // Full materialization path (CONCURRENTLY, manual full refresh, or documented fallback).
    let pre_scan_delta_id = storage_arc.mv_delta_tracker().current_delta_id();
    let creator_sp = metadata.creator_search_path();
    let tuples = {
        let mut mat_exec = Executor::with_storage(storage_arc);
        let mut run_full = || -> Result<Vec<crate::Tuple>> {
            let mut query_operator = mat_exec.plan_to_operator(&query_plan)?;
            let mut out = Vec::new();
            while let Some(tuple) = query_operator.next()? {
                out.push(tuple);
            }
            Ok(out)
        };
        let res = match creator_sp.as_deref() {
            Some(sp) => crate::with_routine_search_path(sp, run_full),
            None => run_full(),
        };
        match res {
            Ok(rows) => rows,
            Err(err) => {
                let mut failed = metadata;
                failed.metadata.insert("last_error".to_string(), err.to_string());
                let _ = mv_catalog.update_view_locked(&failed);
                return Err(err);
            }
        }
    };
    let post_scan_delta_id = storage_arc.mv_delta_tracker().current_delta_id();
    let row_count = tuples.len() as u64;

    {
        let mut refreshed = metadata;
        refreshed.mark_full_refreshed(row_count);
        refreshed.metadata.remove("last_error");
        refreshed.metadata.insert(
            "last_refresh_duration_ms".to_string(),
            refresh_start.elapsed().as_millis().to_string(),
        );
        let mode_label = if concurrent {
            "concurrent_full".to_string()
        } else if let Some(reason) = fallback_reason {
            format!("full ({reason})")
        } else if forced_full {
            "full (concurrent_dml_recovery)".to_string()
        } else {
            "full".to_string()
        };
        refreshed.metadata.insert("last_refresh_mode".to_string(), mode_label);
        refreshed
            .metadata
            .insert("last_delta_id".to_string(), pre_scan_delta_id.to_string());
        if post_scan_delta_id == pre_scan_delta_id {
            refreshed.metadata.remove("needs_full_refresh");
        } else {
            refreshed
                .metadata
                .insert("needs_full_refresh".to_string(), "true".to_string());
        }
        stamp_next_refresh_at(&mut refreshed);

        let refresh_entry = crate::storage::WalOperation::RefreshMaterializedView {
            name: name.to_string(),
            concurrent,
            incremental: incremental_requested,
        };
        verify_base_incarnations()?;
        mv_catalog.refresh_view_in_one_group(name, &tuples, &schema, &refreshed, refresh_entry)?;
        tracing::info!(
            "Successfully refreshed materialized view '{}' with {} rows{}",
            name,
            row_count,
            if concurrent {
                " (CONCURRENT mode - zero downtime)"
            } else {
                ""
            }
        );
    }

    // Return empty result set
    Ok(Box::new(ScanOperator::new(
        "".to_string(),
        Arc::new(crate::Schema { columns: vec![] }),
        None,
        vec![],
        vec![],
    )))
}

/// Handle DROP MATERIALIZED VIEW
fn handle_drop_materialized_view(
    executor: &Executor,
    name: &str,
    if_exists: bool,
) -> Result<Box<dyn PhysicalOperator>> {
    tracing::info!("DROP MATERIALIZED VIEW {} (IF EXISTS: {})", name, if_exists);

    if let Some(storage) = executor.storage() {
        let mv_table = crate::storage::MaterializedViewCatalog::mv_data_table_name(name);
        let _guard = storage.main_catalog_write(&[mv_table.as_str()], "ALTER MATERIALIZED VIEW")?;
        let mv_catalog = storage.mv_catalog();

        // Check if view exists
        if !mv_catalog.view_exists(name)? {
            if if_exists {
                tracing::info!("Materialized view '{}' does not exist (IF EXISTS specified)", name);
                return Ok(Box::new(
                    ScanOperator::new(
                        "".to_string(),
                        Arc::new(crate::Schema { columns: vec![] }),
                        None,
                        vec![],
                        vec![],
                    )
                    .with_timeout(executor.timeout_ctx()),
                ));
            } else {
                return Err(Error::query_execution(format!(
                    "Materialized view '{}' does not exist",
                    name
                )));
            }
        }

        // Drop the materialized view (catalog + data)
        mv_catalog.drop_view(name)?;

        tracing::info!("Successfully dropped materialized view '{}'", name);
    } else {
        return Err(Error::execution("No storage engine available"));
    }

    // Return empty result set for DDL
    Ok(Box::new(
        ScanOperator::new(
            "".to_string(),
            Arc::new(crate::Schema { columns: vec![] }),
            None,
            vec![],
            vec![],
        )
        .with_timeout(executor.timeout_ctx()),
    ))
}

/// Handle ALTER MATERIALIZED VIEW
fn handle_alter_materialized_view(
    executor: &Executor,
    name: &str,
    options: &std::collections::HashMap<String, String>,
) -> Result<Box<dyn PhysicalOperator>> {
    tracing::info!("ALTER MATERIALIZED VIEW {} SET {:?}", name, options);

    if let Some(storage) = executor.storage() {
        let mv_table = crate::storage::MaterializedViewCatalog::mv_data_table_name(name);
        let _guard = storage.main_catalog_write(&[mv_table.as_str()], "ALTER MATERIALIZED VIEW")?;
        let mv_catalog = storage.mv_catalog();

        // Check if view exists
        if !mv_catalog.view_exists(name)? {
            return Err(Error::query_execution(format!(
                "Materialized view '{}' does not exist",
                name
            )));
        }

        // Get current metadata
        let mut metadata = mv_catalog.get_view(name)?;

        // Apply options to metadata
        for (key, value) in options {
            match key.as_str() {
                "staleness_threshold" => {
                    metadata
                        .metadata
                        .insert("staleness_threshold".to_string(), value.clone());
                }
                "max_cpu_percent" => {
                    metadata.metadata.insert("max_cpu_percent".to_string(), value.clone());
                }
                "priority" => {
                    metadata.metadata.insert("priority".to_string(), value.clone());
                }
                // Explicit arm: this used to fall through to the `_` catch-all, which
                // happened to write the right key but never touched `refresh_strategy`,
                // so `pg_matviews` disagreed with the runtime gate.
                "auto_refresh" => {
                    let enabled = value.to_lowercase();
                    metadata.metadata.insert("auto_refresh".to_string(), enabled.clone());
                    if enabled == "true" {
                        metadata.refresh_strategy = "auto".to_string();
                    } else if metadata.refresh_strategy == "auto" {
                        metadata.refresh_strategy = "manual".to_string();
                    }
                }
                // The documented spelling. Keep the runtime gate in sync with it, so
                // `SET (refresh_strategy = 'auto')` actually enables auto-refresh
                // instead of only relabelling the view.
                "refresh_strategy" => {
                    metadata.refresh_strategy = value.clone();
                    let auto = value.eq_ignore_ascii_case("auto");
                    metadata.metadata.insert("auto_refresh".to_string(), auto.to_string());
                }
                "incremental_enabled" => {
                    metadata.incremental_enabled = value.to_lowercase() == "true";
                }
                _ => {
                    // Store unknown options in metadata for future extensibility
                    metadata.metadata.insert(key.clone(), value.clone());
                }
            }
        }

        // Update the metadata in catalog
        mv_catalog.update_view_locked(&metadata)?;

        tracing::info!("Successfully altered materialized view '{}'", name);
    } else {
        return Err(Error::execution("No storage engine available"));
    }

    // Return empty result set for DDL
    Ok(Box::new(
        ScanOperator::new(
            "".to_string(),
            Arc::new(crate::Schema { columns: vec![] }),
            None,
            vec![],
            vec![],
        )
        .with_timeout(executor.timeout_ctx()),
    ))
}

/// Check if source branch should be deleted after merge
fn should_delete_branch_after_merge(options: &[crate::sql::logical_plan::MergeOption]) -> bool {
    use crate::sql::logical_plan::MergeOption;

    for option in options {
        if let MergeOption::DeleteBranchAfter(delete) = option {
            return *delete;
        }
    }

    false
}

fn stamp_next_refresh_at(metadata: &mut crate::storage::MaterializedViewMetadata) {
    let auto_enabled = metadata
        .metadata
        .get("auto_refresh")
        .and_then(|v| v.parse::<bool>().ok())
        .unwrap_or(false);
    if auto_enabled {
        let interval_secs = metadata
            .metadata
            .get("refresh_interval_secs")
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(60)
            .max(1);
        let next_dt = chrono::Utc::now() + chrono::Duration::seconds(interval_secs);
        metadata
            .metadata
            .insert("next_refresh_at".to_string(), next_dt.to_rfc3339());
    } else {
        metadata.metadata.remove("next_refresh_at");
    }
}

/// Extract base table names from a logical plan
///
/// Recursively walks the plan tree and collects all table names from Scan nodes.
fn extract_base_tables(plan: &LogicalPlan) -> Vec<String> {
    use crate::sql::LogicalExpr;

    fn collect_expr(expr: &LogicalExpr, tables: &mut Vec<String>) {
        match expr {
            LogicalExpr::ScalarSubquery { subquery } | LogicalExpr::Exists { subquery, .. } => {
                collect_plan(subquery, tables);
            }
            LogicalExpr::InSubquery { expr, subquery, .. } => {
                collect_expr(expr, tables);
                collect_plan(subquery, tables);
            }
            LogicalExpr::BinaryExpr { left, right, .. }
            | LogicalExpr::ArraySubscript {
                array: left,
                index: right,
            } => {
                collect_expr(left, tables);
                collect_expr(right, tables);
            }
            LogicalExpr::UnaryExpr { expr, .. }
            | LogicalExpr::Cast { expr, .. }
            | LogicalExpr::IsNull { expr, .. }
            | LogicalExpr::InSet { expr, .. } => collect_expr(expr, tables),
            LogicalExpr::AggregateFunction { args, .. }
            | LogicalExpr::ScalarFunction { args, .. }
            | LogicalExpr::Tuple { items: args } => {
                for arg in args {
                    collect_expr(arg, tables);
                }
            }
            LogicalExpr::Case {
                expr,
                when_then,
                else_result,
            } => {
                if let Some(op) = expr {
                    collect_expr(op, tables);
                }
                for (cond, res) in when_then {
                    collect_expr(cond, tables);
                    collect_expr(res, tables);
                }
                if let Some(el) = else_result {
                    collect_expr(el, tables);
                }
            }
            LogicalExpr::Between { expr, low, high, .. } => {
                collect_expr(expr, tables);
                collect_expr(low, tables);
                collect_expr(high, tables);
            }
            LogicalExpr::InList { expr, list, .. } => {
                collect_expr(expr, tables);
                for item in list {
                    collect_expr(item, tables);
                }
            }
            LogicalExpr::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                for arg in args.iter().chain(partition_by.iter()) {
                    collect_expr(arg, tables);
                }
                for (expr, _) in order_by {
                    collect_expr(expr, tables);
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

    fn collect_plan(plan: &LogicalPlan, tables: &mut Vec<String>) {
        match plan {
            LogicalPlan::Scan { table_name, .. } => tables.push(table_name.clone()),
            LogicalPlan::FilteredScan {
                table_name, predicate, ..
            } => {
                tables.push(table_name.clone());
                if let Some(pred) = predicate {
                    collect_expr(pred, tables);
                }
            }
            LogicalPlan::Filter { input, predicate } => {
                collect_plan(input, tables);
                collect_expr(predicate, tables);
            }
            LogicalPlan::Project {
                input,
                exprs,
                distinct_on,
                ..
            } => {
                collect_plan(input, tables);
                for expr in exprs {
                    collect_expr(expr, tables);
                }
                if let Some(exprs) = distinct_on {
                    for expr in exprs {
                        collect_expr(expr, tables);
                    }
                }
            }
            LogicalPlan::Sort { input, exprs, .. } => {
                collect_plan(input, tables);
                for expr in exprs {
                    collect_expr(expr, tables);
                }
            }
            LogicalPlan::Limit { input, .. }
            | LogicalPlan::Explain { input, .. }
            | LogicalPlan::ViewAsOwner { input, .. } => collect_plan(input, tables),
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => {
                collect_plan(input, tables);
                for expr in group_by.iter().chain(aggr_exprs.iter()).chain(having.iter()) {
                    collect_expr(expr, tables);
                }
            }
            LogicalPlan::Join { left, right, on, .. } => {
                collect_plan(left, tables);
                collect_plan(right, tables);
                if let Some(expr) = on {
                    collect_expr(expr, tables);
                }
            }
            LogicalPlan::Union { left, right, .. }
            | LogicalPlan::Intersect { left, right, .. }
            | LogicalPlan::Except { left, right, .. } => {
                collect_plan(left, tables);
                collect_plan(right, tables);
            }
            LogicalPlan::LockRows {
                input,
                tables: lock_tables,
                ..
            } => {
                tables.extend(lock_tables.iter().cloned());
                collect_plan(input, tables);
            }
            LogicalPlan::With { ctes, query, .. } => {
                for (_, cte_plan, _) in ctes {
                    collect_plan(cte_plan, tables);
                }
                collect_plan(query, tables);
            }
            LogicalPlan::TableFunction { args, .. } | LogicalPlan::SystemView { args, .. } => {
                for arg in args {
                    collect_expr(arg, tables);
                }
            }
            LogicalPlan::CopyFile { table_name, query, .. } => {
                if let Some(name) = table_name {
                    tables.push(name.clone());
                }
                if let Some(q) = query {
                    collect_plan(q, tables);
                }
            }
            LogicalPlan::CreateMaterializedView { query, .. } | LogicalPlan::CreateTableAs { query, .. } => {
                collect_plan(query, tables);
            }
            LogicalPlan::InsertSelect { source, .. } => collect_plan(source, tables),
            LogicalPlan::DropMulti { drops } => {
                for drop in drops {
                    collect_plan(drop, tables);
                }
            }
            LogicalPlan::AlterTableMulti { operations } => {
                for op in operations {
                    collect_plan(op, tables);
                }
            }
            LogicalPlan::Prepare { statement, .. } => collect_plan(statement, tables),
            LogicalPlan::CreateTrigger {
                when_condition, body, ..
            } => {
                if let Some(cond) = when_condition {
                    collect_expr(cond, tables);
                }
                for stmt in body {
                    collect_plan(stmt, tables);
                }
            }
            LogicalPlan::Insert { .. }
            | LogicalPlan::CreateTable { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::Truncate { .. }
            | LogicalPlan::Update { .. }
            | LogicalPlan::Delete { .. }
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
            | LogicalPlan::AlterTableAddColumn { .. }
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
            | LogicalPlan::Execute { .. }
            | LogicalPlan::Deallocate { .. }
            | LogicalPlan::SetConstraints { .. }
            | LogicalPlan::CreateFunction { .. }
            | LogicalPlan::CreateProcedure { .. }
            | LogicalPlan::DropFunction { .. }
            | LogicalPlan::DropProcedure { .. }
            | LogicalPlan::Call { .. }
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
            | LogicalPlan::AlterTableAddCheck { .. }
            | LogicalPlan::DropTableCascade { .. }
            | LogicalPlan::Notification(_)
            | LogicalPlan::RowSecurity(_)
            | LogicalPlan::AlterTableAlterColumn { .. }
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
        }
    }

    let mut tables = Vec::new();
    collect_plan(plan, &mut tables);
    tables.sort();
    tables.dedup();
    tables
}

/// Handle USE BRANCH
fn handle_use_branch(executor: &Executor, branch_name: &str) -> Result<Box<dyn PhysicalOperator>> {
    tracing::info!("Executing USE BRANCH {}", branch_name);

    if let Some(storage) = executor.storage() {
        // sprinter 6bc4a4040eb7 (B1): bind THIS session (the one whose
        // statement runs on this thread) to the branch — resolved as ACTIVE, so
        // an unknown, dropped or merged branch is refused 3D000 — and nobody
        // else. `main` returns the session to main.
        storage.use_branch(branch_name)?;

        tracing::debug!("Session switched to branch '{}'", branch_name);
    } else {
        return Err(Error::execution("No storage engine available"));
    }

    // Return empty result set
    Ok(Box::new(
        ScanOperator::new(
            "".to_string(),
            Arc::new(crate::Schema { columns: vec![] }),
            None,
            vec![],
            vec![],
        )
        .with_timeout(executor.timeout_ctx()),
    ))
}

/// Handle SHOW BRANCHES
fn handle_show_branches(executor: &Executor) -> Result<Box<dyn PhysicalOperator>> {
    tracing::info!("Executing SHOW BRANCHES");

    if let Some(storage) = executor.storage() {
        // Get all branches
        let branches = storage.list_branches_for_catalog()?;

        tracing::debug!("Found {} branches", branches.len());

        // Convert to tuples
        let mut tuples = Vec::new();
        for branch_meta in branches {
            // Format state as string
            let state_str = match branch_meta.state {
                crate::storage::BranchState::Active => "Active".to_string(),
                crate::storage::BranchState::Merged {
                    into_branch,
                    at_timestamp,
                } => {
                    format!("Merged into branch {} at {}", into_branch, at_timestamp)
                }
                crate::storage::BranchState::Dropped { at_timestamp } => {
                    format!("Dropped at {}", at_timestamp)
                }
            };

            // Get parent branch name (if any)
            let parent_name = if let Some(parent_id) = branch_meta.parent_id {
                storage.get_branch_name(parent_id)
            } else {
                None
            };

            let telemetry = storage.branch_telemetry(&branch_meta)?;
            let to_i64 = |v: u64| i64::try_from(v).unwrap_or(i64::MAX);

            let tuple = crate::Tuple::new(vec![
                crate::Value::String(branch_meta.name.clone()),
                crate::Value::Int8(branch_meta.branch_id as i64),
                parent_name.map(crate::Value::String).unwrap_or(crate::Value::Null),
                branch_meta
                    .created_at_wall_clock()
                    .map(crate::Value::Timestamp)
                    .unwrap_or(crate::Value::Null),
                crate::Value::String(state_str),
                crate::Value::String(telemetry.branch_mode.to_string()),
                crate::Value::String(telemetry.storage_status),
                crate::Value::Int8(to_i64(telemetry.live_bytes)),
                telemetry
                    .delta_bytes
                    .map(|b| crate::Value::Int8(to_i64(b)))
                    .unwrap_or(crate::Value::Null),
                crate::Value::Int8(to_i64(telemetry.hwm_bytes)),
                telemetry
                    .modified_rows
                    .map(|r| crate::Value::Int8(to_i64(r)))
                    .unwrap_or(crate::Value::Null),
            ]);
            tuples.push(tuple);
        }

        // Create schema for SHOW BRANCHES output
        let col = |name: &str, data_type: crate::DataType, nullable: bool| crate::Column {
            name: name.to_string(),
            data_type,
            nullable,
            primary_key: false,
            source_table: None,
            source_table_name: None,
            default_expr: None,
            unique: false,
            storage_mode: crate::ColumnStorageMode::Default,
        };
        let schema = Arc::new(crate::Schema {
            columns: vec![
                col("branch_name", crate::DataType::Text, false),
                col("branch_id", crate::DataType::Int8, false),
                col("parent_branch", crate::DataType::Text, true),
                col("created_at", crate::DataType::Timestamp, true),
                col("state", crate::DataType::Text, false),
                col("branch_mode", crate::DataType::Text, false),
                col("storage_status", crate::DataType::Text, false),
                col("live_bytes", crate::DataType::Int8, false),
                col("delta_bytes", crate::DataType::Int8, true),
                col("hwm_bytes", crate::DataType::Int8, false),
                col("modified_rows", crate::DataType::Int8, true),
            ],
        });

        // Return materialized result
        Ok(Box::new(MaterializedOperator::new(tuples, schema)))
    } else {
        Err(Error::execution("No storage engine available"))
    }
}

/// Handle CREATE VIEW (regular, non-materialized view)
fn handle_create_view(
    executor: &mut Executor,
    name: &str,
    query_sql: &str,
    if_not_exists: bool,
    or_replace: bool,
    creator_schema: Option<String>,
    security_invoker: Option<bool>,
) -> Result<Box<dyn PhysicalOperator>> {
    tracing::info!(
        "CREATE{}VIEW {} (IF NOT EXISTS: {})",
        if or_replace { " OR REPLACE " } else { " " },
        name,
        if_not_exists
    );

    let storage = executor
        .storage()
        .ok_or_else(|| Error::execution("No storage engine available"))?;

    // Parse the query to get the schema
    let parser = crate::sql::Parser::new();
    let stmt = parser.parse_one(query_sql)?;

    // Plan the query to get the schema. Plan under the CREATING session's schema
    // so a body that references a schema-local table (bare name under a
    // non-`public` `search_path`) derives the correct result columns — the same
    // schema the body will later bind to at read time.
    let catalog = storage.catalog();
    let mut creator_search_path = crate::sql::functions::active_search_path_schemas();
    if let Some(ref cs) = creator_schema {
        let low = cs.to_ascii_lowercase();
        if !creator_search_path.iter().any(|s| s == &low) {
            creator_search_path.insert(0, low);
        }
    }
    let planner = crate::sql::Planner::with_catalog(&catalog)
        .with_current_schema(creator_schema.clone())
        .with_search_path(creator_search_path.clone());
    // Privileges: the body is planned for its columns, not run. Who may read
    // through the view is decided each time it is read.
    let plan = planner.statement_to_plan_unchecked(stmt)?;
    let schema = (*plan.schema()).clone();

    // Create view metadata, capturing the creator's schema and full ordered
    // search_path so the body binds at CREATE (not per-reader).
    let metadata = crate::storage::ViewMetadata::new(name.to_string(), query_sql.to_string(), schema)
        .with_or_replace(or_replace)
        .with_creator_schema(creator_schema)
        .with_creator_search_path(creator_search_path);

    // Store the view
    let stored_at = metadata.created_at;
    let view_catalog = storage.view_catalog();
    // 5.0: a replaced view keeps its recorded owner.
    let prior_owner = crate::rls::view::recorded_owner(storage, name)?;
    view_catalog.create_view(metadata, if_not_exists, or_replace)?;
    // 5.0: whose rights the view is read with (`security_invoker`).
    crate::rls::view::record_created(storage, name, security_invoker, stored_at, prior_owner)?;

    tracing::info!("Successfully created view '{}'", name);

    // Return empty result set for DDL
    Ok(Box::new(
        ScanOperator::new(
            "".to_string(),
            Arc::new(crate::Schema { columns: vec![] }),
            None,
            vec![],
            vec![],
        )
        .with_timeout(executor.timeout_ctx()),
    ))
}

/// Handle DROP VIEW
fn handle_drop_view(executor: &Executor, name: &str, if_exists: bool) -> Result<Box<dyn PhysicalOperator>> {
    tracing::info!("DROP VIEW {} (IF EXISTS: {})", name, if_exists);

    let storage = executor
        .storage()
        .ok_or_else(|| Error::execution("No storage engine available"))?;

    // Drop the view
    let view_catalog = storage.view_catalog();
    view_catalog.drop_view(name, if_exists)?;
    crate::rls::view::forget(storage, name)?;

    tracing::info!("Successfully dropped view '{}'", name);

    // Return empty result set for DDL
    Ok(Box::new(
        ScanOperator::new(
            "".to_string(),
            Arc::new(crate::Schema { columns: vec![] }),
            None,
            vec![],
            vec![],
        )
        .with_timeout(executor.timeout_ctx()),
    ))
}
