//! Physical query planner
//!
//! Converts optimized logical plans into executable physical plans.
//! The physical planner makes concrete decisions about execution strategies,
//! index selection, join algorithms, and operator implementations.

use crate::optimizer::cost::CostEstimator;
use crate::sql::logical_plan::{AsOfClause, JoinType, LogicalExpr, LogicalPlan};
use crate::{Error, Result, Schema};
use std::sync::Arc;
use tracing::debug;

/// Physical execution plan
///
/// Represents a concrete execution strategy with specific operator implementations.
#[derive(Debug, Clone)]
pub enum PhysicalPlan {
    /// Sequential table scan
    TableScan {
        /// Table name
        table_name: String,
        /// Table schema
        schema: Arc<Schema>,
        /// Column indices to read (None = all columns)
        projection: Option<Vec<usize>>,
        /// Time-travel AS OF clause
        as_of: Option<AsOfClause>,
    },

    /// Filter operator (evaluates predicate for each row)
    Filter {
        /// Input plan
        input: Box<PhysicalPlan>,
        /// Filter predicate
        predicate: LogicalExpr,
    },

    /// Projection operator (selects columns)
    Projection {
        /// Input plan
        input: Box<PhysicalPlan>,
        /// Expressions to evaluate
        exprs: Vec<LogicalExpr>,
        /// Output column names
        aliases: Vec<String>,
    },

    /// Hash join operator (optimal for large tables with equality joins)
    HashJoin {
        /// Left (build) side
        left: Box<PhysicalPlan>,
        /// Right (probe) side
        right: Box<PhysicalPlan>,
        /// Join type
        join_type: JoinType,
        /// Join condition
        on: Option<LogicalExpr>,
    },

    /// Nested loop join operator (optimal for small tables or non-equality joins)
    NestedLoopJoin {
        /// Left (outer) side
        left: Box<PhysicalPlan>,
        /// Right (inner) side
        right: Box<PhysicalPlan>,
        /// Join type
        join_type: JoinType,
        /// Join condition
        on: Option<LogicalExpr>,
    },

    /// Hash aggregate operator
    HashAggregate {
        /// Input plan
        input: Box<PhysicalPlan>,
        /// Group by expressions
        group_by: Vec<LogicalExpr>,
        /// Aggregate expressions
        aggr_exprs: Vec<LogicalExpr>,
        /// Optional HAVING filter
        having: Option<LogicalExpr>,
    },

    /// Sort operator
    Sort {
        /// Input plan
        input: Box<PhysicalPlan>,
        /// Sort expressions
        exprs: Vec<LogicalExpr>,
        /// Sort direction (true = ascending)
        asc: Vec<bool>,
    },

    /// Limit operator
    Limit {
        /// Input plan
        input: Box<PhysicalPlan>,
        /// Number of rows to return
        limit: usize,
        /// Number of rows to skip
        offset: usize,
    },
}

static EMPTY_PHYSICAL_SCHEMA: std::sync::LazyLock<Arc<Schema>> =
    std::sync::LazyLock::new(|| Arc::new(Schema::new(Vec::new())));

fn empty_physical_plan() -> PhysicalPlan {
    PhysicalPlan::TableScan {
        table_name: String::new(),
        schema: Arc::clone(&EMPTY_PHYSICAL_SCHEMA),
        projection: None,
        as_of: None,
    }
}

fn has_as_of_timestamp_expr(as_of: Option<&AsOfClause>) -> bool {
    let Some(first) = as_of else {
        return false;
    };
    let mut stack = vec![first];
    while let Some(clause) = stack.pop() {
        match clause {
            AsOfClause::TimestampExpr(_) => return true,
            AsOfClause::VersionsBetween { start, end } => {
                stack.push(start);
                stack.push(end);
            }
            _ => {}
        }
    }
    false
}

fn push_as_of_expr(as_of: AsOfClause, exprs: &mut Vec<LogicalExpr>) {
    let mut stack = vec![as_of];
    while let Some(clause) = stack.pop() {
        match clause {
            AsOfClause::TimestampExpr(e) => exprs.push(*e),
            AsOfClause::VersionsBetween { start, end } => {
                stack.push(*start);
                stack.push(*end);
            }
            _ => {}
        }
    }
}

fn is_plain_table_scan(plan: &PhysicalPlan) -> bool {
    matches!(plan, PhysicalPlan::TableScan { as_of, .. } if !has_as_of_timestamp_expr(as_of.as_ref()))
}

fn is_physical_leaf_or_single_hop(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::TableScan { as_of, .. } => !has_as_of_timestamp_expr(as_of.as_ref()),
        PhysicalPlan::Filter { input, predicate } => {
            is_plain_table_scan(input) && matches!(predicate, LogicalExpr::DefaultValue)
        }
        PhysicalPlan::Limit { input, .. } => is_plain_table_scan(input),
        PhysicalPlan::Projection { input, exprs, .. } | PhysicalPlan::Sort { input, exprs, .. } => {
            is_plain_table_scan(input) && exprs.is_empty()
        }
        PhysicalPlan::HashJoin { left, right, on, .. } | PhysicalPlan::NestedLoopJoin { left, right, on, .. } => {
            is_plain_table_scan(left) && is_plain_table_scan(right) && on.is_none()
        }
        PhysicalPlan::HashAggregate {
            input,
            group_by,
            aggr_exprs,
            having,
        } => {
            is_plain_table_scan(input) && group_by.is_empty() && aggr_exprs.is_empty() && having.is_none()
        }
    }
}

impl Drop for PhysicalPlan {
    fn drop(&mut self) {
        if is_physical_leaf_or_single_hop(self) {
            return;
        }
        let mut stack = vec![std::mem::replace(self, empty_physical_plan())];
        let mut exprs = Vec::new();
        while let Some(mut node) = stack.pop() {
            match &mut node {
                PhysicalPlan::TableScan { as_of, .. } => {
                    if let Some(a) = as_of.take() {
                        push_as_of_expr(a, &mut exprs);
                    }
                }
                PhysicalPlan::Filter { input, predicate } => {
                    if !is_plain_table_scan(input) {
                        stack.push(std::mem::replace(&mut **input, empty_physical_plan()));
                    }
                    exprs.push(std::mem::replace(predicate, LogicalExpr::DefaultValue));
                }
                PhysicalPlan::Projection {
                    input, exprs: p_exprs, ..
                } => {
                    if !is_plain_table_scan(input) {
                        stack.push(std::mem::replace(&mut **input, empty_physical_plan()));
                    }
                    exprs.extend(std::mem::take(p_exprs));
                }
                PhysicalPlan::HashJoin { left, right, on, .. }
                | PhysicalPlan::NestedLoopJoin { left, right, on, .. } => {
                    if !is_plain_table_scan(left) {
                        stack.push(std::mem::replace(&mut **left, empty_physical_plan()));
                    }
                    if !is_plain_table_scan(right) {
                        stack.push(std::mem::replace(&mut **right, empty_physical_plan()));
                    }
                    if let Some(e) = on.take() {
                        exprs.push(e);
                    }
                }
                PhysicalPlan::HashAggregate {
                    input,
                    group_by,
                    aggr_exprs,
                    having,
                } => {
                    if !is_plain_table_scan(input) {
                        stack.push(std::mem::replace(&mut **input, empty_physical_plan()));
                    }
                    exprs.extend(std::mem::take(group_by));
                    exprs.extend(std::mem::take(aggr_exprs));
                    if let Some(e) = having.take() {
                        exprs.push(e);
                    }
                }
                PhysicalPlan::Sort {
                    input, exprs: s_exprs, ..
                } => {
                    if !is_plain_table_scan(input) {
                        stack.push(std::mem::replace(&mut **input, empty_physical_plan()));
                    }
                    exprs.extend(std::mem::take(s_exprs));
                }
                PhysicalPlan::Limit { input, .. } => {
                    if !is_plain_table_scan(input) {
                        stack.push(std::mem::replace(&mut **input, empty_physical_plan()));
                    }
                }
            }
        }
        crate::sql::logical_plan::iterative_drop_logical_exprs(exprs);
    }
}

/// Physical query planner
///
/// Converts logical plans (which describe WHAT to do) into physical plans
/// (which describe HOW to do it). Makes concrete decisions about:
/// - Join algorithms (hash join vs nested loop)
/// - Index selection
/// - Operator implementations
/// - Parallelization strategies
pub struct Planner {
    /// Enable verbose planning output
    verbose: bool,
    /// Cost estimator for making optimization decisions
    cost_estimator: Option<CostEstimator>,
}

impl Default for Planner {
    fn default() -> Self {
        Self::new()
    }
}

impl Planner {
    /// Create a new physical planner without cost estimation
    pub fn new() -> Self {
        Self {
            verbose: false,
            cost_estimator: None,
        }
    }

    /// Create a planner with verbose output
    pub fn with_verbose(verbose: bool) -> Self {
        Self {
            verbose,
            cost_estimator: None,
        }
    }

    /// Create a planner with cost-based optimization
    pub fn with_cost_estimator(cost_estimator: CostEstimator) -> Self {
        Self {
            verbose: false,
            cost_estimator: Some(cost_estimator),
        }
    }

    /// Create a planner with both verbose output and cost estimation
    pub fn with_verbose_and_cost(verbose: bool, cost_estimator: CostEstimator) -> Self {
        Self {
            verbose,
            cost_estimator: Some(cost_estimator),
        }
    }

    /// Convert logical plan to physical plan
    ///
    /// This is the main entry point for physical planning. It recursively
    /// converts each logical operator into its physical counterpart.
    pub fn plan(&self, logical: LogicalPlan) -> Result<PhysicalPlan> {
        self.plan_recursive(logical)
    }

    /// Recursively convert logical plan nodes to physical plan nodes
    fn plan_recursive(&self, mut logical: LogicalPlan) -> Result<PhysicalPlan> {
        let physical = match &mut logical {
            // Table scan - direct conversion
            LogicalPlan::Scan {
                table_name,
                alias: _,
                schema,
                projection,
                as_of,
            } => {
                if self.verbose {
                    debug!("Planning: TableScan({})", table_name);
                }
                PhysicalPlan::TableScan {
                    table_name: std::mem::take(table_name),
                    schema: Arc::clone(schema),
                    projection: projection.take(),
                    as_of: as_of.take(),
                }
            }

            // Filtered scan - table scan with predicate pushed down to storage layer
            LogicalPlan::FilteredScan {
                table_name,
                alias: _,
                schema,
                projection,
                predicate,
                as_of,
            } => {
                if self.verbose {
                    debug!("Planning: FilteredScan({})", table_name);
                }
                let scan = PhysicalPlan::TableScan {
                    table_name: std::mem::take(table_name),
                    schema: Arc::clone(schema),
                    projection: projection.take(),
                    as_of: as_of.take(),
                };
                // If there's a predicate, wrap in a filter
                if let Some(pred) = predicate.take() {
                    PhysicalPlan::Filter {
                        input: Box::new(scan),
                        predicate: pred,
                    }
                } else {
                    scan
                }
            }

            // Filter - plan input, then add filter
            LogicalPlan::Filter { input, predicate } => {
                if self.verbose {
                    debug!("Planning: Filter");
                }
                let physical_input = self.plan_recursive(input.take())?;
                PhysicalPlan::Filter {
                    input: Box::new(physical_input),
                    predicate: std::mem::replace(predicate, LogicalExpr::DefaultValue),
                }
            }

            // Projection - plan input, then add projection
            LogicalPlan::Project {
                input,
                exprs,
                aliases,
                distinct: _,
                distinct_on: _,
                source_alias: _,
            } => {
                if self.verbose {
                    debug!("Planning: Projection ({} columns)", exprs.len());
                }
                let physical_input = self.plan_recursive(input.take())?;
                PhysicalPlan::Projection {
                    input: Box::new(physical_input),
                    exprs: std::mem::take(exprs),
                    aliases: std::mem::take(aliases),
                }
            }

            // Join - use cost-based decision between hash join and nested loop join
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                ..
            } => {
                // Choose join algorithm based on cost estimation (before consuming left/right)
                let use_hash_join = self.should_use_hash_join(left, right, on)?;

                let physical_left = self.plan_recursive(left.take())?;
                let physical_right = self.plan_recursive(right.take())?;

                if use_hash_join {
                    if self.verbose {
                        debug!("Planning: HashJoin ({:?})", join_type);
                    }
                    PhysicalPlan::HashJoin {
                        left: Box::new(physical_left),
                        right: Box::new(physical_right),
                        join_type: *join_type,
                        on: on.take(),
                    }
                } else {
                    if self.verbose {
                        debug!("Planning: NestedLoopJoin ({:?})", join_type);
                    }
                    PhysicalPlan::NestedLoopJoin {
                        left: Box::new(physical_left),
                        right: Box::new(physical_right),
                        join_type: *join_type,
                        on: on.take(),
                    }
                }
            }

            // Aggregation - use hash aggregation
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => {
                if self.verbose {
                    debug!("Planning: HashAggregate");
                }
                let physical_input = self.plan_recursive(input.take())?;
                PhysicalPlan::HashAggregate {
                    input: Box::new(physical_input),
                    group_by: std::mem::take(group_by),
                    aggr_exprs: std::mem::take(aggr_exprs),
                    having: having.take(),
                }
            }

            // Sort - direct conversion
            LogicalPlan::Sort { input, exprs, asc } => {
                if self.verbose {
                    debug!("Planning: Sort");
                }
                let physical_input = self.plan_recursive(input.take())?;
                PhysicalPlan::Sort {
                    input: Box::new(physical_input),
                    exprs: std::mem::take(exprs),
                    asc: std::mem::take(asc),
                }
            }

            // Limit - direct conversion. Parameter indices are
            // discarded here; this physical planner is only wired up
            // for test/demo paths (the main executor reads parameters
            // directly from the LogicalPlan in `executor::mod`).
            LogicalPlan::Limit {
                input, limit, offset, ..
            } => {
                if self.verbose {
                    debug!("Planning: Limit({}, offset={})", limit, offset);
                }
                let physical_input = self.plan_recursive(input.take())?;
                PhysicalPlan::Limit {
                    input: Box::new(physical_input),
                    limit: *limit,
                    offset: *offset,
                }
            }

            // DML/DDL operations - not supported in physical planner
            // These are handled directly by the executor
            LogicalPlan::Insert { .. }
            | LogicalPlan::InsertSelect { .. }
            | LogicalPlan::Update { .. }
            | LogicalPlan::Delete { .. }
            | LogicalPlan::CreateTable { .. }
            | LogicalPlan::CreateTableAs { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::DropTableCascade { .. }
            | LogicalPlan::DropMulti { .. }
            | LogicalPlan::CreateIndex { .. }
            | LogicalPlan::DropIndex { .. }
            | LogicalPlan::CreateSequence { .. }
            | LogicalPlan::AlterSequence(_)
            | LogicalPlan::DropSequence { .. }
            | LogicalPlan::CreateEnumType { .. }
            | LogicalPlan::DropEnumType { .. }
            | LogicalPlan::PgUtilityDdl(_)
            | LogicalPlan::CreateSchema { .. }
            | LogicalPlan::DropSchema { .. }
            | LogicalPlan::DropRole { .. }
            | LogicalPlan::CreateRole { .. }
            | LogicalPlan::AlterRole { .. }
            | LogicalPlan::GrantPrivileges { .. }
            | LogicalPlan::RevokePrivileges { .. }
            | LogicalPlan::AccessControl(_)
            | LogicalPlan::Noop
            | LogicalPlan::Notification(_)
            | LogicalPlan::RowSecurity(_)
            | LogicalPlan::ViewAsOwner { .. }
            | LogicalPlan::CreateExtension { .. }
            | LogicalPlan::DropExtension { .. }
            | LogicalPlan::CreateDatabase { .. }
            | LogicalPlan::DropDatabase { .. }
            | LogicalPlan::AlterColumnStorage { .. }
            | LogicalPlan::AlterTableAddColumn { .. }
            | LogicalPlan::AlterTableDropColumn { .. }
            | LogicalPlan::AlterTableRenameColumn { .. }
            | LogicalPlan::AlterTableAlterColumnNullability { .. }
            | LogicalPlan::AlterTableAlterColumn { .. }
            | LogicalPlan::AlterTableRename { .. }
            | LogicalPlan::AlterTableSetSchema { .. }
            | LogicalPlan::AlterTableAddForeignKey { .. }
            | LogicalPlan::AlterTableAddUnique { .. }
            | LogicalPlan::AlterTableAddPrimaryKey { .. }
            | LogicalPlan::AlterTableAddCheck { .. }
            | LogicalPlan::AlterTableAlterConstraintEnforcement { .. }
            | LogicalPlan::AlterTableDropConstraint { .. }
            | LogicalPlan::Truncate { .. }
            | LogicalPlan::TruncateTables { .. }
            | LogicalPlan::CopyFile { .. }
            | LogicalPlan::CreateBranch { .. }
            | LogicalPlan::DropBranch { .. }
            | LogicalPlan::AlterBranch { .. }
            | LogicalPlan::ResetBranch { .. }
            | LogicalPlan::MergeBranch { .. }
            | LogicalPlan::UseBranch { .. }
            | LogicalPlan::ShowBranches
            | LogicalPlan::CreateMaterializedView { .. }
            | LogicalPlan::RefreshMaterializedView { .. }
            | LogicalPlan::DropMaterializedView { .. }
            | LogicalPlan::AlterMaterializedView { .. }
            | LogicalPlan::CreateView { .. }
            | LogicalPlan::DropView { .. }
            | LogicalPlan::SystemView { .. }
            | LogicalPlan::With { .. }
            | LogicalPlan::CreateTrigger { .. }
            | LogicalPlan::DropTrigger { .. }
            | LogicalPlan::CreateFunction { .. }
            | LogicalPlan::CreateProcedure { .. }
            | LogicalPlan::DropFunction { .. }
            | LogicalPlan::DropProcedure { .. }
            | LogicalPlan::Call { .. }
            | LogicalPlan::MergeInto { .. }
            | LogicalPlan::Do { .. }
            | LogicalPlan::Explain { .. }
            | LogicalPlan::StartTransaction
            | LogicalPlan::Commit
            | LogicalPlan::Rollback
            | LogicalPlan::Savepoint { .. }
            | LogicalPlan::ReleaseSavepoint { .. }
            | LogicalPlan::RollbackToSavepoint { .. }
            | LogicalPlan::Prepare { .. }
            | LogicalPlan::Execute { .. }
            | LogicalPlan::Deallocate { .. }
            | LogicalPlan::SetConstraints { .. }
            | LogicalPlan::Union { .. }
            | LogicalPlan::Intersect { .. }
            | LogicalPlan::Except { .. }
            | LogicalPlan::AlterTableMulti { .. }
            | LogicalPlan::TableFunction { .. }
            | LogicalPlan::LockRows { .. }
            | LogicalPlan::DualScan => {
                return Err(Error::internal(
                    "DML/DDL/CTE/TRIGGER/EXPLAIN/Transaction/Procedural/SetOps/TableFunction/DualScan operations should be executed directly, not planned"
                ));
            }

            // HA Operations (ha-tier1) - handled separately due to cfg attribute limitations
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::Switchover { .. } => {
                return Err(Error::internal(
                    "HA Switchover should be executed directly, not planned",
                ));
            }
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::SwitchoverCheck { .. } => {
                return Err(Error::internal(
                    "HA SwitchoverCheck should be executed directly, not planned",
                ));
            }
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::ClusterStatus => {
                return Err(Error::internal(
                    "HA ClusterStatus should be executed directly, not planned",
                ));
            }
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::SetNodeAlias { .. } => {
                return Err(Error::internal(
                    "HA SetNodeAlias should be executed directly, not planned",
                ));
            }
            #[cfg(feature = "ha-tier1")]
            LogicalPlan::ShowTopology => {
                return Err(Error::internal(
                    "HA ShowTopology should be executed directly, not planned",
                ));
            }
        };

        Ok(physical)
    }

    /// Decide whether to use hash join or nested loop join
    ///
    /// Uses cost estimation if available, otherwise falls back to heuristics:
    /// - Hash join for large tables with equality predicates
    /// - Nested loop join for small tables or non-equality predicates
    fn should_use_hash_join(&self, left: &LogicalPlan, right: &LogicalPlan, on: &Option<LogicalExpr>) -> Result<bool> {
        // If we have a cost estimator, use cost-based decision
        if let Some(ref estimator) = self.cost_estimator {
            // Estimate cardinality of both sides
            let left_card = estimator.estimate_cardinality(left)?;
            let right_card = estimator.estimate_cardinality(right)?;

            // Calculate hash join cost: O(left + right) + hash table build cost
            let hash_build_cost = left_card.min(right_card) * 2.0; // Build hash table on smaller side
            let hash_probe_cost = left_card.max(right_card);
            let hash_join_cost = hash_build_cost + hash_probe_cost;

            // Calculate nested loop join cost: O(left * right)
            let nested_loop_cost = left_card * right_card;

            if self.verbose {
                debug!("Join cost estimation:");
                debug!("  Left cardinality: {:.0}", left_card);
                debug!("  Right cardinality: {:.0}", right_card);
                debug!("  Hash join cost: {:.2}", hash_join_cost);
                debug!("  Nested loop cost: {:.2}", nested_loop_cost);
            }

            // Choose the algorithm with lower cost
            return Ok(hash_join_cost < nested_loop_cost);
        }

        // Fallback to heuristics if no cost estimator available
        // Use nested loop join only if:
        // 1. The join condition is not an equality (hash join requires equality)
        // 2. Both tables are very small (heuristic: assume <100 rows)

        // Check if join condition contains equality
        let has_equality = on.as_ref().is_some_and(|expr| Self::contains_equality(expr));

        // If no equality predicate, must use nested loop
        if !has_equality {
            if self.verbose {
                debug!("Using nested loop join: no equality predicate");
            }
            return Ok(false);
        }

        // Default to hash join for equality predicates
        // (hash join is generally better for medium to large tables)
        Ok(true)
    }

    /// Check if an expression contains an equality operator
    fn contains_equality(expr: &LogicalExpr) -> bool {
        use crate::sql::logical_plan::BinaryOperator;

        match expr {
            LogicalExpr::BinaryExpr { left, op, right } => match op {
                BinaryOperator::Eq => true,
                BinaryOperator::And => Self::contains_equality(left) || Self::contains_equality(right),
                _ => false,
            },
            _ => false,
        }
    }

    /// Explain the physical plan in human-readable format
    pub fn explain(&self, plan: &PhysicalPlan) -> String {
        Self::explain_recursive(plan, 0)
    }

    /// Recursively format physical plan with indentation
    fn explain_recursive(plan: &PhysicalPlan, depth: usize) -> String {
        let indent = "  ".repeat(depth);
        match plan {
            PhysicalPlan::TableScan {
                table_name,
                projection,
                as_of,
                ..
            } => {
                let proj_str = match projection {
                    Some(cols) => format!(" (columns: {:?})", cols),
                    None => " (all columns)".to_string(),
                };
                let as_of_str = match as_of {
                    Some(_) => " [time-travel]",
                    None => "",
                };
                format!("{}TableScan: {}{}{}", indent, table_name, proj_str, as_of_str)
            }
            PhysicalPlan::Filter { input, .. } => {
                format!("{}Filter\n{}", indent, Self::explain_recursive(input, depth + 1))
            }
            PhysicalPlan::Projection { input, exprs, .. } => {
                format!(
                    "{}Projection ({} columns)\n{}",
                    indent,
                    exprs.len(),
                    Self::explain_recursive(input, depth + 1)
                )
            }
            PhysicalPlan::HashJoin {
                left, right, join_type, ..
            } => {
                format!(
                    "{}HashJoin ({:?})\n{}\n{}",
                    indent,
                    join_type,
                    Self::explain_recursive(left, depth + 1),
                    Self::explain_recursive(right, depth + 1)
                )
            }
            PhysicalPlan::NestedLoopJoin {
                left, right, join_type, ..
            } => {
                format!(
                    "{}NestedLoopJoin ({:?})\n{}\n{}",
                    indent,
                    join_type,
                    Self::explain_recursive(left, depth + 1),
                    Self::explain_recursive(right, depth + 1)
                )
            }
            PhysicalPlan::HashAggregate {
                input,
                group_by,
                aggr_exprs,
                ..
            } => {
                format!(
                    "{}HashAggregate (group_by: {}, aggr: {})\n{}",
                    indent,
                    group_by.len(),
                    aggr_exprs.len(),
                    Self::explain_recursive(input, depth + 1)
                )
            }
            PhysicalPlan::Sort { input, exprs, .. } => {
                format!(
                    "{}Sort ({} columns)\n{}",
                    indent,
                    exprs.len(),
                    Self::explain_recursive(input, depth + 1)
                )
            }
            PhysicalPlan::Limit { input, limit, offset } => {
                format!(
                    "{}Limit ({}, offset={})\n{}",
                    indent,
                    limit,
                    offset,
                    Self::explain_recursive(input, depth + 1)
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Column, DataType};

    fn create_test_schema() -> Arc<Schema> {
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
                    name: "name".to_string(),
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

    #[test]
    fn test_plan_table_scan() {
        let planner = Planner::new();
        let schema = create_test_schema();

        let logical = LogicalPlan::Scan {
            table_name: "users".to_string(),
            alias: None,
            schema: schema.clone(),
            projection: None,
            as_of: None,
        };

        let physical = planner.plan(logical).unwrap();

        match &physical {
            PhysicalPlan::TableScan { table_name, .. } => {
                assert_eq!(table_name, "users");
            }
            _ => panic!("Expected TableScan"),
        }
    }

    #[test]
    fn test_plan_filter() {
        let planner = Planner::new();
        let schema = create_test_schema();

        let scan = LogicalPlan::Scan {
            table_name: "users".to_string(),
            alias: None,
            schema,
            projection: None,
            as_of: None,
        };

        let filter = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: LogicalExpr::Column {
                table: None,
                name: "id".to_string(),
            },
        };

        let physical = planner.plan(filter).unwrap();

        match &physical {
            PhysicalPlan::Filter { input, .. } => {
                assert!(matches!(&**input, PhysicalPlan::TableScan { .. }));
            }
            _ => panic!("Expected Filter"),
        }
    }

    #[test]
    fn test_explain_plan() {
        let planner = Planner::new();
        let schema = create_test_schema();

        let scan = PhysicalPlan::TableScan {
            table_name: "users".to_string(),
            schema,
            projection: None,
            as_of: None,
        };

        let explanation = planner.explain(&scan);
        assert!(explanation.contains("TableScan"));
        assert!(explanation.contains("users"));
    }
}
