//! Query optimizer
//!
//! Provides rule-based query optimization to improve query execution performance.
//!
//! The optimizer applies a series of transformation rules to logical query plans,
//! producing equivalent but more efficient execution strategies.

pub mod cost;
pub mod planner;
pub mod rules;

use tracing::debug;

use crate::sql::logical_plan::{LogicalExpr, LogicalPlan};
use crate::Result;
use cost::{CostEstimator, StatsCatalog};
use rules::{create_default_rules, OptimizationRule};

/// Query optimizer configuration
#[derive(Debug, Clone)]
pub struct OptimizerConfig {
    /// Maximum number of optimization passes
    pub max_passes: usize,
    /// Enable verbose logging
    pub verbose: bool,
    /// Optimization timeout in milliseconds (0 = no timeout)
    pub timeout_ms: u64,
}

impl Default for OptimizerConfig {
    fn default() -> Self {
        Self {
            max_passes: 10,
            verbose: false,
            timeout_ms: 0,
        }
    }
}

impl OptimizerConfig {
    /// Create a new optimizer configuration
    pub fn new() -> Self {
        Self::default()
    }

    /// Set maximum number of optimization passes
    pub fn with_max_passes(mut self, max_passes: usize) -> Self {
        self.max_passes = max_passes;
        self
    }

    /// Enable verbose logging
    pub fn with_verbose(mut self, verbose: bool) -> Self {
        self.verbose = verbose;
        self
    }

    /// Set optimization timeout
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }
}

enum OptFrame {
    Filter {
        predicate: LogicalExpr,
    },
    Project {
        exprs: Vec<LogicalExpr>,
        aliases: Vec<String>,
        distinct: bool,
        distinct_on: Option<Vec<LogicalExpr>>,
        source_alias: Option<String>,
    },
    Join {
        join_type: crate::sql::logical_plan::JoinType,
        on: Option<LogicalExpr>,
        lateral: bool,
    },
    Aggregate {
        group_by: Vec<LogicalExpr>,
        aggr_exprs: Vec<LogicalExpr>,
        having: Option<LogicalExpr>,
    },
    Sort {
        exprs: Vec<LogicalExpr>,
        asc: Vec<bool>,
    },
    Limit {
        limit: usize,
        offset: usize,
        limit_param: Option<usize>,
        offset_param: Option<usize>,
    },
    LockRows {
        tables: Vec<String>,
        mode: crate::storage::row_locks::RowLockMode,
        wait_policy: crate::storage::row_locks::RowLockWaitPolicy,
    },
    InsertSelect {
        table_name: String,
        columns: Option<Vec<String>>,
        returning: Option<Vec<crate::sql::logical_plan::ReturningItem>>,
        on_conflict: Option<crate::sql::logical_plan::OnConflictAction>,
    },
    CreateTableAs {
        name: String,
        column_names: Vec<String>,
        if_not_exists: bool,
        with_data: bool,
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
    With {
        recursive: bool,
        cte_meta: Vec<(String, Option<crate::sql::logical_plan::SafeLogicalPlan>, Option<Vec<String>>)>,
    },
    Explain {
        options: crate::sql::ExplainOptions,
    },
}

enum OptTask {
    Visit {
        plan: crate::sql::logical_plan::SafeLogicalPlan,
        tree_depth: usize,
        pass_depth: usize,
    },
    Rebuild {
        frame: OptFrame,
        tree_depth: usize,
        pass_depth: usize,
    },
}

/// Query optimizer
///
/// Applies optimization rules to logical plans to improve query performance.
/// The optimizer uses a cost-based approach with table statistics.
pub struct Optimizer {
    /// Optimization rules
    rules: Vec<Box<dyn OptimizationRule>>,
    /// Cost estimator with statistics
    cost_estimator: CostEstimator,
    /// Configuration
    config: OptimizerConfig,
}

impl Optimizer {
    /// Create a new optimizer with default rules
    pub fn new(stats: StatsCatalog) -> Self {
        Self {
            rules: create_default_rules(),
            cost_estimator: CostEstimator::new(stats),
            config: OptimizerConfig::default(),
        }
    }

    /// Create optimizer with custom configuration
    pub fn with_config(stats: StatsCatalog, config: OptimizerConfig) -> Self {
        Self {
            rules: create_default_rules(),
            cost_estimator: CostEstimator::new(stats),
            config,
        }
    }

    /// Create optimizer with custom rules
    pub fn with_rules(stats: StatsCatalog, rules: Vec<Box<dyn OptimizationRule>>, config: OptimizerConfig) -> Self {
        Self {
            rules,
            cost_estimator: CostEstimator::new(stats),
            config,
        }
    }

    /// Get a reference to the cost estimator
    pub fn cost_estimator(&self) -> &CostEstimator {
        &self.cost_estimator
    }

    /// Get a mutable reference to the cost estimator
    pub fn cost_estimator_mut(&mut self) -> &mut CostEstimator {
        &mut self.cost_estimator
    }

    /// Optimize a logical plan
    ///
    /// Applies optimization rules iteratively until no more improvements
    /// can be made or the maximum number of passes is reached.
    pub fn optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        let start_time = std::time::Instant::now();
        let mut current_plan = crate::sql::logical_plan::SafeLogicalPlan::new(plan);
        let mut pass_count = 0;

        // Calculate initial cost for comparison
        let initial_cost = self.cost_estimator.estimate_cost(&current_plan).unwrap_or(f64::MAX);

        if self.config.verbose {
            debug!("=== Query Optimizer ===");
            debug!("Initial cost: {:.2}", initial_cost);
            debug!("Max passes: {}", self.config.max_passes);
        }

        // Apply optimization rules iteratively
        while pass_count < self.config.max_passes {
            // Check timeout
            if self.config.timeout_ms > 0 {
                let elapsed = start_time.elapsed().as_millis() as u64;
                if elapsed > self.config.timeout_ms {
                    if self.config.verbose {
                        debug!("Optimization timeout after {} passes", pass_count);
                    }
                    break;
                }
            }

            pass_count += 1;
            let mut plan_changed = false;

            if self.config.verbose {
                debug!("--- Pass {} ---", pass_count);
            }

            // Apply each rule
            for rule in &self.rules {
                // Check if rule is applicable
                if !rule.is_applicable(&current_plan) {
                    continue;
                }

                // Try to apply the rule
                match rule.apply((*current_plan).clone(), &self.cost_estimator) {
                    Ok(Some(new_plan)) => {
                        let new_plan = crate::sql::logical_plan::SafeLogicalPlan::new(new_plan);
                        // Calculate cost of new plan
                        let new_cost = self.cost_estimator.estimate_cost(&new_plan).unwrap_or(f64::MAX);
                        let old_cost = self.cost_estimator.estimate_cost(&current_plan).unwrap_or(f64::MAX);

                        // Only accept if cost improved or stayed the same
                        if new_cost <= old_cost {
                            if self.config.verbose {
                                debug!("  Applied {}: cost {:.2} -> {:.2}", rule.name(), old_cost, new_cost);
                            }
                            current_plan = new_plan;
                            plan_changed = true;
                        } else if self.config.verbose {
                            debug!(
                                "  Rejected {}: cost would increase {:.2} -> {:.2}",
                                rule.name(),
                                old_cost,
                                new_cost
                            );
                        }
                    }
                    Ok(None) => {
                        // Rule not applicable or no change
                    }
                    Err(e) => {
                        // Log error but continue optimization
                        if self.config.verbose {
                            debug!("  Error applying {}: {}", rule.name(), e);
                        }
                    }
                }
            }

            // If no rules made changes, we're done
            if !plan_changed {
                if self.config.verbose {
                    debug!("No more optimizations possible");
                }
                break;
            }
        }

        // Calculate final cost
        let final_cost = self.cost_estimator.estimate_cost(&current_plan).unwrap_or(f64::MAX);

        if self.config.verbose {
            let improvement = if initial_cost > 0.0 {
                ((initial_cost - final_cost) / initial_cost) * 100.0
            } else {
                0.0
            };

            debug!("=== Optimization Complete ===");
            debug!("Passes: {}", pass_count);
            debug!("Initial cost: {:.2}", initial_cost);
            debug!("Final cost: {:.2}", final_cost);
            debug!("Improvement: {:.1}%", improvement);
            debug!("Time: {:?}", start_time.elapsed());
        }

        Ok(current_plan.into_inner())
    }

    /// Optimize a plan tree recursively
    ///
    /// This method recursively optimizes each node in the plan tree,
    /// applying optimizations bottom-up.
    pub fn optimize_recursive(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        self.optimize_recursive_inner(plan, 0, 0)
    }

    #[inline(never)]
    fn push_opt_visit(
        &self,
        plan: crate::sql::logical_plan::SafeLogicalPlan,
        tree_depth: usize,
        pass_depth: usize,
        work: &mut Vec<OptTask>,
        out: &mut Vec<crate::sql::logical_plan::SafeLogicalPlan>,
    ) -> Result<()> {
        const MAX_OPT_TREE_DEPTH: usize = 96;
        if tree_depth > MAX_OPT_TREE_DEPTH {
            drop(plan);
            return Err(crate::Error::sql_state(
                "54001",
                "query plan exceeds maximum nesting depth",
            ));
        }
        let next_tree = tree_depth + 1;
        match plan.into_inner() {
            LogicalPlan::Filter { input, predicate } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::Filter { predicate },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*input),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::Project {
                input,
                exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias,
            } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::Project {
                        exprs,
                        aliases,
                        distinct,
                        distinct_on,
                        source_alias,
                    },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*input),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                lateral,
            } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::Join {
                        join_type,
                        on,
                        lateral,
                    },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*right),
                    tree_depth: next_tree,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*left),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::Aggregate {
                        group_by,
                        aggr_exprs,
                        having,
                    },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*input),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::Sort { input, exprs, asc } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::Sort { exprs, asc },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*input),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::Limit {
                input,
                limit,
                offset,
                limit_param,
                offset_param,
            } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::Limit {
                        limit,
                        offset,
                        limit_param,
                        offset_param,
                    },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*input),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::LockRows {
                input,
                tables,
                mode,
                wait_policy,
            } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::LockRows {
                        tables,
                        mode,
                        wait_policy,
                    },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*input),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::InsertSelect {
                table_name,
                columns,
                source,
                returning,
                on_conflict,
            } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::InsertSelect {
                        table_name,
                        columns,
                        returning,
                        on_conflict,
                    },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*source),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::CreateTableAs {
                name,
                column_names,
                if_not_exists,
                query,
                with_data,
            } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::CreateTableAs {
                        name,
                        column_names,
                        if_not_exists,
                        with_data,
                    },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*query),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::Union { left, right, all } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::Union { all },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*right),
                    tree_depth: next_tree,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*left),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::Intersect { left, right, all } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::Intersect { all },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*right),
                    tree_depth: next_tree,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*left),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::Except { left, right, all } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::Except { all },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*right),
                    tree_depth: next_tree,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*left),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            LogicalPlan::With { ctes, query, recursive } => {
                let mut cte_meta = Vec::with_capacity(ctes.len());
                let mut cte_visits = Vec::new();
                for (name, cte_plan, col_aliases) in ctes {
                    if recursive {
                        cte_meta.push((name, Some(crate::sql::logical_plan::SafeLogicalPlan::new(*cte_plan)), col_aliases));
                    } else {
                        cte_meta.push((name, None, col_aliases));
                        cte_visits.push(crate::sql::logical_plan::SafeLogicalPlan::new(*cte_plan));
                    }
                }
                work.push(OptTask::Rebuild {
                    frame: OptFrame::With { recursive, cte_meta },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*query),
                    tree_depth: next_tree,
                    pass_depth,
                });
                for cte_plan in cte_visits.into_iter().rev() {
                    work.push(OptTask::Visit {
                        plan: cte_plan,
                        tree_depth: next_tree,
                        pass_depth,
                    });
                }
            }
            LogicalPlan::Explain { input, options } => {
                work.push(OptTask::Rebuild {
                    frame: OptFrame::Explain { options },
                    tree_depth,
                    pass_depth,
                });
                work.push(OptTask::Visit {
                    plan: crate::sql::logical_plan::SafeLogicalPlan::new(*input),
                    tree_depth: next_tree,
                    pass_depth,
                });
            }
            leaf => {
                let node = crate::sql::logical_plan::SafeLogicalPlan::new(leaf);
                self.finish_opt_node(node, tree_depth, pass_depth, work, out)?;
            }
        }
        Ok(())
    }

    #[inline(never)]
    fn rebuild_opt_frame(
        &self,
        frame: OptFrame,
        tree_depth: usize,
        pass_depth: usize,
        work: &mut Vec<OptTask>,
        out: &mut Vec<crate::sql::logical_plan::SafeLogicalPlan>,
    ) -> Result<()> {
        let next_tree = tree_depth + 1;
        let pop_out = |out: &mut Vec<crate::sql::logical_plan::SafeLogicalPlan>| -> LogicalPlan {
            out.pop()
                .map(crate::sql::logical_plan::SafeLogicalPlan::into_inner)
                .unwrap_or(LogicalPlan::DualScan)
        };
        let optimized = match frame {
            OptFrame::Filter { predicate } => LogicalPlan::Filter {
                input: Box::new(pop_out(out)),
                predicate,
            },
            OptFrame::Project {
                exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias,
            } => {
                let optimized_input = pop_out(out);
                let opt_exprs =
                    if matches!(&optimized_input, LogicalPlan::DualScan) && exprs.iter().any(Self::expr_has_subquery)
                    {
                        exprs
                            .into_iter()
                            .map(|e| self.optimize_expr_subqueries(e, next_tree, pass_depth))
                            .collect::<Result<Vec<_>>>()?
                    } else {
                        exprs
                    };
                LogicalPlan::Project {
                    input: Box::new(optimized_input),
                    exprs: opt_exprs,
                    aliases,
                    distinct,
                    distinct_on,
                    source_alias,
                }
            }
            OptFrame::Join {
                join_type,
                on,
                lateral,
            } => {
                let optimized_right = pop_out(out);
                let optimized_left = pop_out(out);
                LogicalPlan::Join {
                    left: Box::new(optimized_left),
                    right: Box::new(optimized_right),
                    join_type,
                    on,
                    lateral,
                }
            }
            OptFrame::Aggregate {
                group_by,
                aggr_exprs,
                having,
            } => LogicalPlan::Aggregate {
                input: Box::new(pop_out(out)),
                group_by,
                aggr_exprs,
                having,
            },
            OptFrame::Sort { exprs, asc } => LogicalPlan::Sort {
                input: Box::new(pop_out(out)),
                exprs,
                asc,
            },
            OptFrame::Limit {
                limit,
                offset,
                limit_param,
                offset_param,
            } => LogicalPlan::Limit {
                input: Box::new(pop_out(out)),
                limit,
                offset,
                limit_param,
                offset_param,
            },
            OptFrame::LockRows {
                tables,
                mode,
                wait_policy,
            } => LogicalPlan::LockRows {
                input: Box::new(pop_out(out)),
                tables,
                mode,
                wait_policy,
            },
            OptFrame::InsertSelect {
                table_name,
                columns,
                returning,
                on_conflict,
            } => LogicalPlan::InsertSelect {
                table_name,
                columns,
                source: Box::new(pop_out(out)),
                returning,
                on_conflict,
            },
            OptFrame::CreateTableAs {
                name,
                column_names,
                if_not_exists,
                with_data,
            } => LogicalPlan::CreateTableAs {
                name,
                column_names,
                if_not_exists,
                query: Box::new(pop_out(out)),
                with_data,
            },
            OptFrame::Union { all } => {
                let optimized_right = pop_out(out);
                let optimized_left = pop_out(out);
                LogicalPlan::Union {
                    left: Box::new(optimized_left),
                    right: Box::new(optimized_right),
                    all,
                }
            }
            OptFrame::Intersect { all } => {
                let optimized_right = pop_out(out);
                let optimized_left = pop_out(out);
                LogicalPlan::Intersect {
                    left: Box::new(optimized_left),
                    right: Box::new(optimized_right),
                    all,
                }
            }
            OptFrame::Except { all } => {
                let optimized_right = pop_out(out);
                let optimized_left = pop_out(out);
                LogicalPlan::Except {
                    left: Box::new(optimized_left),
                    right: Box::new(optimized_right),
                    all,
                }
            }
            OptFrame::With { recursive, cte_meta } => {
                let optimized_query = pop_out(out);
                let mut optimized_ctes = Vec::with_capacity(cte_meta.len());
                if recursive {
                    for (name, opt_cte, col_aliases) in cte_meta {
                        let cte = opt_cte
                            .map(crate::sql::logical_plan::SafeLogicalPlan::into_inner)
                            .unwrap_or(LogicalPlan::DualScan);
                        optimized_ctes.push((name, Box::new(cte), col_aliases));
                    }
                } else {
                    for (name, _, col_aliases) in cte_meta.into_iter().rev() {
                        let cte = pop_out(out);
                        optimized_ctes.push((name, Box::new(cte), col_aliases));
                    }
                    optimized_ctes.reverse();
                }
                LogicalPlan::With {
                    ctes: optimized_ctes,
                    query: Box::new(optimized_query),
                    recursive,
                }
            }
            OptFrame::Explain { options } => LogicalPlan::Explain {
                input: Box::new(pop_out(out)),
                options,
            },
        };
        self.finish_opt_node(
            crate::sql::logical_plan::SafeLogicalPlan::new(optimized),
            tree_depth,
            pass_depth,
            work,
            out,
        )
    }

    #[inline(never)]
    fn finish_opt_node(
        &self,
        optimized: crate::sql::logical_plan::SafeLogicalPlan,
        tree_depth: usize,
        pass_depth: usize,
        work: &mut Vec<OptTask>,
        out: &mut Vec<crate::sql::logical_plan::SafeLogicalPlan>,
    ) -> Result<()> {
        let rewritten = crate::sql::logical_plan::SafeLogicalPlan::new(self.optimize((*optimized).clone())?);
        if *rewritten != *optimized && pass_depth + 1 < self.config.max_passes {
            drop(optimized);
            work.push(OptTask::Visit {
                plan: rewritten,
                tree_depth,
                pass_depth: pass_depth + 1,
            });
        } else {
            out.push(rewritten);
        }
        Ok(())
    }

    #[inline(never)]
    fn optimize_recursive_inner(
        &self,
        plan: LogicalPlan,
        tree_depth: usize,
        pass_depth: usize,
    ) -> Result<LogicalPlan> {
        let mut work = vec![OptTask::Visit {
            plan: crate::sql::logical_plan::SafeLogicalPlan::new(plan),
            tree_depth,
            pass_depth,
        }];
        let mut out: Vec<crate::sql::logical_plan::SafeLogicalPlan> = Vec::new();

        while let Some(task) = work.pop() {
            match task {
                OptTask::Visit {
                    plan,
                    tree_depth,
                    pass_depth,
                } => self.push_opt_visit(plan, tree_depth, pass_depth, &mut work, &mut out)?,
                OptTask::Rebuild {
                    frame,
                    tree_depth,
                    pass_depth,
                } => self.rebuild_opt_frame(frame, tree_depth, pass_depth, &mut work, &mut out)?,
            }
        }

        Ok(out
            .pop()
            .map(crate::sql::logical_plan::SafeLogicalPlan::into_inner)
            .unwrap_or(LogicalPlan::DualScan))
    }

    /// Zero-alloc predicate returning whether `expr` contains a subquery plan node.
    fn expr_has_subquery(expr: &LogicalExpr) -> bool {
        let mut stack = vec![expr];
        while let Some(node) = stack.pop() {
            match node {
                LogicalExpr::ScalarSubquery { .. } | LogicalExpr::InSubquery { .. } | LogicalExpr::Exists { .. } => {
                    return true;
                }
                LogicalExpr::BinaryExpr { left, right, .. } => {
                    stack.push(left.as_ref());
                    stack.push(right.as_ref());
                }
                LogicalExpr::UnaryExpr { expr, .. }
                | LogicalExpr::Cast { expr, .. }
                | LogicalExpr::IsNull { expr, .. } => {
                    stack.push(expr.as_ref());
                }
                LogicalExpr::Between { expr, low, high, .. } => {
                    stack.push(expr.as_ref());
                    stack.push(low.as_ref());
                    stack.push(high.as_ref());
                }
                LogicalExpr::InList { expr, list, .. } => {
                    stack.push(expr.as_ref());
                    stack.extend(list.iter());
                }
                LogicalExpr::Case {
                    expr,
                    when_then,
                    else_result,
                } => {
                    if let Some(e) = expr.as_deref() {
                        stack.push(e);
                    }
                    for (w, t) in when_then {
                        stack.push(w);
                        stack.push(t);
                    }
                    if let Some(e) = else_result.as_deref() {
                        stack.push(e);
                    }
                }
                LogicalExpr::ScalarFunction { args, .. } | LogicalExpr::AggregateFunction { args, .. } => {
                    stack.extend(args.iter());
                }
                LogicalExpr::Tuple { items } => stack.extend(items.iter()),
                LogicalExpr::ArraySubscript { array, index } => {
                    stack.push(array.as_ref());
                    stack.push(index.as_ref());
                }
                _ => {}
            }
        }
        false
    }

    /// Recursively optimize subquery plans inside uncorrelated expressions.
    fn optimize_expr_subqueries(&self, expr: LogicalExpr, tree_depth: usize, pass_depth: usize) -> Result<LogicalExpr> {
        self.optimize_expr_subqueries_inner(expr, tree_depth, pass_depth, 0)
    }

    #[inline(never)]
    fn optimize_expr_subqueries_inner(
        &self,
        expr: LogicalExpr,
        tree_depth: usize,
        pass_depth: usize,
        expr_depth: usize,
    ) -> Result<LogicalExpr> {
        if expr_depth > 256 {
            return Err(crate::Error::sql_state(
                "54001",
                "expression exceeds maximum nesting depth",
            ));
        }
        let next = expr_depth + 1;
        match expr {
            LogicalExpr::ScalarSubquery { subquery } => Ok(LogicalExpr::ScalarSubquery {
                subquery: Box::new(self.optimize_recursive_inner(*subquery, tree_depth + 1, pass_depth)?),
            }),
            LogicalExpr::InSubquery {
                expr,
                subquery,
                negated,
            } => Ok(LogicalExpr::InSubquery {
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, pass_depth, next)?),
                subquery: Box::new(self.optimize_recursive_inner(*subquery, tree_depth + 1, pass_depth)?),
                negated,
            }),
            LogicalExpr::Exists { subquery, negated } => Ok(LogicalExpr::Exists {
                subquery: Box::new(self.optimize_recursive_inner(*subquery, tree_depth + 1, pass_depth)?),
                negated,
            }),
            LogicalExpr::BinaryExpr { left, op, right } => Ok(LogicalExpr::BinaryExpr {
                left: Box::new(self.optimize_expr_subqueries_inner(*left, tree_depth, pass_depth, next)?),
                op,
                right: Box::new(self.optimize_expr_subqueries_inner(*right, tree_depth, pass_depth, next)?),
            }),
            LogicalExpr::UnaryExpr { op, expr } => Ok(LogicalExpr::UnaryExpr {
                op,
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, pass_depth, next)?),
            }),
            LogicalExpr::Cast { expr, data_type } => Ok(LogicalExpr::Cast {
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, pass_depth, next)?),
                data_type,
            }),
            LogicalExpr::IsNull { expr, is_null } => Ok(LogicalExpr::IsNull {
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, pass_depth, next)?),
                is_null,
            }),
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated,
            } => Ok(LogicalExpr::Between {
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, pass_depth, next)?),
                low: Box::new(self.optimize_expr_subqueries_inner(*low, tree_depth, pass_depth, next)?),
                high: Box::new(self.optimize_expr_subqueries_inner(*high, tree_depth, pass_depth, next)?),
                negated,
            }),
            LogicalExpr::InList { expr, list, negated } => Ok(LogicalExpr::InList {
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, pass_depth, next)?),
                list: list
                    .into_iter()
                    .map(|item| self.optimize_expr_subqueries_inner(item, tree_depth, pass_depth, next))
                    .collect::<Result<Vec<_>>>()?,
                negated,
            }),
            LogicalExpr::Case {
                expr,
                when_then,
                else_result,
            } => Ok(LogicalExpr::Case {
                expr: expr
                    .map(|e| {
                        self.optimize_expr_subqueries_inner(*e, tree_depth, pass_depth, next)
                            .map(Box::new)
                    })
                    .transpose()?,
                when_then: when_then
                    .into_iter()
                    .map(|(w, t)| {
                        Ok((
                            self.optimize_expr_subqueries_inner(w, tree_depth, pass_depth, next)?,
                            self.optimize_expr_subqueries_inner(t, tree_depth, pass_depth, next)?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?,
                else_result: else_result
                    .map(|e| {
                        self.optimize_expr_subqueries_inner(*e, tree_depth, pass_depth, next)
                            .map(Box::new)
                    })
                    .transpose()?,
            }),
            LogicalExpr::ScalarFunction { fun, args } => Ok(LogicalExpr::ScalarFunction {
                fun,
                args: args
                    .into_iter()
                    .map(|a| self.optimize_expr_subqueries_inner(a, tree_depth, pass_depth, next))
                    .collect::<Result<Vec<_>>>()?,
            }),
            LogicalExpr::AggregateFunction { fun, args, distinct } => Ok(LogicalExpr::AggregateFunction {
                fun,
                args: args
                    .into_iter()
                    .map(|a| self.optimize_expr_subqueries_inner(a, tree_depth, pass_depth, next))
                    .collect::<Result<Vec<_>>>()?,
                distinct,
            }),
            LogicalExpr::Tuple { items } => Ok(LogicalExpr::Tuple {
                items: items
                    .into_iter()
                    .map(|item| self.optimize_expr_subqueries_inner(item, tree_depth, pass_depth, next))
                    .collect::<Result<Vec<_>>>()?,
            }),
            LogicalExpr::ArraySubscript { array, index } => Ok(LogicalExpr::ArraySubscript {
                array: Box::new(self.optimize_expr_subqueries_inner(*array, tree_depth, pass_depth, next)?),
                index: Box::new(self.optimize_expr_subqueries_inner(*index, tree_depth, pass_depth, next)?),
            }),
            other => Ok(other),
        }
    }

    /// Explain optimization decisions for a plan
    ///
    /// Returns a description of what optimizations were applied
    pub fn explain(&self, plan: LogicalPlan) -> Result<String> {
        let mut explanation = String::new();
        let mut current_plan = plan;
        let mut pass_count = 0;

        explanation.push_str("Query Optimization Analysis\n");
        explanation.push_str("===========================\n\n");

        let initial_cost = self.cost_estimator.estimate_cost(&current_plan).unwrap_or(f64::MAX);
        explanation.push_str(&format!("Initial estimated cost: {:.2}\n\n", initial_cost));

        while pass_count < self.config.max_passes {
            pass_count += 1;
            let mut plan_changed = false;

            explanation.push_str(&format!("Pass {}:\n", pass_count));

            for rule in &self.rules {
                if !rule.is_applicable(&current_plan) {
                    continue;
                }

                match rule.apply(current_plan.clone(), &self.cost_estimator) {
                    Ok(Some(new_plan)) => {
                        let new_cost = self.cost_estimator.estimate_cost(&new_plan).unwrap_or(f64::MAX);
                        let old_cost = self.cost_estimator.estimate_cost(&current_plan).unwrap_or(f64::MAX);

                        if new_cost <= old_cost {
                            explanation.push_str(&format!(
                                "  ✓ {}: {:.2} -> {:.2} ({:.1}% improvement)\n",
                                rule.name(),
                                old_cost,
                                new_cost,
                                ((old_cost - new_cost) / old_cost * 100.0).max(0.0)
                            ));
                            current_plan = new_plan;
                            plan_changed = true;
                        }
                    }
                    Ok(None) => {}
                    Err(e) => {
                        explanation.push_str(&format!("  ✗ {}: Error - {}\n", rule.name(), e));
                    }
                }
            }

            if !plan_changed {
                explanation.push_str("  No optimizations applied\n");
                break;
            }

            explanation.push('\n');
        }

        let final_cost = self.cost_estimator.estimate_cost(&current_plan).unwrap_or(f64::MAX);
        let improvement = if initial_cost > 0.0 {
            ((initial_cost - final_cost) / initial_cost) * 100.0
        } else {
            0.0
        };

        explanation.push_str("===========================\n");
        explanation.push_str(&format!("Final estimated cost: {:.2}\n", final_cost));
        explanation.push_str(&format!("Total improvement: {:.1}%\n", improvement));
        explanation.push_str(&format!("Optimization passes: {}\n", pass_count));

        Ok(explanation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::logical_plan::*;
    use crate::{Column, DataType, Schema, Value};
    use cost::{StatsCatalog, TableStats};
    use std::sync::Arc;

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
                Column {
                    name: "age".to_string(),
                    data_type: DataType::Int4,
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
    fn test_optimizer_basic() {
        let mut stats_catalog = StatsCatalog::new();
        stats_catalog.add_table_stats(
            TableStats::new("users".to_string())
                .with_row_count(1000)
                .with_avg_row_size(256),
        );

        let optimizer = Optimizer::new(stats_catalog);
        let schema = create_test_schema();

        let plan = LogicalPlan::Scan {
            table_name: "users".to_string(),
            alias: None,
            schema,
            projection: None,
            as_of: None,
        };

        let result = optimizer.optimize(plan);
        assert!(result.is_ok());
    }

    #[test]
    fn test_optimizer_with_filter() {
        let mut stats_catalog = StatsCatalog::new();
        stats_catalog.add_table_stats(
            TableStats::new("users".to_string())
                .with_row_count(1000)
                .with_avg_row_size(256),
        );

        let config = OptimizerConfig::new().with_verbose(false);
        let optimizer = Optimizer::with_config(stats_catalog, config);
        let schema = create_test_schema();

        // Create a filter plan
        let scan = LogicalPlan::Scan {
            table_name: "users".to_string(),
            alias: None,
            schema,
            projection: None,
            as_of: None,
        };

        let filter = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::Column {
                    table: None,
                    name: "id".to_string(),
                }),
                op: BinaryOperator::Eq,
                right: Box::new(LogicalExpr::Literal(Value::Int4(1))),
            },
        };

        let result = optimizer.optimize(filter);
        assert!(result.is_ok());
    }

    #[test]
    fn test_optimizer_constant_folding() {
        let stats_catalog = StatsCatalog::new();
        let optimizer = Optimizer::new(stats_catalog);
        let schema = create_test_schema();

        // Create plan with constant expression: WHERE 1 + 2 = 3
        let scan = LogicalPlan::Scan {
            table_name: "users".to_string(),
            alias: None,
            schema,
            projection: None,
            as_of: None,
        };

        let filter = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::BinaryExpr {
                    left: Box::new(LogicalExpr::Literal(Value::Int4(1))),
                    op: BinaryOperator::Plus,
                    right: Box::new(LogicalExpr::Literal(Value::Int4(2))),
                }),
                op: BinaryOperator::Eq,
                right: Box::new(LogicalExpr::Literal(Value::Int4(3))),
            },
        };

        let optimized = optimizer.optimize(filter).unwrap();

        // Check that constant was folded completely
        // The expression (1 + 2) = 3 should fold to true
        if let LogicalPlan::Filter { predicate, .. } = optimized {
            assert!(matches!(predicate, LogicalExpr::Literal(Value::Boolean(true))));
        } else {
            panic!("Expected Filter plan");
        }
    }

    #[test]
    fn test_optimizer_explain() {
        let mut stats_catalog = StatsCatalog::new();
        stats_catalog.add_table_stats(
            TableStats::new("users".to_string())
                .with_row_count(1000)
                .with_avg_row_size(256),
        );

        let optimizer = Optimizer::new(stats_catalog);
        let schema = create_test_schema();

        let plan = LogicalPlan::Scan {
            table_name: "users".to_string(),
            alias: None,
            schema,
            projection: None,
            as_of: None,
        };

        let explanation = optimizer.explain(plan);
        assert!(explanation.is_ok());

        let text = explanation.unwrap();
        assert!(text.contains("Query Optimization Analysis"));
        assert!(text.contains("estimated cost"));
    }

    #[test]
    fn test_optimizer_timeout() {
        let stats_catalog = StatsCatalog::new();
        let config = OptimizerConfig::new()
            .with_timeout_ms(1) // Very short timeout
            .with_max_passes(1000);

        let optimizer = Optimizer::with_config(stats_catalog, config);
        let schema = create_test_schema();

        let plan = LogicalPlan::Scan {
            table_name: "users".to_string(),
            alias: None,
            schema,
            projection: None,
            as_of: None,
        };

        // Should complete despite timeout (plan is simple)
        let result = optimizer.optimize(plan);
        assert!(result.is_ok());
    }
}
