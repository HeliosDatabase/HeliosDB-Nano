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

const MAX_OPTIMIZER_SUBQUERY_DEPTH: usize = 256;
const MAX_OPT_TREE_DEPTH: usize = 96;
const MAX_OPT_EXPR_DEPTH: usize = 256;

enum PlanShell {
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
        ctes: Vec<(String, Option<Box<LogicalPlan>>, Option<Vec<String>>)>,
        recursive: bool,
    },
    Explain {
        options: crate::sql::explain_options::ExplainOptions,
    },
}

enum OptTask {
    Visit {
        plan: LogicalPlan,
        tree_depth: usize,
        rewrite_pass: usize,
    },
    Rebuild {
        shell: PlanShell,
        tree_depth: usize,
        rewrite_pass: usize,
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
        self.optimize_with_status(plan, false).map(|(p, _)| p)
    }

    fn optimize_with_status(&self, plan: LogicalPlan, bottom_up_join_only: bool) -> Result<(LogicalPlan, bool)> {
        let start_time = std::time::Instant::now();
        let mut current_plan = crate::sql::logical_plan::SafeLogicalPlan::new(plan);
        let mut pass_count = 0;
        let mut any_changed = false;

        let initial_cost = if self.config.verbose {
            let c = self.cost_estimator.estimate_cost(&current_plan).unwrap_or(f64::MAX);
            debug!("=== Query Optimizer ===");
            debug!("Initial cost: {:.2}", c);
            debug!("Max passes: {}", self.config.max_passes);
            c
        } else {
            0.0
        };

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
                let applied = if bottom_up_join_only && rule.name() == "JoinPredicatePushdown" {
                    if !matches!(
                        &*current_plan,
                        LogicalPlan::Join {
                            on: Some(_),
                            lateral: false,
                            ..
                        }
                    ) {
                        continue;
                    }
                    Ok(rules::JoinPredicatePushdownRule::rewrite_top_join(
                        (*current_plan).clone(),
                    ))
                } else {
                    if !rule.is_applicable(&current_plan) {
                        continue;
                    }
                    rule.apply((*current_plan).clone(), &self.cost_estimator)
                };

                // Try to apply the rule
                match applied {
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
                            any_changed = true;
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

        if self.config.verbose {
            let final_cost = self.cost_estimator.estimate_cost(&current_plan).unwrap_or(f64::MAX);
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

        Ok((current_plan.into_inner(), any_changed))
    }

    /// Optimize a plan tree bottom-up using an explicit heap stack.
    pub fn optimize_recursive(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        self.optimize_iterative(plan, 0, 0)
    }

    #[inline(never)]
    fn optimize_iterative(
        &self,
        plan: LogicalPlan,
        tree_depth: usize,
        subquery_depth: usize,
    ) -> Result<LogicalPlan> {
        if subquery_depth > MAX_OPTIMIZER_SUBQUERY_DEPTH {
            return Err(crate::Error::sql_state(
                "54001",
                "query plan exceeds maximum subquery optimization depth",
            ));
        }

        let mut work = vec![OptTask::Visit {
            plan,
            tree_depth,
            rewrite_pass: 0,
        }];
        let mut out: Vec<LogicalPlan> = Vec::new();

        while let Some(task) = work.pop() {
            crate::stack_guard::check()?;
            match task {
                OptTask::Visit {
                    plan,
                    tree_depth,
                    rewrite_pass,
                } => {
                    if let Some(leaf) = Self::decompose_for_visit(plan, tree_depth, rewrite_pass, &mut work)? {
                        let (rewritten, changed) = self.optimize_node_bottom_up(leaf)?;
                        if changed && rewrite_pass + 1 < self.config.max_passes {
                            work.push(OptTask::Visit {
                                plan: rewritten,
                                tree_depth,
                                rewrite_pass: rewrite_pass + 1,
                            });
                        } else {
                            out.push(rewritten);
                        }
                    }
                }
                OptTask::Rebuild {
                    shell,
                    tree_depth,
                    rewrite_pass,
                } => {
                    self.rebuild_node(shell, tree_depth, rewrite_pass, subquery_depth, &mut work, &mut out)?;
                }
            }
        }

        out.pop()
            .ok_or_else(|| crate::Error::query_execution("empty optimizer output stack"))
    }

    #[inline(never)]
    fn decompose_for_visit(
        mut plan: LogicalPlan,
        tree_depth: usize,
        rewrite_pass: usize,
        work: &mut Vec<OptTask>,
    ) -> Result<Option<LogicalPlan>> {
        if tree_depth > MAX_OPT_TREE_DEPTH {
            drop(plan);
            return Err(crate::Error::sql_state(
                "54001",
                "query plan exceeds maximum nesting depth",
            ));
        }
        let next_tree = tree_depth + 1;
        match &mut plan {
            LogicalPlan::Filter { input, predicate } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::Filter {
                        predicate: std::mem::replace(predicate, LogicalExpr::DefaultValue),
                    },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: input.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                Ok(None)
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
                    shell: PlanShell::Project {
                        exprs: std::mem::take(exprs),
                        aliases: std::mem::take(aliases),
                        distinct: *distinct,
                        distinct_on: distinct_on.take(),
                        source_alias: source_alias.take(),
                    },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: input.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                lateral,
            } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::Join {
                        join_type: *join_type,
                        on: on.take(),
                        lateral: *lateral,
                    },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: right.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                work.push(OptTask::Visit {
                    plan: left.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                having,
            } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::Aggregate {
                        group_by: std::mem::take(group_by),
                        aggr_exprs: std::mem::take(aggr_exprs),
                        having: having.take(),
                    },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: input.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            LogicalPlan::Sort { input, exprs, asc } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::Sort {
                        exprs: std::mem::take(exprs),
                        asc: std::mem::take(asc),
                    },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: input.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            LogicalPlan::Limit {
                input,
                limit,
                offset,
                limit_param,
                offset_param,
            } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::Limit {
                        limit: *limit,
                        offset: *offset,
                        limit_param: *limit_param,
                        offset_param: *offset_param,
                    },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: input.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            LogicalPlan::LockRows {
                input,
                tables,
                mode,
                wait_policy,
            } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::LockRows {
                        tables: std::mem::take(tables),
                        mode: *mode,
                        wait_policy: *wait_policy,
                    },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: input.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            LogicalPlan::InsertSelect {
                table_name,
                columns,
                source,
                returning,
                on_conflict,
            } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::InsertSelect {
                        table_name: std::mem::take(table_name),
                        columns: columns.take(),
                        returning: returning.take(),
                        on_conflict: on_conflict.take(),
                    },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: source.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            LogicalPlan::CreateTableAs {
                name,
                column_names,
                if_not_exists,
                query,
                with_data,
            } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::CreateTableAs {
                        name: std::mem::take(name),
                        column_names: std::mem::take(column_names),
                        if_not_exists: *if_not_exists,
                        with_data: *with_data,
                    },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: query.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            // Set-op spines are traversed iteratively across the optimizer,
            // cost estimator, Drop, and executor, so keep `tree_depth` unchanged
            // here to preserve 2000-deep set-op support on 2 MiB stacks while
            // SQL-level set-op depth is bounded in the parser/planner.
            LogicalPlan::Union { left, right, all } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::Union { all: *all },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: right.take(),
                    tree_depth,
                    rewrite_pass: 0,
                });
                work.push(OptTask::Visit {
                    plan: left.take(),
                    tree_depth,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            LogicalPlan::Intersect { left, right, all } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::Intersect { all: *all },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: right.take(),
                    tree_depth,
                    rewrite_pass: 0,
                });
                work.push(OptTask::Visit {
                    plan: left.take(),
                    tree_depth,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            LogicalPlan::Except { left, right, all } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::Except { all: *all },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: right.take(),
                    tree_depth,
                    rewrite_pass: 0,
                });
                work.push(OptTask::Visit {
                    plan: left.take(),
                    tree_depth,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            LogicalPlan::With {
                ctes,
                query,
                recursive,
            } => {
                let mut slots = Vec::with_capacity(ctes.len());
                let mut child_ctes = Vec::new();
                for (name, mut cte_plan, col_aliases) in std::mem::take(ctes) {
                    if *recursive {
                        slots.push((name, Some(cte_plan), col_aliases));
                    } else {
                        slots.push((name, None, col_aliases));
                        child_ctes.push(cte_plan.take());
                    }
                }
                work.push(OptTask::Rebuild {
                    shell: PlanShell::With {
                        ctes: slots,
                        recursive: *recursive,
                    },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: query.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                for cte_plan in child_ctes.into_iter().rev() {
                    work.push(OptTask::Visit {
                        plan: cte_plan,
                        tree_depth: next_tree,
                        rewrite_pass: 0,
                    });
                }
                Ok(None)
            }
            LogicalPlan::Explain { input, options } => {
                work.push(OptTask::Rebuild {
                    shell: PlanShell::Explain {
                        options: options.clone(),
                    },
                    tree_depth,
                    rewrite_pass,
                });
                work.push(OptTask::Visit {
                    plan: input.take(),
                    tree_depth: next_tree,
                    rewrite_pass: 0,
                });
                Ok(None)
            }
            _ => Ok(Some(plan)),
        }
    }

    #[inline(never)]
    fn rebuild_node(
        &self,
        shell: PlanShell,
        tree_depth: usize,
        rewrite_pass: usize,
        subquery_depth: usize,
        work: &mut Vec<OptTask>,
        out: &mut Vec<LogicalPlan>,
    ) -> Result<()> {
        let mut pop_child = || -> Result<LogicalPlan> {
            out.pop()
                .ok_or_else(|| crate::Error::query_execution("optimizer child underflow"))
        };
        let optimized = match shell {
            PlanShell::Filter { predicate } => LogicalPlan::Filter {
                input: Box::new(pop_child()?),
                predicate,
            },
            PlanShell::Project {
                exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias,
            } => {
                let optimized_input = pop_child()?;
                let opt_exprs =
                    if matches!(&optimized_input, LogicalPlan::DualScan) && exprs.iter().any(Self::expr_has_subquery)
                    {
                        exprs
                            .into_iter()
                            .map(|e| self.optimize_expr_subqueries(e, tree_depth + 1, subquery_depth + 1))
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
            PlanShell::Join {
                join_type,
                on,
                lateral,
            } => {
                let optimized_right = pop_child()?;
                let optimized_left = pop_child()?;
                LogicalPlan::Join {
                    left: Box::new(optimized_left),
                    right: Box::new(optimized_right),
                    join_type,
                    on,
                    lateral,
                }
            }
            PlanShell::Aggregate {
                group_by,
                aggr_exprs,
                having,
            } => LogicalPlan::Aggregate {
                input: Box::new(pop_child()?),
                group_by,
                aggr_exprs,
                having,
            },
            PlanShell::Sort { exprs, asc } => LogicalPlan::Sort {
                input: Box::new(pop_child()?),
                exprs,
                asc,
            },
            PlanShell::Limit {
                limit,
                offset,
                limit_param,
                offset_param,
            } => LogicalPlan::Limit {
                input: Box::new(pop_child()?),
                limit,
                offset,
                limit_param,
                offset_param,
            },
            PlanShell::LockRows {
                tables,
                mode,
                wait_policy,
            } => LogicalPlan::LockRows {
                input: Box::new(pop_child()?),
                tables,
                mode,
                wait_policy,
            },
            PlanShell::InsertSelect {
                table_name,
                columns,
                returning,
                on_conflict,
            } => LogicalPlan::InsertSelect {
                table_name,
                columns,
                source: Box::new(pop_child()?),
                returning,
                on_conflict,
            },
            PlanShell::CreateTableAs {
                name,
                column_names,
                if_not_exists,
                with_data,
            } => LogicalPlan::CreateTableAs {
                name,
                column_names,
                if_not_exists,
                query: Box::new(pop_child()?),
                with_data,
            },
            PlanShell::Union { all } => {
                let optimized_right = pop_child()?;
                let optimized_left = pop_child()?;
                LogicalPlan::Union {
                    left: Box::new(optimized_left),
                    right: Box::new(optimized_right),
                    all,
                }
            }
            PlanShell::Intersect { all } => {
                let optimized_right = pop_child()?;
                let optimized_left = pop_child()?;
                LogicalPlan::Intersect {
                    left: Box::new(optimized_left),
                    right: Box::new(optimized_right),
                    all,
                }
            }
            PlanShell::Except { all } => {
                let optimized_right = pop_child()?;
                let optimized_left = pop_child()?;
                LogicalPlan::Except {
                    left: Box::new(optimized_left),
                    right: Box::new(optimized_right),
                    all,
                }
            }
            PlanShell::With { ctes, recursive } => {
                let optimized_query = pop_child()?;
                let opt_count = ctes.iter().filter(|(_, slot, _)| slot.is_none()).count();
                if out.len() < opt_count {
                    return Err(crate::Error::query_execution("optimizer CTE child underflow"));
                }
                let start = out.len() - opt_count;
                let mut opt_iter = out.drain(start..);
                let mut optimized_ctes = Vec::with_capacity(ctes.len());
                for (name, slot, col_aliases) in ctes {
                    let opt_cte = match slot {
                        Some(p) => p,
                        None => Box::new(
                            opt_iter
                                .next()
                                .ok_or_else(|| crate::Error::query_execution("missing optimized CTE"))?,
                        ),
                    };
                    optimized_ctes.push((name, opt_cte, col_aliases));
                }
                LogicalPlan::With {
                    ctes: optimized_ctes,
                    query: Box::new(optimized_query),
                    recursive,
                }
            }
            PlanShell::Explain { options } => LogicalPlan::Explain {
                input: Box::new(pop_child()?),
                options,
            },
        };

        let (rewritten, changed) = self.optimize_node_bottom_up(optimized)?;
        if changed && rewrite_pass + 1 < self.config.max_passes {
            work.push(OptTask::Visit {
                plan: rewritten,
                tree_depth,
                rewrite_pass: rewrite_pass + 1,
            });
        } else {
            out.push(rewritten);
        }
        Ok(())
    }

    #[inline(never)]
    fn optimize_node_bottom_up(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool)> {
        self.optimize_with_status(plan, true)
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
    fn optimize_expr_subqueries(
        &self,
        expr: LogicalExpr,
        tree_depth: usize,
        subquery_depth: usize,
    ) -> Result<LogicalExpr> {
        self.optimize_expr_subqueries_inner(expr, tree_depth, subquery_depth, 0)
    }

    #[inline(never)]
    fn optimize_expr_subqueries_inner(
        &self,
        expr: LogicalExpr,
        tree_depth: usize,
        subquery_depth: usize,
        expr_depth: usize,
    ) -> Result<LogicalExpr> {
        crate::stack_guard::check()?;
        if expr_depth > MAX_OPT_EXPR_DEPTH {
            return Err(crate::Error::sql_state(
                "54001",
                "expression exceeds maximum nesting depth",
            ));
        }
        let next = expr_depth + 1;
        match expr {
            LogicalExpr::ScalarSubquery { subquery } => Ok(LogicalExpr::ScalarSubquery {
                subquery: Box::new(self.optimize_iterative(*subquery, tree_depth + 1, subquery_depth)?),
            }),
            LogicalExpr::InSubquery {
                expr,
                subquery,
                negated,
            } => Ok(LogicalExpr::InSubquery {
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, subquery_depth, next)?),
                subquery: Box::new(self.optimize_iterative(*subquery, tree_depth + 1, subquery_depth)?),
                negated,
            }),
            LogicalExpr::Exists { subquery, negated } => Ok(LogicalExpr::Exists {
                subquery: Box::new(self.optimize_iterative(*subquery, tree_depth + 1, subquery_depth)?),
                negated,
            }),
            LogicalExpr::BinaryExpr { left, op, right } => Ok(LogicalExpr::BinaryExpr {
                left: Box::new(self.optimize_expr_subqueries_inner(*left, tree_depth, subquery_depth, next)?),
                op,
                right: Box::new(self.optimize_expr_subqueries_inner(*right, tree_depth, subquery_depth, next)?),
            }),
            LogicalExpr::UnaryExpr { op, expr } => Ok(LogicalExpr::UnaryExpr {
                op,
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, subquery_depth, next)?),
            }),
            LogicalExpr::Cast { expr, data_type } => Ok(LogicalExpr::Cast {
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, subquery_depth, next)?),
                data_type,
            }),
            LogicalExpr::IsNull { expr, is_null } => Ok(LogicalExpr::IsNull {
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, subquery_depth, next)?),
                is_null,
            }),
            LogicalExpr::Between {
                expr,
                low,
                high,
                negated,
            } => Ok(LogicalExpr::Between {
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, subquery_depth, next)?),
                low: Box::new(self.optimize_expr_subqueries_inner(*low, tree_depth, subquery_depth, next)?),
                high: Box::new(self.optimize_expr_subqueries_inner(*high, tree_depth, subquery_depth, next)?),
                negated,
            }),
            LogicalExpr::InList { expr, list, negated } => Ok(LogicalExpr::InList {
                expr: Box::new(self.optimize_expr_subqueries_inner(*expr, tree_depth, subquery_depth, next)?),
                list: list
                    .into_iter()
                    .map(|item| self.optimize_expr_subqueries_inner(item, tree_depth, subquery_depth, next))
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
                        self.optimize_expr_subqueries_inner(*e, tree_depth, subquery_depth, next)
                            .map(Box::new)
                    })
                    .transpose()?,
                when_then: when_then
                    .into_iter()
                    .map(|(w, t)| {
                        Ok((
                            self.optimize_expr_subqueries_inner(w, tree_depth, subquery_depth, next)?,
                            self.optimize_expr_subqueries_inner(t, tree_depth, subquery_depth, next)?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?,
                else_result: else_result
                    .map(|e| {
                        self.optimize_expr_subqueries_inner(*e, tree_depth, subquery_depth, next)
                            .map(Box::new)
                    })
                    .transpose()?,
            }),
            LogicalExpr::ScalarFunction { fun, args } => Ok(LogicalExpr::ScalarFunction {
                fun,
                args: args
                    .into_iter()
                    .map(|a| self.optimize_expr_subqueries_inner(a, tree_depth, subquery_depth, next))
                    .collect::<Result<Vec<_>>>()?,
            }),
            LogicalExpr::AggregateFunction { fun, args, distinct } => Ok(LogicalExpr::AggregateFunction {
                fun,
                args: args
                    .into_iter()
                    .map(|a| self.optimize_expr_subqueries_inner(a, tree_depth, subquery_depth, next))
                    .collect::<Result<Vec<_>>>()?,
                distinct,
            }),
            LogicalExpr::Tuple { items } => Ok(LogicalExpr::Tuple {
                items: items
                    .into_iter()
                    .map(|item| self.optimize_expr_subqueries_inner(item, tree_depth, subquery_depth, next))
                    .collect::<Result<Vec<_>>>()?,
            }),
            LogicalExpr::ArraySubscript { array, index } => Ok(LogicalExpr::ArraySubscript {
                array: Box::new(self.optimize_expr_subqueries_inner(*array, tree_depth, subquery_depth, next)?),
                index: Box::new(self.optimize_expr_subqueries_inner(*index, tree_depth, subquery_depth, next)?),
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
        if let LogicalPlan::Filter { predicate, .. } = &optimized {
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

    fn make_dual_project(val: i32) -> LogicalPlan {
        LogicalPlan::Project {
            input: Box::new(LogicalPlan::DualScan),
            exprs: vec![LogicalExpr::Literal(Value::Int4(val))],
            aliases: vec!["v".to_string()],
            distinct: false,
            distinct_on: None,
            source_alias: None,
        }
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn optimizer_handles_2000_deep_union_intersect_except_on_2mib_stack() {
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let db = crate::EmbeddedDatabase::new_in_memory().unwrap();
                let optimizer = Optimizer::new(StatsCatalog::new());

                // 1. 2000-deep left-deep UNION ALL
                let mut union_all = make_dual_project(0);
                for i in 1..2000_i32 {
                    union_all = LogicalPlan::Union {
                        left: Box::new(union_all),
                        right: Box::new(make_dual_project(i)),
                        all: true,
                    };
                }
                let opt_all = optimizer.optimize_recursive(union_all).unwrap();
                let mut exec = crate::sql::executor::Executor::with_storage(&db.storage);
                let rows_all = exec.execute(&opt_all).unwrap();
                assert_eq!(rows_all.len(), 2000);
                assert_eq!(rows_all.first().unwrap().values, vec![Value::Int4(0)]);
                assert_eq!(rows_all.last().unwrap().values, vec![Value::Int4(1999)]);

                // 2. 2000-deep left-deep UNION (distinct)
                let mut union_dist = make_dual_project(0);
                for i in 1..2000_i32 {
                    union_dist = LogicalPlan::Union {
                        left: Box::new(union_dist),
                        right: Box::new(make_dual_project(i % 10)),
                        all: false,
                    };
                }
                let opt_dist = optimizer.optimize_recursive(union_dist).unwrap();
                let mut exec = crate::sql::executor::Executor::with_storage(&db.storage);
                let rows_dist = exec.execute(&opt_dist).unwrap();
                assert_eq!(rows_dist.len(), 10);

                // 3. 2000-deep left-deep EXCEPT
                let mut except_plan = make_dual_project(42);
                for i in 1..2000_i32 {
                    except_plan = LogicalPlan::Except {
                        left: Box::new(except_plan),
                        right: Box::new(make_dual_project(i)),
                        all: false,
                    };
                }
                let opt_exc = optimizer.optimize_recursive(except_plan).unwrap();
                let mut exec = crate::sql::executor::Executor::with_storage(&db.storage);
                let rows_exc = exec.execute(&opt_exc).unwrap();
                assert_eq!(rows_exc.first().map(|t| t.values.as_slice()), None);

                let mut except_keep = make_dual_project(5000);
                for i in 1..2000_i32 {
                    except_keep = LogicalPlan::Except {
                        left: Box::new(except_keep),
                        right: Box::new(make_dual_project(i)),
                        all: false,
                    };
                }
                let opt_keep = optimizer.optimize_recursive(except_keep).unwrap();
                let mut exec = crate::sql::executor::Executor::with_storage(&db.storage);
                let rows_keep = exec.execute(&opt_keep).unwrap();
                assert_eq!(rows_keep.len(), 1);
                assert_eq!(
                    rows_keep.first().map(|t| t.values.as_slice()),
                    Some([Value::Int4(5000)].as_slice())
                );

                // 4. 2000-deep left-deep INTERSECT
                let mut intersect_plan = make_dual_project(7);
                for _ in 1..2000_i32 {
                    intersect_plan = LogicalPlan::Intersect {
                        left: Box::new(intersect_plan),
                        right: Box::new(make_dual_project(7)),
                        all: false,
                    };
                }
                let opt_int = optimizer.optimize_recursive(intersect_plan).unwrap();
                let mut exec = crate::sql::executor::Executor::with_storage(&db.storage);
                let rows_int = exec.execute(&opt_int).unwrap();
                assert_eq!(rows_int.len(), 1);
                assert_eq!(
                    rows_int.first().map(|t| t.values.as_slice()),
                    Some([Value::Int4(7)].as_slice())
                );
            })
            .unwrap();
        handle.join().unwrap();
    }
}
