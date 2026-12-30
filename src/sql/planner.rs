//! Query planner
//!
//! Converts sqlparser AST to logical plans.

#![allow(unused_variables)]

use super::constraints::ConstraintEnforcement;
use super::explain_options::{ExplainFormatOption, ExplainOptions};
use super::logical_plan::*;
use crate::storage::Catalog;
use crate::{Column, DataType, Error, Result, Schema, Value};
use sqlparser::ast::{
    AnalyzeFormat, BinaryOperator as SqlBinaryOp, ColumnDef as SqlColumnDef, ColumnOption, ConstraintCharacteristics,
    DataType as SqlDataType, Expr, JoinConstraint, JoinOperator, ObjectName, Query,
    ReferentialAction as SqlReferentialAction, Select, SelectItem, SetExpr, Statement, TableFactor, TableWithJoins,
    TriggerEvent as SqlTriggerEvent, TriggerExecBody, TriggerObject, TriggerPeriod, TriggerReferencing,
    UnaryOperator as SqlUnaryOp, UtilityOption,
};

/// Convert sqlparser ReferentialAction to our internal representation
fn convert_referential_action(action: &SqlReferentialAction) -> ReferentialAction {
    match action {
        SqlReferentialAction::NoAction => ReferentialAction::NoAction,
        SqlReferentialAction::Restrict => ReferentialAction::Restrict,
        SqlReferentialAction::Cascade => ReferentialAction::Cascade,
        SqlReferentialAction::SetNull => ReferentialAction::SetNull,
        SqlReferentialAction::SetDefault => ReferentialAction::SetDefault,
    }
}

fn convert_constraint_enforcement(characteristics: Option<&ConstraintCharacteristics>) -> ConstraintEnforcement {
    match characteristics.and_then(|c| c.enforced) {
        Some(false) => ConstraintEnforcement::NotEnforced,
        _ => ConstraintEnforcement::Immediate,
    }
}
use super::phase3::materialized_views::MaterializedViewParser;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::sync::Arc;

const ANY_ARRAY_MARKER_FUNCTION: &str = "__hdb_any_array";
/// v01.10: the quantified comparison `x op ANY / ALL (array)`; see
/// `Planner::quantified_to_logical` and `Evaluator::evaluate_quantified`.
pub(crate) const QUANTIFIED_MARKER_FUNCTION: &str = "__hdb_quantified";
/// v01.10: the marker of an `ANY` / `ALL` shape that is refused (0A000).
pub const QUANTIFIED_UNSUPPORTED: &str = "this ANY/ALL form is not supported";

/// PostgreSQL's wording for an aggregate call inside an aggregate's
/// `FILTER (WHERE …)`. The PostgreSQL wire maps it to 42803
/// (`grouping_error`) in `sqlstate_for_query_execution_message`
/// (marker-const discipline).
pub const AGGREGATE_IN_FILTER: &str = "aggregate functions are not allowed in FILTER";

/// The window-function twin of [`AGGREGATE_IN_FILTER`]: 42P20 (`windowing_error`).
pub const WINDOW_IN_FILTER: &str = "window functions are not allowed in FILTER";

/// PostgreSQL's wording, and its class (0A000, `feature_not_supported`), for
/// `FILTER (WHERE …)` on a window function that is not an aggregate
/// (`row_number() FILTER (WHERE …) OVER (…)`).
pub const FILTER_ON_NON_AGGREGATE_WINDOW: &str = "FILTER is not implemented for non-aggregate window functions";

/// The start of PostgreSQL's `FILTER specified, but f is not an aggregate
/// function` (42809, `wrong_object_type`), raised for a FILTER on a scalar call.
pub const FILTER_ON_NON_AGGREGATE_PREFIX: &str = "FILTER specified, but ";

/// Information about an aggregate plan needed to rewrite ORDER BY expressions.
/// The aggregate and GROUP BY expressions of a grouped plan, used to rewrite
/// ORDER BY keys to the Aggregate operator's output columns (group_N / agg_N)
/// via the same `rewrite_expr_replace_aggregates` the select list uses.
/// (The former per-Project alias fields were removed: slicing Project aliases
/// positionally as [group cols…, agg cols…] is wrong whenever the select list
/// is not exactly the group list — see the ORDER BY rewrite site.)
struct AggregateInfo {
    /// The aggregate expressions from the Aggregate plan (e.g., SUM(val), COUNT(*))
    aggr_exprs: Vec<LogicalExpr>,
    /// The GROUP BY expressions from the Aggregate plan
    group_by_exprs: Vec<LogicalExpr>,
}

/// Parsed `CREATE SEQUENCE` option clauses (each `Option` = "clause present?").
/// For MIN/MAXVALUE the inner `Option<i64>` distinguishes an explicit value
/// (`Some(Some(n))`) from `NO MINVALUE`/`NO MAXVALUE` (`Some(None)`); a literal
/// that failed to parse degrades to `Some(None)` (treated as the type default).
#[derive(Debug, Default, Clone)]
struct ParsedSeqOpts {
    start: Option<i64>,
    increment: Option<i64>,
    min: Option<Option<i64>>,
    max: Option<Option<i64>>,
    cache: Option<i64>,
    cycle: bool,
}

const MAX_PLAN_JOIN_DEPTH: usize = 64;
const MAX_PLAN_SET_OP_DEPTH: usize = 64;
const MAX_PLAN_COMBINED_OPS: usize = 96;
const MAX_VIEW_EXPANSION_DEPTH: usize = 16;

/// Query planner
pub struct Planner<'a> {
    catalog: Option<&'a Catalog<'a>>,
    /// Original SQL for time-travel AS OF parsing
    original_sql: Option<String>,
    /// Time-travel clauses found by token in `original_sql`
    time_travel: Vec<super::phase3::time_travel::TimeTravelClause>,
    /// Scans met so far per table name (binds a clause to its occurrence)
    time_travel_seen: RefCell<HashMap<String, usize>>,
    /// CTE schemas in scope (name -> (schema, author-written select list))
    /// - uses RefCell for interior mutability. The flag travels with the
    /// schema so the two can never disagree; see
    /// `scope::RangeEntry::written_select_list` for what it decides
    /// (GH#29 c12).
    cte_schemas: RefCell<HashMap<String, (Arc<Schema>, bool)>>,
    /// Named window definitions in scope (name -> WindowSpec) from WINDOW clause
    named_windows: RefCell<HashMap<String, sqlparser::ast::WindowSpec>>,
    /// Session `search_path` current schema (the first non-`public`,
    /// non-`"$user"` entry). `None` = `public`, which is today's flat-namespace
    /// behavior (bare keys). When `Some(cs)`, a BARE table reference resolves via
    /// the two-probe in [`Self::resolve_table_ref`] and a bare CREATE targets
    /// `cs.<table>` via [`Self::resolve_table_create`]. Threaded per statement
    /// from the session's current schema so it composes with the plan cache
    /// (which is invalidated whenever `search_path` changes).
    current_schema: Option<String>,
    /// Full ordered effective session `search_path` (I-SP): every entry in
    /// declared order, `"$user"` already expanded, `public` in position, deduped.
    /// Empty = single-schema/default behavior (drives the legacy two-probe via
    /// `current_schema` above). When non-empty, a BARE table reference walks this
    /// list in order in [`Self::resolve_table_ref`] (first `<schema_i>.t` that
    /// exists, else the bare `public` fallback). `current_schema` stays the first
    /// non-`public` entry so CREATE targeting is unchanged. Threaded per statement
    /// from the session (see `EmbeddedDatabase::current_search_path`).
    search_path: Vec<String>,
    /// The chain of view names currently being expanded (ancestor path), used to
    /// break cyclic / self-referential view references before they overflow the
    /// stack. Empty for a top-level statement; each nested view-expansion planner
    /// inherits the parent's chain plus the view it is about to expand.
    view_expansion_stack: Vec<String>,
    initial_plan_join_ops: usize,
    initial_plan_set_ops: usize,
    plan_join_ops: Cell<usize>,
    plan_set_ops: Cell<usize>,
    statement_nesting: Cell<usize>,
    /// GH#29: the range-table stack, innermost query level last. Pushed by
    /// [`Self::query_to_plan`] (and by the DML planners for their target
    /// table), filled by [`Self::table_factor_to_plan`] while the FROM clause
    /// is planned, reset at the start of [`Self::select_to_plan`] so each side
    /// of a UNION sees only its own FROM, and popped by `ScopeGuard::drop` so
    /// `?` early returns unwind it. Every column reference the planner lowers
    /// is resolved against it (see `sql::scope`); an empty stack means "no
    /// scope on this planning path" and lowers the reference exactly as
    /// before. Never pushed by the catalog-less planner (`Planner::new`), whose
    /// placeholder schemas could not answer honestly.
    scopes: RefCell<super::scope::ScopeStack>,
    /// GH#29 (c12, M1/M2/M3): set by [`Self::table_factor_to_plan_inner`] on
    /// the success path when the FROM item it just planned is a CTE, view or
    /// derived table, and TAKEN (cleared) by [`Self::table_factor_to_plan`]
    /// one line later, which hands it to [`Self::record_range_entry`]. It says
    /// whether that item's columns come from a select list the AUTHOR WROTE
    /// OUT; the default — `false` — is what every OTHER FROM shape (a base
    /// table, a MATERIALIZED VIEW, a table function) correctly reports without
    /// naming it. A `Cell`, not a stack: a nested factor planned inside this
    /// one (a view inside a derived table's body) sets and clears the flag
    /// through its OWN `table_factor_to_plan` before this branch sets its own,
    /// so nothing can leak outward.
    written_select_list_of_last_factor: Cell<bool>,
    /// When true, unqualified table lookup ignores session temp tables (`pg_temp`).
    ignore_temp_tables: bool,
}

impl<'a> Planner<'a> {
    /// Create a new planner without catalog (for testing)
    pub fn new() -> Self {
        Self {
            catalog: None,
            original_sql: None,
            time_travel: Vec::new(),
            time_travel_seen: RefCell::new(HashMap::new()),
            cte_schemas: RefCell::new(Self::initial_cte_schemas()),
            named_windows: RefCell::new(HashMap::new()),
            current_schema: None,
            search_path: Vec::new(),
            view_expansion_stack: Vec::new(),
            initial_plan_join_ops: 0,
            initial_plan_set_ops: 0,
            plan_join_ops: Cell::new(0),
            plan_set_ops: Cell::new(0),
            statement_nesting: Cell::new(0),
            scopes: RefCell::new(super::scope::ScopeStack::default()),
            written_select_list_of_last_factor: Cell::new(false),
            ignore_temp_tables: false,
        }
    }

    /// Create a new planner with catalog access
    pub fn with_catalog(catalog: &'a Catalog<'_>) -> Self {
        Self {
            catalog: Some(catalog),
            original_sql: None,
            time_travel: Vec::new(),
            time_travel_seen: RefCell::new(HashMap::new()),
            cte_schemas: RefCell::new(Self::initial_cte_schemas()),
            named_windows: RefCell::new(HashMap::new()),
            current_schema: None,
            search_path: Vec::new(),
            view_expansion_stack: Vec::new(),
            initial_plan_join_ops: 0,
            initial_plan_set_ops: 0,
            plan_join_ops: Cell::new(0),
            plan_set_ops: Cell::new(0),
            statement_nesting: Cell::new(0),
            scopes: RefCell::new(super::scope::ScopeStack::default()),
            written_select_list_of_last_factor: Cell::new(false),
            ignore_temp_tables: false,
        }
    }

    fn initial_cte_schemas() -> HashMap<String, (Arc<Schema>, bool)> {
        let mut map = HashMap::new();
        if crate::trigger_runtime::transition_tables_active() {
            for (name, schema, _) in crate::trigger_runtime::active_transition_tables() {
                map.insert(name, (schema, false));
            }
        }
        map
    }

    /// Set the original SQL for time-travel AS OF parsing
    pub fn with_sql(mut self, sql: String) -> Self {
        self.time_travel = super::TimeTravelParser::scan(&sql);
        self.time_travel_seen = RefCell::new(HashMap::new());
        self.original_sql = Some(sql);
        self
    }

    /// Set the session's current schema (from `SET search_path`). `None` keeps
    /// the default `public` flat-namespace behavior.
    pub fn with_current_schema(mut self, current_schema: Option<String>) -> Self {
        self.current_schema = current_schema;
        self
    }

    /// Set the session's FULL ordered `search_path` (I-SP). Empty keeps the
    /// legacy single-schema two-probe (driven by [`Self::with_current_schema`]).
    /// When non-empty, bare table references walk this list in order. Threaded
    /// per statement alongside `with_current_schema`.
    pub fn with_search_path(mut self, search_path: Vec<String>) -> Self {
        self.search_path = search_path;
        self
    }

    /// Ignore session temp tables when resolving unqualified table names.
    pub fn with_ignore_temp_tables(mut self, ignore: bool) -> Self {
        self.ignore_temp_tables = ignore;
        self
    }

    /// Seed the view-expansion ancestor chain (see [`Self::view_expansion_stack`]).
    /// Used when building the nested planner that expands a view body, so cyclic
    /// references are detected across expansion levels.
    fn with_view_expansion_stack(mut self, stack: Vec<String>) -> Self {
        self.view_expansion_stack = stack;
        self
    }

    fn with_plan_budgets(mut self, join_ops: usize, set_ops: usize) -> Self {
        self.initial_plan_join_ops = join_ops;
        self.initial_plan_set_ops = set_ops;
        self.plan_join_ops.set(join_ops);
        self.plan_set_ops.set(set_ops);
        self
    }

    fn record_plan_joins(&self, count: usize) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        let next = self.plan_join_ops.get().saturating_add(count);
        if next > MAX_PLAN_JOIN_DEPTH || next.saturating_add(self.plan_set_ops.get()) > MAX_PLAN_COMBINED_OPS {
            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
        }
        self.plan_join_ops.set(next);
        Ok(())
    }

    fn record_plan_set_ops(&self, count: usize) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        let next = self.plan_set_ops.get().saturating_add(count);
        if next > MAX_PLAN_SET_OP_DEPTH || self.plan_join_ops.get().saturating_add(next) > MAX_PLAN_COMBINED_OPS {
            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
        }
        self.plan_set_ops.set(next);
        Ok(())
    }

    fn save_plan_budgets(&self) -> (usize, usize) {
        (self.plan_join_ops.get(), self.plan_set_ops.get())
    }

    fn restore_plan_budgets(&self, saved: (usize, usize)) {
        self.plan_join_ops.set(saved.0);
        self.plan_set_ops.set(saved.1);
    }

    /// Check if a name is a CTE in scope
    fn get_cte_schema(&self, name: &str) -> Option<Arc<Schema>> {
        self.cte_schemas
            .borrow()
            .get(name)
            .map(|(schema, _)| Arc::clone(schema))
    }

    /// GH#29 (c12): does this CTE's output column list come from a select
    /// list the author WROTE OUT? `false` for a name that is not a CTE in
    /// scope — the caller has already established that it is one.
    fn cte_writes_out_its_select_list(&self, name: &str) -> bool {
        self.cte_schemas
            .borrow()
            .get(name)
            .map(|(_, written)| *written)
            .unwrap_or(false)
    }

    /// Add a CTE to scope. `written_select_list` records whether its select
    /// list names columns of its own (GH#29 c12); the placeholder schemas a
    /// RECURSIVE CTE pre-registers carry the real body's answer and are
    /// overwritten by the real body below.
    fn add_cte(&self, name: String, schema: Arc<Schema>, written_select_list: bool) {
        self.cte_schemas
            .borrow_mut()
            .insert(name, (schema, written_select_list));
    }

    /// GH#29 (c12, M1/M2/M3): record whether the FROM item just planned takes
    /// its columns from an author-written select list (see
    /// [`Self::written_select_list_of_last_factor`]). An ASSIGNMENT, not a
    /// set-if-true: the item's own answer is the last word, whatever a factor
    /// nested inside its body left behind. Called only on a success path, so
    /// an error cannot leave the flag set for the next factor.
    pub(crate) fn set_written_select_list_of_factor(&self, written_select_list: bool) {
        self.written_select_list_of_last_factor.set(written_select_list);
    }

    /// Read and CLEAR the flag [`Self::set_written_select_list_of_factor`]
    /// sets.
    fn take_written_select_list_of_factor(&self) -> bool {
        self.written_select_list_of_last_factor.replace(false)
    }

    /// GH#29 (c12, M1/M3): does this query's output column LIST name columns
    /// the AUTHOR WROTE? True unless the select list is ENTIRELY wildcards —
    /// one or more `*` / `q.*` items and nothing else — because only then did
    /// the engine, rather than the author, decide how many columns of each
    /// name the output carries.
    ///
    /// A list that MIXES the two (`SELECT *, b.id`, `SELECT a.id, b.id, *`)
    /// is written-out: the author named `b.id` beside a `*` that already
    /// carries it, which is a genuine PostgreSQL ambiguity and which v4.31.1
    /// refused. Turning that into a silent answer is the one direction this
    /// rule may never take (c12, M3).
    ///
    /// A set operation takes its output names from its LEFT side
    /// (PostgreSQL), so that is the side consulted.
    fn query_writes_out_its_select_list(query: &Query) -> bool {
        Self::set_expr_writes_out_its_select_list(query.body.as_ref())
    }

    fn set_expr_writes_out_its_select_list(mut set_expr: &SetExpr) -> bool {
        loop {
            match set_expr {
                SetExpr::Select(select) => {
                    let all_wildcards = !select.projection.is_empty()
                        && select
                            .projection
                            .iter()
                            .all(|item| matches!(item, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)));
                    return !all_wildcards;
                }
                SetExpr::Query(q) => set_expr = q.body.as_ref(),
                SetExpr::SetOperation { left, .. } => set_expr = left,
                // `VALUES`, `TABLE t`, and the DML bodies: no select list was
                // written at all, so this is never the author-named ambiguity —
                // the same answer a base-table entry gives (c12, M2). Their output
                // names (`column1`, `column2`, …, or the catalog's) cannot repeat
                // anyway.
                _ => return false,
            }
        }
    }

    /// GH#29 (c12, M1/M3): the same question for a parsed VIEW body, which is
    /// a whole statement. Anything but a query has no select list.
    fn statement_writes_out_its_select_list(stmt: &Statement) -> bool {
        match stmt {
            Statement::Query(query) => Self::query_writes_out_its_select_list(query),
            _ => false,
        }
    }

    /// Clear all CTEs from scope
    fn clear_ctes(&self) {
        *self.cte_schemas.borrow_mut() = Self::initial_cte_schemas();
    }

    // ------------------------------------------------------------------
    // GH#29: plan-time name resolution (see `sql::scope` for the contract)
    // ------------------------------------------------------------------

    /// Push a range-table level for the query about to be planned. The
    /// catalog-less planner pushes nothing (its placeholder schemas could not
    /// answer honestly), so every reference stays `Unscoped` there.
    fn push_scope(&self) -> super::scope::ScopeGuard<'_> {
        super::scope::ScopeGuard::push(&self.scopes, self.catalog.is_some())
    }

    /// Forget the innermost level's entries: each side of a set operation
    /// resolves against its own FROM only.
    fn reset_top_scope(&self) {
        self.scopes.borrow_mut().clear_top();
    }

    /// Resolve `qualifier.column` (or a bare `column`) against the scope stack.
    fn resolve_column(
        &self,
        qualifier: Option<&str>,
        column: &str,
        extra_names: &[String],
    ) -> super::scope::Resolution {
        self.scopes.borrow().resolve(qualifier, column, extra_names)
    }

    /// Every name a `TableFactor::Table` reference can be spelled with once it
    /// has resolved to `key`: the key itself, its bare last component (so
    /// `t.c` reaches `FROM s.t`), the last identifier as written (so a
    /// `_hdb_code.symbols`-style dealiased key still answers to `symbols.c`)
    /// and the flat non-table collapse a view is stored under.
    fn table_reference_names(name: &sqlparser::ast::ObjectName, key: &str) -> Vec<String> {
        let mut names: Vec<String> = vec![key.to_string(), Self::split_schema_key(key).1];
        if let Some(last) = name.0.last() {
            names.push(Self::normalize_ident(last));
        }
        names.push(Self::normalize_nontable_name(name));
        names
    }

    /// Record the range entry for a FROM item just planned. One place, after
    /// every return path of [`Self::table_factor_to_plan_inner`], so no FROM
    /// shape can be forgotten. A parenthesised join records nothing itself —
    /// its inner factors were recorded by the recursion.
    ///
    /// `written_select_list` says whether this item's output column list was
    /// written out by the author (GH#29 c12, M1/M2/M3); it decides whether a
    /// name the entry carries twice makes a reference 42702 — see
    /// `scope::RangeEntry::duplicate_is_ambiguous`. A base table, a
    /// MATERIALIZED VIEW and a table function are always `false`: their
    /// columns come from the catalog, not from a select list in this
    /// statement.
    fn record_range_entry(&self, table_factor: &TableFactor, plan: &LogicalPlan, written_select_list: bool) {
        use super::scope::RangeEntry;
        if self.catalog.is_none() {
            return;
        }
        let ast_names: Vec<String> = match table_factor {
            TableFactor::Table { name, .. } => Self::table_reference_names(name, &Self::normalize_object_name(name)),
            _ => Vec::new(),
        };
        let ast_alias: Option<String> = match table_factor {
            TableFactor::Table { alias, .. }
            | TableFactor::Derived { alias, .. }
            | TableFactor::Function { alias, .. }
            | TableFactor::TableFunction { alias, .. }
            | TableFactor::UNNEST { alias, .. }
            | TableFactor::NestedJoin { alias, .. } => alias.as_ref().map(|a| Self::normalize_ident(&a.name)),
            _ => None,
        };
        let entry = match plan {
            // Base table, CTE or system view: `handle_scan` stamps
            // `source_table = alias.unwrap_or(table_name)` at runtime.
            LogicalPlan::Scan { table_name, alias, .. } => {
                let mut real: Vec<String> = vec![table_name.clone(), Self::split_schema_key(table_name).1];
                real.extend(ast_names);
                match alias {
                    Some(a) => RangeEntry::new(vec![a.clone()], real, Some(a.clone()), plan.schema()),
                    None => RangeEntry::new(real, Vec::new(), Some(table_name.clone()), plan.schema()),
                }
            }
            // Table function: `build_table_function_schema` stamps
            // `source_table = alias.unwrap_or(function_name)`.
            LogicalPlan::TableFunction {
                function_name, alias, ..
            } => match alias {
                Some(a) => RangeEntry::new(
                    vec![a.clone()],
                    vec![function_name.clone()],
                    Some(a.clone()),
                    plan.schema(),
                ),
                None => RangeEntry::new(
                    vec![function_name.clone()],
                    Vec::new(),
                    Some(function_name.clone()),
                    plan.schema(),
                ),
            },
            // A derived table or an expanded view. GH#29 (c2): its root
            // `Project` carries `source_alias` (see `stamp_derived_plan`), so
            // the runtime qualifier is that alias — `SourceAliasOperator`
            // stamps it on the executor's schema exactly as `handle_scan`
            // stamps a base table's. Only an UNALIASED sub-select stays
            // unstamped (runtime qualifier `None`); a written reference to a
            // name the entry's WRITTEN-OUT select list carries twice is
            // refused with 42702 by the scope (c3, m3; c12 M1/M2 exempt a
            // duplicate a wildcard expanded and one a stored relation's own
            // schema carries), every other column resolves through the alias.
            _ => {
                let stamped: Option<String> = match plan {
                    LogicalPlan::Project { source_alias, .. } => source_alias.clone(),
                    _ => None,
                };
                match table_factor {
                    TableFactor::Derived { .. } | TableFactor::NestedJoin { alias: Some(_), .. } => {
                        RangeEntry::new(ast_alias.into_iter().collect(), Vec::new(), stamped, plan.schema())
                    }
                    TableFactor::Table { .. } => match ast_alias {
                        Some(a) => RangeEntry::new(vec![a], ast_names, stamped, plan.schema()),
                        None => RangeEntry::new(ast_names, Vec::new(), stamped, plan.schema()),
                    },
                    _ => return,
                }
            }
        };
        self.scopes
            .borrow_mut()
            .record(entry.with_written_select_list(written_select_list));
    }

    fn table_or_view_schema_by_ref(
        catalog: &Catalog<'_>,
        name: &sqlparser::ast::ObjectName,
        key: &str,
    ) -> Result<Schema> {
        if let Ok(schema) = catalog.get_table_schema(key) {
            return Ok(schema);
        }
        let view_catalog = catalog.storage().view_catalog();
        if let Ok(view) = view_catalog.get_view(key) {
            return Ok(view.schema);
        }
        let flat = Self::normalize_nontable_name(name);
        if flat != key {
            if let Ok(view) = view_catalog.get_view(&flat) {
                return Ok(view.schema);
            }
        }
        catalog.get_table_schema(key)
    }

    fn table_or_view_schema_by_key(catalog: &Catalog<'_>, key: &str) -> Result<Schema> {
        if let Ok(schema) = catalog.get_table_schema(key) {
            return Ok(schema);
        }
        let view_catalog = catalog.storage().view_catalog();
        if let Ok(view) = view_catalog.get_view(key) {
            return Ok(view.schema);
        }
        if let Some((_, bare)) = key.rsplit_once('.') {
            if let Ok(view) = view_catalog.get_view(bare) {
                return Ok(view.schema);
            }
        }
        catalog.get_table_schema(key)
    }

    /// Push a one-entry scope for a DML target (`UPDATE t AS x`, `DELETE FROM
    /// t`) so the WHERE / SET expressions — and any correlated subquery inside
    /// them — resolve the target by alias, key or bare name. The runtime
    /// qualifier is the resolved key, which is what
    /// `Schema::with_source_table_name` stamps on the DML evaluator's schema.
    /// A target whose schema the catalog cannot supply (the executor reports
    /// that itself) is recorded opaque, so no reference to it is refused here.
    fn record_dml_target(&self, relation: &TableFactor, key: &str) {
        use super::scope::RangeEntry;
        let Some(catalog) = self.catalog else {
            return;
        };
        let TableFactor::Table { name, alias, .. } = relation else {
            return;
        };
        let real = Self::table_reference_names(name, key);
        let schema = Arc::new(
            Self::table_or_view_schema_by_ref(catalog, name, key).unwrap_or_else(|_| Schema { columns: vec![] }),
        );
        let entry = match alias {
            Some(a) => RangeEntry::new(
                vec![Self::normalize_ident(&a.name)],
                real,
                Some(key.to_string()),
                schema,
            ),
            None => RangeEntry::new(real, Vec::new(), Some(key.to_string()), schema),
        };
        self.scopes.borrow_mut().record(entry);
    }

    /// GH#29 (c4, F2): the range entry an INSERT's `ON CONFLICT DO UPDATE`
    /// clause resolves against — the target table by its alias (`INSERT INTO
    /// t AS x …`) or by every name the reference can be spelled with, with
    /// the catalog schema — exactly what [`Self::record_dml_target`] records
    /// for UPDATE / DELETE. `EXCLUDED` is a pseudo-relation lowered before
    /// the scope is consulted (see `expr_to_logical`), never an entry.
    fn record_insert_target(
        &self,
        name: &sqlparser::ast::ObjectName,
        alias: Option<&sqlparser::ast::Ident>,
        key: &str,
    ) {
        use super::scope::RangeEntry;
        let Some(catalog) = self.catalog else {
            return;
        };
        let real = Self::table_reference_names(name, key);
        let schema = Arc::new(
            Self::table_or_view_schema_by_ref(catalog, name, key).unwrap_or_else(|_| Schema { columns: vec![] }),
        );
        let entry = match alias {
            Some(a) => RangeEntry::new(vec![Self::normalize_ident(a)], real, Some(key.to_string()), schema),
            None => RangeEntry::new(real, Vec::new(), Some(key.to_string()), schema),
        };
        self.scopes.borrow_mut().record(entry);
    }

    /// GH#29 (c4, F2): `EXCLUDED.<col>` names a column of the INSERT target;
    /// any other name is 42703 at plan time. The executor's
    /// `resolve_excluded_refs` substitutes the proposed row's values by name
    /// and left an unknown one to fail per CONFLICTING row — never when no
    /// row conflicts. Skipped when the catalog cannot supply the target's
    /// schema (the executor reports the missing table).
    fn refuse_unknown_excluded_columns(&self, exprs: &[LogicalExpr], table_name: &str) -> Result<()> {
        let Some(catalog) = self.catalog else {
            return Ok(());
        };
        let Ok(schema) = catalog.get_table_schema(table_name) else {
            return Ok(());
        };
        for expr in exprs {
            let mut failure: Option<Error> = None;
            let _ = super::evaluator::map_column_refs(expr.clone(), &mut |table, name| {
                if failure.is_none()
                    && table.as_deref().is_some_and(|q| q.eq_ignore_ascii_case("excluded"))
                    && !schema.columns.iter().any(|c| c.name.eq_ignore_ascii_case(&name))
                {
                    failure = Some(super::scope::undefined_column(Some("excluded"), &name));
                }
                LogicalExpr::Column { table, name }
            });
            if let Some(err) = failure {
                return Err(err);
            }
        }
        Ok(())
    }

    /// The qualifiers a DML statement's RETURNING list may use for its target
    /// (alias, resolved key, bare component), normalised. `None` for a target
    /// shape the DML planner rejects anyway.
    fn dml_target_names(&self, relation: &TableFactor) -> Option<Vec<String>> {
        let TableFactor::Table { name, alias, .. } = relation else {
            return None;
        };
        let key = self.resolve_table_ref(name);
        let mut names = Self::table_reference_names(name, &key);
        if let Some(a) = alias {
            names.push(Self::normalize_ident(&a.name));
        }
        Some(names)
    }

    /// GH#29 (candidate 2): make a derived table's or an expanded view's
    /// output answer to its range-table alias AT RUNTIME, and honour a
    /// column-alias list (`FROM (…) AS s(a, b)`, `(VALUES …) AS v(id, name)`).
    ///
    /// The sub-plan's root `Project` gets `source_alias = Some(alias)` in
    /// place (its shape is unchanged); any other root (`Sort`, `Limit`,
    /// `Union`, `Aggregate`, `With`, …) is wrapped in an identity projection
    /// that carries the stamp. [`LogicalPlan::schema`] and the executor's
    /// `SourceAliasOperator` then tag every output column with
    /// `source_table = alias`, so `s.id` resolves at runtime through the same
    /// `get_qualified_column_index` lookup a base table's `t.id` uses — no
    /// longer rewritten to the bare `id` and refused when `t` also has one.
    ///
    /// A column-alias list renames the first `n` output columns positionally;
    /// a shorter list keeps the remaining inner names (PostgreSQL). A list
    /// longer than the output is `42P10`. Names in the list are folded like
    /// every other identifier (`s(A)` declares `a`, `s("A")` declares `A`).
    ///
    /// Duplicate output names (`SELECT a.id, b.id FROM …`, `SELECT * FROM a
    /// JOIN b …`) are no obstacle (GH#29 c3, m3/m4): a root `Project` is
    /// stamped in place — its `aliases` vector is positional, so a
    /// column-alias list renames it positionally too and no by-name step is
    /// involved — and any other root is wrapped in a projection that reads
    /// its input POSITIONALLY (`LogicalExpr::BoundColumn`) instead of by
    /// name, so a repeated name cannot make two output slots read the same
    /// input column. The scope then refuses (42702) a reference to a name the
    /// entry carries twice — bare, qualified or `s.*` — ONLY when an
    /// AUTHOR-WRITTEN select list named both of them (GH#29 c12, M1/M3); a
    /// duplicate a wildcard expanded reads the first slot, as v4.31.1
    /// answered. Every other column of the entry resolves through the alias.
    pub(crate) fn stamp_derived_plan(plan: LogicalPlan, alias: &str, column_list: &[String]) -> Result<LogicalPlan> {
        let schema = plan.schema();
        let inner_names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
        if column_list.len() > inner_names.len() {
            return Err(super::scope::derived_column_list_too_long(
                alias,
                inner_names.len(),
                column_list.len(),
            ));
        }
        let has_duplicates = inner_names
            .iter()
            .enumerate()
            .any(|(i, n)| inner_names.iter().take(i).any(|earlier| earlier == n));
        let output_names: Vec<String> = column_list
            .iter()
            .cloned()
            .chain(inner_names.iter().skip(column_list.len()).cloned())
            .collect();
        let mut plan = plan;
        match &mut plan {
            LogicalPlan::Project {
                input,
                exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias: None,
            } if aliases.len() == output_names.len() => Ok(LogicalPlan::Project {
                input: Box::new(input.take()),
                exprs: std::mem::take(exprs),
                aliases: output_names,
                distinct: *distinct,
                distinct_on: distinct_on.take(),
                source_alias: Some(alias.to_string()),
            }),
            _ => Ok(LogicalPlan::Project {
                input: Box::new(plan),
                exprs: inner_names
                    .iter()
                    .enumerate()
                    .map(|(index, name)| {
                        if has_duplicates {
                            // Positional: the wrapper's input IS the plan the
                            // index was taken from (a Sort / Limit / Union /
                            // Aggregate / With root; never a Scan the
                            // projection-pruning rule could narrow).
                            LogicalExpr::BoundColumn {
                                index,
                                table: None,
                                name: name.clone(),
                            }
                        } else {
                            LogicalExpr::Column {
                                table: None,
                                name: name.clone(),
                            }
                        }
                    })
                    .collect(),
                aliases: output_names,
                distinct: false,
                distinct_on: None,
                source_alias: Some(alias.to_string()),
            }),
        }
    }

    /// GH#29 (c2, 4b): a bare `ORDER BY` key that names no FROM column and no
    /// output column exactly, but exactly one output column case-insensitively
    /// (`ORDER BY total` against `AS Total`), is rewritten to that column's
    /// name so the Sort placed above the projection finds it. Anything else —
    /// a FROM column, an exact output name, no match, two matches, an
    /// unscoped planning path — is returned untouched.
    fn fold_sort_key_to_output_alias(&self, expr: LogicalExpr, output_schema: &Schema) -> LogicalExpr {
        use super::scope::Resolution;
        let LogicalExpr::Column { table: None, name } = &expr else {
            return expr;
        };
        if output_schema.get_column_index(name).is_some()
            || !matches!(self.resolve_column(None, name, &[]), Resolution::UndefinedColumn)
        {
            return expr;
        }
        let mut candidates = output_schema
            .columns
            .iter()
            .filter(|c| c.name.eq_ignore_ascii_case(name));
        match (candidates.next(), candidates.next()) {
            (Some(column), None) => LogicalExpr::Column {
                table: None,
                name: column.name.clone(),
            },
            _ => expr,
        }
    }

    /// An output column name plus its case-folded spelling, de-duplicated —
    /// the two spellings a bare reference can arrive as (`ORDER BY total`
    /// folds to `total`; `ORDER BY "Total"` stays `Total`). PostgreSQL folds
    /// the alias at parse time; Nano keeps the alias as written for the
    /// RowDescription and folds only here, for resolution (GH#29 c2, 4b).
    fn push_output_name(names: &mut Vec<String>, name: &str) {
        for candidate in [name.to_string(), name.to_lowercase()] {
            if !names.contains(&candidate) {
                names.push(candidate);
            }
        }
    }

    /// Refuse every UNQUALIFIED column reference in `exprs` that no range entry
    /// (and no name in `extra_names`, e.g. the projection's output aliases for
    /// ORDER BY / GROUP BY / HAVING) can satisfy — 42703, at plan time,
    /// regardless of how many rows the query would return. Walks the same node
    /// set as the evaluator's binder (`map_column_refs`): sub-plans, aggregate
    /// and window arguments resolve in their own operators and are not
    /// descended into. Qualified references were already resolved when they
    /// were lowered. A no-op with no scope pushed.
    fn refuse_unresolved(&self, exprs: &[LogicalExpr], extra_names: &[String]) -> Result<()> {
        use super::scope::Resolution;
        if self.catalog.is_none() || self.scopes.borrow().is_empty() {
            return Ok(());
        }
        for expr in exprs {
            let mut failure: Option<Error> = None;
            let _ = super::evaluator::map_column_refs(expr.clone(), &mut |table, name| {
                if failure.is_none() && table.is_none() {
                    match self.resolve_column(None, &name, extra_names) {
                        Resolution::UndefinedColumn => {
                            failure = Some(super::scope::undefined_column(None, &name));
                        }
                        // A bare name one derived entry carries twice
                        // (`SELECT id FROM (SELECT a.id, b.id …) s`) — 42702,
                        // never the first slot.
                        Resolution::Ambiguous => failure = Some(super::scope::ambiguous_column(&name)),
                        _ => {}
                    }
                }
                LogicalExpr::Column { table, name }
            });
            if let Some(err) = failure {
                return Err(err);
            }
        }
        Ok(())
    }

    /// GH#29 (c3, m2): a bare `GROUP BY` key that names no FROM column but an
    /// explicit `expr AS alias` of the select list — exactly, or exactly one
    /// case-insensitively (`GROUP BY grp` against `AS Grp`) — is replaced by
    /// that item's EXPRESSION, which is what PostgreSQL groups by when a
    /// GROUP BY key resolves to an output-column name. The key is folded to
    /// the expression, not to the alias: the aggregate runs over the FROM
    /// input, where the alias does not exist (candidate 2 lowered the key
    /// unchanged and missed at runtime). A FROM column of the same name wins
    /// (PostgreSQL); two matching aliases are 42702; an alias whose
    /// expression is itself an aggregate or window call cannot be grouped
    /// by; anything else is returned untouched for `refuse_unresolved`.
    fn fold_group_key_to_select_expr(&self, key: LogicalExpr, items: &[SelectItem]) -> Result<LogicalExpr> {
        use super::scope::Resolution;
        let LogicalExpr::Column { table: None, name } = &key else {
            return Ok(key);
        };
        if !matches!(self.resolve_column(None, name, &[]), Resolution::UndefinedColumn) {
            return Ok(key);
        }
        let mut exact: Vec<&Expr> = Vec::new();
        let mut folded: Vec<&Expr> = Vec::new();
        for item in items {
            if let SelectItem::ExprWithAlias { expr, alias } = item {
                if alias.value == *name {
                    exact.push(expr);
                } else if alias.quote_style.is_none() && alias.value.eq_ignore_ascii_case(name) {
                    folded.push(expr);
                }
            }
        }
        let candidates = if exact.is_empty() { folded } else { exact };
        match candidates.as_slice() {
            [] => Ok(key),
            [expr] => {
                let expr = self.expr_to_logical(expr)?;
                if matches!(
                    expr,
                    LogicalExpr::AggregateFunction { .. } | LogicalExpr::WindowFunction { .. }
                ) {
                    return Err(Error::query_execution(format!(
                        "aggregate functions are not allowed in GROUP BY (output column \"{name}\")"
                    )));
                }
                Ok(expr)
            }
            _ => Err(super::scope::ambiguous_column(name)),
        }
    }

    /// Expand `q.*` against the range table: exactly the columns of the entry
    /// `q` names, each emitted with that entry's runtime qualifier. A
    /// qualifier naming nothing in FROM is refused with 42P01 — never widened
    /// to the whole row. With no scope pushed the pre-GH#29 expansion is kept
    /// (`expand_qualified_wildcard_unscoped`), which cannot be reached from
    /// `select_to_plan` on a catalog-backed planner.
    fn expand_qualified_wildcard(
        &self,
        object_name: &ObjectName,
        input: &LogicalPlan,
    ) -> Result<Vec<(LogicalExpr, String)>> {
        use super::scope::EntryLookup;
        let last = object_name
            .0
            .last()
            .map(Self::normalize_ident)
            .ok_or_else(|| Error::query_execution("Empty qualified wildcard"))?;
        let candidates: Vec<String> = vec![last.clone(), Self::normalize_object_name(object_name)];
        let lookup = self.scopes.borrow().find_entry_any(&candidates);
        match lookup {
            EntryLookup::Unscoped => Ok(Self::expand_qualified_wildcard_unscoped(object_name, input)),
            EntryLookup::Missing => Err(super::scope::missing_from_clause_entry(&last)),
            EntryLookup::Duplicate => Err(super::scope::duplicate_range_entry(&last)),
            EntryLookup::Found { level, position } => {
                let scopes = self.scopes.borrow();
                let entry = scopes
                    .entry(level, position)
                    .ok_or_else(|| super::scope::missing_from_clause_entry(&last))?;
                if entry.is_opaque() {
                    return Err(super::scope::wildcard_over_opaque_entry(&last));
                }
                let mut out: Vec<(LogicalExpr, String)> = Vec::with_capacity(entry.schema.columns.len());
                for column in &entry.schema.columns {
                    if entry.runtime_qualifier.is_none() && !scopes.unqualified_is_unique(level, position, &column.name)
                    {
                        return Err(super::scope::ambiguous_column(&column.name));
                    }
                    // GH#29 (c3, m3; c12 M1): `s.*` over an entry whose
                    // AUTHOR-WRITTEN select list carries a name twice would
                    // emit `s.id` twice and read the first slot for both —
                    // refused exactly like the written `s.id` is.
                    //
                    // Over an entry the ENGINE or the CATALOG built — a
                    // wildcard-expanded CTE / view / derived table, or a
                    // MATERIALIZED VIEW whose stored schema repeats a name —
                    // it is NOT refused: v4.31.1 answers `SELECT j.*` there
                    // with the un-merged pair (`[1, 11, 1, 111]`), which is
                    // the same arity a bare `SELECT *` gives today, so
                    // refusing the qualified spelling while allowing the bare
                    // one would be both a regression against the shipped
                    // release and an inconsistency (c12, M1).
                    if entry.duplicate_is_ambiguous(&column.name) {
                        return Err(super::scope::ambiguous_column(&column.name));
                    }
                    out.push((
                        LogicalExpr::Column {
                            table: entry.runtime_qualifier.clone(),
                            name: column.name.clone(),
                        },
                        column.name.clone(),
                    ));
                }
                Ok(out)
            }
        }
    }

    /// The pre-GH#29 `q.*` expansion, byte-identical, reachable only when no
    /// scope is pushed: match `source_table_name` case-insensitively and fall
    /// back to EVERY input column. Kept for the catalog-less planner only.
    fn expand_qualified_wildcard_unscoped(object_name: &ObjectName, input: &LogicalPlan) -> Vec<(LogicalExpr, String)> {
        let qualifier = object_name
            .0
            .iter()
            .map(|i| i.value.clone())
            .collect::<Vec<_>>()
            .join(".");
        let schema = input.schema();
        let mut out: Vec<(LogicalExpr, String)> = Vec::new();
        for column in &schema.columns {
            let col_table = column.source_table_name.as_deref().unwrap_or("");
            if col_table.eq_ignore_ascii_case(&qualifier) || column.name.starts_with(&format!("{}.", qualifier)) {
                out.push((
                    LogicalExpr::Column {
                        table: Some(qualifier.clone()),
                        name: column.name.clone(),
                    },
                    column.name.clone(),
                ));
            }
        }
        if out.is_empty() {
            for column in &schema.columns {
                out.push((
                    LogicalExpr::Column {
                        table: None,
                        name: column.name.clone(),
                    },
                    column.name.clone(),
                ));
            }
        }
        out
    }

    /// Expand a BARE `*` over the RANGE TABLE rather than over the input
    /// schema's bare names (sprinter a50328143c63).
    ///
    /// `SELECT * FROM t JOIN (SELECT id, upper(v) AS v FROM t) s ON …` — or
    /// any join whose two sides carry the same column name — expanded to one
    /// UNQUALIFIED `Column { table: None, name }` per input column, and
    /// `ProjectOperator` resolves an unqualified name by FIRST match, so both
    /// `v` output slots re-read the LEFT side's `v`. `s.*` and `s.v` were
    /// already right (they carry the entry's qualifier); only the bare `*`
    /// was wrong.
    ///
    /// Returns `None` — meaning "keep the by-name expansion, byte for byte" —
    /// unless ALL of the following hold, so the plan changes ONLY where the
    /// by-name expansion can actually read the wrong side:
    ///
    /// * a scope is pushed and its innermost level has at least one entry
    ///   (the catalog-less planner pushes none, and `SELECT 1` records none);
    /// * the entries' column names, concatenated in FROM order, ARE the input
    ///   schema's column names in order — the proof that entry `i`'s column
    ///   `j` is the very slot the by-name expansion aims at. Anything that
    ///   breaks that correspondence (an aggregate's `group_N` / `agg_N`
    ///   schema, a `TableFactor` shape `record_range_entry` does not record)
    ///   falls back instead of guessing;
    /// * some column name is carried by MORE THAN ONE entry — the only case
    ///   in which resolving by name alone can reach another entry's slot.
    ///
    /// Only the columns whose name more than one entry carries are qualified,
    /// and only with the qualifier that entry actually answers to at runtime
    /// (`RangeEntry::runtime_qualifier` — the same stamp
    /// [`Self::expand_qualified_wildcard`] uses for `q.*`, which is what
    /// `scan::handle_scan` / `SourceAliasOperator` put on the executor's
    /// schema). An unaliased sub-select has no qualifier to stamp and keeps
    /// the bare reference, exactly as before.
    ///
    /// Qualifying is also what makes the expansion survive
    /// `JoinReorderingRule`, which may swap an inner join's sides AFTER
    /// planning: a bare duplicate name then reads whichever side ended up
    /// first, a qualified one still reads its own.
    ///
    /// The ALIAS stays the BARE column name in every case: the qualifier is
    /// for resolution, never for display — PostgreSQL names both output
    /// columns `v` too.
    fn expand_bare_wildcard(&self, input: &LogicalPlan) -> Option<Vec<(LogicalExpr, String)>> {
        let scopes = self.scopes.borrow();
        let entries = scopes.top_entries()?;
        if entries.is_empty() {
            return None;
        }
        // The entries' columns, walked in FROM order, MUST BE the input's
        // columns, in order: that is the proof that entry `i`'s column `j` is
        // the very output slot the by-name expansion aims at. A schema the
        // entries do not reproduce (an aggregate's `group_N` / `agg_N`, a
        // FROM shape `record_range_entry` records nothing for) falls back.
        let schema = input.schema();
        let mut position = 0usize;
        for entry in entries {
            for column in &entry.schema.columns {
                match schema.columns.get(position) {
                    Some(input_column) if input_column.name == column.name => position += 1,
                    _ => return None,
                }
            }
        }
        if position != schema.columns.len() {
            return None;
        }

        let carried_by_two_entries = |name: &str| {
            entries
                .iter()
                .filter(|entry| entry.schema.columns.iter().any(|column| column.name == name))
                .count()
                > 1
        };
        let mut out: Vec<(LogicalExpr, String)> = Vec::with_capacity(schema.columns.len());
        let mut qualified_any = false;
        for entry in entries {
            for column in &entry.schema.columns {
                let table = match &entry.runtime_qualifier {
                    Some(qualifier) if carried_by_two_entries(&column.name) => {
                        qualified_any = true;
                        Some(qualifier.clone())
                    }
                    // A name only one entry carries resolves by name alone;
                    // an unaliased sub-select has no qualifier to stamp.
                    // Both keep the reference the by-name expansion emits.
                    _ => None,
                };
                out.push((
                    LogicalExpr::Column {
                        table,
                        name: column.name.clone(),
                    },
                    column.name.clone(),
                ));
            }
        }
        // Nothing was qualified: the list is the by-name expansion, term for
        // term. Say so, so the caller's own expansion stays the one shape the
        // rest of the engine has always seen.
        if !qualified_any {
            return None;
        }
        Some(out)
    }

    /// RETURNING (GH#23's stated residual): a qualifier in a DML RETURNING
    /// item must name the statement's own target — by alias, key or bare
    /// component — or be `EXCLUDED` (which `returning::ReturningProjection::bind`
    /// refuses itself, 42P01). Anything else is `missing FROM-clause entry`
    /// (42P01) at plan time instead of resolving by bare name to the target's
    /// column. `target == None` (a target shape the DML planner rejects
    /// anyway) refuses nothing.
    fn check_returning_qualifier(qualifier: &str, target: Option<&[String]>) -> Result<()> {
        let Some(names) = target else {
            return Ok(());
        };
        if qualifier == "excluded" || names.iter().any(|n| n == qualifier) {
            Ok(())
        } else {
            Err(super::scope::missing_from_clause_entry(qualifier))
        }
    }

    /// [`Self::check_returning_qualifier`] over every qualified `Column` leaf of
    /// a lowered RETURNING expression (`RETURNING bogus.n + 1`, `x."n" AS c`).
    fn check_returning_expr_qualifiers(expr: &LogicalExpr, target: Option<&[String]>) -> Result<()> {
        if target.is_none() {
            return Ok(());
        }
        let mut failure: Option<Error> = None;
        let _ = super::evaluator::map_column_refs(expr.clone(), &mut |table, name| {
            if failure.is_none() {
                if let Some(q) = table.as_deref() {
                    if let Err(e) = Self::check_returning_qualifier(q, target) {
                        failure = Some(e);
                    }
                }
            }
            LogicalExpr::Column { table, name }
        });
        match failure {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Look up a named window definition by name
    fn get_named_window(&self, name: &str) -> Option<sqlparser::ast::WindowSpec> {
        self.named_windows.borrow().get(name).cloned()
    }

    /// Populate the named window definitions from a SELECT's WINDOW clause.
    fn populate_named_windows(&self, named_window_defs: &[sqlparser::ast::NamedWindowDefinition]) -> Result<()> {
        use sqlparser::ast::NamedWindowExpr;
        self.named_windows.borrow_mut().clear();
        for def in named_window_defs {
            let name = def.0.value.clone();
            let spec = match &def.1 {
                NamedWindowExpr::WindowSpec(spec) => {
                    if let Some(ref parent_name) = spec.window_name {
                        let parent_spec = self.get_named_window(&parent_name.value).ok_or_else(|| {
                            Error::query_execution(format!(
                                "Window \"{}\" references undefined window \"{}\"",
                                name, parent_name.value
                            ))
                        })?;
                        Self::merge_window_specs(&parent_spec, spec)?
                    } else {
                        spec.clone()
                    }
                }
                NamedWindowExpr::NamedWindow(ref_ident) => {
                    self.get_named_window(&ref_ident.value).ok_or_else(|| {
                        Error::query_execution(format!(
                            "Window \"{}\" references undefined window \"{}\"",
                            name, ref_ident.value
                        ))
                    })?
                }
            };
            self.named_windows.borrow_mut().insert(name, spec);
        }
        Ok(())
    }

    /// Merge a parent window spec with a child spec (window inheritance).
    fn merge_window_specs(
        parent: &sqlparser::ast::WindowSpec,
        child: &sqlparser::ast::WindowSpec,
    ) -> Result<sqlparser::ast::WindowSpec> {
        if !parent.partition_by.is_empty() && !child.partition_by.is_empty() {
            return Err(Error::query_execution(
                "Cannot override PARTITION BY of referenced window",
            ));
        }
        if !parent.order_by.is_empty() && !child.order_by.is_empty() {
            return Err(Error::query_execution("Cannot override ORDER BY of referenced window"));
        }
        if parent.window_frame.is_some() && child.window_frame.is_some() {
            return Err(Error::query_execution(
                "Cannot override window frame of referenced window",
            ));
        }
        Ok(sqlparser::ast::WindowSpec {
            window_name: None,
            partition_by: if child.partition_by.is_empty() {
                parent.partition_by.clone()
            } else {
                child.partition_by.clone()
            },
            order_by: if child.order_by.is_empty() {
                parent.order_by.clone()
            } else {
                child.order_by.clone()
            },
            window_frame: child.window_frame.clone().or_else(|| parent.window_frame.clone()),
        })
    }

    /// Clear named window definitions from scope
    fn clear_named_windows(&self) {
        self.named_windows.borrow_mut().clear();
    }

    /// Parse a data type string into a DataType
    ///
    /// Handles common types: INT, INTEGER, TEXT, VARCHAR, DECIMAL, BOOLEAN, etc.
    pub fn parse_data_type_string(type_str: &str) -> Result<DataType> {
        let upper = type_str.trim().to_uppercase();

        if let Some(base) = upper.strip_suffix("[]") {
            let inner = Self::parse_data_type_string(base)?;
            return Ok(DataType::Array(Box::new(inner)));
        }

        // Handle parameterized types first
        if upper.starts_with("VARCHAR") || upper.starts_with("CHARACTER VARYING") {
            // Extract length if present: VARCHAR(255)
            if let Some(start) = upper.find('(') {
                if let Some(end) = upper.find(')') {
                    if let Some(len_str) = upper.get(start + 1..end) {
                        if let Ok(len) = len_str.parse::<usize>() {
                            return Ok(DataType::Varchar(Some(len)));
                        }
                    }
                }
            }
            return Ok(DataType::Varchar(None));
        }

        if upper.starts_with("DECIMAL") || upper.starts_with("NUMERIC") {
            return Ok(DataType::Numeric);
        }

        if upper.starts_with("VECTOR") || upper.starts_with("HALFVEC") {
            if let Some(start) = upper.find('(') {
                if let Some(end) = upper.find(')') {
                    if let Some(dim_str) = upper.get(start + 1..end) {
                        if let Ok(dim) = dim_str.parse::<usize>() {
                            return Ok(DataType::Vector(dim));
                        }
                    }
                }
            }
            return Err(Error::query_execution("VECTOR type requires dimension: VECTOR(n)"));
        }

        // Handle simple types
        match upper.as_str() {
            "INT" | "INTEGER" | "INT4" => Ok(DataType::Int4),
            "SMALLINT" | "INT2" => Ok(DataType::Int2),
            "BIGINT" | "INT8" => Ok(DataType::Int8),
            "REAL" | "FLOAT4" => Ok(DataType::Float4),
            "FLOAT" | "FLOAT8" | "DOUBLE" | "DOUBLE PRECISION" => Ok(DataType::Float8),
            "TEXT" => Ok(DataType::Text),
            "BOOLEAN" | "BOOL" => Ok(DataType::Boolean),
            "DATE" => Ok(DataType::Date),
            "TIME" => Ok(DataType::Time),
            "TIMESTAMP" | "TIMESTAMP WITHOUT TIME ZONE" => Ok(DataType::Timestamp),
            // GH#23: a distinct declared type — advertised as OID 1184 and sent
            // with its zone offset on the PG wire; storage is unchanged.
            "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => Ok(DataType::Timestamptz),
            "INTERVAL" => Ok(DataType::Interval),
            "UUID" => Ok(DataType::Uuid),
            "JSON" => Ok(DataType::Json),
            "JSONB" => Ok(DataType::Jsonb),
            // HDB-002: distinct FTS types. Storage is still the JSON token
            // array (`Evaluator::fts_*`), but the declared type carries the
            // text→tsvector input rule that `Json` does not have.
            "TSVECTOR" => Ok(DataType::TsVector),
            "TSQUERY" => Ok(DataType::TsQuery),
            "BYTEA" => Ok(DataType::Bytea),
            "SERIAL" => Ok(DataType::Int4),
            "BIGSERIAL" => Ok(DataType::Int8),
            "SMALLSERIAL" => Ok(DataType::Int2),
            other => Self::parse_wave3_pg_data_type_inner(other)
                .ok_or_else(|| Error::query_execution(format!("Unknown data type: {}", type_str))),
        }
    }

    fn parse_wave3_pg_data_type_inner(upper_name: &str) -> Option<DataType> {
        let bare = upper_name
            .trim()
            .strip_prefix("PG_CATALOG.")
            .unwrap_or(upper_name.trim());
        let unquoted = bare.trim_matches('"');
        match unquoted {
            "JSONPATH" => Some(DataType::Jsonpath),
            "INT4RANGE" => Some(DataType::Int4Range),
            "INT8RANGE" => Some(DataType::Int8Range),
            "NUMRANGE" => Some(DataType::NumRange),
            "TSRANGE" => Some(DataType::TsRange),
            "TSTZRANGE" => Some(DataType::TstzRange),
            "DATERANGE" => Some(DataType::DateRange),
            "INT4MULTIRANGE" => Some(DataType::Int4Multirange),
            "INT8MULTIRANGE" => Some(DataType::Int8Multirange),
            "NUMMULTIRANGE" => Some(DataType::NumMultirange),
            "TSMULTIRANGE" => Some(DataType::TsMultirange),
            "TSTZMULTIRANGE" => Some(DataType::TstzMultirange),
            "DATEMULTIRANGE" => Some(DataType::DateMultirange),
            "INET" => Some(DataType::Inet),
            "CIDR" => Some(DataType::Cidr),
            "MACADDR" => Some(DataType::Macaddr),
            "MACADDR8" => Some(DataType::Macaddr8),
            "POINT" => Some(DataType::Point),
            "LINE" => Some(DataType::Line),
            "LSEG" => Some(DataType::Lseg),
            "BOX" => Some(DataType::Box2D),
            "PATH" => Some(DataType::GeoPath),
            "POLYGON" => Some(DataType::Polygon),
            "CIRCLE" => Some(DataType::Circle),
            "OID" => Some(DataType::Oid),
            "MONEY" => Some(DataType::Money),
            "PG_LSN" => Some(DataType::PgLsn),
            _ => None,
        }
    }

    /// Normalise a single identifier per the PostgreSQL rule:
    ///   - unquoted identifier → lower-cased (`Foo` → `foo`)
    ///   - quoted identifier   → preserved as written (`"Foo"` → `Foo`)
    ///
    /// sqlparser exposes the quoting state via `Ident::quote_style`;
    /// `None` means unquoted. This helper is the single source of truth
    /// for identifier case handling.
    pub(crate) fn normalize_ident(ident: &sqlparser::ast::Ident) -> String {
        if ident.quote_style.is_some() {
            ident.value.clone()
        } else {
            ident.value.to_lowercase()
        }
    }

    /// Normalise a (possibly qualified) `ObjectName` into a dotted
    /// string, applying `normalize_ident` to each component. Callers
    /// use this instead of `ObjectName::to_string()` so that
    /// `CREATE TABLE Users` and `SELECT FROM users` resolve to the
    /// same name.
    /// Pull every recognised clause out of the parsed `CREATE SEQUENCE`
    /// options. Each `Option` distinguishes "clause omitted" from "clause
    /// present". For MIN/MAXVALUE the inner `Option<i64>` distinguishes
    /// `MINVALUE n` (`Some(Some(n))`) from `NO MINVALUE` (`Some(None)`).
    /// Non-literal expressions are skipped (fall back to defaults).
    fn extract_sequence_options(opts: &[sqlparser::ast::SequenceOptions]) -> ParsedSeqOpts {
        use sqlparser::ast::SequenceOptions;
        let mut out = ParsedSeqOpts::default();
        for opt in opts {
            match opt {
                SequenceOptions::StartWith(expr, _) => out.start = Self::literal_i64(expr),
                SequenceOptions::IncrementBy(expr, _) => out.increment = Self::literal_i64(expr),
                // `MINVALUE n` → Some(Some(n)); `NO MINVALUE` → Some(None).
                SequenceOptions::MinValue(Some(expr)) => out.min = Some(Self::literal_i64(expr)),
                SequenceOptions::MinValue(None) => out.min = Some(None),
                SequenceOptions::MaxValue(Some(expr)) => out.max = Some(Self::literal_i64(expr)),
                SequenceOptions::MaxValue(None) => out.max = Some(None),
                SequenceOptions::Cache(expr) => out.cache = Self::literal_i64(expr),
                // sqlparser 0.53 has an INVERTED CYCLE flag: it parses `CYCLE`
                // as `Cycle(false)` and `NO CYCLE` as `Cycle(true)` (see
                // sqlparser parser/mod.rs `parse_create_sequence_options`). We
                // invert it back so `CYCLE` => cycle=true.
                SequenceOptions::Cycle(b) => out.cycle = !*b,
            }
        }
        out
    }

    /// Map a parsed `AS <type>` clause to the canonical sequence type string
    /// (`"smallint"` | `"integer"` | `"bigint"`). Unknown / unsupported types
    /// fall back to `bigint` (PG's default sequence type).
    fn sequence_type_name(dt: &sqlparser::ast::DataType) -> String {
        use sqlparser::ast::DataType as Dt;
        match dt {
            Dt::SmallInt(_) | Dt::Int2(_) => "smallint".to_string(),
            Dt::Int(_) | Dt::Integer(_) | Dt::Int4(_) => "integer".to_string(),
            _ => "bigint".to_string(),
        }
    }

    /// Map a parsed `OWNED BY <ref>` `ObjectName` to `Some((table, col))`.
    /// `OWNED BY NONE` parses as a single ident "NONE" (case-insensitively),
    /// which maps to `None`. A multi-part name yields its last two idents as
    /// (table, col); anything shorter than two parts is treated as unowned.
    fn sequence_owned_by(name: &sqlparser::ast::ObjectName) -> Option<(String, String)> {
        let parts = &name.0;
        if parts.len() == 1 && parts[0].value.eq_ignore_ascii_case("NONE") {
            return None;
        }
        if parts.len() >= 2 {
            let table = Self::normalize_ident(&parts[parts.len() - 2]);
            let col = Self::normalize_ident(&parts[parts.len() - 1]);
            Some((table, col))
        } else {
            None
        }
    }

    /// Best-effort evaluation of a literal integer expression, tolerating a
    /// leading unary `+`/`-` (sequence bounds may be negative).
    fn literal_i64(expr: &sqlparser::ast::Expr) -> Option<i64> {
        use sqlparser::ast::{Expr, UnaryOperator, Value};
        match expr {
            Expr::Value(Value::Number(s, _)) => s.parse::<i64>().ok(),
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => Self::literal_i64(expr).map(|n| -n),
            Expr::UnaryOp {
                op: UnaryOperator::Plus,
                expr,
            } => Self::literal_i64(expr),
            _ => None,
        }
    }

    pub(crate) fn normalize_object_name(name: &sqlparser::ast::ObjectName) -> String {
        let joined = name.0.iter().map(Self::normalize_ident).collect::<Vec<_>>().join(".");
        // Schema-namespacing alias: `_hdb_code.<table>` → `_hdb_code_<table>`,
        // `_hdb_graph.<table>` → `_hdb_graph_<table>`, and `pg_catalog.<view>`
        // → `<view>`.  Lets users address the code-graph / graph-rag tables and
        // catalog views in dotted form without forcing a catalog refactor.  The
        // flat-prefix names remain the canonical storage keys.
        if let Some(dealiased) = Self::dealias_schema(&joined) {
            return dealiased;
        }
        // Schema namespacing (coexistence): the storage key becomes
        // `schema.table` ONLY when the schema is non-`public`. A `public.` (or
        // bare) reference keeps today's bare key, so pre-change data dirs — all
        // bare — open and behave identically, and the default path costs nothing
        // new. A non-`public` qualifier is PRESERVED so same-named tables in
        // different schemas coexist (`a.t` and `b.t` are distinct keys). This is
        // the pure AST→logical-key mapping and carries NO session `search_path`
        // resolution: a BARE reference stays bare here and is resolved against
        // the session's current schema by `resolve_table_ref` /
        // `resolve_table_create` (the two instance wrappers used at the
        // table-like call sites). A single quoted identifier that itself
        // contains a dot (e.g. `"my.table"`) parses as ONE part and is left
        // intact. `information_schema.*` is non-`public`, so it is preserved as
        // a qualified key — matching how its system views are registered.
        if name.0.len() >= 2 {
            let table = Self::normalize_ident(&name.0[name.0.len() - 1]);
            // Use the schema component (second-to-last); any catalog/database
            // prefix beyond it is dropped, matching PostgreSQL's
            // catalog.schema.table resolution against the current database.
            let schema = Self::normalize_ident(&name.0[name.0.len() - 2]);
            if schema == "public" {
                return table;
            }
            return format!("{schema}.{table}");
        }
        joined
    }

    /// Namespace-collapse for NON-table objects (indexes, sequences, enum
    /// types, databases, trigger functions). Schema namespacing is scoped to
    /// TABLE-like objects: these keep today's behavior — ANY qualifier collapses
    /// to the bare last component — so an index/sequence/type name is stored and
    /// looked up under the SAME bare key it always was (a qualified index name
    /// keyed as `schema.idx` would break every bare index lookup). This is the
    /// pre-change `normalize_object_name` body verbatim.
    pub(crate) fn normalize_nontable_name(name: &sqlparser::ast::ObjectName) -> String {
        let joined = name.0.iter().map(Self::normalize_ident).collect::<Vec<_>>().join(".");
        if let Some(dealiased) = Self::dealias_schema(&joined) {
            return dealiased;
        }
        if name.0.len() >= 2 && Self::normalize_ident(&name.0[0]) != "information_schema" {
            return Self::normalize_ident(&name.0[name.0.len() - 1]);
        }
        joined
    }

    /// Split a resolved storage key into `(schema, bare_table)`. The inverse of
    /// the `schema.table` key layout `normalize_object_name` produces: a key
    /// with a `.` is `schema.table`; a bare key is `("public", key)`. Used for
    /// introspection (`pg_class.relname` bare; `information_schema.*.table_schema`
    /// real). A quoted identifier that itself embedded a `.` is a rare edge that
    /// this treats as a schema split — acceptable for display surfaces.
    pub(crate) fn split_schema_key(key: &str) -> (String, String) {
        match key.find('.') {
            Some(idx) => (key[..idx].to_string(), key[idx + 1..].to_string()),
            None => ("public".to_string(), key.to_string()),
        }
    }

    /// Split an already-resolved key into `(schema, bare_table)` using the NAME
    /// it was built from, instead of guessing at its first `.`.
    ///
    /// [`Self::split_schema_key`] is a display-surface heuristic and says so: it
    /// cuts at the first dot, which is wrong whenever a dot is part of an
    /// IDENTIFIER rather than a separator. `normalize_object_name` deliberately
    /// keeps such a spelling intact — a single quoted identifier is ONE part, so
    /// `CREATE TABLE "we.ird"` is a `public` table whose key is `we.ird`, and
    /// `"my.schema".t` is a table `t` in schema `my.schema`. Splitting either key
    /// on the first dot invents a different table.
    ///
    /// That is fine for `pg_class.relname`; it is NOT fine for `RENAME TO`,
    /// which builds the target key from the source's schema: `ALTER TABLE
    /// "we.ird" RENAME TO "we.ird2"` read the schema as `we` and produced the key
    /// `we.we.ird2` — a rename that reported success and left a table nobody
    /// could name.
    ///
    /// The exact decomposition is available here because the key is built as
    /// `<schema>.<identifier>` (or a bare `<identifier>` under `public`), where
    /// `<identifier>` is the normalised LAST part of the name: peel that known
    /// suffix off. Anything that does not have that shape — the `_hdb_*` schema
    /// dealias, which folds `_hdb_code.t` into the single key `_hdb_code_t` —
    /// falls back to the first-dot split, exactly as before.
    pub(crate) fn split_key_by_name(key: &str, name: &sqlparser::ast::ObjectName) -> (String, String) {
        let Some(last) = name.0.last() else {
            return Self::split_schema_key(key);
        };
        let ident = Self::normalize_ident(last);
        if key == ident {
            // Bare key: `public` (or a `public.`/`pg_catalog.` that collapsed).
            return ("public".to_string(), ident);
        }
        if let Some(prefix) = key.strip_suffix(&ident) {
            if let Some(schema) = prefix.strip_suffix('.') {
                if !schema.is_empty() {
                    return (schema.to_string(), ident);
                }
            }
        }
        Self::split_schema_key(key)
    }

    /// PostgreSQL's `NAMEDATALEN - 1`. A generated index name is truncated to
    /// this before the uniquifying suffix is appended, exactly as
    /// `ChooseRelationName` does, so a long table/column pair cannot produce a
    /// name PostgreSQL itself would have shortened.
    const MAX_GENERATED_INDEX_NAME_LEN: usize = 63;

    /// How many numeric variants (`…_idx1` … `…_idxN`) to try before giving up
    /// loudly. PostgreSQL loops unbounded; a bound here keeps a pathological
    /// catalog from spinning the planner, and exhausting it is reported as an
    /// error telling the user to name the index — never a silent fallback to a
    /// name that is already in use.
    const MAX_GENERATED_INDEX_NAME_ATTEMPTS: u32 = 10_000;

    /// GH#16 — the PostgreSQL-compatible name for an index the user did not
    /// name: `{table}_{col}_idx`, or `{table}_{col1}_{col2}_idx` for a
    /// multi-column index, uniquified with `1`, `2`, … when that base name is
    /// already taken (PostgreSQL's `ChooseRelationName`/`ChooseIndexName`).
    ///
    /// Called from the ONE `Statement::CreateIndex` planner arm, so every
    /// access method — ART/btree/hash, vector/HNSW, gin/gist — gets a name the
    /// same way, and the name is an ordinary `LogicalPlan::CreateIndex.name`
    /// from there on: registered, PERSISTED by `persist_index_definition`,
    /// WAL-logged, visible in `pg_indexes`, and droppable by `DROP INDEX`.
    ///
    /// The `_idx` suffix also keeps generated names out of `art_manager`'s
    /// constraint namespace (`{table}_pkey`, `{table}_{cols}_key`,
    /// `{table}_{cols}_fkey`), whose members `DROP INDEX` refuses to drop.
    /// That separation is not left to the suffix convention alone:
    /// [`Self::index_name_taken`] consults the live ART registry by name, so a
    /// candidate that somehow WAS a constraint index is skipped.
    fn generated_index_name(&self, table_key: &str, columns: &[sqlparser::ast::OrderByExpr]) -> Result<String> {
        // Index names are a FLAT namespace in this engine
        // (`normalize_nontable_name` collapses any qualifier), so the generated
        // name is built from the BARE table name even when the table lives in a
        // non-`public` schema: `b.t(x)` yields `t_x_idx`, and an unnamed index
        // on `a.t(x)` then uniquifies to `t_x_idx1` rather than colliding.
        let (_schema, bare_table) = Self::split_schema_key(table_key);
        let max_len = Self::MAX_GENERATED_INDEX_NAME_LEN;
        let attempts = Self::MAX_GENERATED_INDEX_NAME_ATTEMPTS;

        let mut stem = bare_table;
        for column in columns {
            stem.push('_');
            stem.push_str(&Self::index_name_column_label(&column.expr));
        }
        stem.push_str("_idx");
        let base = Self::truncate_identifier(&stem, max_len);

        if !self.index_name_taken(&base) {
            return Ok(base);
        }

        for attempt in 1..=attempts {
            let suffix = attempt.to_string();
            let head = Self::truncate_identifier(&base, max_len.saturating_sub(suffix.len()));
            let candidate = format!("{head}{suffix}");
            if !self.index_name_taken(&candidate) {
                return Ok(candidate);
            }
        }

        Err(Error::query_execution(format!(
            "Could not generate a unique name for the index on \"{table_key}\": \"{base}\" and \
             {attempts} numbered variants are all in use — name the index explicitly"
        )))
    }

    /// GH#34: the [`IndexOption::Expression`] record of a `CREATE INDEX` whose
    /// key contains an expression. Every key expression must be one this
    /// planner can translate (so a key it could never compute is refused at
    /// CREATE rather than recorded), and the columns it reads are collected
    /// for the executor to check against the table.
    ///
    /// [`IndexOption::Expression`]: crate::sql::logical_plan::IndexOption::Expression
    fn expression_index_option(
        &self,
        method: Option<&str>,
        columns: &[sqlparser::ast::OrderByExpr],
    ) -> Result<crate::sql::logical_plan::IndexOption> {
        use std::ops::ControlFlow;
        if crate::storage::index_family(method).is_none() {
            return Err(Error::query_execution(format!(
                "Unsupported index type '{}' for an expression index",
                method.unwrap_or("?")
            )));
        }
        let mut keys = Vec::with_capacity(columns.len());
        let mut referenced: Vec<String> = Vec::new();
        for col in columns {
            match &col.expr {
                Expr::Identifier(ident) => {
                    let name = Self::normalize_ident(ident);
                    // Spelled so the key text reads back as the same column.
                    keys.push(if ident.quote_style.is_some() {
                        ident.to_string()
                    } else {
                        name.clone()
                    });
                    if !referenced.contains(&name) {
                        referenced.push(name);
                    }
                }
                expr => {
                    self.expr_to_logical(expr)?;
                    let _ = sqlparser::ast::visit_expressions(expr, |e| {
                        let name = match e {
                            Expr::Identifier(ident) => Some(Self::normalize_ident(ident)),
                            Expr::CompoundIdentifier(parts) => parts.last().map(Self::normalize_ident),
                            _ => None,
                        };
                        if let Some(name) = name {
                            if !referenced.contains(&name) {
                                referenced.push(name);
                            }
                        }
                        ControlFlow::<()>::Continue(())
                    });
                    // PostgreSQL's own `pg_get_indexdef` spelling: a function
                    // call stands bare, anything else is parenthesised.
                    let mut shown = expr;
                    while let Expr::Nested(inner) = shown {
                        shown = inner;
                    }
                    keys.push(match shown {
                        Expr::Function(_) => shown.to_string(),
                        _ => format!("({shown})"),
                    });
                }
            }
        }
        Ok(crate::sql::logical_plan::IndexOption::Expression {
            method: method.unwrap_or("btree").to_string(),
            key: keys.join(", "),
            columns: referenced,
        })
    }

    /// The name component a single indexed column contributes to a generated
    /// index name. A plain (or qualified) column reference contributes the bare
    /// column name; anything else contributes PostgreSQL's `expr` placeholder.
    /// Only the LEADING column has to be a real column for the statement to be
    /// accepted, so this must not fail on the trailing ones.
    fn index_name_column_label(expr: &sqlparser::ast::Expr) -> String {
        match expr {
            sqlparser::ast::Expr::Identifier(ident) => Self::normalize_ident(ident),
            sqlparser::ast::Expr::CompoundIdentifier(parts) => parts
                .last()
                .map(Self::normalize_ident)
                .unwrap_or_else(|| "expr".to_string()),
            _ => "expr".to_string(),
        }
    }

    /// Truncate an identifier to at most `max_bytes`, never splitting a UTF-8
    /// character (a quoted identifier may be non-ASCII).
    fn truncate_identifier(name: &str, max_bytes: usize) -> String {
        if name.len() <= max_bytes {
            return name.to_string();
        }
        let mut end = max_bytes;
        while end > 0 && !name.is_char_boundary(end) {
            end -= 1;
        }
        name[..end].to_string()
    }

    /// Is `name` already claimed by something a generated index name must not
    /// collide with?
    ///
    /// All four sources are consulted because they are four different places an
    /// index name can live and no single one is authoritative:
    ///   * the persisted `meta:index:` definitions (what `DROP INDEX` and
    ///     `rebuild_all_indexes` dispatch on),
    ///   * the live ART registry — which also holds the CONSTRAINT indexes
    ///     (`{table}_pkey` / `_key` / `_fkey`) that have no persisted
    ///     definition and that `DROP INDEX` deliberately refuses to drop,
    ///   * the live vector/HNSW registry,
    ///   * table names, because PostgreSQL puts indexes and tables in the same
    ///     relation namespace.
    ///
    /// Without a catalog (the no-storage planner used by unit tests) nothing is
    /// claimed. That cannot silently clobber anything: `handle_create_index`
    /// independently refuses a duplicate name in every family.
    fn index_name_taken(&self, name: &str) -> bool {
        let Some(catalog) = self.catalog else {
            return false;
        };
        if catalog.index_definition_exists(name).unwrap_or(false) {
            return true;
        }
        let storage = catalog.storage();
        if storage.art_indexes().index_exists(name) {
            return true;
        }
        if storage.vector_indexes().index_exists(name) {
            return true;
        }
        catalog.table_exists(name).unwrap_or(false)
    }

    /// The stable namespace OID for a schema name — the single authoritative
    /// schema→oid map shared by the `pg_namespace` and `pg_class.relnamespace`
    /// catalog surfaces so a relation's `relnamespace` always matches its
    /// schema's `pg_namespace.oid`. Built-in namespaces use PostgreSQL's fixed
    /// OIDs (`pg_catalog`=11, `information_schema`=13183, `public`=2200); a user
    /// schema hashes to a deterministic OID above PG's FirstNormalObjectId
    /// (16384). The hash is derived from the name alone (`sql::dict::oid`, the
    /// same in every build and every process) so a schema keeps the
    /// SAME oid regardless of which OTHER schemas exist — unlike sequential
    /// assignment, which renumbers survivors when a schema is added or dropped.
    pub(crate) fn schema_name_to_oid(schema: &str) -> i32 {
        super::dict::oid::schema_oid(schema)
    }

    /// Resolve a table REFERENCE (read / DML / FK target / DROP) to its storage
    /// key, honoring the session `search_path`. Qualified names resolve exactly
    /// (`normalize_object_name` preserved the schema). A BARE name under a
    /// non-`public` current schema uses a two-probe: prefer `current_schema.t`
    /// when that key exists, else fall back to the bare `public` key `t`. With
    /// no current schema (the default) this is exactly `normalize_object_name`.
    pub(crate) fn resolve_table_ref(&self, name: &sqlparser::ast::ObjectName) -> String {
        let base = Self::normalize_object_name(name);
        // ONLY an unqualified reference participates in search_path resolution.
        // An EXPLICIT qualifier is exact — including `public.t` (which
        // `normalize_object_name` collapses to bare `t`): the user asked for
        // public, so it must NOT be re-scoped to the current schema. Detect the
        // explicit qualifier from the parsed part count, not the collapsed key.
        if name.0.len() >= 2 {
            // sprinter 1703dba8e82d: `pg_temp.t` is PostgreSQL's alias for "the
            // temp schema of the session asking", so it must resolve to THIS
            // backend's namespace rather than to a literal schema called
            // `pg_temp` that nothing ever creates. An explicit
            // `pg_temp_<n>.t` naming somebody else's namespace is left exactly
            // as written and is refused one layer down, by
            // `Catalog::get_table_schema` — one refusal site for every way of
            // spelling the key, rather than one per planner arm.
            if let Some(bare) = base.strip_prefix("pg_temp.") {
                return match super::temp_tables::current_temp_namespace() {
                    Some(namespace) => format!("{namespace}.{bare}"),
                    None => base,
                };
            }
            return base;
        }
        // sprinter 1703dba8e82d: `pg_temp` is implicitly FIRST in PostgreSQL's
        // search path, ahead of everything the user declared. So a bare name
        // resolves to THIS session's temp table when it has one — which is what
        // makes `CREATE TEMPORARY TABLE t` followed by `SELECT * FROM t` reach
        // the private table, and what makes that same statement in another
        // session find nothing and report 42P01.
        //
        // The probe is for the CALLING session's namespace only, so it can
        // never resolve onto somebody else's `pg_temp_*` key.
        //
        // Gated on `caller_holds_temp_tables()` rather than on the per-engine
        // hint, and that is a CORRECTNESS gate, not only a cheap one: it is the
        // same predicate `EmbeddedDatabase::current_schema_is_set` uses to
        // bypass the shared, SQL-text-keyed plan and result caches. A session
        // that resolved a bare name into its private namespace while still
        // writing the shared plan cache would publish that plan to every other
        // connection — this item's leak reached through the cache. One
        // predicate for both, so they cannot drift. A session that has never
        // created a temp table pays one relaxed atomic load and no probe.
        if !self.ignore_temp_tables && super::temp_tables::caller_holds_temp_tables() {
            if let Some(catalog) = self.catalog {
                if let Some(namespace) = super::temp_tables::current_temp_namespace() {
                    let private = format!("{namespace}.{base}");
                    if catalog.table_exists(&private).unwrap_or(false) {
                        return private;
                    }
                }
            }
        }
        // I-SP: with a multi-entry `search_path` threaded in, walk it IN ORDER
        // and return the first schema whose `<schema>.t` (bare `t` for `public`)
        // exists; fall back to the bare `public` key when none match. A session
        // with no override threads an empty path and takes the legacy branch
        // below (one probe), so the common case pays nothing new.
        if !self.search_path.is_empty() {
            if let Some(catalog) = self.catalog {
                for schema in &self.search_path {
                    if schema == "public" {
                        if catalog.table_exists(&base).unwrap_or(false) {
                            return base;
                        }
                    } else {
                        let qualified = format!("{schema}.{base}");
                        if catalog.table_exists(&qualified).unwrap_or(false) {
                            return qualified;
                        }
                    }
                }
            }
            if crate::sql::params::sql_dialect_name() == "mysql" && !self.search_path.iter().any(|s| s == "public") {
                if let Some(first_schema) = self.search_path.first() {
                    return format!("{first_schema}.{base}");
                }
            }
            return base;
        }
        // Legacy single-schema two-probe (unchanged): used when only
        // `current_schema` is threaded (e.g. the view-body / `creator_schema`
        // path, where a view resolves against its single defining schema).
        let Some(cs) = self.current_schema.as_deref() else {
            return base;
        };
        let qualified = format!("{cs}.{base}");
        if let Some(catalog) = self.catalog {
            if catalog.table_exists(&qualified).unwrap_or(false) {
                return qualified;
            }
        }
        base
    }

    /// Resolve a table CREATE target to its storage key. An explicit qualifier
    /// is exact; a BARE name under a non-`public` current schema targets
    /// `current_schema.t` eagerly (no probe — the table does not exist yet).
    pub(crate) fn resolve_table_create(&self, name: &sqlparser::ast::ObjectName) -> String {
        let base = Self::normalize_object_name(name);
        match self.current_schema.as_deref() {
            Some(cs) if name.0.len() < 2 => format!("{cs}.{base}"),
            _ => base,
        }
    }

    /// sprinter 1703dba8e82d: resolve the target of a CREATE, honouring the
    /// `TEMPORARY` modifier that used to be parsed and thrown away.
    ///
    /// `temporary` routes the table into THIS session's private `pg_temp_<pid>`
    /// namespace instead of the session `search_path`'s current schema — see
    /// [`crate::sql::temp_tables`] for why the namespace is the backend pid and
    /// what the lifetime rules are.
    ///
    /// Three refusals, each of which would otherwise be a silent hole:
    ///
    /// * `CREATE TEMPORARY TABLE s.t` — PostgreSQL rejects a temp relation
    ///   named into a non-temporary schema (`42P16`), because the qualifier and
    ///   the modifier ask for contradictory things. Accepting it and honouring
    ///   whichever one happened to win is how "accepted and ignored" defects
    ///   start.
    /// * `CREATE TABLE pg_temp_9.t` — a plain create reaching INTO another live
    ///   backend's private namespace. That is this item's leak re-opened from
    ///   the other direction, so it is refused as a reserved name.
    /// * `CREATE TEMPORARY TABLE t` with no session backend installed at all —
    ///   engine-internal evaluation with no connection to own the table.
    ///   Refused rather than quietly demoted to a permanent table, which is the
    ///   exact behaviour this item exists to remove.
    fn resolve_create_target(
        &self,
        name: &sqlparser::ast::ObjectName,
        temporary: bool,
        if_not_exists: bool,
    ) -> Result<String> {
        let qualified = name.0.len() >= 2;
        let base = Self::normalize_object_name(name);
        if temporary {
            // PostgreSQL accepts the explicit `pg_temp.t` spelling as a synonym
            // for "my temp schema"; anything else qualified is the 42P16 above.
            let bare = if qualified {
                let (schema, bare) = Self::split_key_by_name(&base, name);
                if schema != "pg_temp" && !super::temp_tables::is_temp_schema(&schema) {
                    return Err(Error::query_execution(super::temp_tables::TEMP_IN_NON_TEMP_SCHEMA));
                }
                bare
            } else {
                base
            };
            let Some(namespace) = super::temp_tables::current_temp_namespace() else {
                return Err(Error::query_execution(
                    "CREATE TEMPORARY TABLE requires a database session; \
                     this statement is running with no connection to own the table",
                ));
            };
            // Arm the per-session flag HERE, at PLAN time, not at the catalog
            // write. This is the one statement of a session's temp life for
            // which the ordering matters: the plan about to be returned names
            // THIS connection's private namespace, and the shared,
            // SQL-text-keyed plan cache must not be allowed to hand it to the
            // next connection that sends the same statement text. Arming before
            // the plan is returned is what lets
            // `EmbeddedDatabase::parameterized_plan_cached` re-read the gate
            // after planning and decline to admit. Arming only at
            // `Catalog::create_table` would be one step too late.
            super::temp_tables::note_temp_table_planned(self.catalog.map(|c| c.storage()));
            super::dict::reserved::refuse_reserved_name(&bare)?;
            return Ok(format!("{namespace}.{bare}"));
        }
        let key = self.resolve_table_create(name);
        // `CREATE TABLE IF NOT EXISTS` of a table an earlier release made under
        // a name that is reserved now is a no-op, as for any existing table.
        let exists_already = if_not_exists
            && self
                .catalog
                .is_some_and(|catalog| catalog.table_exists(&key).unwrap_or(false));
        if !exists_already {
            super::dict::reserved::refuse_reserved_name(&key)?;
        }
        if super::temp_tables::is_temp_key(&key) {
            return Err(Error::query_execution(
                super::temp_tables::reserved_temp_schema_message(&key),
            ));
        }
        Ok(key)
    }

    /// Compose the storage key for `bare` living in `schema`.
    ///
    /// `public` and `pg_catalog` are Nano's BARE key-space (both collapse in
    /// [`Self::normalize_object_name`] / `dealias_schema`), so a table in either
    /// is keyed by its bare name; every other schema is keyed `<schema>.<t>`.
    /// This is the exact inverse of [`Self::split_schema_key`].
    pub(crate) fn schema_qualified_key(schema: &str, bare: &str) -> String {
        if schema == "public" || schema == "pg_catalog" {
            bare.to_string()
        } else {
            format!("{schema}.{bare}")
        }
    }

    /// Resolve the TARGET storage key of `ALTER TABLE <source> RENAME TO <t>`.
    ///
    /// `source_key` is the ALREADY-RESOLVED source key (what `resolve_table_ref`
    /// returned for the ALTER's subject), so its schema is whichever schema the
    /// table actually lives in — which is NOT necessarily the session's
    /// `current_schema`.
    ///
    /// PostgreSQL's `RENAME TO` never changes a relation's schema — that is what
    /// `ALTER TABLE … SET SCHEMA` is for — and its grammar accepts only a BARE
    /// target name for exactly that reason. So:
    ///
    ///  * a BARE target keeps the SOURCE table's schema. Resolving it with
    ///    [`Self::resolve_table_create`] instead (which eagerly prefixes the
    ///    session's `current_schema` onto any bare name, because a CREATE target
    ///    does not exist yet) silently RELOCATED the table: with
    ///    `search_path = s` a `public` table renamed by a bare name landed on the
    ///    key `s.<new>`, disappearing from `public` — a schema move nobody asked
    ///    for, reported as a successful rename.
    ///  * a SCHEMA-QUALIFIED target naming a DIFFERENT schema is rejected. The
    ///    executor's rename (`Catalog::rename_table`) is a pure key move and
    ///    would happily perform the relocation, but silently accepting
    ///    `RENAME TO other.t` as a schema move is exactly the PostgreSQL
    ///    incompatibility above with the user's own quotes on it; PostgreSQL
    ///    refuses, and so do we, pointing at `SET SCHEMA`.
    ///  * a schema-qualified target naming the SAME schema is accepted and is
    ///    equivalent to the bare spelling (so `s.t → s.t2` works).
    ///
    /// Quoting/case handling is unchanged: the target identifier is normalised
    /// by [`Self::normalize_object_name`], so `"Account2"` keeps its case and
    /// loses its quotes, and an unquoted `Account2` lowercases.
    ///
    /// `source_name` is that same subject as PARSED. Both schema halves are
    /// recovered with [`Self::split_key_by_name`] rather than by cutting the
    /// joined key at its first `.`: a quoted identifier may CONTAIN a dot
    /// (`"we.ird"` is one `public` table, not `we`.`ird`), and reading its
    /// schema as `we` built the target key `we.we.ird2` — a successful-looking
    /// rename onto a name nothing could address afterwards.
    pub(crate) fn resolve_rename_target(
        source_key: &str,
        source_name: &sqlparser::ast::ObjectName,
        new_name: &sqlparser::ast::ObjectName,
    ) -> Result<String> {
        let (source_schema, _) = Self::split_key_by_name(source_key, source_name);
        // The key the target name would have ON ITS OWN: bare under
        // `public`/`pg_catalog`, `<schema>.<t>` under any other qualifier.
        let target_key = Self::normalize_object_name(new_name);

        if new_name.0.len() < 2 {
            // BARE target: keep the source table's schema. `target_key` is the
            // WHOLE normalised identifier — a quoted `"we.ird2"` included — and
            // is never re-split here.
            return Ok(Self::schema_qualified_key(&source_schema, &target_key));
        }

        let (target_schema, target_bare) = Self::split_key_by_name(&target_key, new_name);
        if target_schema != source_schema {
            return Err(Error::query_execution(format!(
                "cannot change schema with RENAME: relation \"{source_key}\" is in schema \"{source_schema}\", \
                 but the new name specifies schema \"{target_schema}\" \
                 (use ALTER TABLE ... SET SCHEMA to move a table between schemas)"
            )));
        }
        Ok(Self::schema_qualified_key(&source_schema, &target_bare))
    }

    /// Normalise a raw (possibly quoted / schema-qualified) dotted name string
    /// the SAME way [`Self::normalize_object_name`] normalises a parsed
    /// `ObjectName`, so names that arrive via a custom string pre-parse path
    /// (e.g. ALTER SEQUENCE) resolve identically to ones parsed by sqlparser.
    /// Splits on `.` outside double quotes; each unquoted part is lowercased,
    /// each quoted part keeps its case; then the `_hdb_*` dealias and
    /// `public.`/`pg_catalog.` collapse are applied.
    pub(crate) fn normalize_dotted_name(raw: &str) -> String {
        // Split on unquoted dots.
        let mut parts: Vec<String> = Vec::new();
        let mut cur = String::new();
        let mut in_quote = false;
        let mut quoted_part = false;
        for ch in raw.trim().chars() {
            match ch {
                '"' => {
                    in_quote = !in_quote;
                    quoted_part = true;
                }
                '.' if !in_quote => {
                    parts.push(Self::normalize_name_part(&cur, quoted_part));
                    cur.clear();
                    quoted_part = false;
                }
                _ => cur.push(ch),
            }
        }
        parts.push(Self::normalize_name_part(&cur, quoted_part));
        let joined = parts.join(".");

        if let Some(dealiased) = Self::dealias_schema(&joined) {
            return dealiased;
        }
        // NB: only `public.`/`pg_catalog.` collapse here — NOT every schema
        // qualifier. Unlike `normalize_object_name` (table/object names), this
        // string pre-parse path is ALSO used for `OWNED BY table.col`
        // references, where the dotted `table.col` structure is meaningful and
        // the caller splits it back into (table, col). Collapsing to the last
        // component would corrupt that (regression: alter_sequence
        // owned_by_table_col_and_none). The reported DROP/CREATE schema-scoping
        // bug only flows through `normalize_object_name`, which is fixed there.
        if let Some(rest) = joined.strip_prefix("public.") {
            return rest.to_string();
        }
        if let Some(rest) = joined.strip_prefix("pg_catalog.") {
            return rest.to_string();
        }
        joined
    }

    /// One component of a dotted name: quoted parts keep case (quotes already
    /// stripped by the splitter), unquoted parts are lowercased — matching
    /// [`Self::normalize_ident`].
    fn normalize_name_part(part: &str, was_quoted: bool) -> String {
        if was_quoted {
            part.to_string()
        } else {
            part.to_lowercase()
        }
    }

    /// Map dotted names of the form `_hdb_code.<table>` or
    /// `_hdb_graph.<table>` onto their canonical flat-prefix
    /// counterparts.  Returns `None` for everything else, so plain
    /// `public` table names go through unchanged.
    pub(crate) fn dealias_schema(name: &str) -> Option<String> {
        if let Some(rest) = name.strip_prefix("_hdb_code.") {
            return Some(format!("_hdb_code_{rest}"));
        }
        if let Some(rest) = name.strip_prefix("_hdb_graph.") {
            return Some(format!("_hdb_graph_{rest}"));
        }
        // KanttBan #22 (v3.31.0): treat `pg_catalog.<view>` and bare
        // `<view>` as equivalent for system-view lookup. The Phase 3
        // SystemViewRegistry keys on bare names; psql / drizzle-kit /
        // most ORMs schema-qualify catalog reads. Stripping the prefix
        // here funnels both forms to the same registry entry.
        if let Some(rest) = name.strip_prefix("pg_catalog.") {
            return Some(rest.to_string());
        }
        // `hdb.<view>` is the schema-qualified spelling of the dictionary view
        // `hdb_<view>`.
        // Only when `hdb_<view>` is a dictionary name: any other `hdb.<table>`
        // stays a table of a user schema called `hdb`.
        if let Some(rest) = name.strip_prefix("hdb.") {
            let canonical = format!("hdb_{rest}");
            if super::dict::is_dictionary_name(&canonical) {
                return Some(canonical);
            }
        }
        None
    }

    /// Convert a SQL statement to a logical plan, and check it against the
    /// role running the statement. A view body is not checked here: its scans
    /// are marked, and the statement that reads the view answers for them.
    pub fn statement_to_plan(&self, statement: Statement) -> Result<LogicalPlan> {
        let plan = self.statement_to_plan_unchecked(statement)?;
        if let (Some(catalog), true) = (self.catalog, self.view_expansion_stack.is_empty()) {
            crate::privileges::gate::check_plan(catalog.storage(), &plan)?;
        }
        Ok(plan)
    }

    /// [`Self::statement_to_plan`] without the privilege check: for a statement
    /// that is planned to learn its shape and is not run (the body of a view
    /// being created, which is checked each time the view is read).
    pub(crate) fn statement_to_plan_unchecked(&self, statement: Statement) -> Result<LogicalPlan> {
        if let Err(err) = super::ast_safety::validate_set_op_depth(
            &statement,
            super::ast_safety::MAX_UNBALANCED_SET_OP_DEPTH,
        ) {
            super::ast_safety::drop_statement_iterative(statement);
            return Err(err);
        }
        struct StatementNestingGuard<'a>(&'a Cell<usize>);
        impl Drop for StatementNestingGuard<'_> {
            fn drop(&mut self) {
                self.0.set(self.0.get().saturating_sub(1));
            }
        }
        let nesting = self.statement_nesting.get();
        if nesting == 0 {
            self.plan_join_ops.set(self.initial_plan_join_ops);
            self.plan_set_ops.set(self.initial_plan_set_ops);
        }
        self.statement_nesting.set(nesting.saturating_add(1));
        let _nesting_guard = StatementNestingGuard(&self.statement_nesting);
        self.statement_to_plan_unchecked_inner(statement)
    }

    fn statement_to_plan_unchecked_inner(&self, statement: Statement) -> Result<LogicalPlan> {
        match statement {
            Statement::Query(query) => self.top_level_query_to_plan(*query),
            Statement::Insert(mut insert) => {
                // Extract fields from Insert struct for v0.53 API
                let table_name = self.resolve_table_ref(&insert.table_name);
                let overriding = crate::serial_columns::overriding_of(insert.partitioned.as_deref());
                let columns = std::mem::take(&mut insert.columns);
                let mut source_guard = super::ast_safety::QueryDropGuard(insert.source.take());
                let insert_target: Vec<String> = Self::table_reference_names(&insert.table_name, &table_name);
                let returning = insert
                    .returning
                    .as_ref()
                    .map(|ret_items| self.convert_returning(ret_items, Some(insert_target.as_slice())))
                    .transpose()?;
                let on_clause = self.sqlite_conflict_clause(insert.or, &insert.on, &columns, &table_name)?;
                let on_conflict = {
                    let _scope = self.push_scope();
                    self.record_insert_target(&insert.table_name, insert.table_alias.as_ref(), &table_name);
                    self.convert_on_conflict(&on_clause, &table_name)?
                };
                let source_opt = source_guard.0.take();
                let planned = match source_opt {
                    Some(source) => self.insert_to_plan(table_name, columns, source, returning, on_conflict),
                    None => Ok(LogicalPlan::Insert {
                        table_name,
                        columns: if columns.is_empty() {
                            None
                        } else {
                            Some(columns.iter().map(Self::normalize_ident).collect())
                        },
                        // One row with zero user-provided values — the
                        // INSERT executor's default-fill covers the rest.
                        values: vec![vec![]],
                        returning,
                        on_conflict,
                    }),
                }?;
                // What the target's identity columns allow, then its generated
                // columns, computed.
                let planned = crate::serial_columns::finish_insert_plan(self.catalog, planned, overriding)?;
                crate::generated_columns::finish_insert_plan(self.catalog, planned)
            }
            Statement::CreateTable(mut create_table) => {
                let mut ct_query = super::ast_safety::QueryDropGuard(create_table.query.take());
                let name =
                    self.resolve_create_target(&create_table.name, create_table.temporary, create_table.if_not_exists)?;
                if let Some(query) = ct_query.0.take() {
                    return self.create_table_as_to_plan(
                        name,
                        &create_table.columns,
                        create_table.if_not_exists,
                        *query,
                    );
                }
                let columns = create_table.columns;
                let if_not_exists = create_table.if_not_exists;
                let constraints = create_table.constraints;
                let with_options = create_table.with_options;
                self.create_table_to_plan(name, columns, if_not_exists, constraints, with_options)
            }
            Statement::Drop {
                names,
                if_exists,
                object_type,
                cascade,
                ..
            } => {
                if names.is_empty() {
                    return Err(Error::query_execution("DROP requires a name"));
                }
                // `DROP SCHEMA [IF EXISTS] s1[, s2 …] [CASCADE|RESTRICT]` — the
                // schema name is NOT a `schema.table` key, so it keeps the bare
                // form (`normalize_object_name` on a single ident is identity).
                // RESTRICT (default, `cascade == false`) errors on a non-empty
                // schema; CASCADE drops every member table through the ordinary
                // DROP funnel. Member enumeration is a catalog prefix scan, so no
                // separate member records are needed. Executed by the DropSchema
                // arm.
                if matches!(object_type, sqlparser::ast::ObjectType::Schema) {
                    return Ok(LogicalPlan::DropSchema {
                        names: names.iter().map(Self::normalize_nontable_name).collect(),
                        if_exists,
                        cascade,
                    });
                }
                // Build one drop plan per object. `DROP TABLE a, b` (PostgreSQL's
                // comma list) yields a DropMulti executed sequentially. DROP TYPE
                // notes: removes the enum registration from the catalog; tables
                // that referenced the type keep their synthesized CHECK constraint
                // (we don't track back-pointers), which mirrors PG closely enough
                // for an embedded DB. A DROP TABLE target resolves through the
                // session `search_path` (bare → `cs.t` when it exists); other
                // object kinds keep the plain namespace-collapse.
                //
                // DATA-LOSS CLASS FIX (roadmap §2.1 / the DROP ROLE landmine).
                // This match used to end in `_ => LogicalPlan::DropTable { … }`,
                // so EVERY object kind without an explicit arm was executed as a
                // DROP TABLE against a relation with the same name. `DROP ROLE
                // analyst` destroyed a table called `analyst`; `DROP INDEX users`
                // destroyed the `users` TABLE; `DROP INDEX IF EXISTS x` dropped
                // table `x` and reported success. The catch-all is GONE on
                // purpose: this match is exhaustive over `sqlparser::ast::
                // ObjectType` (Table, View, Index, Schema, Database, Role,
                // Sequence, Stage, Type — sqlparser 0.53 `ast/mod.rs:5879`), so a
                // sqlparser upgrade that adds a variant is a COMPILE ERROR here
                // instead of a silent table deletion. DO NOT reintroduce a `_`
                // arm; add the variant explicitly, and if it is unimplemented
                // make it a loud error that names itself.
                let to_plan = |name: &sqlparser::ast::ObjectName| -> Result<LogicalPlan> {
                    Ok(match object_type {
                        sqlparser::ast::ObjectType::View => LogicalPlan::DropView {
                            name: Self::normalize_nontable_name(name),
                            if_exists,
                        },
                        sqlparser::ast::ObjectType::Table => {
                            let name = self.resolve_table_ref(name);
                            super::dict::reserved::refuse_engine_table_ddl(&name, "DROP TABLE")?;
                            if cascade {
                                LogicalPlan::DropTableCascade { name, if_exists }
                            } else {
                                LogicalPlan::DropTable { name, if_exists }
                            }
                        }
                        sqlparser::ast::ObjectType::Database => LogicalPlan::DropDatabase {
                            name: Self::normalize_nontable_name(name),
                            if_exists,
                        },
                        sqlparser::ast::ObjectType::Type => LogicalPlan::DropEnumType {
                            name: Self::normalize_nontable_name(name),
                            if_exists,
                        },
                        sqlparser::ast::ObjectType::Sequence => {
                            let name = Self::normalize_nontable_name(name);
                            // CASCADE: a SERIAL column that draws from it goes
                            // back to a plain one, which drops the sequence. In a
                            // list, whose drops run one by one, it is refused.
                            let column = self
                                .catalog
                                .filter(|_| cascade && names.len() == 1)
                                .and_then(|catalog| crate::serial_columns::serial_column_of(catalog, &name));
                            match column {
                                Some((table_name, column_name)) => LogicalPlan::AlterTableAlterColumn {
                                    table_name,
                                    column_name,
                                    action: super::logical_plan::AlterColumnAction::DropIdentity { if_exists: true },
                                },
                                None => LogicalPlan::DropSequence { name, if_exists },
                            }
                        }
                        // DATA-LOSS FIX. `DROP ROLE analyst` parses as
                        // `ObjectType::Role`, which used to fall through the
                        // now-deleted `_ =>` fallback and be executed as
                        // `DROP TABLE analyst` — silently destroying a table
                        // that happened to share the role's name, with no
                        // error. Roles are persisted (`meta:role:<name>`); the
                        // executor's `DropRole` arm removes the catalog record
                        // and can never reach a relation. This arm MUST stay
                        // ahead of any future fallback.
                        sqlparser::ast::ObjectType::Role => LogicalPlan::DropRole {
                            name: Self::normalize_nontable_name(name),
                            if_exists,
                        },
                        // DATA-LOSS FIX, same class as DROP ROLE. `DROP INDEX x`
                        // used to fall through the now-deleted `_ => DropTable`
                        // catch-all and destroy a TABLE named `x`. v4.20.0 made
                        // it a loud error; v4.21.0 makes it a real drop. It
                        // lands in `ddl::handle_drop_index`, which resolves the
                        // name in the `meta:index:` namespace ONLY and can never
                        // reach a relation. This arm MUST stay ahead of any
                        // future fallback.
                        //
                        // Note the deliberate reversal of the v4.20.0 rule that
                        // `IF EXISTS` did NOT silence the missing-index error.
                        // That was correct while nothing was ever dropped — a
                        // quiet "success" would have been a silent no-op. Now
                        // that a real drop exists, `IF EXISTS` means what
                        // PostgreSQL says it means: absent index → no-op
                        // success, and without it → 42704 undefined_object.
                        sqlparser::ast::ObjectType::Index => LogicalPlan::DropIndex {
                            name: Self::normalize_nontable_name(name),
                            if_exists,
                        },
                        // Snowflake-only object kind; there is no stage concept
                        // in HeliosDB. Never a relation.
                        sqlparser::ast::ObjectType::Stage => {
                            return Err(Error::query_execution(format!(
                                "DROP STAGE is not supported (stage '{}'); HeliosDB has no stage objects.",
                                Self::normalize_nontable_name(name)
                            )))
                        }
                        // Handled by the early return above; kept explicit so
                        // the match stays exhaustive without a catch-all.
                        sqlparser::ast::ObjectType::Schema => {
                            return Err(Error::internal(
                                "DROP SCHEMA must be planned by the DropSchema early return",
                            ))
                        }
                    })
                };

                if names.len() == 1 {
                    let only = names
                        .first()
                        .ok_or_else(|| Error::query_execution("DROP requires a name"))?;
                    to_plan(only)
                } else {
                    let mut drops = Vec::with_capacity(names.len());
                    for name in &names {
                        drops.push(to_plan(name)?);
                    }
                    Ok(LogicalPlan::DropMulti { drops })
                }
            }
            Statement::Truncate {
                table_names,
                only,
                identity,
                cascade,
                ..
            } => {
                if table_names.is_empty() {
                    return Err(Error::query_execution("TRUNCATE requires a table name"));
                }
                let mut resolved = Vec::with_capacity(table_names.len());
                for target in &table_names {
                    let table_name = self.resolve_table_ref(&target.name);
                    if only {
                        super::partition_plan::refuse_truncate_only(self.catalog.map(|c| c.storage()), &table_name)?;
                    }
                    resolved.push(table_name);
                }
                let restart_identity = matches!(identity, Some(sqlparser::ast::TruncateIdentityOption::Restart));
                let cascade_flag = matches!(cascade, Some(sqlparser::ast::TruncateCascadeOption::Cascade));
                if resolved.len() == 1 && !restart_identity && !cascade_flag {
                    let table_name = resolved
                        .into_iter()
                        .next()
                        .ok_or_else(|| Error::query_execution("TRUNCATE requires a table name"))?;
                    Ok(LogicalPlan::Truncate { table_name })
                } else {
                    Ok(LogicalPlan::TruncateTables {
                        table_names: resolved,
                        restart_identity,
                        cascade: cascade_flag,
                    })
                }
            }
            Statement::Update {
                table,
                assignments,
                from,
                selection,
                returning,
                // `UPDATE OR IGNORE` and its variants run as an `UPDATE`: a
                // conflict is an error, and then no row is changed.
                or: _,
            } => {
                super::clause_checks::update(&table, from.as_ref())?;
                // Extract RETURNING clause if present (GH#29: qualifiers must
                // name the target — alias, key or bare component).
                let update_target = self.dml_target_names(&table.relation);
                let returning_items = returning
                    .as_ref()
                    .map(|ret_items| self.convert_returning(ret_items, update_target.as_deref()))
                    .transpose()?;
                self.update_to_plan(table, assignments, selection, returning_items)
            }
            Statement::Delete(delete_stmt) => {
                // MySQL's `DELETE a, b FROM ...` names the tables to delete from
                // in `tables`; the MySQL wire runs it itself (it decides every
                // table's rows once, before any delete). Anywhere else it must
                // be refused: ignoring the list would delete from the wrong table.
                if !delete_stmt.tables.is_empty() {
                    return Err(Error::query_execution("Multi-table DELETE not supported"));
                }
                // Extract table from FromTable enum
                let table = match &delete_stmt.from {
                    sqlparser::ast::FromTable::WithFromKeyword(tables) => {
                        if tables.len() != 1 {
                            return Err(Error::query_execution("Multi-table DELETE not supported"));
                        }
                        tables
                            .first()
                            .ok_or_else(|| Error::query_execution("DELETE requires a table"))?
                            .clone()
                    }
                    sqlparser::ast::FromTable::WithoutKeyword(tables) => {
                        if tables.len() != 1 {
                            return Err(Error::query_execution("Multi-table DELETE not supported"));
                        }
                        tables
                            .first()
                            .ok_or_else(|| Error::query_execution("DELETE requires a table"))?
                            .clone()
                    }
                };
                super::clause_checks::delete(&delete_stmt, &table)?;
                // Extract RETURNING clause if present (GH#29: qualifiers must
                // name the target — alias, key or bare component).
                let delete_target = self.dml_target_names(&table.relation);
                let returning = delete_stmt
                    .returning
                    .as_ref()
                    .map(|ret_items| self.convert_returning(ret_items, delete_target.as_deref()))
                    .transpose()?;
                self.delete_to_plan(table, delete_stmt.selection.clone(), returning)
            }
            Statement::CreateIndex(create_index) => {
                // Extract table name (the index NAME below stays a plain
                // namespace-collapse; only the TARGET table is schema-resolved).
                let table = self.resolve_table_ref(&create_index.table_name);

                // Extract the key. A B-tree index may have several columns
                // (every one is indexed, see `index_form_plan`); vector indexes
                // (HNSW, IVF, …) are rejected when multi-column since the
                // algorithm can't span columns.
                if create_index.columns.is_empty() {
                    return Err(Error::query_execution("At least one column required for index"));
                }

                // Extract index type (USING clause) up-front so we can decide
                // whether multi-column is acceptable.
                let index_type = create_index.using.as_ref().map(|ident| ident.value.to_lowercase());
                let is_vector_index = matches!(
                    index_type.as_deref(),
                    Some("hnsw") | Some("ivfflat") | Some("ivf") | Some("vector")
                );

                if create_index.columns.len() > 1 && is_vector_index {
                    return Err(Error::query_execution(
                        "Multi-column vector indexes are not supported (HNSW/IVF require a single VECTOR column)",
                    ));
                }

                let first_col = create_index
                    .columns
                    .first()
                    .ok_or_else(|| Error::query_execution("At least one column required for index"))?;

                // GH#34: a key with an EXPRESSION in it —
                // `((payload->>'user_id'))`, `(lower(email))`,
                // `USING gin (to_tsvector('simple', body))` — used to fail
                // here with "Column name expected in CREATE INDEX", which
                // stopped mem0's pgvector store from initialising. It is now
                // accepted and recorded as an `expression` index: persisted,
                // replicated, listed and droppable, but with no backing
                // structure, so no plan reads through it and every answer
                // comes from the rows (see `IndexOption::Expression`).
                let has_expression = create_index
                    .columns
                    .iter()
                    .any(|col| !matches!(col.expr, Expr::Identifier(_)));
                let expression = if has_expression {
                    if is_vector_index {
                        return Err(Error::query_execution(
                            "Vector indexes (HNSW/IVF) require a VECTOR column, not an expression",
                        ));
                    }
                    Some(self.expression_index_option(index_type.as_deref(), &create_index.columns)?)
                } else {
                    None
                };
                let column = match (&first_col.expr, &expression) {
                    (Expr::Identifier(ident), _) => Self::normalize_ident(ident),
                    (_, Some(crate::sql::logical_plan::IndexOption::Expression { key, .. })) => key.clone(),
                    _ => return Err(Error::query_execution("Column name expected in CREATE INDEX")),
                };

                // GH#16: the index name is OPTIONAL in PostgreSQL — `CREATE
                // INDEX ON items USING hnsw (embedding vector_cosine_ops)` is
                // pgvector's README spelling and the first statement a vector
                // -store onboarding runs. This used to be a hard
                // "Index name is required" error.
                //
                // Generated here, ONCE, for every access method: the name lands
                // in `LogicalPlan::CreateIndex.name` and is therefore the SAME
                // string the ART branch, the vector/HNSW branch and the
                // gin/gist DDL-only branch of `executor::ddl::handle_create_index`
                // register AND persist (`persist_index_definition`) — so a
                // generated name is droppable by `DROP INDEX` exactly like an
                // explicit one, and survives a restart through
                // `Catalog::rebuild_all_indexes`. Both executor families
                // (`db.execute()` and `db.execute_params()` / the PG extended
                // protocol) reach this one planner arm.
                let index_name = match create_index.name.as_ref() {
                    // Explicit name (non-table object → plain collapse).
                    Some(name) => Self::normalize_nontable_name(name),
                    None => {
                        // PostgreSQL refuses this combination outright
                        // ("IF NOT EXISTS requires that you name the index"):
                        // the clause asks "is the index called X already
                        // there?", and with no X there is nothing to ask about
                        // — a generated name is unique BY CONSTRUCTION, so
                        // IF NOT EXISTS could never suppress anything and would
                        // be a silently-ignored clause. Say so instead.
                        //
                        // Defence in depth: sqlparser 0.53's
                        // `parse_create_index` already requires a name once it
                        // has consumed IF NOT EXISTS, so this normally fails at
                        // parse time. This arm keeps the answer correct (and
                        // correctly worded) if that ever changes.
                        if create_index.if_not_exists {
                            return Err(Error::query_execution("IF NOT EXISTS requires that you name the index"));
                        }
                        self.generated_index_name(&table, &create_index.columns)?
                    }
                };

                // Parse WITH options from SQL
                let mut options = self.parse_index_options(&create_index.with)?;

                // `CREATE UNIQUE INDEX` — the flag sqlparser has always parsed
                // and this planner used to DISCARD, so the statement Prisma
                // emits for every `@unique` built an ordinary secondary index
                // and enforced nothing. Carried as an `IndexOption` because the
                // option list is what `persist_index_definition` stores and what
                // `WalOperation::CreateIndex` replicates, so the constraint
                // survives a restart and reaches a standby (see
                // `IndexOption::Unique`).
                if create_index.unique {
                    // Only the ART family can enforce uniqueness: an HNSW /
                    // gin / gist index has no unique key space at all, so
                    // accepting the modifier there would report a constraint
                    // that nothing checks. Fail closed and say why.
                    if is_vector_index || matches!(index_type.as_deref(), Some("gin") | Some("gist")) {
                        return Err(Error::query_execution(format!(
                            "CREATE UNIQUE INDEX is not supported for USING {} indexes",
                            index_type.as_deref().unwrap_or("?")
                        )));
                    }
                    // A UNIQUE index constrains the WHOLE key, so — unlike an
                    // ordinary composite index, which is allowed to index only
                    // its leading column — every column must be carried through.
                    // Indexing just the leading one would enforce a NARROWER
                    // rule than the user asked for and reject rows PostgreSQL
                    // accepts. `CREATE UNIQUE INDEX … ("repo","login","periodStart")`
                    // is the shape Prisma emits for a composite `@@unique`.
                    // A UNIQUE index over an expression keeps its key in the
                    // `Expression` option; the column list is for plain columns.
                    let mut unique_columns = Vec::with_capacity(create_index.columns.len());
                    for col in &create_index.columns {
                        match &col.expr {
                            Expr::Identifier(ident) => unique_columns.push(Self::normalize_ident(ident)),
                            _ => {
                                unique_columns.clear();
                                break;
                            }
                        }
                    }
                    options.push(crate::sql::logical_plan::IndexOption::Unique(true));
                    if unique_columns.len() > 1 {
                        options.push(crate::sql::logical_plan::IndexOption::UniqueColumns(unique_columns));
                    }
                }

                // Multi-column keys and the WHERE predicate of a partial index.
                crate::sql::index_form_plan::add_form_options(
                    self,
                    &create_index,
                    index_type.as_deref(),
                    expression.is_some(),
                    &mut options,
                )?;
                let index_type = if let Some(expression) = expression {
                    options.push(expression);
                    Some("expression".to_string())
                } else {
                    index_type
                };

                Ok(LogicalPlan::CreateIndex {
                    name: index_name,
                    table_name: table,
                    column_name: column,
                    index_type,
                    options,
                    if_not_exists: create_index.if_not_exists,
                })
            }
            Statement::AlterTable { name, operations, .. } => {
                self.alter_table_to_plan(self.resolve_table_ref(&name), &name, operations)
            }
            Statement::CreateTrigger {
                or_replace,
                is_constraint,
                name,
                period,
                events,
                table_name,
                referenced_table_name,
                referencing,
                trigger_object,
                include_each,
                condition,
                exec_body,
                characteristics,
            } => self.create_trigger_to_plan(
                or_replace,
                is_constraint,
                name,
                period,
                events,
                table_name,
                referenced_table_name,
                referencing,
                trigger_object,
                include_each,
                condition,
                exec_body,
                characteristics,
            ),
            Statement::DropTrigger {
                if_exists,
                trigger_name,
                table_name,
                option,
            } => self.drop_trigger_to_plan(if_exists, trigger_name, table_name, option),
            Statement::CreateView {
                name,
                query,
                materialized,
                or_replace,
                if_not_exists,
                options,
                ..
            } => {
                // A view cannot take a name the system dictionary keeps (42939).
                if let Err(err) = super::dict::reserved::refuse_reserved_name(&Self::normalize_nontable_name(&name)) {
                    super::ast_safety::drop_query_iterative(*query);
                    return Err(err);
                }
                // Check if this is a materialized view
                if materialized {
                    // Convert the query to a logical plan
                    let query_plan = self.query_to_plan(*query)?;

                    // Extract WITH options as string for parsing
                    let options_str = match options {
                        sqlparser::ast::CreateTableOptions::None => None,
                        sqlparser::ast::CreateTableOptions::With(opts)
                        | sqlparser::ast::CreateTableOptions::Options(opts) => {
                            if opts.is_empty() {
                                None
                            } else {
                                Some(
                                    opts.iter()
                                        .filter_map(|opt| {
                                            // SqlOption is an enum - extract key=value from KeyValue variant
                                            match opt {
                                                sqlparser::ast::SqlOption::KeyValue { key, value } => {
                                                    Some(format!("{}={}", key, value))
                                                }
                                                _ => None, // Skip non-key-value options
                                            }
                                        })
                                        .collect::<Vec<_>>()
                                        .join(", "),
                                )
                            }
                        }
                    };

                    MaterializedViewParser::parse_create_mv(
                        name.to_string(),
                        query_plan,
                        options_str.as_deref(),
                        if_not_exists,
                    )
                } else {
                    // Regular (non-materialized) view
                    // Store the query SQL for expansion at query time. A view is
                    // a non-table object, so its NAME collapses to the bare key
                    // (matching `DropView`, which uses `normalize_nontable_name`)
                    // — views stay FLAT on BOTH create and reference so a bare or
                    // schema-qualified read resolves to the same stored view.
                    let query_sql = super::ast_safety::format_query_iterative(&query);
                    super::ast_safety::drop_query_iterative(*query);
                    // 5.0: `WITH (security_invoker = …)`.
                    let security_invoker = crate::rls::view::security_invoker_option(&options)?;

                    Ok(LogicalPlan::CreateView {
                        name: Self::normalize_nontable_name(&name),
                        query_sql,
                        if_not_exists,
                        or_replace,
                        // Capture the CREATING session's schema so the body binds
                        // to it at CREATE — a later reader under a different
                        // `search_path` must see the SAME rows (PG binds at
                        // CREATE). `None` = created under `public`.
                        creator_schema: self.current_schema.clone(),
                        security_invoker,
                    })
                }
            }
            Statement::Explain {
                analyze,
                verbose,
                statement,
                format,
                options: utility_options,
                ..
            } => {
                // Convert the inner statement to a logical plan
                let inner_plan = self.statement_to_plan(*statement)?;

                // Parse EXPLAIN options into unified ExplainOptions struct
                let options = self.parse_explain_options(analyze, verbose, format, utility_options)?;

                Ok(LogicalPlan::Explain {
                    input: Box::new(inner_plan),
                    options,
                })
            }
            // Transaction control statements
            Statement::StartTransaction { .. } => Ok(LogicalPlan::StartTransaction),
            Statement::Commit { .. } => Ok(LogicalPlan::Commit),
            Statement::Rollback { savepoint, .. } => {
                if let Some(sp) = savepoint {
                    Ok(LogicalPlan::RollbackToSavepoint { name: sp.value.clone() })
                } else {
                    Ok(LogicalPlan::Rollback)
                }
            }
            // GH#40: PostgreSQL's asynchronous notifications. Channel names
            // fold to lower case unless quoted, as every identifier does.
            Statement::LISTEN { channel } => Ok(LogicalPlan::Notification(crate::notify::NotifyCommand::Listen(
                Self::normalize_ident(&channel),
            ))),
            Statement::UNLISTEN { channel } => {
                let all = channel.quote_style.is_none() && channel.value == "*";
                Ok(LogicalPlan::Notification(crate::notify::NotifyCommand::Unlisten(
                    (!all).then(|| Self::normalize_ident(&channel)),
                )))
            }
            Statement::NOTIFY { channel, payload } => {
                Ok(LogicalPlan::Notification(crate::notify::NotifyCommand::Notify {
                    channel: Self::normalize_ident(&channel),
                    payload,
                }))
            }
            Statement::Savepoint { name } => Ok(LogicalPlan::Savepoint {
                name: name.value.clone(),
            }),
            Statement::ReleaseSavepoint { name } => Ok(LogicalPlan::ReleaseSavepoint {
                name: name.value.clone(),
            }),
            // Prepared statements
            Statement::Prepare {
                name,
                data_types,
                statement,
                ..
            } => {
                let param_types: Vec<DataType> = data_types
                    .iter()
                    .filter_map(|dt| self.sql_data_type_to_data_type(dt).ok())
                    .collect();
                let source_sql = super::ast_safety::format_statement_iterative(&statement);
                let inner_plan = self.statement_to_plan(*statement)?;
                Ok(LogicalPlan::Prepare {
                    name: name.to_string(),
                    param_types,
                    statement: Box::new(inner_plan),
                    source_sql,
                })
            }
            Statement::Execute { name, parameters, .. } => {
                let name_str = name.to_string();
                if let Some(decoded) = super::pg_frontend::stmt::decode_marker_statement(&name_str, &parameters) {
                    let pg_plan = decoded.map_err(Error::sql_parse)?;
                    return self.plan_pg_utility_ddl(pg_plan);
                }
                let params: Result<Vec<LogicalExpr>> = parameters.iter().map(|e| self.expr_to_logical(e)).collect();
                Ok(LogicalPlan::Execute {
                    name: name_str,
                    parameters: params?,
                })
            }
            Statement::Deallocate { name, .. } => {
                let name_str = name.to_string();
                let stmt_name = if name_str.to_uppercase() == "ALL" {
                    None
                } else {
                    Some(name_str)
                };
                Ok(LogicalPlan::Deallocate { name: stmt_name })
            }
            // CREATE EXTENSION <name> — phase 2 of the code-graph
            // track. Dispatches to extension-specific installers at
            // execution time; unknown names error cleanly unless
            // IF NOT EXISTS is set.
            Statement::CreateExtension {
                name, if_not_exists, ..
            } => Ok(LogicalPlan::CreateExtension {
                name: name.value.to_ascii_lowercase(),
                if_not_exists,
            }),
            // Procedural statements
            Statement::CreateFunction(cf) => {
                if let Some(ref raw_sql) = self.original_sql {
                    if let Some(plan) = super::procedural::routine_ddl::try_plan_create_routine(raw_sql)? {
                        return Ok(plan);
                    }
                }
                self.create_function_to_plan(cf)
            }
            Statement::CreateProcedure {
                or_alter,
                name,
                params,
                body,
            } => {
                if let Some(ref raw_sql) = self.original_sql {
                    if let Some(plan) = super::procedural::routine_ddl::try_plan_create_routine(raw_sql)? {
                        return Ok(plan);
                    }
                }
                // ProcedureParam has fields: name: Ident, data_type: DataType (no mode field)
                let param_list = params
                    .unwrap_or_default()
                    .into_iter()
                    .map(|p| {
                        FunctionParam {
                            name: p.name.value.clone(),
                            data_type: self.sql_data_type_to_data_type(&p.data_type).unwrap_or(DataType::Text),
                            mode: ParamMode::In, // ProcedureParam doesn't have mode field
                            default: None,
                        }
                    })
                    .collect();
                let body_str = body.iter().map(|s| format!("{}", s)).collect::<Vec<_>>().join("\n");
                Ok(LogicalPlan::CreateProcedure {
                    name: name.to_string(),
                    or_replace: or_alter, // Map or_alter to or_replace
                    params: param_list,
                    body: body_str,
                    language: "sql".to_string(), // Default to SQL
                })
            }
            Statement::DropFunction {
                if_exists, func_desc, ..
            } => {
                if let Some(fd) = func_desc.first() {
                    Ok(LogicalPlan::DropFunction {
                        name: fd.name.to_string(),
                        if_exists,
                    })
                } else {
                    Err(Error::query_execution("DROP FUNCTION requires a name"))
                }
            }
            Statement::DropProcedure {
                if_exists, proc_desc, ..
            } => {
                if let Some(pd) = proc_desc.first() {
                    Ok(LogicalPlan::DropProcedure {
                        name: pd.name.to_string(),
                        if_exists,
                    })
                } else {
                    Err(Error::query_execution("DROP PROCEDURE requires a name"))
                }
            }
            Statement::Call(call) => {
                let proc_name = call.name.to_string();
                let args: Result<Vec<_>> = match call.args {
                    sqlparser::ast::FunctionArguments::None => Ok(vec![]),
                    sqlparser::ast::FunctionArguments::Subquery(_) => {
                        Err(Error::query_execution("CALL with subquery not supported"))
                    }
                    sqlparser::ast::FunctionArguments::List(arg_list) => {
                        let has_named = arg_list
                            .args
                            .iter()
                            .any(|a| !matches!(a, sqlparser::ast::FunctionArg::Unnamed(_)));
                        if let Some((stored_proc, _)) = super::procedural::srf::lookup_user_procedure(&proc_name) {
                            if has_named
                                || stored_proc
                                    .params
                                    .last()
                                    .is_some_and(|p| matches!(p.data_type, DataType::Array(_)))
                            {
                                super::procedural::srf::resolve_routine_call_args(
                                    &proc_name,
                                    &stored_proc.params,
                                    &arg_list.args,
                                    |e| self.expr_to_logical(e),
                                )
                            } else {
                                arg_list
                                    .args
                                    .into_iter()
                                    .map(|arg| match arg {
                                        sqlparser::ast::FunctionArg::Unnamed(
                                            sqlparser::ast::FunctionArgExpr::Expr(e),
                                        ) => self.expr_to_logical(&e),
                                        _ => Err(Error::query_execution("Unsupported CALL argument")),
                                    })
                                    .collect()
                            }
                        } else {
                            arg_list
                                .args
                                .into_iter()
                                .map(|arg| match arg {
                                    sqlparser::ast::FunctionArg::Unnamed(fe) => match fe {
                                        sqlparser::ast::FunctionArgExpr::Expr(e) => self.expr_to_logical(&e),
                                        _ => Err(Error::query_execution("Unsupported CALL argument")),
                                    },
                                    _ => Err(Error::query_execution("Named CALL arguments not supported")),
                                })
                                .collect()
                        }
                    }
                };
                Ok(LogicalPlan::Call {
                    name: proc_name,
                    args: args?,
                })
            }
            // `CREATE SEQUENCE name [IF NOT EXISTS]` — minimal
            // implementation that registers a named counter in the
            // process-wide in-memory sequence store. `nextval`,
            // `currval`, `setval` read/write the same store. No ORM
            // ownership relationship to columns yet — this is scoped to
            // unblock Prisma / Drizzle migrations that emit sequence DDL.
            Statement::CreateSequence {
                name,
                if_not_exists,
                data_type,
                sequence_options,
                owned_by,
                temporary: _,
            } => {
                let seq_name = Self::normalize_nontable_name(&name);
                let opts = Self::extract_sequence_options(&sequence_options);
                let data_type = data_type.as_ref().map(Self::sequence_type_name);
                // MINVALUE: Some(Some(n)) = explicit n; Some(None) = NO MINVALUE.
                let (min_value, no_minvalue) = match opts.min {
                    Some(Some(n)) => (Some(n), false),
                    Some(None) => (None, true),
                    None => (None, false),
                };
                let (max_value, no_maxvalue) = match opts.max {
                    Some(Some(n)) => (Some(n), false),
                    Some(None) => (None, true),
                    None => (None, false),
                };
                let owned_by = owned_by.as_ref().and_then(Self::sequence_owned_by);
                Ok(LogicalPlan::CreateSequence {
                    name: seq_name,
                    if_not_exists,
                    data_type,
                    start_value: opts.start,
                    increment_by: opts.increment,
                    min_value,
                    no_minvalue,
                    max_value,
                    no_maxvalue,
                    cache: opts.cache,
                    cycle: opts.cycle,
                    owned_by,
                })
            }
            // `CREATE DATABASE name [IF NOT EXISTS]` — Bug 1 from the
            // dashboard-migration triage. Wraps the existing
            // `TenantManager::register_tenant_with_plan` API as a
            // metadata-only DDL. The reserved-name and duplicate
            // semantics live in the executor.
            Statement::CreateDatabase {
                db_name, if_not_exists, ..
            } => {
                let name = Self::normalize_nontable_name(&db_name);
                Ok(LogicalPlan::CreateDatabase { name, if_not_exists })
            }
            // CREATE SCHEMA [IF NOT EXISTS] <name>. HeliosDB uses a single flat
            // namespace (schema.table resolves as a composite table name), so
            // this is accepted as a namespace no-op rather than erroring. See
            // the Token Dashboard outstanding item #5.
            Statement::CreateSchema {
                schema_name,
                if_not_exists,
            } => {
                use sqlparser::ast::SchemaName;
                let name = match schema_name {
                    SchemaName::Simple(object_name) => Self::normalize_nontable_name(&object_name),
                    SchemaName::NamedAuthorization(object_name, _) => Self::normalize_nontable_name(&object_name),
                    SchemaName::UnnamedAuthorization(ident) => Self::normalize_ident(&ident),
                };
                Ok(LogicalPlan::CreateSchema { name, if_not_exists })
            }
            // `SHOW BRANCHES` parses as a generic SHOW variable. Map it to the
            // branch-listing plan here so it works through every query entry
            // point — the textual pre-detect only covers some of them, so
            // `db.query("SHOW BRANCHES")` previously errored "Statement not
            // yet supported". Token Dashboard #4.
            Statement::ShowVariable { variable } => {
                let name = variable
                    .iter()
                    .map(|ident| ident.value.to_uppercase())
                    .collect::<Vec<_>>()
                    .join(" ");
                if name == "BRANCHES" || name == "DATABASE BRANCHES" {
                    Ok(LogicalPlan::ShowBranches)
                } else {
                    Err(Error::query_execution(format!("SHOW {name} is not supported")))
                }
            }
            // KanttBan #20 (v3.31.0): `CREATE TYPE <name> AS ENUM (…)`.
            // drizzle wraps this in an idempotent DO block — `DO $$
            // BEGIN CREATE TYPE foo AS ENUM ('a','b'); EXCEPTION WHEN
            // duplicate_object THEN null; END $$;` — so we don't need
            // IF NOT EXISTS at the syntax level. Composite / range /
            // domain representations error here; only enums are
            // implemented in this slice.
            Statement::CreateType { name, representation } => {
                let normalised = Self::normalize_nontable_name(&name);
                use sqlparser::ast::UserDefinedTypeRepresentation;
                match representation {
                    UserDefinedTypeRepresentation::Enum { labels } => {
                        let labels: Vec<String> = labels.into_iter().map(|ident| ident.value).collect();
                        Ok(LogicalPlan::CreateEnumType {
                            name: normalised,
                            labels,
                        })
                    }
                    UserDefinedTypeRepresentation::Composite { attributes } => {
                        let fields = attributes
                            .into_iter()
                            .map(|attr| super::pg_frontend::stmt::PgCompositeFieldSpec {
                                name: Self::normalize_ident(&attr.name),
                                type_sql: attr.data_type.to_string(),
                                collation: attr.collation.map(|c| Self::normalize_nontable_name(&c)),
                            })
                            .collect();
                        Ok(LogicalPlan::PgUtilityDdl(
                            super::pg_frontend::stmt::PgUtilityDdlPlan::CreateType {
                                name: normalised,
                                spec: super::pg_frontend::stmt::PgTypeCreateSpec::Composite { fields },
                            },
                        ))
                    }
                }
            }
            // `CREATE ROLE <name> [WITH] <options…>`. Also the destination of
            // the parser's `CREATE USER` → `CREATE ROLE … LOGIN` rewrite
            // (sqlparser 0.53 has no CREATE USER grammar at all).
            //
            // *** THE RESULTING CATALOG RECORD ENFORCES NOTHING. *** The
            // attribute bits are persisted so `pg_roles` / `pg_authid` report
            // what was asked for instead of two fabricated superusers; no code
            // path reads them to authorise a statement.
            Statement::CreateRole {
                names,
                if_not_exists,
                login,
                inherit,
                bypassrls,
                password,
                superuser,
                create_db,
                create_role,
                replication,
                connection_limit,
                valid_until,
                in_role,
                in_group,
                role,
                user,
                admin,
                authorization_owner,
            } => {
                // PostgreSQL's CREATE ROLE takes exactly one name; sqlparser
                // models it as a Vec. Reject >1 loudly rather than silently
                // creating only the first.
                if names.len() != 1 {
                    return Err(Error::query_execution(
                        "CREATE ROLE supports exactly one role name per statement",
                    ));
                }
                if !in_role.is_empty() || !in_group.is_empty() || !role.is_empty() || !user.is_empty() {
                    return Err(Error::query_execution(
                        "CREATE ROLE … IN ROLE / IN GROUP / ROLE / USER membership is not supported yet \
                         (HeliosDB has no role membership graph); create the roles separately",
                    ));
                }
                if !admin.is_empty() {
                    return Err(Error::query_execution(
                        "CREATE ROLE … ADMIN is not supported yet (HeliosDB has no role membership graph)",
                    ));
                }
                if authorization_owner.is_some() {
                    return Err(Error::query_execution(
                        "CREATE ROLE … AUTHORIZATION is a SQL Server form and is not supported",
                    ));
                }
                let name = Self::normalize_nontable_name(
                    names
                        .first()
                        .ok_or_else(|| Error::query_execution("CREATE ROLE requires a role name"))?,
                );
                Ok(LogicalPlan::CreateRole {
                    name,
                    if_not_exists,
                    // PostgreSQL defaults: NOLOGIN, INHERIT, everything else off.
                    login: login.unwrap_or(false),
                    superuser: superuser.unwrap_or(false),
                    createdb: create_db.unwrap_or(false),
                    createrole: create_role.unwrap_or(false),
                    inherit: inherit.unwrap_or(true),
                    replication: replication.unwrap_or(false),
                    bypassrls: bypassrls.unwrap_or(false),
                    conn_limit: connection_limit
                        .as_ref()
                        .map(|expr| Self::role_int_option(expr, "CONNECTION LIMIT"))
                        .transpose()?,
                    valid_until: valid_until
                        .as_ref()
                        .map(|expr| Self::role_text_option(expr, "VALID UNTIL"))
                        .transpose()?,
                    password: Self::role_password_option(password.as_ref())?,
                })
            }
            // `ALTER ROLE <name> WITH <options…>`. RENAME TO / SET / RESET /
            // ADD MEMBER / DROP MEMBER error loudly — they are NOT silently
            // dropped, because an accepted-and-ignored ALTER is exactly the
            // misrepresentation this slice removes.
            Statement::AlterRole { name, operation } => {
                use sqlparser::ast::{AlterRoleOperation, RoleOption};
                let role_name = Self::normalize_ident(&name);
                let options = match operation {
                    AlterRoleOperation::WithOptions { options } => options,
                    AlterRoleOperation::RenameRole { .. } => {
                        return Err(Error::query_execution("ALTER ROLE … RENAME TO is not supported yet"));
                    }
                    AlterRoleOperation::Set { .. } | AlterRoleOperation::Reset { .. } => {
                        return Err(Error::query_execution(
                            "ALTER ROLE … SET/RESET of configuration parameters is not supported \
                             (HeliosDB has no per-role GUC store)",
                        ));
                    }
                    AlterRoleOperation::AddMember { .. } | AlterRoleOperation::DropMember { .. } => {
                        return Err(Error::query_execution(
                            "ALTER ROLE … ADD/DROP MEMBER is not supported yet \
                             (HeliosDB has no role membership graph)",
                        ));
                    }
                };
                if options.is_empty() {
                    return Err(Error::query_execution(
                        "ALTER ROLE requires at least one option (e.g. ALTER ROLE r WITH LOGIN)",
                    ));
                }
                let mut set_login = None;
                let mut set_superuser = None;
                let mut set_createdb = None;
                let mut set_createrole = None;
                let mut set_inherit = None;
                let mut set_replication = None;
                let mut set_bypassrls = None;
                let mut set_conn_limit = None;
                let mut set_valid_until = None;
                let mut set_password = None;
                for option in &options {
                    match option {
                        RoleOption::Login(v) => set_login = Some(*v),
                        RoleOption::SuperUser(v) => set_superuser = Some(*v),
                        RoleOption::CreateDB(v) => set_createdb = Some(*v),
                        RoleOption::CreateRole(v) => set_createrole = Some(*v),
                        RoleOption::Inherit(v) => set_inherit = Some(*v),
                        RoleOption::Replication(v) => set_replication = Some(*v),
                        RoleOption::BypassRLS(v) => set_bypassrls = Some(*v),
                        RoleOption::ConnectionLimit(expr) => {
                            set_conn_limit = Some(Some(Self::role_int_option(expr, "CONNECTION LIMIT")?));
                        }
                        RoleOption::ValidUntil(expr) => {
                            set_valid_until = Some(Some(Self::role_text_option(expr, "VALID UNTIL")?));
                        }
                        RoleOption::Password(password) => {
                            set_password = Some(Self::role_password_option(Some(password))?);
                        }
                    }
                }
                Ok(LogicalPlan::AlterRole {
                    name: role_name,
                    set_login,
                    set_superuser,
                    set_createdb,
                    set_createrole,
                    set_inherit,
                    set_replication,
                    set_bypassrls,
                    set_conn_limit,
                    set_valid_until,
                    set_password,
                })
            }
            // `GRANT privileges ON objects TO grantees` /
            // `REVOKE privileges ON objects FROM grantees`.
            //
            // These used to map to `LogicalPlan::Noop` — parsed, executed as a
            // no-op, and reported to the client as success. A client could not
            // tell a stored grant from a discarded one, which is a
            // security-relevant misrepresentation, not merely a missing
            // feature. They now build real plans that PERSIST an ACL record.
            //
            // *** STILL NOT ENFORCEMENT. *** Nothing reads those records at any
            // DML choke point; a GRANT confers no access and a REVOKE removes
            // none. What changed is that introspection
            // (`information_schema.table_privileges`, `role_table_grants`,
            // MySQL `SHOW GRANTS`) now reports the truth about what was asked
            // for. Enforcement is a named ROADMAP_V5 follow-up.
            Statement::Grant {
                privileges,
                objects,
                grantees,
                with_grant_option,
                ..
            } => {
                let (object_type, objects) = self.grant_objects_to_names(&objects)?;
                let (privileges, all_privileges) = Self::grant_privileges_to_names(&privileges, &object_type)?;
                Ok(LogicalPlan::GrantPrivileges {
                    privileges,
                    all_privileges,
                    object_type,
                    objects,
                    grantees: grantees.iter().map(Self::normalize_ident).collect(),
                    with_grant_option,
                })
            }
            Statement::Revoke {
                privileges,
                objects,
                grantees,
                ..
            } => {
                let (object_type, objects) = self.grant_objects_to_names(&objects)?;
                let (privileges, all_privileges) = Self::grant_privileges_to_names(&privileges, &object_type)?;
                Ok(LogicalPlan::RevokePrivileges {
                    privileges,
                    all_privileges,
                    object_type,
                    objects,
                    grantees: grantees.iter().map(Self::normalize_ident).collect(),
                })
            }
            // 5.0: policies (`crate::rls::command`).
            Statement::CreatePolicy { .. } | Statement::AlterPolicy { .. } | Statement::DropPolicy { .. } => {
                crate::rls::command::plan_statement(self, &statement)?
                    .ok_or_else(|| Error::query_execution("not a policy statement"))
            }
            Statement::Copy {
                source,
                to,
                target,
                options,
                legacy_options,
                ..
            } => {
                use sqlparser::ast::{CopyLegacyCsvOption, CopyLegacyOption, CopyOption, CopySource, CopyTarget};
                let filename = match target {
                    CopyTarget::File { filename } => filename,
                    CopyTarget::Program { .. } => {
                        return Err(Error::sql_state(
                            "42501",
                            "COPY PROGRAM is disabled on HeliosDB Nano for security",
                        ));
                    }
                    CopyTarget::Stdin | CopyTarget::Stdout => {
                        return Err(Error::query_execution(
                            "COPY FROM STDIN / TO STDOUT must run on a wire COPY session",
                        ));
                    }
                };
                let (table_name, columns, query) = match source {
                    CopySource::Table { table_name, columns } => (
                        Some(self.resolve_table_ref(&table_name)),
                        columns.into_iter().map(|c| Self::normalize_ident(&c)).collect(),
                        None,
                    ),
                    CopySource::Query(q) => {
                        if !to {
                            return Err(Error::sql_state("42601", "COPY (query) FROM is not supported"));
                        }
                        (None, Vec::new(), Some(Box::new(self.query_to_plan(*q)?)))
                    }
                };
                let mut csv = false;
                let mut delimiter: Option<char> = None;
                let mut header = false;
                let mut null_str: Option<String> = None;
                let mut quote = '"';
                let mut escape: Option<char> = None;
                for opt in options {
                    match opt {
                        CopyOption::Format(id) => {
                            if id.value.eq_ignore_ascii_case("csv") {
                                csv = true;
                            } else if id.value.eq_ignore_ascii_case("binary") {
                                return Err(Error::sql_state(
                                    "0A000",
                                    "server-side file COPY supports TEXT and CSV formats (use COPY ... STDIN/STDOUT for BINARY)",
                                ));
                            }
                        }
                        CopyOption::Delimiter(c) => delimiter = Some(c),
                        CopyOption::Header(b) => header = b,
                        CopyOption::Null(s) => null_str = Some(s),
                        CopyOption::Quote(c) => quote = c,
                        CopyOption::Escape(c) => escape = Some(c),
                        CopyOption::Freeze(_)
                        | CopyOption::ForceQuote(_)
                        | CopyOption::ForceNotNull(_)
                        | CopyOption::ForceNull(_)
                        | CopyOption::Encoding(_) => {}
                    }
                }
                for opt in legacy_options {
                    match opt {
                        CopyLegacyOption::Binary => {
                            return Err(Error::sql_state(
                                "0A000",
                                "server-side file COPY supports TEXT and CSV formats",
                            ));
                        }
                        CopyLegacyOption::Delimiter(c) => delimiter = Some(c),
                        CopyLegacyOption::Null(s) => null_str = Some(s),
                        CopyLegacyOption::Csv(csv_opts) => {
                            csv = true;
                            for copt in csv_opts {
                                match copt {
                                    CopyLegacyCsvOption::Header => header = true,
                                    CopyLegacyCsvOption::Quote(c) => quote = c,
                                    CopyLegacyCsvOption::Escape(c) => escape = Some(c),
                                    CopyLegacyCsvOption::ForceQuote(_) | CopyLegacyCsvOption::ForceNotNull(_) => {}
                                }
                            }
                        }
                    }
                }
                let final_delim = delimiter.unwrap_or(if csv { ',' } else { '\t' });
                if csv && escape.is_none() {
                    escape = Some(quote);
                }
                Ok(LogicalPlan::CopyFile {
                    table_name,
                    columns,
                    query,
                    to,
                    filename,
                    csv,
                    delimiter: final_delim,
                    header,
                    null_str,
                    quote,
                    escape,
                })
            }
            // A statement kind this planner has no arm for. TWO defects lived
            // in the three lines this replaces (sprinter e143ae12ea2d):
            //
            // 1. Nothing classified the message, so it reported `XX000
            //    internal_error` on the PostgreSQL wire (and `1105 HY000` on
            //    the MySQL one). PgBouncer, pgpool and HA proxies read XX000
            //    as "this backend is broken" and may drop the backend — for a
            //    statement that parsed perfectly and is merely unimplemented.
            //    The honest class is `0A000 feature_not_supported`, which both
            //    wires now derive from `UNSUPPORTED_STATEMENT_KIND_MARKER`.
            // 2. `{:?}` on the sqlparser `Statement` dumped the whole Rust AST
            //    — `Ident { value: "x", quote_style: None, span: Span(
            //    Location(..), ..) }` — into the text shown to the client. The
            //    AST is still available for diagnosis, at DEBUG level.
            _ => {
                tracing::debug!(statement = ?statement, "no planner arm for this statement kind");
                // The variant NAME and nothing else: the derived `Debug` output
                // starts with it, and the first character that cannot appear in
                // a Rust identifier ends it — so no field of the AST can reach
                // the message even for a variant this match has never heard of.
                let debug = format!("{statement:?}");
                let name = debug.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').next();
                let kind = name.filter(|n| !n.is_empty()).unwrap_or("This statement");
                // Plus the object the user actually wrote, for the kinds that
                // carry exactly one name (a cursor's `CLOSE name`; the
                // LISTEN/NOTIFY family has its own arms since GH#40).
                let subject = match &statement {
                    Statement::Close {
                        cursor: sqlparser::ast::CloseCursor::Specific { name },
                    } => format!("{kind} \"{}\"", name.value),
                    _ => kind.to_string(),
                };
                let marker = crate::error::UNSUPPORTED_STATEMENT_KIND_MARKER;
                Err(Error::query_execution(format!("{subject} {marker}")))
            }
        }
    }

    // -------------------------------------------------------------------
    // CREATE/ALTER ROLE + GRANT/REVOKE plan helpers.
    //
    // Every one of these fails LOUD on a shape it cannot model. None of them
    // may silently drop a clause: an accepted-and-ignored role option or
    // grantee is precisely the misrepresentation this slice exists to remove.
    // And to be explicit, since these names read like access control:
    // *** NOTHING DOWNSTREAM ENFORCES A PRIVILEGE. ***
    // -------------------------------------------------------------------

    /// `CONNECTION LIMIT <n>` — an integer literal (including `-1`), nothing else.
    fn role_int_option(expr: &sqlparser::ast::Expr, clause: &str) -> Result<i64> {
        let val = match expr {
            sqlparser::ast::Expr::Value(sqlparser::ast::Value::Number(n, _)) => {
                if clause == "CONNECTION LIMIT" && n == "99999999999999999999" {
                    -1
                } else {
                    n.parse::<i64>()
                        .map_err(|_| Error::query_execution(format!("{clause} must be an integer, got '{n}'")))?
                }
            }
            sqlparser::ast::Expr::UnaryOp {
                op: sqlparser::ast::UnaryOperator::Minus,
                expr: inner,
            } => {
                let sqlparser::ast::Expr::Value(sqlparser::ast::Value::Number(n, _)) = inner.as_ref() else {
                    return Err(Error::query_execution(format!(
                        "{clause} must be an integer literal, got: {expr}"
                    )));
                };
                let parsed = n
                    .parse::<i64>()
                    .map_err(|_| Error::query_execution(format!("{clause} must be an integer, got '-{n}'")))?;
                parsed
                    .checked_neg()
                    .ok_or_else(|| Error::query_execution(format!("{clause} overflow: '-{n}'")))?
            }
            other => {
                return Err(Error::query_execution(format!(
                    "{clause} must be an integer literal, got: {other}"
                )));
            }
        };
        if clause == "CONNECTION LIMIT" && val < -1 {
            return Err(Error::query_execution(format!(
                "CONNECTION LIMIT cannot be less than -1 (got {val})"
            )));
        }
        Ok(val)
    }

    /// `VALID UNTIL '<timestamp>'` — a string literal, stored verbatim.
    fn role_text_option(expr: &sqlparser::ast::Expr, clause: &str) -> Result<String> {
        match expr {
            sqlparser::ast::Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) => Ok(s.clone()),
            other => Err(Error::query_execution(format!(
                "{clause} must be a quoted string literal, got: {other}"
            ))),
        }
    }

    /// `PASSWORD '<literal>'` → `Some(literal)`; `PASSWORD NULL` and an
    /// omitted clause → `None`.
    ///
    /// The literal is stored verbatim and is NEVER emitted by a catalog view
    /// (`pg_roles.rolpassword` renders `********`). It is also NOT wired into
    /// wire authentication — `AuthManager` still knows only the `--password`
    /// users — so `CREATE ROLE … PASSWORD` does not create a connectable
    /// account. That is a documented follow-up, not a silent gap.
    fn role_password_option(password: Option<&sqlparser::ast::Password>) -> Result<Option<String>> {
        match password {
            None | Some(sqlparser::ast::Password::NullPassword) => Ok(None),
            Some(sqlparser::ast::Password::Password(expr)) => Self::role_text_option(expr, "PASSWORD").map(Some),
        }
    }

    /// Map a parsed `GRANT … ON <objects>` target list to
    /// `(object_type, resolved names)`.
    ///
    /// Tables resolve through the session `search_path` (same choke point as
    /// DML/DROP) so a grant records the same storage key the data lives under.
    /// Every other target shape errors — schema-level, ALL TABLES IN SCHEMA and
    /// the warehouse/Snowflake forms are not modelled, and pretending
    /// otherwise would store a record that describes nothing.
    fn grant_objects_to_names(&self, objects: &sqlparser::ast::GrantObjects) -> Result<(String, Vec<String>)> {
        use sqlparser::ast::GrantObjects;
        match objects {
            GrantObjects::Tables(names) => Ok((
                "table".to_string(),
                names.iter().map(|n| self.resolve_table_ref(n)).collect(),
            )),
            GrantObjects::Sequences(names) => Ok((
                "sequence".to_string(),
                names.iter().map(Self::normalize_nontable_name).collect(),
            )),
            GrantObjects::Schemas(names) => Ok((
                "schema".to_string(),
                names.iter().map(Self::normalize_nontable_name).collect(),
            )),
            GrantObjects::AllTablesInSchema { .. } => Err(Error::query_execution(
                "GRANT/REVOKE ON ALL TABLES IN SCHEMA is not supported yet \
                 (name each table explicitly; tables and sequences only)",
            )),
            GrantObjects::AllSequencesInSchema { .. } => Err(Error::query_execution(
                "GRANT/REVOKE ON ALL SEQUENCES IN SCHEMA is not supported yet \
                 (name each sequence explicitly; tables and sequences only)",
            )),
        }
    }

    /// Map a parsed privilege list to `(uppercase names, all_privileges)`.
    ///
    /// `GRANT ALL` returns `(vec![], true)` — the expansion happens at
    /// execution, where the object type is known, so the "what does ALL mean"
    /// rule lives in exactly one place (`sql::acl_views::all_privileges_for`).
    /// Column-scoped privileges (`GRANT SELECT (col) …`) and privileges that
    /// do not apply to the target object type error rather than being stored
    /// as something they are not.
    fn grant_privileges_to_names(
        privileges: &sqlparser::ast::Privileges,
        object_type: &str,
    ) -> Result<(Vec<String>, bool)> {
        use sqlparser::ast::{Action, Privileges};
        let actions = match privileges {
            Privileges::All { .. } => return Ok((Vec::new(), true)),
            Privileges::Actions(actions) => actions,
        };
        if actions.is_empty() {
            return Err(Error::query_execution("GRANT/REVOKE requires at least one privilege"));
        }
        let mut names = Vec::with_capacity(actions.len());
        for action in actions {
            // Column-scoped grants are a separate catalog
            // (`information_schema.column_privileges`) that this slice leaves
            // empty; storing a column grant as a table grant would over-report.
            let columns = match action {
                Action::Select { columns }
                | Action::Insert { columns }
                | Action::Update { columns }
                | Action::References { columns } => columns.as_ref(),
                _ => None,
            };
            if columns.is_some() {
                return Err(Error::query_execution(
                    "column-level privileges (GRANT <priv> (column) …) are not supported yet",
                ));
            }
            let name = match action {
                Action::Select { .. } => "SELECT",
                Action::Insert { .. } => "INSERT",
                Action::Update { .. } => "UPDATE",
                Action::Delete => "DELETE",
                Action::Truncate => "TRUNCATE",
                Action::References { .. } => "REFERENCES",
                Action::Trigger => "TRIGGER",
                Action::Usage => "USAGE",
                Action::Create => "CREATE",
                Action::Connect | Action::Execute | Action::Temporary => {
                    return Err(Error::query_execution(format!(
                        "privilege {action} is not supported yet \
                         (tables: SELECT/INSERT/UPDATE/DELETE/TRUNCATE/REFERENCES/TRIGGER; \
                         sequences: USAGE/SELECT/UPDATE)"
                    )));
                }
            };
            if !crate::sql::acl_views::is_valid_privilege(object_type, name) {
                return Err(Error::query_execution(format!(
                    "privilege {name} is not valid for a {object_type}"
                )));
            }
            names.push(name.to_string());
        }
        Ok((names, false))
    }

    /// Convert CREATE FUNCTION to plan
    fn create_function_to_plan(&self, cf: sqlparser::ast::CreateFunction) -> Result<LogicalPlan> {
        // OperateFunctionArg has: mode: Option<ArgMode>, name: Option<Ident>, data_type: DataType, default_expr: Option<Expr>
        let params = cf
            .args
            .unwrap_or_default()
            .into_iter()
            .map(|arg| {
                let data_type = self
                    .sql_data_type_to_data_type(&arg.data_type)
                    .unwrap_or(DataType::Text);
                FunctionParam {
                    name: arg.name.map(|n| n.value).unwrap_or_default(),
                    data_type,
                    mode: match arg.mode {
                        Some(sqlparser::ast::ArgMode::In) => ParamMode::In,
                        Some(sqlparser::ast::ArgMode::Out) => ParamMode::Out,
                        Some(sqlparser::ast::ArgMode::InOut) => ParamMode::InOut,
                        None => ParamMode::In,
                    },
                    default: None,
                }
            })
            .collect();

        let return_type = match cf.return_type.as_ref() {
            // `RETURNS TRIGGER` is a pseudo-type for trigger functions — it is
            // not a real value type, so record None rather than failing type
            // mapping. The trigger machinery interprets the body separately.
            Some(sqlparser::ast::DataType::Trigger) => None,
            // `RETURNS TABLE(col defs)` — the set-returning composite return
            // form. sqlparser 0.53 has no dedicated `DataType::Table` variant,
            // so `TABLE(...)` arrives here as `Custom("TABLE", [flattened
            // col/type word tokens])` and would otherwise fail
            // `sql_data_type_to_data_type` with "Custom data type not yet
            // supported: TABLE". Accept it (acceptance-first, mirroring the
            // `Trigger` arm): CREATE FUNCTION succeeds and the function is
            // stored. The column list is NOT preserved — neither
            // `LogicalPlan::CreateFunction` nor `StoredFunction` has a slot for
            // a composite/set return signature — and set-returning EXECUTION is
            // NOT wired: `FunctionRegistry::execute_*` returns a single scalar
            // `Value`, so calling such a function keeps today's scalar behavior
            // (first cell of the first row). A real table-function return type
            // + `SELECT * FROM f()` expansion is a separate, larger project.
            Some(sqlparser::ast::DataType::Custom(object_name, _))
                if object_name.to_string().eq_ignore_ascii_case("TABLE") =>
            {
                None
            }
            Some(rt) => Some(self.sql_data_type_to_data_type(rt)?),
            None => None,
        };

        let body = match cf.function_body {
            Some(sqlparser::ast::CreateFunctionBody::AsBeforeOptions(expr)) => match expr {
                sqlparser::ast::Expr::Value(sqlparser::ast::Value::DollarQuotedString(dqs)) => dqs.value,
                sqlparser::ast::Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) => s,
                other => format!("{}", other),
            },
            Some(sqlparser::ast::CreateFunctionBody::AsAfterOptions(expr)) => match expr {
                sqlparser::ast::Expr::Value(sqlparser::ast::Value::DollarQuotedString(dqs)) => dqs.value,
                sqlparser::ast::Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) => s,
                other => format!("{}", other),
            },
            Some(sqlparser::ast::CreateFunctionBody::Return(expr)) => format!("RETURN {}", expr),
            None => String::new(),
        };

        let language = cf.language.map(|l| l.value).unwrap_or_else(|| "sql".to_string());

        Ok(LogicalPlan::CreateFunction {
            name: cf.name.to_string(),
            or_replace: cf.or_replace,
            params,
            return_type,
            body,
            language,
            // `IMMUTABLE` / `STABLE` / `VOLATILE`: what `default_volatility` reads.
            volatility: cf.behavior.map(|behavior| behavior.to_string()),
        })
    }

    /// Detect whether a CTE body references its own name as a table — the
    /// signal that an Oracle-style WITH (no RECURSIVE keyword) is in fact
    /// recursive. Walks table references only (not arbitrary identifiers) to
    /// avoid false positives from columns or string literals.
    fn cte_body_references(query: &Query, target: &str) -> bool {
        Self::set_expr_references_table(query.body.as_ref(), target)
    }

    fn set_expr_references_table(set_expr: &SetExpr, target: &str) -> bool {
        let mut stack = vec![set_expr];
        while let Some(cur) = stack.pop() {
            match cur {
                SetExpr::SetOperation { left, right, .. } => {
                    stack.push(right);
                    stack.push(left);
                }
                SetExpr::Query(q) => stack.push(q.body.as_ref()),
                SetExpr::Select(select) => {
                    if select
                        .from
                        .iter()
                        .any(|twj| Self::table_with_joins_references(twj, target))
                    {
                        return true;
                    }
                }
                _ => {}
            }
        }
        false
    }

    fn table_with_joins_references(twj: &TableWithJoins, target: &str) -> bool {
        if Self::table_factor_references(&twj.relation, target) {
            return true;
        }
        twj.joins
            .iter()
            .any(|j| Self::table_factor_references(&j.relation, target))
    }

    fn table_factor_references(tf: &TableFactor, target: &str) -> bool {
        match tf {
            TableFactor::Table { name, .. } => Self::normalize_object_name(name).eq_ignore_ascii_case(target),
            TableFactor::Derived { subquery, .. } => Self::set_expr_references_table(subquery.body.as_ref(), target),
            _ => false,
        }
    }

    fn infer_recursive_cte_anchor_schema(&self, query: &Query) -> Result<Option<Arc<Schema>>> {
        let SetExpr::SetOperation { left, .. } = query.body.as_ref() else {
            return Ok(None);
        };
        // GH#29: the anchor is planned outside `query_to_plan`, so give it its
        // own throwaway range-table level instead of letting `select_to_plan`
        // reset the enclosing query's.
        let _scope = self.push_scope();
        let saved_budgets = self.save_plan_budgets();
        let anchor_plan = self.set_expr_to_plan(super::ast_safety::clone_set_expr_iterative(left))?;
        self.restore_plan_budgets(saved_budgets);
        Ok(Some(anchor_plan.schema()))
    }

    /// Plan a TOP-LEVEL query, intercepting the `SELECT … INTO <table>`
    /// spelling of CTAS on the way through.
    ///
    /// Deliberately NOT folded into [`Self::query_to_plan`]: that helper also
    /// plans CTE bodies, view bodies, derived tables and scalar subqueries, and
    /// PostgreSQL rejects `INTO` in every one of those positions. Hijacking it
    /// there would turn a nested `INTO` into a stray `CREATE TABLE`.
    fn top_level_query_to_plan(&self, mut query: Query) -> Result<LogicalPlan> {
        // `SelectInto` also carries `temporary` / `unlogged` / `table`
        // (`SELECT … INTO TEMP t`, `… INTO TABLE t`).
        //
        // sprinter 1703dba8e82d: `temporary` is HONOURED here now, on exactly
        // the same path `CREATE TEMPORARY TABLE` takes — the two spellings are
        // the same statement and must not disagree about who can see the
        // result.
        //
        // `unlogged` stays accepted-and-ignored, and that is deliberate rather
        // than an oversight: an unlogged table in PostgreSQL is a PERMANENT,
        // globally-visible table that merely is not crash-safe and is not
        // replicated, so treating it as durable hands the caller a table that
        // is *more* durable than asked for. Nothing leaks and nothing is lost.
        // That is the opposite of the `TEMPORARY` case, where the table was
        // more VISIBLE and more PERSISTENT than asked for. See
        // `crate::sql::temp_tables`' module docs.
        let into = match &mut *query.body {
            SetExpr::Select(select) => select.into.take(),
            _ => None,
        };
        let Some(into) = into else {
            return self.query_to_plan(query);
        };

        let mut query_guard = super::ast_safety::QueryDropGuard(Some(Box::new(query)));
        let name = self.resolve_create_target(&into.name, into.temporary, false)?;
        let Some(query) = query_guard.0.take() else {
            unreachable!("query guard missing")
        };
        let query_plan = self.query_to_plan(*query)?;
        Ok(LogicalPlan::CreateTableAs {
            name,
            column_names: Vec::new(),
            if_not_exists: false,
            query: Box::new(query_plan),
            with_data: true,
        })
    }

    /// Convert a Query to a logical plan
    #[inline(never)]
    pub(crate) fn query_to_plan(&self, mut query: Query) -> Result<LogicalPlan> {
        crate::stack_guard::check()?;
        super::clause_checks::query(&query)?;
        // GH#29: one range-table level per query level. Pushed HERE rather
        // than in `select_to_plan` because ORDER BY is planned below, after
        // the set expression, and must see the same FROM scope.
        let _scope = self.push_scope();
        let mut body_guard = super::ast_safety::SetExprDropGuard(Some(query.body));
        // Handle WITH clause (CTEs)
        let (cte_plans, is_recursive) = if let Some(with_clause) = query.with.take() {
            // Oracle infers recursion and omits the RECURSIVE keyword; Postgres/
            // sqlparser require it. If any CTE references its own name as a table
            // in its body, treat the whole WITH as recursive so the CTE name is
            // pre-registered into scope before its body is planned and the
            // executor uses the fixpoint loop — making a non-RECURSIVE
            // self-referencing CTE behave like WITH RECURSIVE (migration-friendly).
            //
            // C12: but ONLY when the self-reference cannot resolve to a real
            // table. A non-RECURSIVE `WITH x AS (SELECT … FROM x)` where a table
            // `x` also exists is a table-SHADOW under PostgreSQL semantics — the
            // inner `x` is the table, not the CTE — and must NOT be hijacked into
            // an (empty-then-fixpoint) recursion, which returned 0 rows. A genuine
            // recursive CTE has no same-named table (or is written WITH RECURSIVE,
            // which sets `recursive` directly).
            let is_recursive = with_clause.recursive
                || with_clause.cte_tables.iter().any(|cte| {
                    let name = cte.alias.name.to_string();
                    Self::cte_body_references(&cte.query, &name)
                        && !self
                            .catalog
                            .map(|c| c.table_exists(&name).unwrap_or(false))
                            .unwrap_or(false)
                });
            let mut ctes = Vec::new();
            let mut cte_iter = with_clause.cte_tables.into_iter();
            while let Some(cte) = cte_iter.next() {
                let cte_name = cte.alias.name.to_string();
                let column_aliases: Vec<String> = cte.alias.columns.iter().map(|col| col.name.value.clone()).collect();
                let cte_writes_out_its_select_list = Self::query_writes_out_its_select_list(&cte.query);

                let mut cte_query_guard = super::ast_safety::QueryDropGuard(Some(cte.query));
                if is_recursive && !column_aliases.is_empty() {
                    let schema = Arc::new(Schema::new(
                        column_aliases
                            .iter()
                            .map(|name| Column::new(name, DataType::Int8))
                            .collect(),
                    ));
                    self.add_cte(cte_name.clone(), schema, cte_writes_out_its_select_list);
                } else if is_recursive {
                    let anchor_res = match cte_query_guard.0.as_deref() {
                        Some(q) => self.infer_recursive_cte_anchor_schema(q),
                        None => Ok(None),
                    };
                    match anchor_res {
                        Ok(Some(schema)) => {
                            self.add_cte(cte_name.clone(), schema, cte_writes_out_its_select_list);
                        }
                        Ok(None) => {}
                        Err(err) => {
                            for rem in cte_iter {
                                super::ast_safety::drop_query_iterative(*rem.query);
                            }
                            return Err(err);
                        }
                    }
                }

                // Convert CTE query to logical plan
                let Some(cte_q) = cte_query_guard.0.take() else {
                    unreachable!("cte query guard missing")
                };
                let cte_plan = match self.query_to_plan(*cte_q) {
                    Ok(p) => p,
                    Err(err) => {
                        for rem in cte_iter {
                            super::ast_safety::drop_query_iterative(*rem.query);
                        }
                        return Err(err);
                    }
                };

                // Apply column aliases if specified (rename CTE columns)
                let cte_schema = if !column_aliases.is_empty() {
                    let original_schema = cte_plan.schema();
                    if column_aliases.len() == original_schema.columns.len() {
                        // Rename columns using the aliases
                        Arc::new(Schema::new(
                            original_schema
                                .columns
                                .iter()
                                .zip(column_aliases.iter())
                                .map(|(col, alias)| {
                                    let mut new_col = col.clone();
                                    new_col.name = alias.clone();
                                    new_col
                                })
                                .collect(),
                        ))
                    } else {
                        // Column count mismatch - use original schema
                        original_schema
                    }
                } else {
                    cte_plan.schema()
                };

                // Pass column aliases to executor for renaming
                let aliases = if !column_aliases.is_empty() {
                    Some(column_aliases)
                } else {
                    None
                };

                self.add_cte(cte_name.clone(), cte_schema, cte_writes_out_its_select_list);
                ctes.push((cte_name, Box::new(cte_plan), aliases));
            }
            (ctes, is_recursive)
        } else {
            (Vec::new(), false)
        };

        // Convert the body (CTEs are now in scope for table name resolution)
        let Some(body) = body_guard.0.take() else {
            unreachable!("query body guard missing")
        };
        let mut plan = self.set_expr_to_plan(*body)?;

        // Handle ORDER BY
        if let Some(order_by) = &query.order_by {
            // Get the output schema so we can resolve ordinal positions (ORDER BY 1, 2, etc.)
            let output_schema = plan.schema();
            let num_output_cols = output_schema.columns.len();

            // Extract aggregate info from the plan if it's a Project over an Aggregate.
            // This is needed to rewrite ORDER BY aggregate expressions (e.g., ORDER BY SUM(val))
            // to column references that the Sort operator can evaluate.
            let aggregate_info = Self::extract_aggregate_info(&plan);

            // The Sort is planned ABOVE the Project, so it only sees the
            // projected output columns. An ORDER BY *expression* that
            // references base columns the projection dropped (e.g.
            // `ORDER BY embedding <=> $1` when the select list carries
            // `embedding <=> $1 AS d` but not `embedding`) would otherwise
            // fail to evaluate and silently leave the rows unsorted — the
            // pgvector kNN idiom, NANO-DEFICIENCIES A17. Capture the
            // projected (expr, alias) pairs so a matching ORDER BY
            // expression can be redirected to the already-computed column.
            let projection_outputs: Vec<(LogicalExpr, String)> = match &plan {
                LogicalPlan::Project { exprs, aliases, .. } => {
                    exprs.iter().cloned().zip(aliases.iter().cloned()).collect()
                }
                _ => Vec::new(),
            };
            // GH#29: the query's output column names (projection aliases, or
            // the left side's names for a set operation) are legal sort keys
            // in addition to the FROM scope (`ORDER BY total`).
            let mut order_by_extra_names: Vec<String> = Vec::new();
            for column in &output_schema.columns {
                Self::push_output_name(&mut order_by_extra_names, &column.name);
            }

            let exprs: Result<Vec<_>> = order_by
                .exprs
                .iter()
                .map(|order_by_expr| {
                    // Check if this is an ordinal position (literal integer)
                    if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = &order_by_expr.expr {
                        if let Ok(ordinal) = n.parse::<usize>() {
                            if ordinal >= 1 && ordinal <= num_output_cols {
                                // Replace with column reference to the Nth output column (1-indexed)
                                // Safety: ordinal validated in range 1..=num_output_cols above
                                #[allow(clippy::indexing_slicing)]
                                let col = &output_schema.columns[ordinal - 1];
                                let by_name = LogicalExpr::Column {
                                    table: None,
                                    name: col.name.clone(),
                                };
                                // GH#63: with duplicate output names (`SELECT p.id, k.id …
                                // ORDER BY 2`) the bare name binds to the FIRST `id`.
                                // Keep the select-list item's own qualified column as
                                // the preferred key.
                                let preferred = match projection_outputs.get(ordinal - 1) {
                                    Some((e @ LogicalExpr::Column { table: Some(_), .. }, _)) => e.clone(),
                                    _ => by_name.clone(),
                                };
                                return Ok((preferred, by_name));
                            } else if ordinal >= 1 {
                                return Err(Error::query_execution(format!(
                                    "ORDER BY position {} is not in select list (select list has {} columns)",
                                    ordinal, num_output_cols
                                )));
                            }
                            // ordinal == 0: fall through to treat as literal
                        }
                    }
                    let logical_expr = self.expr_to_logical(&order_by_expr.expr)?;
                    // GH#29 (c2, 4b): `SELECT count(*) AS Total … ORDER BY
                    // total`. PostgreSQL folds the alias at parse time, so
                    // the key meets it; Nano keeps the alias as written for
                    // the RowDescription, so the KEY is folded up to the
                    // alias instead (only when the FROM scope has no such
                    // column and exactly one output column matches).
                    let logical_expr = self.fold_sort_key_to_output_alias(logical_expr, &output_schema);
                    // GH#29 (V3): a bare sort key must be an output column of
                    // the query or a column of its FROM scope — 42703 at plan
                    // time otherwise. Checked BEFORE the aggregate rewrite
                    // below turns keys into `group_N` / `agg_N`.
                    self.refuse_unresolved(std::slice::from_ref(&logical_expr), &order_by_extra_names)?;

                    // Grouped plans: rewrite the sort key with the SAME helper the
                    // select list uses (`rewrite_expr_replace_aggregates`), so group
                    // keys become `group_N` and aggregates `agg_N` — the Aggregate
                    // operator's actual output names. `place_order_by` then resolves
                    // the Sort BELOW the post-aggregate Project, where every group
                    // key exists. This fixes two bugs in the old alias-position
                    // rewrite (which sliced the Project aliases as [group cols…,
                    // agg cols…] — only true when the select list IS the group
                    // list): (1) `SELECT a FROM t GROUP BY a, b ORDER BY a, b`
                    // errored "Column 'b' not found" (unprojected group key had no
                    // alias, T8); (2) `SELECT b, a FROM t GROUP BY a, b ORDER BY a`
                    // silently sorted by the WRONG column (positional alias slice).
                    // Bare alias references (`ORDER BY total`) don't match any
                    // group/aggregate expression, stay unrewritten, fail below-
                    // resolution, and keep sorting above the Project as before.
                    let resolved = if let Some(ref info) = aggregate_info {
                        Self::rewrite_expr_replace_aggregates(&logical_expr, &info.aggr_exprs, &info.group_by_exprs)
                    } else {
                        logical_expr
                    };
                    // Redirect an expression that matches a projected select-list
                    // expression to its output column (A17, see above).
                    // GH#63: a qualified column key is also kept as written, so
                    // `place_order_by` can sort below the Project (where the
                    // qualifier still resolves) instead of through an output
                    // name that may be duplicated or absent.
                    let preferred = resolved.clone();
                    Ok((
                        preferred,
                        Self::rewrite_order_by_to_projection(resolved, &projection_outputs),
                    ))
                })
                .collect();
            let mut preferred = Vec::new();
            let mut redirected = Vec::new();
            let mut asc = Vec::new();
            for ((preferred_key, redirected_key), order_by_expr) in exprs?.into_iter().zip(&order_by.exprs) {
                let ascending = order_by_expr.asc.unwrap_or(true);
                // GH#43: an explicit NULLS FIRST / LAST the engine's order
                // does not already give is one more key, before its own.
                if let Some(nulls_ascending) = Self::null_placement_key(ascending, order_by_expr.nulls_first) {
                    for (keys, key) in [(&mut preferred, &preferred_key), (&mut redirected, &redirected_key)] {
                        keys.push(LogicalExpr::IsNull {
                            expr: Box::new(key.clone()),
                            is_null: true,
                        });
                    }
                    asc.push(nulls_ascending);
                }
                preferred.push(preferred_key);
                redirected.push(redirected_key);
                asc.push(ascending);
            }
            plan = Self::place_order_by(plan, preferred, redirected, asc);
        }

        // Handle row-level locking (`FOR UPDATE` / `FOR SHARE` / `NOWAIT` / `SKIP LOCKED`)
        // BEFORE wrapping `Limit`, so `SKIP LOCKED` and `EvalPlanQual` filter before `LIMIT` counts!
        if !query.locks.is_empty() {
            plan = self.apply_row_lock_clauses(plan, &query.locks, &cte_plans)?;
        }

        // Handle LIMIT (or its standard spelling, FETCH FIRST) and OFFSET
        if query.limit.is_some() || query.offset.is_some() || query.fetch.is_some() {
            let (limit, limit_param) = match (query.limit, query.fetch) {
                (Some(expr), _) => self.expr_to_limit_bound(&expr)?,
                (None, Some(fetch)) => match fetch.quantity {
                    Some(expr) => self.expr_to_limit_bound(&expr)?,
                    // `FETCH FIRST ROW ONLY` is one row.
                    None => (1, None),
                },
                (None, None) => (usize::MAX, None),
            };
            let (offset, offset_param) = match &query.offset {
                Some(offset) => self.expr_to_limit_bound(&offset.value)?,
                None => (0, None),
            };

            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                limit,
                offset,
                limit_param,
                offset_param,
            };
        }

        // If there are CTEs, wrap the plan in a With logical plan
        if !cte_plans.is_empty() {
            plan = LogicalPlan::With {
                ctes: cte_plans,
                recursive: is_recursive,
                query: Box::new(plan),
            };
        }

        Ok(plan)
    }

    fn apply_row_lock_clauses(
        &self,
        plan: LogicalPlan,
        locks: &[sqlparser::ast::LockClause],
        cte_plans: &[(String, Box<LogicalPlan>, Option<Vec<String>>)],
    ) -> Result<LogicalPlan> {
        use crate::storage::row_locks::{RowLockMode, RowLockWaitPolicy};
        use sqlparser::ast::{LockType, NonBlock};

        fn validate_and_collect_lock_targets(
            plan: &LogicalPlan,
            cte_names: &[&str],
            out: &mut Vec<(String, Option<String>)>,
        ) -> Result<()> {
            match plan {
                LogicalPlan::Union { .. } | LogicalPlan::Intersect { .. } | LogicalPlan::Except { .. } => Err(
                    Error::query_execution("FOR UPDATE/SHARE is not allowed with UNION/INTERSECT/EXCEPT"),
                ),
                LogicalPlan::Aggregate { .. } => Err(Error::query_execution(
                    "FOR UPDATE/SHARE is not allowed with GROUP BY or aggregate functions",
                )),
                LogicalPlan::Project {
                    distinct,
                    distinct_on,
                    input,
                    source_alias,
                    ..
                } => {
                    if *distinct || distinct_on.is_some() {
                        return Err(Error::query_execution(
                            "FOR UPDATE/SHARE is not allowed with DISTINCT clause",
                        ));
                    }
                    if source_alias.is_some() {
                        return Err(Error::query_execution("cannot lock rows in view or derived subquery"));
                    }
                    validate_and_collect_lock_targets(input, cte_names, out)
                }
                LogicalPlan::Filter { input, .. }
                | LogicalPlan::Sort { input, .. }
                | LogicalPlan::Limit { input, .. }
                | LogicalPlan::LockRows { input, .. } => validate_and_collect_lock_targets(input, cte_names, out),
                LogicalPlan::Join { left, right, .. } => {
                    validate_and_collect_lock_targets(left, cte_names, out)?;
                    validate_and_collect_lock_targets(right, cte_names, out)
                }
                LogicalPlan::Scan {
                    table_name,
                    alias,
                    schema,
                    as_of,
                    ..
                }
                | LogicalPlan::FilteredScan {
                    table_name,
                    alias,
                    schema,
                    as_of,
                    ..
                } => {
                    if as_of.is_some() {
                        return Err(Error::query_execution(
                            "FOR UPDATE/SHARE is not allowed with historical AS OF queries",
                        ));
                    }
                    if crate::privileges::views::chain_of(schema).is_some() {
                        return Err(Error::query_execution(format!(
                            "cannot lock rows in view \"{table_name}\""
                        )));
                    }
                    if cte_names.iter().any(|c| c.eq_ignore_ascii_case(table_name)) {
                        return Err(Error::query_execution(format!(
                            "cannot lock rows in CTE \"{table_name}\""
                        )));
                    }
                    let registry = crate::sql::phase3::SystemViewRegistry::shared();
                    let dict_name = crate::sql::dict::reserved::canonical_scan_target(table_name).unwrap_or(table_name);
                    if registry.is_system_view(dict_name) {
                        return Err(Error::query_execution(format!(
                            "cannot lock rows in system view \"{table_name}\""
                        )));
                    }
                    out.push((table_name.clone(), alias.clone()));
                    Ok(())
                }
                _ => Err(Error::query_execution("FOR UPDATE/SHARE requires a base table in FROM")),
            }
        }

        let cte_names: Vec<&str> = cte_plans.iter().map(|(n, _, _)| n.as_str()).collect();
        let mut candidates = Vec::new();
        validate_and_collect_lock_targets(&plan, &cte_names, &mut candidates)?;
        if candidates.is_empty() {
            return Err(Error::query_execution(
                "FOR UPDATE/SHARE requires at least one base table in FROM",
            ));
        }

        let mut mode = RowLockMode::Share;
        let mut wait_policy = RowLockWaitPolicy::Wait;
        let mut target_tables: Vec<String> = Vec::new();

        for clause in locks {
            if matches!(clause.lock_type, LockType::Update) {
                mode = RowLockMode::Update;
            }
            match clause.nonblock {
                Some(NonBlock::SkipLocked) => wait_policy = RowLockWaitPolicy::SkipLocked,
                Some(NonBlock::Nowait) if wait_policy != RowLockWaitPolicy::SkipLocked => {
                    wait_policy = RowLockWaitPolicy::NoWait;
                }
                _ => {}
            }
            if let Some(of_name) = &clause.of {
                let wanted = Self::normalize_object_name(of_name);
                let wanted_bare = wanted.rsplit_once('.').map_or(wanted.as_str(), |(_, b)| b);
                let matched = candidates.iter().find(|(tbl, alias)| {
                    if let Some(a) = alias {
                        a.eq_ignore_ascii_case(&wanted) || a.eq_ignore_ascii_case(wanted_bare)
                    } else {
                        let tbl_bare = tbl.rsplit_once('.').map_or(tbl.as_str(), |(_, b)| b);
                        tbl.eq_ignore_ascii_case(&wanted) || tbl_bare.eq_ignore_ascii_case(wanted_bare)
                    }
                });
                let Some((resolved_tbl, _)) = matched else {
                    return Err(Error::query_execution(format!(
                        "relation \"{wanted}\" in FOR UPDATE/SHARE clause not found in FROM list"
                    )));
                };
                if !target_tables.contains(resolved_tbl) {
                    target_tables.push(resolved_tbl.clone());
                }
            }
        }

        if target_tables.is_empty() {
            for (tbl, _) in &candidates {
                if !target_tables.contains(tbl) {
                    target_tables.push(tbl.clone());
                }
            }
        }
        if candidates.len() > 1 {
            return Err(Error::query_execution(
                "FOR UPDATE/SHARE across joins is not supported yet; lock a single base table",
            ));
        }

        Ok(LogicalPlan::LockRows {
            input: Box::new(plan),
            tables: target_tables,
            mode,
            wait_policy,
        })
    }

    #[inline(never)]
    /// Convert a SetExpr to a logical plan iteratively, balancing contiguous
    /// runs of `UNION` with identical `all` flags and enforcing a depth cap
    /// on unbalanced chains (`INTERSECT`/`EXCEPT`/alternating `UNION`).
    fn set_expr_to_plan(&self, set_expr: SetExpr) -> Result<LogicalPlan> {
        use super::ast_safety::MAX_UNBALANCED_SET_OP_DEPTH;
        use sqlparser::ast::{SetOperator, SetQuantifier};

        crate::stack_guard::check()?;
        enum SetExprTask {
            Visit { expr: SetExpr, depth: usize },
            BuildSetOp { op: SetOperator, all: bool },
            BuildBalancedUnion { count: usize, all: bool },
        }

        fn drain_set_exprs_iterative(mut seeds: Vec<SetExpr>) {
            while let Some(expr) = seeds.pop() {
                match expr {
                    SetExpr::SetOperation { left, right, .. } => {
                        seeds.push(*right);
                        seeds.push(*left);
                    }
                    SetExpr::Query(q) => {
                        seeds.push(*q.body);
                    }
                    _ => {}
                }
            }
        }

        fn drain_tasks(extra: Option<SetExpr>, stack: Vec<SetExprTask>) {
            let mut seeds = Vec::new();
            if let Some(e) = extra {
                seeds.push(e);
            }
            for task in stack {
                if let SetExprTask::Visit { expr, .. } = task {
                    seeds.push(expr);
                }
            }
            drain_set_exprs_iterative(seeds);
        }

        let mut stack = vec![SetExprTask::Visit {
            expr: set_expr,
            depth: 0,
        }];
        let mut out: Vec<LogicalPlan> = Vec::new();

        while let Some(task) = stack.pop() {
            match task {
                SetExprTask::Visit { expr, depth } => {
                    if depth > MAX_UNBALANCED_SET_OP_DEPTH {
                        drain_tasks(Some(expr), stack);
                        return Err(Error::sql_state(
                            "54001",
                            "query exceeds maximum set-operation nesting depth",
                        ));
                    }
                    match expr {
                        SetExpr::Select(select) => match self.select_to_plan(*select) {
                            Ok(plan) => out.push(plan),
                            Err(e) => {
                                drain_tasks(None, stack);
                                return Err(e);
                            }
                        },
                        SetExpr::Query(query) => match self.query_to_plan(*query) {
                            Ok(plan) => out.push(plan),
                            Err(e) => {
                                drain_tasks(None, stack);
                                return Err(e);
                            }
                        },
                        SetExpr::Values(values) => match self.values_to_plan(&values) {
                            Ok(plan) => out.push(plan),
                            Err(e) => {
                                drain_tasks(None, stack);
                                return Err(e);
                            }
                        },
                        SetExpr::SetOperation {
                            op: SetOperator::Union,
                            set_quantifier,
                            left,
                            right,
                        } => {
                            let target_all =
                                matches!(set_quantifier, SetQuantifier::All | SetQuantifier::AllByName);
                            let mut leaves: Vec<SetExpr> = Vec::new();
                            let mut walk = vec![*right, *left];
                            while let Some(node) = walk.pop() {
                                match node {
                                    SetExpr::SetOperation {
                                        op: SetOperator::Union,
                                        set_quantifier: sq,
                                        left: l,
                                        right: r,
                                    } if matches!(sq, SetQuantifier::All | SetQuantifier::AllByName)
                                        == target_all =>
                                    {
                                        walk.push(*r);
                                        walk.push(*l);
                                    }
                                    other => leaves.push(other),
                                }
                            }
                            let set_op_count = leaves.len().saturating_sub(1);
                            if let Err(err) = self.record_plan_set_ops(set_op_count) {
                                drain_set_exprs_iterative(leaves);
                                drain_tasks(None, stack);
                                return Err(err);
                            }
                            stack.push(SetExprTask::BuildBalancedUnion {
                                count: leaves.len(),
                                all: target_all,
                            });
                            for leaf in leaves.into_iter().rev() {
                                stack.push(SetExprTask::Visit {
                                    expr: leaf,
                                    depth: depth + 1,
                                });
                            }
                        }
                        SetExpr::SetOperation {
                            op,
                            set_quantifier,
                            left,
                            right,
                        } => {
                            if let Err(err) = self.record_plan_set_ops(1) {
                                drain_set_exprs_iterative(vec![*right, *left]);
                                drain_tasks(None, stack);
                                return Err(err);
                            }
                            let all = matches!(set_quantifier, SetQuantifier::All | SetQuantifier::AllByName);
                            stack.push(SetExprTask::BuildSetOp { op, all });
                            stack.push(SetExprTask::Visit {
                                expr: *right,
                                depth: depth + 1,
                            });
                            stack.push(SetExprTask::Visit {
                                expr: *left,
                                depth: depth + 1,
                            });
                        }
                        _ => {
                            drain_tasks(None, stack);
                            return Err(Error::query_execution("Unsupported set expression"));
                        }
                    }
                }
                SetExprTask::BuildSetOp { op, all } => {
                    let right_plan = out
                        .pop()
                        .ok_or_else(|| Error::query_execution("missing right set-op plan"))?;
                    let left_plan = out
                        .pop()
                        .ok_or_else(|| Error::query_execution("missing left set-op plan"))?;
                    let combined = match op {
                        SetOperator::Union => LogicalPlan::Union {
                            left: Box::new(left_plan),
                            right: Box::new(right_plan),
                            all,
                        },
                        SetOperator::Intersect => LogicalPlan::Intersect {
                            left: Box::new(left_plan),
                            right: Box::new(right_plan),
                            all,
                        },
                        SetOperator::Except => LogicalPlan::Except {
                            left: Box::new(left_plan),
                            right: Box::new(right_plan),
                            all,
                        },
                    };
                    out.push(combined);
                }
                SetExprTask::BuildBalancedUnion { count, all } => {
                    if out.len() < count {
                        drain_tasks(None, stack);
                        return Err(Error::query_execution("missing union branch plan"));
                    }
                    let start = out.len() - count;
                    let branches: Vec<LogicalPlan> = out.drain(start..).collect();
                    out.push(LogicalPlan::balanced_union(branches, all));
                }
            }
        }

        out.pop()
            .ok_or_else(|| Error::query_execution("empty set expression output"))
    }

    /// Plan a `VALUES (…), (…)` relation — top-level (`VALUES (1),(2)`) or as
    /// a CTE body (`WITH t(a,b) AS (VALUES …)`). Desugars into a UNION ALL of
    /// single-row projections over DualScan, reusing the existing projection /
    /// union operators. Columns are named `column1`, `column2`, … (PostgreSQL's
    /// convention for a bare VALUES); a CTE column-alias list renames them
    /// downstream via the normal CTE aliasing path.
    #[inline(never)]
    fn values_to_plan(&self, values: &sqlparser::ast::Values) -> Result<LogicalPlan> {
        let first = values
            .rows
            .first()
            .ok_or_else(|| Error::query_execution("VALUES requires at least one row"))?;
        let ncols = first.len();
        let aliases: Vec<String> = (1..=ncols).map(|i| format!("column{i}")).collect();

        let mut plans = Vec::with_capacity(values.rows.len());
        for row in &values.rows {
            if row.len() != ncols {
                return Err(Error::query_execution("VALUES lists must all be the same length"));
            }
            let exprs = row
                .iter()
                .map(|e| self.expr_to_logical(e))
                .collect::<Result<Vec<_>>>()?;
            plans.push(LogicalPlan::Project {
                input: Box::new(LogicalPlan::DualScan),
                exprs,
                aliases: aliases.clone(),
                distinct: false,
                distinct_on: None,
                source_alias: None,
            });
        }
        Ok(LogicalPlan::balanced_union(plans, true))
    }

    /// Convert a SELECT to a logical plan
    #[inline(never)]
    fn select_to_plan(&self, select: Select) -> Result<LogicalPlan> {
        // Each relation of FROM is a level of the plan, below the one after it.
        let relations = select
            .from
            .iter()
            .fold(select.from.len(), |count, item| count.saturating_add(item.joins.len()));
        if relations > super::stmt_depth::levels_left() {
            return Err(crate::stack_guard::too_deep());
        }
        super::clause_checks::select(&select)?;
        // GH#29: each side of a set operation resolves against its own FROM.
        self.reset_top_scope();
        let from_and_joins: usize = select
            .from
            .len()
            .saturating_add(select.from.iter().map(|t| t.joins.len()).sum());
        if from_and_joins > MAX_PLAN_JOIN_DEPTH {
            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
        }
        self.record_plan_joins(select.from.len().saturating_sub(1))?;
        // Start with FROM clause
        let mut plan = if select.from.is_empty() {
            // SELECT without FROM (like SELECT 1+1)
            // Use DualScan as the input - it produces a single row with no columns
            LogicalPlan::DualScan
        } else if select.from.len() == 1 {
            self.table_with_joins_to_plan(
                select
                    .from
                    .first()
                    .ok_or_else(|| Error::query_execution("FROM clause is empty"))?,
            )?
        } else {
            // Multiple FROM tables: implicit cross-join (comma-join).
            // FROM t1, t2 WHERE t1.id = t2.id  ≡  FROM t1 CROSS JOIN t2 WHERE ...
            // WordPress uses this for _update_post_term_count.
            let mut cross = self.table_with_joins_to_plan(&select.from[0])?;
            #[allow(clippy::indexing_slicing)]
            for from_item in &select.from[1..] {
                let right = self.table_with_joins_to_plan(from_item)?;
                let explicit_lateral = matches!(
                    &from_item.relation,
                    TableFactor::Derived { lateral: true, .. } | TableFactor::Function { lateral: true, .. }
                );
                let is_lateral = explicit_lateral || Self::is_implicit_lateral_plan(&cross, &right);
                cross = LogicalPlan::Join {
                    left: Box::new(cross),
                    right: Box::new(right),
                    join_type: if is_lateral {
                        crate::sql::JoinType::Inner
                    } else {
                        crate::sql::JoinType::Cross
                    },
                    on: None,
                    lateral: is_lateral,
                };
            }
            cross
        };

        // Add WHERE clause as Filter
        if let Some(predicate) = select.selection {
            let filter_expr = self.expr_to_logical(&predicate)?;
            // GH#29 (V2): an unknown column in WHERE is 42703 at plan time.
            self.refuse_unresolved(std::slice::from_ref(&filter_expr), &[])?;
            plan = LogicalPlan::Filter {
                input: Box::new(plan),
                predicate: filter_expr,
            };
        }

        // Populate named window definitions from the WINDOW clause before processing
        // projections, so that OVER w references can be resolved during expression planning.
        if !select.named_window.is_empty() {
            self.populate_named_windows(&select.named_window)?;
        }

        // Check if we have aggregate functions (even without GROUP BY)
        // Collect from both SELECT and HAVING so all referenced aggregates are computed.
        let saved_probe_budgets = self.save_plan_budgets();
        let mut aggr_exprs = self.extract_aggregate_exprs(&select.projection)?;
        if let Some(having_expr) = &select.having {
            let having_logical = self.expr_to_logical(having_expr)?;
            Self::collect_aggregates_from_logical(&having_logical, &mut aggr_exprs);
        }
        self.restore_plan_budgets(saved_probe_budgets);
        let has_aggregates = !aggr_exprs.is_empty();
        // A GROUP BY without aggregate functions must still collapse each group to
        // a single row (e.g. `SELECT a, b FROM t GROUP BY a, b` is equivalent to
        // `SELECT DISTINCT a, b`). Route it through the aggregate path with empty
        // aggr_exprs so the grouped operator dedupes by the group key; otherwise
        // the GROUP BY is silently dropped and all base rows are returned
        // (checklist T8). Note this is NOT a blanket DISTINCT on the projection:
        // `SELECT a FROM t GROUP BY a, b` must emit one row per (a, b) group.
        let has_group_by = matches!(
            &select.group_by,
            sqlparser::ast::GroupByExpr::Expressions(exprs, _) if !exprs.is_empty()
        );

        // Handle GROUP BY or implicit aggregation (when aggregates are present without GROUP BY)
        if has_aggregates || has_group_by {
            let group_by = if let sqlparser::ast::GroupByExpr::Expressions(group_by_exprs, _) = &select.group_by {
                if !group_by_exprs.is_empty() {
                    let num_select_items = select.projection.len();
                    let group_by: Result<Vec<_>> = group_by_exprs
                        .iter()
                        .map(|expr| {
                            // Check if this is an ordinal position (literal integer)
                            if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = expr {
                                if let Ok(ordinal) = n.parse::<usize>() {
                                    if ordinal >= 1 && ordinal <= num_select_items {
                                        // Resolve to the Nth SELECT list expression (1-indexed)
                                        // Safety: ordinal validated in range 1..=num_select_items above
                                        #[allow(clippy::indexing_slicing)]
                                        let select_item = &select.projection[ordinal - 1];
                                        let resolved_expr = match select_item {
                                            SelectItem::UnnamedExpr(e) => e,
                                            SelectItem::ExprWithAlias { expr: e, .. } => e,
                                            _ => {
                                                return Err(Error::query_execution(format!(
                                                "GROUP BY position {} refers to a wildcard or unsupported select item",
                                                ordinal
                                            )))
                                            }
                                        };
                                        return self.expr_to_logical(resolved_expr);
                                    } else if ordinal >= 1 {
                                        return Err(Error::query_execution(format!(
                                            "GROUP BY position {} is not in select list (select list has {} columns)",
                                            ordinal, num_select_items
                                        )));
                                    }
                                }
                            }
                            self.expr_to_logical(expr)
                        })
                        .collect();
                    group_by?
                } else {
                    vec![]
                }
            } else {
                vec![]
            };
            // GH#29 (V3, c3 m2): a GROUP BY key may name a FROM column or an
            // explicit select-list alias (`SELECT a + b AS s … GROUP BY s`,
            // `SELECT v AS Grp … GROUP BY grp`); an alias key is folded to
            // the item's expression here, so what reaches the aggregate is
            // always a FROM-scope expression, and anything else is 42703 at
            // plan time. HAVING may NOT name an output alias (PostgreSQL):
            // 42703 at plan time, never a runtime miss.
            let group_by: Vec<LogicalExpr> = group_by
                .into_iter()
                .map(|key| self.fold_group_key_to_select_expr(key, &select.projection))
                .collect::<Result<Vec<_>>>()?;
            self.refuse_unresolved(&group_by, &[])?;

            // Extract HAVING clause if present
            let having = if let Some(having_expr) = &select.having {
                let having_logical = self.expr_to_logical(having_expr)?;
                self.refuse_unresolved(std::slice::from_ref(&having_logical), &[])?;
                Some(having_logical)
            } else {
                None
            };

            plan = LogicalPlan::Aggregate {
                input: Box::new(plan),
                group_by: group_by.clone(),
                aggr_exprs: aggr_exprs.clone(),
                having,
            };

            // Add a Project layer to evaluate post-aggregate expressions and apply aliases.
            // The Aggregate operator outputs: group_0, group_1, ..., agg_0, agg_1, ...
            // For each SELECT item, we rewrite the full expression tree so that:
            //   - AggregateFunction nodes become Column refs to agg_N
            //   - Column refs matching GROUP BY become Column refs to group_N
            // This allows expressions like SUM(a) + SUM(b), CAST(AVG(x) AS INT), etc.
            let saved_proj_budgets = self.save_plan_budgets();
            let (_proj_exprs, aliases, _from_wildcard) = self.select_items_to_exprs(&select.projection, &plan)?;
            self.restore_plan_budgets(saved_proj_budgets);
            let distinct = select.distinct.is_some();

            // Build rewritten projection expressions for each SELECT item
            let mut output_exprs = Vec::new();
            for item in &select.projection {
                match item {
                    SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                        let logical = self.expr_to_logical(expr)?;
                        // GH#29 (V1): validated BEFORE the rewrite turns
                        // references into `group_N` / `agg_N`.
                        self.refuse_unresolved(std::slice::from_ref(&logical), &[])?;
                        let rewritten = Self::rewrite_expr_replace_aggregates(&logical, &aggr_exprs, &group_by);
                        output_exprs.push(rewritten);
                    }
                    SelectItem::Wildcard(_) => {
                        // Expand wildcard: group columns + aggregate columns
                        for (i, _) in group_by.iter().enumerate() {
                            output_exprs.push(LogicalExpr::Column {
                                table: None,
                                name: format!("group_{}", i),
                            });
                        }
                        for (i, _) in aggr_exprs.iter().enumerate() {
                            output_exprs.push(LogicalExpr::Column {
                                table: None,
                                name: format!("agg_{}", i),
                            });
                        }
                    }
                    SelectItem::QualifiedWildcard(object_name, _) => {
                        // GH#29: `a.*` under GROUP BY expands to a's columns
                        // (previously it fell into a catch-all that emitted ONE
                        // NULL against N aliases). Each expanded column is
                        // rewritten exactly as a written column would be; a
                        // non-grouped column then fails as a written one does.
                        for (expanded, _name) in self.expand_qualified_wildcard(object_name, &plan)? {
                            output_exprs.push(Self::rewrite_expr_replace_aggregates(&expanded, &aggr_exprs, &group_by));
                        }
                    }
                }
            }

            plan = LogicalPlan::Project {
                input: Box::new(plan),
                exprs: output_exprs,
                aliases,
                distinct,
                distinct_on: None,
                source_alias: None,
            };
        } else {
            // No aggregates - just add projection (SELECT columns)
            let (mut exprs, aliases, from_wildcard) = self.select_items_to_exprs(&select.projection, &plan)?;
            for (expr, expanded) in exprs.iter().zip(from_wildcard.iter().copied()) {
                if !expanded {
                    self.refuse_unresolved(std::slice::from_ref(expr), &[])?;
                }
            }
            Self::lower_projection_srfs(&mut plan, &mut exprs);

            // Handle DISTINCT and DISTINCT ON
            let (distinct, distinct_on) = match &select.distinct {
                None => (false, None),
                Some(sqlparser::ast::Distinct::Distinct) => (true, None),
                Some(sqlparser::ast::Distinct::On(on_exprs)) => {
                    // DISTINCT ON (expr1, expr2, ...): resolve 1-based ordinals and bare
                    // SELECT target-list aliases not in the FROM scope to their underlying
                    // projected expressions so ProjectOperator evaluates them on input rows.
                    let input_schema = Self::runtime_stamped_schema(&plan);
                    let mut on_parsed = Vec::with_capacity(on_exprs.len());
                    for e in on_exprs {
                        if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = e {
                            if let Some(target_expr) = n
                                .parse::<usize>()
                                .ok()
                                .and_then(|ord| ord.checked_sub(1))
                                .and_then(|idx| exprs.get(idx))
                            {
                                on_parsed.push(target_expr.clone());
                                continue;
                            }
                        }
                        let logical = self.expr_to_logical(e)?;
                        on_parsed.push(Self::rewrite_distinct_on_below_projection(
                            logical,
                            &exprs,
                            &aliases,
                            &input_schema,
                        ));
                    }
                    (true, Some(on_parsed))
                }
            };

            plan = LogicalPlan::Project {
                input: Box::new(plan),
                exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias: None,
            };
        }

        // Clean up named window definitions after processing the SELECT
        self.clear_named_windows();

        Ok(plan)
    }

    /// Convert TableWithJoins to a plan
    #[inline(never)]
    fn table_with_joins_to_plan(&self, table_with_joins: &TableWithJoins) -> Result<LogicalPlan> {
        if table_with_joins.joins.len() > MAX_PLAN_JOIN_DEPTH {
            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
        }
        self.record_plan_joins(table_with_joins.joins.len())?;
        // Start with the main table
        let mut plan = self.table_factor_to_plan(&table_with_joins.relation)?;

        // Process joins
        for join in &table_with_joins.joins {
            let right = self.table_factor_to_plan(&join.relation)?;

            // Check if this is a LATERAL join (explicit LATERAL or table function referencing left)
            let is_lateral = matches!(
                &join.relation,
                TableFactor::Derived { lateral: true, .. } | TableFactor::Function { lateral: true, .. }
            ) || Self::is_implicit_lateral_plan(&plan, &right);

            let join_type = match &join.join_operator {
                JoinOperator::Inner(_) => JoinType::Inner,
                JoinOperator::LeftOuter(_) => JoinType::Left,
                JoinOperator::RightOuter(_) => JoinType::Right,
                JoinOperator::FullOuter(_) => JoinType::Full,
                JoinOperator::CrossJoin => JoinType::Cross,
                _ => return Err(Error::query_execution("Join type not supported")),
            };

            // GH#29 (c6 half 1, kept by c10): `NATURAL JOIN` and
            // `JOIN … USING (…)` are lowered to one equality per shared
            // column, BOTH operands UNQUALIFIED. `USING` was not lowered at
            // all before this (it fell to `_ => None`, i.e. a cross join).
            // What makes the generated term an equi join is the key binder's
            // rule that an all-unqualified `=` term is assigned in the
            // natural order — lhs to the left input, rhs to the right
            // (`bind_join_key_term`); candidate 5 declined that shape as an
            // alias collision, the key came out empty and both bare operands
            // then resolved to the LEFT input's slot, i.e. the tautology
            // `left.id = left.id` and a cartesian product.
            let constraint = match &join.join_operator {
                JoinOperator::Inner(constraint)
                | JoinOperator::LeftOuter(constraint)
                | JoinOperator::RightOuter(constraint)
                | JoinOperator::FullOuter(constraint) => Some(constraint),
                _ => None,
            };

            let on = match constraint {
                Some(JoinConstraint::On(expr)) => {
                    let on_expr = self.expr_to_logical(expr)?;
                    // GH#29 (V1): both sides are in scope by now.
                    self.refuse_unresolved(std::slice::from_ref(&on_expr), &[])?;
                    Some(on_expr)
                }
                Some(JoinConstraint::Natural) => {
                    let names = Self::natural_join_columns(&plan, &right)?;
                    Self::common_column_join_condition(&names)
                }
                Some(JoinConstraint::Using(idents)) => {
                    let names = Self::using_join_columns(&plan, &right, idents)?;
                    Self::common_column_join_condition(&names)
                }
                Some(JoinConstraint::None) | None => None,
            };

            plan = LogicalPlan::Join {
                left: Box::new(plan),
                right: Box::new(right),
                join_type,
                on,
                lateral: is_lateral,
            };
        }

        Ok(plan)
    }

    /// Column names a `NATURAL` join equates: every name the two inputs
    /// share, in the left input's order, each name once (GH#29 c6).
    fn natural_join_columns(left: &LogicalPlan, right: &LogicalPlan) -> Result<Vec<(String, String)>> {
        let left_schema = left.schema();
        let right_schema = right.schema();
        let mut names: Vec<(String, String)> = Vec::new();
        for column in &left_schema.columns {
            if right_schema.columns.iter().any(|rc| rc.name == column.name)
                && !names.iter().any(|(left_name, _)| *left_name == column.name)
            {
                names.push((column.name.clone(), column.name.clone()));
            }
        }
        if names.is_empty() {
            return Err(Error::query_execution(
                "NATURAL JOIN requires at least one common column between tables",
            ));
        }
        Ok(names)
    }

    /// Column names a `JOIN … USING (…)` equates, in the order written, each
    /// once, paired with the spelling each side actually carries (GH#29 c6).
    /// A name either side does not carry is 42703, as in PostgreSQL.
    fn using_join_columns(
        left: &LogicalPlan,
        right: &LogicalPlan,
        idents: &[sqlparser::ast::Ident],
    ) -> Result<Vec<(String, String)>> {
        let left_schema = left.schema();
        let right_schema = right.schema();
        let mut names: Vec<(String, String)> = Vec::new();
        for ident in idents {
            let written = Self::normalize_ident(ident);
            let (Some(left_name), Some(right_name)) = (
                Self::schema_column_spelling(&left_schema, &written),
                Self::schema_column_spelling(&right_schema, &written),
            ) else {
                return Err(super::scope::undefined_column(None, &written));
            };
            if !names.iter().any(|(existing, _)| *existing == left_name) {
                names.push((left_name, right_name));
            }
        }
        if names.is_empty() {
            return Err(Error::query_execution("JOIN ... USING requires at least one column"));
        }
        Ok(names)
    }

    /// The spelling `schema` carries for `name`: the exact match first, then
    /// the ASCII-case-folded one (a column declared with a quoted mixed-case
    /// name, referenced unquoted).
    fn schema_column_spelling(schema: &Schema, name: &str) -> Option<String> {
        schema
            .columns
            .iter()
            .find(|column| column.name == name)
            .or_else(|| {
                schema
                    .columns
                    .iter()
                    .find(|column| column.name.eq_ignore_ascii_case(name))
            })
            .map(|column| column.name.clone())
    }

    /// `c = c AND …` for the shared columns of a `NATURAL` join or a
    /// `JOIN … USING (…)`: one equality per shared column, BOTH operands
    /// UNQUALIFIED (GH#29 c10).
    ///
    /// Bare operands ARE the design. `bind_join_key_term`
    /// (`crate::sql::executor::join`) assigns an `=` term whose operands are
    /// all unqualified in the NATURAL order — left operand to the left input,
    /// right operand to the right input — which is exactly this term's
    /// meaning, and that is what makes a `NATURAL`/`USING` join an equi join
    /// instead of the cartesian product candidate 5 produced.
    ///
    /// Candidate 6 additionally QUALIFIED each operand with the relation it
    /// came from. That design is REMOVED. Because this engine does not merge
    /// the shared output column of a `NATURAL`/`USING` join — it projects
    /// `(id, a, id, b)` where PostgreSQL projects `(id, a, b)`, a separate
    /// contract move — every site downstream then had to re-derive WHICH
    /// duplicate was the merged one, and each such site either refused legal
    /// SQL (a CTE, view or derived table over a `NATURAL` join) or keyed the
    /// wrong contributor. With bare operands nothing downstream has a
    /// qualifier to interpret.
    fn common_column_join_condition(names: &[(String, String)]) -> Option<LogicalExpr> {
        let mut condition: Option<LogicalExpr> = None;
        for (left_name, right_name) in names {
            let eq_expr = LogicalExpr::BinaryExpr {
                left: Box::new(LogicalExpr::Column {
                    table: None,
                    name: left_name.clone(),
                }),
                op: super::BinaryOperator::Eq,
                right: Box::new(LogicalExpr::Column {
                    table: None,
                    name: right_name.clone(),
                }),
            };
            condition = Some(match condition {
                Some(cond) => LogicalExpr::BinaryExpr {
                    left: Box::new(cond),
                    op: super::BinaryOperator::And,
                    right: Box::new(eq_expr),
                },
                None => eq_expr,
            });
        }
        condition
    }

    /// Extract function arguments from `TableFunctionArgs` to `Vec<LogicalExpr>`
    fn extract_table_function_args(
        &self,
        function_name: &str,
        tf_args: &sqlparser::ast::TableFunctionArgs,
    ) -> Result<Vec<LogicalExpr>> {
        self.extract_function_arg_slice(function_name, &tf_args.args)
    }

    fn extract_function_arg_slice(
        &self,
        function_name: &str,
        raw_args: &[sqlparser::ast::FunctionArg],
    ) -> Result<Vec<LogicalExpr>> {
        if let Some((stored_fn, _)) = super::procedural::srf::lookup_user_function(function_name) {
            return super::procedural::srf::resolve_routine_call_args(
                function_name,
                &stored_fn.params,
                raw_args,
                |e| self.expr_to_logical(e),
            );
        }
        if super::procedural::srf::is_show_routine_table_function(function_name) {
            return raw_args
                .iter()
                .map(|arg| match arg {
                    sqlparser::ast::FunctionArg::Unnamed(sqlparser::ast::FunctionArgExpr::Expr(e)) => {
                        self.expr_to_logical(e)
                    }
                    _ => Err(Error::query_execution("Invalid routine metadata argument")),
                })
                .collect();
        }
        super::table_func_args::resolve_table_function_args(function_name, raw_args, |e| self.expr_to_logical(e))
    }

    fn resolve_function_args_list(
        &self,
        fun_name: &str,
        raw_args: &[sqlparser::ast::FunctionArg],
        allow_wildcard: bool,
        shard_own_typed: bool,
    ) -> Result<Vec<LogicalExpr>> {
        use sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArgOperator};

        let has_named = raw_args.iter().any(|arg| !matches!(arg, FunctionArg::Unnamed(_)));
        if !has_named {
            let mut out = Vec::with_capacity(raw_args.len());
            for arg in raw_args {
                match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                        if shard_own_typed {
                            if let Some(lit) = crate::shard::hash::lower_untyped_decimal_arg(expr) {
                                out.push(lit);
                                continue;
                            }
                        }
                        out.push(self.expr_to_logical(expr)?);
                    }
                    FunctionArg::Unnamed(FunctionArgExpr::Wildcard) if allow_wildcard => {
                        out.push(LogicalExpr::Wildcard);
                    }
                    FunctionArg::Unnamed(_) => {
                        return Err(Error::query_execution("Complex function args not supported"));
                    }
                    _ => unreachable!(),
                }
            }
            return Ok(out);
        }

        let lower = fun_name.to_ascii_lowercase();
        let bare = lower.strip_prefix("pg_catalog.").unwrap_or(&lower);
        let bare_public = bare.strip_prefix("public.").unwrap_or(bare);

        if let Some(spec) = Self::builtin_named_param_spec(bare) {
            let mut slots: Vec<Option<LogicalExpr>> = vec![None; spec.len()];
            let mut seen_named = false;
            let mut pos_idx = 0usize;
            for arg in raw_args {
                match arg {
                    FunctionArg::Unnamed(arg_expr) => {
                        if seen_named {
                            return Err(Error::sql_state(
                                "42601",
                                format!("{bare}(): positional argument cannot follow named argument"),
                            ));
                        }
                        if pos_idx >= spec.len() {
                            return Err(Error::sql_state(
                                "42883",
                                format!("{bare}() accepts at most {} arguments", spec.len()),
                            ));
                        }
                        let expr = match arg_expr {
                            FunctionArgExpr::Expr(e) => self.expr_to_logical(e)?,
                            FunctionArgExpr::Wildcard if allow_wildcard => LogicalExpr::Wildcard,
                            _ => return Err(Error::query_execution("Complex function args not supported")),
                        };
                        if let Some(slot) = slots.get_mut(pos_idx) {
                            *slot = Some(expr);
                        }
                        pos_idx += 1;
                    }
                    FunctionArg::Named {
                        name,
                        arg: arg_expr,
                        operator,
                    } => {
                        seen_named = true;
                        if !matches!(
                            operator,
                            FunctionArgOperator::RightArrow | FunctionArgOperator::Assignment
                        ) {
                            return Err(Error::sql_state(
                                "42601",
                                format!("{bare}(): unsupported named-argument operator '{operator}'"),
                            ));
                        }
                        let idx = Self::find_builtin_named_slot(bare, spec, &name.value)?;
                        if slots.get(idx).is_some_and(Option::is_some) {
                            return Err(Error::sql_state(
                                "42601",
                                format!("{bare}(): argument \"{}\" specified more than once", name.value),
                            ));
                        }
                        let expr = match arg_expr {
                            FunctionArgExpr::Expr(e) => self.expr_to_logical(e)?,
                            _ => return Err(Error::query_execution("Complex function args not supported")),
                        };
                        if let Some(slot) = slots.get_mut(idx) {
                            *slot = Some(expr);
                        }
                    }
                    FunctionArg::ExprNamed {
                        name,
                        arg: arg_expr,
                        operator,
                    } => {
                        seen_named = true;
                        if !matches!(
                            operator,
                            FunctionArgOperator::RightArrow | FunctionArgOperator::Assignment
                        ) {
                            return Err(Error::sql_state(
                                "42601",
                                format!("{bare}(): unsupported named-argument operator '{operator}'"),
                            ));
                        }
                        let target_name = match name {
                            Expr::Identifier(ident) => ident.value.as_str(),
                            other => {
                                return Err(Error::sql_state(
                                    "42601",
                                    format!("{bare}(): invalid named argument '{other}'"),
                                ));
                            }
                        };
                        let idx = Self::find_builtin_named_slot(bare, spec, target_name)?;
                        if slots.get(idx).is_some_and(Option::is_some) {
                            return Err(Error::sql_state(
                                "42601",
                                format!("{bare}(): argument \"{target_name}\" specified more than once"),
                            ));
                        }
                        let expr = match arg_expr {
                            FunctionArgExpr::Expr(e) => self.expr_to_logical(e)?,
                            _ => return Err(Error::query_execution("Complex function args not supported")),
                        };
                        if let Some(slot) = slots.get_mut(idx) {
                            *slot = Some(expr);
                        }
                    }
                }
            }
            let last_provided = slots.iter().rposition(Option::is_some);
            let limit = match last_provided {
                Some(last) => last + 1,
                None => 0,
            };
            let mut out = Vec::with_capacity(limit);
            for (idx, (param_names, default_fn)) in spec.iter().enumerate() {
                if let Some(expr) = slots.get_mut(idx).and_then(Option::take) {
                    out.push(expr);
                } else if idx < limit {
                    if let Some(def) = default_fn {
                        out.push(def());
                    } else {
                        let arg_label = param_names.first().copied().unwrap_or("arg");
                        return Err(Error::sql_state(
                            "42883",
                            format!("function {bare}() missing required argument \"{arg_label}\""),
                        ));
                    }
                }
            }
            return Ok(out);
        }

        if let Some((stored_fn, _)) = super::procedural::srf::lookup_user_function(bare_public) {
            return super::procedural::srf::resolve_routine_call_args(bare_public, &stored_fn.params, raw_args, |e| {
                self.expr_to_logical(e)
            });
        }

        Err(Error::sql_state(
            "42883",
            format!("function {fun_name}() does not support named argument notation"),
        ))
    }

    fn find_builtin_named_slot(
        fun_name: &str,
        spec: &[(&[&str], Option<fn() -> LogicalExpr>)],
        arg_name: &str,
    ) -> Result<usize> {
        spec.iter()
            .position(|(names, _)| names.iter().any(|n| n.eq_ignore_ascii_case(arg_name)))
            .ok_or_else(|| {
                Error::sql_state(
                    "42883",
                    format!("function {fun_name}() has no parameter named \"{arg_name}\""),
                )
            })
    }

    fn builtin_named_param_spec(
        bare_lower: &str,
    ) -> Option<&'static [(&'static [&'static str], Option<fn() -> LogicalExpr>)]> {
        fn lit_true() -> LogicalExpr {
            LogicalExpr::Literal(Value::Boolean(true))
        }
        fn lit_false() -> LogicalExpr {
            LogicalExpr::Literal(Value::Boolean(false))
        }
        fn lit_zero() -> LogicalExpr {
            LogicalExpr::Literal(Value::Int4(0))
        }
        fn lit_one() -> LogicalExpr {
            LogicalExpr::Literal(Value::Int4(1))
        }
        fn lit_empty() -> LogicalExpr {
            LogicalExpr::Literal(Value::String(String::new()))
        }
        fn lit_json_empty() -> LogicalExpr {
            LogicalExpr::Literal(Value::Json("{}".to_string()))
        }

        static PARSE_IDENT: &[(&[&str], Option<fn() -> LogicalExpr>)] = &[
            (&["qualified_identifier", "str", "ident"], None),
            (&["strict"], Some(lit_true)),
        ];
        static PG_INPUT_VALID: &[(&[&str], Option<fn() -> LogicalExpr>)] =
            &[(&["str", "source", "input"], None), (&["type_name", "type"], None)];
        static MAKE_DATE: &[(&[&str], Option<fn() -> LogicalExpr>)] =
            &[(&["year"], None), (&["month"], None), (&["day"], None)];
        static MAKE_TIME: &[(&[&str], Option<fn() -> LogicalExpr>)] =
            &[(&["hour"], None), (&["min"], None), (&["sec"], None)];
        static MAKE_TS: &[(&[&str], Option<fn() -> LogicalExpr>)] = &[
            (&["year"], None),
            (&["month"], None),
            (&["day"], None),
            (&["hour"], None),
            (&["min"], None),
            (&["sec"], None),
        ];
        static SET_CONFIG: &[(&[&str], Option<fn() -> LogicalExpr>)] = &[
            (&["setting_name"], None),
            (&["new_value"], None),
            (&["is_local"], Some(lit_false)),
        ];
        static JSONPATH_FN: &[(&[&str], Option<fn() -> LogicalExpr>)] = &[
            (&["target"], None),
            (&["path"], None),
            (&["vars"], Some(lit_json_empty)),
            (&["silent"], Some(lit_false)),
        ];
        static REGEXP_COUNT: &[(&[&str], Option<fn() -> LogicalExpr>)] = &[
            (&["string", "source", "text"], None),
            (&["pattern"], None),
            (&["start"], Some(lit_one)),
            (&["flags"], Some(lit_empty)),
        ];
        static REGEXP_SUBSTR: &[(&[&str], Option<fn() -> LogicalExpr>)] = &[
            (&["string", "source", "text"], None),
            (&["pattern"], None),
            (&["start"], Some(lit_one)),
            (&["n", "occurrence"], Some(lit_one)),
            (&["flags"], Some(lit_empty)),
            (&["subexpr"], Some(lit_zero)),
        ];
        static REGEXP_INSTR: &[(&[&str], Option<fn() -> LogicalExpr>)] = &[
            (&["string", "source", "text"], None),
            (&["pattern"], None),
            (&["start"], Some(lit_one)),
            (&["n", "occurrence"], Some(lit_one)),
            (&["endoption"], Some(lit_zero)),
            (&["flags"], Some(lit_empty)),
            (&["subexpr"], Some(lit_zero)),
        ];
        static WIDTH_BUCKET: &[(&[&str], Option<fn() -> LogicalExpr>)] = &[
            (&["operand"], None),
            (&["low", "b1"], None),
            (&["high", "b2"], None),
            (&["count"], None),
        ];
        static STRING_AGG: &[(&[&str], Option<fn() -> LogicalExpr>)] =
            &[(&["val", "value"], None), (&["delimiter", "sep", "separator"], None)];
        match bare_lower {
            "parse_ident" => Some(PARSE_IDENT),
            "pg_input_is_valid" | "pg_input_error_info" => Some(PG_INPUT_VALID),
            "make_date" => Some(MAKE_DATE),
            "make_time" => Some(MAKE_TIME),
            "make_timestamp" => Some(MAKE_TS),
            "set_config" => Some(SET_CONFIG),
            "jsonb_path_exists"
            | "jsonb_path_match"
            | "jsonb_path_query"
            | "jsonb_path_query_array"
            | "jsonb_path_query_first" => Some(JSONPATH_FN),
            "regexp_count" => Some(REGEXP_COUNT),
            "regexp_substr" => Some(REGEXP_SUBSTR),
            "regexp_instr" => Some(REGEXP_INSTR),
            "width_bucket" => Some(WIDTH_BUCKET),
            "string_agg" | "group_concat" => Some(STRING_AGG),
            _ => None,
        }
    }

    fn build_table_function_plan(
        &self,
        lower_name: String,
        logical_args: Vec<LogicalExpr>,
        alias: Option<&sqlparser::ast::TableAlias>,
        with_ordinality: bool,
    ) -> Result<LogicalPlan> {
        let table_alias = alias.map(|a| Self::normalize_ident(&a.name));
        let mut typed_cols: Vec<(String, DataType)> = Vec::new();
        if let Some(a) = alias {
            if !a.columns.is_empty() && a.columns.iter().all(|c| c.data_type.is_some()) {
                for col_def in &a.columns {
                    if let Some(ref sql_dt) = col_def.data_type {
                        let dt = self.sql_data_type_to_data_type(sql_dt)?;
                        typed_cols.push((Self::normalize_ident(&col_def.name), dt));
                    }
                }
            }
        }
        let single_col_alias = if typed_cols.is_empty() {
            alias
                .and_then(|a| (a.columns.len() == 1).then(|| a.columns.first()).flatten())
                .map(|c| c.name.value.clone())
        } else {
            None
        };
        let encoded_col_alias =
            super::procedural::srf::encode_column_alias(single_col_alias, &typed_cols, with_ordinality);
        let plan = LogicalPlan::TableFunction {
            function_name: lower_name,
            args: logical_args,
            alias: table_alias,
            column_alias: encoded_col_alias,
        };
        if typed_cols.is_empty() {
            let base_col_count = plan.schema().columns.len().saturating_sub(usize::from(with_ordinality));
            if let Some(a) = alias.filter(|a| a.columns.len() > 1 || (a.columns.len() == 1 && base_col_count > 1)) {
                let column_list: Vec<String> = a.columns.iter().map(|c| Self::normalize_ident(&c.name)).collect();
                return Self::stamp_derived_plan(plan, &Self::normalize_ident(&a.name), &column_list);
            }
        }
        Ok(plan)
    }

    /// `FROM f(args)` for a scalar `f`: one row, one column holding the value.
    /// As in PostgreSQL the column is named by the column alias (`AS x(c)`),
    /// else by the table alias (`AS x`), else by the function; the relation by
    /// the table alias, else by the function.
    fn scalar_function_in_from(
        &self,
        name: &sqlparser::ast::ObjectName,
        tf_args: &sqlparser::ast::TableFunctionArgs,
        alias: Option<&sqlparser::ast::TableAlias>,
    ) -> Result<LogicalPlan> {
        use sqlparser::ast::{Expr as SqlExpr, Function, FunctionArgumentList, FunctionArguments};
        let function_name = name
            .0
            .last()
            .map(|ident| ident.value.to_lowercase())
            .unwrap_or_default();
        let call = SqlExpr::Function(Function {
            name: name.clone(),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment: None,
                args: tf_args.args.clone(),
                clauses: Vec::new(),
            }),
            filter: None,
            null_treatment: None,
            over: None,
            within_group: Vec::new(),
        });
        let value = self.expr_to_logical(&call)?;
        if matches!(
            value,
            LogicalExpr::AggregateFunction { .. } | LogicalExpr::WindowFunction { .. }
        ) {
            return Err(Error::query_execution(format!(
                "aggregate function {function_name}() cannot be used in FROM"
            )));
        }
        let relation = alias
            .map(|alias| Self::normalize_ident(&alias.name))
            .unwrap_or_else(|| function_name.clone());
        let column = alias
            .and_then(|alias| alias.columns.first())
            .map(|column| column.name.value.clone())
            .unwrap_or_else(|| relation.clone());
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::DualScan),
            exprs: vec![value],
            aliases: vec![column],
            distinct: false,
            distinct_on: None,
            source_alias: None,
        };
        Self::stamp_derived_plan(plan, &relation, &[])
    }

    /// Check if a table name is a known table-valued function (built-in, SHOW routine, or user SRF/composite-OUT)
    fn is_table_function(name: &str) -> bool {
        let lower = name.to_lowercase();
        matches!(
            lower.as_str(),
            "generate_series"
                | "unnest"
                | "pg_listening_channels"
                | "json_each"
                | "json_each_text"
                | "jsonb_each"
                | "jsonb_each_text"
                | "jsonb_path_query"
                | "pg_input_error_info"
                | "pg_partition_tree"
                | "pg_partition_ancestors"
                | "__hdb_json_table"
                | "json_table"
        ) || crate::sql::branch_diff_functions::is_branch_diff_function(&lower)
            || crate::sql::hybrid_search_fn::is_hybrid_search_function(&lower)
            || crate::sql::graph_functions::is_graph_table_function(&lower)
            || crate::sql::index_recommender::is_recommender_table_function(&lower)
            || super::procedural::srf::is_show_routine_table_function(&lower)
            || super::procedural::srf::lookup_user_function(&lower).is_some_and(|(_, meta)| {
                meta.return_shape.is_set_returning()
                    || matches!(
                        meta.return_shape,
                        super::procedural::meta::RoutineReturnShape::CompositeOut(_)
                    )
                    || matches!(
                        meta.return_shape,
                        super::procedural::meta::RoutineReturnShape::CompositeType(ref tbl_name)
                            if crate::sql::sequences::current_engine().is_some_and(|eng| {
                                super::procedural::srf::resolve_composite_or_relation_columns(&eng, tbl_name).is_some()
                            })
                    )
            })
    }

    /// True if `right` is a `TableFunction` (or stamped `Project` over `TableFunction`)
    /// whose argument expressions reference any column or table alias of `left`.
    fn is_implicit_lateral_plan(left: &LogicalPlan, right: &LogicalPlan) -> bool {
        let tf_args = match right {
            LogicalPlan::TableFunction { args, .. } => Some(args.as_slice()),
            LogicalPlan::Project { input, .. } => match input.as_ref() {
                LogicalPlan::TableFunction { args, .. } => Some(args.as_slice()),
                _ => None,
            },
            _ => None,
        };
        let Some(args) = tf_args else {
            return false;
        };
        let left_schema = left.schema();
        let mut left_quals = std::collections::HashSet::new();
        Self::collect_plan_qualifiers_for_lateral(left, &mut left_quals);

        args.iter().any(|expr| {
            let mut refs_left = false;
            let _ = super::evaluator::map_column_refs(expr.clone(), &mut |table, col_name| {
                let matched = match table.as_deref() {
                    Some(q) => {
                        left_schema.get_qualified_column_index(Some(q), &col_name).is_some()
                            || (left_quals.contains(&q.to_ascii_lowercase())
                                && left_schema
                                    .columns
                                    .iter()
                                    .any(|c| c.name.eq_ignore_ascii_case(&col_name)))
                    }
                    None => left_schema
                        .columns
                        .iter()
                        .any(|c| c.name.eq_ignore_ascii_case(&col_name)),
                };
                if matched {
                    refs_left = true;
                }
                LogicalExpr::Column { table, name: col_name }
            });
            refs_left
        })
    }

    fn collect_plan_qualifiers_for_lateral(plan: &LogicalPlan, quals: &mut std::collections::HashSet<String>) {
        let mut stack = vec![plan];
        while let Some(node) = stack.pop() {
            match node {
                LogicalPlan::Scan { table_name, alias, .. } | LogicalPlan::FilteredScan { table_name, alias, .. } => {
                    quals.insert(table_name.to_ascii_lowercase());
                    if let Some((_, bare)) = table_name.rsplit_once('.') {
                        quals.insert(bare.to_ascii_lowercase());
                    }
                    if let Some(a) = alias {
                        quals.insert(a.to_ascii_lowercase());
                    }
                }
                LogicalPlan::TableFunction {
                    function_name, alias, ..
                } => {
                    quals.insert(function_name.to_ascii_lowercase());
                    if let Some(a) = alias {
                        quals.insert(a.to_ascii_lowercase());
                    }
                }
                LogicalPlan::Project {
                    input, source_alias, ..
                } => {
                    if let Some(a) = source_alias {
                        quals.insert(a.to_ascii_lowercase());
                    }
                    stack.push(input);
                }
                LogicalPlan::Filter { input, .. }
                | LogicalPlan::Aggregate { input, .. }
                | LogicalPlan::Sort { input, .. }
                | LogicalPlan::Limit { input, .. }
                | LogicalPlan::LockRows { input, .. } => {
                    stack.push(input);
                }
                LogicalPlan::Join { left, right, .. } => {
                    stack.push(left);
                    stack.push(right);
                }
                _ => {}
            }
        }
    }

    /// Lower top-level set-returning function calls in `SELECT` projections
    /// (`SELECT id, my_srf(n) FROM t` or `SELECT generate_series(1, 3)`) into
    /// `LATERAL` `TableFunction` joins (PostgreSQL 10+ SRF-in-SELECT semantics).
    fn lower_projection_srfs(plan: &mut LogicalPlan, exprs: &mut [LogicalExpr]) {
        for (idx, expr) in exprs.iter_mut().enumerate() {
            let LogicalExpr::ScalarFunction { fun, args } = expr else {
                continue;
            };
            let lower_fun = Self::canonical_table_function_name(fun);
            let is_srf = matches!(lower_fun.as_str(), "generate_series" | "unnest" | "jsonb_path_query")
                || super::procedural::srf::lookup_user_function(&lower_fun)
                    .is_some_and(|(_, meta)| meta.return_shape.is_set_returning());
            if !is_srf {
                continue;
            }
            let srf_alias = format!("hdb_proj_srf_{idx}");
            let srf_col = format!("hdb_proj_col_{idx}");
            let tf_plan = LogicalPlan::TableFunction {
                function_name: lower_fun,
                args: args.clone(),
                alias: Some(srf_alias.clone()),
                column_alias: super::procedural::srf::encode_column_alias(Some(srf_col), &[], false),
            };
            let tf_schema = tf_plan.schema();
            if matches!(plan, LogicalPlan::DualScan) {
                *plan = tf_plan;
            } else {
                let prev = std::mem::replace(plan, LogicalPlan::DualScan);
                *plan = LogicalPlan::Join {
                    left: Box::new(prev),
                    right: Box::new(tf_plan),
                    join_type: JoinType::Inner,
                    on: None,
                    lateral: true,
                };
            }
            if tf_schema.columns.len() <= 1 {
                let col_name = tf_schema
                    .columns
                    .first()
                    .map_or_else(|| format!("hdb_proj_col_{idx}"), |c| c.name.clone());
                *expr = LogicalExpr::Column {
                    table: Some(srf_alias),
                    name: col_name,
                };
            } else {
                let mut concat_args = Vec::with_capacity(tf_schema.columns.len() * 2 + 1);
                concat_args.push(LogicalExpr::Literal(Value::String("(".to_string())));
                for (c_idx, col) in tf_schema.columns.iter().enumerate() {
                    if c_idx > 0 {
                        concat_args.push(LogicalExpr::Literal(Value::String(",".to_string())));
                    }
                    concat_args.push(LogicalExpr::Column {
                        table: Some(srf_alias.clone()),
                        name: col.name.clone(),
                    });
                }
                concat_args.push(LogicalExpr::Literal(Value::String(")".to_string())));
                *expr = LogicalExpr::ScalarFunction {
                    fun: "concat".to_string(),
                    args: concat_args,
                };
            }
        }
    }

    /// GH#40: `pg_catalog.pg_listening_channels()` (and any schema-scoped
    /// spelling of the bare name) is the catalog function itself.
    fn canonical_table_function_name(name: &str) -> String {
        let lower = name.to_lowercase();
        match lower.rsplit_once('.') {
            Some((_, "pg_listening_channels")) => "pg_listening_channels".to_string(),
            Some(("pg_catalog", "jsonb_path_query")) => "jsonb_path_query".to_string(),
            Some(("pg_catalog", "pg_input_error_info")) => "pg_input_error_info".to_string(),
            Some(("pg_catalog", "pg_partition_tree")) => "pg_partition_tree".to_string(),
            Some(("pg_catalog", "pg_partition_ancestors")) => "pg_partition_ancestors".to_string(),
            _ => lower,
        }
    }

    /// Convert a TableFactor to a plan and record its range entry (GH#29).
    /// The wrapper runs after whichever return path of the inner function
    /// produced the plan, so every FROM shape is recorded in one place.
    fn table_factor_to_plan(&self, table_factor: &TableFactor) -> Result<LogicalPlan> {
        crate::stack_guard::check()?;
        let plan = self.table_factor_to_plan_inner(table_factor)?;
        // TAKE, never peek: the flag is cleared here so the next FROM item of
        // the same clause cannot inherit it (GH#29 c12, M1/M2/M3).
        let written_select_list = self.take_written_select_list_of_factor();
        self.record_range_entry(table_factor, &plan, written_select_list);
        Ok(plan)
    }

    /// The body of [`Self::table_factor_to_plan`]. Table aliases are
    /// normalised where they are declared (`FROM t AS T1` declares `t1`, a
    /// quoted alias is kept as written) so the reference `T1.id`, which the
    /// planner already case-folds, can meet them with an exact compare.
    /// COLUMN aliases (`g(i)`) are NOT folded: they are RowDescription names.
    fn table_factor_to_plan_inner(&self, table_factor: &TableFactor) -> Result<LogicalPlan> {
        match table_factor {
            TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                with_ordinality,
                ..
            } => {
                let table_name = self.resolve_table_ref(name);

                // Check if this is a table-valued function call (e.g., generate_series(1, 10) or user SRF)
                if let Some(tf_args) = args {
                    let raw_fn_name = Self::canonical_table_function_name(&Self::normalize_object_name(name));
                    let lower_name = if Self::is_table_function(&raw_fn_name)
                        || super::procedural::srf::is_user_table_function(&raw_fn_name)
                    {
                        raw_fn_name
                    } else {
                        Self::canonical_table_function_name(&table_name)
                    };
                    if Self::is_table_function(&lower_name)
                        || (*with_ordinality && super::procedural::srf::is_user_table_function(&lower_name))
                    {
                        let logical_args = self.extract_table_function_args(&lower_name, tf_args)?;
                        return self.build_table_function_plan(
                            lower_name,
                            logical_args,
                            alias.as_ref(),
                            *with_ordinality,
                        );
                    }
                }

                // Check if this is a CTE reference first
                if let Some(cte_schema) = self.get_cte_schema(&table_name) {
                    // This is a CTE reference - create a Scan with the CTE schema
                    // The executor will handle looking up the CTE data
                    let table_alias = alias.as_ref().map(|a| Self::normalize_ident(&a.name));
                    // GH#29 (c12, M1/M3): carry the CTE's select-list shape to
                    // the range entry. Read from the SAME map the schema came
                    // from, so the two can never disagree.
                    self.set_written_select_list_of_factor(self.cte_writes_out_its_select_list(&table_name));
                    return Ok(LogicalPlan::Scan {
                        table_name,
                        alias: table_alias,
                        schema: cte_schema,
                        projection: None,
                        as_of: None, // CTEs don't support time-travel
                    });
                }

                // Check if this is a system view (Phase 3 features).
                //
                // KanttBan #22 (v3.31.0): previously this returned a
                // `LogicalPlan::SystemView` terminal that didn't
                // compose with Project / Filter / Join — so
                // `SELECT n.nspname AS x FROM pg_namespace n` had no
                // way to reach the projection / alias logic. Now we
                // emit `LogicalPlan::Scan` with the registry's schema;
                // `scan::handle_scan` recognises the table name and
                // materialises rows from the registry. This makes
                // catalog reads first-class in the operator pipeline
                // — WHERE / JOIN / projection / aliases all "just
                // work" because the same operators handle them as for
                // user tables.
                // A dictionary name resolves whatever its case, quoting or
                // qualifier (`"information_schema"."TABLES"`,
                // `heliosdb.pg_catalog.pg_class`, `main.sqlite_master`,
                // `db.information_schema.tables`), unless a user table has the
                // exact key the name resolved to. A `pg_catalog`-qualified name
                // that is no dictionary name names nothing: `pg_catalog.users`
                // never reaches the user table `users`.
                let table_name = match super::dict::alias::dictionary_key(&name.0) {
                    Some(key)
                        if key != table_name
                            && !self
                                .catalog
                                .is_some_and(|catalog| catalog.table_exists(&table_name).unwrap_or(false)) =>
                    {
                        key
                    }
                    Some(_) => table_name,
                    None if super::dict::alias::qualified_by_pg_catalog(&name.0) => {
                        format!("pg_catalog.{table_name}")
                    }
                    None => table_name,
                };

                use crate::sql::phase3::SystemViewRegistry;
                let registry = SystemViewRegistry::shared();

                // An alias of a dictionary view plans as its projection over
                // the canonical view's scan.
                if let Some(plan) = self.dictionary_alias_to_plan(&table_name, name, alias.as_ref(), self.catalog)? {
                    return Ok(plan);
                }

                let dictionary_name = super::dict::reserved::canonical_scan_target(&table_name).unwrap_or(&table_name);
                if registry.is_system_view(dictionary_name)
                    && super::dict::reserved::names_dictionary_view(&table_name, self.catalog)
                {
                    let schema = Arc::new(
                        registry
                            .get_schema(dictionary_name)
                            .cloned()
                            .unwrap_or_else(|| Schema { columns: vec![] }),
                    );
                    let table_alias = alias.as_ref().map(|a| Self::normalize_ident(&a.name));
                    return Ok(LogicalPlan::Scan {
                        table_name,
                        alias: table_alias,
                        schema,
                        projection: None,
                        as_of: None,
                    });
                }

                if table_name.eq_ignore_ascii_case("information_schema.routines") {
                    let table_alias = alias.as_ref().map(|a| Self::normalize_ident(&a.name));
                    return Ok(LogicalPlan::TableFunction {
                        function_name: "hdb_info_schema_routines".to_string(),
                        args: Vec::new(),
                        alias: table_alias,
                        column_alias: None,
                    });
                }

                // Check if this is a regular view (non-materialized).
                if let Some(catalog) = self.catalog {
                    let storage = catalog.storage();
                    let view_catalog = storage.view_catalog();
                    // Views are stored FLAT (the CREATE VIEW name is collapsed
                    // via `normalize_nontable_name`). `resolve_table_ref` above
                    // may have produced a `schema.` qualified key (from a
                    // qualified reference or a two-probe against a same-named
                    // TABLE), so a qualified view reference must fall back to the
                    // bare view key to match the CREATE-site collapse.
                    let view_key = if view_catalog.view_exists(&table_name)? {
                        Some(table_name.clone())
                    } else {
                        // Fall back to the flat view key ONLY when there is no
                        // real TABLE at the resolved key: a schema-local table
                        // `s.v` must keep precedence over a flat view `v`.
                        // `flat` is computed lazily here so a bare-`public` scan
                        // (the first probe already resolved to `table_name`) pays
                        // no extra allocation.
                        // A `pg_catalog.` key here is a qualified name that is
                        // no dictionary name: it names no user view either.
                        let flat = Self::normalize_nontable_name(name);
                        if flat != table_name
                            && !table_name.starts_with("pg_catalog.")
                            && !catalog.table_exists(&table_name).unwrap_or(false)
                            && view_catalog.view_exists(&flat)?
                        {
                            Some(flat)
                        } else {
                            None
                        }
                    };
                    if let Some(view_key) = view_key {
                        // Break cyclic / self-referential views before they
                        // overflow the stack: if this view is already on the
                        // expansion ancestor chain, the body reaches back to
                        // itself. Error cleanly instead of recursing forever.
                        if self.view_expansion_stack.iter().any(|v| v == &view_key) {
                            return Err(Error::query_execution(format!(
                                "cyclic view reference detected while expanding view \"{}\"",
                                view_key
                            )));
                        }

                        if self.view_expansion_stack.len() >= MAX_VIEW_EXPANSION_DEPTH {
                            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                        }

                        // This is a regular view - expand it by parsing and planning its query
                        let view_metadata = view_catalog.get_view(&view_key)?;

                        // Parse the view's query SQL
                        let parser = super::Parser::new();
                        let stmt = parser.parse_one(&view_metadata.query_sql)?;

                        // Create a new planner for the view query (to avoid
                        // self-borrow issues). BIND THE BODY TO THE CREATOR'S
                        // schema, captured at CREATE — NOT the reading session's
                        // `search_path`. Otherwise `CREATE VIEW v AS SELECT * FROM
                        // t` under `search_path=a` would return `b.t`'s rows to a
                        // reader under `search_path=b` (silent wrong data). A view
                        // stored without a creator schema (created under `public`,
                        // or pre-namespacing) carries `None` and resolves bare
                        // names as `public`. The ancestor chain is extended with
                        // this view so nested expansions detect cycles.
                        let mut next_stack = self.view_expansion_stack.clone();
                        next_stack.push(view_key.clone());
                        let view_planner = Planner::with_catalog(catalog)
                            .with_current_schema(view_metadata.creator_schema.clone())
                            .with_search_path(view_metadata.creator_search_path.clone())
                            .with_view_expansion_stack(next_stack)
                            .with_plan_budgets(self.plan_join_ops.get(), self.plan_set_ops.get());
                        // GH#29 (c12, M1/M3): read the view BODY's select-list
                        // shape before the statement is consumed.
                        let view_writes_out_its_select_list = Self::statement_writes_out_its_select_list(&stmt);
                        let view_plan = view_planner.statement_to_plan(stmt)?;
                        self.plan_join_ops.set(view_planner.plan_join_ops.get());
                        self.plan_set_ops.set(view_planner.plan_set_ops.get());
                        crate::privileges::views::mark_expansion(&view_key, &view_plan);
                        // 5.0: a view declared `security_invoker = false` reads
                        // its tables with its owner's rights.
                        let view_plan = crate::rls::view::expanded_body(storage, &view_metadata, view_plan)?;

                        // GH#29 (c2): the expanded body answers to the view's
                        // alias — or its bare name — at runtime, exactly like a
                        // derived table (`stamp_derived_plan`), so `v.id` next
                        // to a base table that also has an `id` resolves.
                        let known_as = match alias {
                            Some(a) => Self::normalize_ident(&a.name),
                            None => name
                                .0
                                .last()
                                .map(Self::normalize_ident)
                                .unwrap_or_else(|| view_key.clone()),
                        };
                        let stamped = Self::stamp_derived_plan(view_plan, &known_as, &[])?;
                        self.set_written_select_list_of_factor(view_writes_out_its_select_list);
                        return Ok(stamped);
                    }
                }

                // GH#46: `SELECT * FROM current_schema()`. A function call in
                // FROM that is no table function, and names no relation, is
                // the function's value as one row of one column. The call
                // used to be read as a table of that name, its arguments
                // dropped: "Table 'current_schema' does not exist".
                if let Some(tf_args) = args {
                    let names_a_relation = self
                        .catalog
                        .is_some_and(|catalog| catalog.get_table_schema(&table_name).is_ok());
                    if !names_a_relation {
                        return self.scalar_function_in_from(name, tf_args, alias.as_ref());
                    }
                }

                // Parse AS OF clause first so versioned historical catalog lookup can resolve
                // the schema that existed at `as_of` (`snapshot_schema_evolution = "versioned"`).
                let as_of = self.parse_as_of_for_table(&table_name)?;

                // Not a CTE, system view, or regular view - treat as regular table
                // Fetch schema from catalog if available
                let schema = if let Some(catalog) = self.catalog {
                    if let Some(ref clause) = as_of {
                        let resolved_ts = match clause {
                            super::logical_plan::AsOfClause::VersionsBetween { .. } => None,
                            super::logical_plan::AsOfClause::TimestampExpr(expr) => {
                                let eval = super::Evaluator::new(Arc::new(Schema { columns: vec![] }));
                                eval.evaluate(expr, &crate::Tuple::new(vec![]))
                                    .ok()
                                    .and_then(|val| match val {
                                        crate::Value::String(s) => catalog
                                            .storage()
                                            .snapshot_manager()
                                            .resolve_as_of(&super::logical_plan::AsOfClause::Timestamp(s))
                                            .ok(),
                                        crate::Value::Timestamp(dt) => catalog
                                            .storage()
                                            .snapshot_manager()
                                            .resolve_as_of(&super::logical_plan::AsOfClause::Timestamp(dt.to_rfc3339()))
                                            .ok(),
                                        _ => None,
                                    })
                            }
                            other => Some(catalog.storage().snapshot_manager().resolve_as_of(other)?),
                        };
                        if let Some(ts) = resolved_ts {
                            Arc::new(catalog.table_schema_as_of(&table_name, ts)?)
                        } else {
                            Arc::new(catalog.get_table_schema(&table_name)?)
                        }
                    } else {
                        Arc::new(catalog.get_table_schema(&table_name)?)
                    }
                } else {
                    // Fallback to placeholder for tests without storage
                    Arc::new(Schema {
                        columns: vec![Column {
                            name: "id".to_string(),
                            data_type: DataType::Int4,
                            nullable: false,
                            primary_key: false,
                            source_table: None,
                            source_table_name: None,
                            default_expr: None,
                            unique: false,
                            storage_mode: crate::ColumnStorageMode::Default,
                        }],
                    })
                };

                // Extract alias if present
                let table_alias = alias.as_ref().map(|a| Self::normalize_ident(&a.name));

                let only_hint = super::partition::is_only_hint(with_hints);
                // A partitioned table is read through its partitions (`ONLY`: not).
                if let Some(catalog) = self.catalog.filter(|_| !only_hint) {
                    let known_as = || {
                        table_alias
                            .clone()
                            .or_else(|| name.0.last().map(Self::normalize_ident))
                            .unwrap_or_else(|| table_name.clone())
                    };
                    let stamp = Self::stamp_derived_plan;
                    if let Some(plan) = super::partition_plan::parent_scan_known_as(
                        catalog.storage(),
                        &table_name,
                        &as_of,
                        known_as,
                        stamp,
                    )? {
                        return Ok(*plan);
                    }
                }

                if let Some(catalog) = self.catalog {
                    let alias_name = table_alias.as_deref().unwrap_or(&table_name);
                    if let Some(expanded) = crate::inherits_rules_exec::expand_table_scan_rule_or_inherits(
                        self,
                        catalog,
                        &table_name,
                        alias_name,
                        only_hint,
                        &as_of,
                    )? {
                        return Ok(expanded);
                    }
                }

                Ok(LogicalPlan::Scan {
                    table_name,
                    alias: table_alias,
                    schema,
                    projection: None,
                    as_of,
                })
            }
            TableFactor::Derived {
                subquery,
                alias,
                lateral,
            } => {
                // Handle subqueries in FROM clause: SELECT * FROM (SELECT ...) AS sub
                // Also handles LATERAL: SELECT * FROM t, LATERAL (SELECT ... WHERE t.id = ...)
                let subquery_writes_out_its_select_list = Self::query_writes_out_its_select_list(subquery);
                let subquery_plan = self.query_to_plan(super::ast_safety::clone_query_iterative(subquery))?;
                let _ = lateral; // LATERAL is tracked at the join level

                // GH#29 (c2): the sub-select's output is known by its alias at
                // runtime (`stamp_derived_plan`), and a column-alias list
                // (`AS s(a, b)`) renames its columns instead of being dropped
                // (v4.31.1) or refused (candidate 1). The range entry itself
                // is recorded by `table_factor_to_plan`.
                //
                // GH#29 (c12, M1/M3): the sub-select's own select-list shape
                // is noted AFTER its body is planned — the body's own FROM
                // items each set and cleared the flag through their own
                // `table_factor_to_plan`, so this assignment is the last word.
                let stamped = match alias {
                    Some(a) => {
                        let column_list: Vec<String> =
                            a.columns.iter().map(|c| Self::normalize_ident(&c.name)).collect();
                        Self::stamp_derived_plan(subquery_plan, &Self::normalize_ident(&a.name), &column_list)?
                    }
                    None => subquery_plan,
                };
                self.set_written_select_list_of_factor(subquery_writes_out_its_select_list);
                Ok(stamped)
            }
            TableFactor::Function { name, args, alias, .. } => {
                let raw_name = Self::normalize_object_name(name);
                let (stripped_name, with_ordinality) = match raw_name.rsplit_once('.') {
                    Some((prefix, base)) => {
                        match base.strip_prefix(super::procedural::routine_ddl::LATERAL_ORDINALITY_PREFIX) {
                            Some(clean_base) => (format!("{prefix}.{clean_base}"), true),
                            None => (raw_name.clone(), false),
                        }
                    }
                    None => match raw_name.strip_prefix(super::procedural::routine_ddl::LATERAL_ORDINALITY_PREFIX) {
                        Some(clean_base) => (clean_base.to_string(), true),
                        None => (raw_name.clone(), false),
                    },
                };
                let func_name = Self::canonical_table_function_name(&stripped_name);
                if Self::is_table_function(&func_name)
                    || super::procedural::srf::is_user_table_function(&func_name)
                    || with_ordinality
                {
                    let logical_args = self.extract_function_arg_slice(&func_name, args)?;
                    self.build_table_function_plan(func_name, logical_args, alias.as_ref(), with_ordinality)
                } else {
                    let mut clean_obj = name.clone();
                    if let Some(last) = clean_obj.0.last_mut() {
                        if let Some(clean_val) = last
                            .value
                            .strip_prefix(super::procedural::routine_ddl::LATERAL_ORDINALITY_PREFIX)
                        {
                            last.value = clean_val.to_string();
                        }
                    }
                    let tf_args = sqlparser::ast::TableFunctionArgs {
                        args: args.clone(),
                        settings: None,
                    };
                    self.scalar_function_in_from(&clean_obj, &tf_args, alias.as_ref())
                }
            }
            TableFactor::TableFunction { expr, alias } => {
                // Handle TABLE(expr) syntax
                match expr {
                    Expr::Function(func) => {
                        let func_name = Self::canonical_table_function_name(&Self::normalize_object_name(&func.name));
                        if Self::is_table_function(&func_name)
                            || super::procedural::srf::is_user_table_function(&func_name)
                        {
                            let logical_args = match &func.args {
                                sqlparser::ast::FunctionArguments::List(arg_list) => {
                                    self.extract_function_arg_slice(&func_name, &arg_list.args)?
                                }
                                _ => Vec::new(),
                            };
                            self.build_table_function_plan(func_name, logical_args, alias.as_ref(), false)
                        } else {
                            Err(Error::query_execution(format!(
                                "Table function '{}' not supported",
                                func_name
                            )))
                        }
                    }
                    _ => Err(Error::query_execution(format!(
                        "Table function expression '{}' not supported",
                        expr
                    ))),
                }
            }
            TableFactor::UNNEST {
                alias,
                array_exprs,
                with_ordinality,
                ..
            } => {
                // Handle UNNEST(ARRAY[...]) [WITH ORDINALITY] syntax
                let mut logical_args = Vec::new();
                for expr in array_exprs {
                    logical_args.push(self.expr_to_logical(expr)?);
                }
                self.build_table_function_plan("unnest".to_string(), logical_args, alias.as_ref(), *with_ordinality)
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => match alias {
                Some(a) => {
                    let inner_scope = self.push_scope();
                    let inner_plan = self.table_with_joins_to_plan(table_with_joins)?;
                    drop(inner_scope);
                    let column_list: Vec<String> = a.columns.iter().map(|c| Self::normalize_ident(&c.name)).collect();
                    let stamped = Self::stamp_derived_plan(inner_plan, &Self::normalize_ident(&a.name), &column_list)?;
                    self.set_written_select_list_of_factor(true);
                    Ok(stamped)
                }
                None => self.table_with_joins_to_plan(table_with_joins),
            },
            other => Err(Error::query_execution(format!(
                "Unsupported table expression: {:?}",
                other
            ))),
        }
    }

    /// Parse AS OF clause for a specific table from the original SQL
    ///
    /// This method extracts time-travel AS OF clauses from the SQL string.
    /// Since sqlparser doesn't natively support AS OF syntax, we parse it manually.
    ///
    /// Supports:
    /// - SELECT * FROM table AS OF TIMESTAMP '2025-11-15 06:00:00'
    /// - SELECT * FROM table AS OF TRANSACTION 987654
    /// - SELECT * FROM table AS OF SCN 123456789
    /// - SELECT * FROM table AS OF NOW
    /// - SELECT * FROM table VERSIONS BETWEEN TIMESTAMP '...' AND TIMESTAMP '...'
    fn parse_as_of_for_table(&self, table_name: &str) -> Result<Option<super::logical_plan::AsOfClause>> {
        use crate::sql::TimeTravelParser;

        if self.time_travel.is_empty() {
            return Ok(None);
        }

        // The clause belongs to the n-th scan of this table name, n counted
        // in text order.
        let key = table_name
            .rsplit('.')
            .next()
            .unwrap_or(table_name)
            .trim_matches('"')
            .to_lowercase();
        let occurrence = {
            let mut seen = self.time_travel_seen.borrow_mut();
            let n = seen.entry(key.clone()).or_insert(0);
            let cur = *n;
            *n += 1;
            cur
        };
        let Some(clause) = self
            .time_travel
            .iter()
            .find(|c| c.table == key && c.occurrence == occurrence)
        else {
            return Ok(None);
        };

        if clause.is_versions {
            let (start, end) = TimeTravelParser::parse_versions_between(&clause.operand)?;
            return Ok(Some(super::logical_plan::AsOfClause::VersionsBetween {
                start: Box::new(start),
                end: Box::new(end),
            }));
        }
        if let Some(text) = TimeTravelParser::timestamp_expression(&clause.operand) {
            return Ok(Some(super::logical_plan::AsOfClause::TimestampExpr(Box::new(
                self.as_of_timestamp_expression(text)?,
            ))));
        }
        Ok(Some(TimeTravelParser::parse_as_of_clause(&clause.operand)?))
    }

    /// Plan the expression of `AS OF TIMESTAMP <expression>`: parsed as the
    /// one item of a select list, planned with no columns in scope.
    fn as_of_timestamp_expression(&self, text: &str) -> Result<LogicalExpr> {
        let invalid = || Error::query_execution(format!("Invalid AS OF TIMESTAMP expression: {text}"));
        let statement = super::Parser::new().parse_one(&format!("SELECT {text}"))?;
        let Statement::Query(query) = statement else {
            return Err(invalid());
        };
        let sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
            return Err(invalid());
        };
        match select.projection.as_slice() {
            [SelectItem::UnnamedExpr(expr)] if select.from.is_empty() => self.expr_to_logical(expr),
            _ => Err(invalid()),
        }
    }

    /// Convert SELECT items to expressions and aliases
    fn select_items_to_exprs(
        &self,
        items: &[SelectItem],
        input: &LogicalPlan,
    ) -> Result<(Vec<LogicalExpr>, Vec<String>, Vec<bool>)> {
        let mut exprs = Vec::new();
        let mut aliases = Vec::new();
        let mut from_wildcard = Vec::new();

        for item in items {
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    let logical_expr = self.expr_to_logical(expr)?;
                    // Try to extract a meaningful alias from the expression
                    let alias = self.extract_expr_alias(expr, exprs.len());
                    exprs.push(logical_expr);
                    aliases.push(alias);
                    from_wildcard.push(false);
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let logical_expr = self.expr_to_logical(expr)?;
                    exprs.push(logical_expr);
                    aliases.push(alias.value.clone());
                    from_wildcard.push(false);
                }
                SelectItem::Wildcard(_) => {
                    // Expand the bare wildcard over the RANGE TABLE when two
                    // FROM entries share a column name — otherwise both output
                    // slots resolve by name to the FIRST one (sprinter
                    // a50328143c63). `expand_bare_wildcard` returns `None` for
                    // every other shape, and the by-name expansion below is
                    // then what it always was.
                    if let Some(expanded) = self.expand_bare_wildcard(input) {
                        for (expr, name) in expanded {
                            exprs.push(expr);
                            aliases.push(name);
                            from_wildcard.push(true);
                        }
                        continue;
                    }
                    // Expand wildcard to all columns from input schema
                    let schema = input.schema();
                    for column in &schema.columns {
                        exprs.push(LogicalExpr::Column {
                            table: None,
                            name: column.name.clone(),
                        });
                        aliases.push(column.name.clone());
                        from_wildcard.push(true);
                    }
                }
                SelectItem::QualifiedWildcard(object_name, _) => {
                    // GH#29: `alias.*` / `table.*` expands to exactly that range
                    // entry's columns; an unknown qualifier is 42P01, never
                    // widened to every column of the input.
                    for (expr, name) in self.expand_qualified_wildcard(object_name, input)? {
                        exprs.push(expr);
                        aliases.push(name);
                        from_wildcard.push(false);
                    }
                } // SelectItem is exhaustive across the four variants
                  // above — the explicit fallback was for a pre-0.53
                  // sqlparser shape and the compiler now flags it as
                  // unreachable.  Keep the match exhaustive without
                  // a wildcard.
            }
        }

        Ok((exprs, aliases, from_wildcard))
    }

    /// Extract a meaningful alias from an expression
    /// Falls back to col_{index} if no meaningful name can be extracted
    #[allow(clippy::self_only_used_in_recursion)]
    fn unwrap_nested_expr(mut expr: &Expr) -> &Expr {
        while let Expr::Nested(inner) = expr {
            expr = inner;
        }
        expr
    }

    fn cast_preserves_inner_name(expr: &Expr) -> bool {
        match Self::unwrap_nested_expr(expr) {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Function(_) => true,
            Expr::Cast { expr: inner, .. } => Self::cast_preserves_inner_name(inner),
            _ => false,
        }
    }

    fn pg_cast_column_name(data_type: &SqlDataType) -> String {
        match data_type {
            SqlDataType::Boolean | SqlDataType::Bool => "bool".to_string(),
            SqlDataType::SmallInt(_) | SqlDataType::Int2(_) | SqlDataType::Int16 => "int2".to_string(),
            SqlDataType::Int(_) | SqlDataType::Integer(_) | SqlDataType::Int4(_) | SqlDataType::Int32 => {
                "int4".to_string()
            }
            SqlDataType::BigInt(_) | SqlDataType::Int8(_) | SqlDataType::Int64 => "int8".to_string(),
            SqlDataType::Real | SqlDataType::Float4 | SqlDataType::Float32 => "float4".to_string(),
            SqlDataType::Float(_)
            | SqlDataType::Float8
            | SqlDataType::Float64
            | SqlDataType::Double
            | SqlDataType::DoublePrecision => "float8".to_string(),
            SqlDataType::Numeric(_) | SqlDataType::Decimal(_) | SqlDataType::Dec(_) => "numeric".to_string(),
            SqlDataType::Text
            | SqlDataType::Clob(_)
            | SqlDataType::CharacterLargeObject(_)
            | SqlDataType::CharLargeObject(_)
            | SqlDataType::TinyText
            | SqlDataType::MediumText
            | SqlDataType::LongText => "text".to_string(),
            SqlDataType::Varchar(_)
            | SqlDataType::CharacterVarying(_)
            | SqlDataType::CharVarying(_)
            | SqlDataType::Nvarchar(_) => "varchar".to_string(),
            SqlDataType::Char(_) | SqlDataType::Character(_) => "bpchar".to_string(),
            SqlDataType::Bytea
            | SqlDataType::Blob(_)
            | SqlDataType::TinyBlob
            | SqlDataType::MediumBlob
            | SqlDataType::LongBlob
            | SqlDataType::Binary(_)
            | SqlDataType::Varbinary(_) => "bytea".to_string(),
            SqlDataType::Date => "date".to_string(),
            SqlDataType::Time(_, sqlparser::ast::TimezoneInfo::Tz | sqlparser::ast::TimezoneInfo::WithTimeZone) => {
                "timetz".to_string()
            }
            SqlDataType::Time(_, _) => "time".to_string(),
            SqlDataType::Timestamp(
                _,
                sqlparser::ast::TimezoneInfo::Tz | sqlparser::ast::TimezoneInfo::WithTimeZone,
            ) => "timestamptz".to_string(),
            SqlDataType::Timestamp(_, _) | SqlDataType::Datetime(_) => "timestamp".to_string(),
            SqlDataType::Interval => "interval".to_string(),
            SqlDataType::Uuid => "uuid".to_string(),
            SqlDataType::JSON => "json".to_string(),
            SqlDataType::JSONB => "jsonb".to_string(),
            SqlDataType::Bit(_) => "bit".to_string(),
            SqlDataType::BitVarying(_) => "varbit".to_string(),
            SqlDataType::Regclass => "regclass".to_string(),
            SqlDataType::Array(inner) => match inner {
                sqlparser::ast::ArrayElemTypeDef::SquareBracket(dt, _)
                | sqlparser::ast::ArrayElemTypeDef::AngleBracket(dt)
                | sqlparser::ast::ArrayElemTypeDef::Parenthesis(dt) => Self::pg_cast_column_name(dt),
                sqlparser::ast::ArrayElemTypeDef::None => "text".to_string(),
            },
            SqlDataType::Custom(obj, _) => {
                let raw = obj.to_string();
                let bare = raw.trim().strip_prefix("pg_catalog.").unwrap_or(raw.trim());
                let unquoted = bare.trim_matches('"').to_ascii_lowercase();
                match unquoted.as_str() {
                    "boolean" => "bool".to_string(),
                    "integer" | "int" => "int4".to_string(),
                    "bigint" => "int8".to_string(),
                    "smallint" => "int2".to_string(),
                    "real" => "float4".to_string(),
                    "double precision" => "float8".to_string(),
                    "decimal" => "numeric".to_string(),
                    "character" => "bpchar".to_string(),
                    "character varying" => "varchar".to_string(),
                    other => other.to_string(),
                }
            }
            _ => "?column?".to_string(),
        }
    }

    fn extract_expr_alias(&self, expr: &Expr, index: usize) -> String {
        Self::extract_expr_alias_depth(expr, index, 0)
    }

    fn extract_expr_alias_depth(mut expr: &Expr, index: usize, depth: usize) -> String {
        while let Expr::Nested(inner) = expr {
            expr = inner.as_ref();
        }
        if depth >= 32 {
            return format!("col_{index}");
        }
        match expr {
            // Simple column reference: use column name
            Expr::Identifier(ident) => ident.value.clone(),
            // Qualified column: table.column - use column name
            Expr::CompoundIdentifier(idents) => idents
                .last()
                .map(|i| i.value.clone())
                .unwrap_or_else(|| format!("col_{}", index)),
            // Function calls, aggregate or scalar
            Expr::Function(func) => func.name.to_string().to_lowercase(),
            // Binary expressions: left op right
            Expr::BinaryOp { left, op, right } => {
                let left_name = Self::extract_expr_alias_depth(left, 0, depth + 1);
                let right_name = Self::extract_expr_alias_depth(right, 0, depth + 1);
                format!("{} {} {}", left_name, op, right_name)
            }
            // Cast: preserve column/function names (FigureColnameInternal), else PG cast typname
            Expr::Cast {
                expr: inner, data_type, ..
            } => {
                if Self::cast_preserves_inner_name(inner) {
                    Self::extract_expr_alias_depth(inner, index, depth + 1)
                } else {
                    Self::pg_cast_column_name(data_type)
                }
            }
            Expr::TypedString { data_type, .. } => Self::pg_cast_column_name(data_type),
            // Unary expressions
            Expr::UnaryOp { expr: inner, op } => {
                let inner_name = Self::extract_expr_alias_depth(inner, index, depth + 1);
                format!("{}{}", op, inner_name)
            }
            // Literal values: use the value representation
            Expr::Value(val) => match val {
                sqlparser::ast::Value::Number(n, _) => n.clone(),
                sqlparser::ast::Value::SingleQuotedString(s) => format!("'{s}'"),
                sqlparser::ast::Value::DoubleQuotedString(s) => format!("\"{s}\""),
                sqlparser::ast::Value::Boolean(b) => b.to_string(),
                sqlparser::ast::Value::Null => "NULL".to_string(),
                _ => "?column?".to_string(),
            },
            // Default fallback
            _ => "?column?".to_string(),
        }
    }

    /// Extract aggregate info from the plan if it's a Project over an Aggregate.
    /// Returns None if the plan is not an aggregate query.
    fn extract_aggregate_info(plan: &LogicalPlan) -> Option<AggregateInfo> {
        if let LogicalPlan::Project { input, .. } = plan {
            if let LogicalPlan::Aggregate {
                group_by, aggr_exprs, ..
            } = input.as_ref()
            {
                return Some(AggregateInfo {
                    aggr_exprs: aggr_exprs.clone(),
                    group_by_exprs: group_by.clone(),
                });
            }
        }
        None
    }

    /// Redirect an ORDER BY expression to a projected output column when it
    /// structurally matches a select-list expression. The Sort runs above the
    /// Project and can only see projected columns, so an ORDER BY expression
    /// over a base column the projection dropped (the pgvector
    /// `ORDER BY embedding <=> $1` idiom, with `embedding <=> $1 AS d` in the
    /// select list) must be redirected to the already-computed column.
    /// Unqualified column / literal sort keys are left untouched — they already
    /// resolve, and redirecting a bare column could shadow a base column that
    /// was projected under a different alias. Qualified columns that match a
    /// projected expression are redirected, because the Project output drops
    /// table qualifiers (`SELECT a.id ... ORDER BY a.id`). See ada-core B6.
    fn rewrite_order_by_to_projection(expr: LogicalExpr, projection_outputs: &[(LogicalExpr, String)]) -> LogicalExpr {
        if let LogicalExpr::Column {
            table: Some(_), name, ..
        } = &expr
        {
            for (proj_expr, alias) in projection_outputs {
                if proj_expr == &expr {
                    return LogicalExpr::Column {
                        table: None,
                        name: if alias.is_empty() { name.clone() } else { alias.clone() },
                    };
                }
            }
            return expr;
        }
        if matches!(expr, LogicalExpr::Column { .. } | LogicalExpr::Literal(_)) {
            return expr;
        }
        for (proj_expr, alias) in projection_outputs {
            if !alias.is_empty() && proj_expr == &expr {
                return LogicalExpr::Column {
                    table: None,
                    name: alias.clone(),
                };
            }
        }
        expr
    }

    /// Plan-time approximation of the schema the EXECUTOR will expose for
    /// `plan`'s output, for ORDER BY placement decisions (R3.5 item 2).
    ///
    /// `handle_scan` stamps each scanned column's `source_table` (alias) and
    /// `source_table_name` at runtime, but plan-time Scan schemas come
    /// straight from the catalog with no stamping. The placement check in
    /// `place_order_by` therefore concluded that qualified sort keys
    /// (`ORDER BY e.id` on a self-join) could not resolve below the Project
    /// and hoisted the Sort above it — where the qualifier really is
    /// unresolvable. The old comparator then silently skipped the per-row
    /// evaluation error and emitted *unsorted* output; with sort-key errors
    /// surfaced, those queries would fail instead. Stamping here lets the
    /// Sort be placed below the Project, where the key resolves and the sort
    /// is actually performed.
    fn runtime_stamped_schema(plan: &LogicalPlan) -> Arc<Schema> {
        match plan {
            LogicalPlan::Scan { table_name, alias, .. } | LogicalPlan::FilteredScan { table_name, alias, .. } => {
                // `plan.schema()` already applies any scan projection.
                let mut schema = (*plan.schema()).clone();
                let source_name = alias.as_ref().unwrap_or(table_name);
                for col in &mut schema.columns {
                    // Mirror handle_scan: unconditional stamp.
                    col.source_table = Some(source_name.clone());
                    col.source_table_name = Some(table_name.clone());
                }
                Arc::new(schema)
            }
            LogicalPlan::Filter { input, .. } => Self::runtime_stamped_schema(input),
            LogicalPlan::Join { left, right, .. } => {
                let mut columns = Self::runtime_stamped_schema(left).columns.clone();
                columns.extend(Self::runtime_stamped_schema(right).columns.clone());
                Arc::new(Schema { columns })
            }
            other => other.schema(),
        }
    }

    /// `preferred` is each key as the query wrote it (resolved against any
    /// aggregate); `exprs` is the same key redirected to a projected output
    /// column. A qualified column key is tried as written first when the
    /// Sort can sit below the Project (GH#63).
    fn place_order_by(
        plan: LogicalPlan,
        preferred: Vec<LogicalExpr>,
        exprs: Vec<LogicalExpr>,
        asc: Vec<bool>,
    ) -> LogicalPlan {
        let qualified_keys: Vec<LogicalExpr> = preferred
            .into_iter()
            .zip(exprs.iter())
            .map(|(pref, redirected)| match pref {
                LogicalExpr::Column { table: Some(_), .. } => pref,
                _ => redirected.clone(),
            })
            .collect();
        let exprs = match &plan {
            LogicalPlan::Project {
                input,
                distinct,
                distinct_on,
                ..
            } if (!*distinct || distinct_on.is_some())
                && Self::order_by_resolves_against_schema(&qualified_keys, &Self::runtime_stamped_schema(input)) =>
            {
                qualified_keys
            }
            _ => exprs,
        };
        let mut plan = plan;
        match &mut plan {
            LogicalPlan::Project {
                input,
                exprs: project_exprs,
                aliases,
                distinct,
                distinct_on,
                source_alias,
            } if !*distinct || distinct_on.is_some() => {
                let input_schema = Self::runtime_stamped_schema(input);
                if Self::order_by_resolves_against_schema(&exprs, &input_schema)
                    || (!matches!(**input, LogicalPlan::Aggregate { .. })
                        && distinct_on.is_none()
                        && !exprs
                            .iter()
                            .any(|k| Self::order_by_uses_project_alias(k, aliases, &input_schema)))
                {
                    return LogicalPlan::Project {
                        input: Box::new(LogicalPlan::Sort {
                            input: Box::new(input.take()),
                            exprs,
                            asc,
                        }),
                        exprs: std::mem::take(project_exprs),
                        aliases: std::mem::take(aliases),
                        distinct: *distinct,
                        distinct_on: distinct_on.take(),
                        source_alias: source_alias.take(),
                    };
                }
                if matches!(**input, LogicalPlan::Aggregate { .. }) || distinct_on.is_some() {
                    let below: Vec<LogicalExpr> = exprs
                        .iter()
                        .map(|key| Self::sort_key_below_projection(key, project_exprs, aliases, &input_schema))
                        .collect();
                    if Self::order_by_resolves_against_schema(&below, &input_schema) {
                        return LogicalPlan::Project {
                            input: Box::new(LogicalPlan::Sort {
                                input: Box::new(input.take()),
                                exprs: below,
                                asc,
                            }),
                            exprs: std::mem::take(project_exprs),
                            aliases: std::mem::take(aliases),
                            distinct: *distinct,
                            distinct_on: distinct_on.take(),
                            source_alias: source_alias.take(),
                        };
                    }
                }

                LogicalPlan::Sort {
                    input: Box::new(LogicalPlan::Project {
                        input: Box::new(input.take()),
                        exprs: std::mem::take(project_exprs),
                        aliases: std::mem::take(aliases),
                        distinct: *distinct,
                        distinct_on: distinct_on.take(),
                        source_alias: source_alias.take(),
                    }),
                    exprs,
                    asc,
                }
            }
            _ => LogicalPlan::Sort {
                input: Box::new(plan),
                exprs,
                asc,
            },
        }
    }

    /// A sort key as the input of a Project sees it: a bare column that is not
    /// one of the input's but is one of the Project's output names becomes the
    /// expression the Project computes under that name. Looks through the
    /// `IS NULL` key an explicit `NULLS FIRST / LAST` adds.
    fn sort_key_below_projection(
        key: &LogicalExpr,
        project_exprs: &[LogicalExpr],
        aliases: &[String],
        input_schema: &Schema,
    ) -> LogicalExpr {
        match key {
            LogicalExpr::IsNull { expr, is_null } => LogicalExpr::IsNull {
                expr: Box::new(Self::sort_key_below_projection(
                    expr,
                    project_exprs,
                    aliases,
                    input_schema,
                )),
                is_null: *is_null,
            },
            LogicalExpr::Column { table: None, name } if !Self::expr_resolves_against_schema(key, input_schema) => {
                let mut named = project_exprs
                    .iter()
                    .zip(aliases)
                    .filter(|(_, alias)| alias.as_str() == name.as_str());
                match (named.next(), named.next()) {
                    (Some((expr, _)), None) => expr.clone(),
                    _ => key.clone(),
                }
            }
            _ => key.clone(),
        }
    }

    /// Rewrite bare `SELECT` output-alias references inside a `DISTINCT ON (...)`
    /// expression to the underlying `project_exprs` expression whenever the bare
    /// name does not resolve against `input_schema`.
    fn rewrite_distinct_on_below_projection(
        expr: LogicalExpr,
        project_exprs: &[LogicalExpr],
        aliases: &[String],
        input_schema: &Schema,
    ) -> LogicalExpr {
        crate::sql::evaluator::map_column_refs(expr, &mut |table, name| {
            let candidate = LogicalExpr::Column {
                table: table.clone(),
                name: name.clone(),
            };
            if table.is_none() && !Self::expr_resolves_against_schema(&candidate, input_schema) {
                let mut exact = project_exprs
                    .iter()
                    .zip(aliases)
                    .filter(|(_, alias)| alias.as_str() == name.as_str());
                if let (Some((target, _)), None) = (exact.next(), exact.next()) {
                    return target.clone();
                }
                let mut icase = project_exprs
                    .iter()
                    .zip(aliases)
                    .filter(|(_, alias)| alias.eq_ignore_ascii_case(&name));
                if let (Some((target, _)), None) = (icase.next(), icase.next()) {
                    return target.clone();
                }
            }
            candidate
        })
    }

    /// The key that puts NULLs where an explicit `NULLS FIRST` / `NULLS LAST`
    /// asks, as the direction of an `<expr> IS NULL` key sorted before the
    /// expression itself; `None` when the engine's own order already does.
    ///
    /// The engine compares NULL as less than every value: `ASC` puts NULLs
    /// first and `DESC` puts them last (the order of MySQL and SQLite, the
    /// reverse of PostgreSQL's default, and unchanged here). The clause was
    /// read by the parser and dropped, so `ORDER BY due ASC NULLS LAST`
    /// returned the NULLs first. `false` sorts before `true`: ascending puts
    /// the rows that have a value first.
    fn null_placement_key(ascending: bool, nulls_first: Option<bool>) -> Option<bool> {
        let default_postgres = super::params::null_ordering_is_postgres();
        let desired_nulls_first = nulls_first.unwrap_or(if default_postgres { !ascending } else { ascending });
        (desired_nulls_first != ascending).then_some(!desired_nulls_first)
    }

    fn aggregate_order_by_marker(
        &self,
        arg_list: &sqlparser::ast::FunctionArgumentList,
    ) -> Result<Option<LogicalExpr>> {
        let mut order_args = Vec::new();
        for clause in &arg_list.clauses {
            if let sqlparser::ast::FunctionArgumentClause::OrderBy(order_exprs) = clause {
                for order_expr in order_exprs {
                    let expr = self.expr_to_logical(&order_expr.expr)?;
                    let ascending = order_expr.asc.unwrap_or(true);
                    if let Some(nulls_asc) = Self::null_placement_key(ascending, order_expr.nulls_first) {
                        order_args.push(LogicalExpr::Literal(Value::Boolean(nulls_asc)));
                        order_args.push(LogicalExpr::IsNull {
                            expr: Box::new(expr.clone()),
                            is_null: true,
                        });
                    }
                    order_args.push(LogicalExpr::Literal(Value::Boolean(ascending)));
                    order_args.push(expr);
                }
            }
        }
        if order_args.is_empty() {
            Ok(None)
        } else {
            Ok(Some(LogicalExpr::ScalarFunction {
                fun: "__hdb_agg_order".to_string(),
                args: order_args,
            }))
        }
    }

    fn order_by_resolves_against_schema(exprs: &[LogicalExpr], schema: &Schema) -> bool {
        exprs
            .iter()
            .all(|expr| Self::expr_resolves_against_schema(expr, schema))
    }

    fn order_by_uses_project_alias(expr: &LogicalExpr, aliases: &[String], input_schema: &Schema) -> bool {
        match expr {
            LogicalExpr::Column { table: None, name } => {
                input_schema.get_column_index(name).is_none() && aliases.iter().any(|a| a.eq_ignore_ascii_case(name))
            }
            LogicalExpr::BinaryExpr { left, right, .. } => {
                Self::order_by_uses_project_alias(left, aliases, input_schema)
                    || Self::order_by_uses_project_alias(right, aliases, input_schema)
            }
            LogicalExpr::UnaryExpr { expr, .. }
            | LogicalExpr::Cast { expr, .. }
            | LogicalExpr::IsNull { expr, .. }
            | LogicalExpr::InSet { expr, .. } => Self::order_by_uses_project_alias(expr, aliases, input_schema),
            LogicalExpr::Between { expr, low, high, .. } => {
                Self::order_by_uses_project_alias(expr, aliases, input_schema)
                    || Self::order_by_uses_project_alias(low, aliases, input_schema)
                    || Self::order_by_uses_project_alias(high, aliases, input_schema)
            }
            LogicalExpr::InList { expr, list, .. } => {
                Self::order_by_uses_project_alias(expr, aliases, input_schema)
                    || list
                        .iter()
                        .any(|e| Self::order_by_uses_project_alias(e, aliases, input_schema))
            }
            LogicalExpr::ScalarFunction { args, .. } | LogicalExpr::AggregateFunction { args, .. } => args
                .iter()
                .any(|e| Self::order_by_uses_project_alias(e, aliases, input_schema)),
            LogicalExpr::Case {
                expr,
                when_then,
                else_result,
            } => {
                expr.as_deref()
                    .is_some_and(|e| Self::order_by_uses_project_alias(e, aliases, input_schema))
                    || when_then.iter().any(|(w, t)| {
                        Self::order_by_uses_project_alias(w, aliases, input_schema)
                            || Self::order_by_uses_project_alias(t, aliases, input_schema)
                    })
                    || else_result
                        .as_deref()
                        .is_some_and(|e| Self::order_by_uses_project_alias(e, aliases, input_schema))
            }
            LogicalExpr::ArraySubscript { array, index } => {
                Self::order_by_uses_project_alias(array, aliases, input_schema)
                    || Self::order_by_uses_project_alias(index, aliases, input_schema)
            }
            LogicalExpr::Tuple { items } => items
                .iter()
                .any(|e| Self::order_by_uses_project_alias(e, aliases, input_schema)),
            _ => false,
        }
    }

    fn expr_resolves_against_schema(expr: &LogicalExpr, schema: &Schema) -> bool {
        match expr {
            LogicalExpr::Column { table, name } => schema.get_qualified_column_index(table.as_deref(), name).is_some(),
            LogicalExpr::Literal(_) | LogicalExpr::Parameter { .. } => true,
            LogicalExpr::BinaryExpr { left, right, .. } => {
                Self::expr_resolves_against_schema(left, schema) && Self::expr_resolves_against_schema(right, schema)
            }
            LogicalExpr::UnaryExpr { expr, .. } | LogicalExpr::Cast { expr, .. } | LogicalExpr::IsNull { expr, .. } => {
                Self::expr_resolves_against_schema(expr, schema)
            }
            LogicalExpr::ScalarFunction { args, .. } => {
                args.iter().all(|arg| Self::expr_resolves_against_schema(arg, schema))
            }
            LogicalExpr::Case {
                expr,
                when_then,
                else_result,
            } => {
                expr.as_ref()
                    .is_none_or(|inner| Self::expr_resolves_against_schema(inner, schema))
                    && when_then.iter().all(|(when, then)| {
                        Self::expr_resolves_against_schema(when, schema)
                            && Self::expr_resolves_against_schema(then, schema)
                    })
                    && else_result
                        .as_ref()
                        .is_none_or(|inner| Self::expr_resolves_against_schema(inner, schema))
            }
            LogicalExpr::Between { expr, low, high, .. } => {
                Self::expr_resolves_against_schema(expr, schema)
                    && Self::expr_resolves_against_schema(low, schema)
                    && Self::expr_resolves_against_schema(high, schema)
            }
            LogicalExpr::InList { expr, list, .. } => {
                Self::expr_resolves_against_schema(expr, schema)
                    && list.iter().all(|item| Self::expr_resolves_against_schema(item, schema))
            }
            LogicalExpr::InSet { expr, .. } => Self::expr_resolves_against_schema(expr, schema),
            LogicalExpr::ArraySubscript { array, index } => {
                Self::expr_resolves_against_schema(array, schema) && Self::expr_resolves_against_schema(index, schema)
            }
            LogicalExpr::Tuple { items } => items
                .iter()
                .all(|item| Self::expr_resolves_against_schema(item, schema)),
            _ => false,
        }
    }

    /// Extract aggregate expressions from SELECT items (deep walk).
    ///
    /// Walks each SELECT expression tree to find ALL aggregate function nodes,
    /// even when nested inside arithmetic, CASE, CAST, etc.
    /// Returns a deduplicated list of aggregate expressions.
    fn extract_aggregate_exprs(&self, items: &[SelectItem]) -> Result<Vec<LogicalExpr>> {
        let mut aggr_exprs: Vec<LogicalExpr> = Vec::new();

        for item in items {
            match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                    let logical = self.expr_to_logical(expr)?;
                    Self::collect_aggregates_from_logical(&logical, &mut aggr_exprs);
                }
                _ => {}
            }
        }

        Ok(aggr_exprs)
    }

    /// Recursively walk a LogicalExpr tree and collect all AggregateFunction nodes.
    /// Deduplicates by PartialEq comparison.
    fn collect_aggregates_from_logical(expr: &LogicalExpr, out: &mut Vec<LogicalExpr>) {
        match expr {
            LogicalExpr::AggregateFunction { .. } => {
                if !out.iter().any(|existing| existing == expr) {
                    out.push(expr.clone());
                }
            }
            LogicalExpr::BinaryExpr { left, right, .. } => {
                Self::collect_aggregates_from_logical(left, out);
                Self::collect_aggregates_from_logical(right, out);
            }
            LogicalExpr::UnaryExpr { expr: inner, .. } => {
                Self::collect_aggregates_from_logical(inner, out);
            }
            LogicalExpr::Cast { expr: inner, .. } => {
                Self::collect_aggregates_from_logical(inner, out);
            }
            LogicalExpr::Case {
                expr: base,
                when_then,
                else_result,
            } => {
                if let Some(base_expr) = base {
                    Self::collect_aggregates_from_logical(base_expr, out);
                }
                for (when_expr, then_expr) in when_then {
                    Self::collect_aggregates_from_logical(when_expr, out);
                    Self::collect_aggregates_from_logical(then_expr, out);
                }
                if let Some(else_expr) = else_result {
                    Self::collect_aggregates_from_logical(else_expr, out);
                }
            }
            LogicalExpr::IsNull { expr: inner, .. } => {
                Self::collect_aggregates_from_logical(inner, out);
            }
            LogicalExpr::Between {
                expr: inner, low, high, ..
            } => {
                Self::collect_aggregates_from_logical(inner, out);
                Self::collect_aggregates_from_logical(low, out);
                Self::collect_aggregates_from_logical(high, out);
            }
            LogicalExpr::InList { expr: inner, list, .. } => {
                Self::collect_aggregates_from_logical(inner, out);
                for item in list {
                    Self::collect_aggregates_from_logical(item, out);
                }
            }
            LogicalExpr::ScalarFunction { args, .. } => {
                for arg in args {
                    Self::collect_aggregates_from_logical(arg, out);
                }
            }
            LogicalExpr::ArraySubscript { array, index } => {
                Self::collect_aggregates_from_logical(array, out);
                Self::collect_aggregates_from_logical(index, out);
            }
            _ => {}
        }
    }

    /// Rewrite a LogicalExpr tree, replacing AggregateFunction nodes with
    /// Column references to the pre-computed aggregate output columns (agg_0, agg_1, ...).
    /// Also replaces column references that match GROUP BY expressions with group_N references.
    /// Qualifier-insensitive structural equivalence between two
    /// `LogicalExpr`s. Two `Column { table, name }` references are
    /// equivalent when their names match and either side has no
    /// qualifier (or both carry the same qualifier). Everything else
    /// recurses into the matching constructor.
    ///
    /// Needed because a single statement may freely mix qualified
    /// (`"t"."col"`) and unqualified (`"col"`) references across
    /// SELECT / WHERE / GROUP BY — stock PostgreSQL treats them as
    /// the same column when unambiguous (B35).
    fn exprs_equivalent(a: &LogicalExpr, b: &LogicalExpr) -> bool {
        match (a, b) {
            (LogicalExpr::Column { table: t1, name: n1 }, LogicalExpr::Column { table: t2, name: n2 }) => {
                if n1 != n2 {
                    return false;
                }
                match (t1, t2) {
                    (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
                    _ => true,
                }
            }
            (LogicalExpr::ScalarFunction { fun: f1, args: a1 }, LogicalExpr::ScalarFunction { fun: f2, args: a2 }) => {
                f1.eq_ignore_ascii_case(f2)
                    && a1.len() == a2.len()
                    && a1.iter().zip(a2.iter()).all(|(x, y)| Self::exprs_equivalent(x, y))
            }
            (
                LogicalExpr::AggregateFunction {
                    fun: f1,
                    args: a1,
                    distinct: d1,
                },
                LogicalExpr::AggregateFunction {
                    fun: f2,
                    args: a2,
                    distinct: d2,
                },
            ) => {
                f1 == f2
                    && d1 == d2
                    && a1.len() == a2.len()
                    && a1.iter().zip(a2.iter()).all(|(x, y)| Self::exprs_equivalent(x, y))
            }
            (
                LogicalExpr::BinaryExpr {
                    left: l1,
                    op: op1,
                    right: r1,
                },
                LogicalExpr::BinaryExpr {
                    left: l2,
                    op: op2,
                    right: r2,
                },
            ) => op1 == op2 && Self::exprs_equivalent(l1, l2) && Self::exprs_equivalent(r1, r2),
            (LogicalExpr::UnaryExpr { op: op1, expr: e1 }, LogicalExpr::UnaryExpr { op: op2, expr: e2 }) => {
                op1 == op2 && Self::exprs_equivalent(e1, e2)
            }
            (
                LogicalExpr::Cast {
                    expr: e1,
                    data_type: d1,
                },
                LogicalExpr::Cast {
                    expr: e2,
                    data_type: d2,
                },
            ) => d1 == d2 && Self::exprs_equivalent(e1, e2),
            (
                LogicalExpr::ArraySubscript { array: a1, index: i1 },
                LogicalExpr::ArraySubscript { array: a2, index: i2 },
            ) => Self::exprs_equivalent(a1, a2) && Self::exprs_equivalent(i1, i2),
            // For everything else fall back on strict PartialEq — this
            // covers Literal, Parameter, IN, BETWEEN, Like, etc.
            _ => a == b,
        }
    }

    fn rewrite_expr_replace_aggregates(
        expr: &LogicalExpr,
        aggr_exprs: &[LogicalExpr],
        group_by: &[LogicalExpr],
    ) -> LogicalExpr {
        // First check if the entire expression matches a GROUP BY expression.
        // This handles cases like `id % 2` in both SELECT and GROUP BY, where
        // the whole expression should map to `group_N` rather than recursing into parts.
        // Qualifier-insensitive equivalence (B35): `date("check_in")` and
        // `date("t"."check_in")` are the same expression when unambiguous.
        for (i, gb_expr) in group_by.iter().enumerate() {
            if Self::exprs_equivalent(gb_expr, expr) {
                return LogicalExpr::Column {
                    table: None,
                    name: format!("group_{}", i),
                };
            }
        }

        match expr {
            LogicalExpr::AggregateFunction { .. } => {
                for (i, aggr) in aggr_exprs.iter().enumerate() {
                    if Self::exprs_equivalent(aggr, expr) {
                        return LogicalExpr::Column {
                            table: None,
                            name: format!("agg_{}", i),
                        };
                    }
                }
                expr.clone()
            }
            LogicalExpr::Column { name, .. } => {
                for (i, gb_expr) in group_by.iter().enumerate() {
                    if Self::exprs_equivalent(gb_expr, expr) {
                        return LogicalExpr::Column {
                            table: None,
                            name: format!("group_{}", i),
                        };
                    }
                    if let LogicalExpr::Column { name: gb_name, .. } = gb_expr {
                        if gb_name == name {
                            return LogicalExpr::Column {
                                table: None,
                                name: format!("group_{}", i),
                            };
                        }
                    }
                }
                expr.clone()
            }
            LogicalExpr::BinaryExpr { left, op, right } => LogicalExpr::BinaryExpr {
                left: Box::new(Self::rewrite_expr_replace_aggregates(left, aggr_exprs, group_by)),
                op: *op,
                right: Box::new(Self::rewrite_expr_replace_aggregates(right, aggr_exprs, group_by)),
            },
            LogicalExpr::UnaryExpr { op, expr: inner } => LogicalExpr::UnaryExpr {
                op: *op,
                expr: Box::new(Self::rewrite_expr_replace_aggregates(inner, aggr_exprs, group_by)),
            },
            LogicalExpr::Cast { expr: inner, data_type } => LogicalExpr::Cast {
                expr: Box::new(Self::rewrite_expr_replace_aggregates(inner, aggr_exprs, group_by)),
                data_type: data_type.clone(),
            },
            LogicalExpr::Case {
                expr: base,
                when_then,
                else_result,
            } => LogicalExpr::Case {
                expr: base
                    .as_ref()
                    .map(|e| Box::new(Self::rewrite_expr_replace_aggregates(e, aggr_exprs, group_by))),
                when_then: when_then
                    .iter()
                    .map(|(w, t)| {
                        (
                            Self::rewrite_expr_replace_aggregates(w, aggr_exprs, group_by),
                            Self::rewrite_expr_replace_aggregates(t, aggr_exprs, group_by),
                        )
                    })
                    .collect(),
                else_result: else_result
                    .as_ref()
                    .map(|e| Box::new(Self::rewrite_expr_replace_aggregates(e, aggr_exprs, group_by))),
            },
            LogicalExpr::IsNull { expr: inner, is_null } => LogicalExpr::IsNull {
                expr: Box::new(Self::rewrite_expr_replace_aggregates(inner, aggr_exprs, group_by)),
                is_null: *is_null,
            },
            LogicalExpr::Between {
                expr: inner,
                low,
                high,
                negated,
            } => LogicalExpr::Between {
                expr: Box::new(Self::rewrite_expr_replace_aggregates(inner, aggr_exprs, group_by)),
                low: Box::new(Self::rewrite_expr_replace_aggregates(low, aggr_exprs, group_by)),
                high: Box::new(Self::rewrite_expr_replace_aggregates(high, aggr_exprs, group_by)),
                negated: *negated,
            },
            LogicalExpr::InList {
                expr: inner,
                list,
                negated,
            } => LogicalExpr::InList {
                expr: Box::new(Self::rewrite_expr_replace_aggregates(inner, aggr_exprs, group_by)),
                list: list
                    .iter()
                    .map(|e| Self::rewrite_expr_replace_aggregates(e, aggr_exprs, group_by))
                    .collect(),
                negated: *negated,
            },
            LogicalExpr::ScalarFunction { fun, args } => LogicalExpr::ScalarFunction {
                fun: fun.clone(),
                args: args
                    .iter()
                    .map(|a| Self::rewrite_expr_replace_aggregates(a, aggr_exprs, group_by))
                    .collect(),
            },
            LogicalExpr::ArraySubscript { array, index } => LogicalExpr::ArraySubscript {
                array: Box::new(Self::rewrite_expr_replace_aggregates(array, aggr_exprs, group_by)),
                index: Box::new(Self::rewrite_expr_replace_aggregates(index, aggr_exprs, group_by)),
            },
            _ => expr.clone(),
        }
    }

    /// Extract aggregate function from an expression (used by expr_to_logical for Function nodes)
    fn extract_aggregate_from_expr(&self, expr: &Expr) -> Result<Option<LogicalExpr>> {
        match expr {
            Expr::Function(func) => {
                // If the function has an OVER clause, it's a window function, not a regular aggregate
                if func.over.is_some() {
                    return Ok(None);
                }

                let func_name = func.name.to_string().to_uppercase();

                // Handle STRING_AGG / GROUP_CONCAT specially as they have a delimiter argument
                // GROUP_CONCAT is the MySQL alias for STRING_AGG (WordPress compatibility)
                if func_name == "STRING_AGG" || func_name == "GROUP_CONCAT" {
                    return self.parse_string_agg(func);
                }

                let aggr_fun = match func_name.as_str() {
                    "COUNT" => Some(AggregateFunction::Count),
                    "SUM" => Some(AggregateFunction::Sum),
                    "AVG" => Some(AggregateFunction::Avg),
                    "MIN" => Some(AggregateFunction::Min),
                    "MAX" => Some(AggregateFunction::Max),
                    "ANY_VALUE" | "PG_CATALOG.ANY_VALUE" => Some(AggregateFunction::AnyValue),
                    "JSON_AGG" => Some(AggregateFunction::JsonAgg),
                    "ARRAY_AGG" => Some(AggregateFunction::ArrayAgg),
                    _ => None,
                };

                if let Some(fun) = aggr_fun {
                    let fun_name_str = func.name.to_string();
                    // Extract args and distinct from FunctionArguments enum
                    let (args, distinct, order_marker) = match &func.args {
                        sqlparser::ast::FunctionArguments::List(arg_list) => {
                            let args = self.resolve_function_args_list(&fun_name_str, &arg_list.args, true, false)?;
                            let distinct = matches!(
                                arg_list.duplicate_treatment,
                                Some(sqlparser::ast::DuplicateTreatment::Distinct)
                            );
                            let order_marker = self.aggregate_order_by_marker(arg_list)?;
                            (args, distinct, order_marker)
                        }
                        _ => (vec![], false, None),
                    };
                    let mut args = Self::filter_aggregate_args(args, self.aggregate_filter(func)?.as_ref());
                    if let Some(marker) = order_marker {
                        args.push(marker);
                    }

                    Ok(Some(LogicalExpr::AggregateFunction { fun, args, distinct }))
                } else {
                    Ok(None)
                }
            }
            _ => Ok(None),
        }
    }

    /// The predicate of an aggregate call's `FILTER (WHERE …)`, planned, or
    /// `None` when the call has none.
    ///
    /// The clause used to be dropped here without a word: `sum(v) FILTER
    /// (WHERE id <= 1)` summed every row, on every route. PostgreSQL refuses
    /// an aggregate or window call inside the predicate (42803 / 42P20), and
    /// so does this; the predicate's bare names get the plan-time check the
    /// WHERE clause gets (GH#29 V2), so an unknown column is 42703 even over
    /// an empty table.
    fn aggregate_filter(&self, func: &sqlparser::ast::Function) -> Result<Option<LogicalExpr>> {
        let Some(filter) = func.filter.as_deref() else {
            return Ok(None);
        };
        let predicate = self.expr_to_logical(filter)?;
        if let Some(refusal) = Self::aggregate_or_window_in_filter(&predicate) {
            return Err(Error::query_execution(refusal));
        }
        self.refuse_unresolved(std::slice::from_ref(&predicate), &[])?;
        Ok(Some(predicate))
    }

    /// `agg(x) FILTER (WHERE p)` is planned as `agg(CASE WHEN p THEN x END)`,
    /// and `count(*) FILTER (WHERE p)` as `count(CASE WHEN p THEN 1 END)`;
    /// with no FILTER (`predicate` `None`) the arguments come back unchanged.
    ///
    /// Exact because every aggregate this engine computes skips a NULL input:
    /// `evaluate_aggregate` drops NULLs before every function but COUNT (so
    /// before `array_agg` / `json_agg` too, which PostgreSQL would keep; if
    /// that is ever changed, those two need the predicate applied to the row
    /// instead, and `tests/aggregate_filter_tests.rs` says so), COUNT of an
    /// expression counts non-NULLs, and the streaming accumulators, the
    /// aggregate window frame and the storage pushdowns do the same. So a row
    /// the predicate rejects contributes nothing, and a row it accepts
    /// contributes what it would without the clause. DISTINCT is unaffected:
    /// the NULL the rejected rows produce is dropped after de-duplication.
    ///
    /// Folding the predicate into the argument rather than carrying it beside
    /// the call is deliberate. `LogicalExpr` is bincode-encoded in persisted
    /// plans, so a new field would make every stored plan undecodable; and an
    /// argument is something every fast path already has to understand: the
    /// count-star and PK-cardinality shortcuts and the columnar / row-store
    /// pushdowns (serial and parallel) accept only `*` or a bare column, so a
    /// CASE argument sends them to the general aggregate, and every walker
    /// that collects the columns an aggregate reads (decode hints, projection
    /// pruning, subquery materialisation) sees the predicate's columns too.
    fn filter_aggregate_args(args: Vec<LogicalExpr>, predicate: Option<&LogicalExpr>) -> Vec<LogicalExpr> {
        let Some(predicate) = predicate else {
            return args;
        };
        args.into_iter()
            .map(|arg| {
                let value = match arg {
                    LogicalExpr::Wildcard => LogicalExpr::Literal(Value::Int4(1)),
                    other => other,
                };
                LogicalExpr::Case {
                    expr: None,
                    when_then: vec![(predicate.clone(), value)],
                    else_result: None,
                }
            })
            .collect()
    }

    /// [`AGGREGATE_IN_FILTER`] / [`WINDOW_IN_FILTER`] when a FILTER predicate
    /// calls an aggregate or window function outside a subquery (a subquery
    /// is its own query level, where both are allowed).
    fn aggregate_or_window_in_filter(expr: &LogicalExpr) -> Option<&'static str> {
        let children: Vec<&LogicalExpr> = match expr {
            LogicalExpr::AggregateFunction { .. } => return Some(AGGREGATE_IN_FILTER),
            LogicalExpr::WindowFunction { .. } => return Some(WINDOW_IN_FILTER),
            LogicalExpr::BinaryExpr { left, right, .. } => vec![&**left, &**right],
            LogicalExpr::UnaryExpr { expr, .. }
            | LogicalExpr::Cast { expr, .. }
            | LogicalExpr::IsNull { expr, .. }
            | LogicalExpr::InSet { expr, .. }
            | LogicalExpr::InSubquery { expr, .. } => vec![&**expr],
            LogicalExpr::ScalarFunction { args: items, .. } | LogicalExpr::Tuple { items } => items.iter().collect(),
            LogicalExpr::Between { expr, low, high, .. } => vec![&**expr, &**low, &**high],
            LogicalExpr::InList { expr, list, .. } => std::iter::once(&**expr).chain(list).collect(),
            LogicalExpr::ArraySubscript { array, index } => vec![&**array, &**index],
            LogicalExpr::Case {
                expr,
                when_then,
                else_result,
            } => {
                let arms = when_then.iter().flat_map(|(when, then)| [when, then]);
                expr.as_deref()
                    .into_iter()
                    .chain(arms)
                    .chain(else_result.as_deref())
                    .collect()
            }
            _ => Vec::new(),
        };
        children.into_iter().find_map(Self::aggregate_or_window_in_filter)
    }

    /// Parse STRING_AGG(value, delimiter) aggregate function
    fn parse_string_agg(&self, func: &sqlparser::ast::Function) -> Result<Option<LogicalExpr>> {
        // Extract args from function
        let fun_name_str = func.name.to_string();
        let args = match &func.args {
            sqlparser::ast::FunctionArguments::List(arg_list) => {
                self.resolve_function_args_list(&fun_name_str, &arg_list.args, false, false)?
            }
            _ => return Err(Error::query_execution("STRING_AGG requires arguments")),
        };

        // GROUP_CONCAT(x) — the MySQL form, and Pagila's custom aggregate of the
        // same name — defaults the separator to ',' when called with a single
        // argument. STRING_AGG always requires an explicit delimiter, matching
        // PostgreSQL. A two-argument call uses the given literal delimiter.
        let is_group_concat = func.name.to_string().eq_ignore_ascii_case("group_concat");
        let delimiter = match args.len() {
            2 => match args.get(1) {
                Some(LogicalExpr::Literal(crate::Value::String(s))) => s.clone(),
                _ => return Err(Error::query_execution("STRING_AGG delimiter must be a string literal")),
            },
            1 if is_group_concat => ",".to_string(),
            _ => {
                return Err(Error::query_execution(
                    "STRING_AGG requires (value, delimiter); GROUP_CONCAT requires (value) or (value, delimiter)",
                ))
            }
        };

        let (distinct, order_marker) = match &func.args {
            sqlparser::ast::FunctionArguments::List(arg_list) => (
                matches!(
                    arg_list.duplicate_treatment,
                    Some(sqlparser::ast::DuplicateTreatment::Distinct)
                ),
                self.aggregate_order_by_marker(arg_list)?,
            ),
            _ => (false, None),
        };

        let value_expr = args
            .first()
            .ok_or_else(|| Error::query_execution("STRING_AGG requires a value argument"))?;
        // Only the value expression; a FILTER folds into it like any aggregate's.
        let mut value_args =
            Self::filter_aggregate_args(vec![value_expr.clone()], self.aggregate_filter(func)?.as_ref());
        if let Some(marker) = order_marker {
            value_args.push(marker);
        }
        Ok(Some(LogicalExpr::AggregateFunction {
            fun: AggregateFunction::StringAgg { delimiter },
            args: value_args,
            distinct,
        }))
    }

    /// Parse a window function expression
    fn parse_window_function(&self, func: &sqlparser::ast::Function) -> Result<LogicalExpr> {
        use super::logical_plan::{WindowFrame, WindowFrameType, WindowFunctionType};

        let func_name = func.name.to_string().to_uppercase();

        // Determine window function type
        let window_fun = match func_name.as_str() {
            "ROW_NUMBER" => WindowFunctionType::RowNumber,
            "RANK" => WindowFunctionType::Rank,
            "DENSE_RANK" => WindowFunctionType::DenseRank,
            "PERCENT_RANK" => WindowFunctionType::PercentRank,
            "CUME_DIST" => WindowFunctionType::CumeDist,
            "NTILE" => WindowFunctionType::Ntile,
            "LAG" => WindowFunctionType::Lag,
            "LEAD" => WindowFunctionType::Lead,
            "FIRST_VALUE" => WindowFunctionType::FirstValue,
            "LAST_VALUE" => WindowFunctionType::LastValue,
            "NTH_VALUE" => WindowFunctionType::NthValue,
            // Aggregate functions used as window functions
            "COUNT" => WindowFunctionType::Aggregate(AggregateFunction::Count),
            "SUM" => WindowFunctionType::Aggregate(AggregateFunction::Sum),
            "AVG" => WindowFunctionType::Aggregate(AggregateFunction::Avg),
            "MIN" => WindowFunctionType::Aggregate(AggregateFunction::Min),
            "MAX" => WindowFunctionType::Aggregate(AggregateFunction::Max),
            "ANY_VALUE" | "PG_CATALOG.ANY_VALUE" => WindowFunctionType::Aggregate(AggregateFunction::AnyValue),
            _ => {
                return Err(Error::query_execution(format!(
                    "Unknown window function: {}",
                    func_name
                )))
            }
        };

        // Parse function arguments
        let args: Vec<LogicalExpr> = match &func.args {
            sqlparser::ast::FunctionArguments::List(arg_list) => arg_list
                .args
                .iter()
                .filter_map(|arg| match arg {
                    sqlparser::ast::FunctionArg::Unnamed(func_arg_expr) => match func_arg_expr {
                        sqlparser::ast::FunctionArgExpr::Expr(expr) => self.expr_to_logical(expr).ok(),
                        _ => None,
                    },
                    _ => None,
                })
                .collect(),
            _ => vec![],
        };

        // `sum(v) FILTER (WHERE p) OVER (…)` folds into the argument exactly as
        // a plain aggregate's FILTER does (`filter_aggregate_args`). `count(*)`
        // arrives here with no argument (the frame then counts rows), so it is
        // given the `*` the plain path would have had. PostgreSQL has FILTER for
        // aggregate window calls only.
        if func.filter.is_some() && !matches!(window_fun, WindowFunctionType::Aggregate(_)) {
            return Err(Error::query_execution(FILTER_ON_NON_AGGREGATE_WINDOW));
        }
        let predicate = self.aggregate_filter(func)?;
        let args = if predicate.is_some() && args.is_empty() {
            vec![LogicalExpr::Wildcard]
        } else {
            args
        };
        let args = Self::filter_aggregate_args(args, predicate.as_ref());

        // Parse OVER clause
        let over = func
            .over
            .as_ref()
            .ok_or_else(|| Error::query_execution("Window function requires OVER clause"))?;

        // Resolve the window specification: either inline or from a named window reference
        let resolved_spec: Option<sqlparser::ast::WindowSpec>;
        let spec_ref = match over {
            sqlparser::ast::WindowType::WindowSpec(spec) => spec,
            sqlparser::ast::WindowType::NamedWindow(name) => {
                resolved_spec = Some(
                    self.get_named_window(&name.value)
                        .ok_or_else(|| Error::query_execution(format!("Window \"{}\" is not defined", name.value)))?,
                );
                resolved_spec
                    .as_ref()
                    .ok_or_else(|| Error::query_execution("Internal error resolving named window"))?
            }
        };

        // Parse window specification fields from the resolved spec
        let partition_by: Vec<LogicalExpr> = spec_ref
            .partition_by
            .iter()
            .filter_map(|expr| self.expr_to_logical(expr).ok())
            .collect();

        let order_by: Vec<(LogicalExpr, bool)> = spec_ref
            .order_by
            .iter()
            .filter_map(|order_expr| {
                self.expr_to_logical(&order_expr.expr).ok().map(|expr| {
                    let ascending = order_expr.asc.unwrap_or(true);
                    let nulls = Self::null_placement_key(ascending, order_expr.nulls_first).map(|nulls_ascending| {
                        (
                            LogicalExpr::IsNull {
                                expr: Box::new(expr.clone()),
                                is_null: true,
                            },
                            nulls_ascending,
                        )
                    });
                    nulls.into_iter().chain(std::iter::once((expr, ascending)))
                })
            })
            .flatten()
            .collect();

        let frame = spec_ref.window_frame.as_ref().map(|wf| {
            let frame_type = match wf.units {
                sqlparser::ast::WindowFrameUnits::Rows => WindowFrameType::Rows,
                sqlparser::ast::WindowFrameUnits::Range => WindowFrameType::Range,
                sqlparser::ast::WindowFrameUnits::Groups => WindowFrameType::Groups,
            };

            let start = Self::parse_frame_bound(&wf.start_bound);
            let end = wf.end_bound.as_ref().map(Self::parse_frame_bound);

            WindowFrame { frame_type, start, end }
        });

        Ok(LogicalExpr::WindowFunction {
            fun: window_fun,
            args,
            partition_by,
            order_by,
            frame,
        })
    }

    /// Parse a window frame bound
    fn parse_frame_bound(bound: &sqlparser::ast::WindowFrameBound) -> WindowFrameBound {
        use super::logical_plan::WindowFrameBound;

        match bound {
            sqlparser::ast::WindowFrameBound::CurrentRow => WindowFrameBound::CurrentRow,
            sqlparser::ast::WindowFrameBound::Preceding(None) => WindowFrameBound::UnboundedPreceding,
            sqlparser::ast::WindowFrameBound::Preceding(Some(expr)) => {
                if let sqlparser::ast::Expr::Value(sqlparser::ast::Value::Number(n, _)) = expr.as_ref() {
                    WindowFrameBound::Preceding(n.parse().unwrap_or(1))
                } else {
                    WindowFrameBound::Preceding(1)
                }
            }
            sqlparser::ast::WindowFrameBound::Following(None) => WindowFrameBound::UnboundedFollowing,
            sqlparser::ast::WindowFrameBound::Following(Some(expr)) => {
                if let sqlparser::ast::Expr::Value(sqlparser::ast::Value::Number(n, _)) = expr.as_ref() {
                    WindowFrameBound::Following(n.parse().unwrap_or(1))
                } else {
                    WindowFrameBound::Following(1)
                }
            }
        }
    }

    /// Convert sqlparser Expr to LogicalExpr (public wrapper for CHECK constraint evaluation)
    ///
    /// This method converts a sqlparser AST expression to a LogicalExpr that can be
    /// evaluated by the evaluator. Used by CHECK constraint validation.
    pub fn convert_expr_to_logical(
        &self,
        expr: &sqlparser::ast::Expr,
        _schema: Option<&crate::Schema>,
    ) -> Result<LogicalExpr> {
        self.expr_to_logical(expr)
    }

    /// Convert sqlparser Expr to LogicalExpr
    /// KanttBan #23 (v3.31.1 phase 2.3): unpack a PG literal-array
    /// expression like `'{int,int8,int2}'::regtype[]` into a list of
    /// LogicalExpr items suitable for the existing `InList` operator.
    /// Errors when the input isn't a recognised literal-array shape;
    /// callers (currently AnyOp) fall through to the original error
    /// path in that case.
    fn literal_array_to_list(&self, expr: &Expr) -> Result<Vec<LogicalExpr>> {
        use sqlparser::ast::{Expr as SqlExpr, Value as SqlValue};
        let (inner_str, elem_type) = match expr {
            SqlExpr::Cast {
                expr: inner, data_type, ..
            } => {
                let s = match inner.as_ref() {
                    SqlExpr::Value(SqlValue::SingleQuotedString(s)) => s.clone(),
                    _ => {
                        return Err(Error::query_execution(format!(
                            "ANY(array): only literal-array cast supported, got {:?}",
                            inner
                        )))
                    }
                };
                (s, data_type.clone())
            }
            _ => {
                return Err(Error::query_execution(format!(
                    "ANY(array): only literal-array cast supported, got {:?}",
                    expr
                )))
            }
        };
        // PG array literal syntax: `{a,b,c}` (curly-brace separated).
        let stripped = inner_str.trim_matches(|c: char| c == '{' || c == '}');
        let labels: Vec<&str> = stripped.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
        // If the element type is a regtype (or its array form), map
        // each label to the PG OID. Otherwise keep as text — InList's
        // string-equality semantics will at least cover identical
        // textual comparisons.
        let is_regtype = format!("{:?}", elem_type).to_uppercase().contains("REGTYPE");
        let cast_elem_type = if is_regtype {
            None
        } else {
            match self.sql_data_type_to_data_type(&elem_type) {
                Ok(DataType::Array(inner)) => match *inner {
                    DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Numeric | DataType::Boolean => {
                        Some(*inner)
                    }
                    _ => None,
                },
                _ => None,
            }
        };
        let items: Vec<LogicalExpr> = labels
            .into_iter()
            .map(|s| {
                if is_regtype {
                    let oid = regtype_label_to_oid(s);
                    LogicalExpr::Literal(Value::Int4(oid))
                } else if let Some(ref target_dt) = cast_elem_type {
                    if s.eq_ignore_ascii_case("NULL") {
                        LogicalExpr::Literal(Value::Null)
                    } else {
                        LogicalExpr::Cast {
                            expr: Box::new(LogicalExpr::Literal(Value::String(s.to_string()))),
                            data_type: target_dt.clone(),
                        }
                    }
                } else {
                    LogicalExpr::Literal(Value::String(s.to_string()))
                }
            })
            .collect();
        Ok(items)
    }

    fn array_expr_to_list(&self, expr: &Expr) -> Result<Vec<LogicalExpr>> {
        match expr {
            Expr::Array(sqlparser::ast::Array { elem, .. }) => elem
                .iter()
                .map(|item| self.expr_to_logical(item))
                .collect::<Result<Vec<_>>>(),
            Expr::Cast { expr: inner, .. } => self.array_expr_to_list(inner),
            _ => Err(Error::query_execution(format!(
                "ANY(array): unsupported array expression: {:?}",
                expr
            ))),
        }
    }

    /// The array operand of `ANY` / `ALL`, evaluated per row: a bound
    /// parameter, an array column, an array text literal (`'{2,3}'`), a
    /// function or any other expression. The evaluator accepts a
    /// `Value::Array` or PostgreSQL's `{a,b}` text form. v01.10.
    fn runtime_any_array_expr(&self, expr: &Expr) -> Result<LogicalExpr> {
        use sqlparser::ast::{Expr as SqlExpr, Value as SqlValue};

        match expr {
            SqlExpr::Value(SqlValue::Placeholder(_)) => self.expr_to_logical(expr),
            SqlExpr::Cast { expr: inner, .. } if matches!(inner.as_ref(), SqlExpr::Value(SqlValue::Placeholder(_))) => {
                self.expr_to_logical(inner)
            }
            SqlExpr::Nested(inner) => self.runtime_any_array_expr(inner),
            _ => match self.expr_to_logical(expr) {
                Ok(logical) => Ok(logical),
                // A cast to an array type the planner cannot express: the
                // evaluator reads the operand itself (array or `{..}` text).
                Err(e) => match expr {
                    SqlExpr::Cast { expr: inner, .. } => self.expr_to_logical(inner).map_err(|_| e),
                    _ => Err(e),
                },
            },
        }
    }

    /// v01.10: `left op ANY(right)` (`all == false`) and `left op ALL(right)`.
    ///
    /// `= ANY` keeps the IN-list lowering (a literal array is a plain IN list;
    /// anything else is the runtime marker the IN evaluator expands per row).
    /// Every other operator, and every `ALL`, is the quantified marker
    /// [`QUANTIFIED_MARKER_FUNCTION`], evaluated with PostgreSQL's three-valued
    /// rule: ANY is true when some element satisfies the operator, NULL when
    /// none does and a comparison was NULL, false otherwise (ALL is the dual).
    /// A shape that cannot be planned is an error, never a constant.
    fn quantified_to_logical(
        &self,
        left: &Expr,
        compare_op: &sqlparser::ast::BinaryOperator,
        right: &Expr,
        all: bool,
    ) -> Result<LogicalExpr> {
        use sqlparser::ast::BinaryOperator as SqlOp;
        let quantifier = if all { "ALL" } else { "ANY" };
        let op_symbol = match compare_op {
            SqlOp::Eq => "=",
            SqlOp::NotEq => "<>",
            SqlOp::Lt => "<",
            SqlOp::LtEq => "<=",
            SqlOp::Gt => ">",
            SqlOp::GtEq => ">=",
            other => {
                return Err(Error::query_execution(format!(
                    "operator {other} {quantifier}(...): {QUANTIFIED_UNSUPPORTED}"
                )));
            }
        };
        let logical_left = self.expr_to_logical(left)?;

        let subquery = match right {
            Expr::Subquery(q) => Some(q),
            Expr::Nested(inner) => match inner.as_ref() {
                Expr::Subquery(q) => Some(q),
                _ => None,
            },
            _ => None,
        };
        if let Some(query) = subquery {
            let subquery_plan = self.query_to_plan(super::ast_safety::clone_query_iterative(query))?;
            if !all && op_symbol == "=" && !matches!(logical_left, LogicalExpr::Tuple { .. }) {
                return Ok(LogicalExpr::InSubquery {
                    expr: Box::new(logical_left),
                    subquery: Box::new(subquery_plan),
                    negated: false,
                });
            }
            return Ok(super::quantified::wrap_subquery_quantified(
                op_symbol,
                all,
                logical_left,
                subquery_plan,
            ));
        }

        let literal_list = self
            .literal_array_to_list(right)
            .or_else(|_| self.array_expr_to_list(right))
            .ok();
        if !all && op_symbol == "=" && !matches!(logical_left, LogicalExpr::Tuple { .. }) {
            return match literal_list {
                Some(list) => Ok(LogicalExpr::InList {
                    expr: Box::new(logical_left),
                    list,
                    negated: false,
                }),
                None => Ok(LogicalExpr::InList {
                    expr: Box::new(logical_left),
                    list: vec![LogicalExpr::ScalarFunction {
                        fun: ANY_ARRAY_MARKER_FUNCTION.to_string(),
                        args: vec![self.runtime_any_array_expr(right)?],
                    }],
                    negated: false,
                }),
            };
        }
        self.quantified_marker_expr(op_symbol, all, logical_left, right, literal_list)
    }

    fn quantified_marker_expr(
        &self,
        op_symbol: &str,
        all: bool,
        logical_left: LogicalExpr,
        right: &Expr,
        literal_list: Option<Vec<LogicalExpr>>,
    ) -> Result<LogicalExpr> {
        let mut args = vec![
            LogicalExpr::Literal(Value::String(op_symbol.to_string())),
            LogicalExpr::Literal(Value::Boolean(all)),
            logical_left,
        ];
        match literal_list {
            Some(list) => {
                args.push(LogicalExpr::Literal(Value::String("list".to_string())));
                args.extend(list);
            }
            None => {
                args.push(LogicalExpr::Literal(Value::String("array".to_string())));
                args.push(self.runtime_any_array_expr(right)?);
            }
        }
        Ok(LogicalExpr::ScalarFunction {
            fun: QUANTIFIED_MARKER_FUNCTION.to_string(),
            args,
        })
    }

    fn extract_like_all_rhs(pattern: &Expr) -> Option<&Expr> {
        let Expr::Function(func) = pattern else {
            return None;
        };
        if func.name.0.len() != 1
            || !func
                .name
                .0
                .first()
                .is_some_and(|id| id.value.eq_ignore_ascii_case("all"))
            || func.over.is_some()
            || func.filter.is_some()
        {
            return None;
        }
        let sqlparser::ast::FunctionArguments::List(list) = &func.args else {
            return None;
        };
        let [sqlparser::ast::FunctionArg::Unnamed(sqlparser::ast::FunctionArgExpr::Expr(inner))] = list.args.as_slice()
        else {
            return None;
        };
        Some(inner)
    }

    fn like_any_to_logical(
        &self,
        expr: &Expr,
        pattern: &Expr,
        negated: bool,
        case_insensitive: bool,
        all: bool,
        escape_char: &Option<String>,
    ) -> Result<LogicalExpr> {
        if escape_char.is_some() {
            return Err(Error::query_execution(format!(
                "LIKE {} ... ESCAPE: {QUANTIFIED_UNSUPPORTED}",
                if all { "ALL" } else { "ANY" }
            )));
        }
        let op_symbol = match (negated, case_insensitive) {
            (false, false) => "LIKE",
            (true, false) => "NOT LIKE",
            (false, true) => "ILIKE",
            (true, true) => "NOT ILIKE",
        };
        let left_expr = self.expr_to_logical(expr)?;
        let subquery = match pattern {
            Expr::Subquery(q) => Some(q),
            Expr::Nested(inner) => match inner.as_ref() {
                Expr::Subquery(q) => Some(q),
                _ => None,
            },
            _ => None,
        };
        if let Some(query) = subquery {
            let subquery_plan = self.query_to_plan(super::ast_safety::clone_query_iterative(query))?;
            return Ok(super::quantified::wrap_subquery_quantified(
                op_symbol,
                all,
                left_expr,
                subquery_plan,
            ));
        }
        let literal_list = self
            .literal_array_to_list(pattern)
            .or_else(|_| self.array_expr_to_list(pattern))
            .ok();
        self.quantified_marker_expr(op_symbol, all, left_expr, pattern, literal_list)
    }

    pub(crate) fn expr_to_logical(&self, mut expr: &Expr) -> Result<LogicalExpr> {
        crate::stack_guard::check()?;
        while let Expr::Nested(inner) = expr {
            expr = inner.as_ref();
        }
        thread_local! {
            static PLAN_EXPR_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        }
        struct PlanExprDepthGuard;
        impl Drop for PlanExprDepthGuard {
            fn drop(&mut self) {
                PLAN_EXPR_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
            }
        }
        let depth = PLAN_EXPR_DEPTH.with(|d| {
            let next = d.get().saturating_add(1);
            d.set(next);
            next
        });
        let _guard = PlanExprDepthGuard;
        if depth > super::parser::MAX_EXPR_DEPTH + 16 {
            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
        }
        match expr {
            // HDB-009: `SELECT current_role` is PostgreSQL's own spelling and
            // the only one the auth guide shows, but it is the ONE identity
            // spelling sqlparser 0.53 does not lower to a zero-argument
            // function (it lowers CURRENT_USER / SESSION_USER / USER /
            // CURRENT_CATALOG and stops), so it arrived here as a bare column
            // reference and failed with "column not found". Lower it here.
            // Unquoted only — `"current_role"` stays a column name — and
            // CURRENT_ROLE is a reserved keyword in PostgreSQL too, so a
            // same-named column is shadowed there as well.
            Expr::Identifier(ident)
                if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("current_role") =>
            {
                Ok(LogicalExpr::ScalarFunction {
                    fun: "current_role".to_string(),
                    args: Vec::new(),
                })
            }

            Expr::Identifier(ident) => Ok(LogicalExpr::Column {
                table: None,
                name: Self::normalize_ident(ident),
            }),

            Expr::CompoundIdentifier(idents) => {
                // Handle table.column references - preserve the table qualifier for JOIN disambiguation
                if idents.len() >= 2 {
                    // SAFETY: len() >= 2 guarantees len()-2 is valid
                    let table_alias = Self::normalize_ident(
                        idents
                            .get(idents.len() - 2)
                            .ok_or_else(|| Error::query_execution("Invalid compound identifier"))?,
                    );
                    let column_name = Self::normalize_ident(
                        idents
                            .last()
                            .ok_or_else(|| Error::query_execution("Empty compound identifier"))?,
                    );
                    // Pseudo-relations with their own resolution paths: EXCLUDED
                    // (`resolve_excluded_refs`), NEW / OLD (the trigger row
                    // context in the evaluator). Never range-table entries.
                    if matches!(table_alias.as_str(), "excluded" | "new" | "old") {
                        return Ok(LogicalExpr::Column {
                            table: Some(table_alias),
                            name: column_name,
                        });
                    }
                    // GH#29: resolve the qualifier against the FROM scope at
                    // plan time and rewrite it to the qualifier the runtime
                    // schema carries. No scope pushed ⇒ lowered as before.
                    use super::scope::Resolution;
                    match self.resolve_column(Some(&table_alias), &column_name, &[]) {
                        Resolution::Unscoped => Ok(LogicalExpr::Column {
                            table: Some(table_alias),
                            name: column_name,
                        }),
                        Resolution::Resolved { qualifier } => Ok(LogicalExpr::Column {
                            table: qualifier,
                            name: column_name,
                        }),
                        Resolution::UndefinedColumn => {
                            Err(super::scope::undefined_column(Some(&table_alias), &column_name))
                        }
                        Resolution::MissingFromClauseEntry => {
                            Err(super::scope::missing_from_clause_entry(&table_alias))
                        }
                        Resolution::DuplicateAlias => Err(super::scope::duplicate_range_entry(&table_alias)),
                        Resolution::Ambiguous => Err(super::scope::ambiguous_column(&column_name)),
                    }
                } else {
                    let column_name = Self::normalize_ident(
                        idents
                            .last()
                            .ok_or_else(|| Error::query_execution("Empty compound identifier"))?,
                    );
                    Ok(LogicalExpr::Column {
                        table: None,
                        name: column_name,
                    })
                }
            }

            Expr::Value(value) => {
                // Check if this is a parameter placeholder ($1, $2, etc.)
                match value {
                    sqlparser::ast::Value::Placeholder(placeholder) => {
                        // PostgreSQL-style parameter: $1, $2, etc.
                        if placeholder.starts_with('$') {
                            let index_str = placeholder.get(1..).unwrap_or_default();
                            let index = index_str.parse::<usize>().map_err(|_| {
                                Error::query_execution(format!(
                                    "Invalid parameter placeholder: {}. Expected format: $1, $2, etc.",
                                    placeholder
                                ))
                            })?;

                            if index == 0 {
                                return Err(Error::query_execution(
                                    "Parameter indices must be 1-based (e.g., $1, $2)",
                                ));
                            }

                            Ok(LogicalExpr::Parameter { index })
                        } else {
                            Err(Error::query_execution(format!(
                                "Unsupported placeholder format: {}. Use PostgreSQL-style $N placeholders",
                                placeholder
                            )))
                        }
                    }
                    _ => Ok(LogicalExpr::Literal(self.sql_value_to_value(value)?)),
                }
            }

            // Row / tuple constructor: (a, b, c) — used in keyset-style
            // comparisons like `WHERE (created_at, id) < ($1, $2)`.
            // sqlparser represents this as `Expr::Tuple(Vec<Expr>)` or,
            // for a single-element parenthesised expression, as
            // `Expr::Nested(Box<Expr>)`, which we don't treat as a tuple.
            Expr::Tuple(items) => {
                let logical: Vec<LogicalExpr> = items
                    .iter()
                    .map(|e| self.expr_to_logical(e))
                    .collect::<Result<Vec<_>>>()?;
                Ok(LogicalExpr::Tuple { items: logical })
            }

            Expr::BinaryOp { left, op, right } => {
                if matches!(op, SqlBinaryOp::AtQuestion) {
                    return Ok(LogicalExpr::ScalarFunction {
                        fun: "jsonb_path_exists".to_string(),
                        args: vec![self.expr_to_logical(left)?, self.expr_to_logical(right)?],
                    });
                }
                let custom_pg_sym: Option<&str> = match op {
                    SqlBinaryOp::PGStartsWith => Some("^@"),
                    SqlBinaryOp::HashMinus => Some("#-"),
                    SqlBinaryOp::AtQuestion => Some("@?"),
                    SqlBinaryOp::BitwiseAnd => Some("&"),
                    SqlBinaryOp::BitwiseOr => Some("|"),
                    SqlBinaryOp::BitwiseXor | SqlBinaryOp::PGBitwiseXor => Some("#"),
                    SqlBinaryOp::PGBitwiseShiftLeft => Some("<<"),
                    SqlBinaryOp::PGBitwiseShiftRight => Some(">>"),
                    SqlBinaryOp::PGExp => Some("^"),
                    SqlBinaryOp::PGOverlap => Some("&&"),
                    SqlBinaryOp::PGCustomBinaryOperator(parts) => {
                        let sym = parts.last().map(String::as_str).unwrap_or("");
                        if !sym.is_empty() && !matches!(sym, "<->" | "<=>" | "<#>") {
                            Some(sym)
                        } else {
                            None
                        }
                    }
                    SqlBinaryOp::Custom(op_str) if !matches!(op_str.as_str(), "<->" | "<=>" | "<#>") => {
                        Some(op_str.as_str())
                    }
                    _ => None,
                };
                if let Some(op_sym) = custom_pg_sym {
                    return Ok(LogicalExpr::ScalarFunction {
                        fun: "__pg_op".to_string(),
                        args: vec![
                            LogicalExpr::Literal(Value::String(op_sym.to_string())),
                            self.expr_to_logical(left)?,
                            self.expr_to_logical(right)?,
                        ],
                    });
                }
                if matches!(op, SqlBinaryOp::Divide) && crate::sql::params::sql_dialect_name() == "mysql" {
                    return Ok(LogicalExpr::ScalarFunction {
                        fun: "__mysql_div".to_string(),
                        args: vec![self.expr_to_logical(left)?, self.expr_to_logical(right)?],
                    });
                }
                let logical_op = self.sql_binary_op_to_logical(op)?;
                let is_cmp = matches!(
                    logical_op,
                    BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                );
                let (left_expr, right_expr) = if is_cmp {
                    match (Self::unwrap_regclass_cast(left), Self::unwrap_regclass_cast(right)) {
                        (None, Some(rc_inner)) if !Self::is_text_typed_ast_expr(left) => (
                            self.expr_to_logical(left)?,
                            LogicalExpr::ScalarFunction {
                                fun: "__hdb_regclass_oid".to_string(),
                                args: vec![self.expr_to_logical(rc_inner)?],
                            },
                        ),
                        (Some(rc_inner), None) if !Self::is_text_typed_ast_expr(right) => (
                            LogicalExpr::ScalarFunction {
                                fun: "__hdb_regclass_oid".to_string(),
                                args: vec![self.expr_to_logical(rc_inner)?],
                            },
                            self.expr_to_logical(right)?,
                        ),
                        _ => (self.expr_to_logical(left)?, self.expr_to_logical(right)?),
                    }
                } else {
                    (self.expr_to_logical(left)?, self.expr_to_logical(right)?)
                };

                Ok(LogicalExpr::BinaryExpr {
                    left: Box::new(left_expr),
                    op: logical_op,
                    right: Box::new(right_expr),
                })
            }

            Expr::UnaryOp { op, expr } => {
                let logical_expr = self.expr_to_logical(expr)?;
                match op {
                    SqlUnaryOp::PGSquareRoot => {
                        return Ok(LogicalExpr::ScalarFunction {
                            fun: "sqrt".to_string(),
                            args: vec![logical_expr],
                        });
                    }
                    SqlUnaryOp::PGCubeRoot => {
                        return Ok(LogicalExpr::ScalarFunction {
                            fun: "cbrt".to_string(),
                            args: vec![logical_expr],
                        });
                    }
                    SqlUnaryOp::PGAbs => {
                        return Ok(LogicalExpr::ScalarFunction {
                            fun: "abs".to_string(),
                            args: vec![logical_expr],
                        });
                    }
                    SqlUnaryOp::PGBitwiseNot => {
                        return Ok(LogicalExpr::ScalarFunction {
                            fun: "__pg_unary_op".to_string(),
                            args: vec![LogicalExpr::Literal(Value::String("~".to_string())), logical_expr],
                        });
                    }
                    _ => {}
                }
                let logical_op = self.sql_unary_op_to_logical(op)?;

                Ok(LogicalExpr::UnaryExpr {
                    op: logical_op,
                    expr: Box::new(logical_expr),
                })
            }

            Expr::IsNull(expr) | Expr::IsUnknown(expr) => Ok(LogicalExpr::IsNull {
                expr: Box::new(self.expr_to_logical(expr)?),
                is_null: true,
            }),

            Expr::IsNotNull(expr) | Expr::IsNotUnknown(expr) => Ok(LogicalExpr::IsNull {
                expr: Box::new(self.expr_to_logical(expr)?),
                is_null: false,
            }),

            Expr::IsTrue(expr) => Ok(LogicalExpr::BinaryExpr {
                left: Box::new(self.expr_to_logical(expr)?),
                op: BinaryOperator::IsNotDistinctFrom,
                right: Box::new(LogicalExpr::Literal(Value::Boolean(true))),
            }),

            Expr::IsNotTrue(expr) => Ok(LogicalExpr::BinaryExpr {
                left: Box::new(self.expr_to_logical(expr)?),
                op: BinaryOperator::IsDistinctFrom,
                right: Box::new(LogicalExpr::Literal(Value::Boolean(true))),
            }),

            Expr::IsFalse(expr) => Ok(LogicalExpr::BinaryExpr {
                left: Box::new(self.expr_to_logical(expr)?),
                op: BinaryOperator::IsNotDistinctFrom,
                right: Box::new(LogicalExpr::Literal(Value::Boolean(false))),
            }),

            Expr::IsNotFalse(expr) => Ok(LogicalExpr::BinaryExpr {
                left: Box::new(self.expr_to_logical(expr)?),
                op: BinaryOperator::IsDistinctFrom,
                right: Box::new(LogicalExpr::Literal(Value::Boolean(false))),
            }),

            Expr::IsDistinctFrom(left, right) => Ok(LogicalExpr::BinaryExpr {
                left: Box::new(self.expr_to_logical(left)?),
                op: BinaryOperator::IsDistinctFrom,
                right: Box::new(self.expr_to_logical(right)?),
            }),

            Expr::IsNotDistinctFrom(left, right) => Ok(LogicalExpr::BinaryExpr {
                left: Box::new(self.expr_to_logical(left)?),
                op: BinaryOperator::IsNotDistinctFrom,
                right: Box::new(self.expr_to_logical(right)?),
            }),

            // Parenthesized expressions: (expr) -> unwrap and recurse
            Expr::Nested(inner) => self.expr_to_logical(inner),

            _ => self.expr_to_logical_cold(expr),
        }
    }

    #[inline(never)]
    fn expr_to_logical_cold(&self, expr: &Expr) -> Result<LogicalExpr> {
        match expr {
            Expr::Like {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => {
                if *any {
                    return self.like_any_to_logical(expr, pattern, *negated, false, false, escape_char);
                }
                if let Some(all_rhs) = Self::extract_like_all_rhs(pattern) {
                    return self.like_any_to_logical(expr, all_rhs, *negated, false, true, escape_char);
                }
                let left_expr = self.expr_to_logical(expr)?;
                let right_expr = self.expr_to_logical(pattern)?;
                // v01.7: an ESCAPE clause used to be dropped. It lowers to the
                // internal `like_escape(text, pattern, escape, ci)` call, as
                // SIMILAR TO … ESCAPE does; without one the operator keeps the
                // backslash default and the storage pushdown.
                if let Some(esc) = escape_char {
                    let call = LogicalExpr::ScalarFunction {
                        fun: "like_escape".to_string(),
                        args: vec![
                            left_expr,
                            right_expr,
                            LogicalExpr::Literal(Value::String(esc.clone())),
                            LogicalExpr::Literal(Value::Boolean(false)),
                        ],
                    };
                    return Ok(if *negated {
                        LogicalExpr::UnaryExpr {
                            op: UnaryOperator::Not,
                            expr: Box::new(call),
                        }
                    } else {
                        call
                    });
                }
                let op = if *negated {
                    BinaryOperator::NotLike
                } else {
                    BinaryOperator::Like
                };

                Ok(LogicalExpr::BinaryExpr {
                    left: Box::new(left_expr),
                    op,
                    right: Box::new(right_expr),
                })
            }

            Expr::ILike {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => {
                if *any {
                    return self.like_any_to_logical(expr, pattern, *negated, true, false, escape_char);
                }
                if let Some(all_rhs) = Self::extract_like_all_rhs(pattern) {
                    return self.like_any_to_logical(expr, all_rhs, *negated, true, true, escape_char);
                }
                let left_expr = self.expr_to_logical(expr)?;
                let right_expr = self.expr_to_logical(pattern)?;
                // v01.7: an ESCAPE clause used to be dropped. It lowers to the
                // internal `like_escape(text, pattern, escape, ci)` call, as
                // SIMILAR TO … ESCAPE does; without one the operator keeps the
                // backslash default and the storage pushdown.
                if let Some(esc) = escape_char {
                    let call = LogicalExpr::ScalarFunction {
                        fun: "like_escape".to_string(),
                        args: vec![
                            left_expr,
                            right_expr,
                            LogicalExpr::Literal(Value::String(esc.clone())),
                            LogicalExpr::Literal(Value::Boolean(true)),
                        ],
                    };
                    return Ok(if *negated {
                        LogicalExpr::UnaryExpr {
                            op: UnaryOperator::Not,
                            expr: Box::new(call),
                        }
                    } else {
                        call
                    });
                }
                let op = if *negated {
                    BinaryOperator::NotILike
                } else {
                    BinaryOperator::ILike
                };

                Ok(LogicalExpr::BinaryExpr {
                    left: Box::new(left_expr),
                    op,
                    right: Box::new(right_expr),
                })
            }

            Expr::SimilarTo {
                negated,
                expr,
                pattern,
                escape_char,
            } => {
                let left_expr = self.expr_to_logical(expr)?;
                let right_expr = self.expr_to_logical(pattern)?;

                match escape_char {
                    // No ESCAPE clause: keep the zero-risk BinaryOperator fast
                    // path. The evaluator's binary-op arm calls
                    // similar_to_pattern_to_regex with PG's default backslash
                    // escape (`Some('\\')`).
                    None => {
                        let op = if *negated {
                            BinaryOperator::NotSimilarTo
                        } else {
                            BinaryOperator::SimilarTo
                        };
                        Ok(LogicalExpr::BinaryExpr {
                            left: Box::new(left_expr),
                            op,
                            right: Box::new(right_expr),
                        })
                    }
                    // `SIMILAR TO pattern ESCAPE 'x'`: lower to the internal
                    // `similar_to_escape(text, pattern, escape_str)` scalar
                    // call (documented in the evaluator as internal-only). The
                    // raw ESCAPE string is carried as a literal so the
                    // evaluator can map ""→disabled / "x"→char / len>1→error.
                    // The negated form wraps the call in a NOT unary expr,
                    // which propagates NULL as NULL.
                    Some(esc) => {
                        let call = LogicalExpr::ScalarFunction {
                            fun: "similar_to_escape".to_string(),
                            args: vec![left_expr, right_expr, LogicalExpr::Literal(Value::String(esc.clone()))],
                        };
                        if *negated {
                            Ok(LogicalExpr::UnaryExpr {
                                op: UnaryOperator::Not,
                                expr: Box::new(call),
                            })
                        } else {
                            Ok(call)
                        }
                    }
                }
            }

            Expr::RLike {
                negated, expr, pattern, ..
            } => {
                // RLike is MySQL's regex syntax
                let left_expr = self.expr_to_logical(expr)?;
                let right_expr = self.expr_to_logical(pattern)?;
                let op = if *negated {
                    BinaryOperator::NotRegexMatch
                } else {
                    BinaryOperator::RegexMatch
                };

                Ok(LogicalExpr::BinaryExpr {
                    left: Box::new(left_expr),
                    op,
                    right: Box::new(right_expr),
                })
            }

            Expr::Function(func) => {
                // Check if this is a window function (has OVER clause)
                if func.over.is_some() {
                    return self.parse_window_function(func);
                }

                // Check if it's an aggregate function
                if let Some(aggr) = self.extract_aggregate_from_expr(expr)? {
                    return Ok(aggr);
                }
                // A FILTER on anything else used to be dropped without a word.
                if func.filter.is_some() {
                    return Err(Error::query_execution(format!(
                        "{FILTER_ON_NON_AGGREGATE_PREFIX}{} is not an aggregate function",
                        func.name
                    )));
                }

                // Otherwise treat as scalar function
                let fn_name_norm = Self::normalize_object_name(&func.name);
                if fn_name_norm.eq_ignore_ascii_case("row") {
                    let args = match &func.args {
                        sqlparser::ast::FunctionArguments::List(arg_list) => arg_list
                            .args
                            .iter()
                            .map(|arg| match arg {
                                sqlparser::ast::FunctionArg::Unnamed(sqlparser::ast::FunctionArgExpr::Expr(expr)) => {
                                    self.expr_to_logical(expr)
                                }
                                _ => Err(Error::query_execution("Complex ROW() argument not supported")),
                            })
                            .collect::<Result<Vec<_>>>()?,
                        _ => Vec::new(),
                    };
                    return Ok(LogicalExpr::ScalarFunction {
                        fun: "__pg_row".to_string(),
                        args,
                    });
                }
                let args = match &func.args {
                    sqlparser::ast::FunctionArguments::List(arg_list) => {
                        let has_named = arg_list
                            .args
                            .iter()
                            .any(|a| !matches!(a, sqlparser::ast::FunctionArg::Unnamed(_)));
                        if let Some((stored_fn, _)) = super::procedural::srf::lookup_user_function(&fn_name_norm) {
                            if has_named
                                || stored_fn
                                    .params
                                    .iter()
                                    .rfind(|p| p.mode != ParamMode::Out)
                                    .is_some_and(|p| matches!(p.data_type, DataType::Array(_)))
                            {
                                super::procedural::srf::resolve_routine_call_args(
                                    &fn_name_norm,
                                    &stored_fn.params,
                                    &arg_list.args,
                                    |e| self.expr_to_logical(e),
                                )?
                            } else {
                                let args: Result<Vec<_>> = arg_list
                                    .args
                                    .iter()
                                    .map(|arg| match arg {
                                        sqlparser::ast::FunctionArg::Unnamed(
                                            sqlparser::ast::FunctionArgExpr::Expr(expr),
                                        ) => self.expr_to_logical(expr),
                                        _ => Err(Error::query_execution("Complex function args not supported")),
                                    })
                                    .collect();
                                args?
                            }
                        } else {
                            let fun_name_str = func.name.to_string();
                            let shard_own_typed = crate::shard::hash::takes_own_typed_variadic(&fun_name_str);
                            self.resolve_function_args_list(&fun_name_str, &arg_list.args, false, shard_own_typed)?
                        }
                    }
                    _ => vec![],
                };

                Ok(LogicalExpr::ScalarFunction {
                    fun: func.name.to_string(),
                    args,
                })
            }

            Expr::Interval(interval) => Ok(LogicalExpr::Literal(Value::Interval(Self::interval_to_micros(
                interval,
            )?))),

            // Array literals: ARRAY[1, 2, 3] or '[1.0, 2.0, 3.0]' (for vectors)
            Expr::Array(sqlparser::ast::Array { elem, .. }) => {
                // Check if all elements are numeric - could be vector or array
                let all_numeric = elem
                    .iter()
                    .all(|e| matches!(e, Expr::Value(sqlparser::ast::Value::Number(_, _))));
                let has_floats = elem.iter().any(|e| {
                    if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = e {
                        n.contains('.')
                    } else {
                        false
                    }
                });

                // If all floats, treat as vector for vector search compatibility
                if all_numeric && has_floats {
                    let elements: Result<Vec<f32>> = elem
                        .iter()
                        .map(|e| match e {
                            Expr::Value(sqlparser::ast::Value::Number(n, _)) => n
                                .parse::<f32>()
                                .map_err(|e| Error::query_execution(format!("Invalid vector element: {}", e))),
                            _ => Err(Error::query_execution("Vector elements must be numbers")),
                        })
                        .collect();
                    Ok(LogicalExpr::Literal(Value::Vector(elements?)))
                } else {
                    // General array - try literal fast-path first, fall back to runtime
                    // `__hdb_array(...)` for expressions like `ARRAY[int4multirange(...)]`.
                    let mut literal_elems = Vec::with_capacity(elem.len());
                    let mut all_literals = true;
                    for e in elem {
                        match e {
                            Expr::Value(sqlparser::ast::Value::Number(n, _)) => {
                                if let Ok(i) = n.parse::<i32>() {
                                    literal_elems.push(Value::Int4(i));
                                } else if let Ok(f) = n.parse::<f64>() {
                                    literal_elems.push(Value::Float8(f));
                                } else {
                                    return Err(Error::query_execution(format!("Invalid array element: {}", n)));
                                }
                            }
                            Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) => {
                                literal_elems.push(Value::String(s.clone()));
                            }
                            Expr::Value(sqlparser::ast::Value::Boolean(b)) => literal_elems.push(Value::Boolean(*b)),
                            Expr::Value(sqlparser::ast::Value::Null) => literal_elems.push(Value::Null),
                            _ => {
                                all_literals = false;
                                break;
                            }
                        }
                    }
                    if all_literals {
                        Ok(LogicalExpr::Literal(Value::Array(literal_elems)))
                    } else {
                        let args: Result<Vec<LogicalExpr>> = elem.iter().map(|e| self.expr_to_logical(e)).collect();
                        Ok(LogicalExpr::ScalarFunction {
                            fun: "__hdb_array".to_string(),
                            args: args?,
                        })
                    }
                }
            }

            // Cast/TypedString for PostgreSQL 1-byte internal `"char"` type.
            Expr::Cast { expr, data_type, .. } => {
                if let SqlDataType::Custom(name, mods) = data_type {
                    if mods.is_empty() {
                        let raw_name = name.to_string();
                        if raw_name.trim().strip_prefix("pg_catalog.").unwrap_or(raw_name.trim()) == "\"char\"" {
                            let logical_expr = self.expr_to_logical(expr)?;
                            return Ok(LogicalExpr::ScalarFunction {
                                fun: "__pg_internal_char".to_string(),
                                args: vec![logical_expr],
                            });
                        }
                        if let Some(fields) = self.resolve_sql_composite_fields(&raw_name) {
                            let mut cur = expr.as_ref();
                            while let Expr::Nested(inner) = cur {
                                cur = inner.as_ref();
                            }
                            let row_items: Option<Vec<&Expr>> = match cur {
                                Expr::Tuple(items) => Some(items.iter().collect()),
                                Expr::Function(f)
                                    if Self::normalize_object_name(&f.name).eq_ignore_ascii_case("row") =>
                                {
                                    match &f.args {
                                        sqlparser::ast::FunctionArguments::List(arg_list) => {
                                            let mut items = Vec::with_capacity(arg_list.args.len());
                                            let mut all_unnamed = true;
                                            for a in &arg_list.args {
                                                if let sqlparser::ast::FunctionArg::Unnamed(
                                                    sqlparser::ast::FunctionArgExpr::Expr(e),
                                                ) = a
                                                {
                                                    items.push(e);
                                                } else {
                                                    all_unnamed = false;
                                                    break;
                                                }
                                            }
                                            all_unnamed.then_some(items)
                                        }
                                        _ => Some(Vec::new()),
                                    }
                                }
                                _ => None,
                            };
                            if let Some(items) = row_items {
                                if items.len() != fields.len() {
                                    return Err(Error::query_execution(format!(
                                        "cannot cast tuple with {} elements to composite type \"{}\" with {} attributes",
                                        items.len(),
                                        raw_name,
                                        fields.len()
                                    )));
                                }
                                let mut lowered = Vec::with_capacity(items.len());
                                for (item, (_, field_dt)) in items.into_iter().zip(fields.iter()) {
                                    let le = self.expr_to_logical(item)?;
                                    if *field_dt != DataType::Text {
                                        lowered.push(LogicalExpr::Cast {
                                            expr: Box::new(le),
                                            data_type: field_dt.clone(),
                                        });
                                    } else {
                                        lowered.push(le);
                                    }
                                }
                                return Ok(LogicalExpr::ScalarFunction {
                                    fun: "__pg_row".to_string(),
                                    args: lowered,
                                });
                            }
                        }
                    }
                }
                let logical_expr = self.expr_to_logical(expr)?;
                // ada-core compat: pgvector accepts the bare `'[1,2,3]'::vector`
                // form (no dimension) and infers the dimension from the literal.
                // Match that behavior at the CAST site so every pgvector tutorial
                // / drizzle / asyncpg snippet works out of the box. DDL still
                // requires explicit `VECTOR(n)` (sql_data_type_to_data_type at
                // planner.rs:3591 enforces it for column types).
                let target_type = match (data_type, expr.as_ref()) {
                    (sqlparser::ast::DataType::Custom(name, modifiers), inner)
                        if modifiers.is_empty() && name.to_string().eq_ignore_ascii_case("vector") =>
                    {
                        if let sqlparser::ast::Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) = inner {
                            // Infer dimension by counting elements of the literal.
                            let count = crate::types::parse_vector_text(s).map(|v| v.len()).unwrap_or(0);
                            if count > 0 {
                                DataType::Vector(count)
                            } else {
                                return Err(Error::query_execution(
                                    "bare ::vector cast requires a non-empty literal to infer dimension; \
                                     use ::vector(N) for parameter or column-typed sources"
                                        .to_string(),
                                ));
                            }
                        } else {
                            // Not a literal string (an ARRAY[..], a bound parameter, a
                            // column): the dimension is the value's own. Zero marks
                            // "infer" for the evaluator, which never sees a real
                            // VECTOR(0) because DDL and `::vector(0)` are refused.
                            DataType::Vector(0)
                        }
                    }
                    _ => self.sql_data_type_to_data_type(data_type)?,
                };
                if matches!(target_type, DataType::Int4 | DataType::Int8) {
                    if let Some(rc_inner) = Self::unwrap_regclass_cast(expr) {
                        return Ok(LogicalExpr::Cast {
                            expr: Box::new(LogicalExpr::ScalarFunction {
                                fun: "__hdb_regclass_oid".to_string(),
                                args: vec![self.expr_to_logical(rc_inner)?],
                            }),
                            data_type: target_type,
                        });
                    }
                }
                if let Some(wrapped) = self.wrap_domain_cast_if_registered(data_type, logical_expr.clone())? {
                    return Ok(wrapped);
                }
                Ok(LogicalExpr::Cast {
                    expr: Box::new(logical_expr),
                    data_type: target_type,
                })
            }

            Expr::Subscript { expr, subscript } => match subscript.as_ref() {
                sqlparser::ast::Subscript::Index { index } => Ok(LogicalExpr::ArraySubscript {
                    array: Box::new(self.expr_to_logical(expr)?),
                    index: Box::new(self.expr_to_logical(index)?),
                }),
                sqlparser::ast::Subscript::Slice { .. } => Err(Error::query_execution(
                    "Array slice subscripting is not yet supported in SQL expressions",
                )),
            },

            // IN list: expr IN (val1, val2, ...)
            Expr::InList { expr, list, negated } => {
                let logical_expr = self.expr_to_logical(expr)?;
                let logical_list: Vec<LogicalExpr> = list
                    .iter()
                    .map(|e| self.expr_to_logical(e))
                    .collect::<Result<Vec<_>>>()?;
                Ok(LogicalExpr::InList {
                    expr: Box::new(logical_expr),
                    list: logical_list,
                    negated: *negated,
                })
            }

            // KanttBan #23 (v3.31.1 phase 2.3): `x = ANY(arr)` and
            // `x <> ANY(arr)` — equivalent to `x IN (a, b, …)`
            // for literal arrays, with runtime expansion for bound
            // parameter arrays. drizzle-kit's getColumnsInfoQuery uses
            // `a.atttypid = ANY ('{int,int8,int2}'::regtype[])` for
            // SERIAL detection. Convert at plan time so the existing
            // InList operator handles evaluation.
            //
            // Column-array and subquery-array ANY still need true
            // executor support and fall back in the AnyOp arm below.
            Expr::AnyOp {
                left,
                compare_op,
                right,
                is_some: _,
            } => self.quantified_to_logical(left, compare_op, right, false),
            // v01.10: `x op ALL(array)`, the dual of ANY.
            Expr::AllOp {
                left,
                compare_op,
                right,
            } => self.quantified_to_logical(left, compare_op, right, true),

            // Scalar subquery: `(SELECT col FROM t WHERE ...)` used as
            // an expression. We don't materialise here because the
            // caller (e.g. UPDATE SET) needs to supply the outer-row
            // context for correlation. At simple-evaluation sites the
            // evaluator materialises uncorrelated cases via
            // `materialize_subqueries`.
            Expr::Subquery(subquery) => {
                let plan = self.query_to_plan(super::ast_safety::clone_query_iterative(subquery))?;
                Ok(LogicalExpr::ScalarSubquery {
                    subquery: Box::new(plan),
                })
            }

            // IN subquery: expr IN (SELECT ...)
            Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                // Convert subquery to a logical plan (iteratively cloned)
                let subquery_plan = self.query_to_plan(super::ast_safety::clone_query_iterative(subquery))?;
                let logical_expr = self.expr_to_logical(expr)?;
                if matches!(logical_expr, LogicalExpr::Tuple { .. }) {
                    return Ok(super::quantified::wrap_subquery_quantified(
                        if *negated { "<>" } else { "=" },
                        *negated,
                        logical_expr,
                        subquery_plan,
                    ));
                }
                Ok(LogicalExpr::InSubquery {
                    expr: Box::new(logical_expr),
                    subquery: Box::new(subquery_plan),
                    negated: *negated,
                })
            }

            // EXISTS subquery: EXISTS (SELECT ...)
            Expr::Exists { subquery, negated } => {
                let subquery_plan = self.query_to_plan(super::ast_safety::clone_query_iterative(subquery))?;
                Ok(LogicalExpr::Exists {
                    subquery: Box::new(subquery_plan),
                    negated: *negated,
                })
            }

            // BETWEEN: expr BETWEEN low AND high
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => Ok(LogicalExpr::Between {
                expr: Box::new(self.expr_to_logical(expr)?),
                low: Box::new(self.expr_to_logical(low)?),
                high: Box::new(self.expr_to_logical(high)?),
                negated: *negated,
            }),

            // CASE expression
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                // Convert operand (if present)
                let expr = if let Some(op) = operand {
                    Some(Box::new(self.expr_to_logical(op)?))
                } else {
                    None
                };

                // Convert WHEN conditions and THEN results
                let when_then: Vec<(LogicalExpr, LogicalExpr)> = conditions
                    .iter()
                    .zip(results.iter())
                    .map(|(cond, res)| Ok((self.expr_to_logical(cond)?, self.expr_to_logical(res)?)))
                    .collect::<Result<Vec<_>>>()?;

                // Convert ELSE result (if present)
                let else_result = if let Some(e) = else_result {
                    Some(Box::new(self.expr_to_logical(e)?))
                } else {
                    None
                };

                Ok(LogicalExpr::Case {
                    expr,
                    when_then,
                    else_result,
                })
            }

            // EXTRACT(<field> FROM <expr>) — lower to a scalar function
            // call `__extract_<field>(expr)`. The evaluator has dedicated
            // handlers for each field and returns the same type as
            // stock Postgres (double precision for EPOCH, int8 for
            // everything else).
            Expr::Extract { field, expr: inner, .. } => {
                let arg = self.expr_to_logical(inner)?;
                let fun_name = format!("__extract_{}", format!("{field:?}").to_lowercase());
                Ok(LogicalExpr::ScalarFunction {
                    fun: fun_name,
                    args: vec![arg],
                })
            }

            // TYPE 'literal' forms — `TIMESTAMP '2026-01-01'`,
            // `DATE '2026-01-01'`, `TIME '12:00:00'`, `BOOL 'true'`.
            // Lower to a CAST so the evaluator's existing coercion
            // machinery handles the parse.
            Expr::TypedString { data_type, value } => {
                if matches!(data_type, sqlparser::ast::DataType::Custom(name, mods) if mods.is_empty() && name.to_string().trim().strip_prefix("pg_catalog.").unwrap_or(name.to_string().trim()) == "\"char\"")
                {
                    return Ok(LogicalExpr::ScalarFunction {
                        fun: "__pg_internal_char".to_string(),
                        args: vec![LogicalExpr::Literal(Value::String(value.clone()))],
                    });
                }
                let dt = self.sql_data_type_to_data_type(data_type)?;
                let base_cast = LogicalExpr::Cast {
                    expr: Box::new(LogicalExpr::Literal(Value::String(value.clone()))),
                    data_type: dt,
                };
                if let Some(wrapped) =
                    self.wrap_domain_cast_if_registered(data_type, LogicalExpr::Literal(Value::String(value.clone())))?
                {
                    return Ok(wrapped);
                }
                Ok(base_cast)
            }

            // Quirk D from the dashboard cutover: SQL-standard
            // `SUBSTRING (s FROM x [FOR y])` and the special bracket form
            // are first-class AST nodes in sqlparser, distinct from the
            // function form `SUBSTR(s, x, y)`. Desugar them into the same
            // `substr` ScalarFunction the executor already handles.
            //
            // - `SUBSTRING(s FROM x FOR y)` → `substr(s, x, y)`
            // - `SUBSTRING(s FROM x)`       → `substr(s, x)` (open-ended)
            // - `SUBSTRING(s FOR y)`        → `substr(s, 1, y)` (start at 1)
            Expr::Substring {
                expr: inner,
                substring_from,
                substring_for,
                ..
            } => {
                let s = self.expr_to_logical(inner)?;
                let mut args = vec![s];
                match (substring_from, substring_for) {
                    (Some(from), Some(for_)) => {
                        args.push(self.expr_to_logical(from)?);
                        args.push(self.expr_to_logical(for_)?);
                    }
                    (Some(from), None) => {
                        args.push(self.expr_to_logical(from)?);
                    }
                    (None, Some(for_)) => {
                        args.push(LogicalExpr::Literal(Value::Int8(1)));
                        args.push(self.expr_to_logical(for_)?);
                    }
                    (None, None) => {} // SUBSTRING(s) with no slice — pass-through
                }
                Ok(LogicalExpr::ScalarFunction {
                    fun: "substr".to_string(),
                    args,
                })
            }

            // sqlparser parses the SQL-standard spellings `FLOOR(x)` and `CEIL(x)`
            // into dedicated AST nodes (they also admit `FLOOR(ts TO DAY)` and a
            // scale argument), so they never reached the plain function-call arm
            // and every `SELECT floor(x)` failed as "not yet supported" while
            // `ceiling(x)` — a plain call — worked. The plain numeric form lowers
            // to the scalar functions the evaluator already implements; the
            // datetime and scale forms, which PostgreSQL does not have, stay
            // refused rather than approximated.
            Expr::Floor {
                expr: inner,
                field: sqlparser::ast::CeilFloorKind::DateTimeField(sqlparser::ast::DateTimeField::NoDateTime),
            } => Ok(LogicalExpr::ScalarFunction {
                fun: "floor".to_string(),
                args: vec![self.expr_to_logical(inner)?],
            }),
            Expr::Ceil {
                expr: inner,
                field: sqlparser::ast::CeilFloorKind::DateTimeField(sqlparser::ast::DateTimeField::NoDateTime),
            } => Ok(LogicalExpr::ScalarFunction {
                fun: "ceil".to_string(),
                args: vec![self.expr_to_logical(inner)?],
            }),

            Expr::Collate { expr, collation } => Ok(LogicalExpr::ScalarFunction {
                fun: "__pg_collate".to_string(),
                args: vec![
                    self.expr_to_logical(expr)?,
                    LogicalExpr::Literal(Value::String(collation.to_string())),
                ],
            }),
            Expr::AtTimeZone { timestamp, time_zone } => Ok(LogicalExpr::ScalarFunction {
                fun: "__pg_at_time_zone".to_string(),
                args: vec![self.expr_to_logical(timestamp)?, self.expr_to_logical(time_zone)?],
            }),
            Expr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                let mut args = vec![
                    self.expr_to_logical(expr)?,
                    self.expr_to_logical(overlay_what)?,
                    self.expr_to_logical(overlay_from)?,
                ];
                if let Some(count) = overlay_for {
                    args.push(self.expr_to_logical(count)?);
                }
                Ok(LogicalExpr::ScalarFunction {
                    fun: "__pg_overlay".to_string(),
                    args,
                })
            }
            Expr::Position { expr, r#in } => Ok(LogicalExpr::ScalarFunction {
                fun: "strpos".to_string(),
                args: vec![self.expr_to_logical(r#in)?, self.expr_to_logical(expr)?],
            }),
            Expr::CompositeAccess { expr: inner, key } => {
                let row_logical = self.expr_to_logical(inner)?;
                let key_norm = Self::normalize_ident(key);
                if let Some(fields) = self.infer_composite_fields_of_expr(inner) {
                    let Some((idx, (_, field_dt))) = fields
                        .iter()
                        .enumerate()
                        .find(|(_, (fname, _))| fname.eq_ignore_ascii_case(&key_norm))
                    else {
                        return Err(Error::sql_state(
                            "42703",
                            format!("column \"{}\" not found in composite type", key_norm),
                        ));
                    };
                    let extract = LogicalExpr::ScalarFunction {
                        fun: "__pg_composite_field_idx".to_string(),
                        args: vec![row_logical, LogicalExpr::Literal(Value::Int8(idx as i64))],
                    };
                    if *field_dt != DataType::Text {
                        Ok(LogicalExpr::Cast {
                            expr: Box::new(extract),
                            data_type: field_dt.clone(),
                        })
                    } else {
                        Ok(extract)
                    }
                } else {
                    Ok(LogicalExpr::ScalarFunction {
                        fun: "__pg_composite_field_name".to_string(),
                        args: vec![row_logical, LogicalExpr::Literal(Value::String(key_norm))],
                    })
                }
            }

            _ => Err(Error::query_execution(format!(
                "Expression not yet supported: {:?}",
                expr
            ))),
        }
    }

    fn resolve_sql_composite_fields(&self, raw_type_name: &str) -> Option<Vec<(String, DataType)>> {
        let catalog = self.catalog?;
        let cleaned = raw_type_name.trim().trim_matches('"');
        let lookup = Self::dealias_schema(cleaned).unwrap_or_else(|| {
            cleaned
                .strip_prefix("public.")
                .or_else(|| cleaned.strip_prefix("PUBLIC."))
                .unwrap_or(cleaned)
                .to_ascii_lowercase()
        });
        crate::sql::procedural::srf::resolve_composite_or_relation_columns(catalog.storage(), &lookup)
    }

    fn resolve_scoped_column_composite_type(&self, expr: &Expr) -> Option<Vec<(String, DataType)>> {
        let catalog = self.catalog?;
        let (qualifier, col_name) = match expr {
            Expr::Identifier(id) => (None, Self::normalize_ident(id)),
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let col = Self::normalize_ident(parts.last()?);
                let qual = if parts.len() == 2 {
                    Self::normalize_ident(&parts[0])
                } else {
                    parts[..parts.len() - 1]
                        .iter()
                        .map(Self::normalize_ident)
                        .collect::<Vec<_>>()
                        .join(".")
                };
                (Some(qual), col)
            }
            _ => return None,
        };
        let scopes = self.scopes.borrow();
        let table_key = match scopes.resolve(qualifier.as_deref(), &col_name, &[]) {
            super::scope::Resolution::Resolved { qualifier: Some(rq) } => Some(rq),
            super::scope::Resolution::Resolved { qualifier: None } => scopes
                .top_entries()
                .and_then(|entries| entries.iter().find(|e| e.has_column(&col_name)))
                .and_then(|e| e.runtime_qualifier.clone()),
            _ => None,
        }?;
        let opts = catalog.get_table_options(&table_key).ok()?;
        let comp_type = opts
            .column_attoptions
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&col_name))
            .and_then(|(_, attrs)| attrs.get("__composite_type"))?;
        self.resolve_sql_composite_fields(comp_type)
    }

    fn infer_composite_fields_of_expr(&self, expr: &Expr) -> Option<Vec<(String, DataType)>> {
        match expr {
            Expr::Nested(inner) => self.infer_composite_fields_of_expr(inner),
            Expr::Cast {
                data_type: SqlDataType::Custom(name, mods),
                ..
            } if mods.is_empty() => self.resolve_sql_composite_fields(&name.to_string()),
            Expr::Subscript { expr: arr, .. } => {
                let mut cur = arr.as_ref();
                while let Expr::Nested(inner) = cur {
                    cur = inner.as_ref();
                }
                match cur {
                    Expr::Cast {
                        data_type:
                            SqlDataType::Array(
                                sqlparser::ast::ArrayElemTypeDef::SquareBracket(inner, _)
                                | sqlparser::ast::ArrayElemTypeDef::AngleBracket(inner)
                                | sqlparser::ast::ArrayElemTypeDef::Parenthesis(inner),
                            ),
                        ..
                    } => {
                        if let SqlDataType::Custom(name, mods) = inner.as_ref() {
                            if mods.is_empty() {
                                return self.resolve_sql_composite_fields(&name.to_string());
                            }
                        }
                        None
                    }
                    Expr::Array(sqlparser::ast::Array { elem, .. }) => elem
                        .first()
                        .and_then(|first| self.infer_composite_fields_of_expr(first)),
                    Expr::Identifier(_) | Expr::CompoundIdentifier(_) => self.resolve_scoped_column_composite_type(cur),
                    Expr::Function(f) => {
                        let fname = Self::normalize_object_name(&f.name);
                        let (_, meta) = crate::sql::procedural::srf::lookup_user_function(&fname)?;
                        let elem = meta.composite_array_return.as_deref()?;
                        self.resolve_sql_composite_fields(elem)
                    }
                    _ => None,
                }
            }
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => self.resolve_scoped_column_composite_type(expr),
            Expr::Function(f) => {
                let fname = Self::normalize_object_name(&f.name);
                let (_, meta) = crate::sql::procedural::srf::lookup_user_function(&fname)?;
                match meta.return_shape {
                    crate::sql::procedural::meta::RoutineReturnShape::CompositeType(ref t) => {
                        self.resolve_sql_composite_fields(t)
                    }
                    crate::sql::procedural::meta::RoutineReturnShape::CompositeOut(cols) => Some(cols),
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn interval_to_micros(interval: &sqlparser::ast::Interval) -> Result<i64> {
        let value = match interval.value.as_ref() {
            Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) => s.clone(),
            Expr::Value(sqlparser::ast::Value::Number(n, _)) => n.clone(),
            other => {
                return Err(Error::query_execution(format!(
                    "Unsupported interval literal value: {other:?}"
                )))
            }
        };

        if let Some(field) = interval.leading_field.as_ref() {
            let amount = value
                .trim()
                .parse::<f64>()
                .map_err(|e| Error::query_execution(format!("Invalid interval value '{value}': {e}")))?;
            return Self::interval_unit_to_micros(amount, field);
        }

        Self::parse_interval_text(&value)
    }

    pub(crate) fn parse_interval_text(value: &str) -> Result<i64> {
        let tokens: Vec<&str> = value.split_whitespace().collect();
        if tokens.is_empty() {
            return Err(Error::query_execution(format!(
                "Unsupported interval literal '{value}'. Expected '<number> <unit>' pairs"
            )));
        }

        let mut micros = 0f64;
        let mut idx = 0;
        while let Some(&tok) = tokens.get(idx) {
            if tok.contains(':') {
                micros += Self::parse_interval_hms(tok, value)? as f64;
                idx += 1;
                continue;
            }
            let Some(&unit) = tokens.get(idx + 1) else {
                return Err(Error::query_execution(format!(
                    "Unsupported interval literal '{value}'. Expected '<number> <unit>' pairs"
                )));
            };
            let amount = tok
                .parse::<f64>()
                .map_err(|e| Error::query_execution(format!("Invalid interval amount '{tok}': {e}")))?;
            if !amount.is_finite() {
                return Err(Error::query_execution(format!("Invalid interval amount '{tok}'")));
            }
            micros += Self::interval_unit_name_to_micros(amount, unit)? as f64;
            idx += 2;
        }

        if !micros.is_finite() {
            return Err(Error::query_execution(format!("Interval '{value}' out of range")));
        }
        Ok(micros.round() as i64)
    }

    fn parse_interval_hms(tok: &str, full_value: &str) -> Result<i64> {
        let (sign, rest) = if let Some(s) = tok.strip_prefix('-') {
            (-1_i64, s)
        } else if let Some(s) = tok.strip_prefix('+') {
            (1_i64, s)
        } else {
            (1_i64, tok)
        };
        let parts: Vec<&str> = rest.split(':').collect();
        if parts.len() != 2 && parts.len() != 3 {
            return Err(Error::query_execution(format!(
                "Invalid interval syntax '{full_value}'"
            )));
        }
        let parse_digits = |part: &str| -> Option<i64> {
            (!part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
                .then(|| part.parse::<i64>().ok())
                .flatten()
        };
        let hours = parse_digits(parts.first().copied().unwrap_or_default())
            .ok_or_else(|| Error::query_execution(format!("Invalid interval syntax '{full_value}'")))?;
        let mins = parse_digits(parts.get(1).copied().unwrap_or_default())
            .filter(|&m| m < 60)
            .ok_or_else(|| Error::query_execution(format!("Invalid interval syntax '{full_value}'")))?;
        let sec_us = match parts.get(2).copied() {
            Some(sec_str) => {
                let valid_sec = match sec_str.split_once('.') {
                    Some((whole, frac)) => {
                        !whole.is_empty()
                            && whole.bytes().all(|b| b.is_ascii_digit())
                            && !frac.is_empty()
                            && frac.bytes().all(|b| b.is_ascii_digit())
                    }
                    None => !sec_str.is_empty() && sec_str.bytes().all(|b| b.is_ascii_digit()),
                };
                if !valid_sec {
                    return Err(Error::query_execution(format!(
                        "Invalid interval syntax '{full_value}'"
                    )));
                }
                let secs: f64 = sec_str
                    .parse()
                    .map_err(|_| Error::query_execution(format!("Invalid interval syntax '{full_value}'")))?;
                if !secs.is_finite() || !(0.0..60.0).contains(&secs) {
                    return Err(Error::query_execution(format!(
                        "Invalid interval syntax '{full_value}'"
                    )));
                }
                (secs * 1_000_000.0).round() as i64
            }
            None => 0,
        };
        hours
            .checked_mul(3_600_000_000)
            .and_then(|h| mins.checked_mul(60_000_000).and_then(|m| h.checked_add(m)))
            .and_then(|hm| hm.checked_add(sec_us))
            .and_then(|t| t.checked_mul(sign))
            .ok_or_else(|| Error::query_execution(format!("Interval '{full_value}' out of range")))
    }

    fn interval_unit_to_micros(amount: f64, field: &sqlparser::ast::DateTimeField) -> Result<i64> {
        use sqlparser::ast::DateTimeField;
        let micros = match field {
            // Calendar fields have no fixed microsecond width. Nano stores
            // intervals as a single i64 microsecond count (no months/years
            // component), so we APPROXIMATE: YEAR -> 365 days, MONTH -> 30 days.
            // Imprecise across leap years / variable months (e.g.
            // `DATE '2020-01-01' + INTERVAL '2' YEAR` lands on 2021-12-31), but
            // it unblocks Oracle/PostgreSQL migrations using `<date> + INTERVAL
            // 'N' YEAR/MONTH`. A precise calendar interval would require a months
            // field threaded through Value::Interval.
            DateTimeField::Year => amount * 365.0 * 86_400_000_000.0,
            DateTimeField::Month => amount * 30.0 * 86_400_000_000.0,
            DateTimeField::Week(_) => amount * 7.0 * 86_400_000_000.0,
            DateTimeField::Day => amount * 86_400_000_000.0,
            DateTimeField::Hour => amount * 3_600_000_000.0,
            DateTimeField::Minute => amount * 60_000_000.0,
            DateTimeField::Second => amount * 1_000_000.0,
            DateTimeField::Millisecond | DateTimeField::Milliseconds => amount * 1_000.0,
            DateTimeField::Microsecond | DateTimeField::Microseconds => amount,
            DateTimeField::Custom(ident) => return Self::interval_unit_name_to_micros(amount, &ident.value),
            other => {
                return Err(Error::query_execution(format!(
                    "Unsupported interval field {other}. Nano intervals are stored as microseconds"
                )))
            }
        };
        Ok(micros.round() as i64)
    }

    fn interval_unit_name_to_micros(amount: f64, unit: &str) -> Result<i64> {
        let lower = unit.trim().to_ascii_lowercase();
        let normalized = match lower.as_str() {
            "ms" | "us" => lower.as_str(),
            _ => lower.trim_end_matches('s'),
        };
        let micros = match normalized {
            "us" | "usec" | "microsecond" => amount,
            "ms" | "msec" | "millisecond" => amount * 1_000.0,
            "s" | "sec" | "second" => amount * 1_000_000.0,
            "m" | "min" | "minute" => amount * 60_000_000.0,
            "h" | "hr" | "hour" => amount * 3_600_000_000.0,
            "d" | "day" => amount * 86_400_000_000.0,
            "w" | "week" => amount * 7.0 * 86_400_000_000.0,
            // Calendar approximations, matching interval_unit_to_micros:
            // MONTH -> 30 days, YEAR -> 365 days (imprecise; Nano has no months
            // component in Value::Interval).
            "month" | "mon" => amount * 30.0 * 86_400_000_000.0,
            "year" | "yr" => amount * 365.0 * 86_400_000_000.0,
            _ => {
                return Err(Error::query_execution(format!(
                    "Unsupported interval unit '{unit}'. Nano intervals are stored as microseconds"
                )))
            }
        };
        Ok(micros.round() as i64)
    }

    /// Convert SQL value to internal Value
    /// Type a numeric literal exactly as `sql_value_to_value` does: try i32,
    /// then i64, then f64, then f32. Shared with the query-normalizer (A2) so a
    /// normalized `$n` parameter and the inline literal it replaced can never
    /// diverge in type.
    pub(crate) fn number_literal_to_value(text: &str) -> Result<Value> {
        if let Ok(i) = text.parse::<i32>() {
            Ok(Value::Int4(i))
        } else if let Ok(i) = text.parse::<i64>() {
            Ok(Value::Int8(i))
        } else if let Ok(f) = text.parse::<f64>() {
            Ok(Value::Float8(f))
        } else if let Ok(f) = text.parse::<f32>() {
            Ok(Value::Float4(f))
        } else {
            Err(Error::query_execution(format!("Invalid number: {}", text)))
        }
    }

    /// Wrap already-unquoted single-quoted-string content into a `Value`,
    /// exactly as `sql_value_to_value` does. Shared with the query-normalizer.
    pub(crate) fn single_quoted_content_to_value(content: &str) -> Value {
        Value::String(content.to_string())
    }

    fn sql_value_to_value(&self, value: &sqlparser::ast::Value) -> Result<Value> {
        match value {
            sqlparser::ast::Value::Number(n, _) => Self::number_literal_to_value(n),
            sqlparser::ast::Value::SingleQuotedString(s) => Ok(Self::single_quoted_content_to_value(s)),
            // C-style escaped string `E'...'` and unicode string `U&'...'`.
            // sqlparser has already processed their escape sequences, so the
            // stored content is the final text — lift it straight to a String.
            // Needed because psycopg renders bytea parameters as escaped
            // literals (e.g. `E'\\x89504e470001'`), which the CDC replicat's
            // INSERT ... ON CONFLICT upsert emits — previously rejected with
            // "Value type not yet supported: EscapedStringLiteral".
            sqlparser::ast::Value::EscapedStringLiteral(s) | sqlparser::ast::Value::UnicodeStringLiteral(s) => {
                Ok(Value::String(s.clone()))
            }
            // Dollar-quoted strings: `$$hello$$` or `$tag$hello$tag$`. The
            // content is already safely delimited by the parser, so we
            // just lift it to a plain String value — the tag is
            // discarded.
            sqlparser::ast::Value::DollarQuotedString(dqs) => Ok(Value::String(dqs.value.clone())),
            sqlparser::ast::Value::Boolean(b) => Ok(Value::Boolean(*b)),
            sqlparser::ast::Value::Null => Ok(Value::Null),
            _ => Err(Error::query_execution(format!(
                "Value type not yet supported: {:?}",
                value
            ))),
        }
    }

    /// Convert SQL binary operator to logical operator
    fn sql_binary_op_to_logical(&self, op: &SqlBinaryOp) -> Result<BinaryOperator> {
        match op {
            SqlBinaryOp::Plus => Ok(BinaryOperator::Plus),
            SqlBinaryOp::Minus => Ok(BinaryOperator::Minus),
            SqlBinaryOp::Multiply => Ok(BinaryOperator::Multiply),
            SqlBinaryOp::Divide => Ok(BinaryOperator::Divide),
            SqlBinaryOp::Modulo => Ok(BinaryOperator::Modulo),
            SqlBinaryOp::Eq => Ok(BinaryOperator::Eq),
            SqlBinaryOp::NotEq => Ok(BinaryOperator::NotEq),
            SqlBinaryOp::Lt => Ok(BinaryOperator::Lt),
            SqlBinaryOp::LtEq => Ok(BinaryOperator::LtEq),
            SqlBinaryOp::Gt => Ok(BinaryOperator::Gt),
            SqlBinaryOp::GtEq => Ok(BinaryOperator::GtEq),
            SqlBinaryOp::And => Ok(BinaryOperator::And),
            SqlBinaryOp::Or => Ok(BinaryOperator::Or),
            // PostgreSQL JSONB operators
            SqlBinaryOp::Arrow => Ok(BinaryOperator::JsonGet),
            SqlBinaryOp::LongArrow => Ok(BinaryOperator::JsonGetText),
            SqlBinaryOp::AtArrow => Ok(BinaryOperator::JsonContains),
            SqlBinaryOp::ArrowAt => Ok(BinaryOperator::JsonContainedBy),
            SqlBinaryOp::Question => Ok(BinaryOperator::JsonExists),
            SqlBinaryOp::QuestionPipe => Ok(BinaryOperator::JsonExistsAny),
            SqlBinaryOp::QuestionAnd => Ok(BinaryOperator::JsonExistsAll),
            // PostgreSQL vector operators
            SqlBinaryOp::Spaceship => Ok(BinaryOperator::VectorCosineDistance),
            // PostgreSQL JSON *path-extraction* operators: `jsonb #> text[]`
            // and `jsonb #>> text[]`. sqlparser renders `HashArrow` as `#>` and
            // `HashLongArrow` as `#>>`.
            //
            // History, because it is the reason this arm is commented at all:
            // `HashArrow` used to be mapped to `VectorInnerProduct`, so
            // `jsonb_col #> '{a,b}'` silently computed a vector inner product
            // instead of extracting a path — a wrong answer (a number where a
            // JSON value belongs), not an error. pgvector's inner product is
            // spelled `<#>` and is handled by the custom-operator arm below, so
            // nothing vector-related ever depended on that mapping. v4.21.0
            // replaced it with a loud error; these two variants replace the
            // error with the real thing. `JsonPathGet` / `JsonPathGetText` are
            // APPENDED at the end of `BinaryOperator` — it is reachable from the
            // bincode-persisted `LogicalExpr`.
            SqlBinaryOp::HashArrow => Ok(BinaryOperator::JsonPathGet),
            SqlBinaryOp::HashLongArrow => Ok(BinaryOperator::JsonPathGetText),
            // String concatenation operator: ||
            SqlBinaryOp::StringConcat => Ok(BinaryOperator::StringConcat),
            // Postgres FTS match operator: tsvector @@ tsquery
            SqlBinaryOp::AtAt => Ok(BinaryOperator::TsMatch),
            // PostgreSQL POSIX regex match operators: ~ ~* !~ !~*
            SqlBinaryOp::PGRegexMatch => Ok(BinaryOperator::RegexMatch),
            SqlBinaryOp::PGRegexIMatch => Ok(BinaryOperator::RegexIMatch),
            SqlBinaryOp::PGRegexNotMatch => Ok(BinaryOperator::NotRegexMatch),
            SqlBinaryOp::PGRegexNotIMatch => Ok(BinaryOperator::NotRegexIMatch),
            // PostgreSQL raw-operator spellings of LIKE/ILIKE: ~~ ~~* !~~ !~~*
            SqlBinaryOp::PGLikeMatch => Ok(BinaryOperator::Like),
            SqlBinaryOp::PGILikeMatch => Ok(BinaryOperator::ILike),
            SqlBinaryOp::PGNotLikeMatch => Ok(BinaryOperator::NotLike),
            SqlBinaryOp::PGNotILikeMatch => Ok(BinaryOperator::NotILike),
            // Vector similarity operators (pgvector compatible)
            SqlBinaryOp::Custom(op_str) => match op_str.as_str() {
                "<->" => Ok(BinaryOperator::VectorL2Distance),
                "<=>" => Ok(BinaryOperator::VectorCosineDistance),
                "<#>" => Ok(BinaryOperator::VectorInnerProduct),
                _ => Err(Error::query_execution(format!(
                    "Custom operator not supported: {}",
                    op_str
                ))),
            },
            // LIKE is not a binary operator in sqlparser v0.53+, handle separately
            _ => Err(Error::query_execution(format!(
                "Binary operator not yet supported: {:?}",
                op
            ))),
        }
    }

    /// Convert SQL unary operator to logical operator
    fn sql_unary_op_to_logical(&self, op: &SqlUnaryOp) -> Result<UnaryOperator> {
        match op {
            SqlUnaryOp::Not => Ok(UnaryOperator::Not),
            SqlUnaryOp::Minus => Ok(UnaryOperator::Minus),
            SqlUnaryOp::Plus => Ok(UnaryOperator::Plus),
            _ => Err(Error::query_execution(format!(
                "Unary operator not yet supported: {:?}",
                op
            ))),
        }
    }

    /// Convert INSERT statement to plan
    fn insert_to_plan(
        &self,
        table_name: String,
        columns: Vec<sqlparser::ast::Ident>,
        source: Box<Query>,
        returning: Option<Vec<ReturningItem>>,
        on_conflict: Option<OnConflictAction>,
    ) -> Result<LogicalPlan> {
        // Extract VALUES from query
        if let SetExpr::Values(values) = *source.body {
            let column_names = if columns.is_empty() {
                None
            } else {
                Some(columns.iter().map(Self::normalize_ident).collect())
            };

            let rows: Result<Vec<Vec<LogicalExpr>>> = values
                .rows
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|expr| {
                            // SQL `DEFAULT` keyword in a VALUES list:
                            // sqlparser classifies it as
                            // `Expr::Identifier` because `DEFAULT` isn't
                            // a keyword in the expression grammar.
                            // Emit a dedicated `DefaultValue` marker so
                            // the INSERT executor can fall through to
                            // the column's declared DEFAULT expression
                            // (or NULL if none) — matching stock
                            // PostgreSQL semantics. Drizzle emits
                            // `VALUES (default, ...)` for every INSERT.
                            if let Expr::Identifier(ident) = expr {
                                if ident.value.eq_ignore_ascii_case("DEFAULT") {
                                    return Ok(LogicalExpr::DefaultValue);
                                }
                            }
                            self.expr_to_logical(expr)
                        })
                        .collect()
                })
                .collect();

            Ok(LogicalPlan::Insert {
                table_name,
                columns: column_names,
                values: rows?,
                returning,
                on_conflict,
            })
        } else {
            // INSERT ... SELECT: plan the source query
            let column_names = if columns.is_empty() {
                None
            } else {
                Some(columns.iter().map(Self::normalize_ident).collect::<Vec<String>>())
            };

            let source_plan = self.query_to_plan(*source)?;

            // Validate column count: SELECT output columns must match target columns
            let source_col_count = source_plan.schema().columns.len();
            if let Some(ref cols) = column_names {
                // Explicit column list specified
                if source_col_count != cols.len() {
                    return Err(Error::query_execution(format!(
                        "INSERT ... SELECT column count mismatch: {} target columns but SELECT returns {} columns",
                        cols.len(),
                        source_col_count
                    )));
                }
            } else if let Some(catalog) = self.catalog {
                // No explicit column list - validate against table or view schema
                let table_schema = Self::table_or_view_schema_by_key(catalog, &table_name)?;
                if source_col_count != table_schema.columns.len() {
                    return Err(Error::query_execution(format!(
                        "INSERT ... SELECT column count mismatch: table '{}' has {} columns but SELECT returns {} columns",
                        table_name, table_schema.columns.len(), source_col_count
                    )));
                }
            }

            Ok(LogicalPlan::InsertSelect {
                table_name,
                columns: column_names,
                source: Box::new(source_plan),
                returning,
                on_conflict,
            })
        }
    }

    /// Convert CREATE TABLE to plan
    fn create_table_to_plan(
        &self,
        name: String,
        columns: Vec<SqlColumnDef>,
        if_not_exists: bool,
        sql_constraints: Vec<sqlparser::ast::TableConstraint>,
        with_options: Vec<sqlparser::ast::SqlOption>,
    ) -> Result<LogicalPlan> {
        // Stage-0 partitioning: a child `CREATE TABLE child PARTITION OF parent
        // …` was rewritten to an empty-column `CREATE TABLE child ()` by
        // `Parser::preprocess_partition_of` so sqlparser 0.53 accepts it. This
        // is the first layer with catalog access, so here we clone the parent's
        // columns and materialize `child` as an independent, self-consistent
        // standalone table (Stage-0 flatten: no tuple routing; direct child
        // DML/SELECT/DROP are correct immediately). Triggered strictly when the
        // ORIGINAL SQL carries `PARTITION OF` for THIS child name — a plain
        // `CREATE TABLE t ()` (including `… () INHERITS (…)`) has no such spec
        // and falls through to the ordinary empty-table path unchanged.
        if columns.is_empty() {
            if let (Some(catalog), Some(orig)) = (self.catalog, self.original_sql.as_deref()) {
                if let Some(spec) = crate::sql::Parser::extract_partition_of(orig) {
                    // Match the child against the CREATE target key `name`. `name`
                    // was produced by `resolve_table_create` (a bare child under
                    // `SET search_path TO s` becomes `s.child`), so the raw
                    // `spec.child` must be resolved the SAME way — the bare
                    // `normalize_partition_name` collapse would never equal a
                    // session-qualified `name`, silently skipping the column
                    // clone and leaving the child a zero-column table.
                    if self.resolve_partition_create_name(&spec.child) == name {
                        return self.partition_of_to_plan(name, if_not_exists, &spec, catalog);
                    }
                }
            }
        }

        // Extract storage modes from original SQL if available
        let storage_modes = if let Some(ref sql) = self.original_sql {
            crate::sql::Parser::extract_column_storage_modes(sql)
        } else {
            std::collections::HashMap::new()
        };

        let mut column_defs: Vec<_> = columns
            .iter()
            .map(|col| self.sql_column_def_to_column_def(col))
            .collect::<Result<Vec<_>>>()?;

        // Apply storage modes from original SQL
        for col_def in &mut column_defs {
            if let Some(mode) = storage_modes.get(&col_def.name) {
                col_def.storage_mode = *mode;
            }
        }

        if let (Some(catalog), Some(orig)) = (self.catalog, self.original_sql.as_deref()) {
            let (_parents, merged_cols) =
                crate::inherits_rules_exec::merge_inherits_column_defs(catalog, &name, orig, column_defs)?;
            column_defs = merged_cols;
        }

        // Convert sqlparser constraints to our TableConstraint type
        let mut constraints: Vec<_> = sql_constraints
            .iter()
            .filter_map(|c| self.convert_table_constraint(c, &name))
            .collect();

        // Also extract inline REFERENCES and CHECK from column definitions
        for col in &columns {
            for option in &col.options {
                match &option.option {
                    ColumnOption::ForeignKey {
                        foreign_table,
                        referred_columns,
                        on_delete,
                        on_update,
                        characteristics,
                    } => {
                        constraints.push(self.inline_reference_constraint(
                            &col.name,
                            foreign_table,
                            referred_columns,
                            on_delete.as_ref(),
                            on_update.as_ref(),
                            characteristics.as_ref(),
                        ));
                    }
                    ColumnOption::Check(expr) => {
                        // Extract column-level CHECK constraint
                        if let Ok(logical_expr) = self.expr_to_logical(expr) {
                            let check_constraint = TableConstraint::Check {
                                name: None,
                                expression: logical_expr,
                            };
                            constraints.push(check_constraint);
                        }
                    }
                    _ => {}
                }
            }
        }

        // KanttBan #20 (v3.31.0): generate the implicit
        // `CHECK (col IN ('a','b',…))` constraint for columns whose
        // declared type was a registered enum. The column's resolved
        // DataType is already TEXT (rewritten in
        // sql_data_type_to_data_type); the labels list lives in the
        // catalog. We scan the original parsed columns to identify
        // which ones were enum-typed, then append one Check
        // TableConstraint per enum column.
        if let Some(catalog) = self.catalog {
            for col in &columns {
                if let SqlDataType::Custom(object_name, _) = &col.data_type {
                    let raw_name = object_name.to_string();
                    let lookup_name = Self::dealias_schema(&raw_name).unwrap_or(raw_name);
                    let col_name = Self::normalize_ident(&col.name);
                    if let Some(labels) = catalog.get_enum_labels(&lookup_name)? {
                        let expression = LogicalExpr::InList {
                            expr: Box::new(LogicalExpr::Column {
                                table: None,
                                name: col_name.clone(),
                            }),
                            list: labels
                                .into_iter()
                                .map(|l| LogicalExpr::Literal(Value::String(l)))
                                .collect(),
                            negated: false,
                        };
                        let check_name =
                            format!("__hdb_enum_check__{}__{}", lookup_name.to_ascii_lowercase(), col_name);
                        constraints.push(TableConstraint::Check {
                            name: Some(check_name),
                            expression,
                        });
                    }
                    constraints.extend(self.domain_checks_for_column(&col.data_type, &col_name)?);
                }
            }
        }

        // Generated columns: the expression validated against the table's
        // columns, and the CHECK every write verifies the stored value by.
        crate::generated_columns::finish_create_table(&name, &column_defs, &mut constraints)?;

        // Propagate table-level PRIMARY KEY constraint to column defs.
        // WordPress uses `PRIMARY KEY (col)` at the table level, not inline.
        // Without this, col.primary_key stays false and SERIAL auto-fill never fires.
        //
        // sprinter cd879f076084: a name that matches NO declared column is a
        // hard planning error (42703), not a silent miss. This `.find()` used
        // to drop through: `CREATE TABLE t (a int, PRIMARY KEY (nosuch))`
        // reported success and created a table with NO primary key at all —
        // no column marked, and the `UNIQUE` record persisted for it in
        // `TableConstraints` naming a column that does not exist, so nothing
        // enforced it either. PostgreSQL refuses the statement
        // (`column "nosuch" named in key does not exist`); so do we, with the
        // message shape the wire classifier already maps to 42703.
        for constraint in &constraints {
            if let TableConstraint::PrimaryKey { columns: pk_cols, .. } = constraint {
                for pk_col_name in pk_cols {
                    let Some(col_def) = column_defs
                        .iter_mut()
                        .find(|c| c.name.eq_ignore_ascii_case(pk_col_name))
                    else {
                        return Err(super::scope::undefined_column(None, pk_col_name));
                    };
                    col_def.primary_key = true;
                    // Don't override not_null if already set to false by SERIAL detection
                    // (SERIAL columns must stay nullable for auto-fill: INSERT NULL → row_id)
                }
            }
        }

        // Propagate table-level UNIQUE constraints to column defs (single-column only).
        // WordPress uses `UNIQUE KEY name (col)` which the translator converts to
        // `UNIQUE(col)`.  Setting col.unique = true lets the catalog schema reflect
        // uniqueness, which SHOW INDEX and ON DUPLICATE KEY UPDATE rely on.
        for constraint in &constraints {
            if let TableConstraint::Unique { columns: uq_cols, .. } = constraint {
                if uq_cols.len() == 1 {
                    if let Some(uq_col_name) = uq_cols.first() {
                        if let Some(col_def) = column_defs
                            .iter_mut()
                            .find(|c| c.name.eq_ignore_ascii_case(uq_col_name))
                        {
                            col_def.unique = true;
                        }
                    }
                }
            }
        }

        Ok(LogicalPlan::CreateTable {
            name,
            columns: column_defs,
            if_not_exists,
            constraints,
        })
    }

    /// Convert `CREATE TABLE … AS <query>` (CTAS) to a plan.
    fn create_table_as_to_plan(
        &self,
        name: String,
        columns: &[SqlColumnDef],
        if_not_exists: bool,
        query: Query,
    ) -> Result<LogicalPlan> {
        // PostgreSQL's CTAS column list carries NAMES ONLY, and sqlparser's
        // PostgreSqlDialect requires a type on every column def — so the
        // name-only spelling `CREATE TABLE t (a, b) AS …` never parses and
        // never reaches here. What CAN arrive is a TYPED list, which
        // PostgreSQL itself rejects. Say so explicitly instead of silently
        // discarding the list (the defect class this whole change fixes).
        if !columns.is_empty() {
            return Err(Error::query_execution(
                "CREATE TABLE ... AS <query> does not accept column data types; \
                 the column list may name columns only",
            ));
        }

        // `name` has ALREADY been through `resolve_create_target`, so a
        // `CREATE TEMPORARY TABLE t AS SELECT …` arrives here keyed into this
        // session's private namespace — CTAS is not a second code path with its
        // own opinion about TEMPORARY (sprinter 1703dba8e82d). UNLOGGED / WITH
        // (…) do still reach here accepted-and-ignored; see
        // `crate::sql::temp_tables` for why UNLOGGED is safe to ignore and
        // TEMPORARY was not.
        let query_plan = self.query_to_plan(query)?;

        // `WITH [NO] DATA` has no sqlparser 0.53 grammar, so
        // `Parser::preprocess_ctas_with_data` strips the clause before parsing
        // and the intent is re-read from the ORIGINAL statement text here (the
        // `extract_partition_of` precedent). No original SQL threaded → the
        // SQL-standard default, WITH DATA.
        let with_data = !self
            .original_sql
            .as_deref()
            .is_some_and(crate::sql::Parser::extract_ctas_with_no_data);

        Ok(LogicalPlan::CreateTableAs {
            name,
            column_names: Vec::new(),
            if_not_exists,
            query: Box::new(query_plan),
            with_data,
        })
    }

    /// Derive the column list a CTAS target table is created with, from the
    /// source query's STATIC schema.
    ///
    /// Never from the rows the query returns: `WITH NO DATA` and a `WHERE
    /// false` source must still produce a correctly-shaped table, and tuple
    /// inference structurally cannot do that (an empty result yields zero
    /// columns — the exact bug being fixed). This is also why
    /// `infer_schema_from_tuples` is NOT reused here: it is a self-described
    /// HTTP-handler stopgap with generic `column_{idx}` names and lossy types,
    /// and it stays private to that handler.
    ///
    /// `explicit`, when non-empty, renames the query's columns positionally.
    pub(crate) fn ctas_target_columns(query_schema: &Schema, explicit: &[String]) -> Result<Vec<Column>> {
        let arity = query_schema.columns.len();
        if arity == 0 {
            // Defensive: the planner always tops a SELECT with a Project, so a
            // zero-column source should be unreachable. Erroring keeps the
            // "never create a zero-column table" invariant enforced rather than
            // assumed.
            return Err(Error::query_execution(
                "CREATE TABLE ... AS <query>: the query produces no columns",
            ));
        }
        if !explicit.is_empty() && explicit.len() != arity {
            return Err(Error::query_execution(if explicit.len() > arity {
                "too many column names were specified"
            } else {
                "too few column names were specified"
            }));
        }

        let mut columns: Vec<Column> = Vec::with_capacity(arity);
        for (idx, source) in query_schema.columns.iter().enumerate() {
            let name = match explicit.get(idx) {
                Some(explicit_name) => explicit_name.clone(),
                None => source.name.clone(),
            };
            // A CTAS target is a fresh standalone table: it inherits the
            // query's names and types and NOTHING else. Provenance
            // (`source_table*`) belongs to the tables the query read from;
            // DEFAULT / UNIQUE / PRIMARY KEY would fabricate constraints
            // PostgreSQL does not create for a CTAS. Mirrors the sanitising the
            // plain CreateTable executor arm does when it builds its columns.
            //
            // NOT NULL is the same class and is therefore NOT inherited either
            // (`nullable: true`, not `source.nullable`). PostgreSQL creates a
            // CTAS target with no NOT NULL constraints. Inheriting it was
            // harmless only while nothing enforced NOT NULL on this path; once
            // INSERT … SELECT enforces it, a query whose static schema says
            // NOT NULL but whose rows are NULL — the ordinary
            // `CREATE TABLE t2 AS SELECT a.id, b.val FROM a LEFT JOIN b …`,
            // where the outer join produces NULLs for a column declared NOT
            // NULL in `b` — would be rejected outright.
            columns.push(Column {
                name,
                data_type: source.data_type.clone(),
                nullable: true,
                primary_key: false,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::types::ColumnStorageMode::Default,
            });
        }

        // `Schema::new` does not validate and `get_column_index` returns the
        // FIRST match, so a duplicate name would silently shadow: every read of
        // the second column would answer with the first. Reject it, as
        // PostgreSQL does. Compared exactly (not case-insensitively) because
        // exact equality is precisely the condition under which the lookup
        // shadows.
        for (idx, column) in columns.iter().enumerate() {
            if columns.iter().take(idx).any(|earlier| earlier.name == column.name) {
                return Err(Error::query_execution(format!(
                    "column \"{}\" specified more than once",
                    column.name
                )));
            }
        }

        Ok(columns)
    }

    /// Stage-0 partitioning: build the `CreateTable` plan for a
    /// `PARTITION OF` child by cloning the parent's column shape.
    ///
    /// The parent must already exist (the corpus creates parents before
    /// children in seq order); a missing parent surfaces the catalog's own
    /// "does not exist" error class — never a panic. Only the column shape is
    /// copied: name, data type, and NOT NULL. Parent PRIMARY KEY / UNIQUE / FK /
    /// DEFAULT / IDENTITY are intentionally NOT propagated at Stage 0 — the
    /// child is a plain standalone clone, and copying keys would fabricate
    /// constraints the flatten model does not own (real parent/child linkage +
    /// routing is Stage 1).
    fn partition_of_to_plan(
        &self,
        name: String,
        if_not_exists: bool,
        spec: &crate::sql::parser::PartitionOfSpec,
        catalog: &Catalog<'_>,
    ) -> Result<LogicalPlan> {
        // Resolve the parent through the session `search_path` (not the bare
        // AST collapse): under `SET search_path TO s`, a bare `PARTITION OF
        // parent` must copy columns from `s.parent`, the key the parent was
        // created under — not a stray bare `parent` left over from another
        // schema/corpus file (which would clone the WRONG column shape).
        let parent = self.resolve_partition_name(&spec.parent);
        let schema = catalog.get_table_schema(&parent)?;
        let columns: Vec<ColumnDef> = schema
            .columns
            .iter()
            .map(|col| ColumnDef {
                name: col.name.clone(),
                data_type: col.data_type.clone(),
                not_null: !col.nullable,
                primary_key: false,
                unique: false,
                default: None,
                storage_mode: col.storage_mode,
                is_identity: false,
                identity: None,
            })
            .collect();
        // Record the partition intent for Stage 1. The bound text is stored
        // verbatim and never interpreted at Stage 0, so no bound evaluation
        // happens here. A durable partition catalog (parent↔child links + typed
        // bounds, persisted through the catalog + WAL) is Stage-1 scope; adding
        // it now would exceed a parse-accept pass, and per-statement planning
        // must stay side-effect-free (no process-global mutable state). We
        // therefore surface the captured (parent, bound) via a structured log
        // and leave the persistence hook as a marker.
        // TODO(stage-1): persist (child `name` → parent, verbatim bound) in a
        // durable partition side-record to drive INSERT routing / parent-scan
        // union / pruning.
        tracing::debug!(
            child = %name,
            parent = %parent,
            bound = %spec.bound,
            "Stage-0 PARTITION OF flattened to a standalone child (bound recorded, not routed)"
        );
        Ok(LogicalPlan::CreateTable {
            name,
            columns,
            if_not_exists,
            constraints: Vec::new(),
        })
    }

    /// Reconstruct a parsed `ObjectName` from a raw (possibly schema-qualified /
    /// double-quoted) partition table-name string, honoring double-quoted spans.
    /// Returns `None` for an empty input. Shared by the partition-name resolvers
    /// so the registration site, the DROP-cascade lookup and the column clone
    /// all rebuild the child/parent name identically before resolution.
    fn partition_object_name(raw: &str) -> Option<sqlparser::ast::ObjectName> {
        let idents: Vec<sqlparser::ast::Ident> = Self::split_dotted_ident(raw)
            .into_iter()
            .map(|(value, quoted)| {
                if quoted {
                    sqlparser::ast::Ident::with_quote('"', value)
                } else {
                    sqlparser::ast::Ident::new(value)
                }
            })
            .collect();
        if idents.is_empty() {
            None
        } else {
            Some(sqlparser::ast::ObjectName(idents))
        }
    }

    /// Resolve a raw partition parent/child REFERENCE to its storage key through
    /// the session `search_path` (the [`Self::resolve_table_ref`] two-probe —
    /// current-schema-qualified when that key exists in the catalog, else bare),
    /// instead of a pure AST→key collapse. A bare `parent` under
    /// `SET search_path TO s` therefore resolves to `s.parent` — the key the
    /// `PARTITION OF` child was created under — so registration and DROP-cascade
    /// lookup agree on the qualified key. With no current schema this is exactly
    /// `normalize_object_name`.
    ///
    /// `pub(crate)` so the DROP-cascade registration in the executor path can
    /// resolve a `PARTITION OF` parent name IDENTICALLY to how the child was
    /// planned — registration and drop-lookup must agree byte-for-byte.
    pub(crate) fn resolve_partition_name(&self, raw: &str) -> String {
        match Self::partition_object_name(raw) {
            Some(on) => self.resolve_table_ref(&on),
            None => raw.trim().to_lowercase(),
        }
    }

    /// CREATE-target sibling of [`Self::resolve_partition_name`]: resolve a raw
    /// partition CHILD name the way a CREATE target is
    /// ([`Self::resolve_table_create`] — a bare name under
    /// `SET search_path TO s` becomes `s.child` EAGERLY, no catalog probe, since
    /// the child does not exist yet). Used to match the `PARTITION OF` child
    /// against the already-resolved CREATE key. With no current schema this is
    /// exactly `normalize_object_name`.
    fn resolve_partition_create_name(&self, raw: &str) -> String {
        match Self::partition_object_name(raw) {
            Some(on) => self.resolve_table_create(&on),
            None => raw.trim().to_lowercase(),
        }
    }

    /// Split a raw dotted identifier into `(value, was_quoted)` parts, honoring
    /// double-quoted spans (a `""` inside a quoted part is an embedded quote).
    /// Quotes are stripped from the returned value.
    fn split_dotted_ident(raw: &str) -> Vec<(String, bool)> {
        let mut parts: Vec<(String, bool)> = Vec::new();
        let mut chars = raw.trim().chars().peekable();
        while chars.peek().is_some() {
            // Consume any separator dots between parts.
            while chars.peek() == Some(&'.') {
                chars.next();
            }
            match chars.peek() {
                None => break,
                Some('"') => {
                    chars.next(); // opening quote
                    let mut value = String::new();
                    while let Some(c) = chars.next() {
                        if c == '"' {
                            if chars.peek() == Some(&'"') {
                                value.push('"');
                                chars.next();
                                continue;
                            }
                            break;
                        }
                        value.push(c);
                    }
                    parts.push((value, true));
                }
                Some(_) => {
                    let mut value = String::new();
                    while let Some(&c) = chars.peek() {
                        if c == '.' || c == '"' {
                            break;
                        }
                        value.push(c);
                        chars.next();
                    }
                    let trimmed = value.trim().to_string();
                    if !trimmed.is_empty() {
                        parts.push((trimmed, false));
                    }
                }
            }
        }
        parts
    }

    /// Convert sqlparser TableConstraint to our internal representation
    fn convert_table_constraint(
        &self,
        constraint: &sqlparser::ast::TableConstraint,
        table_name: &str,
    ) -> Option<TableConstraint> {
        use sqlparser::ast::TableConstraint as SqlTC;

        match constraint {
            // Identifiers are NORMALISED, exactly as the ForeignKey arm below
            // already does it. `Ident::to_string()` re-emits the QUOTES, so
            // `UNIQUE ("email")` — the spelling Prisma, Drizzle and every
            // quoting ORM emit — produced the column name `"email"` (with the
            // quote characters). That name matches no column: the propagation
            // to `col_def.unique` below missed it, and a composite constraint
            // built an ART index on a column `insert_row_indexes` could never
            // resolve, so the index stayed empty and the constraint was
            // enforced by nothing. Unquoted spellings are unaffected
            // (`normalize_ident` lowercases them, matching how the columns
            // themselves were stored).
            SqlTC::PrimaryKey { name, columns, .. } => Some(TableConstraint::PrimaryKey {
                name: name.as_ref().map(Self::normalize_ident),
                columns: columns.iter().map(Self::normalize_ident).collect(),
            }),
            SqlTC::Unique { name, columns, .. } => Some(TableConstraint::Unique {
                name: name.as_ref().map(Self::normalize_ident),
                columns: columns.iter().map(Self::normalize_ident).collect(),
            }),
            SqlTC::ForeignKey {
                name,
                columns,
                foreign_table,
                referred_columns,
                on_delete,
                on_update,
                characteristics,
            } => {
                // Convert characteristics to deferrable/initially_deferred
                let (deferrable, initially_deferred) = characteristics
                    .as_ref()
                    .map(|c| {
                        (
                            c.deferrable.unwrap_or(false),
                            c.initially
                                .map(|i| matches!(i, sqlparser::ast::DeferrableInitial::Deferred))
                                .unwrap_or(false),
                        )
                    })
                    .unwrap_or((false, false));
                let enforcement = convert_constraint_enforcement(characteristics.as_ref());

                Some(TableConstraint::ForeignKey {
                    // HDB-005 FIX 2: NORMALISED, like the PrimaryKey/Unique
                    // arms above. `Ident::to_string()` re-emits the quote
                    // characters, so `CONSTRAINT "MyFk"` was stored under the
                    // name `"MyFk"` (quotes included) — which
                    // `information_schema.table_constraints` then reported,
                    // which `DROP CONSTRAINT MyFk` could not find, and which a
                    // SQL dump re-quoted on every cycle (`\"\"\"MyFk\"\"\"` …).
                    name: name.as_ref().map(Self::normalize_ident),
                    // Normalize identifiers so FK metadata matches the
                    // form tables/columns are stored under in the
                    // catalog. Previously `ObjectName::to_string()`
                    // preserved the original quote characters, so
                    // `REFERENCES "users"(id)` produced a
                    // `references_table = "\"users\""` that later
                    // FK-check lookups could not resolve (B36).
                    columns: columns.iter().map(Self::normalize_ident).collect(),
                    references_table: self.resolve_table_ref(foreign_table),
                    references_columns: referred_columns.iter().map(Self::normalize_ident).collect(),
                    on_delete: on_delete.as_ref().map(|a| convert_referential_action(a)),
                    on_update: on_update.as_ref().map(|a| convert_referential_action(a)),
                    deferrable,
                    initially_deferred,
                    enforcement,
                })
            }
            SqlTC::Check { name, expr } => {
                // Convert sqlparser Expr to our LogicalExpr
                match self.expr_to_logical(expr) {
                    Ok(expr) => Some(TableConstraint::Check {
                        // HDB-005 FIX 2: normalised, as above.
                        name: name.as_ref().map(Self::normalize_ident),
                        expression: expr,
                    }),
                    Err(_) => None, // Skip constraints we can't parse
                }
            }
            _ => None, // Skip Index, FulltextOrSpatial, etc.
        }
    }

    /// A column-level `REFERENCES p[(cols)] [ON DELETE …] [ON UPDATE …]
    /// [DEFERRABLE …]` as the table-level constraint it is shorthand for.
    ///
    /// Shared by the `CREATE TABLE` column loop and the `ALTER TABLE … ADD
    /// COLUMN` arm (GH#27), so the two spellings of one clause cannot drift:
    /// through v4.31.1 only `CREATE TABLE` looked at
    /// `ColumnOption::ForeignKey`; `sql_column_def_to_column_def`'s option
    /// loop discarded it, so `ADD COLUMN p INT REFERENCES parent(id)` added
    /// the column and silently threw the foreign key away — no 42P01 for a
    /// missing parent, and no enforcement for a real one.
    ///
    /// `name` stays `None` exactly as before (a named inline
    /// `CONSTRAINT c REFERENCES …` still auto-names; recorded as a separate
    /// gap). The referenced table / columns are normalised the same way the
    /// table-level branch of `convert_table_constraint` normalises them (B36).
    fn inline_reference_constraint(
        &self,
        column: &sqlparser::ast::Ident,
        foreign_table: &ObjectName,
        referred_columns: &[sqlparser::ast::Ident],
        on_delete: Option<&SqlReferentialAction>,
        on_update: Option<&SqlReferentialAction>,
        characteristics: Option<&ConstraintCharacteristics>,
    ) -> TableConstraint {
        TableConstraint::ForeignKey {
            name: None,
            columns: vec![Self::normalize_ident(column)],
            references_table: self.resolve_table_ref(foreign_table),
            references_columns: referred_columns.iter().map(Self::normalize_ident).collect(),
            on_delete: on_delete.map(convert_referential_action),
            on_update: on_update.map(convert_referential_action),
            // Mirror the table-level FK branch: PG treats
            // INITIALLY DEFERRED as implying DEFERRABLE.
            deferrable: characteristics
                .map(|c| {
                    c.deferrable.unwrap_or(false)
                        || matches!(c.initially, Some(sqlparser::ast::DeferrableInitial::Deferred))
                })
                .unwrap_or(false),
            initially_deferred: characteristics
                .and_then(|c| c.initially)
                .map(|i| matches!(i, sqlparser::ast::DeferrableInitial::Deferred))
                .unwrap_or(false),
            enforcement: convert_constraint_enforcement(characteristics),
        }
    }

    /// Convert ALTER TABLE statement to logical plan
    fn alter_table_to_plan(
        &self,
        table_name: String,
        // The SOURCE name as written. `table_name` is its already-RESOLVED
        // storage key, and a key alone cannot be decomposed back into
        // (schema, table) — `"we.ird"` in `public` and `we`.`ird` produce the
        // same string. `RENAME TO` needs the schema half, so it gets the parsed
        // name too (see `resolve_rename_target`).
        source_name: &sqlparser::ast::ObjectName,
        operations: Vec<sqlparser::ast::AlterTableOperation>,
    ) -> Result<LogicalPlan> {
        // Check if operations are empty
        if operations.is_empty() {
            return Err(Error::query_execution("ALTER TABLE requires an operation"));
        }
        // 5.0: ENABLE / DISABLE / FORCE / NO FORCE ROW LEVEL SECURITY does not
        // mutate schema/columns, so administrators can govern engine-owned
        // `_hdb_graph_*` / `_hdb_code_*` tables with RLS policies.
        if let Some(plan) = crate::rls::command::plan_table_switches(&table_name, &operations)? {
            return Ok(plan);
        }
        // An engine-owned table cannot have its schema altered or renamed by a user statement (42501).
        super::dict::reserved::refuse_engine_table_ddl(&table_name, "ALTER TABLE")?;

        // Single operation: return directly (no wrapper needed)
        if operations.len() == 1 {
            let operation = operations
                .into_iter()
                .next()
                .ok_or_else(|| Error::query_execution("ALTER TABLE requires an operation"))?;
            return self.alter_table_single_op_to_plan(table_name, source_name, operation);
        }

        // Multiple operations: plan each individually, wrap in AlterTableMulti.
        // A single operation may itself desugar to a Multi (`ADD COLUMN …
        // REFERENCES …`, see the AddColumn arm); flatten it here so a Multi
        // never nests — `execute_alter_table_op` has no Multi arm and would
        // report an internal error for `ADD COLUMN c INT REFERENCES p(id),
        // ADD COLUMN d INT`.
        let mut plans = Vec::with_capacity(operations.len());
        for operation in operations {
            let mut single = self.alter_table_single_op_to_plan(table_name.clone(), source_name, operation)?;
            match &mut single {
                LogicalPlan::AlterTableMulti { operations } => plans.extend(std::mem::take(operations)),
                _ => plans.push(single),
            }
        }
        Ok(LogicalPlan::AlterTableMulti { operations: plans })
    }

    /// Convert a single ALTER TABLE operation to a logical plan node
    fn alter_table_single_op_to_plan(
        &self,
        table_name: String,
        source_name: &sqlparser::ast::ObjectName,
        operation: sqlparser::ast::AlterTableOperation,
    ) -> Result<LogicalPlan> {
        use sqlparser::ast::AlterTableOperation;

        match operation {
            AlterTableOperation::AddColumn {
                column_def,
                if_not_exists,
                ..
            } => {
                let col_def = self.sql_column_def_to_column_def(&column_def)?;
                let generated_check = crate::generated_columns::add_column_check(
                    self.catalog
                        .and_then(|catalog| catalog.get_table_schema(&table_name).ok())
                        .as_ref(),
                    &table_name,
                    &col_def,
                )?;
                let add = LogicalPlan::AlterTableAddColumn {
                    table_name: table_name.clone(),
                    column_def: col_def,
                    if_not_exists,
                };
                // GH#27: an inline `REFERENCES` on the new column is the pair of
                // operations `ADD COLUMN c …, ADD FOREIGN KEY (c) REFERENCES …`,
                // planned as exactly that — the two plans that already exist —
                // so the foreign key goes through the ONE executor body both
                // families share (`alter_add_foreign_key` in `src/alter_table.rs`: 42P01 / 42703 /
                // 42830 validation, auto-naming, index creation) instead of a
                // new plan field. `ColumnDef` has no room for a foreign key and
                // `LogicalPlan` is persisted positionally, so nothing is added
                // to either. A column with no REFERENCES plans byte-identically
                // to before.
                //
                // sprinter 885ffe24eab6: the SAME desugaring now covers the
                // other inline constraints. `UNIQUE`, `PRIMARY KEY` and `CHECK`
                // on an `ADD COLUMN` used to be copied into `ColumnDef`'s flags
                // (or, for CHECK, dropped entirely — `ColumnDef` has no slot for
                // a predicate) and NOTHING was ever created: the column arrived,
                // no error was raised, and the declared rule was enforced by
                // nothing while `\d` still printed the flag. A UNIQUE was the
                // worst of the three, because the flag made the next RESTART
                // mint an index from it — so the same statement produced an
                // unenforced constraint before a restart and an enforced one
                // after, on the same data.
                //
                // Every constraint reaches the ONE executor body both families
                // share, and the ORDER is `[AddColumn, …constraints]` so each
                // constraint sees the column it names. Atomicity is
                // `execute_alter_table_multi`'s validate-all-first pass, which
                // knows these plans.
                let normalized_column = Self::normalize_ident(&column_def.name);
                let mut extras = Vec::new();
                extras.extend(generated_check);
                for option in &column_def.options {
                    // `CONSTRAINT <name> UNIQUE` / `… CHECK (…)` names the
                    // constraint; an unnamed one lets the executor derive
                    // PostgreSQL's conventional name.
                    let constraint_name = option.name.as_ref().map(Self::normalize_ident);
                    match &option.option {
                        ColumnOption::ForeignKey {
                            foreign_table,
                            referred_columns,
                            on_delete,
                            on_update,
                            characteristics,
                        } => {
                            let TableConstraint::ForeignKey {
                                columns,
                                references_table,
                                references_columns,
                                on_delete,
                                on_update,
                                deferrable,
                                initially_deferred,
                                enforcement,
                                ..
                            } = self.inline_reference_constraint(
                                &column_def.name,
                                foreign_table,
                                referred_columns,
                                on_delete.as_ref(),
                                on_update.as_ref(),
                                characteristics.as_ref(),
                            )
                            else {
                                continue;
                            };
                            // Deliberately `None`, unchanged from GH#27: the
                            // executor's auto-name is what the shipped
                            // behaviour records, and honouring an inline
                            // `CONSTRAINT n REFERENCES …` name here is a
                            // separate (if correct) change.
                            extras.push(LogicalPlan::AlterTableAddForeignKey {
                                table_name: table_name.clone(),
                                constraint_name: None,
                                columns,
                                references_table,
                                references_columns,
                                on_delete,
                                on_update,
                                deferrable,
                                initially_deferred,
                                enforcement,
                            });
                        }
                        ColumnOption::Unique { is_primary: false, .. } => {
                            extras.push(LogicalPlan::AlterTableAddUnique {
                                table_name: table_name.clone(),
                                constraint_name,
                                columns: vec![normalized_column.clone()],
                            });
                        }
                        ColumnOption::Unique { is_primary: true, .. } => {
                            extras.push(LogicalPlan::AlterTableAddPrimaryKey {
                                table_name: table_name.clone(),
                                constraint_name,
                                columns: vec![normalized_column.clone()],
                            });
                        }
                        ColumnOption::Check(expr) => {
                            // `?`, NOT the `if let Ok(...)` the CREATE TABLE
                            // column loop uses: an unplannable predicate must
                            // fail the statement, never vanish from it.
                            extras.push(LogicalPlan::AlterTableAddCheck {
                                table_name: table_name.clone(),
                                constraint_name,
                                expression: self.expr_to_logical(expr)?,
                            });
                        }
                        _ => {}
                    }
                }
                if let Ok(domain_checks) = self.domain_checks_for_column(&column_def.data_type, &normalized_column) {
                    for check in domain_checks {
                        if let TableConstraint::Check { name, expression } = check {
                            extras.push(LogicalPlan::AlterTableAddCheck {
                                table_name: table_name.clone(),
                                constraint_name: name,
                                expression,
                            });
                        }
                    }
                }
                if extras.is_empty() {
                    return Ok(add);
                }
                let mut operations = Vec::with_capacity(1 + extras.len());
                operations.push(add);
                operations.extend(extras);
                Ok(LogicalPlan::AlterTableMulti { operations })
            }
            AlterTableOperation::DropColumn {
                column_name,
                if_exists,
                cascade,
            } => Ok(LogicalPlan::AlterTableDropColumn {
                table_name,
                column_name: column_name.value,
                if_exists,
                cascade,
            }),
            AlterTableOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => Ok(LogicalPlan::AlterTableRenameColumn {
                table_name,
                old_column_name: old_column_name.value,
                new_column_name: new_column_name.value,
            }),
            // `RENAME TO` names a table that does not exist yet, so the target
            // identifier is normalised the way `CREATE TABLE` normalises its
            // name — NOT with `ObjectName::to_string()`, which keeps the quote
            // characters verbatim (the same B36 defect fixed above for a FK's
            // `references_table`). `ALTER TABLE "Account" RENAME TO "Account2"`
            // — the quoting Prisma and every camelCase schema emit — renamed the
            // table to the eight-character key `"Account2"` (quotes included),
            // while the source name had been normalised to `Account`. The
            // rename itself "succeeded" and every later statement failed with
            // `Table 'Account2' does not exist`: a table that could not be
            // selected, inserted into, or dropped by the name the user gave it.
            //
            // The SCHEMA half of the target key comes from the SOURCE table, not
            // from the session — see `resolve_rename_target`.
            AlterTableOperation::RenameTable { table_name: new_name } => {
                let new_table_name = Self::resolve_rename_target(&table_name, source_name, &new_name)?;
                super::dict::reserved::refuse_reserved_name(&new_table_name)?;
                Ok(LogicalPlan::AlterTableRename {
                    table_name,
                    new_table_name,
                })
            }
            AlterTableOperation::AlterColumn { column_name, op } => {
                super::alter_column_plan::plan_alter_column(self, table_name, &column_name, op)
            }
            // ALTER TABLE … ADD CONSTRAINT … FOREIGN KEY (KanttBan #5
            // against v3.27.0). drizzle-kit / Prisma / Flyway / Liquibase
            // all emit FKs as a separate ALTER TABLE step at the end of
            // their migrations so they can topologically order tables
            // without worrying about cycle resolution. Wires the
            // sqlparser ForeignKey shape through to the same
            // `catalog.add_foreign_key` API the inline-`REFERENCES`
            // path in CREATE TABLE already uses.
            AlterTableOperation::AddConstraint(sqlparser::ast::TableConstraint::ForeignKey {
                name,
                columns,
                foreign_table,
                referred_columns,
                on_delete,
                on_update,
                characteristics,
            }) => {
                let (deferrable, initially_deferred) = characteristics
                    .as_ref()
                    .map(|c| {
                        (
                            c.deferrable.unwrap_or(false),
                            c.initially
                                .map(|i| matches!(i, sqlparser::ast::DeferrableInitial::Deferred))
                                .unwrap_or(false),
                        )
                    })
                    .unwrap_or((false, false));
                let enforcement = convert_constraint_enforcement(characteristics.as_ref());
                Ok(LogicalPlan::AlterTableAddForeignKey {
                    table_name,
                    // HDB-005 FIX 2: normalised, so the name a dump's
                    // trailing `ADD CONSTRAINT "MyFk"` restores under is the
                    // name the source recorded.
                    constraint_name: name.as_ref().map(Self::normalize_ident),
                    columns: columns.iter().map(Self::normalize_ident).collect(),
                    references_table: self.resolve_table_ref(&foreign_table),
                    references_columns: referred_columns.iter().map(Self::normalize_ident).collect(),
                    on_delete: on_delete.as_ref().map(convert_referential_action),
                    on_update: on_update.as_ref().map(convert_referential_action),
                    deferrable,
                    initially_deferred,
                    enforcement,
                })
            }
            // ALTER TABLE … ADD [CONSTRAINT <name>] UNIQUE (<cols>) — the last
            // UNIQUE spelling with no plan at all. It used to fall through to
            // the catch-all below and report `Unsupported ALTER TABLE
            // operation: AddConstraint(Unique { … })`, which is a hard stop for
            // every migration tool that adds unique constraints as a trailing
            // ALTER step (Prisma, drizzle-kit, Flyway, Liquibase).
            //
            // `ADD PRIMARY KEY` deliberately stays unsupported: it would have to
            // rewrite the stored schema's `primary_key` flags and rebuild the PK
            // ART index (whose row_id key space the storage layer also uses for
            // SERIAL fill), which is a different change with a different risk
            // profile. It keeps reporting the catch-all error.
            // `ALTER TABLE … ADD [CONSTRAINT <name>] CHECK (<expr>)`
            // (sprinter 885ffe24eab6). It used to hit the catch-all below with
            // `Unsupported ALTER TABLE operation: AddConstraint(Check { … })`.
            //
            // It is wired here because the RENAME/DROP COLUMN refusals added
            // for sprinter 0f258ed23d13 tell the user to "drop the constraint,
            // rename the column, then re-create it" — advice that is
            // unfollowable while there is no statement that re-creates a CHECK.
            // Same executor body the `ADD COLUMN … CHECK` desugaring uses, so
            // the two spellings cannot drift.
            AlterTableOperation::AddConstraint(sqlparser::ast::TableConstraint::Check { name, expr }) => {
                Ok(LogicalPlan::AlterTableAddCheck {
                    table_name,
                    constraint_name: name.as_ref().map(Self::normalize_ident),
                    expression: self.expr_to_logical(&expr)?,
                })
            }
            // v05.10: `ADD [CONSTRAINT n] PRIMARY KEY (cols)` over existing
            // columns (pg_dump's spelling); the executor validates the rows
            // and builds the key's index.
            AlterTableOperation::AddConstraint(sqlparser::ast::TableConstraint::PrimaryKey {
                name, columns, ..
            }) => {
                if columns.is_empty() {
                    return Err(Error::query_execution(
                        "ALTER TABLE … ADD PRIMARY KEY requires at least one column",
                    ));
                }
                Ok(LogicalPlan::AlterTableAddPrimaryKey {
                    table_name,
                    constraint_name: name.as_ref().map(Self::normalize_ident),
                    columns: columns.iter().map(Self::normalize_ident).collect(),
                })
            }
            AlterTableOperation::AddConstraint(sqlparser::ast::TableConstraint::Unique { name, columns, .. }) => {
                if columns.is_empty() {
                    return Err(Error::query_execution(
                        "ALTER TABLE … ADD CONSTRAINT UNIQUE requires at least one column",
                    ));
                }
                Ok(LogicalPlan::AlterTableAddUnique {
                    table_name,
                    constraint_name: name.as_ref().map(Self::normalize_ident),
                    columns: columns.iter().map(Self::normalize_ident).collect(),
                })
            }
            // ALTER TABLE … DROP CONSTRAINT [IF EXISTS] name [CASCADE].
            // Migration tools (a2h's chunked loader) drop FKs before a
            // range-delete + reload pass and re-add them after. CASCADE is
            // accepted but not propagated (Nano drops the named constraint
            // only; dependent objects are handled by their own DDL).
            AlterTableOperation::DropConstraint { name, if_exists, .. } => Ok(LogicalPlan::AlterTableDropConstraint {
                table_name,
                constraint_name: name.value,
                if_exists,
            }),
            AlterTableOperation::EnableAlwaysRule { ref name }
            | AlterTableOperation::EnableReplicaRule { ref name }
            | AlterTableOperation::EnableRule { ref name }
            | AlterTableOperation::DisableRule { ref name }
            | AlterTableOperation::EnableAlwaysTrigger { ref name }
            | AlterTableOperation::EnableReplicaTrigger { ref name }
            | AlterTableOperation::EnableTrigger { ref name }
            | AlterTableOperation::DisableTrigger { ref name } => {
                use super::pg_frontend::stmt::{PgAlterTableOp, PgUtilityDdlPlan};
                let target_name = Self::normalize_ident(name);
                let pg_op = match operation {
                    AlterTableOperation::EnableAlwaysRule { .. } => PgAlterTableOp::EnableRule {
                        mode: 'A',
                        rule_name: target_name,
                    },
                    AlterTableOperation::EnableReplicaRule { .. } => PgAlterTableOp::EnableRule {
                        mode: 'R',
                        rule_name: target_name,
                    },
                    AlterTableOperation::EnableRule { .. } => PgAlterTableOp::EnableRule {
                        mode: 'O',
                        rule_name: target_name,
                    },
                    AlterTableOperation::DisableRule { .. } => PgAlterTableOp::DisableRule(target_name),
                    AlterTableOperation::EnableAlwaysTrigger { .. } => PgAlterTableOp::EnableTrigger {
                        mode: 'A',
                        target: target_name,
                    },
                    AlterTableOperation::EnableReplicaTrigger { .. } => PgAlterTableOp::EnableTrigger {
                        mode: 'R',
                        target: target_name,
                    },
                    AlterTableOperation::EnableTrigger { .. } => PgAlterTableOp::EnableTrigger {
                        mode: 'O',
                        target: target_name,
                    },
                    AlterTableOperation::DisableTrigger { .. } => PgAlterTableOp::DisableTrigger(target_name),
                    _ => unreachable!(),
                };
                Ok(LogicalPlan::PgUtilityDdl(PgUtilityDdlPlan::AlterTablePg {
                    table_name,
                    if_exists: false,
                    ops: vec![pg_op],
                    standard_alter_sql: None,
                }))
            }
            // No plan: SQLSTATE 0A000, the form in SQL words.
            _ => Err(super::alter_column_plan::unsupported_operation(&operation)),
        }
    }

    /// Convert SQL column definition to internal ColumnDef
    fn sql_column_def_to_column_def(&self, col: &SqlColumnDef) -> Result<ColumnDef> {
        let data_type = self.sql_data_type_to_data_type(&col.data_type)?;

        // Detect SERIAL/BIGSERIAL/SMALLSERIAL types (parsed as Custom)
        let is_serial = matches!(&col.data_type, SqlDataType::Custom(name, _)
        if {
            let n = name.to_string().to_uppercase();
            n == "SERIAL" || n == "BIGSERIAL" || n == "SMALLSERIAL"
        });

        let mut not_null = false;
        let mut primary_key = false;
        let mut unique = false;
        let mut default = None;

        if let (Some(catalog), SqlDataType::Custom(object_name, _)) = (self.catalog, &col.data_type) {
            let raw_name = object_name.to_string();
            let lookup_name = Self::dealias_schema(&raw_name).unwrap_or(raw_name);
            if let Ok(Some(domain)) = catalog.get_domain(&lookup_name) {
                if domain.not_null {
                    not_null = true;
                }
                if let Some(def_sql) = &domain.default_sql {
                    default = Some(self.parse_scalar_expr_sql(def_sql)?);
                }
            }
        }
        // `GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY` — SQL-standard
        // equivalent of SERIAL. Treat it the same: the column is
        // auto-generated if the user omits the value at INSERT time.
        let mut is_identity = false;
        let mut identity: Option<IdentityClause> = None;
        let mut identity_options: Option<IdentityClause> = None;

        for option in &col.options {
            match &option.option {
                ColumnOption::NotNull => not_null = true,
                ColumnOption::Unique { is_primary, .. } => {
                    if *is_primary {
                        primary_key = true;
                        not_null = true;
                    } else {
                        unique = true;
                    }
                }
                ColumnOption::Default(expr) => {
                    // The options of an identity clause travel as a default.
                    match crate::serial_columns::clause_in_default(expr)? {
                        Some(options) => identity_options = Some(options),
                        None => default = Some(self.expr_to_logical(expr)?),
                    }
                }
                // `GENERATED ALWAYS AS (expr) STORED`: the expression is the
                // column's stored default, marked (`generated_columns`).
                ColumnOption::Generated {
                    generation_expr: Some(expr),
                    generation_expr_mode,
                    ..
                } => {
                    default = Some(crate::generated_columns::plan_generated(
                        self,
                        &col.name,
                        expr,
                        generation_expr_mode.as_ref(),
                    )?);
                }
                ColumnOption::Generated {
                    generated_as:
                        generated_as @ (sqlparser::ast::GeneratedAs::Always | sqlparser::ast::GeneratedAs::ByDefault),
                    ..
                } => {
                    is_identity = true;
                    identity = Some(IdentityClause {
                        always: matches!(generated_as, sqlparser::ast::GeneratedAs::Always),
                        ..IdentityClause::default()
                    });
                }
                // `ColumnOption::ForeignKey` is deliberately NOT handled here:
                // `ColumnDef` carries no foreign key. Both callers recover it
                // themselves — the CREATE TABLE column loop and the ALTER TABLE
                // `AddColumn` arm (GH#27) — via `inline_reference_constraint`.
                // (`CHECK` on a column is likewise recovered by both callers:
                // the CREATE TABLE column loop, and the `AddColumn` arm, which
                // plans it as an `ADD CHECK` clause of the same statement.)
                _ => {}
            }
        }

        if identity.is_some() && identity_options.is_some() {
            identity = identity_options;
        }

        // SERIAL / IDENTITY columns auto-generate values: make them
        // nullable internally so omitted columns get NULL, then the
        // INSERT path fills via `next_row_id`. A column that draws from a
        // sequence of its own is settled when the table is created
        // (`serial_columns::plan_new_table`).
        if (is_serial || is_identity) && default.is_none() {
            not_null = false;
        }

        // GH#59: SQLite's rowid alias. An inline `INTEGER PRIMARY KEY`
        // only that exact spelling, as in SQLite; `INT` / `BIGINT PRIMARY KEY`
        // stay strict per #108) with no DEFAULT assigns the key when omitted.
        // It rides the SERIAL machinery: nullable internally, auto-filled from
        // the row-id allocator, which explicit keys raise.
        let rowid_alias =
            primary_key && default.is_none() && !is_identity && matches!(col.data_type, SqlDataType::Integer(_));
        if rowid_alias {
            not_null = false;
            is_identity = true;
        }

        Ok(ColumnDef {
            name: Self::normalize_ident(&col.name),
            data_type,
            not_null,
            primary_key,
            unique,
            default,
            storage_mode: crate::ColumnStorageMode::Default, // Set via ALTER TABLE ALTER COLUMN SET STORAGE
            is_identity: is_identity || is_serial,
            identity,
        })
    }

    /// Convert SQL data type to internal DataType
    pub(crate) fn sql_data_type_to_data_type(&self, data_type: &SqlDataType) -> Result<DataType> {
        match data_type {
            SqlDataType::Boolean | SqlDataType::Bool => Ok(DataType::Boolean),
            SqlDataType::SmallInt(_) | SqlDataType::Int2(_) | SqlDataType::Int16 => Ok(DataType::Int2),
            SqlDataType::Int(_) | SqlDataType::Integer(_) | SqlDataType::Int4(_) | SqlDataType::Int32 => {
                Ok(DataType::Int4)
            }
            SqlDataType::BigInt(_) | SqlDataType::Int8(_) | SqlDataType::Int64 => Ok(DataType::Int8),
            SqlDataType::Real | SqlDataType::Float32 => Ok(DataType::Float4), // REAL is Float4 in PostgreSQL
            SqlDataType::Float(_) => Ok(DataType::Float8),                    // FLOAT(n) defaults to Float8
            SqlDataType::Float4 => Ok(DataType::Float4),
            SqlDataType::Float8 | SqlDataType::Float64 | SqlDataType::Double | SqlDataType::DoublePrecision => {
                Ok(DataType::Float8)
            }
            SqlDataType::Varchar(char_len) => {
                // CharacterLength can be complex, extract simple usize if possible
                let len = char_len.as_ref().and_then(|cl| {
                    if let sqlparser::ast::CharacterLength::IntegerLength { length, .. } = cl {
                        Some(*length as usize)
                    } else {
                        None
                    }
                });
                Ok(DataType::Varchar(len))
            }
            // Fixed-length CHAR / CHARACTER. Per the SQL standard an
            // unspecified length means CHAR(1). Needed for e.g. Pagila's
            // `language.name CHARACTER(20)` — previously rejected at CREATE
            // TABLE with "Data type not yet supported: Char(..)".
            SqlDataType::Char(char_len) | SqlDataType::Character(char_len) => {
                let len = char_len
                    .as_ref()
                    .and_then(|cl| match cl {
                        sqlparser::ast::CharacterLength::IntegerLength { length, .. } => Some(*length as usize),
                        _ => None,
                    })
                    .unwrap_or(1);
                Ok(DataType::Char(len))
            }
            // Variable-length national/var character types behave as VARCHAR(n).
            SqlDataType::CharacterVarying(char_len)
            | SqlDataType::CharVarying(char_len)
            | SqlDataType::Nvarchar(char_len) => {
                let len = char_len.as_ref().and_then(|cl| {
                    if let sqlparser::ast::CharacterLength::IntegerLength { length, .. } = cl {
                        Some(*length as usize)
                    } else {
                        None
                    }
                });
                Ok(DataType::Varchar(len))
            }
            // Character large objects map to unbounded TEXT.
            SqlDataType::Clob(_)
            | SqlDataType::CharacterLargeObject(_)
            | SqlDataType::CharLargeObject(_)
            | SqlDataType::TinyText
            | SqlDataType::MediumText
            | SqlDataType::LongText => Ok(DataType::Text),
            SqlDataType::Text => Ok(DataType::Text),
            SqlDataType::Bytea | SqlDataType::Bytes(_) => Ok(DataType::Bytea),
            // GH#59: SQLite / MySQL spellings (the SQLite compatibility page lists
            // them as mapped): BLOB → BYTEA, DATETIME → TIMESTAMP, TINYINT →
            // SMALLINT, MEDIUMINT → INTEGER.
            SqlDataType::Blob(_)
            | SqlDataType::TinyBlob
            | SqlDataType::MediumBlob
            | SqlDataType::LongBlob
            | SqlDataType::Binary(_)
            | SqlDataType::Varbinary(_) => Ok(DataType::Bytea),
            SqlDataType::Datetime(_) => Ok(DataType::Timestamp),
            SqlDataType::TinyInt(_) => Ok(DataType::Int2),
            SqlDataType::MediumInt(_) => Ok(DataType::Int4),
            SqlDataType::Date => Ok(DataType::Date),
            SqlDataType::Time(_, _) => Ok(DataType::Time),
            // GH#23: `TIMESTAMPTZ` / `TIMESTAMP WITH TIME ZONE` keep sqlparser's
            // zone marker instead of collapsing to `Timestamp`, so the column is
            // described as 1184 (and its text form carries the session offset).
            SqlDataType::Timestamp(
                _,
                sqlparser::ast::TimezoneInfo::Tz | sqlparser::ast::TimezoneInfo::WithTimeZone,
            ) => Ok(DataType::Timestamptz),
            SqlDataType::Timestamp(_, _) => Ok(DataType::Timestamp),
            SqlDataType::Interval => Ok(DataType::Interval),
            SqlDataType::Uuid => Ok(DataType::Uuid),
            SqlDataType::JSON => Ok(DataType::Json),
            SqlDataType::JSONB => Ok(DataType::Jsonb),
            SqlDataType::Array(array_def) => {
                let inner = match array_def {
                    sqlparser::ast::ArrayElemTypeDef::SquareBracket(inner, _)
                    | sqlparser::ast::ArrayElemTypeDef::AngleBracket(inner)
                    | sqlparser::ast::ArrayElemTypeDef::Parenthesis(inner) => self.sql_data_type_to_data_type(inner)?,
                    sqlparser::ast::ArrayElemTypeDef::None => DataType::Text,
                };
                Ok(DataType::Array(Box::new(inner)))
            }
            // Handle NUMERIC/DECIMAL types (PostgreSQL arbitrary precision decimal)
            SqlDataType::Numeric(_) | SqlDataType::Decimal(_) | SqlDataType::Dec(_) => Ok(DataType::Numeric),
            // Bit / bit-varying. sqlparser exposes these as dedicated
            // variants (not Custom). Stored as TEXT carrying the
            // canonical '0'/'1' string form -- same simplification
            // pattern used throughout this function (e.g. Clob -> Text).
            SqlDataType::Bit(_) | SqlDataType::BitVarying(_) => Ok(DataType::Text),
            // Handle PostgreSQL SERIAL types
            SqlDataType::Custom(object_name, type_modifiers) => {
                let type_name = object_name.to_string().to_uppercase();
                let bare_type = type_name.strip_prefix("PG_CATALOG.").unwrap_or(&type_name);
                match bare_type {
                    "SERIAL" => Ok(DataType::Int4),      // SERIAL is Int4 with auto-increment
                    "BIGSERIAL" => Ok(DataType::Int8),   // BIGSERIAL is Int8 with auto-increment
                    "SMALLSERIAL" => Ok(DataType::Int2), // SMALLSERIAL is Int2 with auto-increment
                    "TEXT" | "VARCHAR" | "BPCHAR" | "CHAR" => Ok(DataType::Text),
                    "\"CHAR\"" => Ok(DataType::Char(1)),
                    "XML" | "XID" | "XID8" | "CID" | "TID" => Ok(DataType::Text),
                    "INT4" | "INTEGER" => Ok(DataType::Int4),
                    "INT8" | "BIGINT" => Ok(DataType::Int8),
                    "INT2" | "SMALLINT" => Ok(DataType::Int2),
                    "BOOL" | "BOOLEAN" => Ok(DataType::Boolean),
                    "FLOAT4" | "REAL" => Ok(DataType::Float4),
                    "FLOAT8" => Ok(DataType::Float8),
                    "NUMERIC" | "DECIMAL" => Ok(DataType::Numeric),
                    "DATE" => Ok(DataType::Date),
                    "TIME" => Ok(DataType::Time),
                    "TIMESTAMP" => Ok(DataType::Timestamp),
                    "TIMESTAMPTZ" => Ok(DataType::Timestamptz),
                    "INTERVAL" => Ok(DataType::Interval),
                    "UUID" => Ok(DataType::Uuid),
                    "BYTEA" => Ok(DataType::Bytea),
                    "JSON" => Ok(DataType::Json),
                    "JSONB" => Ok(DataType::Jsonb),
                    // PostgreSQL fixed-length internal identifier type.
                    // sqlparser has no dedicated `NAME` keyword dispatch
                    // (confirmed: no `Keyword::NAME`-to-DataType arm
                    // anywhere in its parser), so it falls in here rather
                    // than as a top-level DataType variant. Real Postgres
                    // stores this as a 64-byte blank-padded string used for
                    // catalog columns (pg_class.relname etc) and is
                    // exercised directly by fixture tables like onek/tenk1
                    // (`stringu1/stringu2/string4 name`). TEXT is the same
                    // simplification already applied to CLOB elsewhere in
                    // this function: no 63-byte truncation enforcement in
                    // this first pass.
                    "NAME" => Ok(DataType::Text),
                    // Wave 3 geometry types (`POINT`, `PATH`, etc. handled via `parse_wave3_pg_data_type` below).
                    // `VARBIT` — the SQL-standard alias for BIT VARYING.
                    // sqlparser 0.53 dispatches `BIT VARYING` to the dedicated
                    // `SqlDataType::BitVarying` variant (mapped to Text above),
                    // but the single-word `VARBIT` spelling has no keyword and
                    // arrives here as `Custom("VARBIT")`. Map it to the same
                    // Text form so `col VARBIT` / `col VARBIT(n)` match the
                    // BitVarying arm — the Stage-1 simplification of c488ce2.
                    "VARBIT" => Ok(DataType::Text),
                    "VECTOR" | "VECTOR_F16" | "VECTOR_I8" | "VECTOR_I16" | "HALFVEC" => {
                        // Parse dimension from type modifiers: VECTOR(1536).
                        // Multi-precision aliases are accepted as schema-level
                        // compatibility; current row values remain f32 vectors.
                        if type_modifiers.len() == 1 {
                            let modifier = type_modifiers
                                .first()
                                .ok_or_else(|| Error::query_execution("VECTOR type requires dimension"))?;
                            let dimension = modifier
                                .parse::<usize>()
                                .map_err(|e| Error::query_execution(format!("Invalid vector dimension: {}", e)))?;
                            return Ok(DataType::Vector(dimension));
                        }
                        Err(Error::query_execution("VECTOR type requires dimension: VECTOR(n)"))
                    }
                    // PostgreSQL FTS column types. We store tsvector /
                    // tsquery values as JSON arrays of normalised tokens
                    // (see `Evaluator::fts_*`). HDB-002: they are their OWN
                    // declared types, not `Json` — mapping them to `Json`
                    // made the coercion validate the input as JSON, so the
                    // plain-text assignment PostgreSQL accepts
                    // (`INSERT INTO documents VALUES ('hello world')`, or
                    // `'hello world'::tsvector`) failed with "Invalid JSON
                    // string". Full Postgres fidelity (positions, weights,
                    // phrase queries) is still out of scope — see
                    // docs/compatibility/fts.md.
                    "TSVECTOR" => Ok(DataType::TsVector),
                    "TSQUERY" => Ok(DataType::TsQuery),
                    // KanttBan #23 (v3.31.1 phase 1): regtype / regrole /
                    // regnamespace etc. — OID-alias types. drizzle-kit's
                    // getColumnsInfoQuery uses `'int'::regtype` to
                    // resolve type-name → OID. Treat as TEXT for now;
                    // a fuller implementation would do the name→OID
                    // lookup at cast time so `int = ANY('{int}'::regtype[])`
                    // works against the int OID. The current behaviour
                    // makes the CASE branch in drizzle's query fall
                    // through to format_type, which is what we want.
                    "REGTYPE" | "REGCLASS" | "REGROLE" | "REGNAMESPACE" | "REGOPER" | "REGOPERATOR" | "REGPROC"
                    | "REGPROCEDURE" | "REGCONFIG" | "REGDICTIONARY" => Ok(DataType::Text),
                    other if Self::parse_wave3_pg_data_type_inner(other).is_some() => {
                        Ok(Self::parse_wave3_pg_data_type_inner(other).unwrap_or(DataType::Text))
                    }
                    _ => {
                        // KanttBan #20 (v3.31.0): unknown custom type
                        // might be a user-defined enum. Check the
                        // catalog; on hit, store as TEXT and rely on
                        // the CHECK constraint appended by
                        // `create_table_to_plan` to enforce labels.
                        // `object_name.to_string()` here preserves
                        // dotted-prefix form (e.g. `public.foo`); the
                        // catalog lookup normalises before keying.
                        if let Some(catalog) = self.catalog {
                            let raw_name = object_name.to_string();
                            let lookup_name = Self::dealias_schema(&raw_name).unwrap_or(raw_name);
                            if catalog.enum_type_exists(&lookup_name)? {
                                return Ok(DataType::Text);
                            }
                            if let Some(domain) = catalog.get_domain(&lookup_name)? {
                                return Ok(domain.base_type);
                            }
                            if let Some(ut) = catalog.get_user_type(&lookup_name)? {
                                return Ok(match ut.kind {
                                    crate::storage::pg_objects::UserTypeKind::Composite { .. } => DataType::Text,
                                    _ => DataType::Text,
                                });
                            }
                            if catalog.table_exists(&lookup_name)? {
                                return Ok(DataType::Text);
                            }
                        }
                        Err(Error::query_execution(format!(
                            "Custom data type not yet supported: {}",
                            type_name
                        )))
                    }
                }
            }
            // KanttBan #23 (v3.31.1 phase 1): sqlparser exposes
            // these PG OID-alias types as first-class variants (not
            // Custom). drizzle-kit's getColumnsInfoQuery uses
            // `a.attrelid::regclass::text AS table_name`. Treat as
            // TEXT — the cast is essentially a no-op for our purposes
            // since downstream code reads `cls.relname` for the real
            // name, and the `attrelid::regclass::text` output is just
            // shown in the result (where any string suffices for
            // drizzle's diff path).
            SqlDataType::Regclass => Ok(DataType::Text),
            _ => Err(Error::query_execution(format!(
                "Data type not yet supported: {:?}",
                data_type
            ))),
        }
    }

    fn is_regclass_sql_type(dt: &SqlDataType) -> bool {
        match dt {
            SqlDataType::Regclass => true,
            SqlDataType::Custom(name, mods) if mods.is_empty() => {
                let upper = name.to_string().trim().to_uppercase();
                upper.strip_prefix("PG_CATALOG.").unwrap_or(&upper) == "REGCLASS"
            }
            _ => false,
        }
    }

    fn unwrap_regclass_cast(mut expr: &Expr) -> Option<&Expr> {
        loop {
            match expr {
                Expr::Nested(inner) => expr = inner,
                Expr::Cast {
                    expr: inner, data_type, ..
                } if Self::is_regclass_sql_type(data_type) => {
                    return Some(inner);
                }
                _ => return None,
            }
        }
    }

    fn is_text_typed_ast_expr(mut expr: &Expr) -> bool {
        loop {
            match expr {
                Expr::Nested(inner) => expr = inner,
                Expr::Value(sqlparser::ast::Value::SingleQuotedString(_)) => return true,
                Expr::Cast { data_type, .. } => {
                    return match data_type {
                        SqlDataType::Text
                        | SqlDataType::Varchar(_)
                        | SqlDataType::Char(_)
                        | SqlDataType::Character(_)
                        | SqlDataType::CharacterVarying(_)
                        | SqlDataType::CharVarying(_)
                        | SqlDataType::Clob(_) => true,
                        SqlDataType::Custom(name, _) => {
                            let upper = name.to_string().trim().to_uppercase();
                            let bare = upper.strip_prefix("PG_CATALOG.").unwrap_or(&upper);
                            matches!(bare, "TEXT" | "VARCHAR" | "CHAR" | "BPCHAR")
                        }
                        _ => false,
                    };
                }
                _ => return false,
            }
        }
    }

    /// Convert expression to usize (for LIMIT/OFFSET).
    ///
    /// Accepts placeholders (`$1`, `?`) so that schema derivation during
    /// psycopg's extended-query Parse step can succeed even when the actual
    /// LIMIT/OFFSET values are only known at Bind/Execute time. The real
    /// values get substituted by `substitute_parameters()` before the
    /// Execute-time planner runs, so `usize::MAX` here is a safe
    /// schema-preserving placeholder.
    fn expr_to_usize(&self, expr: &Expr) -> Result<usize> {
        Ok(self.expr_to_limit_bound(expr)?.0)
    }

    /// Resolve a LIMIT / OFFSET expression to `(literal_value,
    /// parameter_index)`.
    ///
    /// - `Number` → `(n, None)`.
    /// - `Placeholder("$N")` → `(usize::MAX, Some(N))`; the real value
    ///   is bound at execute time by the executor using its parameter
    ///   list. `usize::MAX` is a schema-preserving sentinel so Parse /
    ///   Describe still see a sensible plan and the optimiser doesn't
    ///   accidentally short-circuit.
    /// - `SingleQuotedString(n)` where `n` parses as `usize` →
    ///   `(n, None)`. This is what substituted wire-level queries look
    ///   like when the bind parameter is typed TEXT (OID 25) or UNKNOWN
    ///   (OID 0): `substitute_parameters` renders string values with
    ///   surrounding single quotes. Matches stock PG's implicit
    ///   `text → integer` cast for LIMIT / OFFSET (B33).
    fn expr_to_limit_bound(&self, expr: &Expr) -> Result<(usize, Option<usize>)> {
        match expr {
            Expr::Value(sqlparser::ast::Value::Number(n, _)) => {
                let v = n
                    .parse::<usize>()
                    .map_err(|e| Error::query_execution(format!("Invalid number: {}", e)))?;
                Ok((v, None))
            }
            Expr::Value(sqlparser::ast::Value::Placeholder(placeholder)) => {
                if let Some(idx_str) = placeholder.strip_prefix('$') {
                    let idx = idx_str.parse::<usize>().map_err(|_| {
                        Error::query_execution(format!(
                            "Invalid parameter placeholder: {placeholder}. Expected $1, $2, ..."
                        ))
                    })?;
                    if idx == 0 {
                        return Err(Error::query_execution(
                            "Parameter indices must be 1-based (e.g. $1, $2)",
                        ));
                    }
                    Ok((usize::MAX, Some(idx)))
                } else {
                    Ok((usize::MAX, None))
                }
            }
            Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) => {
                let v = s.parse::<usize>().map_err(|_| {
                    Error::query_execution(format!("LIMIT/OFFSET must be a number (got quoted value '{s}')"))
                })?;
                Ok((v, None))
            }
            _ => Err(Error::query_execution("LIMIT/OFFSET must be a number")),
        }
    }

    /// Parse CREATE INDEX WITH options
    ///
    /// Supports options like:
    /// - quantization = 'product'
    /// - pq_subquantizers = 8
    /// - pq_centroids = 256
    /// - m = 16 (HNSW M parameter)
    /// - ef_construction = 200
    /// - metric = 'l2' | 'cosine' | 'inner_product'
    /// - sharding_strategy = 'hash'
    /// - shard_count = 16
    fn parse_index_options(&self, with_exprs: &[Expr]) -> Result<Vec<super::logical_plan::IndexOption>> {
        use super::logical_plan::{IndexOption, QuantizationType};

        let mut options = Vec::new();

        for expr in with_exprs {
            // Each expression should be a binary operation like "m = 16"
            let (name, value) = match expr {
                Expr::BinaryOp {
                    left,
                    op: SqlBinaryOp::Eq,
                    right,
                } => {
                    let name = match left.as_ref() {
                        Expr::Identifier(ident) => ident.value.to_lowercase(),
                        _ => {
                            return Err(Error::query_execution(
                                "Expected identifier on left side of WITH option",
                            ))
                        }
                    };
                    (name, right.as_ref())
                }
                _ => return Err(Error::query_execution("Expected key=value format in WITH clause")),
            };

            match name.as_str() {
                "quantization" => {
                    if let Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) = value {
                        let quant_type = match s.to_lowercase().as_str() {
                            "none" => QuantizationType::None,
                            "scalar" => QuantizationType::Scalar,
                            "product" => QuantizationType::Product,
                            "auto" => QuantizationType::Auto,
                            _ => {
                                return Err(Error::query_execution(format!(
                                    "Invalid quantization type: {}. Expected 'none', 'scalar', 'product', or 'auto'",
                                    s
                                )))
                            }
                        };
                        options.push(IndexOption::Quantization(quant_type));
                    } else {
                        return Err(Error::query_execution("quantization must be a string"));
                    }
                }
                "pq_subquantizers" => {
                    if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = value {
                        let count = n
                            .parse::<usize>()
                            .map_err(|_| Error::query_execution("Invalid pq_subquantizers value"))?;
                        options.push(IndexOption::PqSubquantizers(count));
                    } else {
                        return Err(Error::query_execution("pq_subquantizers must be a number"));
                    }
                }
                "pq_centroids" => {
                    if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = value {
                        let count = n
                            .parse::<usize>()
                            .map_err(|_| Error::query_execution("Invalid pq_centroids value"))?;
                        options.push(IndexOption::PqCentroids(count));
                    } else {
                        return Err(Error::query_execution("pq_centroids must be a number"));
                    }
                }
                "m" => {
                    if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = value {
                        let m_param = n
                            .parse::<usize>()
                            .map_err(|_| Error::query_execution("Invalid m value"))?;
                        // Sprinter 746342a0bfbb: refused here, by name, before
                        // anything is persisted (hnsw_rs exits the process above
                        // 256 and dumps M as a u8).
                        use crate::vector::hnsw_index::{MAX_MAX_CONNECTIONS, MIN_MAX_CONNECTIONS};
                        if !(MIN_MAX_CONNECTIONS..=MAX_MAX_CONNECTIONS).contains(&m_param) {
                            return Err(Error::query_execution(format!(
                                "HNSW m must be between {MIN_MAX_CONNECTIONS} and {MAX_MAX_CONNECTIONS}, got {m_param}"
                            )));
                        }
                        options.push(IndexOption::HnswM(m_param));
                    } else {
                        return Err(Error::query_execution("m must be a number"));
                    }
                }
                "ef_construction" => {
                    if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = value {
                        let ef = n
                            .parse::<usize>()
                            .map_err(|_| Error::query_execution("Invalid ef_construction value"))?;
                        if ef == 0 {
                            return Err(Error::query_execution("HNSW ef_construction must be at least 1"));
                        }
                        options.push(IndexOption::EfConstruction(ef));
                    } else {
                        return Err(Error::query_execution("ef_construction must be a number"));
                    }
                }
                "metric" | "distance_metric" => {
                    if let Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) = value {
                        let metric = s.to_ascii_lowercase();
                        if !matches!(metric.as_str(), "l2" | "euclidean" | "cosine" | "ip" | "inner_product") {
                            return Err(Error::query_execution(
                                "metric must be 'l2', 'euclidean', 'cosine', 'ip', or 'inner_product'",
                            ));
                        }
                        options.push(IndexOption::DistanceMetric(metric));
                    } else {
                        return Err(Error::query_execution("metric must be a string"));
                    }
                }
                "sharding_strategy" => {
                    if let Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) = value {
                        options.push(IndexOption::ShardingStrategy(s.clone()));
                    } else {
                        return Err(Error::query_execution("sharding_strategy must be a string"));
                    }
                }
                "shard_count" => {
                    if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = value {
                        let count = n
                            .parse::<usize>()
                            .map_err(|_| Error::query_execution("Invalid shard_count value"))?;
                        options.push(IndexOption::ShardCount(count));
                    } else {
                        return Err(Error::query_execution("shard_count must be a number"));
                    }
                }
                "persistent" => {
                    let enabled = match value {
                        Expr::Value(sqlparser::ast::Value::Boolean(b)) => *b,
                        Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) => {
                            matches!(s.to_ascii_lowercase().as_str(), "true" | "on" | "1" | "yes")
                        }
                        Expr::Value(sqlparser::ast::Value::Number(n, _)) => n == "1",
                        _ => return Err(Error::query_execution("persistent must be a boolean")),
                    };
                    options.push(IndexOption::Persistent(enabled));
                }
                "rerank_precision" => {
                    if let Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) = value {
                        let lower = s.to_ascii_lowercase();
                        if !matches!(lower.as_str(), "f32" | "f16" | "i8") {
                            return Err(Error::query_execution("rerank_precision must be 'f32', 'f16', or 'i8'"));
                        }
                        options.push(IndexOption::RerankPrecision(lower));
                    } else {
                        return Err(Error::query_execution("rerank_precision must be a string"));
                    }
                }
                _ => {
                    return Err(Error::query_execution(format!("Unknown CREATE INDEX option: {}", name)));
                }
            }
        }

        Ok(options)
    }

    /// Convert UPDATE statement to logical plan. The target is its only table:
    /// `UPDATE ... FROM` was refused before (`clause_checks::update`), for the
    /// DML executor evaluates against the target's row and has no join.
    fn update_to_plan(
        &self,
        table: sqlparser::ast::TableWithJoins,
        assignments: Vec<sqlparser::ast::Assignment>,
        selection: Option<Expr>,
        returning: Option<Vec<ReturningItem>>,
    ) -> Result<LogicalPlan> {
        // Get table name
        let table_name = match &table.relation {
            sqlparser::ast::TableFactor::Table { name, .. } => self.resolve_table_ref(name),
            _ => {
                return Err(Error::query_execution(
                    "Complex table expressions in UPDATE not supported",
                ))
            }
        };
        // GH#29: the target (by alias, key or bare name) is the one range
        // entry the SET / WHERE expressions and their correlated subqueries
        // may reference; popped when this function returns.
        let _scope = self.push_scope();
        self.record_dml_target(&table.relation, &table_name);

        // The target's GENERATED ALWAYS columns: `SET c = DEFAULT` is all they take.
        let always = match self.catalog {
            Some(catalog) => match catalog.get_table_schema(&table_name) {
                Ok(schema) => crate::serial_columns::always_columns(catalog, &table_name, &schema)?,
                Err(_) => Vec::new(),
            },
            None => Vec::new(),
        };
        // Convert assignments to (column_name, value_expr) pairs
        let assignments: Result<Vec<_>> = assignments
            .iter()
            .map(|assignment| {
                // Extract column name from AssignmentTarget
                let column_name = match &assignment.target {
                    sqlparser::ast::AssignmentTarget::ColumnName(object_name) => object_name
                        .0
                        .iter()
                        .map(|ident| ident.value.clone())
                        .collect::<Vec<_>>()
                        .join("."),
                    _ => return Err(Error::query_execution("Complex assignment targets not supported")),
                };
                // GH#29 (c3, m1): `SET col = DEFAULT`. sqlparser hands the
                // bare keyword over as an unquoted `Identifier("DEFAULT")`
                // (as in the INSERT VALUES path); it is the column's declared
                // default — NULL when there is none — never a column named
                // `default`.
                let value_expr = match &assignment.value {
                    Expr::Identifier(ident)
                        if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("DEFAULT") =>
                    {
                        self.column_default_for_update(&table_name, &column_name)?
                    }
                    other => {
                        crate::serial_columns::refuse_assignment(&always, &column_name)?;
                        self.expr_to_logical(other)?
                    }
                };
                // GH#29 (c2, FIX 1): an unknown column in a SET value is 42703
                // at plan time — on an EMPTY table too, where the executor
                // never evaluates it.
                self.refuse_unresolved(std::slice::from_ref(&value_expr), &[])?;
                // GH#29 (c5, m6): arithmetic on a text column is 42883 at
                // plan time — for a missing row too.
                self.refuse_text_arithmetic_on_target(&table_name, &value_expr)?;
                Ok((column_name, value_expr))
            })
            .collect();

        // Convert WHERE clause if present
        let selection = if let Some(expr) = selection {
            let predicate = self.expr_to_logical(&expr)?;
            // GH#29 (c2, FIX 1): same for the WHERE clause.
            self.refuse_unresolved(std::slice::from_ref(&predicate), &[])?;
            Some(predicate)
        } else {
            None
        };

        // The target's generated columns follow the columns they read.
        let assignments = crate::generated_columns::finish_update_assignments(self.catalog, &table_name, assignments?)?;
        let only = self
            .original_sql
            .as_deref()
            .is_some_and(crate::sql::Parser::has_dml_only);
        Ok(LogicalPlan::Update {
            table_name,
            assignments,
            selection,
            returning,
            only,
        })
    }

    /// The expression `UPDATE … SET column = DEFAULT` assigns (GH#29 c3, m1):
    /// the column's declared default as the catalog stores it (a serialized
    /// `LogicalExpr`, the same one INSERT applies), or `NULL` when the column
    /// has none — PostgreSQL's behaviour. Substituted at plan time, so every
    /// DML executor family evaluates it like any other SET value (per row,
    /// then auto-cast to the column's type). An unknown target column is
    /// 42703. Without a catalog (unit-test planners) the `DefaultValue`
    /// marker is emitted and refused by the evaluator; a target whose schema
    /// the catalog cannot supply is left to the executor's own table-not-found
    /// report, exactly like `record_dml_target`.
    fn column_default_for_update(&self, table_name: &str, column_name: &str) -> Result<LogicalExpr> {
        let Some(catalog) = self.catalog else {
            return Ok(LogicalExpr::DefaultValue);
        };
        let Ok(schema) = Self::table_or_view_schema_by_key(catalog, table_name) else {
            return Ok(LogicalExpr::DefaultValue);
        };
        let column = schema
            .columns
            .iter()
            .find(|c| c.name == column_name)
            .or_else(|| schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case(column_name)))
            .ok_or_else(|| super::scope::undefined_column(None, column_name))?;
        match &column.default_expr {
            Some(json) => serde_json::from_str::<LogicalExpr>(json).map_err(|e| {
                Error::query_execution(format!("cannot apply the DEFAULT of column \"{}\": {e}", column.name))
            }),
            None if catalog.is_identity_column(table_name, &column.name).unwrap_or(false) => {
                Ok(LogicalExpr::DefaultValue)
            }
            None => Ok(LogicalExpr::Literal(Value::Null)),
        }
    }

    /// GH#29 (c5, m6): `UPDATE t SET v = v + 1` where `v` is a text-typed
    /// column of the target is `operator does not exist: text + integer`
    /// (42883) in PostgreSQL, at plan time. The evaluator refuses it too
    /// (`arithmetic_add` and friends have no String arm) — but only per
    /// MATCHED row, so on a missing key the statement answered `Ok(0)`.
    /// Exactly that shape — an arithmetic operator between a bare or
    /// target-qualified text column of the target and a numeric literal —
    /// is refused before any row is looked up. Every other operand shape
    /// keeps its runtime behaviour; a target whose schema the catalog cannot
    /// supply is left to the executor's table-not-found report.
    fn refuse_text_arithmetic_on_target(&self, table_name: &str, value: &LogicalExpr) -> Result<()> {
        let Some(catalog) = self.catalog else {
            return Ok(());
        };
        let LogicalExpr::BinaryExpr { left, op, right } = value else {
            return Ok(());
        };
        let symbol = match op {
            BinaryOperator::Plus => "+",
            BinaryOperator::Minus => "-",
            BinaryOperator::Multiply => "*",
            BinaryOperator::Divide => "/",
            BinaryOperator::Modulo => "%",
            _ => return Ok(()),
        };
        let (column_on_left, (table, name), literal) = match (left.as_ref(), right.as_ref()) {
            (LogicalExpr::Column { table, name }, LogicalExpr::Literal(literal)) => (true, (table, name), literal),
            (LogicalExpr::Literal(literal), LogicalExpr::Column { table, name }) => (false, (table, name), literal),
            _ => return Ok(()),
        };
        // A qualified reference was rewritten to the runtime qualifier (the
        // resolved key) when it was lowered; any other qualifier names an
        // `UPDATE … FROM` entry, whose columns are not this check's.
        if table.as_deref().is_some_and(|qualifier| qualifier != table_name) {
            return Ok(());
        }
        let literal_type = match literal {
            Value::Int2(_) => "smallint",
            Value::Int4(_) => "integer",
            Value::Int8(_) => "bigint",
            Value::Float4(_) => "real",
            Value::Float8(_) => "double precision",
            Value::Numeric(_) => "numeric",
            _ => return Ok(()),
        };
        let Ok(schema) = catalog.get_table_schema(table_name) else {
            return Ok(());
        };
        let Some(column) = schema.columns.iter().find(|c| c.name == *name) else {
            return Ok(());
        };
        let column_type = match column.data_type {
            DataType::Text => "text",
            DataType::Varchar(_) => "character varying",
            DataType::Char(_) => "character",
            _ => return Ok(()),
        };
        let (lhs, rhs) = if column_on_left {
            (column_type, literal_type)
        } else {
            (literal_type, column_type)
        };
        Err(Error::query_execution(format!(
            "{}{lhs} {symbol} {rhs}",
            super::scope::UNDEFINED_OPERATOR
        )))
    }

    /// Convert RETURNING clause SelectItems to ReturningItems
    ///
    /// Output-column NAMING is the SELECT list's naming, not the raw
    /// expression text. PostgreSQL derives a `RETURNING` output column's name
    /// exactly the way it derives a `SELECT` output column's name, so
    /// `INSERT INTO "public"."Account" (…) VALUES (…) RETURNING
    /// "public"."Account"."id"` must describe one field called `id` — the same name
    /// `SELECT "public"."Account"."id" FROM "public"."Account"` already
    /// produces here. Through v4.30.0 the unaliased arm below named the column
    /// `format!("{expr}")`, which re-emits sqlparser's Display form *including
    /// the quote characters* — the field arrived on the wire as the 25-byte
    /// string `"public"."Account"."id"`. Every ORM that maps result rows by
    /// column name (Prisma's `create`/`update`, which always fully qualifies
    /// its RETURNING list) then failed to find its own columns and needed a
    /// client-side rename shim.
    ///
    /// The fix has two halves. A COLUMN REFERENCE — bare or qualified to any
    /// depth — is lowered to [`ReturningItem::Column`] on its bare part, which
    /// gives it the right name *and* the catalog column's real type,
    /// nullability and `primary_key` (see the arm below for why an
    /// `Expression` would get all three wrong). EVERYTHING ELSE keeps its
    /// `Expression` lowering but takes its name from
    /// [`Self::extract_expr_alias`] — the single naming function the SELECT
    /// projection list uses (`select_items_to_exprs`) — so the two surfaces
    /// cannot drift apart again: a function call is named by the function name
    /// and anything else by whatever the SELECT list would call it.
    /// `expr AS alias`, `*` and `t.*` are unchanged; so are the values, which
    /// are projected from the evaluated expression either way.
    ///
    /// The ordinal handed to `extract_expr_alias` is the RETURNING item's
    /// position, which is the output-column position for every list that does
    /// not mix `*` with an unnameable expression (`*` expands to N columns at
    /// projection time, in `EmbeddedDatabase::returning_schema`, and only the
    /// `col_<n>` last-resort fallback reads the ordinal at all).
    ///
    /// GH#29: `target` is the set of qualifiers that name the statement's own
    /// target (alias, resolved key, bare component — see
    /// [`Self::dml_target_names`]). A qualifier outside that set — `RETURNING
    /// bogus."n"`, `bogus.*`, `bogus.n + 1` — is refused with 42P01 here, at
    /// plan time, instead of resolving by bare name to the target's column.
    /// The LOWERING is unchanged, so `sql::returning::ReturningProjection::bind`
    /// stays the one binder (it refuses an unknown column, `EXCLUDED`,
    /// aggregates and window calls).
    fn convert_returning(
        &self,
        items: &[sqlparser::ast::SelectItem],
        target: Option<&[String]>,
    ) -> Result<Vec<ReturningItem>> {
        items
            .iter()
            .enumerate()
            .map(|(index, item)| {
                match item {
                    sqlparser::ast::SelectItem::Wildcard(_) => Ok(ReturningItem::Wildcard),
                    sqlparser::ast::SelectItem::UnnamedExpr(sqlparser::ast::Expr::Identifier(ident)) => {
                        Ok(ReturningItem::Column(Self::normalize_ident(ident)))
                    }
                    // A QUALIFIED column reference (`"public"."Account"."id"`,
                    // `"Account"."id"`, `t.id`) is the SAME THING as the bare
                    // reference above: in a DML `RETURNING` list the only
                    // relation in scope is the statement's own target table, so
                    // the qualifier can never select a different column. It is
                    // therefore lowered to `ReturningItem::Column` on its bare
                    // part rather than to `Expression`, which fixes three
                    // things at once that a name-only fix would leave broken:
                    //
                    //  1. TYPE. `EmbeddedDatabase::returning_schema` types a
                    //     `Column` item from the CATALOG column (`int4` → OID
                    //     23, real nullability, real `primary_key`) but
                    //     hard-codes an `Expression` item to `DataType::Text`
                    //     (OID 25). As an `Expression`,
                    //     `RETURNING "public"."Account"."id"` described an INT
                    //     column as `text` while the bare `RETURNING id`
                    //     described the very same column as `int4` — the
                    //     qualified spelling being exactly the one Prisma
                    //     emits.
                    //  2. BINARY RESULTS. `Text` is in
                    //     `datatype_has_binary_result`, so a portal that asked
                    //     for binary got `format_code = 1` on that field while
                    //     `tuple_to_pg_values_with_formats` encoded the ACTUAL
                    //     `Value::Int4` as four big-endian bytes: the client was
                    //     told "text, binary" and handed `00 00 00 01`, which it
                    //     then decoded as a UTF-8 string. tokio-postgres — the
                    //     driver under Prisma's Rust query engine — always
                    //     requests binary results.
                    //  3. VALUE. `project_returning_columns` resolves a `Column`
                    //     item by bare name, but an `Expression` item through
                    //     `Evaluator::evaluate`, which matches a qualified
                    //     `LogicalExpr::Column` against the catalog's stamped
                    //     `source_table` / `source_table_name` BYTE-EXACTLY and
                    //     maps a miss to `Value::Null`. An unquoted qualifier is
                    //     case-folded (`Account.id` → `account`.`id`) and an
                    //     alias qualifier (`DELETE FROM "Account" AS x
                    //     RETURNING x."id"`) never matches at all, so those rows
                    //     silently carried NULL. Naming the field correctly
                    //     without this would have made that WORSE, not better:
                    //     the field would arrive under the name an ORM binds
                    //     (`id`) carrying NULL for the primary key, with no
                    //     error anywhere.
                    sqlparser::ast::SelectItem::UnnamedExpr(sqlparser::ast::Expr::CompoundIdentifier(parts)) => {
                        // GH#29: the qualifier must name the target (or EXCLUDED).
                        if parts.len() >= 2 {
                            if let Some(qualifier) = parts.get(parts.len() - 2) {
                                Self::check_returning_qualifier(&Self::normalize_ident(qualifier), target)?;
                            }
                        }
                        match parts.last() {
                            Some(last) => Ok(ReturningItem::Column(Self::normalize_ident(last))),
                            // sqlparser never builds an empty CompoundIdentifier;
                            // reject rather than invent a column if it ever does.
                            None => Err(Error::query_execution("RETURNING: empty qualified column reference")),
                        }
                    }
                    sqlparser::ast::SelectItem::UnnamedExpr(expr) => {
                        // Expression without alias — named exactly as the SELECT
                        // projection list names the same expression.
                        let logical_expr = self.expr_to_logical(expr)?;
                        Self::check_returning_expr_qualifiers(&logical_expr, target)?;
                        let alias = self.extract_expr_alias(expr, index);
                        Ok(ReturningItem::Expression {
                            expr: logical_expr,
                            alias,
                        })
                    }
                    sqlparser::ast::SelectItem::ExprWithAlias { expr, alias } => {
                        let logical_expr = self.expr_to_logical(expr)?;
                        Self::check_returning_expr_qualifiers(&logical_expr, target)?;
                        Ok(ReturningItem::Expression {
                            expr: logical_expr,
                            alias: alias.value.clone(),
                        })
                    }
                    sqlparser::ast::SelectItem::QualifiedWildcard(name, _) => {
                        // `t.*` — the whole target row, once the qualifier is
                        // known to name the target (GH#29): `bogus.*` is 42P01.
                        if let Some(last) = name.0.last() {
                            let bare = Self::normalize_ident(last);
                            let qualified = Self::normalize_object_name(name);
                            if Self::check_returning_qualifier(&bare, target).is_err()
                                && Self::check_returning_qualifier(&qualified, target).is_err()
                            {
                                return Err(super::scope::missing_from_clause_entry(&bare));
                            }
                        }
                        Ok(ReturningItem::Wildcard)
                    }
                }
            })
            .collect()
    }

    /// Convert ON CONFLICT clause from sqlparser AST to our internal representation
    /// Extract the column name from an `ON CONFLICT … DO UPDATE SET <target>`
    /// (or MySQL `ON DUPLICATE KEY UPDATE`) assignment target. Uses each
    /// ident's unquoted `value` exactly like the regular UPDATE path —
    /// `target.to_string()` would re-emit the quote characters (`"col"`),
    /// which then fail the executor's schema lookup (the EXCLUDED quoted-
    /// identifier upsert bug).
    fn assignment_target_name(target: &sqlparser::ast::AssignmentTarget) -> Result<String> {
        match target {
            sqlparser::ast::AssignmentTarget::ColumnName(object_name) => Ok(object_name
                .0
                .iter()
                .map(|ident| ident.value.clone())
                .collect::<Vec<_>>()
                .join(".")),
            _ => Err(Error::query_execution(
                "Complex assignment targets not supported in ON CONFLICT DO UPDATE",
            )),
        }
    }

    /// Resolve an `ON CONFLICT (<cols>)` / `ON CONFLICT ON CONSTRAINT <name>`
    /// target against the table's real unique constraints.
    ///
    /// PostgreSQL does this in parse analysis and raises 42P10
    /// ("there is no unique or exclusion constraint matching the ON CONFLICT
    /// specification") when nothing matches. HeliosDB used to DISCARD the target
    /// entirely: `ON CONFLICT (any_column_at_all) DO UPDATE` was accepted and
    /// silently behaved as "conflict on whatever constraint happens to trip",
    /// so a typo'd or dropped constraint turned an upsert into a blind update of
    /// an unrelated row. Matching happens here, at plan time, against
    /// [`Catalog::unique_column_sets`] — which unions the column flags, the
    /// persisted `TableConstraints` and the live ART registry, so every spelling
    /// (inline `UNIQUE`, table-level, composite, `CREATE UNIQUE INDEX`,
    /// `ALTER TABLE … ADD CONSTRAINT … UNIQUE`) is a valid target.
    ///
    /// The target's identifiers go through `normalize_ident`, so the quoted
    /// spelling every ORM emits (`ON CONFLICT ("v")`) matches the unquoted one.
    /// Column ORDER is irrelevant to a unique constraint, so `(v, w)` matches a
    /// `UNIQUE (w, v)` — as in PostgreSQL.
    ///
    /// Returns the RESOLVED arbiter column set, which travels on the plan (see
    /// [`OnConflictAction`]) so the executor upserts on the constraint the
    /// statement named and raises 23505 on every other one. `None` means
    /// "no arbiter" — a targetless `ON CONFLICT`, or the two skip cases below.
    ///
    /// Skipped (returns `Ok(None)`) when the planner has no catalog, or the
    /// table is unknown to it: this must never be the thing that rejects a
    /// statement the executor would have run — the executor raises the real
    /// "Table 'x' does not exist" a moment later. Skipping loses the arbiter,
    /// which degrades to the historical "any unique constraint" behaviour; it
    /// cannot reject a legal statement, and the executor still enforces every
    /// constraint, so the failure mode is the pre-existing one and not a new
    /// silently-unenforced constraint.
    fn validate_conflict_target(
        &self,
        conflict_target: &Option<sqlparser::ast::ConflictTarget>,
        table_name: &str,
    ) -> Result<Option<Vec<String>>> {
        use sqlparser::ast::ConflictTarget;

        let Some(target) = conflict_target else {
            // No target: "conflict on any unique constraint" — always legal.
            return Ok(None);
        };
        let Some(catalog) = self.catalog else {
            return Ok(None);
        };
        let unique_sets = catalog.unique_column_sets(table_name);
        if unique_sets.is_empty() {
            // Either the table has no unique constraint at all, or it is not in
            // this catalog. Only the first is a genuine 42P10, and the arms
            // below tell them apart via `table_exists`.
            if !catalog.table_exists(table_name).unwrap_or(false) {
                return Ok(None);
            }
        }

        match target {
            ConflictTarget::Columns(idents) => {
                // Case-folded and ORDER-INDEPENDENT on both sides: a unique
                // constraint is a SET of columns, so `(v, w)` targets a
                // `UNIQUE (w, v)` exactly as in PostgreSQL. Fold BEFORE sorting
                // — sorting mixed-case strings first and folding after would
                // order the two sides differently.
                let mut wanted: Vec<String> = idents.iter().map(|i| Self::normalize_ident(i).to_lowercase()).collect();
                wanted.sort();
                // Keep the CATALOG's spelling of the matched set, not the
                // user's: the executor compares it against `entry.columns` of
                // the ART index, which the catalog owns.
                let matched = unique_sets.iter().find(|cols| {
                    let mut have: Vec<String> = cols.iter().map(|c| c.to_lowercase()).collect();
                    have.sort();
                    have == wanted
                });
                match matched {
                    Some(cols) => Ok(Some(cols.clone())),
                    None => Err(Error::query_execution(
                        "there is no unique or exclusion constraint matching the ON CONFLICT specification",
                    )),
                }
            }
            ConflictTarget::OnConstraint(name) => {
                let wanted = Self::normalize_nontable_name(name);
                // Resolve the constraint to its COLUMNS, so `ON CONSTRAINT` is
                // arbitrated exactly like the column-list spelling.
                let from_record = catalog.load_table_constraints(table_name).ok().and_then(|c| {
                    c.unique_constraints
                        .iter()
                        .find(|uc| uc.name.eq_ignore_ascii_case(&wanted))
                        .map(|uc| uc.columns.clone())
                });
                // …and, for a `CREATE UNIQUE INDEX`, from the live registry.
                // PK/UNIQUE only: a plain secondary index is not a unique
                // constraint and so is not a legal arbiter (PostgreSQL: 42P10).
                // The old check accepted ANY index the table owned, which made
                // `ON CONFLICT ON CONSTRAINT <a_plain_index>` a silent
                // "conflict on whatever trips first".
                let from_index = catalog
                    .storage()
                    .art_indexes()
                    .list_table_indexes(table_name)
                    .into_iter()
                    .find(|(index_name, kind, _)| {
                        index_name.eq_ignore_ascii_case(&wanted)
                            && matches!(
                                *kind,
                                crate::storage::ArtIndexType::PrimaryKey | crate::storage::ArtIndexType::Unique
                            )
                    })
                    .map(|(_, _, columns)| columns);
                match from_record.or(from_index) {
                    Some(columns) => Ok(Some(columns)),
                    None => Err(Error::query_execution(format!(
                        "constraint \"{}\" for table \"{}\" does not exist",
                        wanted, table_name
                    ))),
                }
            }
        }
    }

    /// SQLite's `INSERT OR IGNORE` / `INSERT OR REPLACE` (and MySQL's `REPLACE
    /// INTO`, which the parser fallback spells the same way), read from the
    /// parser's `Insert.or` instead of from the statement text.
    ///
    /// `OR IGNORE` is `ON CONFLICT DO NOTHING`; `OR REPLACE` is the documented
    /// upsert that assigns every inserted column from `EXCLUDED` (the named
    /// columns, or all of the table's columns when none are named). The result
    /// is an ordinary parser `OnInsert`, so the conflict clause resolves exactly
    /// like a hand-written one. `OR ABORT` / `OR FAIL` / `OR ROLLBACK` keep
    /// behaving as a plain INSERT. Combining `OR REPLACE|IGNORE` with an explicit
    /// `ON CONFLICT` is a syntax error.
    fn sqlite_conflict_clause(
        &self,
        or: Option<sqlparser::ast::SqliteOnConflict>,
        on: &Option<sqlparser::ast::OnInsert>,
        columns: &[sqlparser::ast::Ident],
        table_name: &str,
    ) -> Result<Option<sqlparser::ast::OnInsert>> {
        use sqlparser::ast as sp;

        let replace = match or {
            Some(sp::SqliteOnConflict::Replace) => true,
            Some(sp::SqliteOnConflict::Ignore) => false,
            _ => return Ok(on.clone()),
        };
        if on.is_some() {
            return Err(Error::sql_parse(
                "syntax error: INSERT OR REPLACE / OR IGNORE cannot be combined with ON CONFLICT",
            ));
        }
        let action = if replace {
            let idents: Vec<sp::Ident> = if columns.is_empty() {
                let catalog = self.catalog.ok_or_else(|| {
                    Error::query_execution("INSERT OR REPLACE without a column list needs the table's columns")
                })?;
                let schema = catalog.get_table_schema(table_name)?;
                schema
                    .columns
                    .iter()
                    .map(|c| sp::Ident::with_quote('"', c.name.clone()))
                    .collect()
            } else {
                columns.to_vec()
            };
            let assignments = idents
                .into_iter()
                .map(|id| sp::Assignment {
                    target: sp::AssignmentTarget::ColumnName(sp::ObjectName(vec![id.clone()])),
                    value: sp::Expr::CompoundIdentifier(vec![sp::Ident::new("EXCLUDED"), id]),
                })
                .collect();
            sp::OnConflictAction::DoUpdate(sp::DoUpdate {
                assignments,
                selection: None,
            })
        } else {
            sp::OnConflictAction::DoNothing
        };
        Ok(Some(sp::OnInsert::OnConflict(sp::OnConflict {
            conflict_target: None,
            action,
        })))
    }

    fn convert_on_conflict(
        &self,
        on_insert: &Option<sqlparser::ast::OnInsert>,
        table_name: &str,
    ) -> Result<Option<OnConflictAction>> {
        let on = match on_insert {
            Some(on) => on,
            None => return Ok(None),
        };
        match on {
            sqlparser::ast::OnInsert::OnConflict(conflict) => match &conflict.action {
                sqlparser::ast::OnConflictAction::DoNothing => {
                    // A target is validated for DO NOTHING too: PostgreSQL
                    // raises 42P10 on `ON CONFLICT (nope) DO NOTHING` just as it
                    // does for DO UPDATE, and silently swallowing the rows of a
                    // mis-targeted statement is the worse failure of the two.
                    // The resolved set rides along for the same reason: with a
                    // named target, a conflict on a DIFFERENT constraint is a
                    // 23505 in PostgreSQL, not a skipped row.
                    let conflict_target = self.validate_conflict_target(&conflict.conflict_target, table_name)?;
                    Ok(Some(OnConflictAction::DoNothing { conflict_target }))
                }
                sqlparser::ast::OnConflictAction::DoUpdate(do_update) => {
                    let conflict_target = self.validate_conflict_target(&conflict.conflict_target, table_name)?;
                    let assignments = do_update
                        .assignments
                        .iter()
                        .map(|a| {
                            let col_name = Self::assignment_target_name(&a.target)?;
                            let expr = self.expr_to_logical(&a.value)?;
                            Ok((col_name, expr))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let selection = do_update
                        .selection
                        .as_ref()
                        .map(|expr| self.expr_to_logical(expr))
                        .transpose()?;
                    // GH#29 (c4, F2): an unknown column in a SET value or the
                    // WHERE is 42703 at plan time — qualified ones resolved
                    // when lowered (the INSERT target is in scope), bare ones
                    // here, EXCLUDED ones against the target's columns.
                    let exprs: Vec<LogicalExpr> = assignments
                        .iter()
                        .map(|(_, expr)| expr.clone())
                        .chain(selection.iter().cloned())
                        .collect();
                    self.refuse_unresolved(&exprs, &[])?;
                    self.refuse_unknown_excluded_columns(&exprs, table_name)?;
                    Ok(Some(OnConflictAction::DoUpdate {
                        assignments,
                        selection,
                        conflict_target,
                    }))
                }
            },
            sqlparser::ast::OnInsert::DuplicateKeyUpdate(assignments) => {
                // MySQL ON DUPLICATE KEY UPDATE — convert to DoUpdate
                let assign_pairs = assignments
                    .iter()
                    .map(|a| {
                        let col_name = Self::assignment_target_name(&a.target)?;
                        let expr = self.expr_to_logical(&a.value)?;
                        Ok((col_name, expr))
                    })
                    .collect::<Result<Vec<_>>>()?;
                // GH#29 (c4, F2): same plan-time refusal as the PostgreSQL
                // spelling (`VALUES(col)` is a function over a target column).
                let exprs: Vec<LogicalExpr> = assign_pairs.iter().map(|(_, expr)| expr.clone()).collect();
                self.refuse_unresolved(&exprs, &[])?;
                self.refuse_unknown_excluded_columns(&exprs, table_name)?;
                // MySQL's `ON DUPLICATE KEY UPDATE` names no constraint and
                // genuinely means "any unique key" — no arbiter.
                Ok(Some(OnConflictAction::DoUpdate {
                    assignments: assign_pairs,
                    selection: None,
                    conflict_target: None,
                }))
            }
            _ => {
                // Future OnInsert variants — unsupported for now
                Err(Error::query_execution("Unsupported ON INSERT clause"))
            }
        }
    }

    /// Convert DELETE statement to logical plan. The target is its only table
    /// (see [`Self::update_to_plan`]).
    fn delete_to_plan(
        &self,
        table: sqlparser::ast::TableWithJoins,
        selection: Option<Expr>,
        returning: Option<Vec<ReturningItem>>,
    ) -> Result<LogicalPlan> {
        // Get table name
        let table_name = match &table.relation {
            sqlparser::ast::TableFactor::Table { name, .. } => self.resolve_table_ref(name),
            _ => {
                return Err(Error::query_execution(
                    "Complex table expressions in DELETE not supported",
                ))
            }
        };
        // GH#29: see `update_to_plan` — the target is the one range entry in
        // scope for the WHERE clause and its correlated subqueries.
        let _scope = self.push_scope();
        self.record_dml_target(&table.relation, &table_name);

        // Convert WHERE clause if present
        let selection = if let Some(expr) = selection {
            let predicate = self.expr_to_logical(&expr)?;
            // GH#29 (c2, FIX 1): an unknown column in WHERE is 42703 at plan
            // time — on an EMPTY table too.
            self.refuse_unresolved(std::slice::from_ref(&predicate), &[])?;
            Some(predicate)
        } else {
            None
        };

        let only = self
            .original_sql
            .as_deref()
            .is_some_and(crate::sql::Parser::has_dml_only);
        Ok(LogicalPlan::Delete {
            table_name,
            selection,
            returning,
            only,
        })
    }

    /// Convert CREATE TRIGGER statement to logical plan
    #[allow(clippy::too_many_arguments)]
    fn create_trigger_to_plan(
        &self,
        or_replace: bool,
        is_constraint: bool,
        name: ObjectName,
        period: TriggerPeriod,
        events: Vec<SqlTriggerEvent>,
        table_name: ObjectName,
        referenced_table_name: Option<ObjectName>,
        referencing: Vec<TriggerReferencing>,
        trigger_object: TriggerObject,
        include_each: bool,
        condition: Option<Expr>,
        exec_body: TriggerExecBody,
        characteristics: Option<ConstraintCharacteristics>,
    ) -> Result<LogicalPlan> {
        // Convert trigger name (a quoted name is the name without its quotes)
        let trigger_name = crate::sql::trigger_syntax::trigger_name_of(&name);

        // Convert table name — the trigger's TARGET table is schema-resolved
        // through the session `search_path` (bare `t` under a non-`public`
        // schema → `s.t`), so `CREATE TRIGGER … ON t` attaches to the same key
        // the table was created under.
        let table_name_str = self.resolve_table_ref(&table_name);

        // Convert timing
        let timing = match period {
            TriggerPeriod::Before => TriggerTiming::Before,
            TriggerPeriod::After => TriggerTiming::After,
            TriggerPeriod::InsteadOf => TriggerTiming::InsteadOf,
        };

        // Convert events
        let trigger_events: Result<Vec<TriggerEvent>> = events
            .iter()
            .map(|event| match event {
                SqlTriggerEvent::Insert => Ok(TriggerEvent::Insert),
                SqlTriggerEvent::Update(cols) => {
                    let column_names = if cols.is_empty() {
                        None
                    } else {
                        Some(cols.iter().map(|c| c.value.clone()).collect())
                    };
                    Ok(TriggerEvent::Update(column_names))
                }
                SqlTriggerEvent::Delete => Ok(TriggerEvent::Delete),
                SqlTriggerEvent::Truncate => Ok(TriggerEvent::Truncate),
            })
            .collect();

        // Convert FOR EACH clause
        let for_each = match trigger_object {
            TriggerObject::Row => TriggerFor::Row,
            TriggerObject::Statement => TriggerFor::Statement,
        };

        // PostgreSQL compatibility: TRUNCATE triggers must be FOR EACH STATEMENT
        let trigger_events_ref = trigger_events.as_ref();
        if let Ok(events) = trigger_events_ref {
            if events.iter().any(|e| matches!(e, TriggerEvent::Truncate)) && for_each == TriggerFor::Row {
                return Err(Error::query_execution(
                    "TRUNCATE triggers do not support FOR EACH ROW - use FOR EACH STATEMENT",
                ));
            }
        }

        // Convert WHEN condition
        let when_condition = if let Some(cond_expr) = condition {
            Some(Box::new(self.expr_to_logical(&cond_expr)?))
        } else {
            None
        };

        // Determine trigger type and constraint reference
        let trigger_type = if is_constraint {
            TriggerType::Constraint
        } else {
            TriggerType::Regular
        };

        // FROM clause reference (for CONSTRAINT triggers)
        let from_constraint = referenced_table_name.map(|n| n.to_string());

        // Parse REFERENCING clause for transition tables
        let transition_tables: Vec<TransitionTable> = referencing
            .iter()
            .map(|r| {
                // TriggerReferencing has refer_type (OLD/NEW), is_table flag, and transition_relation_name
                // transition_relation_name is an ObjectName - use it directly or provide default
                let alias = {
                    let name_str = r
                        .transition_relation_name
                        .0
                        .last()
                        .map(Self::normalize_ident)
                        .unwrap_or_else(|| r.transition_relation_name.to_string().to_ascii_lowercase());
                    if name_str.is_empty() {
                        if r.refer_type == sqlparser::ast::TriggerReferencingType::OldTable {
                            "old".to_string()
                        } else {
                            "new".to_string()
                        }
                    } else {
                        name_str
                    }
                };

                match r.refer_type {
                    sqlparser::ast::TriggerReferencingType::OldTable => TransitionTable::OldTable { alias },
                    sqlparser::ast::TriggerReferencingType::NewTable => TransitionTable::NewTable { alias },
                }
            })
            .collect();

        // Validate: REFERENCING only allowed for FOR EACH STATEMENT triggers
        if !transition_tables.is_empty() && for_each == TriggerFor::Row {
            return Err(Error::query_execution(
                "REFERENCING clause only valid for FOR EACH STATEMENT triggers",
            ));
        }

        // Validate OLD TABLE only for UPDATE/DELETE, NEW TABLE only for INSERT/UPDATE
        let trigger_events_val = trigger_events.as_ref();
        if let Ok(events) = trigger_events_val {
            for tt in &transition_tables {
                match tt {
                    TransitionTable::OldTable { .. } => {
                        if !events
                            .iter()
                            .any(|e| matches!(e, TriggerEvent::Update(_) | TriggerEvent::Delete))
                        {
                            return Err(Error::query_execution(
                                "OLD TABLE in REFERENCING clause requires UPDATE or DELETE trigger event",
                            ));
                        }
                    }
                    TransitionTable::NewTable { .. } => {
                        if !events
                            .iter()
                            .any(|e| matches!(e, TriggerEvent::Insert | TriggerEvent::Update(_)))
                        {
                            return Err(Error::query_execution(
                                "NEW TABLE in REFERENCING clause requires INSERT or UPDATE trigger event",
                            ));
                        }
                    }
                }
            }
        }

        // Parse DEFERRABLE characteristics
        let trigger_characteristics = match characteristics.as_ref() {
            Some(c) => {
                let initially_deferred = c
                    .initially
                    .map(|i| matches!(i, sqlparser::ast::DeferrableInitial::Deferred))
                    .unwrap_or(false);
                if c.deferrable == Some(false) && initially_deferred {
                    return Err(Error::sql_state(
                        "42601",
                        "trigger cannot be NOT DEFERRABLE and INITIALLY DEFERRED",
                    ));
                }
                let deferrable = c.deferrable.unwrap_or(false) || initially_deferred;
                TriggerCharacteristics {
                    deferrable,
                    initially_deferred,
                }
            }
            None => TriggerCharacteristics::default(),
        };

        // Parse trigger body
        // For now, we'll store the exec_body as a placeholder
        // In a real implementation, we would parse the function/procedure body
        // or store a reference to the function name
        let body = vec![]; // Empty body for now - will be populated in Phase 2

        // Note: sqlparser's exec_body contains a FunctionDesc which has the function name
        // and arguments. We would typically store this as a reference to a function
        // that will be called when the trigger fires. For now, we're just parsing
        // the structure, not implementing execution.

        // Capture the invoked function name (`EXECUTE FUNCTION f()`) so the
        // executor can resolve its body for BEFORE-row NEW mutation.
        let function_name = Some(Self::normalize_nontable_name(&exec_body.func_desc.name));

        Ok(LogicalPlan::CreateTrigger {
            name: trigger_name,
            table_name: table_name_str,
            timing,
            events: trigger_events?,
            for_each,
            when_condition,
            body,
            if_not_exists: or_replace, // OR REPLACE treated similarly to IF NOT EXISTS
            referencing: transition_tables,
            characteristics: trigger_characteristics,
            trigger_type,
            from_constraint,
            function_name,
        })
    }

    /// Convert DROP TRIGGER statement to logical plan
    fn drop_trigger_to_plan(
        &self,
        if_exists: bool,
        trigger_name: ObjectName,
        table_name: ObjectName,
        option: Option<SqlReferentialAction>,
    ) -> Result<LogicalPlan> {
        // Handle CASCADE/RESTRICT option
        if let Some(action) = option {
            match action {
                SqlReferentialAction::Cascade => {
                    // CASCADE behavior: drop dependent objects
                    // For now, just log a warning that this is not implemented
                }
                SqlReferentialAction::Restrict => {
                    // RESTRICT behavior: fail if there are dependent objects
                    // This is the default behavior
                }
                _ => {
                    return Err(Error::query_execution(
                        "Only CASCADE and RESTRICT are supported for DROP TRIGGER",
                    ));
                }
            }
        }

        Ok(LogicalPlan::DropTrigger {
            name: crate::sql::trigger_syntax::trigger_name_of(&trigger_name),
            // Resolve the trigger's target table through the session
            // `search_path`, matching how CREATE TRIGGER registered it.
            table_name: Some(self.resolve_table_ref(&table_name)),
            if_exists,
        })
    }

    /// Parse sqlparser EXPLAIN options into unified ExplainOptions
    ///
    /// Supports PostgreSQL-compatible options:
    /// - ANALYZE: Execute query and show actual statistics
    /// - VERBOSE: Show additional detail
    /// - FORMAT { TEXT | JSON | YAML | TREE }: Output format
    /// - COSTS: Show cost estimates (default: true)
    /// - BUFFERS: Show buffer usage
    /// - TIMING: Show timing info (default: true with ANALYZE)
    /// - SUMMARY: Show summary at end
    ///
    /// HeliosDB extensions:
    /// - STORAGE: Show storage layer details
    /// - AI: Enable AI explanations
    /// - WHY_NOT: Enable Why-Not analysis
    /// - INDEXES: Show index analysis
    /// - STATISTICS: Show table/column statistics
    fn parse_explain_options(
        &self,
        analyze: bool,
        verbose: bool,
        format: Option<AnalyzeFormat>,
        utility_options: Option<Vec<UtilityOption>>,
    ) -> Result<ExplainOptions> {
        let mut opts = ExplainOptions {
            analyze,
            verbose,
            costs: true,     // PostgreSQL default
            timing: analyze, // Default on when ANALYZE is used
            ..ExplainOptions::default()
        };

        // Parse format if specified directly
        if let Some(fmt) = format {
            opts.format = match fmt {
                AnalyzeFormat::TEXT => ExplainFormatOption::Text,
                AnalyzeFormat::JSON => ExplainFormatOption::Json,
                AnalyzeFormat::GRAPHVIZ => ExplainFormatOption::Tree,
            };
        }

        // Parse PostgreSQL-style utility options: EXPLAIN (opt1, opt2 value, ...)
        if let Some(options) = utility_options {
            for option in options {
                let name = option.name.value.to_uppercase();
                let value = option
                    .arg
                    .as_ref()
                    .map(|v| v.to_string().to_uppercase())
                    .unwrap_or_else(|| "TRUE".to_string());
                let is_true = value == "TRUE" || value == "ON" || value == "1";
                let is_false = value == "FALSE" || value == "OFF" || value == "0";

                match name.as_str() {
                    // PostgreSQL-compatible options
                    "ANALYZE" => opts.analyze = !is_false,
                    "VERBOSE" => opts.verbose = !is_false,
                    "COSTS" => opts.costs = !is_false,
                    "BUFFERS" => opts.buffers = is_true,
                    "TIMING" => opts.timing = !is_false,
                    "SUMMARY" => opts.summary = is_true,
                    "FORMAT" => {
                        opts.format = ExplainFormatOption::from_str(&value);
                    }

                    // HeliosDB extensions
                    "STORAGE" => opts.storage = !is_false,
                    "AI" => opts.ai = !is_false,
                    "WHY_NOT" | "WHYNOT" => opts.why_not = !is_false,
                    "INDEXES" => opts.indexes = !is_false,
                    "STATISTICS" | "STATS" => opts.statistics = !is_false,

                    // Unknown options are silently ignored for compatibility
                    _ => {}
                }
            }
        }

        // If ANALYZE is set and timing wasn't explicitly disabled, enable it
        if opts.analyze && !opts.timing {
            opts.timing = true;
        }

        Ok(opts)
    }
}

impl Default for Planner<'_> {
    fn default() -> Self {
        Self::new()
    }
}

/// KanttBan #23 (v3.31.1 phase 2.3): map a PG regtype text label
/// to the corresponding type OID. Mirrors `PgCatalog::datatype_to_oid`
/// from the opposite direction. Unknown labels yield OID 0 (invalid),
/// which makes the InList comparison harmlessly false against any
/// real atttypid — preferable to erroring at plan time on names we
/// don't recognise yet.
fn regtype_label_to_oid(label: &str) -> i32 {
    match label.to_lowercase().as_str() {
        "bool" | "boolean" => 16,
        "bytea" => 17,
        "int2" | "smallint" => 21,
        "int" | "int4" | "integer" => 23,
        "int8" | "bigint" => 20,
        "text" => 25,
        "json" => 114,
        "float4" | "real" => 700,
        "float8" | "double precision" => 701,
        "bpchar" | "character" => 1042,
        "varchar" | "character varying" => 1043,
        "date" => 1082,
        "time" | "time without time zone" => 1083,
        "timestamp" | "timestamp without time zone" => 1114,
        "timestamptz" | "timestamp with time zone" => 1184,
        "interval" => 1186,
        "numeric" | "decimal" => 1700,
        "uuid" => 2950,
        "jsonb" => 3802,
        _ => 0,
    }
}

impl Planner<'_> {
    fn resolve_table_str(&self, raw: &str) -> String {
        let on = Self::partition_object_name(raw)
            .unwrap_or_else(|| sqlparser::ast::ObjectName(vec![sqlparser::ast::Ident::new(raw)]));
        self.resolve_table_ref(&on)
    }

    fn plan_pg_utility_ddl(&self, mut pg_plan: super::pg_frontend::stmt::PgUtilityDdlPlan) -> Result<LogicalPlan> {
        use super::pg_frontend::stmt::{PgAlterTableOp, PgUtilityDdlPlan as Pg};
        match &mut pg_plan {
            Pg::CreateRule { table_name, .. }
            | Pg::DropRule { table_name, .. }
            | Pg::CreateStatistics { table_name, .. } => {
                *table_name = self.resolve_table_str(table_name);
            }
            Pg::CreatePublication { tables, .. } => {
                for tbl in tables {
                    *tbl = self.resolve_table_str(tbl);
                }
            }
            Pg::AlterPublication {
                add_tables,
                drop_tables,
                set_tables,
                ..
            } => {
                for tbl in add_tables {
                    *tbl = self.resolve_table_str(tbl);
                }
                for tbl in drop_tables {
                    *tbl = self.resolve_table_str(tbl);
                }
                if let Some(st) = set_tables {
                    for tbl in st {
                        *tbl = self.resolve_table_str(tbl);
                    }
                }
            }
            Pg::LockTable { tables, .. } => {
                for tbl in tables {
                    *tbl = self.resolve_table_str(tbl);
                }
            }
            Pg::Cluster {
                table_name: Some(tbl), ..
            } => {
                *tbl = self.resolve_table_str(tbl);
            }
            Pg::AlterTablePg { table_name, ops, .. } => {
                *table_name = self.resolve_table_str(table_name);
                super::dict::reserved::refuse_engine_table_ddl(table_name, "ALTER TABLE")?;
                for op in ops.iter_mut() {
                    if let PgAlterTableOp::UnsupportedForm(label) = op {
                        return Err(super::alter_column_plan::unsupported_form(label));
                    }
                    match op {
                        PgAlterTableOp::Inherit(parent) | PgAlterTableOp::NoInherit(parent) => {
                            *parent = self.resolve_table_str(parent);
                        }
                        _ => {}
                    }
                }
                if let Pg::AlterTablePg { standard_alter_sql, .. } = &mut pg_plan {
                    if let Some(std_sql) = standard_alter_sql.take() {
                        let stmt = super::Parser::new().parse_one(&std_sql)?;
                        let mut std_plan = self.statement_to_plan(stmt)?;
                        let mut combined = match &mut std_plan {
                            LogicalPlan::AlterTableMulti { operations } => std::mem::take(operations),
                            _ => vec![std_plan],
                        };
                        combined.push(LogicalPlan::PgUtilityDdl(pg_plan));
                        return Ok(LogicalPlan::AlterTableMulti { operations: combined });
                    }
                }
            }
            _ => {}
        }
        Ok(LogicalPlan::PgUtilityDdl(pg_plan))
    }

    pub(crate) fn parse_scalar_expr_sql(&self, expr_sql: &str) -> Result<LogicalExpr> {
        let probe = format!("SELECT {expr_sql}");
        let stmt = super::Parser::new().parse_one(&probe)?;
        let Statement::Query(query) = stmt else {
            return Err(Error::sql_parse("expected scalar expression"));
        };
        let SetExpr::Select(select) = *query.body else {
            return Err(Error::sql_parse("expected scalar expression"));
        };
        let Some(sqlparser::ast::SelectItem::UnnamedExpr(expr)) = select.projection.into_iter().next() else {
            return Err(Error::sql_parse("expected scalar expression"));
        };
        self.expr_to_logical(&expr)
    }

    fn wrap_domain_cast_if_registered(
        &self,
        data_type: &SqlDataType,
        logical_expr: LogicalExpr,
    ) -> Result<Option<LogicalExpr>> {
        let (Some(catalog), SqlDataType::Custom(object_name, mods)) = (self.catalog, data_type) else {
            return Ok(None);
        };
        if !mods.is_empty() {
            return Ok(None);
        }
        let raw_name = object_name.to_string();
        let lookup_name = Self::dealias_schema(&raw_name).unwrap_or(raw_name);
        let Some(domain) = catalog.get_domain(&lookup_name)? else {
            return Ok(None);
        };
        let base_cast = LogicalExpr::Cast {
            expr: Box::new(logical_expr),
            data_type: domain.base_type,
        };
        let mut args = vec![
            base_cast,
            LogicalExpr::Literal(Value::String(domain.name)),
            LogicalExpr::Literal(Value::Boolean(domain.not_null)),
        ];
        for (idx, check) in domain.checks.iter().enumerate() {
            let check_logical = self.parse_scalar_expr_sql(&check.expr_sql)?;
            let check_logical = substitute_domain_value_expr(check_logical, "value");
            let json = serde_json::to_string(&check_logical)
                .map_err(|e| Error::storage(format!("Domain check serialize error: {e}")))?;
            let cname = check.name.clone().unwrap_or_else(|| format!("check_{}", idx + 1));
            args.push(LogicalExpr::Literal(Value::String(json)));
            args.push(LogicalExpr::Literal(Value::String(cname)));
        }
        Ok(Some(LogicalExpr::ScalarFunction {
            fun: "__pg_domain_enforce".to_string(),
            args,
        }))
    }

    fn domain_checks_for_column(&self, data_type: &SqlDataType, col_name: &str) -> Result<Vec<TableConstraint>> {
        let (Some(catalog), SqlDataType::Custom(object_name, mods)) = (self.catalog, data_type) else {
            return Ok(Vec::new());
        };
        if !mods.is_empty() {
            return Ok(Vec::new());
        }
        let raw_name = object_name.to_string();
        let lookup_name = Self::dealias_schema(&raw_name).unwrap_or(raw_name);
        let Some(domain) = catalog.get_domain(&lookup_name)? else {
            return Ok(Vec::new());
        };
        let mut constraints = Vec::with_capacity(domain.checks.len());
        for check in domain.checks {
            let expr = self.parse_scalar_expr_sql(&check.expr_sql)?;
            let rewritten = substitute_domain_value_expr(expr, col_name);
            constraints.push(TableConstraint::Check {
                name: check.name,
                expression: rewritten,
            });
        }
        Ok(constraints)
    }
}

fn substitute_domain_value_expr(expr: LogicalExpr, target_col: &str) -> LogicalExpr {
    match expr {
        LogicalExpr::Column { table: None, name } if name.eq_ignore_ascii_case("value") => LogicalExpr::Column {
            table: None,
            name: target_col.to_string(),
        },
        LogicalExpr::BinaryExpr { left, op, right } => LogicalExpr::BinaryExpr {
            left: Box::new(substitute_domain_value_expr(*left, target_col)),
            op,
            right: Box::new(substitute_domain_value_expr(*right, target_col)),
        },
        LogicalExpr::UnaryExpr { op, expr } => LogicalExpr::UnaryExpr {
            op,
            expr: Box::new(substitute_domain_value_expr(*expr, target_col)),
        },
        LogicalExpr::ScalarFunction { fun, args } => LogicalExpr::ScalarFunction {
            fun,
            args: args
                .into_iter()
                .map(|a| substitute_domain_value_expr(a, target_col))
                .collect(),
        },
        LogicalExpr::Case {
            expr,
            when_then,
            else_result,
        } => LogicalExpr::Case {
            expr: expr.map(|e| Box::new(substitute_domain_value_expr(*e, target_col))),
            when_then: when_then
                .into_iter()
                .map(|(w, t)| {
                    (
                        substitute_domain_value_expr(w, target_col),
                        substitute_domain_value_expr(t, target_col),
                    )
                })
                .collect(),
            else_result: else_result.map(|e| Box::new(substitute_domain_value_expr(*e, target_col))),
        },
        LogicalExpr::Cast { expr, data_type } => LogicalExpr::Cast {
            expr: Box::new(substitute_domain_value_expr(*expr, target_col)),
            data_type,
        },
        LogicalExpr::IsNull { expr, is_null } => LogicalExpr::IsNull {
            expr: Box::new(substitute_domain_value_expr(*expr, target_col)),
            is_null,
        },
        LogicalExpr::Between {
            expr,
            low,
            high,
            negated,
        } => LogicalExpr::Between {
            expr: Box::new(substitute_domain_value_expr(*expr, target_col)),
            low: Box::new(substitute_domain_value_expr(*low, target_col)),
            high: Box::new(substitute_domain_value_expr(*high, target_col)),
            negated,
        },
        LogicalExpr::InList { expr, list, negated } => LogicalExpr::InList {
            expr: Box::new(substitute_domain_value_expr(*expr, target_col)),
            list: list
                .into_iter()
                .map(|e| substitute_domain_value_expr(e, target_col))
                .collect(),
            negated,
        },
        LogicalExpr::InSet { expr, values, negated } => LogicalExpr::InSet {
            expr: Box::new(substitute_domain_value_expr(*expr, target_col)),
            values,
            negated,
        },
        LogicalExpr::ArraySubscript { array, index } => LogicalExpr::ArraySubscript {
            array: Box::new(substitute_domain_value_expr(*array, target_col)),
            index: Box::new(substitute_domain_value_expr(*index, target_col)),
        },
        LogicalExpr::Tuple { items } => LogicalExpr::Tuple {
            items: items
                .into_iter()
                .map(|i| substitute_domain_value_expr(i, target_col))
                .collect(),
        },
        other => other,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::sql::Parser;

    /// GH#29 (c10). The `NATURAL` / `USING` lowering emits BOTH operands
    /// UNQUALIFIED — one `=` per shared column, ANDed left to right — exactly
    /// as origin/main emitted for `NATURAL`. The qualification design
    /// candidate 6 layered on top is removed, so nothing downstream has a
    /// qualifier to interpret; what makes the term an equi join is the key
    /// binder's rule that an all-unqualified `=` term is assigned in the
    /// natural order (`bind_join_key_term`, `sql::executor::join`).
    #[test]
    fn the_natural_and_using_lowering_emits_bare_operands() {
        let bare = |name: &str| LogicalExpr::Column {
            table: None,
            name: name.to_string(),
        };
        let eq = |left: LogicalExpr, right: LogicalExpr| LogicalExpr::BinaryExpr {
            left: Box::new(left),
            op: BinaryOperator::Eq,
            right: Box::new(right),
        };
        // `USING (id, k)` where the right side spells the second column `K`:
        // each operand keeps the spelling ITS OWN side carries.
        let names = vec![("id".to_string(), "id".to_string()), ("k".to_string(), "K".to_string())];
        assert_eq!(
            Planner::common_column_join_condition(&names).expect("one term per shared column"),
            LogicalExpr::BinaryExpr {
                left: Box::new(eq(bare("id"), bare("id"))),
                op: BinaryOperator::And,
                right: Box::new(eq(bare("k"), bare("K"))),
            },
            "both operands bare, one `=` per shared column, ANDed left to right"
        );
        assert_eq!(
            Planner::common_column_join_condition(&[]),
            None,
            "no shared column, no term"
        );
    }

    /// GH#29 (c12, M3). The flag that DISARMS the 42702 for a name an entry
    /// carries twice turns on ONE question: is the select list ENTIRELY
    /// wildcards? A list that mixes a wildcard with a written item is
    /// author-written, keeps its 42702, and must not be disarmed — v4.31.1
    /// refused `SELECT s.id FROM (SELECT *, b.id FROM a JOIN b …) s`, and
    /// turning an error into a silent answer is the one direction this rule
    /// may never take (candidate 11 did; this is the pin against it).
    #[test]
    fn only_an_entirely_wildcard_select_list_is_not_author_written() {
        let parser = Parser::new();
        let written = |sql: &str| match parser.parse_one(sql).expect("parse") {
            Statement::Query(query) => Planner::query_writes_out_its_select_list(&query),
            _ => panic!("expected a query: {sql}"),
        };

        // Entirely wildcards — the engine, not the author, shaped the output.
        assert!(!written("SELECT * FROM a NATURAL JOIN b"));
        assert!(!written("SELECT a.*, b.* FROM a JOIN b ON a.id = b.id"));
        assert!(!written("SELECT * FROM a JOIN b USING (id)"));

        // MIXED — the author named `b.id` beside a `*` that already carries
        // it. This is M3: candidate 11 called these wildcard-output.
        assert!(written("SELECT *, b.id FROM a JOIN b ON a.id = b.id"));
        assert!(written("SELECT a.id, b.id, * FROM a JOIN b ON a.id = b.id"));
        assert!(written("SELECT a.*, b.id FROM a JOIN b ON a.id = b.id"));

        // Written out, no wildcard at all.
        assert!(written("SELECT a.id, b.id FROM a JOIN b ON a.id = b.id"));

        // A set operation takes its output names from its LEFT side.
        assert!(!written(
            "SELECT * FROM a NATURAL JOIN b UNION ALL SELECT a.id, a.v FROM a"
        ));
        assert!(written("SELECT a.id FROM a UNION ALL SELECT * FROM b"));
    }

    #[test]
    fn schema_qualified_names_collapse_to_bare_table() {
        use sqlparser::ast::{Ident, ObjectName};
        let on = |parts: &[&str]| ObjectName(parts.iter().map(|p| Ident::new(*p)).collect());
        // Schema namespacing (coexistence): `public.`/`pg_catalog.` collapse to
        // the bare key (default flat namespace, unchanged), but a non-`public`
        // qualifier is PRESERVED as a `schema.table` key so same-named tables
        // coexist across schemas. `normalize_object_name` is the pure AST→key
        // map (no `search_path` resolution — that lives in `resolve_table_ref`).
        assert_eq!(Planner::normalize_object_name(&on(&["public", "t"])), "t");
        assert_eq!(
            Planner::normalize_object_name(&on(&["pg_catalog", "pg_type"])),
            "pg_type"
        );
        assert_eq!(
            Planner::normalize_object_name(&on(&["smoke", "____smoketest"])),
            "smoke.____smoketest"
        );
        assert_eq!(
            Planner::normalize_object_name(&on(&["myschema", "qualtest"])),
            "myschema.qualtest"
        );
        // bare name unchanged
        assert_eq!(Planner::normalize_object_name(&on(&["____smoketest"])), "____smoketest");
        // a single (quoted) identifier that contains a dot is ONE part -> intact
        assert_eq!(Planner::normalize_object_name(&on(&["my.table"])), "my.table");
        // A catalog/database prefix beyond schema.table is dropped (PostgreSQL
        // resolves catalog.schema.table against the current database).
        assert_eq!(
            Planner::normalize_object_name(&on(&["mydb", "myschema", "t"])),
            "myschema.t"
        );
        assert_eq!(Planner::normalize_object_name(&on(&["mydb", "public", "t"])), "t");
        // information_schema.* system views KEEP their qualifier (registered/
        // resolved under the qualified name — non-`public`, so preserved).
        assert_eq!(
            Planner::normalize_object_name(&on(&["information_schema", "tables"])),
            "information_schema.tables"
        );
        // split_schema_key is the inverse used by introspection.
        assert_eq!(Planner::split_schema_key("a.t"), ("a".to_string(), "t".to_string()));
        assert_eq!(Planner::split_schema_key("t"), ("public".to_string(), "t".to_string()));
        // The string pre-parse path (ALTER SEQUENCE / OWNED BY) collapses ONLY
        // public./pg_catalog. — it must PRESERVE `table.col` (and other custom
        // dotted names) so OWNED BY can split them back into (table, col).
        assert_eq!(Planner::normalize_dotted_name("public.t"), "t");
        assert_eq!(Planner::normalize_dotted_name("mytable.mycol"), "mytable.mycol");
        assert_eq!(Planner::normalize_dotted_name("\"my.table\""), "my.table");
        assert_eq!(
            Planner::normalize_dotted_name("information_schema.columns"),
            "information_schema.columns"
        );
    }

    /// `ALTER TABLE … RENAME TO` builds the target key from the SOURCE table's
    /// schema, so it has to read that schema correctly — and a dot in a key is
    /// not necessarily a schema separator.
    ///
    /// `normalize_object_name` deliberately keeps a quoted identifier that
    /// contains a dot intact (it is ONE part), so `CREATE TABLE "we.ird"` is a
    /// `public` table whose storage key is `we.ird`. Cutting that key at its
    /// first `.` read the schema as `we`, and the bare-target branch then
    /// re-qualified the new name with it: `RENAME TO "we.ird2"` produced the key
    /// `we.we.ird2` and `RENAME TO plain` produced `we.plain`. Both reported
    /// success and left a table that no later statement could address — the same
    /// shape as the quoted-target bug this arm already fixes.
    #[test]
    fn rename_target_reads_the_source_schema_from_the_parsed_name() {
        let parser = Parser::new();
        let plan = |sql: &str| Planner::new().statement_to_plan(parser.parse_one(sql).expect("parse"));
        let renamed = |sql: &str| match &plan(sql).expect("ALTER TABLE ... RENAME TO should plan") {
            LogicalPlan::AlterTableRename {
                table_name,
                new_table_name,
            } => (table_name.clone(), new_table_name.clone()),
            other => panic!("expected AlterTableRename for `{sql}`, got {other:?}"),
        };

        // A quoted dotted name is one `public` table: the dot is part of the
        // IDENTIFIER, and the rename must not read it as a schema.
        assert_eq!(
            renamed(r#"ALTER TABLE "we.ird" RENAME TO "we.ird2""#),
            ("we.ird".to_string(), "we.ird2".to_string()),
            "*** UNADDRESSABLE TABLE *** the dot in a quoted identifier was read as a schema \
             separator, so the target key was re-qualified with the phantom schema"
        );
        assert_eq!(
            renamed(r#"ALTER TABLE "we.ird" RENAME TO plain"#),
            ("we.ird".to_string(), "plain".to_string()),
            "*** UNADDRESSABLE TABLE *** a plain target inherited a phantom schema from the \
             source's quoted dot"
        );

        // …and a dot-bearing SCHEMA still decomposes the other way round.
        assert_eq!(
            renamed(r#"ALTER TABLE "my.schema".t RENAME TO "my.schema".t2"#),
            ("my.schema.t".to_string(), "my.schema.t2".to_string()),
            "a quoted dotted SCHEMA qualifier stopped resolving"
        );

        // Regressions: the ordinary spellings are untouched.
        assert_eq!(
            renamed("ALTER TABLE myschema.t RENAME TO t2"),
            ("myschema.t".to_string(), "myschema.t2".to_string()),
            "a bare target no longer keeps the source table's schema"
        );
        assert_eq!(
            renamed("ALTER TABLE myschema.t RENAME TO myschema.t2"),
            ("myschema.t".to_string(), "myschema.t2".to_string()),
        );
        assert_eq!(
            renamed(r#"ALTER TABLE "Account" RENAME TO "Account2""#),
            ("Account".to_string(), "Account2".to_string()),
            "the quoted-target normalisation regressed"
        );
        // A cross-schema RENAME TO is still refused (PostgreSQL: use SET SCHEMA).
        assert!(
            plan("ALTER TABLE myschema.t RENAME TO other.t2").is_err(),
            "RENAME TO a different schema must be refused, not silently relocated"
        );
    }

    /// The decomposition itself: peel the KNOWN identifier off the end of the
    /// key, never cut at the first dot.
    ///
    /// Split out from the behaviour test above so THAT one runs unchanged
    /// against a tree without this helper.
    #[test]
    fn split_key_by_name_peels_the_identifier_instead_of_cutting_at_the_first_dot() {
        use sqlparser::ast::{Ident, ObjectName};
        let quoted = |q: &str, t: &str| ObjectName(vec![Ident::with_quote('"', q), Ident::new(t)]);

        // A quoted identifier that CONTAINS a dot is the whole table name.
        assert_eq!(
            Planner::split_key_by_name("we.ird", &ObjectName(vec![Ident::with_quote('"', "we.ird")])),
            ("public".to_string(), "we.ird".to_string())
        );
        // A quoted SCHEMA that contains a dot splits the other way round.
        assert_eq!(
            Planner::split_key_by_name("my.schema.t", &quoted("my.schema", "t")),
            ("my.schema".to_string(), "t".to_string())
        );
        // The ordinary shapes are what `split_schema_key` always said.
        assert_eq!(
            Planner::split_key_by_name("s.t", &quoted("s", "t")),
            ("s".to_string(), "t".to_string())
        );
        assert_eq!(
            Planner::split_key_by_name("t", &ObjectName(vec![Ident::new("t")])),
            ("public".to_string(), "t".to_string())
        );
        // A BARE name that `resolve_table_ref` qualified from the search_path
        // still decomposes (the AST has one part, the key has two).
        assert_eq!(
            Planner::split_key_by_name("s.t", &ObjectName(vec![Ident::new("t")])),
            ("s".to_string(), "t".to_string())
        );
        // The `_hdb_*` dealias produces a key that is NOT `<schema>.<ident>`;
        // it falls back to the historical first-dot split, unchanged.
        assert_eq!(
            Planner::split_key_by_name("_hdb_code_symbols", &ObjectName(vec![Ident::new("symbols")])),
            ("public".to_string(), "_hdb_code_symbols".to_string())
        );
    }

    /// RESOLUTION COVERAGE — every table-carrying arm must route its target
    /// through the choke point (`resolve_table_ref`/`resolve_table_create`) or
    /// the non-table collapse, never a raw `to_string()`. With no catalog and no
    /// session schema, the observable contract is: a `public.`/`pg_catalog.`
    /// qualifier collapses to the bare key (proving the arm went through the
    /// choke point) while a NON-`public` qualifier is preserved. These arms
    /// previously used `to_string()`, which left `public.pk` uncollapsed.
    #[test]
    fn secondary_arms_route_through_resolution_choke_point() {
        let parser = Parser::new();
        let plan = |sql: &str| Planner::new().statement_to_plan(parser.parse_one(sql).expect("parse"));

        // TRUNCATE — the target resolves through `resolve_table_ref`.
        match &plan("TRUNCATE TABLE public.pk").expect("truncate plan") {
            LogicalPlan::Truncate { table_name } => assert_eq!(table_name, "pk"),
            other => panic!("expected Truncate, got {other:?}"),
        }
        match &plan("TRUNCATE TABLE myschema.pk").expect("truncate plan") {
            LogicalPlan::Truncate { table_name } => assert_eq!(table_name, "myschema.pk"),
            other => panic!("expected Truncate, got {other:?}"),
        }

        // CREATE TRIGGER — the ON <table> target resolves through the choke point.
        match &plan("CREATE TRIGGER t AFTER INSERT ON public.orders FOR EACH ROW EXECUTE FUNCTION f()")
            .expect("trigger plan")
        {
            LogicalPlan::CreateTrigger { table_name, .. } => assert_eq!(table_name, "orders"),
            other => panic!("expected CreateTrigger, got {other:?}"),
        }

        // DROP TRIGGER — the ON <table> target resolves through the choke point.
        match &plan("DROP TRIGGER t ON public.orders").expect("drop trigger plan") {
            LogicalPlan::DropTrigger { table_name, .. } => {
                assert_eq!(table_name.as_deref(), Some("orders"));
            }
            other => panic!("expected DropTrigger, got {other:?}"),
        }

        // CREATE VIEW — a non-table object: its NAME collapses on BOTH create and
        // reference (views stay flat), so a qualified create name collapses.
        match &plan("CREATE VIEW alter2.v1 AS SELECT 1").expect("view plan") {
            LogicalPlan::CreateView { name, .. } => assert_eq!(name, "v1"),
            other => panic!("expected CreateView, got {other:?}"),
        }
    }

    /// DATA-LOSS REGRESSION (plan level). `DROP ROLE x` used to fall through the
    /// DROP planner's `_ => DropTable` fallback and was executed as
    /// `DROP TABLE x`, silently destroying a table that shared the role's name.
    /// The plan for a role drop must NEVER be a table drop.
    #[test]
    fn drop_role_never_plans_as_drop_table() {
        let parser = Parser::new();
        let plan = |sql: &str| Planner::new().statement_to_plan(parser.parse_one(sql).expect("parse"));

        match &plan("DROP ROLE analyst").expect("drop role plan") {
            LogicalPlan::DropRole { name, if_exists } => {
                assert_eq!(name, "analyst");
                assert!(!*if_exists, "no IF EXISTS was written");
            }
            other => panic!("DROP ROLE must plan as DropRole, got {other:?}"),
        }

        match &plan("DROP ROLE IF EXISTS analyst").expect("drop role if exists plan") {
            LogicalPlan::DropRole { name, if_exists } => {
                assert_eq!(name, "analyst");
                assert!(*if_exists, "IF EXISTS must survive planning");
            }
            other => panic!("DROP ROLE IF EXISTS must plan as DropRole, got {other:?}"),
        }

        // The comma list composes through DropMulti — every element must be a
        // role drop, not a table drop.
        match &plan("DROP ROLE analyst, auditor").expect("drop role multi plan") {
            LogicalPlan::DropMulti { drops } => {
                assert_eq!(drops.len(), 2);
                for drop in drops {
                    assert!(
                        matches!(drop, LogicalPlan::DropRole { .. }),
                        "every DROP ROLE element must be DropRole, got {drop:?}"
                    );
                }
            }
            other => panic!("expected DropMulti, got {other:?}"),
        }

        // The `_ => DropTable` fallback has been REMOVED (the match is now
        // exhaustive over `ObjectType`); an explicit `DROP TABLE` must of
        // course still plan as a table drop.
        match &plan("DROP TABLE analyst").expect("drop table plan") {
            LogicalPlan::DropTable { name, .. } => assert_eq!(name, "analyst"),
            other => panic!("expected DropTable, got {other:?}"),
        }
    }

    /// DATA-LOSS REGRESSION (plan level), same class as `DROP ROLE`. Every
    /// `ObjectType` that is not a relation must be planned WITHOUT reaching
    /// `LogicalPlan::DropTable`. `DROP INDEX users` used to fall through the
    /// old `_ => DropTable` fallback and destroy the `users` table; in 4.20.0
    /// it errored; from 4.21.0 it plans as `LogicalPlan::DropIndex`, which
    /// resolves only in the `meta:index:` namespace and can never reach a
    /// relation. The load-bearing assertion is unchanged: NOT `DropTable`.
    #[test]
    fn drop_index_never_plans_as_drop_table() {
        let parser = Parser::new();
        let plan = |sql: &str| Planner::new().statement_to_plan(parser.parse_one(sql).expect("parse"));

        match &plan("DROP INDEX users").expect("DROP INDEX must plan") {
            LogicalPlan::DropIndex { name, if_exists } => {
                assert_eq!(name, "users");
                assert!(!*if_exists);
            }
            other => panic!("DROP INDEX must plan as DropIndex, got {other:?}"),
        }

        match &plan("DROP INDEX IF EXISTS users").expect("DROP INDEX IF EXISTS must plan") {
            LogicalPlan::DropIndex { name, if_exists } => {
                assert_eq!(name, "users");
                assert!(*if_exists, "IF EXISTS must reach the executor as if_exists = true");
            }
            other => panic!("DROP INDEX IF EXISTS must plan as DropIndex, got {other:?}"),
        }

        match &plan("DROP INDEX users, orders").expect("comma list must plan") {
            LogicalPlan::DropMulti { drops } => {
                assert_eq!(drops.len(), 2);
                for drop in drops {
                    assert!(
                        matches!(drop, LogicalPlan::DropIndex { .. }),
                        "every DROP INDEX element must be DropIndex, got {drop:?}"
                    );
                }
            }
            other => panic!("DROP INDEX comma list must plan as DropMulti, got {other:?}"),
        }
    }

    #[test]
    fn test_select_to_plan() {
        let parser = Parser::new();
        let statement = parser
            .parse_one("SELECT id, name FROM users WHERE id = 1")
            .expect("Failed to parse SQL statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(plan.is_ok());
    }

    #[test]
    fn test_insert_to_plan() {
        let parser = Parser::new();
        let statement = parser
            .parse_one("INSERT INTO users (name, email) VALUES ('Alice', 'alice@example.com')")
            .expect("Failed to parse SQL statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(plan.is_ok());
    }

    #[test]
    fn test_create_table_to_plan() {
        let parser = Parser::new();
        let statement = parser
            .parse_one("CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT NOT NULL)")
            .expect("Failed to parse SQL statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        if let Err(e) = &plan {
            eprintln!("Error in test_create_table_to_plan: {}", e);
        }
        assert!(plan.is_ok(), "Plan failed: {:?}", plan.err());
    }

    #[test]
    fn test_create_trigger_after_insert() {
        let parser = Parser::new();
        let statement = parser
            .parse_one("CREATE TRIGGER audit_insert AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION audit_log()")
            .expect("Failed to parse CREATE TRIGGER statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(
            plan.is_ok(),
            "Failed to convert CREATE TRIGGER to plan: {:?}",
            plan.err()
        );

        if let Ok(LogicalPlan::CreateTrigger {
            name,
            table_name,
            timing,
            events,
            for_each,
            ..
        }) = &plan
        {
            assert_eq!(name, "audit_insert");
            assert_eq!(table_name, "users");
            assert_eq!(*timing, TriggerTiming::After);
            assert_eq!(events.len(), 1);
            assert_eq!(events.first(), Some(&TriggerEvent::Insert));
            assert_eq!(*for_each, TriggerFor::Row);
        } else {
            panic!("Expected CreateTrigger plan");
        }
    }

    #[test]
    fn test_create_trigger_before_update() {
        let parser = Parser::new();
        let statement = parser.parse_one(
            "CREATE TRIGGER update_timestamp BEFORE UPDATE ON products FOR EACH ROW EXECUTE FUNCTION update_modified_at()"
        ).expect("Failed to parse CREATE TRIGGER statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(
            plan.is_ok(),
            "Failed to convert CREATE TRIGGER to plan: {:?}",
            plan.err()
        );

        if let Ok(LogicalPlan::CreateTrigger {
            name,
            table_name,
            timing,
            events,
            ..
        }) = &plan
        {
            assert_eq!(name, "update_timestamp");
            assert_eq!(table_name, "products");
            assert_eq!(*timing, TriggerTiming::Before);
            assert_eq!(events.len(), 1);
            match events.first() {
                Some(TriggerEvent::Update(None)) => {}
                _ => panic!("Expected UPDATE event without column list"),
            }
        } else {
            panic!("Expected CreateTrigger plan");
        }
    }

    #[test]
    fn test_create_trigger_update_of_columns() {
        let parser = Parser::new();
        let statement = parser.parse_one(
            "CREATE TRIGGER track_price_change AFTER UPDATE OF price, discount ON products FOR EACH ROW EXECUTE FUNCTION log_price_change()"
        ).expect("Failed to parse CREATE TRIGGER statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(
            plan.is_ok(),
            "Failed to convert CREATE TRIGGER to plan: {:?}",
            plan.err()
        );

        if let Ok(LogicalPlan::CreateTrigger { name, events, .. }) = &plan {
            assert_eq!(name, "track_price_change");
            assert_eq!(events.len(), 1);
            match events.first() {
                Some(TriggerEvent::Update(Some(cols))) => {
                    assert_eq!(cols.len(), 2);
                    assert!(cols.contains(&"price".to_string()));
                    assert!(cols.contains(&"discount".to_string()));
                }
                _ => panic!("Expected UPDATE OF with column list"),
            }
        } else {
            panic!("Expected CreateTrigger plan");
        }
    }

    #[test]
    fn test_create_trigger_instead_of() {
        let parser = Parser::new();
        let statement = parser.parse_one(
            "CREATE TRIGGER prevent_delete INSTEAD OF DELETE ON users FOR EACH ROW EXECUTE FUNCTION log_delete_attempt()"
        ).expect("Failed to parse CREATE TRIGGER statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(
            plan.is_ok(),
            "Failed to convert CREATE TRIGGER to plan: {:?}",
            plan.err()
        );

        if let Ok(LogicalPlan::CreateTrigger { timing, events, .. }) = &plan {
            assert_eq!(*timing, TriggerTiming::InsteadOf);
            assert_eq!(events.first(), Some(&TriggerEvent::Delete));
        } else {
            panic!("Expected CreateTrigger plan");
        }
    }

    #[test]
    fn test_create_trigger_for_each_statement() {
        let parser = Parser::new();
        let statement = parser.parse_one(
            "CREATE TRIGGER bulk_audit AFTER INSERT ON orders FOR EACH STATEMENT EXECUTE FUNCTION audit_bulk_insert()"
        ).expect("Failed to parse CREATE TRIGGER statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(
            plan.is_ok(),
            "Failed to convert CREATE TRIGGER to plan: {:?}",
            plan.err()
        );

        if let Ok(LogicalPlan::CreateTrigger { for_each, .. }) = &plan {
            assert_eq!(*for_each, TriggerFor::Statement);
        } else {
            panic!("Expected CreateTrigger plan");
        }
    }

    #[test]
    fn test_create_trigger_or_replace() {
        let parser = Parser::new();
        let statement = parser.parse_one(
            "CREATE OR REPLACE TRIGGER replace_audit AFTER INSERT ON logs FOR EACH ROW EXECUTE FUNCTION audit_logs()"
        ).expect("Failed to parse CREATE OR REPLACE TRIGGER statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(
            plan.is_ok(),
            "Failed to convert CREATE OR REPLACE TRIGGER to plan: {:?}",
            plan.err()
        );

        if let Ok(LogicalPlan::CreateTrigger {
            name, if_not_exists, ..
        }) = &plan
        {
            assert_eq!(name, "replace_audit");
            assert!(*if_not_exists); // OR REPLACE treated as if_not_exists
        } else {
            panic!("Expected CreateTrigger plan");
        }
    }

    #[test]
    fn test_create_trigger_multiple_events() {
        let parser = Parser::new();
        let statement = parser.parse_one(
            "CREATE TRIGGER multi_event AFTER INSERT OR UPDATE OR DELETE ON items FOR EACH ROW EXECUTE FUNCTION track_changes()"
        ).expect("Failed to parse CREATE TRIGGER statement with multiple events");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(
            plan.is_ok(),
            "Failed to convert CREATE TRIGGER with multiple events to plan: {:?}",
            plan.err()
        );

        if let Ok(LogicalPlan::CreateTrigger { events, .. }) = &plan {
            assert_eq!(events.len(), 3);
            assert!(events.contains(&TriggerEvent::Insert));
            assert!(events.iter().any(|e| matches!(e, TriggerEvent::Update(None))));
            assert!(events.contains(&TriggerEvent::Delete));
        } else {
            panic!("Expected CreateTrigger plan");
        }
    }

    #[test]
    fn test_drop_trigger() {
        let parser = Parser::new();
        let statement = parser
            .parse_one("DROP TRIGGER audit_insert ON users")
            .expect("Failed to parse DROP TRIGGER statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(plan.is_ok(), "Failed to convert DROP TRIGGER to plan: {:?}", plan.err());

        if let Ok(LogicalPlan::DropTrigger {
            name,
            table_name,
            if_exists,
        }) = &plan
        {
            assert_eq!(name, "audit_insert");
            assert_eq!(table_name.as_deref(), Some("users"));
            assert!(!*if_exists);
        } else {
            panic!("Expected DropTrigger plan");
        }
    }

    #[test]
    fn test_drop_trigger_if_exists() {
        let parser = Parser::new();
        let statement = parser
            .parse_one("DROP TRIGGER IF EXISTS old_trigger ON products")
            .expect("Failed to parse DROP TRIGGER IF EXISTS statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(
            plan.is_ok(),
            "Failed to convert DROP TRIGGER IF EXISTS to plan: {:?}",
            plan.err()
        );

        if let Ok(LogicalPlan::DropTrigger {
            name,
            table_name,
            if_exists,
        }) = &plan
        {
            assert_eq!(name, "old_trigger");
            assert_eq!(table_name.as_deref(), Some("products"));
            assert!(*if_exists);
        } else {
            panic!("Expected DropTrigger plan");
        }
    }

    #[test]
    fn test_drop_trigger_cascade() {
        let parser = Parser::new();
        let statement = parser
            .parse_one("DROP TRIGGER legacy_trigger ON orders CASCADE")
            .expect("Failed to parse DROP TRIGGER CASCADE statement");

        let planner = Planner::new();
        let plan = planner.statement_to_plan(statement);
        assert!(
            plan.is_ok(),
            "Failed to convert DROP TRIGGER CASCADE to plan: {:?}",
            plan.err()
        );

        if let Ok(LogicalPlan::DropTrigger { name, .. }) = &plan {
            assert_eq!(name, "legacy_trigger");
        } else {
            panic!("Expected DropTrigger plan");
        }
    }
}
