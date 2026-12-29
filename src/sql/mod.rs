//! SQL parsing and planning
//!
//! This module integrates sqlparser-rs for SQL parsing and provides
//! the logical plan structures.

// Role/privilege catalog rows shared by BOTH catalog surfaces (wire
// interceptor + phase-3 registry). What they report is enforced by
// `crate::privileges`.
pub mod acl_views;
pub(crate) mod ai_fold;
pub(crate) mod alter_column_plan; // ALTER TABLE … ALTER COLUMN forms and the 0A000 of forms with no plan
pub mod ast_safety;
pub mod branch_diff_functions; // hdb_branch_diff / _summary and MERGE BRANCH strategies
pub mod classifier; // Single-pass zero-alloc SQL head keyword classifier
pub(crate) mod clause_checks; // Clauses the parser reads and the planner refuses
pub mod collation; // Pure-Rust PG 18 / icu4x multi-level collations
pub mod compiled; // RAG-native compiled query plan cache (idea 4)
pub mod constraints;
pub(crate) mod default_volatility; // Spec R5.2: a column DEFAULT's volatility, and its one evaluation rule
pub mod dict; // The system dictionary's foundation: producer context, identifiers, reserved names, aliases
pub mod do_block; // `DO $$ … $$` pre-parse (both executor families)
pub mod evaluator;
pub mod executor;
pub mod extensions;
pub mod features;
pub mod fts_eval;
pub mod functions;
pub mod graph_functions;
pub mod hybrid_search_fn;
pub(crate) mod index_form_plan; // CREATE INDEX: multi-column keys, partial predicates, expression keys
pub mod interpolate; // Shared `$`-placeholder scanner + SQL-literal renderer for routine bodies
pub mod json_sql_std; // SQL:2023 / PG 18 SQL/JSON syntax & JSON_TABLE
pub mod jsonpath; // RFC 9535 / SQL:2023 JSONPath extensions & syntax validation
pub mod like_match; // v01.7: the one LIKE matcher of every route
pub mod logical_plan;
pub(crate) mod mv_destamp; // Materialized-view plans: derived-alias stamps rewritten away before persistence (GH#29 c3)
pub(crate) mod normalize;
pub mod numeric_special; // PG NaN/±Infinity semantics for String-backed Value::Numeric
pub mod params;
pub mod parser;
pub mod partition; // Declarative partitioning: key, bounds, routing, hash, pruning
pub mod partition_plan; // Scans of partitioned tables and partition pruning
pub mod partition_transform; // day(ts), bucket(k, N) … in a partition key
pub mod pg_compat_funcs; // PG 18 arrays, regex, formatting, math, GUC & temporal series
pub(crate) mod pg_dialect; // The dialect statements are parsed with
pub(crate) mod pg_format;
pub mod planner;
pub mod procedural;
pub(crate) mod quantified;
pub mod query_cache;
pub(crate) mod returning; // ONE binding of a RETURNING list for RowDescription + DataRow (GH#23)
pub mod routine_cache;
pub mod routine_check;
pub(crate) mod scope; // Plan-time range-table resolution: 42703 / 42P01 instead of per-row misses (GH#29)
pub mod sequences;
pub mod settings;
pub(crate) mod sql_scan; // Words and literals of a statement, for the grammars the SQL parser lacks
pub mod sqlite_compat;
pub(crate) mod stmt_depth; // Long operator chains: one parse for all, balanced or refused
pub mod system_tables;
pub(crate) mod table_func_args;
pub mod temp_tables; // sprinter 1703dba8e82d: session-private CREATE TEMPORARY TABLE
pub mod trigger_exec; // what a trigger runs, and the trigger function's world
pub mod trigger_syntax; // trigger statements the grammar cannot take as written
pub mod trigger_views; // rows of information_schema.triggers and pg_trigger
pub mod triggers;
pub(crate) mod truncate_plan;
pub mod type_inference; // Named-counter store for CREATE SEQUENCE / nextval / currval / setval
                        // Process-scoped handle that lets the session-less evaluator invoke a
                        // user-defined function. Consulted ONLY from the terminal arm of scalar
                        // dispatch — see the module docs before moving that lookup.
pub mod udf_bridge;

// EXPLAIN modules (Week 7-8)
pub mod explain;
pub mod explain_advanced;
pub mod explain_api;
pub mod explain_integrations;
pub mod explain_interactive;
pub mod explain_optimizer;
pub mod explain_options;
pub mod explain_production;
pub mod explain_storage;
pub mod explain_transaction;
pub mod explain_webui;

// Phase 3: SQL Extensions for branching, time-travel, and MVs
pub mod phase3;
pub(crate) mod pieces; // a statement in lexical pieces, for forms the grammar lacks

pub use constraints::{
    CheckConstraint, ConstraintEnforcement, ConstraintOperation, ConstraintRef, DeferredConstraintTracker,
    ForeignKeyConstraint, ForeignKeyValidator, LockFreeValidation, LockFreeValidationQueue, PendingConstraintCheck,
    ReferentialAction, TableConstraints, UniqueConstraint,
};
pub use evaluator::Evaluator;
pub use executor::Executor;
pub use logical_plan::{
    AggregateFunction, AsOfClause, BinaryOperator, JoinType, LogicalExpr, LogicalPlan, TriggerCharacteristics,
    TriggerType, UnaryOperator,
};
pub use parser::Parser;
pub use planner::Planner;
pub use settings::{
    default_value, is_registered, is_server_level, is_user_settable, parse_setting_value, render_value,
    SessionSettings, SettingValue, REGISTERED_PARAMETERS,
};
pub use system_tables::{ProtocolType, SessionInfo, SessionRegistry, SessionState, SystemTables};
pub use triggers::{
    DeferralMode, DeferredTriggerTracker, PendingTriggerExecution, TransitionTables, TriggerAction, TriggerContext,
    TriggerDefinition, TriggerPersistence, TriggerRegistry, TriggerRowContext, MAX_TRIGGER_DEPTH,
};
pub use type_inference::TypeInference;

// Phase 3 exports
pub use phase3::{BranchingParser, MaterializedViewParser, TimeTravelParser};

// Procedural language exports
pub use procedural::{
    ExceptionCondition, ExceptionHandler, ExecutionContext, FetchDirection, ParameterMode, ProceduralBlock,
    ProceduralDialect, ProceduralExecutor, ProceduralParser, ProceduralStatement, RaiseLevel, ReturnType,
    RoutineDefinition, RoutineParameter, Variable, VariableDeclaration, VariableScope, Volatility,
};

// Function registry exports
pub use functions::{FunctionRegistry, StoredFunction, StoredProcedure};

// Query cache exports
pub use query_cache::{CacheKey, CacheStats, CachedResult, QueryCache};

// EXPLAIN options and storage features exports
pub use explain_options::{ExplainFormatOption, ExplainOptions};
pub use explain_storage::{
    format_storage_features_text, BloomFilterEffectiveness, BloomFilterReport, ColumnStatisticsReport,
    ColumnStorageReport, ColumnarReport, CompressionReport, IndexReport, StatisticsReport, StorageFeatureCollector,
    StorageFeatureReport, StorageModeDetails, ZoneMapEffectiveness, ZoneMapReport,
};
pub mod pg_ddl_exec;
pub mod pg_eval_helpers;
pub mod pg_frontend;
