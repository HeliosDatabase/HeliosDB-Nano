//! Extended query protocol handler additions
//!
//! This module extends the PgConnectionHandler with full extended query protocol support.

use super::handler::{PgConnectionHandler, WireStreamIo};
use super::messages::{BackendMessage, BackendMessageType};
use super::prepared::{
    decode_parameter, substitute_parameters, Portal, PortalState, PreparedStatement, PreparedStatementManager, WirePlan,
};
use crate::{Error, Result, Value};
use bytes::BufMut;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;

enum ExecRows {
    Owned(Vec<crate::Tuple>),
    Shared(Arc<Vec<crate::Tuple>>),
}

impl ExecRows {
    fn as_slice(&self) -> &[crate::Tuple] {
        match self {
            Self::Owned(v) => v.as_slice(),
            Self::Shared(a) => a.as_slice(),
        }
    }
}

impl<S: WireStreamIo> PgConnectionHandler<S> {
    #[allow(clippy::similar_names)]
    /// Handle Parse message (extended protocol) with full implementation
    pub async fn handle_parse_extended(
        &mut self,
        statement_name: String,
        query: String,
        param_types: Vec<i32>,
    ) -> Result<()> {
        self.parse_and_store_extended(statement_name, query, param_types, false)?;
        self.send_message(BackendMessage::ParseComplete).await
    }

    fn try_store_fast_show_statement(
        &mut self,
        statement_name: &str,
        query: &str,
        param_types: &[i32],
        require_uncommented: bool,
    ) -> Result<bool> {
        let trimmed_show = query.trim();
        if require_uncommented && (trimmed_show.starts_with("--") || trimmed_show.starts_with("/*")) {
            return Ok(false);
        }
        if !param_types.is_empty()
            || trimmed_show.contains('$')
            || !super::handler::starts_with_icase(trimmed_show, "SHOW ")
            || Self::is_show_all(trimmed_show)
            || crate::sql::Parser::is_show_branches(trimmed_show)
            || trimmed_show
                .as_bytes()
                .windows(6)
                .any(|w| w.eq_ignore_ascii_case(b"branch"))
            || trimmed_show
                .as_bytes()
                .windows(10)
                .any(|w| w.eq_ignore_ascii_case(b"pg_catalog"))
        {
            return Ok(false);
        }
        #[cfg(feature = "ha-tier1")]
        if crate::sql::Parser::is_cluster_status(trimmed_show) || crate::sql::Parser::is_show_topology(trimmed_show) {
            return Ok(false);
        }
        let param = trimmed_show.get(5..).unwrap_or("").trim().trim_end_matches(';').trim();
        if param.is_empty() {
            return Ok(false);
        }
        let resolved_col = crate::sql::REGISTERED_PARAMETERS
            .iter()
            .copied()
            .find(|&c| c.eq_ignore_ascii_case(param))
            .map(str::to_string)
            .or_else(|| self.resolve_any_show_parameter(param).ok().map(|(col, _)| col));
        let Some(col) = resolved_col else {
            return Ok(false);
        };
        let schema = crate::Schema::new(vec![crate::Column::new(col, crate::DataType::Text)]);
        self.prepared_statements.store_statement(PreparedStatement {
            name: statement_name.to_string(),
            query: query.to_string(),
            normalized_sql: None,
            normalized_params: Vec::new(),
            param_types: Vec::new(),
            result_schema: Some(schema.clone()),
            cached_plan: None,
            cached_plan_epoch: 0,
            cached_plan_layout: crate::storage::LayoutStamp::empty(),
            is_catalog: Some(false),
            result_shape: super::prepared::ResultShapeState {
                described: Some(schema),
                stamp: self.result_schema_stamp(),
                scope: self.session_scope(),
                synthesised: false,
                described_verified: true,
            },
        })?;
        Ok(true)
    }

    pub(super) fn parse_and_store_extended(
        &mut self,
        statement_name: String,
        query: String,
        param_types: Vec<i32>,
        pre_mark_described: bool,
    ) -> Result<()> {
        tracing::debug!("Parse statement '{}': {}", statement_name, query);
        self.attach_prepared_listing();

        let stamp = self.result_schema_stamp();
        let reuse_allowed = statement_name.is_empty()
            && !pre_mark_described
            && !query.as_bytes().contains(&b'?')
            && !self.database.shared_sql_cache_bypassed()
            && !self.database.session_holds_temp_tables(self.session_id)
            && !self.database.session_null_ordering_is_legacy(self.session_id)
            && self.database.session_ddl_journal_len(self.session_id) == 0;
        let scope = if reuse_allowed { self.session_scope() } else { None };
        if reuse_allowed
            && self
                .prepared_statements
                .try_reuse_unnamed_statement(&query, &param_types, stamp, scope.as_deref())
        {
            return Ok(());
        }
        let raw_query_for_cache = reuse_allowed.then(|| query.clone());
        let param_types_for_cache = reuse_allowed.then(|| param_types.clone());

        if self.try_store_fast_show_statement(&statement_name, &query, &param_types, true)? {
            if let (Some(raw_q), Some(pt)) = (raw_query_for_cache.as_deref(), param_types_for_cache.as_deref()) {
                self.prepared_statements
                    .cache_current_unnamed_statement(raw_q, pt, stamp, scope.clone());
            }
            return Ok(());
        }
        self.maybe_attach_notify_mailbox_for_sql(&query);

        // KanttBan #23 (v3.31.1 phase 2.2): rewrite PG's empty
        // `SELECT FROM …` projection shorthand before parsing.
        // See the matching note in `handle_single_query`.
        let query = super::handler::pg_rewrite_empty_projection(&query);
        // v01.1: store the text from its first keyword on, so every
        // first-word classification at Execute (transaction control, SET,
        // row-returning) sees the statement and not a leading comment.
        let query = super::handler::pg_rewrite_table_shorthand(super::handler::pg_skip_leading_comments(&query));

        // A statement that is only comments (or empty) is an empty query:
        // ParseComplete now, NoData at Describe, EmptyQueryResponse at Execute.
        if query.trim().is_empty() {
            self.prepared_statements.store_statement(PreparedStatement {
                name: statement_name,
                query: String::new(),
                normalized_sql: None,
                normalized_params: Vec::new(),
                param_types: Vec::new(),
                result_schema: None,
                cached_plan: None,
                cached_plan_epoch: 0,
                cached_plan_layout: crate::storage::LayoutStamp::empty(),
                is_catalog: Some(false),
                result_shape: Default::default(),
            })?;
            return Ok(());
        }

        {
            let trimmed_semi = query.trim().strip_suffix(';').unwrap_or(query.trim()).trim_end();
            if param_types.is_empty()
                && !trimmed_semi.contains(';')
                && (trimmed_semi.eq_ignore_ascii_case("BEGIN")
                    || trimmed_semi.eq_ignore_ascii_case("COMMIT")
                    || trimmed_semi.eq_ignore_ascii_case("END")
                    || Self::parse_discard_target(&query).is_some())
            {
                self.prepared_statements.store_statement(PreparedStatement {
                    name: statement_name,
                    query,
                    normalized_sql: None,
                    normalized_params: Vec::new(),
                    param_types: Vec::new(),
                    result_schema: None,
                    cached_plan: None,
                    cached_plan_epoch: 0,
                    cached_plan_layout: crate::storage::LayoutStamp::empty(),
                    is_catalog: Some(false),
                    result_shape: Default::default(),
                })?;
                if let (Some(raw_q), Some(pt)) = (raw_query_for_cache.as_deref(), param_types_for_cache.as_deref()) {
                    self.prepared_statements
                        .cache_current_unnamed_statement(raw_q, pt, stamp, scope.clone());
                }
                return Ok(());
            }
        }

        // sprinter 6bc4a4040eb7 (B1): `USE [DATABASE] BRANCH x` has no
        // sqlparser grammar, so the syntax check below would refuse it at Parse
        // and a driver that binds server-side (psycopg3, JDBC, sqlx,
        // node-postgres) could never switch its own connection's branch. It
        // takes no parameters and returns no rows; Execute hands it to
        // `execute_params_for_session`, whose per-statement branch gate binds
        // THIS session. B3 second fix pass: so does `MERGE BRANCH x ABORT`, whose
        // gate abandons the merge; the tables it names are in the server's log on
        // this path, and in the rows the simple protocol sends.
        if (super::handler::starts_with_icase(query.trim_start(), "USE ")
            || super::handler::starts_with_icase(query.trim_start(), "MERGE "))
            && crate::EmbeddedDatabase::is_branch_binding_statement(&query)
        {
            self.prepared_statements.store_statement(PreparedStatement {
                name: statement_name.clone(),
                query: query.clone(),
                normalized_sql: None,
                normalized_params: Vec::new(),
                param_types: Vec::new(),
                result_schema: None,
                cached_plan: None,
                cached_plan_epoch: 0,
                cached_plan_layout: crate::storage::LayoutStamp::empty(),
                is_catalog: Some(false),
                result_shape: Default::default(),
            })?;
            return Ok(());
        }

        if self.try_store_fast_show_statement(&statement_name, &query, &param_types, false)? {
            return Ok(());
        }

        #[cfg(feature = "ha-tier1")]
        if let Some(parsed) = crate::replication::online_ops::statement::parse(&query) {
            let stmt = parsed.map_err(crate::Error::sql_parse)?;
            let schema = super::handler::ha_online::statement_result_schema(&stmt);
            self.prepared_statements.store_statement(PreparedStatement {
                name: statement_name,
                query,
                normalized_sql: None,
                normalized_params: Vec::new(),
                param_types: Vec::new(),
                result_schema: Some(schema.clone()),
                cached_plan: None,
                cached_plan_epoch: 0,
                cached_plan_layout: crate::storage::LayoutStamp::empty(),
                is_catalog: Some(false),
                result_shape: super::prepared::ResultShapeState {
                    described: Some(schema),
                    stamp: self.result_schema_stamp(),
                    scope: self.session_scope(),
                    synthesised: false,
                    described_verified: true,
                },
            })?;
            return Ok(());
        }

        // MERGE INTO: its own parameter and result description.
        if let Some(mut prepared) = self.sql_std_prepared_statement(&statement_name, &query, &param_types)? {
            if pre_mark_described && prepared.result_shape.described.is_none() {
                if let Some(ref schema) = prepared.result_schema {
                    prepared.result_shape.described = Some(schema.clone());
                    prepared.result_shape.described_verified = !prepared.result_shape.synthesised;
                }
            }
            self.prepared_statements.store_statement(prepared)?;
            return Ok(());
        }

        // These executor utilities have custom grammar rather than a sqlparser
        // AST. Validate using the same pure planner as text/params, before the
        // generic syntax gate. Planning is optional at Parse (as for ordinary
        // DDL): absent branches/targets may be created before Execute. Policy,
        // constraints and durable effects belong exclusively to Execute.
        let _session_ctx = self.database.session_statement_context_guard(self.session_id)?;
        if crate::privileges::statement::is_access_statement(&query)
            || crate::EmbeddedDatabase::try_preparse_executor_ddl(&query)?.is_some()
            || crate::sql::Parser::try_parse_alter_column_storage(&query)?.is_some()
            || crate::sql::Parser::is_vacuum_statement(&query)
            || crate::sql::Parser::is_analyze_statement(&query)
            || crate::sql::Parser::is_partition_attach_detach_statement(&query)
            || crate::EmbeddedDatabase::readonly_durable_commit_error(&query).is_some()
            || !matches!(crate::EmbeddedDatabase::parse_result_cache_statement(&query), Ok(None))
            || super::copy::parse_copy(&query).is_some()
        {
            let planned = self
                .database
                .wire_parameterized_plan_for_session(self.session_id, &query)
                .ok();
            let (cached_plan, cached_plan_epoch, cached_plan_layout) = match planned {
                Some((pinned, epoch)) => (Some(pinned.plan), epoch, pinned.layout),
                None => (None, 0, crate::storage::LayoutStamp::empty()),
            };
            let (param_types, result_schema) = if crate::limited_dml::is_limited(&query) {
                let rewritten = crate::sql::sqlite_compat::rewrite_question_placeholders(&query)?;
                let count = Self::prepared_parameter_count(&rewritten)?.max(param_types.len());
                let inferred = if count == 0 {
                    Vec::new()
                } else {
                    self.infer_limited_dml_param_types(&rewritten, count)
                };
                let resolved_params = (0..count)
                    .map(|i| match param_types.get(i).copied() {
                        Some(oid) if oid != 0 => oid,
                        _ => inferred.get(i).copied().unwrap_or(super::param_infer::UNKNOWN_OID),
                    })
                    .collect();
                let schema = super::handler::run_guarded(|| {
                    let _temp_ns = self.temp_namespace_guard();
                    let _engine_scope = crate::sql::sequences::EngineScope::enter(&self.database.storage);
                    let _schema_override = self.database.session_schema_override_guard(self.session_id);
                    self.database.limited_dml_returning_schema(&query)
                })
                .ok()
                .flatten();
                (resolved_params, schema)
            } else {
                // The grammar has no parameter positions. Preserve the client's
                // declared vector, including unused typed parameters, as the normal
                // Parse path does; unresolved OID0 uses its existing safe fallback.
                let resolved_params = param_types
                    .into_iter()
                    .map(|oid| if oid == 0 { super::param_infer::UNKNOWN_OID } else { oid })
                    .collect();
                (resolved_params, None)
            };
            let has_schema = result_schema.is_some();
            self.prepared_statements.store_statement(PreparedStatement {
                name: statement_name,
                query,
                normalized_sql: None,
                normalized_params: Vec::new(),
                param_types,
                result_schema: result_schema.clone(),
                cached_plan,
                cached_plan_epoch,
                cached_plan_layout,
                is_catalog: Some(false),
                result_shape: super::prepared::ResultShapeState {
                    described: pre_mark_described.then_some(result_schema).flatten(),
                    stamp: self.result_schema_stamp(),
                    scope: self.session_scope(),
                    synthesised: false,
                    described_verified: pre_mark_described && has_schema,
                },
            })?;
            return Ok(());
        }

        // Literal-normalized extended-protocol fast path: rewrites top-level WHERE/LIMIT/OFFSET
        // literals in parameterless SELECTs into `$1..$n` so repeated Parse cycles reuse the shared
        // optimized parameterized plan without re-running sqlparser/planner/optimizer.
        if param_types.is_empty()
            && !query.contains('$')
            && !crate::sql::sqlite_compat::has_bare_question_mark(&query)
            && crate::EmbeddedDatabase::query_normalization_enabled()
            && !crate::EmbeddedDatabase::query_is_non_deterministic(&query)
            && !super::catalog::PgCatalog::may_intercept(&query)
            && !self.database.shared_sql_cache_bypassed()
            && !self.database.session_schema_active(self.session_id)
            && !self.database.session_on_branch(self.session_id)
            && !self.database.session_holds_temp_tables(self.session_id)
            && !self.database.session_null_ordering_is_legacy(self.session_id)
            && self.database.session_ddl_journal_len(self.session_id) == 0
        {
            if let Some((nsql, bound_literals)) = crate::sql::normalize::normalize_select_literals(&query) {
                if !bound_literals.is_empty() {
                    if let Ok((pinned, epoch)) = self.database.wire_parameterized_plan(&nsql) {
                        let schema = {
                            let _engine_scope = crate::sql::sequences::EngineScope::enter(&self.database.storage);
                            (*pinned.plan.schema()).clone()
                        };
                        if !schema.columns.is_empty() {
                            self.prepared_statements.store_statement(PreparedStatement {
                                name: statement_name,
                                query,
                                normalized_sql: Some(nsql),
                                normalized_params: bound_literals,
                                param_types: Vec::new(),
                                result_schema: Some(schema.clone()),
                                cached_plan: Some(pinned.plan),
                                cached_plan_epoch: epoch,
                                cached_plan_layout: pinned.layout,
                                is_catalog: Some(false),
                                result_shape: super::prepared::ResultShapeState {
                                    described: pre_mark_described.then_some(schema),
                                    stamp: self.result_schema_stamp(),
                                    scope: self.session_scope(),
                                    synthesised: false,
                                    described_verified: pre_mark_described,
                                },
                            })?;
                            return Ok(());
                        }
                    }
                }
            }
        }

        let leading_byte = query.trim_start().as_bytes().first().copied();
        if param_types.is_empty()
            && !query.contains('$')
            && !crate::sql::sqlite_compat::has_bare_question_mark(&query)
            && matches!(leading_byte, Some(b'S' | b's' | b'W' | b'w' | b'('))
            && !super::catalog::PgCatalog::may_intercept(&query)
            && !crate::sql::Parser::is_show_branches(query.trim())
            && !self.database.session_schema_active(self.session_id)
            && !self.database.session_on_branch(self.session_id)
            && !self.database.session_holds_temp_tables(self.session_id)
            && !self.database.session_null_ordering_is_legacy(self.session_id)
            && self.database.session_ddl_journal_len(self.session_id) == 0
        {
            if let Some((schema, pinned, epoch)) = self.database.try_cached_wire_parameterized_plan(&query) {
                self.prepared_statements.store_statement(PreparedStatement {
                    name: statement_name,
                    query,
                    normalized_sql: None,
                    normalized_params: Vec::new(),
                    param_types: Vec::new(),
                    result_schema: Some(schema.clone()),
                    cached_plan: Some(pinned.plan),
                    cached_plan_epoch: epoch,
                    cached_plan_layout: pinned.layout,
                    is_catalog: Some(false),
                    result_shape: super::prepared::ResultShapeState {
                        described: pre_mark_described.then_some(schema),
                        stamp: self.result_schema_stamp(),
                        scope: self.session_scope(),
                        synthesised: false,
                        described_verified: pre_mark_described,
                    },
                })?;
                return Ok(());
            }
        }

        // Parse and validate query syntax (sharing engine parse cache)
        let (statement, _) = self.database.parse_cached(&query)?;
        let statement = crate::sql::ast_safety::SafeStatement::new(statement);
        crate::sql::ast_safety::validate_set_op_depth(
            &statement,
            crate::sql::ast_safety::MAX_UNBALANCED_SET_OP_DEPTH,
        )?;

        // Parameter types for `Describe(Statement)` → ParameterDescription.
        //
        // sprinter 6ac716be10ea. This used to be `vec![0i32; param_count]`, and
        // OID 0 is the one answer PostgreSQL never gives: it reports what parse
        // analysis RESOLVED, and `42P18` when it cannot. For rust-postgres 0 is
        // not merely vague but FATAL — `Type::from_oid(0)` is `None`, so the
        // driver prepares its own TYPEINFO query to look 0 up, and Nano
        // described THAT query's `$1` as 0 too: unbounded recursion into a
        // client-side stack overflow (see `param_infer`'s module doc).
        //
        // A type the client DID specify is always authoritative and is passed
        // through untouched; a 0 it left for the server — and the all-empty
        // list node-pg/JDBC send — is resolved from the statement, falling back
        // to 705 (`unknown`, a driver builtin) where PostgreSQL itself would
        // decline. Length is never changed: `handle_bind_extended` validates
        // the client's parameter count against it.
        let inferred_param_types = if param_types.is_empty() {
            let rewritten = crate::sql::sqlite_compat::rewrite_question_placeholders(&query)?;
            let param_count = Self::prepared_parameter_count(&rewritten)?;
            self.infer_param_types(&statement, param_count)
        } else if param_types.contains(&0) {
            let resolved = self.infer_param_types(&statement, param_types.len());
            param_types
                .iter()
                .enumerate()
                .map(|(i, declared)| {
                    if *declared == 0 {
                        resolved.get(i).copied().unwrap_or(super::param_infer::UNKNOWN_OID)
                    } else {
                        *declared
                    }
                })
                .collect()
        } else {
            param_types.clone()
        };
        // v05.8: a parameter that is the whole `AS OF TIMESTAMP $n` anchor is
        // a timestamptz (the clause is stripped before sqlparser sees it, so
        // the inference above cannot type it).
        let mut inferred_param_types = inferred_param_types;
        for n in crate::sql::TimeTravelParser::as_of_parameter_indexes(&query) {
            let declared = param_types.get(n - 1).copied().unwrap_or(0);
            if let Some(slot) = inferred_param_types.get_mut(n - 1) {
                if declared == 0 {
                    *slot = 1184;
                }
            }
        }

        // Derive result schema from query plan (gracefully handle failures).
        // If planning fails (e.g., table doesn't exist, unknown function), we
        // still create the prepared statement. For `SELECT` specifically,
        // fall back to a best-effort schema derived straight from the
        // projection list so Describe never sends `NoData` for a query that
        // actually returns rows — SQLAlchemy's psycopg dialect calls
        // `_row_as_tuple_getter` on that metadata and raises
        // NotImplementedError if it's missing.
        // Catalog-first derivation: if this is a SELECT against
        // pg_catalog / information_schema, get the schema from our
        // catalog emulator so Describe returns the right
        // RowDescription. Otherwise fall through to plan-based
        // derivation + the AST-based fallback.
        // R5.W2: this Parse-time probe doubles as the cached
        // is-catalog-query decision, so Execute no longer re-runs the
        // ~31-pattern catalog scan (nor `substitute_parameters`, which only
        // existed to feed it) on every Execute of an engine query. The
        // decision keys off table references (`pg_catalog.` /
        // `information_schema.` / `version()` …), which parameter
        // substitution cannot change — if anything, deciding on the
        // unsubstituted text is safer, since a parameter *value* containing
        // "pg_catalog." can no longer flip an engine query into the
        // catalog dispatcher.
        //
        // sprinter 1703dba8e82d: publish this connection's temp namespace
        // around the SYNCHRONOUS probe, for the reason
        // `PgConnectionHandler::temp_namespace_guard` documents — the
        // interceptor lists tables without entering any engine funnel, so the
        // per-statement scoped state is not installed yet.
        //
        // sprinter ccebc95977f1: the interceptor's text check runs here, on
        // the worker; only a statement it may answer reads the catalog, off
        // the async worker (`runtime_offload`). The planning below stays on
        // the worker: a statement takes its one handoff where it executes.
        let (is_catalog, catalog_schema) = if super::catalog::PgCatalog::may_intercept(&query) {
            crate::runtime_offload::offload_statement(|| {
                let _temp_ns = self.temp_namespace_guard();
                match self.catalog.handle_query(&query) {
                    Ok(Some((schema, _rows))) => (Some(true), Some(schema)),
                    Ok(None) => (Some(false), None),
                    // Probe failed — leave the decision open; Execute keeps the
                    // legacy per-Execute scan for this statement.
                    Err(_) => (None, None),
                }
            })
        } else {
            (Some(false), None)
        };
        // W2.3: for a plain row-returning query, take the Describe schema from
        // the SHARED parameterized plan cache — the very `Arc<LogicalPlan>` the
        // Execute path pins — and seed the prepared statement's `cached_plan`
        // with it. This replaces the throwaway private plan `derive_result_schema`
        // built here AND removes the redundant first-Execute plan build (the plan
        // is now built once, at Parse, and reused). Catalog queries keep the
        // catalog schema; anything the shared planner cannot pre-plan (DML — even
        // with RETURNING — DDL, unknown/catalog-only tables, or any planner bail)
        // falls through to the private `derive_result_schema` + AST-synthesis
        // path, which preserves the exact RETURNING RowDescription / NoData
        // behavior. OID parity is exact: both paths plan the SAME parsed statement
        // through `Planner::with_catalog` and read `LogicalPlan::schema()`, so
        // `datatype_to_oid` sees identical types (numeric → 1700, text → 25,
        // int2/4/8 → 21/23/20, …).
        //
        // Decision 2(h): the stamp is read first, so a schema change racing this
        // derivation leaves a stamp that says "look again".
        let mut result_shape = super::prepared::ResultShapeState {
            described: None,
            stamp: self.result_schema_stamp(),
            scope: self.session_scope(),
            synthesised: false,
            described_verified: false,
        };
        let ast_fallback_schema = Self::synthesise_schema_from_ast(&statement);
        let can_shared = self.can_use_shared_query_schema(&statement);
        let (result_schema, cached_plan, cached_plan_epoch, cached_plan_layout) = if let Some(s) = catalog_schema {
            drop(statement);
            (Some(s), None, 0, crate::storage::LayoutStamp::empty())
        } else if can_shared {
            match self.shared_query_schema(statement.into_inner(), &query)? {
                Some((schema, pinned, epoch)) => (Some(schema), Some(pinned.plan), epoch, pinned.layout),
                None => {
                    result_shape.synthesised = ast_fallback_schema.is_some();
                    (ast_fallback_schema, None, 0, crate::storage::LayoutStamp::empty())
                }
            }
        } else {
            // KNOWN DIVERGENCE, deliberately left here (sprinter 84ac05bd69c4).
            //
            // This swallow also catches the `RETURNING`-list refusals
            // (`ReturningProjection::bind`: 42703 for a column the target table
            // does not have, 42803 / 42P20 for an aggregate or window call in
            // the list). PostgreSQL raises all three during PARSE — its
            // `exec_parse_message` runs full parse analysis
            // (`parse_analyze_varparams` → `transformInsertStmt` /
            // `transformUpdateStmt` / `transformDeleteStmt` →
            // `transformReturningList`, `EXPR_KIND_RETURNING`) — so the client
            // gets an ErrorResponse instead of ParseComplete and never reaches
            // Bind. Nano instead answers ParseComplete + `NoData` (DML
            // synthesises no AST schema) and refuses at EXECUTE.
            //
            // It is still FAIL-CLOSED: every executor family binds the
            // RETURNING list before its first write, so nothing is written and
            // no NULL column is ever invented — the client is simply told one
            // round trip late. `wire_tests::
            // gh23_c3_returning_aggregate_and_window_are_refused_with_zero_rows_written`
            // pins that Execute-time timing for the 42803 / 42P20 siblings, so
            // moving 42703 alone would leave the three inconsistent; the fix is
            // to move ALL THREE together (and rework `gh23_c2_extended`, which
            // asserts "Parse/Bind/Describe must not fail"). Filed separately
            // rather than smuggled in here.
            let schema = match self.derive_result_schema(statement.into_inner()) {
                Ok(schema) => schema,
                Err(e) if Self::is_fatal_parse_plan_error(&e) => return Err(e),
                Err(e) => {
                    tracing::debug!("Schema derivation failed (falling back to AST): {}", e);
                    result_shape.synthesised = true;
                    ast_fallback_schema
                }
            };
            (schema, None, 0, crate::storage::LayoutStamp::empty())
        };

        tracing::debug!(
            "Derived schema for '{}': {} columns, {} parameters",
            statement_name,
            result_schema.as_ref().map_or(0, |s| s.columns.len()),
            inferred_param_types.len()
        );

        // Create prepared statement with cached plan for faster execution
        if pre_mark_described && result_shape.described.is_none() {
            result_shape.described = result_schema.clone();
            result_shape.described_verified = result_schema.is_some() && !result_shape.synthesised;
        }
        let prepared = PreparedStatement {
            name: statement_name.clone(),
            query: query.clone(),
            normalized_sql: None,
            normalized_params: Vec::new(),
            param_types: inferred_param_types,
            result_schema,
            // W2.3: seeded from the shared parameterized plan for SELECTs
            // (None/0 for catalog / DML / DDL / planner-bail fallback, which
            // populate `cached_plan` lazily at first Execute via R5.W2).
            cached_plan,
            cached_plan_epoch,
            cached_plan_layout,
            is_catalog,
            result_shape,
        };

        // Store in prepared statement manager
        self.prepared_statements.store_statement(prepared)?;
        if let (Some(raw_q), Some(pt)) = (raw_query_for_cache.as_deref(), param_types_for_cache.as_deref()) {
            self.prepared_statements
                .cache_current_unnamed_statement(raw_q, pt, self.result_schema_stamp(), scope);
        }

        tracing::debug!("Stored prepared statement '{}'", statement_name);
        Ok(())
    }

    /// Handle Bind message (extended protocol) with full implementation
    pub async fn handle_bind_extended(
        &mut self,
        portal_name: String,
        statement_name: String,
        param_formats: Vec<i16>,
        params: Vec<Option<Vec<u8>>>,
        result_formats: Vec<i16>,
    ) -> Result<()> {
        tracing::debug!("Bind portal '{}' to statement '{}'", portal_name, statement_name);

        // Get prepared statement (borrow without cloning)
        let statement = self
            .prepared_statements
            .get_statement_ref(&statement_name)
            .ok_or_else(|| Error::prepared_statement_missing(&statement_name))?;

        // Validate parameter count
        let expected_param_count = if !statement.normalized_params.is_empty() {
            Some(0)
        } else if !statement.param_types.is_empty() {
            Some(statement.param_types.len())
        } else {
            None
        };
        if let Some(expected) = expected_param_count {
            if !params.is_empty() && params.len() != expected {
                return Err(Error::query_execution(format!(
                    "Parameter count mismatch: expected {}, got {}",
                    expected,
                    params.len()
                )));
            }
        }

        // Create portal
        let portal = Portal {
            name: portal_name.clone(),
            statement_name: statement_name.clone(),
            params,
            param_formats,
            result_formats,
            state: PortalState::Ready,
            shape: super::prepared::PortalShape {
                described: None,
                width_at_bind: statement.result_schema.as_ref().map(|schema| schema.columns.len()),
            },
        };

        // Store portal
        self.prepared_statements.store_portal(portal)?;

        tracing::debug!("Created portal '{}' bound to '{}'", portal_name, statement_name);

        // Send BindComplete
        self.send_message(BackendMessage::BindComplete).await?;
        Ok(())
    }

    /// Handle Execute message (extended protocol) with full implementation
    // SAFETY: param_formats[i] and param_types[i] are guarded by i < len checks.
    #[allow(clippy::indexing_slicing)]
    pub async fn handle_execute_extended(&mut self, portal_name: String, max_rows: i32) -> Result<()> {
        tracing::debug!("Execute portal '{}' (max_rows: {})", portal_name, max_rows);

        if self.take_cancel_flag() {
            let _ = self.prepared_statements.remove_portal(&portal_name);
            return Err(Error::query_cancelled("canceling statement due to user request"));
        }

        // Borrow portal without cloning its parameter buffers on the common Ready path!
        let (is_suspended, stmt_name_opt) = {
            let portal_ref = self
                .prepared_statements
                .get_portal_ref(&portal_name)
                .ok_or_else(|| Error::query_execution(format!("Portal '{}' not found", portal_name)))?;
            if portal_ref.state == PortalState::Complete {
                return Err(Error::query_execution(format!(
                    "Portal '{}' already complete",
                    portal_name
                )));
            }
            let suspended = matches!(
                portal_ref.state,
                PortalState::Suspended {
                    cached_results: Some(_),
                    ..
                }
            );
            let sname = if portal_ref.statement_name.is_empty() {
                None
            } else {
                Some(portal_ref.statement_name.clone())
            };
            (suspended, sname)
        };
        let stmt_name_str = stmt_name_opt.as_deref().unwrap_or("");

        // Get statement handle, precomputed default all-text wire plan, and static SQL flags
        let (statement, mut default_text_wire_plan, mut default_binary_wire_plan, exec_meta) = self
            .prepared_statements
            .get_statement_with_plans_and_meta(stmt_name_str)
            .ok_or_else(|| Error::prepared_statement_missing(stmt_name_str))?;

        if is_suspended {
            let portal = self
                .prepared_statements
                .get_portal(&portal_name)?
                .ok_or_else(|| Error::query_execution(format!("Portal '{}' not found", portal_name)))?;
            if let PortalState::Suspended {
                rows_returned,
                cached_results: Some(remaining),
            } = portal.state
            {
                let (to_send, suspended_again) = if max_rows > 0 && remaining.len() > max_rows as usize {
                    let max = max_rows as usize;
                    let (head, tail) = remaining.split_at(max);
                    self.prepared_statements.update_portal_state(
                        &portal_name,
                        PortalState::Suspended {
                            rows_returned: rows_returned.saturating_add(head.len()),
                            cached_results: Some(tail.to_vec()),
                        },
                    )?;
                    (head.to_vec(), true)
                } else {
                    self.prepared_statements
                        .update_portal_state(&portal_name, PortalState::Complete)?;
                    (remaining, false)
                };
                let owned_plan;
                let plan: &[super::codec::ColumnCodec] = if let Some(cached) = Self::reusable_wire_plan(
                    &statement,
                    &portal.result_formats,
                    default_text_wire_plan.as_deref(),
                    default_binary_wire_plan.as_deref(),
                ) {
                    cached
                } else {
                    owned_plan = super::codec::wire_plan(
                        &Self::execute_result_schema(&statement, &to_send),
                        &portal.result_formats,
                    );
                    &owned_plan
                };
                self.send_data_rows_with_formats(&to_send, plan).await?;
                if suspended_again {
                    self.send_message(BackendMessage::PortalSuspended).await?;
                } else {
                    let tag = if exec_meta.is_explain {
                        "EXPLAIN".to_string()
                    } else {
                        format!("SELECT {}", to_send.len())
                    };
                    self.send_command_complete(&tag).await?;
                }
                return Ok(());
            }
        }

        if exec_meta.is_empty {
            self.prepared_statements
                .update_portal_state(&portal_name, PortalState::Complete)?;
            self.send_message(BackendMessage::EmptyQueryResponse).await?;
            return Ok(());
        }

        if self.reject_guarded_standby_statement(&statement.query, true).await? {
            return Ok(());
        }

        if !exec_meta.is_pure_dml_or_query {
            if let Some(call) = super::handler::parse_pg_promote(&statement.query) {
                let formats = self
                    .prepared_statements
                    .get_portal_ref(&portal_name)
                    .map(|p| p.result_formats.clone())
                    .unwrap_or_default();
                self.prepared_statements
                    .update_portal_state(&portal_name, PortalState::Complete)?;
                return Box::pin(self.answer_pg_promote(call, Some(&formats))).await;
            }
            #[cfg(feature = "ha-tier1")]
            if let Some(parsed) = crate::replication::online_ops::statement::parse(&statement.query) {
                let formats = self
                    .prepared_statements
                    .get_portal_ref(&portal_name)
                    .map(|p| p.result_formats.clone())
                    .unwrap_or_default();
                self.prepared_statements
                    .update_portal_state(&portal_name, PortalState::Complete)?;
                return Box::pin(self.answer_online_ha(parsed, Some(&formats))).await;
            }

            let trimmed_query = statement.query.trim();
            let is_transaction_control = super::handler::classify_transaction_control(trimmed_query)
                .is_some_and(super::handler::TxnControl::is_boundary);
            let is_set_role = Self::parse_set_role_target(trimmed_query).is_some();
            let is_timeout_guc = crate::EmbeddedDatabase::is_timeout_guc_statement(trimmed_query);
            let is_application_name_set = crate::EmbeddedDatabase::is_application_name_statement(trimmed_query)
                && !super::handler::starts_with_icase(trimmed_query, "SHOW");
            let is_session_guc_set = crate::EmbeddedDatabase::is_session_guc_statement(trimmed_query)
                && !super::handler::starts_with_icase(trimmed_query, "SHOW");
            let is_branch_set = (super::handler::starts_with_icase(trimmed_query, "SET ")
                || super::handler::starts_with_icase(trimmed_query, "RESET "))
                && crate::EmbeddedDatabase::is_branch_binding_statement(trimmed_query);
            let is_failed_savepoint_recovery = self.transaction_failed()
                && super::handler::classify_transaction_control(trimmed_query)
                    == Some(super::handler::TxnControl::RollbackToSavepoint);
            let is_deallocate = Self::parse_deallocate_target(trimmed_query).is_some();
            let is_discard = Self::parse_discard_target(trimmed_query).is_some();
            let is_copy = super::copy::parse_copy(trimmed_query).is_some();
            let is_wire_format_guc = super::wire_format::is_wire_format_guc_statement(trimmed_query)
                || trimmed_query
                    .trim_end_matches(';')
                    .trim()
                    .eq_ignore_ascii_case("RESET ALL");
            if is_transaction_control
                || is_deallocate
                || is_discard
                || is_copy
                || is_set_role
                || is_timeout_guc
                || is_application_name_set
                || is_session_guc_set
                || crate::EmbeddedDatabase::readonly_durable_commit_error(trimmed_query).is_some()
                || is_branch_set
                || is_wire_format_guc
                || is_failed_savepoint_recovery
            {
                let previous_suppress_ready = self.suppress_ready_for_query;
                let reported_before = self.statement_error_reported;
                self.suppress_ready_for_query = true;
                self.statement_error_reported = false;
                let result = Box::pin(self.handle_single_query(&statement.query)).await;
                let inline_error = self.statement_error_reported;
                self.statement_error_reported |= reported_before;
                self.suppress_ready_for_query = previous_suppress_ready;
                result?;
                if inline_error {
                    self.awaiting_sync_after_error = true;
                    self.flush().await?;
                    return Ok(());
                }
                if self.prepared_statements.get_portal_ref(&portal_name).is_some() {
                    self.prepared_statements
                        .update_portal_state(&portal_name, PortalState::Complete)?;
                }
                return Ok(());
            }

            if self.transaction_failed() {
                return self.send_extended_failed_transaction_error().await;
            }

            if Self::is_show_all(trimmed_query) {
                let formats = self
                    .prepared_statements
                    .get_portal_ref(&portal_name)
                    .map(|p| p.result_formats.clone())
                    .unwrap_or_default();
                let (schema, rows) = self.show_all_result();
                self.prepared_statements
                    .update_portal_state(&portal_name, PortalState::Complete)?;
                let plan = super::codec::wire_plan(&schema, &formats);
                self.send_data_rows_with_formats(&rows, &plan).await?;
                self.send_command_complete("SHOW").await?;
                return Ok(());
            }
            if super::handler::starts_with_icase(trimmed_query, "SHOW ")
                && !crate::sql::Parser::is_show_branches(trimmed_query)
            {
                let formats = self
                    .prepared_statements
                    .get_portal_ref(&portal_name)
                    .map(|p| p.result_formats.clone())
                    .unwrap_or_default();
                let param = trimmed_query.get(5..).unwrap_or("").trim().trim_end_matches(';').trim();
                let (col, val) = self.resolve_any_show_parameter(param)?;
                self.prepared_statements
                    .update_portal_state(&portal_name, PortalState::Complete)?;
                if formats.iter().all(|&f| f == 0) {
                    self.send_single_text_row_and_complete(&val, "SHOW").await?;
                    return Ok(());
                }
                let schema = statement
                    .result_schema
                    .clone()
                    .unwrap_or_else(|| crate::Schema::new(vec![crate::Column::new(col, crate::DataType::Text)]));
                let rows = vec![crate::Tuple::new(vec![Value::String(val)])];
                let plan = super::codec::wire_plan(&schema, &formats);
                self.send_data_rows_with_formats(&rows, &plan).await?;
                self.send_command_complete("SHOW").await?;
                return Ok(());
            }
        } else if self.transaction_failed() {
            return self.send_extended_failed_transaction_error().await;
        }

        // Extract lightweight portal shape/formats and decode parameters directly from borrowed `&Portal`
        // without cloning `portal.params: Vec<Option<Vec<u8>>>`!
        let (portal_result_formats, portal_shape, param_values) = {
            let portal_ref = self
                .prepared_statements
                .get_portal_ref(&portal_name)
                .ok_or_else(|| Error::query_execution(format!("Portal '{}' not found", portal_name)))?;
            let mut decoded = Vec::with_capacity(portal_ref.params.len());
            for (i, param_data) in portal_ref.params.iter().enumerate() {
                if let Some(data) = param_data {
                    let format = portal_ref.param_formats.get(i).copied().unwrap_or(0);
                    let type_oid = statement.param_types.get(i).copied().unwrap_or(25);
                    decoded.push(decode_parameter(data, format, type_oid)?);
                } else {
                    decoded.push(Value::Null);
                }
            }
            (portal_ref.result_formats.clone(), portal_ref.shape.clone(), decoded)
        };

        // Decision 2(h): before anything runs.
        let statement = self.revalidate_result_shape_from_parts(
            statement,
            &portal_shape,
            portal_result_formats.len(),
            &mut default_text_wire_plan,
            &mut default_binary_wire_plan,
        )?;

        if exec_meta.is_sql_std {
            let portal = self
                .prepared_statements
                .get_portal(&portal_name)?
                .ok_or_else(|| Error::query_execution(format!("Portal '{}' not found", portal_name)))?;
            if Box::pin(self.execute_sql_std_extended(&statement, &portal, &param_values)).await? {
                return Ok(());
            }
        }

        let maybe_catalog = statement.is_catalog != Some(false);

        tracing::debug!("Executing query: {} (params: {})", statement.query, param_values.len());

        let is_row_returning_query = exec_meta.is_row_returning;

        if is_row_returning_query {
            if maybe_catalog {
                let substituted_for_catalog = if param_values.is_empty() {
                    statement.query.clone()
                } else {
                    substitute_parameters(&statement.query, &param_values)?
                };
                let catalog_result = if super::catalog::PgCatalog::may_intercept(&substituted_for_catalog) {
                    crate::runtime_offload::offload_statement(|| {
                        let _temp_ns = self.temp_namespace_guard();
                        self.catalog.handle_query(&substituted_for_catalog)
                    })?
                } else {
                    None
                };
                if let Some(catalog_result) = catalog_result {
                    self.prepared_statements
                        .update_portal_state(&portal_name, PortalState::Complete)?;
                    let owned_plan;
                    let plan: &[super::codec::ColumnCodec] = if let Some(cached) = Self::reusable_wire_plan(
                        &statement,
                        &portal_result_formats,
                        default_text_wire_plan.as_deref(),
                        default_binary_wire_plan.as_deref(),
                    )
                    .filter(|_| {
                        statement.result_schema.as_ref().is_some_and(|s| {
                            s.columns.len() == catalog_result.0.columns.len()
                                && s.columns
                                    .iter()
                                    .zip(&catalog_result.0.columns)
                                    .all(|(a, b)| a.data_type == b.data_type)
                        })
                    }) {
                        cached
                    } else {
                        owned_plan = super::codec::wire_plan(&catalog_result.0, &portal_result_formats);
                        &owned_plan
                    };
                    self.send_data_rows_with_formats(&catalog_result.1, plan).await?;
                    let tag = format!("SELECT {}", catalog_result.1.len());
                    self.send_command_complete(&tag).await?;
                    return Ok(());
                }
            }

            let portal_params_empty = param_values.is_empty();
            let (exec_sql, effective_params): (&str, &[Value]) =
                if portal_params_empty && !statement.normalized_params.is_empty() {
                    (
                        statement.normalized_sql.as_deref().unwrap_or(&statement.query),
                        &statement.normalized_params,
                    )
                } else {
                    (&statement.query, &param_values)
                };
            let can_wire_cache = portal_params_empty && exec_meta.can_wire_cache_shape;
            let fast_select_prechecked =
                exec_meta.is_fast_autocommit_select_sql && std::ptr::eq(exec_sql.as_ptr(), statement.query.as_ptr());
            let results = self.execute_row_returning_cached(
                &statement,
                exec_sql,
                effective_params,
                can_wire_cache,
                fast_select_prechecked,
            )?;

            // Handle max_rows limit
            let results_slice = results.as_slice();
            let mut portal_suspended = false;
            let results_to_send: &[crate::Tuple] = if max_rows > 0 && results_slice.len() > max_rows as usize {
                let max = max_rows as usize;
                // Portal suspended - cache remaining results
                let (to_send, remaining) = results_slice.split_at(max);
                self.prepared_statements.update_portal_state(
                    &portal_name,
                    PortalState::Suspended {
                        rows_returned: max,
                        cached_results: Some(remaining.to_vec()),
                    },
                )?;
                portal_suspended = true;
                to_send
            } else {
                self.prepared_statements
                    .update_portal_state(&portal_name, PortalState::Complete)?;
                results_slice
            };

            let owned_plan;
            let plan: &[super::codec::ColumnCodec] = if let Some(cached) = Self::reusable_wire_plan(
                &statement,
                &portal_result_formats,
                default_text_wire_plan.as_deref(),
                default_binary_wire_plan.as_deref(),
            ) {
                cached
            } else {
                owned_plan = super::codec::wire_plan(
                    &Self::execute_result_schema(&statement, results_to_send),
                    &portal_result_formats,
                );
                &owned_plan
            };
            self.send_data_rows_with_formats(results_to_send, plan).await?;

            if portal_suspended {
                self.send_message(BackendMessage::PortalSuspended).await?;
            } else if exec_meta.is_explain {
                self.send_command_complete("EXPLAIN").await?;
            } else {
                match results_to_send.len() {
                    0 => self.send_command_complete("SELECT 0").await?,
                    1 => self.send_command_complete("SELECT 1").await?,
                    2 => self.send_command_complete("SELECT 2").await?,
                    3 => self.send_command_complete("SELECT 3").await?,
                    5 => self.send_command_complete("SELECT 5").await?,
                    10 => self.send_command_complete("SELECT 10").await?,
                    20 => self.send_command_complete("SELECT 20").await?,
                    n => {
                        let tag = format!("SELECT {n}");
                        self.send_command_complete(&tag).await?;
                    }
                }
            }
        } else {
            if exec_meta.is_dml_returning {
                let (affected, tuples) = super::handler::run_guarded(|| {
                    let expected = portal_shape
                        .described
                        .as_ref()
                        .or(statement.result_shape.described.as_ref())
                        .filter(|_| !statement.result_shape.synthesised)
                        .map(|schema| crate::ExpectedResultShape {
                            schema,
                            generation: statement.result_shape.stamp.1,
                        });
                    self.database.execute_params_returning_for_session_expecting(
                        self.session_id,
                        &statement.query,
                        &param_values,
                        expected,
                    )
                })?;
                self.prepared_statements
                    .update_portal_state(&portal_name, PortalState::Complete)?;
                let plan = super::codec::wire_plan(
                    &Self::execute_result_schema(&statement, &tuples),
                    &portal_result_formats,
                );
                self.send_data_rows_with_formats(&tuples, &plan).await?;
                let tag = match exec_meta.dml_kind {
                    1 => format!("INSERT 0 {}", affected),
                    2 => format!("UPDATE {}", affected),
                    _ => format!("DELETE {}", affected),
                };
                self.send_command_complete(&tag).await?;
                return Ok(());
            }

            let policy = self.database.statement_retry_policy();
            let retriable = policy.is_enabled() && !self.database.session_in_transaction(self.session_id);
            let pinned = super::handler::run_guarded(|| Ok::<_, Error>(self.pinned_plan_for(&statement)))?;
            let db = &self.database;
            let sid = self.session_id;
            let query = &statement.query;
            let params = &param_values;
            let affected = super::handler::run_with_retry(policy, retriable, || match &pinned {
                Some(pinned) => db.execute_params_for_session_with_plan(sid, query, params, pinned),
                None => db.execute_params_for_session(sid, query, params),
            })
            .await?;
            match (exec_meta.dml_kind, affected) {
                (1, 0) => self.send_command_complete("INSERT 0 0").await?,
                (1, 1) => self.send_command_complete("INSERT 0 1").await?,
                (2, 0) => self.send_command_complete("UPDATE 0").await?,
                (2, 1) => self.send_command_complete("UPDATE 1").await?,
                (3, 0) => self.send_command_complete("DELETE 0").await?,
                (3, 1) => self.send_command_complete("DELETE 1").await?,
                (1, n) => {
                    let tag = format!("INSERT 0 {n}");
                    self.send_command_complete(&tag).await?;
                }
                (2, n) => {
                    let tag = format!("UPDATE {n}");
                    self.send_command_complete(&tag).await?;
                }
                (3, n) => {
                    let tag = format!("DELETE {n}");
                    self.send_command_complete(&tag).await?;
                }
                _ => {
                    let tag = self.get_command_tag(&statement.query, affected);
                    self.send_command_complete(&tag).await?;
                }
            }

            // Mark portal complete
            self.prepared_statements
                .update_portal_state(&portal_name, PortalState::Complete)?;
        }

        Ok(())
    }

    pub(super) fn can_fuse_unnamed_bind_execute_sync(&self, statement_name: &str) -> bool {
        if self.transaction_failed() {
            return false;
        }
        let Some((stmt, exec_meta)) = self.prepared_statements.get_stored_meta_and_stmt(statement_name) else {
            return false;
        };
        let allow_txn = exec_meta.fast_txn_kind != 0
            && !self.implicit_transaction
            && !self.session_is_read_only()
            && !crate::standby_posture::in_recovery(Some(self.database.storage.as_ref()))
            && !crate::standby_posture::is_fenced()
            && !self.database.storage.write_gate().is_fenced();
        (exec_meta.is_pure_dml_or_query || exec_meta.is_fast_show_param || allow_txn)
            && !exec_meta.is_sql_std
            && !exec_meta.is_dml_returning
            && !exec_meta.is_explain
            && stmt.is_catalog == Some(false)
    }

    fn run_row_returning_statement(
        &mut self,
        statement: &PreparedStatement,
        exec_sql: &str,
        effective_params: &[Value],
        sql_fast_select_prechecked: bool,
    ) -> Result<Vec<crate::Tuple>> {
        super::handler::run_guarded(|| {
            if self.transaction_status == super::messages::TransactionStatus::InTransaction {
                if let Some(handles) = &self.session_handles {
                    if let Some(res) = self.database.try_pgwire_in_txn_fast_select(
                        self.session_id,
                        handles,
                        exec_sql,
                        effective_params,
                    ) {
                        return res;
                    }
                }
            }
            let autocommit_idle =
                self.transaction_status == super::messages::TransactionStatus::Idle && !self.implicit_transaction;
            let mut resolved_pinned: Option<crate::PinnedPlan> = None;
            if autocommit_idle {
                if let Some(handles) = &self.session_handles {
                    let db = &self.database;
                    let sid = self.session_id;
                    let preps = &mut self.prepared_statements;
                    let mut load_plan = || {
                        let p = Self::resolve_pinned_plan(db, sid, preps, statement);
                        if let Some(ref cp) = p {
                            resolved_pinned = Some(cp.clone());
                        }
                        p
                    };
                    if let Some(res) = db.try_pgwire_autocommit_fast_select_prechecked_with_plan(
                        sid,
                        handles,
                        exec_sql,
                        effective_params,
                        sql_fast_select_prechecked,
                        &mut load_plan,
                    ) {
                        return res;
                    }
                }
            }
            let pinned = match resolved_pinned {
                Some(p) => Some(p),
                None => self.pinned_plan_for(statement),
            };
            match pinned {
                Some(pinned) => self.database.query_params_for_session_with_plan(
                    self.session_id,
                    exec_sql,
                    effective_params,
                    &pinned,
                ),
                None => self
                    .database
                    .query_params_for_session(self.session_id, exec_sql, effective_params),
            }
        })
    }

    fn try_execute_fast_pk_select_into(
        &self,
        exec_sql: &str,
        effective_params: &[Value],
        stmt_id: u64,
        sql_fast_select_prechecked: bool,
        out_vals: &mut Vec<Value>,
    ) -> Result<Option<bool>> {
        let Some(handles) = &self.session_handles else {
            return Ok(None);
        };
        if self.transaction_status == super::messages::TransactionStatus::InTransaction {
            return super::handler::run_guarded(|| {
                match self.database.try_pgwire_in_txn_fast_select_into(
                    self.session_id,
                    handles,
                    exec_sql,
                    effective_params,
                    stmt_id,
                    out_vals,
                ) {
                    Some(res) => res.map(Some),
                    None => Ok(None),
                }
            });
        }
        let autocommit_idle =
            self.transaction_status == super::messages::TransactionStatus::Idle && !self.implicit_transaction;
        if autocommit_idle {
            return super::handler::run_guarded(|| {
                match self.database.try_pgwire_autocommit_fast_select_into(
                    self.session_id,
                    handles,
                    exec_sql,
                    effective_params,
                    stmt_id,
                    sql_fast_select_prechecked,
                    out_vals,
                ) {
                    Some(res) => res.map(Some),
                    None => Ok(None),
                }
            });
        }
        Ok(None)
    }

    fn execute_row_returning_cached(
        &mut self,
        statement: &PreparedStatement,
        exec_sql: &str,
        effective_params: &[Value],
        can_wire_cache: bool,
        sql_fast_select_prechecked: bool,
    ) -> Result<ExecRows> {
        if can_wire_cache {
            if let Some((cached_rows, _)) = super::result_cache::probe_with_local(
                &mut self.local_wire_cache,
                &self.database,
                self.session_id,
                self.transaction_status,
                self.implicit_transaction,
                &statement.query,
            ) {
                Ok(ExecRows::Shared(cached_rows))
            } else {
                let cache_epoch = self.database.result_cache_epoch();
                let fresh = self.run_row_returning_statement(
                    statement,
                    exec_sql,
                    effective_params,
                    sql_fast_select_prechecked,
                )?;
                let fresh_arc = Arc::new(fresh);
                let schema_arc = Arc::new(Self::execute_result_schema(statement, &fresh_arc));
                super::result_cache::store_with_local(
                    &mut self.local_wire_cache,
                    &self.database,
                    self.session_id,
                    self.transaction_status,
                    self.implicit_transaction,
                    &statement.query,
                    Arc::clone(&fresh_arc),
                    &schema_arc,
                    cache_epoch,
                );
                Ok(ExecRows::Shared(fresh_arc))
            }
        } else {
            let fresh =
                self.run_row_returning_statement(statement, exec_sql, effective_params, sql_fast_select_prechecked)?;
            Ok(ExecRows::Owned(fresh))
        }
    }

    fn execute_fused_dml_sync(
        &mut self,
        statement: &PreparedStatement,
        query: &str,
        decoded: &[Value],
        stmt_id: u64,
        in_explicit_txn: bool,
    ) -> Result<u64> {
        if in_explicit_txn {
            if let Some(handles) = &self.session_handles {
                if let Some(res) = self.database.try_pgwire_in_txn_fast_dml_with_stmt_id(
                    self.session_id,
                    handles,
                    query,
                    decoded,
                    None,
                    stmt_id,
                ) {
                    return res;
                }
            }
        }
        let pinned = self.pinned_plan_for(statement);
        if in_explicit_txn {
            if let Some(handles) = &self.session_handles {
                if let Some(res) = self.database.try_pgwire_in_txn_fast_dml_with_stmt_id(
                    self.session_id,
                    handles,
                    query,
                    decoded,
                    pinned.as_ref(),
                    stmt_id,
                ) {
                    return res;
                }
            }
        } else if self.transaction_status == super::messages::TransactionStatus::Idle && !self.implicit_transaction {
            if let Some(handles) = &self.session_handles {
                if let Some(res) = self.database.try_pgwire_autocommit_fast_dml_with_stmt_id(
                    self.session_id,
                    handles,
                    query,
                    decoded,
                    pinned.as_ref(),
                    stmt_id,
                ) {
                    return res;
                }
            }
        }
        match &pinned {
            Some(pinned) => self
                .database
                .execute_params_for_session_with_plan(self.session_id, query, decoded, pinned),
            None => self
                .database
                .execute_params_for_session(self.session_id, query, decoded),
        }
    }

    pub(super) async fn execute_fused_parse_describe_sync(
        &mut self,
        fused: super::handler::FusedParseDescSyncData,
    ) -> Result<()> {
        let super::handler::FusedParseDescSyncData {
            close_stmt,
            statement_name,
            query,
            param_types,
        } = fused;
        let had_close = close_stmt.is_some();
        if let Some(old_name) = close_stmt {
            let _ = self.prepared_statements.remove_statement(&old_name);
        }
        let fast_show_stored = if param_types.is_empty() && !statement_name.is_empty() {
            self.attach_prepared_listing();
            self.try_store_fast_show_statement(&statement_name, &query, &param_types, true)
        } else {
            Ok(false)
        };
        let parse_res = match fast_show_stored {
            Ok(true) => Ok(()),
            Ok(false) => self.parse_and_store_extended(statement_name.clone(), query.clone(), param_types, true),
            Err(e) => Err(e),
        };
        if let Err(e) = parse_res {
            if had_close {
                self.send_message(BackendMessage::CloseComplete).await?;
            }
            return self.send_error_for_query_with_sql(&e, false, Some(&query)).await;
        }
        let (stmt_name, param_types_out, result_schema, text_wire_plan, already_described) = {
            let (statement, default_text_wire_plan) = self
                .prepared_statements
                .get_statement_with_plans(&statement_name)
                .map(|(s, t, _)| (s, t))
                .ok_or_else(|| Error::prepared_statement_missing(&statement_name))?;
            let (statement, text_wire_plan) = if statement.is_catalog == Some(false)
                && !statement.result_shape.synthesised
                && statement.result_shape.described.is_some()
                && statement.result_shape.described == statement.result_schema
            {
                (statement, default_text_wire_plan)
            } else {
                let refreshed = self.refresh_result_schema(statement)?;
                (refreshed, None)
            };
            let already = statement.result_shape.described == statement.result_schema;
            (
                statement.name.clone(),
                statement.param_types.clone(),
                statement.result_schema.clone(),
                text_wire_plan,
                already,
            )
        };
        if !already_described {
            self.prepared_statements
                .set_described(&stmt_name, result_schema.clone())?;
        }
        self.write_buf.clear();
        if had_close {
            self.write_buf.extend_from_slice(b"3\x00\x00\x00\x04");
        }
        self.write_buf.extend_from_slice(b"1\x00\x00\x00\x04");
        if param_types_out.is_empty() {
            self.write_buf.extend_from_slice(b"t\x00\x00\x00\x06\x00\x00");
        } else {
            BackendMessage::ParameterDescription {
                param_types: param_types_out,
            }
            .encode(&mut self.write_buf);
        }
        if let Some(ref schema) = result_schema {
            let owned_plan;
            let plan = if let Some(cached) = text_wire_plan.as_deref() {
                cached.as_slice()
            } else {
                owned_plan = super::codec::wire_plan(schema, &[]);
                &owned_plan
            };
            super::codec::encode_row_description_direct(&mut self.write_buf, schema, plan);
        } else {
            self.write_buf.extend_from_slice(b"n\x00\x00\x00\x04");
        }
        self.encode_pending_notifications_into_write_buf();
        self.encode_changed_shard_parameter_status();
        self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
        self.write_buf.put_i32(5);
        self.write_buf.put_u8(self.transaction_status as u8);
        self.write_buf_and_flush().await
    }

    pub(super) async fn execute_fused_bind_exec_sync(
        &mut self,
        fused: super::handler::FusedBindExecSyncData,
    ) -> Result<()> {
        let super::handler::FusedBindExecSyncData {
            statement,
            default_text_wire_plan,
            default_binary_wire_plan,
            exec_meta,
            decode_error,
            include_portal_describe,
        } = fused;
        if let Some(err) = decode_error {
            self.send_error_for_query_with_sql(&err, true, Some(&statement.query))
                .await?;
            return self.send_ready_for_query().await;
        }
        let result_formats = std::mem::take(&mut self.prepared_statements.fused_result_formats_scratch);
        self.execute_fused_decoded_bind_execute_sync(
            statement,
            default_text_wire_plan,
            default_binary_wire_plan,
            exec_meta,
            result_formats,
            true,
            include_portal_describe,
        )
        .await
    }

    /// Fused `Bind("", stmt, ...) + [Describe('P', "")] + Execute("", 0) + Sync` fast pipeline.
    pub(super) async fn handle_fused_bind_execute_sync(
        &mut self,
        _portal_name: String,
        statement_name: String,
        param_formats: Vec<i16>,
        params: Vec<Option<Vec<u8>>>,
        result_formats: Vec<i16>,
        include_portal_describe: bool,
    ) -> Result<()> {
        let Some((statement, exec_meta)) = self.prepared_statements.get_stored_meta_and_stmt(&statement_name) else {
            self.send_error_for_query_with_sql(&Error::prepared_statement_missing(&statement_name), true, None)
                .await?;
            return self.send_ready_for_query().await;
        };
        let (default_text_wire_plan, default_binary_wire_plan) = if exec_meta.is_row_returning {
            let want_text =
                result_formats.is_empty() || result_formats.len() > 1 || result_formats.first().copied() == Some(0);
            let want_binary = result_formats.len() > 1 || result_formats.first().copied() == Some(1);
            self.prepared_statements
                .get_wire_plans_selective(&statement_name, want_text, want_binary)
        } else {
            (None, None)
        };

        let expected_param_count = if !statement.normalized_params.is_empty() {
            Some(0)
        } else if !statement.param_types.is_empty() {
            Some(statement.param_types.len())
        } else {
            None
        };
        if let Some(expected) = expected_param_count {
            if !params.is_empty() && params.len() != expected {
                let err = Error::query_execution(format!(
                    "Parameter count mismatch: expected {}, got {}",
                    expected,
                    params.len()
                ));
                self.send_error_for_query_with_sql(&err, true, Some(&statement.query))
                    .await?;
                return self.send_ready_for_query().await;
            }
        }

        let mut decoded = std::mem::take(&mut self.prepared_statements.decoded_params_scratch);
        decoded.clear();
        if !params.is_empty() {
            decoded.reserve(params.len());
            for (i, param_data) in params.iter().enumerate() {
                if let Some(data) = param_data {
                    let format = param_formats.get(i).copied().unwrap_or(0);
                    let type_oid = statement.param_types.get(i).copied().unwrap_or(25);
                    match decode_parameter(data, format, type_oid) {
                        Ok(val) => decoded.push(val),
                        Err(e) => {
                            self.prepared_statements.decoded_params_scratch = decoded;
                            self.send_error_for_query_with_sql(&e, true, Some(&statement.query))
                                .await?;
                            return self.send_ready_for_query().await;
                        }
                    }
                } else {
                    decoded.push(Value::Null);
                }
            }
        }
        self.prepared_statements.decoded_params_scratch = decoded;

        self.execute_fused_decoded_bind_execute_sync(
            statement,
            default_text_wire_plan,
            default_binary_wire_plan,
            exec_meta,
            result_formats,
            false,
            include_portal_describe,
        )
        .await
    }

    async fn send_fused_portal_describe_msg(
        &mut self,
        statement: &PreparedStatement,
        result_formats: &[i16],
    ) -> Result<()> {
        if let Some(schema) = &statement.result_schema {
            let fields = super::handler::schema_to_field_descriptions_with_formats(schema, result_formats);
            self.send_message(BackendMessage::RowDescription { fields }).await
        } else {
            self.send_message(BackendMessage::NoData).await
        }
    }

    async fn execute_fused_decoded_bind_execute_sync(
        &mut self,
        statement: Arc<PreparedStatement>,
        mut default_text_wire_plan: Option<Arc<WirePlan>>,
        mut default_binary_wire_plan: Option<Arc<WirePlan>>,
        exec_meta: super::prepared::PreparedExecMeta,
        result_formats: Vec<i16>,
        restore_result_formats: bool,
        include_portal_describe: bool,
    ) -> Result<()> {
        let decoded = std::mem::take(&mut self.prepared_statements.decoded_params_scratch);

        if self.prepared_statements.get_portal_ref("").is_some() {
            let _ = self.prepared_statements.remove_portal("");
        }

        if self.take_cancel_flag() {
            self.prepared_statements.decoded_params_scratch = decoded;
            self.send_message(BackendMessage::BindComplete).await?;
            if include_portal_describe {
                self.send_fused_portal_describe_msg(&statement, &result_formats).await?;
            }
            if restore_result_formats {
                self.prepared_statements.fused_result_formats_scratch = result_formats;
            }
            self.send_error_for_query_with_sql(
                &Error::query_cancelled("canceling statement due to user request"),
                true,
                Some(&statement.query),
            )
            .await?;
            return self.send_ready_for_query().await;
        }

        let portal_shape = super::prepared::PortalShape {
            described: None,
            width_at_bind: statement.result_schema.as_ref().map(|schema| schema.columns.len()),
        };
        let statement = if include_portal_describe {
            match self.refresh_result_schema(statement) {
                Ok(stmt) => stmt,
                Err(e) => {
                    self.prepared_statements.decoded_params_scratch = decoded;
                    if restore_result_formats {
                        self.prepared_statements.fused_result_formats_scratch = result_formats;
                    }
                    self.send_message(BackendMessage::BindComplete).await?;
                    self.send_error_for_query_with_sql(&e, true, None).await?;
                    return self.send_ready_for_query().await;
                }
            }
        } else {
            match self.revalidate_result_shape_from_parts(
                statement,
                &portal_shape,
                result_formats.len(),
                &mut default_text_wire_plan,
                &mut default_binary_wire_plan,
            ) {
                Ok(stmt) => stmt,
                Err(e) => {
                    self.prepared_statements.decoded_params_scratch = decoded;
                    if restore_result_formats {
                        self.prepared_statements.fused_result_formats_scratch = result_formats;
                    }
                    self.send_message(BackendMessage::BindComplete).await?;
                    self.send_error_for_query_with_sql(&e, true, None).await?;
                    return self.send_ready_for_query().await;
                }
            }
        };

        if exec_meta.fast_txn_kind != 0
            && decoded.is_empty()
            && !self.suppress_ready_for_query
            && !self.implicit_transaction
            && !self.session_is_read_only()
            && !crate::session::scoped::statement_notices_pending()
            && crate::audit::sink::active().is_none()
        {
            if exec_meta.fast_txn_kind == 1 && self.transaction_status == super::messages::TransactionStatus::Idle {
                let res = self
                    .rollback_failed_transaction_for_recovery()
                    .and_then(|()| self.begin_fast_session_txn());
                match res {
                    Ok(()) => {
                        self.transaction_status = super::messages::TransactionStatus::InTransaction;
                        self.prepared_statements.decoded_params_scratch = decoded;
                        let has_notices = self.database.has_session_notices(self.session_id);
                        if has_notices {
                            self.send_message(BackendMessage::BindComplete).await?;
                            if include_portal_describe {
                                self.send_message(BackendMessage::NoData).await?;
                            }
                            if restore_result_formats {
                                self.prepared_statements.fused_result_formats_scratch = result_formats;
                            }
                            self.emit_pending_session_notices().await?;
                            return self.send_command_complete_and_ready("BEGIN").await;
                        }
                        if restore_result_formats {
                            self.prepared_statements.fused_result_formats_scratch = result_formats;
                        }
                        self.write_buf.clear();
                        if include_portal_describe {
                            self.write_buf.extend_from_slice(b"2\x00\x00\x00\x04n\x00\x00\x00\x04");
                        } else {
                            self.write_buf.extend_from_slice(b"2\x00\x00\x00\x04");
                        }
                        self.write_buf.put_u8(BackendMessageType::CommandComplete as u8);
                        self.write_buf.put_i32(10);
                        self.write_buf.extend_from_slice(b"BEGIN\0");
                        self.encode_pending_notifications_into_write_buf();
                        self.encode_changed_shard_parameter_status();
                        self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                        self.write_buf.put_i32(5);
                        self.write_buf.put_u8(self.transaction_status as u8);
                        return self.write_buf_and_flush().await;
                    }
                    Err(e) => {
                        self.prepared_statements.decoded_params_scratch = decoded;
                        self.send_message(BackendMessage::BindComplete).await?;
                        if include_portal_describe {
                            self.send_message(BackendMessage::NoData).await?;
                        }
                        if restore_result_formats {
                            self.prepared_statements.fused_result_formats_scratch = result_formats;
                        }
                        self.send_error_for_query_with_sql(&e, true, Some(&statement.query))
                            .await?;
                        return self.send_ready_for_query().await;
                    }
                }
            } else if exec_meta.fast_txn_kind == 2
                && self.transaction_status == super::messages::TransactionStatus::InTransaction
            {
                let sync_wait = crate::storage::replication_wait::sync_wait_active();
                let commit_res = if sync_wait {
                    crate::storage::replication_wait::report_scope(async {
                        let r = self.commit_fast_session_txn().await;
                        if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
                            Err(Error::transaction(unconfirmed))
                        } else {
                            r
                        }
                    })
                    .await
                } else {
                    self.commit_fast_session_txn().await
                };
                match commit_res {
                    Ok(()) => {
                        self.transaction_status = super::messages::TransactionStatus::Idle;
                        self.prepared_statements.decoded_params_scratch = decoded;
                        if restore_result_formats {
                            self.prepared_statements.fused_result_formats_scratch = result_formats;
                        }
                        self.write_buf.clear();
                        if include_portal_describe {
                            self.write_buf.extend_from_slice(b"2\x00\x00\x00\x04n\x00\x00\x00\x04");
                        } else {
                            self.write_buf.extend_from_slice(b"2\x00\x00\x00\x04");
                        }
                        self.write_buf.put_u8(BackendMessageType::CommandComplete as u8);
                        self.write_buf.put_i32(11);
                        self.write_buf.extend_from_slice(b"COMMIT\0");
                        self.encode_pending_notifications_into_write_buf();
                        self.encode_changed_shard_parameter_status();
                        self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                        self.write_buf.put_i32(5);
                        self.write_buf.put_u8(self.transaction_status as u8);
                        return self.write_buf_and_flush().await;
                    }
                    Err(e) => {
                        if !self.database.session_in_transaction(self.session_id) {
                            self.transaction_status = super::messages::TransactionStatus::Idle;
                        }
                        self.prepared_statements.decoded_params_scratch = decoded;
                        self.send_message(BackendMessage::BindComplete).await?;
                        if include_portal_describe {
                            self.send_message(BackendMessage::NoData).await?;
                        }
                        if restore_result_formats {
                            self.prepared_statements.fused_result_formats_scratch = result_formats;
                        }
                        self.send_error_for_query_with_sql(&e, true, Some(&statement.query))
                            .await?;
                        return self.send_ready_for_query().await;
                    }
                }
            }
        }

        if exec_meta.is_fast_show_param
            && decoded.is_empty()
            && !self.suppress_ready_for_query
            && !crate::session::scoped::statement_notices_pending()
        {
            let param = statement
                .query
                .trim()
                .get(5..)
                .unwrap_or("")
                .trim()
                .trim_end_matches(';')
                .trim();
            match self.resolve_any_show_parameter(param) {
                Ok((_col, val)) => {
                    if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
                        self.prepared_statements.decoded_params_scratch = decoded;
                        let err = Error::transaction(unconfirmed);
                        self.send_message(BackendMessage::BindComplete).await?;
                        if include_portal_describe {
                            self.send_fused_portal_describe_msg(&statement, &result_formats).await?;
                        }
                        if restore_result_formats {
                            self.prepared_statements.fused_result_formats_scratch = result_formats;
                        }
                        self.send_error_for_query_with_sql(&err, true, Some(&statement.query))
                            .await?;
                        return self.send_ready_for_query().await;
                    }
                    let val_bytes = val.as_bytes();
                    if let (Ok(val_len), Ok(row_len)) = (
                        i32::try_from(val_bytes.len()),
                        i32::try_from(10usize.saturating_add(val_bytes.len())),
                    ) {
                        self.prepared_statements.decoded_params_scratch = decoded;
                        self.write_buf.clear();
                        self.write_buf.extend_from_slice(b"2\x00\x00\x00\x04");
                        if include_portal_describe {
                            if let Some(ref desc_schema) = statement.result_schema {
                                let owned_plan;
                                let plan: &[super::codec::ColumnCodec] = match Self::reusable_wire_plan(
                                    &statement,
                                    &result_formats,
                                    default_text_wire_plan.as_deref(),
                                    default_binary_wire_plan.as_deref(),
                                ) {
                                    Some(p) => p,
                                    None => {
                                        owned_plan = super::codec::wire_plan(desc_schema, &result_formats);
                                        &owned_plan
                                    }
                                };
                                super::codec::encode_row_description_direct(&mut self.write_buf, desc_schema, plan);
                            } else {
                                self.write_buf.extend_from_slice(b"n\x00\x00\x00\x04");
                            }
                        }
                        if restore_result_formats {
                            self.prepared_statements.fused_result_formats_scratch = result_formats;
                        }
                        self.write_buf.put_u8(b'D');
                        self.write_buf.put_i32(row_len);
                        self.write_buf.put_i16(1);
                        self.write_buf.put_i32(val_len);
                        self.write_buf.extend_from_slice(val_bytes);
                        self.write_buf.put_u8(BackendMessageType::CommandComplete as u8);
                        self.write_buf.put_i32(9);
                        self.write_buf.extend_from_slice(b"SHOW\0");
                        self.encode_pending_notifications_into_write_buf();
                        self.encode_changed_shard_parameter_status();
                        self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                        self.write_buf.put_i32(5);
                        self.write_buf.put_u8(self.transaction_status as u8);
                        return self.write_buf_and_flush().await;
                    }
                }
                Err(e) => {
                    self.prepared_statements.decoded_params_scratch = decoded;
                    self.send_message(BackendMessage::BindComplete).await?;
                    if include_portal_describe {
                        self.send_fused_portal_describe_msg(&statement, &result_formats).await?;
                    }
                    if restore_result_formats {
                        self.prepared_statements.fused_result_formats_scratch = result_formats;
                    }
                    self.send_error_for_query_with_sql(&e, true, Some(&statement.query))
                        .await?;
                    return self.send_ready_for_query().await;
                }
            }
        }

        if exec_meta.is_row_returning {
            enum FusedRowOutcome {
                Rows(ExecRows),
                SingleRowInto(Option<crate::Tuple>),
            }

            let portal_params_empty = decoded.is_empty();
            let (exec_sql, effective_params): (&str, &[Value]) =
                if portal_params_empty && !statement.normalized_params.is_empty() {
                    (
                        statement.normalized_sql.as_deref().unwrap_or(&statement.query),
                        &statement.normalized_params,
                    )
                } else {
                    (&statement.query, &decoded)
                };
            let can_wire_cache = portal_params_empty && exec_meta.can_wire_cache_shape;
            let fast_select_prechecked =
                exec_meta.is_fast_autocommit_select_sql && std::ptr::eq(exec_sql.as_ptr(), statement.query.as_ptr());
            let sync_wait = crate::storage::replication_wait::sync_wait_active();
            let try_zero_alloc_pk = !can_wire_cache
                && !sync_wait
                && !self.suppress_ready_for_query
                && !crate::session::scoped::statement_notices_pending()
                && self.session_wire_format_if_nondefault().is_none()
                && statement.result_schema.is_some()
                && self.session_handles.is_some();

            let mut handled_zero_alloc: Option<Result<FusedRowOutcome>> = None;
            if try_zero_alloc_pk {
                let mut row_vals = std::mem::take(&mut self.prepared_statements.row_values_scratch);
                row_vals.clear();
                match self.try_execute_fast_pk_select_into(
                    exec_sql,
                    effective_params,
                    exec_meta.stmt_id,
                    fast_select_prechecked,
                    &mut row_vals,
                ) {
                    Ok(Some(true)) => {
                        handled_zero_alloc = Some(Ok(FusedRowOutcome::SingleRowInto(Some(crate::Tuple {
                            values: row_vals,
                            row_id: None,
                            branch_id: None,
                        }))));
                    }
                    Ok(Some(false)) => {
                        row_vals.clear();
                        self.prepared_statements.row_values_scratch = row_vals;
                        handled_zero_alloc = Some(Ok(FusedRowOutcome::SingleRowInto(None)));
                    }
                    Ok(None) => {
                        row_vals.clear();
                        self.prepared_statements.row_values_scratch = row_vals;
                    }
                    Err(e) => {
                        row_vals.clear();
                        self.prepared_statements.row_values_scratch = row_vals;
                        handled_zero_alloc = Some(Err(e));
                    }
                }
            }

            let exec_res: Result<FusedRowOutcome> = if let Some(fast_res) = handled_zero_alloc {
                self.prepared_statements.decoded_params_scratch = decoded;
                fast_res
            } else {
                let raw_res = if sync_wait {
                    crate::storage::replication_wait::report_scope(async {
                        self.execute_row_returning_cached(
                            &statement,
                            exec_sql,
                            effective_params,
                            can_wire_cache,
                            fast_select_prechecked,
                        )
                    })
                    .await
                } else {
                    self.execute_row_returning_cached(
                        &statement,
                        exec_sql,
                        effective_params,
                        can_wire_cache,
                        fast_select_prechecked,
                    )
                };
                self.prepared_statements.decoded_params_scratch = decoded;
                let checked = if sync_wait {
                    if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
                        Err(Error::transaction(unconfirmed))
                    } else {
                        raw_res
                    }
                } else {
                    raw_res
                };
                checked.map(FusedRowOutcome::Rows)
            };

            let results = match exec_res {
                Ok(r) => r,
                Err(e) => {
                    self.send_message(BackendMessage::BindComplete).await?;
                    if include_portal_describe {
                        self.send_fused_portal_describe_msg(&statement, &result_formats).await?;
                    }
                    self.send_error_for_query_with_sql(&e, true, Some(&statement.query))
                        .await?;
                    return self.send_ready_for_query().await;
                }
            };

            let rows: &[crate::Tuple] = match &results {
                FusedRowOutcome::Rows(r) => r.as_slice(),
                FusedRowOutcome::SingleRowInto(opt) => opt.as_ref().map_or(&[], std::slice::from_ref),
            };
            const MAX_WIRE_ROW_BYTES: usize = (1usize << 30) - 1;
            let single_write_ok = rows.len() <= 32
                && !self.suppress_ready_for_query
                && !crate::session::scoped::statement_notices_pending()
                && self.session_wire_format_if_nondefault().is_none();

            if single_write_ok
                && !include_portal_describe
                && result_formats.len() <= 1
                && !statement.result_shape.synthesised
            {
                let fmt = result_formats.first().copied().unwrap_or(0);
                if let (Some([col]), [row]) = (statement.result_schema.as_ref().map(|s| s.columns.as_slice()), rows) {
                    if let [val] = row.values.as_slice() {
                        let fast_int_sent = match (fmt, &col.data_type, val) {
                            (1, crate::DataType::Int8, Value::Int8(v)) => {
                                self.write_buf.clear();
                                self.write_buf
                                    .extend_from_slice(b"2\x00\x00\x00\x04D\x00\x00\x00\x12\x00\x01\x00\x00\x00\x08");
                                self.write_buf.extend_from_slice(&v.to_be_bytes());
                                self.write_buf.extend_from_slice(b"C\x00\x00\x00\x0dSELECT 1\0");
                                self.encode_pending_notifications_into_write_buf();
                                self.encode_changed_shard_parameter_status();
                                self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                                self.write_buf.put_i32(5);
                                self.write_buf.put_u8(self.transaction_status as u8);
                                true
                            }
                            (1, crate::DataType::Int4, Value::Int4(v)) => {
                                self.write_buf.clear();
                                self.write_buf
                                    .extend_from_slice(b"2\x00\x00\x00\x04D\x00\x00\x00\x0e\x00\x01\x00\x00\x00\x04");
                                self.write_buf.extend_from_slice(&v.to_be_bytes());
                                self.write_buf.extend_from_slice(b"C\x00\x00\x00\x0dSELECT 1\0");
                                self.encode_pending_notifications_into_write_buf();
                                self.encode_changed_shard_parameter_status();
                                self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                                self.write_buf.put_i32(5);
                                self.write_buf.put_u8(self.transaction_status as u8);
                                true
                            }
                            (0, crate::DataType::Int8 | crate::DataType::Int4, Value::Int8(_) | Value::Int4(_)) => {
                                let mut itoa_buf = itoa::Buffer::new();
                                let digits = match val {
                                    Value::Int8(v) => itoa_buf.format(*v).as_bytes(),
                                    Value::Int4(v32) => itoa_buf.format(*v32).as_bytes(),
                                    _ => b"",
                                };
                                if let (Ok(val_len), Ok(row_len)) =
                                    (i32::try_from(digits.len()), i32::try_from(10usize + digits.len()))
                                {
                                    self.write_buf.clear();
                                    self.write_buf.extend_from_slice(b"2\x00\x00\x00\x04");
                                    self.write_buf.put_u8(b'D');
                                    self.write_buf.put_i32(row_len);
                                    self.write_buf.put_i16(1);
                                    self.write_buf.put_i32(val_len);
                                    self.write_buf.extend_from_slice(digits);
                                    self.write_buf.extend_from_slice(b"C\x00\x00\x00\x0dSELECT 1\0");
                                    self.encode_pending_notifications_into_write_buf();
                                    self.encode_changed_shard_parameter_status();
                                    self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                                    self.write_buf.put_i32(5);
                                    self.write_buf.put_u8(self.transaction_status as u8);
                                    true
                                } else {
                                    false
                                }
                            }
                            _ => false,
                        };
                        if fast_int_sent {
                            if restore_result_formats {
                                self.prepared_statements.fused_result_formats_scratch = result_formats;
                            }
                            if let FusedRowOutcome::SingleRowInto(Some(tup)) = results {
                                let mut rv = tup.values;
                                rv.clear();
                                self.prepared_statements.row_values_scratch = rv;
                            }
                            return self.write_buf_and_flush().await;
                        }
                    }
                }
            }

            let owned_plan;
            let plan: &[super::codec::ColumnCodec] = if let Some(cached) = Self::reusable_wire_plan(
                &statement,
                &result_formats,
                default_text_wire_plan.as_deref(),
                default_binary_wire_plan.as_deref(),
            ) {
                cached
            } else {
                owned_plan = super::codec::wire_plan(&Self::execute_result_schema(&statement, rows), &result_formats);
                &owned_plan
            };
            if restore_result_formats {
                self.prepared_statements.fused_result_formats_scratch = result_formats;
            }

            if single_write_ok {
                let text_only = super::codec::all_text(plan);
                let mut itoa_buf = itoa::Buffer::new();
                let mut ryu_buf = ryu::Buffer::new();
                self.write_buf.clear();
                self.write_buf.extend_from_slice(b"2\x00\x00\x00\x04");
                if include_portal_describe {
                    if let Some(ref desc_schema) = statement.result_schema {
                        super::codec::encode_row_description_direct(&mut self.write_buf, desc_schema, plan);
                    } else {
                        self.write_buf.extend_from_slice(b"n\x00\x00\x00\x04");
                    }
                }
                for row in rows {
                    if row.values.len() != plan.len() {
                        let refused = crate::storage::row_shape::refuse_mismatched_row(row.values.len(), plan.len());
                        self.stream
                            .write_all(&self.write_buf)
                            .await
                            .map_err(|e| Error::network(format!("Failed to send query rows: {e}")))?;
                        self.write_buf.clear();
                        self.send_error_for_query_with_sql(&refused, true, Some(&statement.query))
                            .await?;
                        return self.send_ready_for_query().await;
                    }
                    if super::handler::estimate_raw_tuple_bytes(row) > MAX_WIRE_ROW_BYTES {
                        self.stream
                            .write_all(&self.write_buf)
                            .await
                            .map_err(|e| Error::network(format!("Failed to send query rows: {e}")))?;
                        self.write_buf.clear();
                        let err = Error::sql_state(
                            "54000",
                            "row is too big: exceeds PostgreSQL wire row size limit (1 GiB)",
                        );
                        self.send_error_for_query_with_sql(&err, true, Some(&statement.query))
                            .await?;
                        return self.send_ready_for_query().await;
                    }
                    let row_start = self.write_buf.len();
                    if text_only {
                        self.encode_data_row_direct(row, plan);
                    } else if let Err(err) = super::direct_row_encode::encode_data_row_with_formats_direct(
                        &mut self.write_buf,
                        row,
                        plan,
                        None,
                        &mut itoa_buf,
                        &mut ryu_buf,
                    ) {
                        self.write_buf.truncate(row_start);
                        self.stream
                            .write_all(&self.write_buf)
                            .await
                            .map_err(|e| Error::network(format!("Failed to send query rows: {e}")))?;
                        self.write_buf.clear();
                        self.send_error_for_query_with_sql(&err, true, Some(&statement.query))
                            .await?;
                        return self.send_ready_for_query().await;
                    }
                    let row_bytes = self.write_buf.len().saturating_sub(row_start);
                    if row_bytes > MAX_WIRE_ROW_BYTES {
                        self.write_buf.truncate(row_start);
                        self.stream
                            .write_all(&self.write_buf)
                            .await
                            .map_err(|e| Error::network(format!("Failed to send query rows: {e}")))?;
                        self.write_buf.clear();
                        let err = Error::sql_state(
                            "54000",
                            format!("row is too big ({row_bytes} bytes, maximum {MAX_WIRE_ROW_BYTES})"),
                        );
                        self.send_error_for_query_with_sql(&err, true, Some(&statement.query))
                            .await?;
                        return self.send_ready_for_query().await;
                    }
                }
                let mut count_buf = itoa::Buffer::new();
                let count_str = count_buf.format(rows.len());
                let cmd_len = 4usize
                    .saturating_add(7)
                    .saturating_add(count_str.len())
                    .saturating_add(1);
                if let Ok(cmd_len_i32) = i32::try_from(cmd_len) {
                    self.write_buf.put_u8(BackendMessageType::CommandComplete as u8);
                    self.write_buf.put_i32(cmd_len_i32);
                    self.write_buf.extend_from_slice(b"SELECT ");
                    self.write_buf.extend_from_slice(count_str.as_bytes());
                    self.write_buf.put_u8(0);
                    self.encode_pending_notifications_into_write_buf();
                    self.encode_changed_shard_parameter_status();
                    self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                    self.write_buf.put_i32(5);
                    self.write_buf.put_u8(self.transaction_status as u8);
                    if let FusedRowOutcome::SingleRowInto(Some(tup)) = results {
                        let mut rv = tup.values;
                        rv.clear();
                        self.prepared_statements.row_values_scratch = rv;
                    }
                    return self.write_buf_and_flush().await;
                }
            }

            self.send_message(BackendMessage::BindComplete).await?;
            if include_portal_describe {
                if let Some(ref desc_schema) = statement.result_schema {
                    self.write_buf.clear();
                    super::codec::encode_row_description_direct(&mut self.write_buf, desc_schema, plan);
                    self.stream
                        .write_all(&self.write_buf)
                        .await
                        .map_err(|e| Error::network(format!("Failed to send message: {e}")))?;
                } else {
                    self.send_message(BackendMessage::NoData).await?;
                }
            }
            self.send_data_rows_with_formats(rows, plan).await?;
            let tag = format!("SELECT {}", rows.len());
            if let FusedRowOutcome::SingleRowInto(Some(tup)) = results {
                let mut rv = tup.values;
                rv.clear();
                self.prepared_statements.row_values_scratch = rv;
            }
            self.send_command_complete_and_ready(&tag).await
        } else {
            if restore_result_formats {
                self.prepared_statements.fused_result_formats_scratch = result_formats;
            }
            let in_explicit_txn = self.transaction_status == super::messages::TransactionStatus::InTransaction;
            let sync_wait = crate::storage::replication_wait::sync_wait_active();
            let query = &statement.query;
            let exec_res = if in_explicit_txn && !sync_wait {
                super::handler::run_guarded(|| {
                    self.execute_fused_dml_sync(&statement, query, &decoded, exec_meta.stmt_id, true)
                })
            } else {
                let policy = self.database.statement_retry_policy();
                let session_in_txn = match &self.session_handles {
                    Some(h) => self.database.any_session_txns() && h.2.read().is_some(),
                    None => self.database.session_in_transaction(self.session_id),
                };
                let retriable = policy.is_enabled()
                    && self.transaction_status == super::messages::TransactionStatus::Idle
                    && !session_in_txn;
                let can_async_fast = !in_explicit_txn
                    && self.transaction_status == super::messages::TransactionStatus::Idle
                    && !self.implicit_transaction
                    && !session_in_txn;
                if !sync_wait && !retriable {
                    let async_fast_res = if can_async_fast {
                        match &self.session_handles {
                            Some(handles) => {
                                self.database
                                    .try_pgwire_autocommit_fast_dml_async_with_stmt_id(
                                        self.session_id,
                                        handles,
                                        query,
                                        &decoded,
                                        None,
                                        exec_meta.stmt_id,
                                    )
                                    .await
                            }
                            None => None,
                        }
                    } else {
                        None
                    };
                    match async_fast_res {
                        Some(res) => res,
                        None => super::handler::run_guarded(|| {
                            self.execute_fused_dml_sync(&statement, query, &decoded, exec_meta.stmt_id, in_explicit_txn)
                        }),
                    }
                } else {
                    let run_with_retry_future = async {
                        let async_fast_res = if can_async_fast {
                            if let Some(handles) = &self.session_handles {
                                let mut retries_done: u32 = 0;
                                loop {
                                    let attempt = self
                                        .database
                                        .try_pgwire_autocommit_fast_dml_async_with_stmt_id(
                                            self.session_id,
                                            handles,
                                            query,
                                            &decoded,
                                            None,
                                            exec_meta.stmt_id,
                                        )
                                        .await;
                                    if retriable {
                                        if let Some(Err(ref e)) = attempt {
                                            if let Some(delay) = policy.retry_after(retries_done, e) {
                                                retries_done += 1;
                                                tokio::time::sleep(delay).await;
                                                continue;
                                            }
                                        }
                                    }
                                    break attempt;
                                }
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        match async_fast_res {
                            Some(res) => res,
                            None => {
                                super::handler::run_with_retry(policy, retriable, || {
                                    self.execute_fused_dml_sync(
                                        &statement,
                                        query,
                                        &decoded,
                                        exec_meta.stmt_id,
                                        in_explicit_txn,
                                    )
                                })
                                .await
                            }
                        }
                    };
                    if sync_wait {
                        crate::storage::replication_wait::report_scope(run_with_retry_future).await
                    } else {
                        run_with_retry_future.await
                    }
                }
            };
            self.prepared_statements.decoded_params_scratch = decoded;
            let exec_res = if sync_wait {
                if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
                    Err(Error::transaction(unconfirmed))
                } else {
                    exec_res
                }
            } else {
                exec_res
            };
            let affected = match exec_res {
                Ok(n) => n,
                Err(e) => {
                    self.send_message(BackendMessage::BindComplete).await?;
                    if include_portal_describe {
                        self.send_message(BackendMessage::NoData).await?;
                    }
                    self.send_error_for_query_with_sql(&e, true, Some(&statement.query))
                        .await?;
                    return self.send_ready_for_query().await;
                }
            };

            let owned_tag;
            let tag: &str = match (exec_meta.dml_kind, affected) {
                (1, 0) => "INSERT 0 0",
                (1, 1) => "INSERT 0 1",
                (2, 0) => "UPDATE 0",
                (2, 1) => "UPDATE 1",
                (3, 0) => "DELETE 0",
                (3, 1) => "DELETE 1",
                (1, n) => {
                    owned_tag = format!("INSERT 0 {n}");
                    &owned_tag
                }
                (2, n) => {
                    owned_tag = format!("UPDATE {n}");
                    &owned_tag
                }
                (3, n) => {
                    owned_tag = format!("DELETE {n}");
                    &owned_tag
                }
                _ => {
                    owned_tag = self.get_command_tag(&statement.query, affected);
                    &owned_tag
                }
            };

            if !self.suppress_ready_for_query && !crate::session::scoped::statement_notices_pending() {
                let cmd_len = 4usize.saturating_add(tag.len()).saturating_add(1);
                if let Ok(cmd_len_i32) = i32::try_from(cmd_len) {
                    self.write_buf.clear();
                    if include_portal_describe {
                        self.write_buf.extend_from_slice(b"2\x00\x00\x00\x04n\x00\x00\x00\x04");
                    } else {
                        self.write_buf.extend_from_slice(b"2\x00\x00\x00\x04");
                    }
                    self.write_buf.put_u8(BackendMessageType::CommandComplete as u8);
                    self.write_buf.put_i32(cmd_len_i32);
                    self.write_buf.extend_from_slice(tag.as_bytes());
                    self.write_buf.put_u8(0);
                    self.encode_pending_notifications_into_write_buf();
                    self.encode_changed_shard_parameter_status();
                    self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                    self.write_buf.put_i32(5);
                    self.write_buf.put_u8(self.transaction_status as u8);
                    return self.write_buf_and_flush().await;
                }
            }

            self.send_message(BackendMessage::BindComplete).await?;
            if include_portal_describe {
                self.send_message(BackendMessage::NoData).await?;
            }
            self.send_command_complete_and_ready(tag).await
        }
    }

    /// Plan pinning for prepared statements (R5.W2): reuse the statement's
    /// cached `Arc<LogicalPlan>` while the engine's plan-cache epoch is
    /// unchanged; on first Execute (or after DDL cleared the plan cache)
    /// fetch the plan once and store it back on the statement. The plan is
    /// the unmodified `parameterized_plan_cached` output — no extra
    /// optimizer passes (W3 is out of scope; DML must keep the 3.37.3
    /// index-probe behavior). Returns `None` when planning fails so the
    /// caller falls back to the legacy path, which either surfaces the real
    /// error or handles shapes that don't pre-plan (e.g. code-graph
    /// rewrites, SHOW BRANCHES).
    fn resolve_pinned_plan(
        database: &crate::EmbeddedDatabase,
        session_id: crate::session::SessionId,
        prepared_statements: &mut PreparedStatementManager,
        statement: &PreparedStatement,
    ) -> Option<crate::PinnedPlan> {
        // A pinned plan is built at Parse time against the SHARED (public) plan
        // cache with no per-session `search_path` installed, so under a
        // non-`public` session it would resolve bare names to the wrong schema.
        // Fall back (`None`) to `query_params_for_session` / `execute_params_…`,
        // which re-plan with THIS session's schema installed.
        if database.session_schema_active(session_id) {
            return None;
        }
        // sprinter 6bc4a4040eb7 (phase B3): the same for a session on a
        // branch, whose catalog can define a table differently from main's —
        // the Execute path re-plans with the session's branch installed.
        if database.session_on_branch(session_id) {
            return None;
        }
        // Spec R5.4 (P11): and for a session holding temp tables, whose bare names
        // resolve to its temp schema first. Planned here, with no session
        // installed, `INSERT INTO t` named the permanent `t` (or none at all).
        if database.session_holds_temp_tables(session_id)
            || database.session_null_ordering_is_legacy(session_id)
            || database.session_ddl_journal_len(session_id) > 0
        {
            return None;
        }
        // Spec R5.6: and while the layout epochs it was built under are current; a
        // schema change of one of its tables since (a statement pinned before an
        // `ADD COLUMN` read the new column NULL in every row after it) plans again.
        // The statement entry checks the stamp once more, inside its read set.
        let current_epoch = database.wire_plan_epoch();
        if let Some(plan) = &statement.cached_plan {
            if statement.cached_plan_epoch == current_epoch && statement.cached_plan_layout.is_current() {
                return Some(crate::PinnedPlan {
                    plan: std::sync::Arc::clone(plan),
                    layout: statement.cached_plan_layout.clone(),
                });
            }
        }
        let plan_sql = statement.normalized_sql.as_deref().unwrap_or(&statement.query);
        let (pinned, epoch) = if plan_sql.as_bytes().contains(&b'?') && crate::session_scoped_state_tls().is_none() {
            database
                .wire_parameterized_plan_for_session(session_id, plan_sql)
                .ok()?
        } else {
            database.wire_parameterized_plan(plan_sql).ok()?
        };
        let _ = prepared_statements.set_cached_plan(
            &statement.name,
            std::sync::Arc::clone(&pinned.plan),
            epoch,
            pinned.layout.clone(),
        );
        Some(pinned)
    }

    fn pinned_plan_for(&mut self, statement: &PreparedStatement) -> Option<crate::PinnedPlan> {
        Self::resolve_pinned_plan(
            &self.database,
            self.session_id,
            &mut self.prepared_statements,
            statement,
        )
    }

    /// W2.3: derive the Describe result schema for a plain row-returning query
    /// (SELECT / CTE / set-op) from the SHARED parameterized plan cache,
    /// returning the schema together with the pinned `Arc<LogicalPlan>` and the
    /// plan-cache epoch so Parse can seed `cached_plan`. The Execute path then
    /// reuses that pin via `pinned_plan_for`, so the plan is built once (at
    /// Parse) instead of twice (a throwaway private plan at Parse + a fresh one
    /// at first Execute).
    ///
    /// Returns `None` — deferring to the private `derive_result_schema` path —
    /// for:
    ///   * non-`Query` statements: INSERT / UPDATE / DELETE produce an EMPTY
    ///     `LogicalPlan::schema()` even with a RETURNING clause, so the shared
    ///     path cannot distinguish "returns the RETURNING columns" from "returns
    ///     nothing"; the private path computes the RETURNING schema explicitly
    ///     (and correctly emits `NoData` for plain DML / DDL).
    ///   * planner bail-outs (unknown table, catalog-only relation, unsupported
    ///     shape): `wire_parameterized_plan` returns `Err` → fall back.
    ///   * an empty result schema (defensive; a plain `Query` should not hit it).
    ///
    /// OID parity with the pre-W2.3 path is exact: both build the plan with
    /// `Planner::with_catalog(&catalog)` from the SAME parsed statement and read
    /// `LogicalPlan::schema()`. The only extra input on the shared path,
    /// `with_sql`, feeds AS-OF / column-storage parsing only — never result
    /// column types — so `datatype_to_oid` sees identical `DataType`s.
    fn is_fatal_parse_plan_error(err: &crate::Error) -> bool {
        super::handler::sqlstate_for_error(err) == crate::network::protocol::sqlstate::STATEMENT_TOO_COMPLEX
    }

    fn can_use_shared_query_schema(&self, statement: &sqlparser::ast::Statement) -> bool {
        if !matches!(statement, sqlparser::ast::Statement::Query(_)) {
            return false;
        }
        // Under a non-`public` session, the shared (public) plan would derive
        // the wrong table's columns; defer to the private schema path.
        if self.database.session_schema_active(self.session_id) {
            return false;
        }
        // sprinter 6bc4a4040eb7 (phase B3): likewise on a branch — the private
        // path derives the columns from the session's BRANCH catalog.
        if self.database.session_on_branch(self.session_id) {
            return false;
        }
        // Spec R5.4 (P11): likewise for a session holding temp tables, when
        // session `null_ordering = 'legacy'` diverges from shared cache default,
        // or when the session has uncommitted DDL in its transaction journal.
        if self.database.session_holds_temp_tables(self.session_id)
            || self.database.session_null_ordering_is_legacy(self.session_id)
            || self.database.session_ddl_journal_len(self.session_id) > 0
        {
            return false;
        }
        true
    }

    fn shared_query_schema(
        &self,
        statement: sqlparser::ast::Statement,
        query: &str,
    ) -> Result<Option<(crate::Schema, crate::PinnedPlan, u64)>> {
        if !self.can_use_shared_query_schema(&statement) {
            crate::sql::ast_safety::drop_statement_iterative(statement);
            return Ok(None);
        }
        let (pinned, epoch) = match self.database.wire_parameterized_plan_with_stmt(query, Some(statement)) {
            Ok(res) => res,
            Err(err) if Self::is_fatal_parse_plan_error(&err) => return Err(err),
            Err(_) => return Ok(None),
        };
        let schema = {
            let _engine_scope = crate::sql::sequences::EngineScope::enter(&self.database.storage);
            (*pinned.plan.schema()).clone()
        };
        if schema.columns.is_empty() {
            return Ok(None);
        }
        Ok(Some((schema, pinned, epoch)))
    }

    /// Handle Describe message (extended protocol) with full implementation
    pub async fn handle_describe_extended(
        &mut self,
        target: super::messages::DescribeTarget,
        name: String,
    ) -> Result<()> {
        tracing::debug!("Describe {:?} '{}'", target, name);

        use super::messages::DescribeTarget;

        match target {
            DescribeTarget::Statement => {
                // Describe a prepared statement
                let (stmt_name, param_types, result_schema) = {
                    let statement = self
                        .prepared_statements
                        .get_statement_arc(&name)
                        .ok_or_else(|| Error::prepared_statement_missing(&name))?;
                    let statement = self.refresh_result_schema(statement)?;
                    (
                        statement.name.clone(),
                        statement.param_types.clone(),
                        statement.result_schema.clone(),
                    )
                };

                // Send ParameterDescription
                self.send_message(BackendMessage::ParameterDescription { param_types })
                    .await?;

                // Send RowDescription or NoData based on derived schema, then mark Described
                // after dropping the local `Arc<PreparedStatement>` so `Arc::make_mut` avoids
                // deep-cloning the statement on refcount 2.
                if let Some(schema) = &result_schema {
                    let fields = super::handler::schema_to_field_descriptions(schema);
                    self.send_message(BackendMessage::RowDescription { fields }).await?;
                } else {
                    // Statement doesn't return results (INSERT, UPDATE, DELETE, DDL)
                    self.send_message(BackendMessage::NoData).await?;
                }
                self.prepared_statements.set_described(&stmt_name, result_schema)?;
            }
            DescribeTarget::Portal => {
                // Describe a portal
                let (portal_statement_name, portal_result_formats) = {
                    let portal = self
                        .prepared_statements
                        .get_portal_ref(&name)
                        .ok_or_else(|| Error::query_execution(format!("Portal '{}' not found", name)))?;
                    (portal.statement_name.clone(), portal.result_formats.clone())
                };

                let statement = self
                    .prepared_statements
                    .get_statement_arc(&portal_statement_name)
                    .ok_or_else(|| Error::prepared_statement_missing(&portal_statement_name))?;
                let statement = self.refresh_result_schema(statement)?;

                // Send RowDescription or NoData. It binds this portal; the
                // statement's own description binds the portals not Described.
                self.prepared_statements
                    .set_portal_described(&name, statement.result_schema.clone())?;
                if let Some(schema) = &statement.result_schema {
                    let fields =
                        super::handler::schema_to_field_descriptions_with_formats(schema, &portal_result_formats);
                    self.send_message(BackendMessage::RowDescription { fields }).await?;
                } else {
                    self.send_message(BackendMessage::NoData).await?;
                }
            }
        }

        Ok(())
    }

    /// Handle Close message (close statement or portal)
    pub async fn handle_close(&mut self, target: super::messages::DescribeTarget, name: String) -> Result<()> {
        tracing::debug!("Close {:?} '{}'", target, name);

        use super::messages::DescribeTarget;

        match target {
            DescribeTarget::Statement => {
                self.prepared_statements.remove_statement(&name)?;
            }
            DescribeTarget::Portal => {
                self.prepared_statements.remove_portal(&name)?;
            }
        }

        self.send_message(BackendMessage::CloseComplete).await?;
        Ok(())
    }

    /// What moves when a statement's result shape may have: the plan-cache epoch
    /// (every schema statement clears the plan cache) and the storage engine's
    /// schema generation (every catalog funnel). Two atomic loads.
    pub(super) fn result_schema_stamp(&self) -> (u64, u64) {
        (
            self.database.wire_plan_epoch(),
            self.database.storage.schema_generation(),
        )
    }

    /// The session's name resolution, as far as a result schema depends on it: its
    /// schema, `search_path` and branch. `None` for the default, with no lookup
    /// beyond the two flags every Execute already reads.
    pub(super) fn session_scope(&self) -> Option<String> {
        if let Some(handles) = &self.session_handles {
            if !self
                .database
                .any_session_schema_active
                .load(std::sync::atomic::Ordering::Relaxed)
                && !handles.1.on_branch_of(self.database.storage.instance_id())
                && !handles.1.holds_temp_tables()
            {
                let has_ddl = self.database.any_session_txns()
                    && handles
                        .2
                        .read()
                        .as_ref()
                        .and_then(crate::storage::Transaction::existing_ddl_journal)
                        .is_some_and(|j| !j.is_empty());
                if !has_ddl {
                    return None;
                }
            }
        }
        let schema_active = self.database.session_schema_active(self.session_id);
        let on_branch = self.database.session_on_branch(self.session_id);
        // Spec R5.4 (P11): a temp table can shadow a permanent one of its name.
        let temp = self.database.session_holds_temp_tables(self.session_id);
        let (ddl_journal_len, ddl_journal_rev) = self.database.session_ddl_journal_stamp(self.session_id);
        if !schema_active && !on_branch && !temp && ddl_journal_len == 0 {
            return None;
        }
        let schema = self.database.session_current_schema(self.session_id).unwrap_or(None);
        let path = self.database.session_search_path(self.session_id).unwrap_or_default();
        let branch = if on_branch {
            self.database.session_branch(self.session_id).ok()
        } else {
            None
        };
        Some(format!(
            "{schema:?} {path:?} {branch:?} {temp} ddl:{ddl_journal_len}:{ddl_journal_rev}"
        ))
    }

    /// `statement`'s result schema derived again, by the rule Parse used, when
    /// something may have moved it: `(schema, stamp, scope)`. `None` when nothing
    /// can have, which is the common Execute: the statement returns no rows, the
    /// emulated catalog answers it, or the stamp and the session's scope are the
    /// ones it was derived under. Also `None` when it can no longer be planned:
    /// that has no opinion on a shape, and running the statement reports the real
    /// error.
    fn fresh_result_schema(
        &self,
        statement: &PreparedStatement,
    ) -> Option<(crate::Schema, (u64, u64), Option<String>)> {
        if statement.is_catalog != Some(false) || statement.result_schema.is_none() {
            return None;
        }
        let stamp = self.result_schema_stamp();
        let scope = self.session_scope();
        if statement.result_shape.stamp == stamp && statement.result_shape.scope == scope {
            return None;
        }
        let _session_ctx = self.database.session_statement_context_guard(self.session_id).ok()?;
        if crate::limited_dml::is_limited(&statement.query) {
            let fresh = super::handler::run_guarded(|| {
                let _temp_ns = self.temp_namespace_guard();
                let _engine_scope = crate::sql::sequences::EngineScope::enter(&self.database.storage);
                let _schema_override = self.database.session_schema_override_guard(self.session_id);
                self.database.limited_dml_returning_schema(&statement.query)
            })
            .ok()??;
            return Some((fresh, stamp, scope));
        }
        let parsed = crate::sql::Parser::new().parse_one(&statement.query).ok()?;
        let parsed = crate::sql::ast_safety::SafeStatement::new(parsed);
        crate::sql::ast_safety::validate_set_op_depth(
            &parsed,
            crate::sql::ast_safety::MAX_UNBALANCED_SET_OP_DEPTH,
        )
        .ok()?;
        let fresh = super::handler::run_guarded(|| {
            if self.can_use_shared_query_schema(&parsed) {
                match self.shared_query_schema(parsed.into_inner(), &statement.query)? {
                    Some((schema, _, _)) => Ok(Some(schema)),
                    None => Ok(None),
                }
            } else {
                self.derive_result_schema(parsed.into_inner())
            }
        })
        .ok()??;
        Some((fresh, stamp, scope))
    }

    /// Describe's half of decision 2(h): the row description it is about to send
    /// is the statement's shape now, so a client that Describes again has adopted
    /// the change.
    fn refresh_result_schema(&mut self, mut statement: Arc<PreparedStatement>) -> Result<Arc<PreparedStatement>> {
        if let Some((fresh, stamp, scope)) = self.fresh_result_schema(&statement) {
            self.adopt_result_schema(&mut statement, fresh, stamp, scope)?;
        }
        Ok(statement)
    }

    /// Execute's half of decision 2(h), before anything runs. What binds the
    /// portal is, as in PostgreSQL, the row description a Describe of the portal
    /// sent, else the one a Describe of its statement sent. If the plan no longer
    /// returns those names and types the statement is refused (0A000) with nothing
    /// having happened. That is the point of asking here: a DML with RETURNING
    /// refused after it ran would have committed already. A portal with neither
    /// has nothing to contradict, and its rows go out under the statement's shape
    /// now, unless Bind fixed one result format per column of a width the shape no
    /// longer has (also 0A000; one format code for all, or none, still fits).
    ///
    /// A shape guessed from the statement's text is left as Described: nothing
    /// says the plan contradicts it, and the wire writers check the rows' width.
    fn revalidate_result_shape_from_parts(
        &mut self,
        mut statement: Arc<PreparedStatement>,
        portal_shape: &super::prepared::PortalShape,
        formats_len: usize,
        default_text_wire_plan: &mut Option<Arc<WirePlan>>,
        default_binary_wire_plan: &mut Option<Arc<WirePlan>>,
    ) -> Result<Arc<PreparedStatement>> {
        if statement.is_catalog != Some(false) || statement.result_schema.is_none() {
            return Ok(statement);
        }
        let fresh = self.fresh_result_schema(&statement);
        if fresh.is_none()
            && portal_shape.described.is_none()
            && (statement.result_shape.described.is_none() || statement.result_shape.described_verified)
            && (formats_len <= 1 || portal_shape.width_at_bind != Some(formats_len))
        {
            return Ok(statement);
        }
        let binding = portal_shape
            .described
            .as_ref()
            .or(statement.result_shape.described.as_ref());
        if let Some(described) = binding {
            if statement.result_shape.synthesised {
                return Ok(statement);
            }
            let now = fresh
                .as_ref()
                .map(|(schema, _, _)| schema)
                .or(statement.result_schema.as_ref());
            if let Some(now) = now {
                if !Self::same_result_shape(described, now) {
                    return Err(Error::cached_plan_result_changed(
                        &Self::render_result_shape(described),
                        &Self::render_result_shape(now),
                    ));
                }
            }
        }
        if let Some((fresh, stamp, scope)) = fresh {
            self.adopt_result_schema(&mut statement, fresh, stamp, scope)?;
            if let Some((_, text_plan, binary_plan)) =
                self.prepared_statements.get_statement_with_plans(&statement.name)
            {
                *default_text_wire_plan = text_plan;
                *default_binary_wire_plan = binary_plan;
            }
        }
        if formats_len > 1 && portal_shape.width_at_bind == Some(formats_len) {
            if let Some(now) = &statement.result_schema {
                if now.columns.len() != formats_len {
                    return Err(Error::cached_plan_result_changed(
                        &format!("{formats_len} columns, one result format each, at Bind"),
                        &Self::render_result_shape(now),
                    ));
                }
            }
        }
        Ok(statement)
    }

    /// `fresh` becomes `statement`'s result schema, here and in the stored statement.
    fn adopt_result_schema(
        &mut self,
        statement: &mut Arc<PreparedStatement>,
        fresh: crate::Schema,
        stamp: (u64, u64),
        scope: Option<String>,
    ) -> Result<()> {
        self.prepared_statements
            .set_result_schema(&statement.name, fresh.clone(), stamp, scope.clone())?;
        if let Some(updated) = self.prepared_statements.get_statement_arc(&statement.name) {
            *statement = updated;
        } else {
            let stmt = Arc::make_mut(statement);
            stmt.result_shape.described_verified = stmt
                .result_shape
                .described
                .as_ref()
                .is_some_and(|d| Self::same_result_shape(d, &fresh));
            stmt.result_schema = Some(fresh);
            stmt.result_shape.stamp = stamp;
            stmt.result_shape.scope = scope;
            stmt.result_shape.synthesised = false;
        }
        Ok(())
    }

    fn reusable_wire_plan<'a>(
        statement: &PreparedStatement,
        result_formats: &[i16],
        default_text_wire_plan: Option<&'a WirePlan>,
        default_binary_wire_plan: Option<&'a WirePlan>,
    ) -> Option<&'a [super::codec::ColumnCodec]> {
        if statement.result_shape.synthesised {
            return None;
        }
        let schema = statement.result_schema.as_ref()?;
        let plan = if result_formats.iter().all(|&f| f == 0) {
            default_text_wire_plan?
        } else if (result_formats.len() == 1 || result_formats.len() == schema.columns.len())
            && result_formats.iter().all(|&f| f == 1)
        {
            default_binary_wire_plan?
        } else {
            return None;
        };
        (schema.columns.len() == plan.len()).then_some(plan.as_slice())
    }

    /// The same column names and types, in the same order.
    fn same_result_shape(left: &crate::Schema, right: &crate::Schema) -> bool {
        crate::EmbeddedDatabase::result_shape_matches(left, right)
    }

    fn render_result_shape(schema: &crate::Schema) -> String {
        crate::EmbeddedDatabase::render_result_shape(schema)
    }

    /// The schema Execute encodes rows under: the one Parse derived and
    /// Describe advertised (`statement.result_schema`), else — when no
    /// Describe was possible — the first row's runtime shape, which can only
    /// yield each value's natural text form (never a declared-type form).
    fn execute_result_schema(statement: &PreparedStatement, rows: &[crate::Tuple]) -> crate::Schema {
        statement
            .result_schema
            .clone()
            .or_else(|| rows.first().map(crate::Tuple::schema))
            .unwrap_or_else(|| crate::Schema::new(vec![]))
    }

    /// sprinter 6ac716be10ea: the OID of every `$N` the client left for the
    /// server to type, resolved against the relations this SESSION sees.
    ///
    /// The relation resolver is the planner's own (`resolve_table_ref` under
    /// this session's `current_schema` + `search_path`), so Describe reports
    /// the columns of the SAME relation Execute will read — a bare `t` under
    /// `SET search_path TO s` must not be typed from `public.t`. A name the
    /// catalog does not know is retried against the system-view registry, which
    /// is what lets `pg_catalog.pg_type` resolve at all; that second source
    /// also flags the relation as a CATALOG one, which is what turns its `oid`
    /// column into OID 26 instead of the `int4` it is stored as.
    ///
    /// Never fails: an unresolvable relation (or an unplannable statement)
    /// simply leaves its parameters at 705. Costs nothing for the common
    /// zero-parameter Parse, which returns before touching the catalog.
    pub(super) fn infer_param_types(&self, statement: &sqlparser::ast::Statement, param_count: usize) -> Vec<i32> {
        if param_count == 0 {
            return Vec::new();
        }
        // sprinter 6bc4a4040eb7 (phase B3): type the parameters from the
        // session's branch catalog when it is on a branch.
        let _branch_catalog = self.temp_namespace_guard();
        let _ddl_journal = self.database.session_ddl_journal_bind_guard(self.session_id);
        let _engine_scope = crate::sql::sequences::EngineScope::enter(&self.database.storage);
        let current_schema = self.database.session_current_schema(self.session_id).unwrap_or(None);
        let current_search_path = self.database.session_search_path(self.session_id).unwrap_or_default();
        let catalog = self.database.storage.catalog();
        let planner = crate::sql::planner::Planner::with_catalog(&catalog)
            .with_current_schema(current_schema)
            .with_search_path(current_search_path);
        let lookup = |name: &sqlparser::ast::ObjectName| -> Option<(crate::Schema, bool)> {
            let key = planner.resolve_table_ref(name);
            if let Ok(schema) = catalog.get_table_schema(&key) {
                return Some((schema, false));
            }
            crate::sql::dict::alias::dictionary_schema(&key).map(|schema| (schema, true))
        };
        let oids = super::param_infer::infer_parameter_oids(statement, param_count, &lookup);
        tracing::debug!("Inferred {} parameter type OIDs: {:?}", oids.len(), oids);
        oids
    }

    fn infer_limited_dml_param_types(&self, rewritten_sql: &str, count: usize) -> Vec<i32> {
        if count == 0 {
            return Vec::new();
        }
        let Ok(Some((dml_sql, tail_clauses))) = crate::limited_dml::split_dml_and_tail_for_parse(rewritten_sql) else {
            return Vec::new();
        };
        let parser = crate::sql::Parser::new();
        let Ok(dml_stmt) = parser.parse_one(&dml_sql) else {
            return Vec::new();
        };
        let mut oids = self.infer_param_types(&dml_stmt, count);
        if tail_clauses.is_empty() || !oids.contains(&super::param_infer::UNKNOWN_OID) {
            return oids;
        }
        let from = match &dml_stmt {
            sqlparser::ast::Statement::Update { table, .. } => vec![table.clone()],
            sqlparser::ast::Statement::Delete(del) => match &del.from {
                sqlparser::ast::FromTable::WithFromKeyword(from) | sqlparser::ast::FromTable::WithoutKeyword(from) => {
                    from.clone()
                }
            },
            _ => return oids,
        };
        let tail_query_sql = format!("SELECT * FROM t {tail_clauses}");
        if let Ok(mut tail_stmt) = parser.parse_one(&tail_query_sql) {
            if let sqlparser::ast::Statement::Query(ref mut q) = tail_stmt {
                if let sqlparser::ast::SetExpr::Select(select) = q.body.as_mut() {
                    select.from = from;
                }
            }
            let tail_oids = self.infer_param_types(&tail_stmt, count);
            for (slot, tail_oid) in oids.iter_mut().zip(tail_oids) {
                if *slot == super::param_infer::UNKNOWN_OID && tail_oid != super::param_infer::UNKNOWN_OID {
                    *slot = tail_oid;
                }
            }
        }
        oids
    }

    /// Derive result schema from SQL statement for prepared statements
    ///
    /// This method analyzes the SQL statement and extracts the result schema
    /// that will be returned when the statement is executed. It uses the query
    /// planner to build a logical plan and extract schema information.
    ///
    /// # Returns
    ///
    /// - `Some(Schema)` for queries that return results (SELECT, RETURNING)
    /// - `None` for queries that don't return results (INSERT, UPDATE, DELETE, DDL)
    fn derive_result_schema(&self, statement: sqlparser::ast::Statement) -> Result<Option<crate::Schema>> {
        use sqlparser::ast::Statement;

        // sprinter 6bc4a4040eb7 (phase B3): describe the relation the session
        // will execute against — on a branch, its branch catalog's definition
        // (an ADD COLUMN on the branch widens the RowDescription there only).
        let _branch_catalog = self.temp_namespace_guard();
        let _ddl_journal = self.database.session_ddl_journal_bind_guard(self.session_id);
        let _engine_scope = crate::sql::sequences::EngineScope::enter(&self.database.storage);

        // Resolve bare names against THIS session's `search_path` so Describe
        // reports the schema-scoped relation's columns (and doesn't fail on a
        // relation that exists only in the session's schema, not `public`).
        let current_schema = self.database.session_current_schema(self.session_id).unwrap_or(None);
        // I-SP: the full ordered path so Describe resolves a bare name the same
        // way execution will (walking every search_path entry, not just the first).
        let current_search_path = self.database.session_search_path(self.session_id).unwrap_or_default();

        // Only derive schema for queries that return results
        match statement {
            stmt @ Statement::Query(_) => {
                // SELECT and other queries - derive schema from logical plan
                let catalog = self.database.storage.catalog();
                let planner = crate::sql::planner::Planner::with_catalog(&catalog)
                    .with_current_schema(current_schema)
                    .with_search_path(current_search_path);

                // Convert statement to logical plan
                let logical_plan = planner.statement_to_plan_unchecked(stmt)?;

                // Extract schema from the logical plan
                let schema_arc = logical_plan.schema();
                let schema = (*schema_arc).clone();

                // Only return schema if it has columns
                if schema.columns.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(schema))
                }
            }
            // INSERT, UPDATE, DELETE - check for RETURNING clause
            Statement::Insert(insert) => {
                if insert.returning.is_some() {
                    // Has RETURNING clause - derive schema
                    let catalog = self.database.storage.catalog();
                    let planner = crate::sql::planner::Planner::with_catalog(&catalog)
                        .with_current_schema(current_schema)
                        .with_search_path(current_search_path);
                    let plan = planner.statement_to_plan_unchecked(Statement::Insert(insert))?;
                    if let crate::sql::LogicalPlan::Insert {
                        ref table_name,
                        returning: Some(ref items),
                        ..
                    }
                    | crate::sql::LogicalPlan::InsertSelect {
                        ref table_name,
                        returning: Some(ref items),
                        ..
                    } = plan
                    {
                        let (_, table_schema, _) = self.database.resolve_table_or_view_schema(table_name)?;
                        Ok(Some(crate::EmbeddedDatabase::returning_schema(&table_schema, items)?))
                    } else {
                        Ok(None)
                    }
                } else {
                    crate::sql::ast_safety::drop_statement_iterative(Statement::Insert(insert));
                    Ok(None)
                }
            }
            stmt @ Statement::Update { .. } => {
                let has_returning = matches!(&stmt, Statement::Update { returning: Some(_), .. });
                if has_returning {
                    let catalog = self.database.storage.catalog();
                    let planner = crate::sql::planner::Planner::with_catalog(&catalog)
                        .with_current_schema(current_schema)
                        .with_search_path(current_search_path);
                    let plan = planner.statement_to_plan_unchecked(stmt)?;
                    if let crate::sql::LogicalPlan::Update {
                        ref table_name,
                        returning: Some(ref items),
                        ..
                    } = plan
                    {
                        let (_, table_schema, _) = self.database.resolve_table_or_view_schema(table_name)?;
                        Ok(Some(crate::EmbeddedDatabase::returning_schema(&table_schema, items)?))
                    } else {
                        Ok(None)
                    }
                } else {
                    crate::sql::ast_safety::drop_statement_iterative(stmt);
                    Ok(None)
                }
            }
            Statement::Delete(del) => {
                if del.returning.is_some() {
                    let catalog = self.database.storage.catalog();
                    let planner = crate::sql::planner::Planner::with_catalog(&catalog)
                        .with_current_schema(current_schema)
                        .with_search_path(current_search_path);
                    let plan = planner.statement_to_plan_unchecked(Statement::Delete(del))?;
                    if let crate::sql::LogicalPlan::Delete {
                        ref table_name,
                        returning: Some(ref items),
                        ..
                    } = plan
                    {
                        let (_, table_schema, _) = self.database.resolve_table_or_view_schema(table_name)?;
                        Ok(Some(crate::EmbeddedDatabase::returning_schema(&table_schema, items)?))
                    } else {
                        Ok(None)
                    }
                } else {
                    crate::sql::ast_safety::drop_statement_iterative(Statement::Delete(del));
                    Ok(None)
                }
            }
            stmt @ Statement::Explain { .. } => {
                crate::sql::ast_safety::drop_statement_iterative(stmt);
                Ok(Some(crate::Schema::new(vec![crate::Column::new(
                    "QUERY PLAN",
                    crate::DataType::Text,
                )])))
            }
            Statement::ShowVariable { variable } => {
                let name = variable
                    .iter()
                    .map(|ident| ident.value.to_ascii_lowercase())
                    .collect::<Vec<_>>()
                    .join(" ");
                let dotted = variable
                    .iter()
                    .map(|ident| ident.value.to_ascii_lowercase())
                    .collect::<Vec<_>>()
                    .join(".");
                if name == "all" {
                    return Ok(Some(Self::show_all_schema()));
                }
                if name == "branches" {
                    let catalog = self.database.storage.catalog();
                    let planner = crate::sql::planner::Planner::with_catalog(&catalog);
                    if let Ok(plan) = planner.statement_to_plan(Statement::ShowVariable { variable }) {
                        let s = (*plan.schema()).clone();
                        if !s.columns.is_empty() {
                            return Ok(Some(s));
                        }
                    }
                }
                match self
                    .resolve_any_show_parameter(&name)
                    .or_else(|_| self.resolve_any_show_parameter(&dotted))
                {
                    Ok((col, _)) => Ok(Some(crate::Schema::new(vec![crate::Column::new(
                        col,
                        crate::DataType::Text,
                    )]))),
                    Err(_) => Ok(None),
                }
            }
            // DDL statements (CREATE, DROP, ALTER) don't return results
            stmt @ (Statement::CreateTable(_)
            | Statement::Drop { .. }
            | Statement::CreateIndex(_)
            | Statement::AlterTable { .. }
            | Statement::Truncate { .. }) => {
                crate::sql::ast_safety::drop_statement_iterative(stmt);
                Ok(None)
            }
            // For any other statement types, assume no result schema
            other => {
                crate::sql::ast_safety::drop_statement_iterative(other);
                Ok(None)
            }
        }
    }

    /// Best-effort schema extraction straight from the `Statement::Query`
    /// projection list, used as a fallback when full planner-based schema
    /// derivation fails. Returns `None` for non-queries or when no
    /// projection names can be extracted.
    ///
    /// All columns are typed as `Text` because we don't know the real
    /// types without planning; psycopg accepts that and will coerce on
    /// the client side. The goal is purely to keep `Describe` from
    /// degrading to `NoData` for a SELECT, which breaks SQLAlchemy's
    /// `_row_as_tuple_getter`.
    fn synthesise_schema_from_ast(statement: &sqlparser::ast::Statement) -> Option<crate::Schema> {
        use sqlparser::ast::{SelectItem, SetExpr, Statement};

        let query = if let Statement::Query(q) = statement {
            q
        } else {
            return None;
        };
        let select = if let SetExpr::Select(s) = &*query.body {
            s
        } else {
            return None;
        };

        let columns: Vec<crate::Column> = select
            .projection
            .iter()
            .enumerate()
            .map(|(i, item)| {
                let name = match item {
                    SelectItem::UnnamedExpr(expr) => {
                        Self::expr_column_label(expr).unwrap_or_else(|| format!("column{}", i + 1))
                    }
                    SelectItem::ExprWithAlias { alias, .. } => alias.value.clone(),
                    SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                        format!("column{}", i + 1)
                    }
                };
                crate::Column::new(name, crate::DataType::Text)
            })
            .collect();

        if columns.is_empty() {
            None
        } else {
            Some(crate::Schema::new(columns))
        }
    }

    /// Pick a reasonable label for an unaliased SELECT expression — column
    /// name for `Expr::Identifier`, rightmost part of a compound
    /// identifier, function name for a call, or None otherwise.
    fn expr_column_label(expr: &sqlparser::ast::Expr) -> Option<String> {
        use sqlparser::ast::Expr;
        match expr {
            Expr::Identifier(ident) => Some(ident.value.clone()),
            Expr::CompoundIdentifier(parts) => parts.last().map(|p| p.value.clone()),
            Expr::Function(f) => f.name.to_string().split('.').last().map(|s| s.to_string()),
            _ => None,
        }
    }

    /// [`Self::count_parameters`] for a statement a client prepares. Bind counts
    /// its values in 16 bits, so a statement that names a later parameter can
    /// never run, and the number is only text of the client: it must not size
    /// the list of types.
    pub(super) fn prepared_parameter_count(query: &str) -> Result<usize> {
        let count = Self::count_parameters(query);
        if count > usize::from(u16::MAX) {
            return Err(Error::sql_state(
                "42P18",
                format!("could not determine data type of parameter ${count}"),
            ));
        }
        Ok(count)
    }

    /// Count the number of $N placeholders in a SQL query
    /// Returns the highest parameter number found (e.g., "$7" means 7 parameters)
    ///
    /// GH#57: a placeholder is only recognised in SQL text proper. `$n` inside
    /// a `'…'` / `E'…'` string, a `"…"` identifier, a `$tag$…$tag$` body or a
    /// comment is data, and `$` inside an identifier (`a$1b`) is part of it —
    /// counting those made Describe report parameters that do not exist.
    // Safety: every `b[..]` read below is guarded by the surrounding
    // `i < b.len()` loop condition (or a `.get()` for look-ahead).
    #[allow(clippy::indexing_slicing)]
    pub(super) fn count_parameters(query: &str) -> usize {
        let b = query.as_bytes();
        let is_ident = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80;
        let mut max_param = 0usize;
        let mut i = 0usize;
        while i < b.len() {
            match b[i] {
                b'\'' => {
                    // E'…' honours backslash escapes; a plain string only doubles quotes.
                    let escape = i > 0 && matches!(b[i - 1], b'e' | b'E') && (i < 2 || !is_ident(b[i - 2]));
                    i += 1;
                    while i < b.len() {
                        if escape && b[i] == b'\\' {
                            i += 2;
                        } else if b[i] == b'\'' {
                            if b.get(i + 1) == Some(&b'\'') {
                                i += 2;
                            } else {
                                break;
                            }
                        } else {
                            i += 1;
                        }
                    }
                    i += 1;
                }
                b'"' => {
                    i += 1;
                    while i < b.len() {
                        if b[i] == b'"' {
                            if b.get(i + 1) == Some(&b'"') {
                                i += 2;
                                continue;
                            }
                            break;
                        }
                        i += 1;
                    }
                    i += 1;
                }
                b'-' if b.get(i + 1) == Some(&b'-') => {
                    while i < b.len() && b[i] != b'\n' {
                        i += 1;
                    }
                }
                b'/' if b.get(i + 1) == Some(&b'*') => {
                    let mut depth = 1;
                    i += 2;
                    while i < b.len() && depth > 0 {
                        if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                            depth += 1;
                            i += 2;
                        } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                            depth -= 1;
                            i += 2;
                        } else {
                            i += 1;
                        }
                    }
                }
                b'$' if i > 0 && is_ident(b[i - 1]) => i += 1,
                b'$' => {
                    let start = i + 1;
                    let mut k = start;
                    while k < b.len() && b[k].is_ascii_digit() {
                        k += 1;
                    }
                    if k > start {
                        if let Ok(n) = query[start..k].parse::<usize>() {
                            max_param = max_param.max(n);
                        }
                        i = k;
                    } else {
                        // `$tag$ … $tag$` (tag may be empty): skip to the closing tag.
                        let mut t = start;
                        while t < b.len() && (b[t].is_ascii_alphabetic() || b[t] == b'_' || b[t] >= 0x80) {
                            t += 1;
                        }
                        if b.get(t) == Some(&b'$') {
                            let tag = &query[i..=t];
                            match query[t + 1..].find(tag) {
                                Some(off) => i = t + 1 + off + tag.len(),
                                None => i = b.len(),
                            }
                        } else {
                            i += 1;
                        }
                    }
                }
                _ => i += 1,
            }
        }
        max_param
    }
}

#[cfg(test)]
mod count_parameters_tests {
    use super::PgConnectionHandler;
    use tokio::io::DuplexStream;

    fn n(sql: &str) -> usize {
        PgConnectionHandler::<DuplexStream>::count_parameters(sql)
    }

    /// GH#57: `$n` is a placeholder only in SQL text, never in data.
    #[test]
    fn placeholders_inside_literals_identifiers_and_comments_are_not_counted() {
        assert_eq!(n("SELECT 'plain' AS v"), 0);
        assert_eq!(n("SELECT 'cost $5' AS v"), 0);
        assert_eq!(n("SELECT 'a$1b$2' AS v"), 0);
        assert_eq!(n("SELECT $$ $1 $$ AS v"), 0);
        assert_eq!(n("SELECT $tag$ $3 $tag$ AS v"), 0);
        assert_eq!(n("SELECT 'it''s $9'"), 0);
        assert_eq!(n(r"SELECT E'it\'s $9'"), 0);
        assert_eq!(n("SELECT \"c$4\" FROM t"), 0);
        assert_eq!(n("SELECT 1 -- $7\n"), 0);
        assert_eq!(n("SELECT /* $8 /* $8 */ $8 */ 1"), 0);
        assert_eq!(n("SELECT a$1 FROM t"), 0);
        assert_eq!(n("INSERT INTO u VALUES ('$argon2id$v=19$m=65536', $1)"), 1);
    }

    /// Bind carries at most 65,535 values: a later parameter is refused when the
    /// statement is prepared, before its number sizes anything.
    #[test]
    fn a_parameter_that_no_bind_can_carry_is_refused() {
        let prepared = |sql: &str| PgConnectionHandler::<DuplexStream>::prepared_parameter_count(sql);
        assert_eq!(prepared("SELECT $1, $65535").ok(), Some(65_535));
        for sql in ["SELECT $65536", "SELECT $100000000000", "SELECT $18446744073709551615"] {
            assert!(
                matches!(prepared(sql), Err(crate::Error::Raised { sqlstate, .. }) if sqlstate == "42P18"),
                "{sql}"
            );
        }
    }

    #[test]
    fn real_placeholders_are_still_counted() {
        assert_eq!(n("SELECT $1, $2"), 2);
        assert_eq!(n("SELECT $3 + $1"), 3);
        assert_eq!(n("SELECT 'x' || $2::text WHERE a = $1"), 2);
        assert_eq!(n("SELECT $1::int[]"), 1);
    }
}
