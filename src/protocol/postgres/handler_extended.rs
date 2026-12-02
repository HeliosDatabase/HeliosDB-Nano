//! Extended query protocol handler additions
//!
//! This module extends the PgConnectionHandler with full extended query protocol support.

use super::handler::PgConnectionHandler;
use super::messages::BackendMessage;
use super::prepared::{decode_parameter, substitute_parameters, Portal, PortalState, PreparedStatement, WirePlan};
use crate::{Error, Result, Value};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};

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

impl<S: AsyncRead + AsyncWrite + Unpin> PgConnectionHandler<S> {
    #[allow(clippy::similar_names)]
    /// Handle Parse message (extended protocol) with full implementation
    pub async fn handle_parse_extended(
        &mut self,
        statement_name: String,
        query: String,
        param_types: Vec<i32>,
    ) -> Result<()> {
        tracing::debug!("Parse statement '{}': {}", statement_name, query);
        self.attach_prepared_listing();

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
                param_types: Vec::new(),
                result_schema: None,
                cached_plan: None,
                cached_plan_epoch: 0,
                cached_plan_layout: crate::storage::LayoutStamp::empty(),
                is_catalog: Some(false),
                result_shape: Default::default(),
            })?;
            self.send_message(BackendMessage::ParseComplete).await?;
            return Ok(());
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
                param_types: Vec::new(),
                result_schema: None,
                cached_plan: None,
                cached_plan_epoch: 0,
                cached_plan_layout: crate::storage::LayoutStamp::empty(),
                is_catalog: Some(false),
                result_shape: Default::default(),
            })?;
            self.send_message(BackendMessage::ParseComplete).await?;
            return Ok(());
        }

        #[cfg(feature = "ha-tier1")]
        if let Some(parsed) = crate::replication::online_ops::statement::parse(&query) {
            let stmt = parsed.map_err(crate::Error::sql_parse)?;
            let schema = super::handler::ha_online::statement_result_schema(&stmt);
            self.prepared_statements.store_statement(PreparedStatement {
                name: statement_name,
                query,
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
                },
            })?;
            self.send_message(BackendMessage::ParseComplete).await?;
            return Ok(());
        }

        // MERGE INTO: its own parameter and result description.
        if let Some(prepared) = self.sql_std_prepared_statement(&statement_name, &query, &param_types)? {
            self.prepared_statements.store_statement(prepared)?;
            self.send_message(BackendMessage::ParseComplete).await?;
            return Ok(());
        }

        // These executor utilities have custom grammar rather than a sqlparser
        // AST. Validate using the same pure planner as text/params, before the
        // generic syntax gate. Planning is optional at Parse (as for ordinary
        // DDL): absent branches/targets may be created before Execute. Policy,
        // constraints and durable effects belong exclusively to Execute.
        if crate::privileges::statement::is_access_statement(&query)
            || crate::EmbeddedDatabase::try_preparse_executor_ddl(&query)?.is_some()
            || crate::sql::Parser::try_parse_alter_column_storage(&query)?.is_some()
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
            // The grammar has no parameter positions. Preserve the client's
            // declared vector, including unused typed parameters, as the normal
            // Parse path does; unresolved OID0 uses its existing safe fallback.
            let param_types = param_types
                .into_iter()
                .map(|oid| if oid == 0 { super::param_infer::UNKNOWN_OID } else { oid })
                .collect();
            self.prepared_statements.store_statement(PreparedStatement {
                name: statement_name,
                query,
                param_types,
                result_schema: None,
                cached_plan,
                cached_plan_epoch,
                cached_plan_layout,
                is_catalog: Some(false),
                result_shape: super::prepared::ResultShapeState {
                    described: None,
                    stamp: self.result_schema_stamp(),
                    scope: self.session_scope(),
                    synthesised: false,
                },
            })?;
            self.send_message(BackendMessage::ParseComplete).await?;
            return Ok(());
        }

        // Parse and validate query syntax
        let parser = crate::sql::Parser::new();
        let statement = parser.parse_one(&query)?;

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
            let param_count = Self::count_parameters(&query);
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
        };
        let (result_schema, cached_plan, cached_plan_epoch, cached_plan_layout) = if let Some(s) = catalog_schema {
            (Some(s), None, 0, crate::storage::LayoutStamp::empty())
        } else if let Some((schema, pinned, epoch)) = self.shared_query_schema(&statement, &query) {
            (Some(schema), Some(pinned.plan), epoch, pinned.layout)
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
            let schema = match self.derive_result_schema(&statement) {
                Ok(schema) => schema,
                Err(e) => {
                    tracing::debug!("Schema derivation failed (falling back to AST): {}", e);
                    result_shape.synthesised = true;
                    Self::synthesise_schema_from_ast(&statement)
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
        let prepared = PreparedStatement {
            name: statement_name.clone(),
            query: query.clone(),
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

        tracing::debug!("Stored prepared statement '{}'", statement_name);

        // Send ParseComplete
        self.send_message(BackendMessage::ParseComplete).await?;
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
        if !params.is_empty() && !statement.param_types.is_empty() && params.len() != statement.param_types.len() {
            return Err(Error::query_execution(format!(
                "Parameter count mismatch: expected {}, got {}",
                statement.param_types.len(),
                params.len()
            )));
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

        // Get portal
        let portal = self
            .prepared_statements
            .get_portal(&portal_name)?
            .ok_or_else(|| Error::query_execution(format!("Portal '{}' not found", portal_name)))?;

        // Check portal state
        if portal.state == PortalState::Complete {
            return Err(Error::query_execution(format!(
                "Portal '{}' already complete",
                portal_name
            )));
        }

        // Get statement handle and precomputed default all-text wire plan
        let (statement, mut default_text_wire_plan) = self
            .prepared_statements
            .get_statement_with_plan(&portal.statement_name)
            .ok_or_else(|| Error::prepared_statement_missing(&portal.statement_name))?;

        if let PortalState::Suspended {
            rows_returned,
            cached_results: Some(remaining),
        } = portal.state.clone()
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
            let plan: &[super::codec::ColumnCodec] = if let Some(cached) =
                Self::reusable_text_wire_plan(&statement, &portal.result_formats, default_text_wire_plan.as_deref())
            {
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
                let tag = if super::handler::is_plain_explain(&statement.query) {
                    "EXPLAIN".to_string()
                } else {
                    format!("SELECT {}", to_send.len())
                };
                self.send_command_complete(&tag).await?;
            }
            return Ok(());
        }

        if statement.query.trim().is_empty() {
            self.prepared_statements
                .update_portal_state(&portal_name, PortalState::Complete)?;
            self.send_message(BackendMessage::EmptyQueryResponse).await?;
            return Ok(());
        }

        if self.reject_guarded_standby_statement(&statement.query, true).await? {
            return Ok(());
        }

        // Spec P5.2 §2: `SELECT pg_promote(…)` is answered by this session —
        // DataRow + CommandComplete under the portal's wire plan (Describe
        // sent the RowDescription Parse derived: one `boolean`), never the
        // evaluator. The portal completes first: a promotion that started
        // ends this session after the answer.
        if let Some(call) = super::handler::parse_pg_promote(&statement.query) {
            self.prepared_statements
                .update_portal_state(&portal_name, PortalState::Complete)?;
            let formats = portal.result_formats.clone();
            return self.answer_pg_promote(call, Some(&formats)).await;
        }
        #[cfg(feature = "ha-tier1")]
        if let Some(parsed) = crate::replication::online_ops::statement::parse(&statement.query) {
            self.prepared_statements
                .update_portal_state(&portal_name, PortalState::Complete)?;
            let formats = portal.result_formats.clone();
            return self.answer_online_ha(parsed, Some(&formats)).await;
        }

        // Transaction-control statements need the connection-level state
        // machine from the simple-query path. Letting extended Execute send
        // BEGIN/COMMIT/ROLLBACK straight to the engine leaves the handler's
        // TransactionStatus out of sync with the embedded transaction.
        //
        // ONE classifier, shared with the simple-query arms and the engine's
        // session entry points (`super::handler::classify_transaction_control`).
        // `ROLLBACK TO [SAVEPOINT] n` is deliberately NOT intercepted — it is a
        // partial rollback owned by the executor's savepoint stack, and routing
        // it here would turn it into a full rollback.
        //
        // sprinter afed6c8e8d1d: the whole savepoint family (`SAVEPOINT`,
        // `RELEASE`, `ROLLBACK TO`) therefore executes as an ORDINARY statement
        // below, through `execute_params_for_session`, which resolves it against
        // THIS session's transaction and tags it `SAVEPOINT` / `RELEASE` /
        // `ROLLBACK` via `get_command_tag`. That used to error
        // ("transaction control statements must go through the session API") for
        // every driver that binds server-side; the fix is in the engine, not a
        // second interception here, because a savepoint is not a boundary and
        // this handler's `transaction_status` must not change across one.
        let trimmed_query = statement.query.trim();
        let is_transaction_control = super::handler::classify_transaction_control(trimmed_query)
            .is_some_and(super::handler::TxnControl::is_boundary);
        // HC4 parity. `SET ROLE <x>` / `SET SESSION AUTHORIZATION <x>` are
        // classified and refused (0A000, with the explanatory text) — and the
        // `NONE` / `DEFAULT` spellings are still acked — inside
        // `handle_single_query`. Every client that binds parameters server-side
        // (psycopg3, JDBC, sqlx, node-postgres) reaches Execute, never the
        // simple path, so without this delegation they got
        // `XX000 Statement not yet supported: SetRole { … }` for the dangerous
        // spelling, an outright error for `SET ROLE NONE`, and no effect at all
        // from `[authentication] legacy_acl_noop`. Delegate rather than growing
        // a second copy of the rule.
        let is_set_role = Self::parse_set_role_target(trimmed_query).is_some();
        // GH#28: `SET` / `RESET` of the connection-lifetime GUCs
        // (`idle_session_timeout`, `idle_in_transaction_session_timeout`,
        // `authentication_timeout`) — session-scoped storage for the first two
        // and the 55P02 refusal for the third live in `handle_single_query`;
        // delegate so psycopg3 / JDBC / sqlx / node-postgres get the same
        // answer as psql instead of the params planner's error.
        let is_timeout_guc = crate::EmbeddedDatabase::is_timeout_guc_statement(trimmed_query);
        // sprinter f4f5d450e816: `SET` / `SET LOCAL` / `RESET application_name`.
        // The engine would honour it on this path anyway (the session
        // interceptor runs inside `execute_params_for_session`), but delegating
        // to the simple-query arm is what makes the extended protocol emit the
        // same GUC_REPORT `ParameterStatus` psql gets — the thing a driver reads
        // to learn the value stuck. `SHOW` is excluded: it is answered below
        // under the portal's own wire plan, which already sent a RowDescription.
        let is_application_name_set = crate::EmbeddedDatabase::is_application_name_statement(trimmed_query)
            && !super::handler::starts_with_icase(trimmed_query, "SHOW");
        // sprinter a3077a3f68d8: `SET` / `SET LOCAL` / `RESET` of a user-settable
        // GUC (`statement_timeout`, `work_mem`, `bulk_load_mode`, the planner
        // switches). The engine honours it on this path anyway — the session
        // interceptor runs inside `execute_params_for_session` — but delegating
        // to the simple-query arm is what makes the extended protocol answer with
        // the same `SET` / `RESET` command tag psql gets, instead of the params
        // family's row-count tag. `SHOW` is excluded: it is answered below under
        // the portal's own wire plan, which already sent a RowDescription.
        let is_session_guc_set = crate::EmbeddedDatabase::is_session_guc_statement(trimmed_query)
            && !super::handler::starts_with_icase(trimmed_query, "SHOW");
        // sprinter 6bc4a4040eb7 (B1): `SET` / `RESET heliosdb.branch` answer
        // with the simple-query arm's `SET` / `RESET` tag on both protocols.
        // (`USE BRANCH` binds through the engine's per-statement branch gate
        // on this path; `SHOW` is answered below.)
        let is_branch_set = (super::handler::starts_with_icase(trimmed_query, "SET ")
            || super::handler::starts_with_icase(trimmed_query, "RESET "))
            && crate::EmbeddedDatabase::is_branch_binding_statement(trimmed_query);
        // HDB-008: `ROLLBACK TO SAVEPOINT` is not a transaction BOUNDARY, so it
        // is normally executed as an ordinary statement — but inside an ABORTED
        // block the `transaction_failed()` guard below refuses it before the
        // engine ever sees it, leaving a client that binds parameters (psycopg3,
        // JDBC, sqlx, node-postgres — i.e. everyone on this path) with no way to
        // recover the block PostgreSQL's way. Delegate ONLY in that state, to
        // the simple-query handler's savepoint-recovery arm, so both protocols
        // answer from one implementation.
        let is_failed_savepoint_recovery = self.transaction_failed()
            && super::handler::classify_transaction_control(trimmed_query)
                == Some(super::handler::TxnControl::RollbackToSavepoint);
        // v01.4: `DEALLOCATE` reaches this connection's protocol-level
        // statements too; one implementation, in the simple-query handler.
        let is_deallocate = Self::parse_deallocate_target(trimmed_query).is_some();
        let is_copy = super::copy::parse_copy(trimmed_query).is_some();
        let is_wire_format_guc = super::wire_format::is_wire_format_guc_statement(trimmed_query)
            || trimmed_query
                .trim_end_matches(';')
                .trim()
                .eq_ignore_ascii_case("RESET ALL");
        if is_transaction_control
            || is_deallocate
            || is_copy
            || is_set_role
            || is_timeout_guc
            || is_application_name_set
            || is_session_guc_set
            || is_branch_set
            || is_wire_format_guc
            || is_failed_savepoint_recovery
        {
            let previous_suppress_ready = self.suppress_ready_for_query;
            let reported_before = self.statement_error_reported;
            self.suppress_ready_for_query = true;
            self.statement_error_reported = false;
            let result = self.handle_single_query(&statement.query).await;
            let inline_error = self.statement_error_reported;
            self.statement_error_reported |= reported_before;
            self.suppress_ready_for_query = previous_suppress_ready;
            result?;
            if inline_error {
                self.awaiting_sync_after_error = true;
                self.flush().await?;
                return Ok(());
            }
            self.prepared_statements
                .update_portal_state(&portal_name, PortalState::Complete)?;
            return Ok(());
        }

        if self.transaction_failed() {
            return self.send_extended_failed_transaction_error().await;
        }

        if Self::is_show_all(trimmed_query) {
            let (schema, rows) = self.show_all_result();
            self.prepared_statements
                .update_portal_state(&portal_name, PortalState::Complete)?;
            let plan = super::codec::wire_plan(&schema, &portal.result_formats);
            self.send_data_rows_with_formats(&rows, &plan).await?;
            self.send_command_complete("SHOW").await?;
            return Ok(());
        }
        if super::handler::starts_with_icase(trimmed_query, "SHOW ")
            && !crate::sql::Parser::is_show_branches(trimmed_query)
        {
            let param = trimmed_query.get(5..).unwrap_or("").trim().trim_end_matches(';').trim();
            let (col, val) = self.resolve_any_show_parameter(param)?;
            let schema = crate::Schema::new(vec![crate::Column::new(col, crate::DataType::Text)]);
            let rows = vec![crate::Tuple::new(vec![Value::String(val)])];
            self.prepared_statements
                .update_portal_state(&portal_name, PortalState::Complete)?;
            let plan = super::codec::wire_plan(&schema, &portal.result_formats);
            self.send_data_rows_with_formats(&rows, &plan).await?;
            self.send_command_complete("SHOW").await?;
            return Ok(());
        }

        // Decision 2(h): before anything runs.
        let statement = self.revalidate_result_shape(statement, &portal, &mut default_text_wire_plan)?;

        // Convert parameters from wire format to Value
        let mut param_values = Vec::new();
        for (i, param_data) in portal.params.iter().enumerate() {
            if let Some(data) = param_data {
                let format = if i < portal.param_formats.len() {
                    portal.param_formats[i]
                } else {
                    0 // Default to text format
                };

                let type_oid = if i < statement.param_types.len() {
                    statement.param_types[i]
                } else {
                    25 // Default to TEXT
                };

                let value = decode_parameter(data, format, type_oid)?;
                param_values.push(value);
            } else {
                param_values.push(Value::Null);
            }
        }

        // Quirks B and E from the dashboard cutover: the previous
        // implementation textually substituted parameter values into
        // the SQL before running it, which (a) re-fed values through
        // sqlparser — strings with control chars or huge length blew
        // up parsing — and (b) made parameterised CTEs subtly fragile
        // because some shapes of `substitute_parameters` output didn't
        // round-trip through the planner identically to the
        // `query_params`-threaded form. Now: keep the substituted
        // form ONLY for the catalog dispatcher (which is regex-based
        // and predates parameters), and route everything else through
        // `query_params` / `execute_params_returning` / `execute_params`.
        // R5.W2: the is-catalog decision was made once at Parse. For engine
        // queries (`Some(false)`) both the substitution and the catalog scan
        // are skipped on every Execute; for catalog queries (and undecided
        // legacy statements) the substituted text is still rebuilt per
        // Execute because the catalog handlers extract WHERE filters from
        // the query text, which depends on the bound values.
        if self
            .execute_sql_std_extended(&statement, &portal, &param_values)
            .await?
        {
            return Ok(());
        }

        let maybe_catalog = statement.is_catalog != Some(false);

        tracing::debug!("Executing query: {} (params: {})", statement.query, param_values.len());

        // Execute query. A CTE (`WITH … SELECT …`) is row-returning but does
        // not start with SELECT; route it through the params-aware query path
        // too, otherwise it falls to execute_params and silently returns a
        // command tag with zero rows over the wire (Token Dashboard #3).
        let is_row_returning_query = super::handler::is_row_returning_sql(statement.query.trim());

        if is_row_returning_query {
            // Catalog fast path — `pg_catalog.pg_type` and friends must
            // resolve on the extended query protocol too, not just on
            // simple-Q. `postgres-js`, `pg`, `psycopg` all do their
            // connect-time type introspection through Parse / Bind /
            // Execute; without this route, every driver gets a
            // spurious `Table 'pg_catalog.pg_type' does not exist`.
            // Catalog is regex-driven and doesn't speak parameters, so
            // it sees the substituted form. Skipped entirely when Parse
            // already decided this is an engine query (R5.W2).
            if maybe_catalog {
                let substituted_for_catalog = if param_values.is_empty() {
                    statement.query.clone()
                } else {
                    substitute_parameters(&statement.query, &param_values)?
                };
                // sprinter 1703dba8e82d: same namespace publication as Parse
                // above, scoped to the synchronous interception only (the
                // guard is `!Send` and must not cross the `.await`s below).
                // sprinter ccebc95977f1: off the async worker
                // (`runtime_offload`) when the interceptor may answer it.
                let catalog_result = if super::catalog::PgCatalog::may_intercept(&substituted_for_catalog) {
                    crate::runtime_offload::offload_statement(|| {
                        let _temp_ns = self.temp_namespace_guard();
                        self.catalog.handle_query(&substituted_for_catalog)
                    })?
                } else {
                    None
                };
                if let Some(catalog_result) = catalog_result {
                    // Mark the portal complete and emit DataRows + CommandComplete
                    // directly against the catalog-emulated result.
                    self.prepared_statements
                        .update_portal_state(&portal_name, PortalState::Complete)?;
                    let owned_plan;
                    let plan: &[super::codec::ColumnCodec] = if let Some(cached) = Self::reusable_text_wire_plan(
                        &statement,
                        &portal.result_formats,
                        default_text_wire_plan.as_deref(),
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
                        owned_plan = super::codec::wire_plan(&catalog_result.0, &portal.result_formats);
                        &owned_plan
                    };
                    self.send_data_rows_with_formats(&catalog_result.1, plan).await?;
                    let tag = format!("SELECT {}", catalog_result.1.len());
                    self.send_command_complete(&tag).await?;
                    return Ok(());
                }
            }

            // SELECT query — pass parameters to the planner via
            // `query_params` so values stay value-shaped instead of
            // being spliced back into SQL. The pinned plan (populated at
            // first Execute, revalidated against the plan-cache epoch)
            // skips the per-Execute plan-cache lookup (R5.W2).
            // Guard the synchronous planner/executor call so a panic (e.g. an
            // arithmetic-overflow panic under overflow-checks) becomes a
            // recoverable XX000 error instead of dropping the connection.
            let can_wire_cache = param_values.is_empty()
                && !super::handler::starts_with_cte(statement.query.trim())
                && !super::handler::is_plain_explain(&statement.query)
                && !crate::sql::Parser::is_show_branches(statement.query.trim());
            let results = if can_wire_cache {
                if let Some((cached_rows, _)) = super::result_cache::probe_with_local(
                    &mut self.local_wire_cache,
                    &self.database,
                    self.session_id,
                    self.transaction_status,
                    self.implicit_transaction,
                    &statement.query,
                ) {
                    ExecRows::Shared(cached_rows)
                } else {
                    let cache_epoch = self.database.result_cache_epoch();
                    let pinned = super::handler::run_guarded(|| Ok::<_, Error>(self.pinned_plan_for(&statement)))?;
                    let fresh = super::handler::run_guarded(|| match &pinned {
                        Some(pinned) => self.database.query_params_for_session_with_plan(
                            self.session_id,
                            &statement.query,
                            &param_values,
                            pinned,
                        ),
                        None => {
                            self.database
                                .query_params_for_session(self.session_id, &statement.query, &param_values)
                        }
                    })?;
                    let fresh_arc = Arc::new(fresh);
                    let schema_arc = Arc::new(Self::execute_result_schema(&statement, &fresh_arc));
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
                    ExecRows::Shared(fresh_arc)
                }
            } else {
                let pinned = super::handler::run_guarded(|| Ok::<_, Error>(self.pinned_plan_for(&statement)))?;
                let fresh = super::handler::run_guarded(|| match &pinned {
                    Some(pinned) => self.database.query_params_for_session_with_plan(
                        self.session_id,
                        &statement.query,
                        &param_values,
                        pinned,
                    ),
                    None => self
                        .database
                        .query_params_for_session(self.session_id, &statement.query, &param_values),
                })?;
                ExecRows::Owned(fresh)
            };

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

            // In extended protocol, RowDescription was already sent during Describe.
            // Execute only sends DataRows and CommandComplete (or PortalSuspended).
            let owned_plan;
            let plan: &[super::codec::ColumnCodec] = if let Some(cached) =
                Self::reusable_text_wire_plan(&statement, &portal.result_formats, default_text_wire_plan.as_deref())
            {
                cached
            } else {
                owned_plan = super::codec::wire_plan(
                    &Self::execute_result_schema(&statement, results_to_send),
                    &portal.result_formats,
                );
                &owned_plan
            };
            self.send_data_rows_with_formats(results_to_send, plan).await?;

            if portal_suspended {
                self.send_message(BackendMessage::PortalSuspended).await?;
            } else {
                let tag = if super::handler::is_plain_explain(&statement.query) {
                    "EXPLAIN".to_string()
                } else {
                    format!("SELECT {}", results_to_send.len())
                };
                self.send_command_complete(&tag).await?;
            }
        } else {
            // INSERT / UPDATE / DELETE with RETURNING must route through
            // the params-aware path so the executor evaluates `$N`
            // against `param_values` rather than relying on textual
            // substitution.
            let trimmed = statement.query.trim();
            let is_insert = super::handler::starts_with_icase(trimmed, "INSERT")
                || super::handler::starts_with_icase(trimmed, "REPLACE");
            let is_update = super::handler::starts_with_icase(trimmed, "UPDATE");
            let is_delete = super::handler::starts_with_icase(trimmed, "DELETE");
            let is_dml_returning =
                (is_insert || is_update || is_delete) && super::handler::has_top_level_returning_clause(trimmed);
            if is_dml_returning {
                // Guard the synchronous DML-RETURNING execution too (the third
                // execution entry on the extended path, alongside the SELECT
                // and non-SELECT param arms below): a panic in the
                // planner/evaluator becomes a recoverable XX000 error instead
                // of unwinding the connection task and dropping the client.
                let (affected, tuples) = super::handler::run_guarded(|| {
                    // Spec 03: `_for_session`, not the session-less twin. Any
                    // advisory lock a RETURNING expression takes must belong to
                    // THIS connection, so `destroy_session` releases it when the
                    // client goes away; the session-less entry point attributed
                    // it to a per-statement owner instead, and a wire client's
                    // `INSERT … RETURNING pg_try_advisory_lock(k)` would have
                    // been refused outright.
                    //
                    // Decision 2(h): what this portal was Described as goes down
                    // with it, and the RETURNING arm asks again holding the
                    // statement's table locks, before its first write: a schema
                    // statement can land between `revalidate_result_shape` and
                    // them. Built here, inside the call, so the future holds none of it.
                    let expected = portal
                        .shape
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
                // RowDescription was already sent during Describe; Execute
                // only emits DataRows + CommandComplete — under the SAME wire
                // plan Describe rendered (GH#23).
                let plan = super::codec::wire_plan(
                    &Self::execute_result_schema(&statement, &tuples),
                    &portal.result_formats,
                );
                self.send_data_rows_with_formats(&tuples, &plan).await?;
                let tag = if is_insert {
                    format!("INSERT 0 {}", affected)
                } else if is_update {
                    format!("UPDATE {}", affected)
                } else {
                    format!("DELETE {}", affected)
                };
                self.send_command_complete(&tag).await?;
                return Ok(());
            }

            // Non-SELECT query — params-aware execution.
            // Guard the synchronous planner/executor call (see the SELECT arm
            // above): convert a panic into a recoverable XX000 error. W3.3:
            // wrap the autocommit DML in the same same-row write-conflict retry
            // as the simple-query path. The pinned plan is resolved ONCE up
            // front (unchanged across retries), and `op` captures only
            // `&self.database` (not `&self`) so the future stays Send.
            let policy = self.database.statement_retry_policy();
            let retriable = policy.is_enabled() && !self.database.session_in_transaction(self.session_id);
            // Resolve the pinned plan once, still panic-guarded (it is stable
            // across retries, so it stays out of the retried `op`).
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
            let tag = self.get_command_tag(&statement.query, affected);
            self.send_command_complete(&tag).await?;

            // Mark portal complete
            self.prepared_statements
                .update_portal_state(&portal_name, PortalState::Complete)?;
        }

        Ok(())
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
    fn pinned_plan_for(&mut self, statement: &PreparedStatement) -> Option<crate::PinnedPlan> {
        // A pinned plan is built at Parse time against the SHARED (public) plan
        // cache with no per-session `search_path` installed, so under a
        // non-`public` session it would resolve bare names to the wrong schema.
        // Fall back (`None`) to `query_params_for_session` / `execute_params_…`,
        // which re-plan with THIS session's schema installed.
        if self.database.session_schema_active(self.session_id) {
            return None;
        }
        // sprinter 6bc4a4040eb7 (phase B3): the same for a session on a
        // branch, whose catalog can define a table differently from main's —
        // the Execute path re-plans with the session's branch installed.
        if self.database.session_on_branch(self.session_id) {
            return None;
        }
        // Spec R5.4 (P11): and for a session holding temp tables, whose bare names
        // resolve to its temp schema first. Planned here, with no session
        // installed, `INSERT INTO t` named the permanent `t` (or none at all).
        if self.database.session_holds_temp_tables(self.session_id)
            || self.database.session_null_ordering_is_legacy(self.session_id)
        {
            return None;
        }
        // Spec R5.6: and while the layout epochs it was built under are current; a
        // schema change of one of its tables since (a statement pinned before an
        // `ADD COLUMN` read the new column NULL in every row after it) plans again.
        // The statement entry checks the stamp once more, inside its read set.
        let current_epoch = self.database.wire_plan_epoch();
        if let Some(plan) = &statement.cached_plan {
            if statement.cached_plan_epoch == current_epoch && statement.cached_plan_layout.is_current() {
                return Some(crate::PinnedPlan {
                    plan: std::sync::Arc::clone(plan),
                    layout: statement.cached_plan_layout.clone(),
                });
            }
        }
        let (pinned, epoch) = self.database.wire_parameterized_plan(&statement.query).ok()?;
        let _ = self.prepared_statements.set_cached_plan(
            &statement.name,
            std::sync::Arc::clone(&pinned.plan),
            epoch,
            pinned.layout.clone(),
        );
        Some(pinned)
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
    fn shared_query_schema(
        &self,
        statement: &sqlparser::ast::Statement,
        query: &str,
    ) -> Option<(crate::Schema, crate::PinnedPlan, u64)> {
        if !matches!(statement, sqlparser::ast::Statement::Query(_)) {
            return None;
        }
        // Under a non-`public` session, the shared (public) plan would derive
        // the wrong table's columns; defer to the private schema path.
        if self.database.session_schema_active(self.session_id) {
            return None;
        }
        // sprinter 6bc4a4040eb7 (phase B3): likewise on a branch — the private
        // path derives the columns from the session's BRANCH catalog.
        if self.database.session_on_branch(self.session_id) {
            return None;
        }
        // Spec R5.4 (P11): likewise for a session holding temp tables, or when
        // session `null_ordering = 'legacy'` diverges from shared cache default.
        if self.database.session_holds_temp_tables(self.session_id)
            || self.database.session_null_ordering_is_legacy(self.session_id)
        {
            return None;
        }
        let (pinned, epoch) = self.database.wire_parameterized_plan(query).ok()?;
        let schema = {
            let _engine_scope = crate::sql::sequences::EngineScope::enter(&self.database.storage);
            (*pinned.plan.schema()).clone()
        };
        if schema.columns.is_empty() {
            return None;
        }
        Some((schema, pinned, epoch))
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
                let statement = self
                    .prepared_statements
                    .get_statement_arc(&name)
                    .ok_or_else(|| Error::prepared_statement_missing(&name))?;
                let statement = self.refresh_result_schema(statement)?;

                // Send ParameterDescription
                if !statement.param_types.is_empty() {
                    self.send_message(BackendMessage::ParameterDescription {
                        param_types: statement.param_types.clone(),
                    })
                    .await?;
                } else {
                    self.send_message(BackendMessage::ParameterDescription { param_types: vec![] })
                        .await?;
                }

                // Send RowDescription or NoData based on derived schema. No
                // portal yet, so no result formats: text everywhere (GH#23:
                // same builder as the simple path and Describe(Portal)).
                self.prepared_statements
                    .set_described(&statement.name, statement.result_schema.clone())?;
                if let Some(schema) = &statement.result_schema {
                    let fields = super::handler::schema_to_field_descriptions(schema);
                    self.send_message(BackendMessage::RowDescription { fields }).await?;
                } else {
                    // Statement doesn't return results (INSERT, UPDATE, DELETE, DDL)
                    self.send_message(BackendMessage::NoData).await?;
                }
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
        let schema_active = self.database.session_schema_active(self.session_id);
        let on_branch = self.database.session_on_branch(self.session_id);
        // Spec R5.4 (P11): a temp table can shadow a permanent one of its name.
        let temp = self.database.session_holds_temp_tables(self.session_id);
        let ddl_journal_len = self.database.session_ddl_journal_len(self.session_id);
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
        Some(format!("{schema:?} {path:?} {branch:?} {temp} ddl:{ddl_journal_len}"))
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
        let parsed = crate::sql::Parser::new().parse_one(&statement.query).ok()?;
        let fresh = super::handler::run_guarded(|| match self.shared_query_schema(&parsed, &statement.query) {
            Some((schema, _, _)) => Ok(Some(schema)),
            None => self.derive_result_schema(&parsed),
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
    fn revalidate_result_shape(
        &mut self,
        mut statement: Arc<PreparedStatement>,
        portal: &Portal,
        default_text_wire_plan: &mut Option<Arc<WirePlan>>,
    ) -> Result<Arc<PreparedStatement>> {
        if statement.is_catalog != Some(false) || statement.result_schema.is_none() {
            return Ok(statement);
        }
        let fresh = self.fresh_result_schema(&statement);
        let binding = portal
            .shape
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
            *default_text_wire_plan = self
                .prepared_statements
                .get_statement_with_plan(&statement.name)
                .and_then(|(_, plan)| plan);
        }
        let formats = portal.result_formats.len();
        if formats > 1 && portal.shape.width_at_bind == Some(formats) {
            if let Some(now) = &statement.result_schema {
                if now.columns.len() != formats {
                    return Err(Error::cached_plan_result_changed(
                        &format!("{formats} columns, one result format each, at Bind"),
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
            stmt.result_schema = Some(fresh);
            stmt.result_shape.stamp = stamp;
            stmt.result_shape.scope = scope;
            stmt.result_shape.synthesised = false;
        }
        Ok(())
    }

    fn reusable_text_wire_plan<'a>(
        statement: &PreparedStatement,
        result_formats: &[i16],
        default_text_wire_plan: Option<&'a WirePlan>,
    ) -> Option<&'a [super::codec::ColumnCodec]> {
        if statement.result_shape.synthesised || !result_formats.iter().all(|&f| f == 0) {
            return None;
        }
        let schema = statement.result_schema.as_ref()?;
        let plan = default_text_wire_plan?;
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
    fn derive_result_schema(&self, statement: &sqlparser::ast::Statement) -> Result<Option<crate::Schema>> {
        use sqlparser::ast::Statement;

        // sprinter 6bc4a4040eb7 (phase B3): describe the relation the session
        // will execute against — on a branch, its branch catalog's definition
        // (an ADD COLUMN on the branch widens the RowDescription there only).
        let _branch_catalog = self.temp_namespace_guard();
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
            Statement::Query(_) => {
                // SELECT and other queries - derive schema from logical plan
                let catalog = self.database.storage.catalog();
                let planner = crate::sql::planner::Planner::with_catalog(&catalog)
                    .with_current_schema(current_schema.clone())
                    .with_search_path(current_search_path.clone());

                // Convert statement to logical plan
                let logical_plan = planner.statement_to_plan(statement.clone())?;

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
            Statement::Insert(ref insert) => {
                if insert.returning.is_some() {
                    // Has RETURNING clause - derive schema
                    let catalog = self.database.storage.catalog();
                    let planner = crate::sql::planner::Planner::with_catalog(&catalog)
                        .with_current_schema(current_schema.clone())
                        .with_search_path(current_search_path.clone());
                    let plan = planner.statement_to_plan(statement.clone())?;
                    if let crate::sql::LogicalPlan::Insert {
                        table_name,
                        returning: Some(ref items),
                        ..
                    }
                    | crate::sql::LogicalPlan::InsertSelect {
                        table_name,
                        returning: Some(ref items),
                        ..
                    } = plan
                    {
                        let table_schema = catalog.get_table_schema(&table_name)?;
                        Ok(Some(crate::EmbeddedDatabase::returning_schema(&table_schema, items)?))
                    } else {
                        Ok(None)
                    }
                } else {
                    Ok(None)
                }
            }
            Statement::Update { ref returning, .. } => {
                if returning.is_some() {
                    let catalog = self.database.storage.catalog();
                    let planner = crate::sql::planner::Planner::with_catalog(&catalog)
                        .with_current_schema(current_schema.clone())
                        .with_search_path(current_search_path.clone());
                    let plan = planner.statement_to_plan(statement.clone())?;
                    if let crate::sql::LogicalPlan::Update {
                        table_name,
                        returning: Some(ref items),
                        ..
                    } = plan
                    {
                        let table_schema = catalog.get_table_schema(&table_name)?;
                        Ok(Some(crate::EmbeddedDatabase::returning_schema(&table_schema, items)?))
                    } else {
                        Ok(None)
                    }
                } else {
                    Ok(None)
                }
            }
            Statement::Delete(ref del) => {
                if del.returning.is_some() {
                    let catalog = self.database.storage.catalog();
                    let planner = crate::sql::planner::Planner::with_catalog(&catalog)
                        .with_current_schema(current_schema.clone())
                        .with_search_path(current_search_path.clone());
                    let plan = planner.statement_to_plan(statement.clone())?;
                    if let crate::sql::LogicalPlan::Delete {
                        table_name,
                        returning: Some(ref items),
                        ..
                    } = plan
                    {
                        let table_schema = catalog.get_table_schema(&table_name)?;
                        Ok(Some(crate::EmbeddedDatabase::returning_schema(&table_schema, items)?))
                    } else {
                        Ok(None)
                    }
                } else {
                    Ok(None)
                }
            }
            Statement::Explain { analyze: false, .. } => Ok(Some(crate::Schema::new(vec![crate::Column::new(
                "QUERY PLAN",
                crate::DataType::Text,
            )]))),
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
                    if let Ok(plan) = planner.statement_to_plan(statement.clone()) {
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
            Statement::CreateTable(_)
            | Statement::Drop { .. }
            | Statement::CreateIndex(_)
            | Statement::AlterTable { .. }
            | Statement::Truncate { .. } => Ok(None),
            // For any other statement types, assume no result schema
            _ => Ok(None),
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

    #[test]
    fn real_placeholders_are_still_counted() {
        assert_eq!(n("SELECT $1, $2"), 2);
        assert_eq!(n("SELECT $3 + $1"), 3);
        assert_eq!(n("SELECT 'x' || $2::text WHERE a = $1"), 2);
        assert_eq!(n("SELECT $1::int[]"), 1);
    }
}
