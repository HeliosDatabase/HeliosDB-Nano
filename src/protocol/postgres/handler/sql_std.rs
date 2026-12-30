//! The wire side of the statements PostgreSQL defines and the generic paths
//! do not answer with the right tag or row description: `MERGE INTO`, the
//! cursor statements (`DECLARE … CURSOR`, `FETCH`, `MOVE`, `CLOSE`), and on
//! the simple protocol SQL `PREPARE` and `EXECUTE`.

use super::{PgConnectionHandler, WireStreamIo};
use crate::protocol::postgres::messages::BackendMessage;
use crate::protocol::postgres::prepared::{Portal, PortalState, PreparedStatement};
use crate::{Result, Value};

impl<S: WireStreamIo> PgConnectionHandler<S> {
    /// Is this a statement this module answers on the simple protocol?
    pub(super) fn is_sql_std_statement(query: &str) -> bool {
        crate::merge_into::is_merge_into(query) || crate::cursor::is_cursor_statement(query)
    }

    /// Is this SQL `PREPARE name …` or `EXECUTE name …`, which the simple
    /// protocol answers here?
    pub(super) fn is_sql_prepared_statement(query: &str) -> bool {
        crate::sql_prepared::is_sql_prepare(query) || crate::sql_prepared::is_sql_execute(query)
    }

    /// The session's `pg_prepared_statements` lists the statements this
    /// connection prepares with Parse: tell the statement store which session
    /// that is, once.
    pub(in crate::protocol::postgres) fn attach_prepared_listing(&self) {
        if !self.prepared_statements.listing_attached() {
            if let Ok(scoped) = self.database.session_cursor_scope(self.session_id) {
                self.prepared_statements.attach_listing(scoped);
            }
        }
    }

    /// The answer to a simple-protocol statement this module owns (`MERGE INTO`,
    /// a cursor statement, SQL `PREPARE` / `EXECUTE`), or `None` for any other.
    /// The future is built here and boxed, so the caller's own frame (the
    /// query dispatcher is a very large function) does not hold it.
    #[inline(never)]
    pub(super) fn sql_std_simple_boxed<'a>(
        &'a mut self,
        trimmed: &str,
        query: &'a str,
    ) -> Option<std::pin::Pin<Box<impl std::future::Future<Output = Result<()>> + 'a>>> {
        let std_statement = Self::is_sql_std_statement(trimmed);
        if !std_statement && !Self::is_sql_prepared_statement(trimmed) {
            return None;
        }
        Some(Box::pin(async move {
            if std_statement {
                self.handle_sql_std_simple(query).await
            } else {
                self.handle_sql_prepared_simple(query).await
            }
        }))
    }

    /// Simple protocol, SQL `PREPARE` and `EXECUTE`: `PREPARE` answers with
    /// its own tag; `EXECUTE` answers as the prepared statement does, with
    /// its rows and its command tag.
    pub(super) async fn handle_sql_prepared_simple(&mut self, query: &str) -> Result<()> {
        let db = std::sync::Arc::clone(&self.database);
        let sid = self.session_id;
        if crate::sql_prepared::is_sql_prepare(query) {
            super::run_guarded(|| db.prepare_sql_for_session(sid, query))?;
            self.send_command_complete("PREPARE").await?;
            return self.send_ready_for_query().await;
        }
        if let Some((schema, rows)) = super::run_guarded(|| db.try_fast_sql_execute_for_session(sid, query))? {
            if !schema.columns.is_empty() {
                let plan = crate::protocol::postgres::codec::wire_plan(&schema, &[]);
                let fields = crate::protocol::postgres::codec::field_descriptions(&schema, &plan);
                self.send_message(BackendMessage::RowDescription { fields }).await?;
                self.send_data_rows_direct(&rows, &plan).await?;
            }
            let tag = format!("SELECT {}", rows.len());
            self.send_command_complete(&tag).await?;
            return self.send_ready_for_query().await;
        }
        let shape = super::run_guarded(|| db.sql_execute_shape_for_session(sid, query))?;
        let (tag, rows) = if shape.reads {
            let (rows, _) = super::run_guarded(|| db.query_with_schema_for_session(sid, query))?;
            (format!("SELECT {}", rows.len()), rows)
        } else {
            let (affected, rows) = super::run_guarded(|| db.execute_returning_for_session(sid, query))?;
            let tag = match &shape.source {
                Some(source) => self.get_command_tag(source, affected),
                None => "EXECUTE".to_string(),
            };
            (tag, rows)
        };
        if !shape.schema.columns.is_empty() {
            let plan = crate::protocol::postgres::codec::wire_plan(&shape.schema, &[]);
            let fields = crate::protocol::postgres::codec::field_descriptions(&shape.schema, &plan);
            self.send_message(BackendMessage::RowDescription { fields }).await?;
            self.send_data_rows_direct(&rows, &plan).await?;
        }
        self.send_command_complete(&tag).await?;
        self.send_ready_for_query().await
    }

    /// Simple protocol: run the statement, send its rows (if it returns any)
    /// and its own command tag, then ReadyForQuery.
    pub(super) async fn handle_sql_std_simple(&mut self, query: &str) -> Result<()> {
        let db = std::sync::Arc::clone(&self.database);
        let sid = self.session_id;
        if crate::cursor::is_cursor_statement(query) {
            let outcome = super::run_guarded(|| db.try_cursor_statement_for_session(sid, query, &[]))?
                .ok_or_else(|| crate::Error::internal("a cursor statement was not answered"))?;
            if let Some((schema, rows)) = &outcome.rows {
                let plan = crate::protocol::postgres::codec::wire_plan(schema, &[]);
                let fields = crate::protocol::postgres::codec::field_descriptions(schema, &plan);
                self.send_message(BackendMessage::RowDescription { fields }).await?;
                self.send_data_rows_direct(rows, &plan).await?;
            }
            self.send_command_complete(&outcome.tag).await?;
            return self.send_ready_for_query().await;
        }
        let schema = super::run_guarded(|| db.merge_returning_schema_for_session(sid, query))?;
        let (affected, rows) = super::run_guarded(|| db.execute_returning_for_session(sid, query))?;
        if let Some(schema) = schema {
            let plan = crate::protocol::postgres::codec::wire_plan(&schema, &[]);
            let fields = crate::protocol::postgres::codec::field_descriptions(&schema, &plan);
            self.send_message(BackendMessage::RowDescription { fields }).await?;
            self.send_data_rows_direct(&rows, &plan).await?;
        }
        self.send_command_complete(&format!("MERGE {affected}")).await?;
        self.send_ready_for_query().await
    }

    /// Extended protocol, Parse: the prepared statement for a statement this
    /// module answers, or `None` for any other. Parameters the client left
    /// untyped are described as `unknown`; the result shape is the
    /// statement's RETURNING list.
    pub(in crate::protocol::postgres) fn sql_std_prepared_statement(
        &self,
        name: &str,
        query: &str,
        param_types: &[i32],
    ) -> Result<Option<PreparedStatement>> {
        if !Self::is_sql_std_statement(query) {
            return Ok(None);
        }
        let unknown = crate::protocol::postgres::param_infer::UNKNOWN_OID;
        // What the statement itself says about its parameters (a cast, a
        // comparison with a column), where the SQL parser can read it: a
        // cursor's query, or the MERGE as written.
        let count = Self::prepared_parameter_count(query)?.max(param_types.len());
        let inferred: Vec<i32> = if count == 0 {
            Vec::new()
        } else {
            let text = crate::cursor::declared_query(query).unwrap_or_else(|| query.to_string());
            let dialect = crate::sql::pg_dialect::PgDialect;
            match crate::sql::stmt_depth::parse_sql(&dialect, &text) {
                Ok(statements) => {
                    let result = match statements.as_slice() {
                        [statement] => self.infer_param_types(statement, count),
                        _ => Vec::new(),
                    };
                    for statement in statements {
                        crate::sql::ast_safety::drop_statement_iterative(statement);
                    }
                    result
                }
                Err(_) => Vec::new(),
            }
        };
        let param_types: Vec<i32> = (0..count)
            .map(|i| match param_types.get(i).copied() {
                Some(oid) if oid != 0 => oid,
                _ => inferred.get(i).copied().unwrap_or(unknown),
            })
            .collect();
        let db = std::sync::Arc::clone(&self.database);
        let sid = self.session_id;
        let result_schema = if crate::cursor::is_cursor_statement(query) {
            // A FETCH is described with the columns of its cursor as it is
            // open now; Execute checks it is still that cursor.
            super::run_guarded(|| db.describe_cursor_statement_for_session(sid, query))?.flatten()
        } else {
            super::run_guarded(|| db.merge_returning_schema_for_session(sid, query))?
        };
        Ok(Some(PreparedStatement {
            name: name.to_string(),
            query: query.to_string(),
            normalized_sql: None,
            normalized_params: Vec::new(),
            param_types,
            result_schema,
            cached_plan: None,
            cached_plan_epoch: 0,
            cached_plan_layout: crate::storage::LayoutStamp::empty(),
            is_catalog: Some(false),
            result_shape: crate::protocol::postgres::prepared::ResultShapeState {
                described: None,
                stamp: self.result_schema_stamp(),
                scope: self.session_scope(),
                // The shape is this statement's own; the generic re-derivation
                // has no grammar for it.
                synthesised: true,
                described_verified: false,
            },
        }))
    }

    /// Extended protocol, Execute: `true` when the statement was one of this
    /// module's and has been answered.
    pub(in crate::protocol::postgres) async fn execute_sql_std_extended(
        &mut self,
        statement: &PreparedStatement,
        portal: &Portal,
        params: &[Value],
    ) -> Result<bool> {
        if !Self::is_sql_std_statement(&statement.query) {
            return Ok(false);
        }
        let db = std::sync::Arc::clone(&self.database);
        let sid = self.session_id;
        if crate::cursor::is_cursor_statement(&statement.query) {
            // The client was told this statement's columns at Parse. A FETCH
            // whose cursor did not exist then, or has other columns now,
            // cannot be answered in that shape.
            let now = super::run_guarded(|| db.describe_cursor_statement_for_session(sid, &statement.query))?.flatten();
            if let Some(now) = &now {
                let same = statement.result_schema.as_ref().is_some_and(|then| {
                    then.columns.len() == now.columns.len()
                        && then
                            .columns
                            .iter()
                            .zip(&now.columns)
                            .all(|(a, b)| a.name == b.name && a.data_type == b.data_type)
                });
                if !same {
                    return Err(crate::Error::sql_state(
                        "0A000",
                        "cached plan must not change result type: this FETCH was prepared before its cursor was \
                         declared, or for a cursor with other columns; prepare it again",
                    ));
                }
            }
            let outcome = super::run_guarded(|| db.try_cursor_statement_for_session(sid, &statement.query, params))?
                .ok_or_else(|| crate::Error::internal("a cursor statement was not answered"))?;
            self.prepared_statements
                .update_portal_state(&portal.name, PortalState::Complete)?;
            if let Some((schema, rows)) = &outcome.rows {
                let plan = crate::protocol::postgres::codec::wire_plan(schema, &portal.result_formats);
                self.send_data_rows_with_formats(rows, &plan).await?;
            }
            self.send_command_complete(&outcome.tag).await?;
            return Ok(true);
        }
        let (affected, rows) =
            super::run_guarded(|| db.execute_params_returning_for_session(sid, &statement.query, params))?;
        self.prepared_statements
            .update_portal_state(&portal.name, PortalState::Complete)?;
        if let Some(schema) = &statement.result_schema {
            let plan = crate::protocol::postgres::codec::wire_plan(schema, &portal.result_formats);
            self.send_data_rows_with_formats(&rows, &plan).await?;
        }
        self.send_command_complete(&format!("MERGE {affected}")).await?;
        Ok(true)
    }
}
