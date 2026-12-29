//! SQL-level prepared statements as a client sees them: what `EXECUTE name`
//! will return, and the `pg_prepared_statements` view.
//!
//! `PREPARE name AS statement` keeps a statement under a name of the session;
//! `EXECUTE name (arguments)` runs it and answers as that statement does: its
//! rows and its own command tag. The view lists what the session reading it
//! has prepared, by SQL `PREPARE` and by the protocol's Parse message, as
//! PostgreSQL does.

use crate::session::scoped::SessionScopedState;
use crate::sql::sql_scan::{self, TokKind};
use crate::sql::LogicalPlan;
use crate::{Column, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

/// One row of `pg_prepared_statements`.
#[derive(Debug)]
struct Listed {
    statement: String,
    prepared_micros: i64,
    parameter_types: Option<String>,
}

/// The prepared statements of one session, for `pg_prepared_statements`:
/// keyed by name and by whether SQL `PREPARE` made the statement.
#[derive(Debug, Default)]
pub struct SessionPrepared {
    map: parking_lot::Mutex<BTreeMap<(String, bool), Listed>>,
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_micros()).ok())
        .unwrap_or(0)
}

impl SessionPrepared {
    /// A statement was prepared under `name`.
    pub(crate) fn note(&self, name: &str, statement: &str, parameter_types: Option<String>, from_sql: bool) {
        self.map.lock().insert(
            (name.to_string(), from_sql),
            Listed {
                statement: statement.to_string(),
                prepared_micros: now_micros(),
                parameter_types,
            },
        );
    }

    /// The statement `name` was deallocated.
    pub(crate) fn forget(&self, name: &str, from_sql: bool) {
        self.map.lock().remove(&(name.to_string(), from_sql));
    }

    /// Every statement of one origin was deallocated.
    pub(crate) fn forget_all(&self, from_sql: bool) {
        self.map.lock().retain(|(_, origin), _| *origin != from_sql);
    }

    /// The rows of `pg_prepared_statements`, by name.
    fn listing(&self) -> Vec<Tuple> {
        self.map
            .lock()
            .iter()
            .map(|((name, from_sql), listed)| {
                Tuple::new(vec![
                    Value::String(name.clone()),
                    Value::String(listed.statement.clone()),
                    Value::Timestamp(
                        chrono::DateTime::from_timestamp_micros(listed.prepared_micros).unwrap_or_default(),
                    ),
                    listed.parameter_types.clone().map_or(Value::Null, Value::String),
                    Value::Null,
                    Value::Boolean(*from_sql),
                    Value::Int8(0),
                    Value::Int8(0),
                ])
            })
            .collect()
    }
}

/// The columns of `pg_prepared_statements`.
pub fn pg_prepared_statements_schema() -> Schema {
    Schema {
        columns: vec![
            Column::new("name", DataType::Text),
            Column::new("statement", DataType::Text),
            Column::new("prepare_time", DataType::Timestamp),
            Column::new("parameter_types", DataType::Text),
            Column::new("result_types", DataType::Text),
            Column::new("from_sql", DataType::Boolean),
            Column::new("generic_plans", DataType::Int8),
            Column::new("custom_plans", DataType::Int8),
        ],
    }
}

/// `pg_prepared_statements` for the session running the statement on this thread.
pub fn pg_prepared_statements_rows() -> Vec<Tuple> {
    crate::session_scoped_state_tls().map_or_else(Vec::new, |scoped| scoped.prepared().listing())
}

/// A parameter type as `pg_prepared_statements` names it: the type's name
/// for the common types, else the type's number.
pub fn type_name_of_oid(oid: i32) -> String {
    match oid {
        16 => "boolean",
        17 => "bytea",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        25 => "text",
        114 => "json",
        700 => "real",
        701 => "double precision",
        705 => "unknown",
        1043 => "character varying",
        1082 => "date",
        1083 => "time without time zone",
        1114 => "timestamp without time zone",
        1184 => "timestamp with time zone",
        1700 => "numeric",
        2950 => "uuid",
        3802 => "jsonb",
        other => return other.to_string(),
    }
    .to_string()
}

/// The parameter types a `PREPARE name (types) AS …` header names, as
/// PostgreSQL prints an array of them: `{bigint,text}`. `rest` is the
/// statement after the word `PREPARE`.
fn header_parameter_types(rest: &str) -> Option<String> {
    if !rest.contains('(') {
        return Some("{}".to_string());
    }
    let toks = sql_scan::tokens(rest);
    if !toks.get(1)?.is_punct(rest, '(') {
        return Some("{}".to_string());
    }
    let close = toks.iter().skip(2).find(|t| t.depth == 0 && t.is_punct(rest, ')'))?;
    let inner = rest.get(toks.get(1)?.end..close.start)?;
    let types: Vec<String> = inner
        .split(',')
        .map(|one| one.split_whitespace().collect::<Vec<_>>().join(" ").to_lowercase())
        .filter(|one| !one.is_empty())
        .collect();
    Some(format!("{{{}}}", types.join(",")))
}

/// Parses `PREPARE name [(types)] AS ...` header parameter type list for `pg_prepared_statements`.
pub fn header_parameter_types_fast(rest: &str) -> Option<String> {
    header_parameter_types(rest)
}

/// Is this `PREPARE name …` (and not `PREPARE TRANSACTION`)?
pub fn is_sql_prepare(sql: &str) -> bool {
    let head = sql.trim_start();
    if !head
        .as_bytes()
        .get(..7)
        .is_some_and(|w| w.eq_ignore_ascii_case(b"PREPARE"))
    {
        return false;
    }
    let toks = sql_scan::tokens(head);
    toks.first().is_some_and(|t| t.is_word(head, "PREPARE"))
        && toks
            .get(1)
            .is_some_and(|t| matches!(t.kind, TokKind::Word | TokKind::Quoted) && !t.is_word(head, "TRANSACTION"))
}

/// Is this `EXECUTE name …`?
pub fn is_sql_execute(sql: &str) -> bool {
    let head = sql.trim_start();
    if !head
        .as_bytes()
        .get(..7)
        .is_some_and(|w| w.eq_ignore_ascii_case(b"EXECUTE"))
    {
        return false;
    }
    let toks = sql_scan::tokens(head);
    toks.first().is_some_and(|t| t.is_word(head, "EXECUTE"))
        && toks
            .get(1)
            .is_some_and(|t| matches!(t.kind, TokKind::Word | TokKind::Quoted))
}

/// What an `EXECUTE` of a session's prepared statement will answer with.
pub struct SqlExecuteShape {
    /// The statement reads: its answer is rows and the tag `SELECT n`.
    pub reads: bool,
    /// The columns it returns (none for a write without `RETURNING`).
    pub schema: Arc<Schema>,
    /// The prepared statement's own text, when the engine kept it.
    pub source: Option<String>,
}

impl EmbeddedDatabase {
    /// The session whose statement this thread is running (the handle's own
    /// when it is none of a wire session's).
    fn prepared_listing_scope(&self) -> Arc<SessionScopedState> {
        crate::session_scoped_state_tls().unwrap_or_else(|| Arc::clone(&self.embedded_scoped))
    }

    /// SQL `PREPARE` kept a statement: list it. `header` is the statement
    /// after the word `PREPARE` when the caller has it, `body` what follows `AS`.
    pub(crate) fn note_sql_prepared(&self, name: &str, body: &str, header: Option<&str>) {
        let (statement, types) = match header {
            Some(rest) => (format!("PREPARE {}", rest.trim()), header_parameter_types(rest)),
            None => (body.to_string(), None),
        };
        self.prepared_listing_scope()
            .prepared()
            .note(name, &statement, types, true);
    }

    /// SQL `PREPARE` kept a statement the planner read: list it with the
    /// statement's text as the planner renders it.
    pub(crate) fn note_sql_prepared_as_planned(&self, name: &str, body: &str, parameter_types: &[DataType]) {
        let types: Vec<String> = parameter_types
            .iter()
            .map(|data_type| match data_type {
                DataType::Int2 => "smallint".to_string(),
                DataType::Int4 => "integer".to_string(),
                DataType::Int8 => "bigint".to_string(),
                DataType::Text => "text".to_string(),
                DataType::Boolean => "boolean".to_string(),
                other => format!("{other:?}").to_lowercase(),
            })
            .collect();
        let header = if types.is_empty() {
            name.to_string()
        } else {
            format!("{name}({})", types.join(", "))
        };
        self.prepared_listing_scope().prepared().note(
            name,
            &format!("PREPARE {header} AS {body}"),
            Some(format!("{{{}}}", types.join(","))),
            true,
        );
    }

    /// SQL `DEALLOCATE name`.
    pub(crate) fn note_sql_deallocated(&self, name: &str) {
        self.prepared_listing_scope().prepared().forget(name, true);
    }

    /// Every SQL-level statement of the backend `backend` was dropped.
    pub(crate) fn note_sql_deallocated_all(&self, backend: i32) {
        let scope = self.prepared_listing_scope();
        if scope.backend_pid() == backend {
            scope.prepared().forget_all(true);
        }
    }

    /// `DISCARD ALL` / `DISCARD PLANS` on a wire session: the statements it
    /// prepared with SQL `PREPARE` are dropped.
    pub(crate) fn discard_sql_prepared_for_session(&self, session_id: crate::session::SessionId) {
        if let Ok(scoped) = self.session_cursor_scope(session_id) {
            self.clear_prepared_statements_for_backend(scoped.backend_pid());
            scoped.prepared().forget_all(true);
        }
    }

    /// What `EXECUTE name …` of the wire session `session_id` will answer
    /// with. An unknown name is the error `EXECUTE` itself gives.
    pub(crate) fn sql_execute_shape_for_session(
        &self,
        session_id: crate::session::SessionId,
        sql: &str,
    ) -> Result<SqlExecuteShape> {
        let _ctx = self.session_statement_context_guard(session_id)?;
        let _schema = self.session_schema_override_guard(session_id);
        let text = sql_scan::statement_text(sql);
        let toks = sql_scan::tokens(text);
        let name = toks
            .get(1)
            .map(|t| t.text(text).to_string())
            .ok_or_else(|| Error::sql_state("42601", "EXECUTE: a prepared statement name is expected"))?;
        let backend = self.session_cursor_scope(session_id)?.backend_pid();
        let key = (backend, name);
        let source = self.prepared_statement_sql.read().get(&key).cloned();
        let fast = crate::lock_census::pl_rwlock_read(
            crate::lock_census::Site::StatementRegistry,
            &self.prepared_fast_selects,
        )
        .get(&key)
        .cloned();
        if let Some(fast) = &fast {
            if fast.select.layout.is_current()
                && !self.session_on_branch(session_id)
                && self.session_ddl_journal_len(session_id) == 0
            {
                return Ok(SqlExecuteShape {
                    reads: true,
                    schema: Arc::clone(&fast.select.schema),
                    source,
                });
            }
        }
        let kept =
            if fast.is_some() && (self.session_on_branch(session_id) || self.session_ddl_journal_len(session_id) > 0) {
                None
            } else {
                self.prepared_statements.read().get(&key).cloned()
            };
        let plan = match (kept, &source) {
            (Some(plan), _) => plan,
            (None, Some(_)) => self.prepared_plan_or_lazy_fast_plan(&key.1)?,
            (None, None) => return Err(Error::prepared_statement_missing(&key.1)),
        };
        // A write with RETURNING answers the columns of its RETURNING list,
        // which the plan itself does not describe.
        let schema = match &plan {
            LogicalPlan::Insert {
                table_name,
                returning: Some(items),
                ..
            }
            | LogicalPlan::InsertSelect {
                table_name,
                returning: Some(items),
                ..
            }
            | LogicalPlan::Update {
                table_name,
                returning: Some(items),
                ..
            }
            | LogicalPlan::Delete {
                table_name,
                returning: Some(items),
                ..
            } => {
                let (_, table_schema, _) = self.resolve_table_or_view_schema(table_name)?;
                Arc::new(Self::returning_schema(&table_schema, items)?)
            }
            _ => plan.schema(),
        };
        Ok(SqlExecuteShape {
            reads: !Self::plan_may_write(&plan),
            schema,
            source,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn statements_are_told_apart() {
        assert!(is_sql_prepare("PREPARE p AS SELECT 1"));
        assert!(is_sql_prepare("  prepare \"P 1\"(int) as select $1"));
        assert!(!is_sql_prepare("PREPARE TRANSACTION 'gid'"));
        assert!(!is_sql_prepare("PREPARED"));
        assert!(is_sql_execute("EXECUTE p(1)"));
        assert!(is_sql_execute("execute p"));
        assert!(!is_sql_execute("EXECUTE"));
        assert!(!is_sql_execute("EXECUTE 'SELECT 1'"));
    }

    #[test]
    fn the_header_names_the_parameter_types() {
        assert_eq!(header_parameter_types("p AS SELECT 1").as_deref(), Some("{}"));
        assert_eq!(
            header_parameter_types("p4 (BIGINT,  character   varying) AS SELECT $1, $2").as_deref(),
            Some("{bigint,character varying}")
        );
    }

    #[test]
    fn the_listing_keeps_both_origins_apart() {
        let listed = SessionPrepared::default();
        listed.note("a", "PREPARE a AS SELECT 1", Some("{}".to_string()), true);
        listed.note("b", "SELECT $1", None, false);
        assert_eq!(listed.listing().len(), 2);
        listed.forget("a", false);
        assert_eq!(listed.listing().len(), 2);
        listed.forget_all(true);
        let rows = listed.listing();
        assert_eq!(rows.len(), 1);
        assert!(matches!(&rows[0].values[0], Value::String(name) if name == "b"));
        assert!(matches!(rows[0].values[5], Value::Boolean(false)));
    }
}
