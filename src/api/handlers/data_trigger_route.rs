//! The branch data route (`POST /v1/branches/:name/tables/:table/data`) for a
//! table that has an enabled trigger.
//!
//! That route writes its rows straight to storage, which cannot fire a
//! trigger. For a table with one, the rows are written as a single `INSERT`
//! statement instead: the triggers fire, and the request is all or nothing.

use axum::{http::StatusCode, Json};

use crate::api::{
    models::{
        data::{json_to_value, InsertDataRequest, InsertDataResponse},
        ApiError,
    },
    server::AppState,
};
use crate::{Schema, Value};

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Write the request's rows as one `INSERT` statement on the branch.
///
/// A column the request leaves out is written as NULL when it is nullable and
/// refused otherwise, as the storage route does. The storage row ids are not
/// known to a statement: a request that asks for them is refused instead of
/// being answered without them.
pub(super) fn insert_rows_as_statement(
    state: &AppState,
    branch_name: &str,
    table_name: &str,
    schema: &Schema,
    request: &InsertDataRequest,
) -> Result<(StatusCode, Json<InsertDataResponse>), ApiError> {
    if request.return_ids {
        return Err(ApiError::bad_request(format!(
            "table '{table_name}' has triggers: its rows are written as an INSERT statement, which does not \
             report row ids. Send the request without return_ids"
        )));
    }
    let width = schema.columns.len();
    let mut params: Vec<Value> = Vec::with_capacity(request.rows.len().saturating_mul(width));
    let mut tuples: Vec<String> = Vec::with_capacity(request.rows.len());
    for row in &request.rows {
        let mut placeholders: Vec<String> = Vec::with_capacity(width);
        for column in &schema.columns {
            let value = if let Some(json) = row.get(&column.name) {
                json_to_value(json, &column.data_type)
                    .map_err(|e| ApiError::bad_request(format!("Invalid value for column '{}': {}", column.name, e)))?
            } else if column.nullable {
                Value::Null
            } else {
                return Err(ApiError::bad_request(format!(
                    "Missing required column: {}",
                    column.name
                )));
            };
            params.push(value);
            placeholders.push(format!("${}", params.len()));
        }
        tuples.push(format!("({})", placeholders.join(", ")));
    }
    let columns: Vec<String> = schema.columns.iter().map(|c| quoted(&c.name)).collect();
    let sql = format!(
        "INSERT INTO {table_name} ({}) VALUES {}",
        columns.join(", "),
        tuples.join(", ")
    );
    let inserted = state
        .db
        .with_request_branch_scope(branch_name, || state.db.execute_params(&sql, &params))
        .map_err(|e| {
            tracing::error!("Failed to insert data: {}", e);
            ApiError::from(e)
        })?;
    Ok((
        StatusCode::CREATED,
        Json(InsertDataResponse {
            inserted,
            row_ids: None,
            message: format!("Successfully inserted {inserted} row(s)"),
        }),
    ))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
mod tests {
    use crate::api::handlers::data_handler::insert_data;
    use crate::api::models::data::InsertDataRequest;
    use crate::api::server::AppState;
    use crate::{EmbeddedDatabase, Value};
    use axum::extract::{Path, State};
    use axum::http::StatusCode;
    use axum::Json;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn state() -> AppState {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        for sql in [
            "CREATE TABLE items (id INT PRIMARY KEY, qty INT, note TEXT)",
            "CREATE TABLE plain (id INT PRIMARY KEY, qty INT)",
            "CREATE TABLE log (line TEXT)",
            "CREATE FUNCTION audit() RETURNS TRIGGER AS $$ BEGIN \
               IF NEW.qty < 0 THEN RAISE EXCEPTION 'qty % is negative', NEW.qty; END IF; \
               NEW.note := 'stamped'; RETURN NEW; END $$ LANGUAGE plpgsql",
            "CREATE FUNCTION logged() RETURNS TRIGGER AS $$ BEGIN \
               INSERT INTO log VALUES ('I ' || NEW.id); RETURN NEW; END $$ LANGUAGE plpgsql",
            "CREATE TRIGGER items_audit BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit()",
            "CREATE TRIGGER items_log AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION logged()",
        ] {
            db.execute(sql).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
        }
        AppState {
            db,
            query_registry: Arc::new(crate::compute::QueryRegistry::new()),
            auth_bridge: None,
            oauth_registry: None,
            change_notifier: None,
        }
    }

    fn row(id: i64, qty: i64) -> HashMap<String, serde_json::Value> {
        HashMap::from([
            ("id".to_string(), serde_json::json!(id)),
            ("qty".to_string(), serde_json::json!(qty)),
        ])
    }

    fn texts(state: &AppState, sql: &str) -> Vec<String> {
        state
            .db
            .query(sql, &[])
            .unwrap()
            .iter()
            .map(|r| match &r.values[0] {
                Value::String(s) => s.clone(),
                Value::Null => "NULL".to_string(),
                other => format!("{other}"),
            })
            .collect()
    }

    async fn post(
        state: &AppState,
        table: &str,
        rows: Vec<HashMap<String, serde_json::Value>>,
        return_ids: bool,
    ) -> Result<u64, (StatusCode, String)> {
        insert_data(
            State(state.clone()),
            Path(("main".to_string(), table.to_string())),
            Json(InsertDataRequest { rows, return_ids }),
        )
        .await
        .map(|(status, body)| {
            assert_eq!(status, StatusCode::CREATED);
            body.0.inserted
        })
        .map_err(|e| (e.status, format!("{e:?}")))
    }

    /// The data route fires the BEFORE and AFTER row triggers of its table.
    #[tokio::test]
    async fn the_branch_data_route_fires_the_triggers_of_its_table() {
        let state = state();
        assert_eq!(
            post(&state, "items", vec![row(1, 5), row(2, 7)], false).await.unwrap(),
            2
        );
        assert_eq!(
            texts(&state, "SELECT note FROM items ORDER BY id"),
            vec!["stamped", "stamped"],
            "the BEFORE trigger changed what was stored"
        );
        assert_eq!(
            texts(&state, "SELECT line FROM log ORDER BY line"),
            vec!["I 1", "I 2"],
            "the AFTER trigger ran once per row"
        );
    }

    /// A row the trigger refuses fails the request, and none of its rows stay.
    #[tokio::test]
    async fn a_trigger_exception_fails_the_whole_request() {
        let state = state();
        let (_, message) = post(&state, "items", vec![row(3, 1), row(4, -1)], false)
            .await
            .expect_err("the trigger's exception");
        assert!(message.contains("qty -1 is negative"), "{message}");
        assert_eq!(texts(&state, "SELECT id FROM items").len(), 0);
        assert_eq!(texts(&state, "SELECT line FROM log").len(), 0);
    }

    /// Row ids cannot be reported for a table with triggers: said, not left out.
    #[tokio::test]
    async fn row_ids_are_refused_for_a_table_with_triggers_and_kept_for_one_without() {
        let state = state();
        let (status, message) = post(&state, "items", vec![row(5, 1)], true)
            .await
            .expect_err("row ids of a table with triggers");
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(message.contains("return_ids"), "{message}");
        assert_eq!(texts(&state, "SELECT id FROM items").len(), 0);

        // A table without a trigger keeps the storage route and its row ids.
        let (status, body) = insert_data(
            State(state.clone()),
            Path(("main".to_string(), "plain".to_string())),
            Json(InsertDataRequest {
                rows: vec![row(1, 1)],
                return_ids: true,
            }),
        )
        .await
        .unwrap();
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(body.0.row_ids.map(|ids| ids.len()), Some(1));
    }
}
