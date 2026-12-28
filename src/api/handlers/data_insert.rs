//! The rows of `POST /v1/branches/:name/tables/:table/data`, written as one
//! `INSERT` statement.
//!
//! The request is held to what the statement is held to: defaults, types,
//! NOT NULL, CHECK, UNIQUE and foreign keys, triggers, partition bounds and
//! shard rules. It is all or nothing: a row that is refused leaves none of the
//! others behind.

use axum::{http::StatusCode, Json};

use crate::api::{
    models::{
        data::{json_to_value, InsertDataRequest, InsertDataResponse},
        ApiError,
    },
    server::AppState,
};
use crate::storage::dump::sql_text::{quote_ident, quote_table_name};
use crate::{Schema, Value};

/// Why the storage row ids of a request cannot be reported, `None` when they
/// can.
fn no_row_ids(state: &AppState, table_name: &str) -> Option<String> {
    if state.db.table_fires_triggers(table_name) {
        Some(format!("table '{table_name}' has triggers"))
    } else if state.db.partition_involved(table_name) {
        Some(format!("'{table_name}' is a partitioned table or a partition"))
    } else if state.db.storage.shard_state().is_sharded_node() {
        Some("this node holds a shard".to_string())
    } else {
        None
    }
}

/// Write the request's rows as one `INSERT` statement on the branch.
///
/// A column a row leaves out gets its default. Row ids that cannot be reported
/// are refused instead of the request being answered without them.
pub(super) fn insert_rows_as_statement(
    state: &AppState,
    branch_name: &str,
    table_name: &str,
    schema: &Schema,
    request: &InsertDataRequest,
) -> Result<(StatusCode, Json<InsertDataResponse>), ApiError> {
    if request.return_ids {
        if let Some(reason) = no_row_ids(state, table_name) {
            return Err(ApiError::bad_request(format!(
                "{reason}: row ids are not reported for its rows. Send the request without return_ids"
            )));
        }
    }
    if let Some(unknown) = request
        .rows
        .iter()
        .flat_map(|row| row.keys())
        .find(|name| !schema.columns.iter().any(|column| column.name == **name))
    {
        return Err(ApiError::bad_request(format!(
            "Column '{unknown}' does not exist in table '{table_name}'"
        )));
    }
    // The columns at least one row has. Rows without any get all defaults.
    let mut columns: Vec<_> = schema
        .columns
        .iter()
        .filter(|column| request.rows.iter().any(|row| row.contains_key(&column.name)))
        .collect();
    if columns.is_empty() {
        columns.extend(schema.columns.first());
    }
    let mut params: Vec<Value> = Vec::with_capacity(request.rows.len().saturating_mul(columns.len()));
    let mut tuples: Vec<String> = Vec::with_capacity(request.rows.len());
    for row in &request.rows {
        let mut values: Vec<String> = Vec::with_capacity(columns.len());
        for column in &columns {
            let Some(json) = row.get(&column.name) else {
                values.push("DEFAULT".to_string());
                continue;
            };
            let value = json_to_value(json, &column.data_type)
                .map_err(|e| ApiError::bad_request(format!("Invalid value for column '{}': {}", column.name, e)))?;
            params.push(value);
            values.push(format!("${}", params.len()));
        }
        tuples.push(format!("({})", values.join(", ")));
    }
    let names: Vec<String> = columns.iter().map(|column| quote_ident(&column.name)).collect();
    let mut sql = format!(
        "INSERT INTO {} ({}) VALUES {}",
        quote_table_name(table_name),
        names.join(", "),
        tuples.join(", ")
    );
    if request.return_ids {
        sql.push_str(" RETURNING ");
        sql.push_str(names.first().map_or("*", String::as_str));
    }
    let (inserted, row_ids) = state
        .db
        .with_request_branch_scope(branch_name, || {
            if request.return_ids {
                let (inserted, rows) = state.db.execute_params_returning(&sql, &params)?;
                Ok((inserted, Some(rows.iter().filter_map(|row| row.row_id).collect())))
            } else {
                Ok((state.db.execute_params(&sql, &params)?, None))
            }
        })
        .map_err(|e| {
            tracing::error!("Failed to insert data: {}", e);
            let message = e.to_string();
            if message.contains("null value in column") {
                return ApiError::bad_request(message);
            }
            ApiError::from(e)
        })?;
    Ok((
        StatusCode::CREATED,
        Json(InsertDataResponse {
            inserted,
            row_ids,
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

        // A table without a trigger reports its row ids.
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
