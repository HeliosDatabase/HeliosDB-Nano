#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
#![cfg(feature = "mcp-endpoint")]
//! Governed MCP tool inputs: identifiers rebuilt, hostile arguments refused,
//! errors in a stable non-leaking envelope, results capped.

use heliosdb_nano::mcp::call_tool;
use heliosdb_nano::EmbeddedDatabase;
use serde_json::json;

fn db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE victim (id INT4 PRIMARY KEY, v TEXT)").unwrap();
    db.execute("INSERT INTO victim VALUES (1, 'a')").unwrap();
    db
}

fn table_survives(db: &EmbeddedDatabase) -> bool {
    db.query("SELECT id FROM victim", &[])
        .map(|r| r.len() == 1)
        .unwrap_or(false)
}

#[test]
fn crafted_identifiers_are_refused() {
    let db = db();
    let evil = "t\"; DROP TABLE victim; --";
    let r = call_tool(
        Some(&db),
        "heliosdb_create_table",
        json!({
        "name": evil, "columns": [{ "name": "id", "type": "int4" }] }),
    );
    assert!(r.is_error);
    assert_eq!(r.payload["code"], "invalid_input");
    let r = call_tool(
        Some(&db),
        "heliosdb_create_table",
        json!({
        "name": "ok", "columns": [{ "name": "id", "type": "int4); DROP TABLE victim; --" }] }),
    );
    assert!(r.is_error);
    let r = call_tool(
        Some(&db),
        "heliosdb_insert",
        json!({ "table": evil, "rows": [{ "id": 1 }] }),
    );
    assert!(r.is_error);
    let r = call_tool(
        Some(&db),
        "heliosdb_insert",
        json!({ "table": "victim", "rows": [{ evil: 1 }] }),
    );
    assert!(r.is_error);
    let r = call_tool(Some(&db), "heliosdb_search", json!({ "table": evil, "vector": [1.0] }));
    assert!(r.is_error);
    assert!(table_survives(&db));
}

#[test]
fn time_travel_hostile_arguments() {
    let db = db();
    let r = call_tool(
        Some(&db),
        "heliosdb_time_travel",
        json!({
        "sql": "SELECT * FROM victim", "timestamp": "2020-01-01'; DROP TABLE victim; --" }),
    );
    assert!(r.is_error);
    let r = call_tool(
        Some(&db),
        "heliosdb_time_travel",
        json!({
        "sql": "SELECT 1; DROP TABLE victim", "timestamp": "2030-01-01T00:00:00Z" }),
    );
    assert!(r.is_error);
    assert_eq!(r.payload["code"], "batch_refused");
    let r = call_tool(
        Some(&db),
        "heliosdb_time_travel",
        json!({
        "sql": "DROP TABLE victim", "timestamp": "2030-01-01T00:00:00Z" }),
    );
    assert!(r.is_error);
    // A trailing comment would swallow the appended AS OF clause.
    let r = call_tool(
        Some(&db),
        "heliosdb_time_travel",
        json!({ "sql": "SELECT * FROM victim --", "timestamp": "2030-01-01T00:00:00Z" }),
    );
    assert!(r.is_error);
    assert_eq!(r.payload["code"], "invalid_input");
    assert!(table_survives(&db));
}

#[test]
fn query_refuses_batches_and_errors_do_not_leak() {
    let db = db();
    let r = call_tool(
        Some(&db),
        "heliosdb_query",
        json!({ "sql": "SELECT 1; DROP TABLE victim" }),
    );
    assert!(r.is_error);
    assert_eq!(r.payload["code"], "batch_refused");
    assert!(table_survives(&db));
    let r = call_tool(
        Some(&db),
        "heliosdb_query",
        json!({ "sql": "SELECT * FROM no_such_secret" }),
    );
    assert!(r.is_error);
    assert!(r.payload["correlation_id"].is_string());
    assert!(!r.payload.to_string().contains("no_such_secret"));
}

#[test]
fn query_result_is_capped_with_flag() {
    let db = db();
    let r = call_tool(Some(&db), "heliosdb_query", json!({ "sql": "SELECT id FROM victim" }));
    assert!(!r.is_error, "{:?}", r.payload);
    assert_eq!(r.payload["truncated"], false);
}
