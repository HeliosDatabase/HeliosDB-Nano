#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
#![cfg(feature = "mcp-endpoint")]
//! The MCP tool that writes rows (`heliosdb_insert`) fires the triggers of the
//! table it writes to.

use heliosdb_nano::mcp::call_tool;
use heliosdb_nano::{EmbeddedDatabase, Value};
use serde_json::json;

fn rows(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .iter()
        .map(|row| {
            row.values
                .iter()
                .map(|value| match value {
                    Value::Null => "NULL".to_string(),
                    Value::String(s) => s.clone(),
                    other => format!("{other}"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

fn db_with_audited_items() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().expect("in-memory db");
    for sql in [
        "CREATE TABLE items (id INT PRIMARY KEY, qty INT, note TEXT)",
        "CREATE TABLE log (line TEXT)",
        "CREATE FUNCTION checked() RETURNS TRIGGER AS $$ BEGIN \
           IF NEW.qty < 0 THEN RAISE EXCEPTION 'qty % is negative', NEW.qty; END IF; \
           NEW.note := 'stamped'; RETURN NEW; END $$ LANGUAGE plpgsql",
        "CREATE FUNCTION audit() RETURNS TRIGGER AS $$ BEGIN \
           INSERT INTO log VALUES (TG_OP || ' ' || NEW.id); RETURN NEW; END $$ LANGUAGE plpgsql",
        "CREATE TRIGGER items_checked BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION checked()",
        "CREATE TRIGGER items_audit AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit()",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    }
    db
}

#[test]
fn the_insert_tool_fires_the_triggers_of_its_table() {
    let db = db_with_audited_items();
    let out = call_tool(
        Some(&db),
        "heliosdb_insert",
        json!({"table": "items", "rows": [{"id": 1, "qty": 5}, {"id": 2, "qty": 7}]}),
    );
    assert!(!out.is_error, "{:?}", out.payload);
    assert_eq!(
        rows(&db, "SELECT id, note FROM items ORDER BY id"),
        vec!["1|stamped", "2|stamped"]
    );
    assert_eq!(
        rows(&db, "SELECT line FROM log ORDER BY line"),
        vec!["INSERT 1", "INSERT 2"]
    );
}

#[test]
fn a_trigger_exception_is_the_tools_error() {
    let db = db_with_audited_items();
    let out = call_tool(
        Some(&db),
        "heliosdb_insert",
        json!({"table": "items", "rows": [{"id": 3, "qty": -1}]}),
    );
    assert!(out.is_error, "{:?}", out.payload);
    assert!(
        out.payload.to_string().contains("qty -1 is negative"),
        "{:?}",
        out.payload
    );
    assert!(rows(&db, "SELECT id FROM items").is_empty());
    assert!(rows(&db, "SELECT line FROM log").is_empty());
}
