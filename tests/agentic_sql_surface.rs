#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::{EmbeddedDatabase, Result, Value};

// `predict` and `infer` arithmetic stand-ins were removed in favor of real
// `[ai]`-backed `embed()` and `generate()`, which refuse explicitly (`0A000`)
// when no model provider is configured.
#[test]
fn ai_sql_functions_refuse_explicitly_without_provider_and_predict_infer_are_removed() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;

    assert!(db.query("SELECT predict('sum', ARRAY[1.0, 2.5, 3.5])", &[]).is_err());
    assert!(db.query("SELECT infer('mean', ARRAY[2.0, 4.0, 6.0])", &[]).is_err());

    let embed_err = db.query("SELECT embed('hello')", &[]).unwrap_err();
    assert_eq!(embed_err.raised_sqlstate(), Some("0A000"));
    assert!(embed_err.to_string().contains("[ai] default_embedding"));

    let gen_err = db.query("SELECT generate('summarize')", &[]).unwrap_err();
    assert_eq!(gen_err.raised_sqlstate(), Some("0A000"));
    assert!(gen_err.to_string().contains("[ai] default_chat"));

    Ok(())
}

#[test]
fn self_drive_plan_returns_safe_preview_with_recommendation() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    let rows = db.query(
        "SELECT heliosdb_self_drive_plan('SELECT * FROM events WHERE tenant_id = 42')",
        &[],
    )?;
    let Value::Json(body) = &rows[0].values[0] else {
        panic!("self-drive plan should return JSON");
    };
    let json: serde_json::Value = serde_json::from_str(body).expect("valid json");
    assert_eq!(json["mode"], "preview");
    assert_eq!(json["auto_promote"], false);
    assert_eq!(json["recommendations"][0]["table"], "events");
    assert_eq!(json["recommendations"][0]["columns"][0], "tenant_id");
    Ok(())
}
