#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! The REST table route (`/rest/v1/:table`) fires the triggers of its table
//! for POST, PATCH and DELETE, and a trigger's exception fails the request.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use heliosdb_nano::api::ApiServer;
use heliosdb_nano::config::ApiConfig;
use heliosdb_nano::{EmbeddedDatabase, Value};
use std::sync::Arc;
use tower::ServiceExt;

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

fn db_with_audited_items() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("in-memory db"));
    for sql in [
        "CREATE TABLE items (id INT PRIMARY KEY, qty INT, note TEXT)",
        "CREATE TABLE log (line TEXT)",
        "CREATE FUNCTION checked() RETURNS TRIGGER AS $$ BEGIN \
           IF NEW.qty < 0 THEN RAISE EXCEPTION 'qty % is negative', NEW.qty; END IF; \
           NEW.note := 'stamped'; RETURN NEW; END $$ LANGUAGE plpgsql",
        "CREATE FUNCTION audit() RETURNS TRIGGER AS $$ BEGIN \
           IF TG_OP = 'DELETE' THEN INSERT INTO log VALUES ('D ' || OLD.id); RETURN OLD; END IF; \
           INSERT INTO log VALUES (TG_OP || ' ' || NEW.id || ' ' || NEW.qty); RETURN NEW; END $$ LANGUAGE plpgsql",
        "CREATE TRIGGER items_checked BEFORE INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION checked()",
        "CREATE TRIGGER items_audit AFTER INSERT OR UPDATE OR DELETE ON items FOR EACH ROW EXECUTE FUNCTION audit()",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    }
    db
}

async fn request(
    db: &Arc<EmbeddedDatabase>,
    method: &str,
    uri: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, String) {
    let config = ApiConfig {
        jwt_secret: heliosdb_nano::config::generate_jwt_secret(),
        jwt_secret_is_ephemeral: false,
        anon_key: None,
        service_role_key: None,
        ..ApiConfig::default()
    };
    let (server, _warnings) = ApiServer::from_config("127.0.0.1:0".parse().unwrap(), Arc::clone(db), &config);
    let builder = Request::builder().method(method).uri(uri);
    let req = match body {
        Some(json) => builder
            .header("content-type", "application/json")
            .body(Body::from(json.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let resp = server.into_router().oneshot(req).await.expect("router response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test]
async fn post_patch_and_delete_fire_the_triggers_of_the_table() {
    let db = db_with_audited_items();

    let body = serde_json::json!([{"id": 1, "qty": 5}, {"id": 2, "qty": 7}]);
    let (status, text) = request(&db, "POST", "/rest/v1/items", Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{text}");
    assert_eq!(
        rows(&db, "SELECT id, qty, note FROM items ORDER BY id"),
        vec!["1|5|stamped", "2|7|stamped"],
        "the BEFORE trigger changed what the POST stored"
    );

    let (status, text) = request(
        &db,
        "PATCH",
        "/rest/v1/items?id=eq.1",
        Some(serde_json::json!({"qty": 6})),
    )
    .await;
    assert!(status.is_success(), "{status} {text}");

    let (status, text) = request(&db, "DELETE", "/rest/v1/items?id=eq.2", None).await;
    assert!(status.is_success(), "{status} {text}");

    assert_eq!(
        rows(&db, "SELECT line FROM log ORDER BY line"),
        vec!["D 2", "INSERT 1 5", "INSERT 2 7", "UPDATE 1 6"],
        "one audit row per row each request wrote"
    );
}

#[tokio::test]
async fn a_trigger_exception_fails_the_request_and_stores_nothing() {
    let db = db_with_audited_items();
    let (status, text) = request(
        &db,
        "POST",
        "/rest/v1/items",
        Some(serde_json::json!({"id": 3, "qty": -1})),
    )
    .await;
    assert!(!status.is_success(), "{status} {text}");
    assert!(text.contains("qty -1 is negative"), "{text}");
    assert!(rows(&db, "SELECT id FROM items").is_empty());
    assert!(rows(&db, "SELECT line FROM log").is_empty());

    db.execute("INSERT INTO items VALUES (4, 1, 'x')").unwrap();
    let (status, text) = request(
        &db,
        "PATCH",
        "/rest/v1/items?id=eq.4",
        Some(serde_json::json!({"qty": -5})),
    )
    .await;
    assert!(!status.is_success(), "{status} {text}");
    assert_eq!(rows(&db, "SELECT qty FROM items WHERE id = 4"), vec!["1"]);
}
