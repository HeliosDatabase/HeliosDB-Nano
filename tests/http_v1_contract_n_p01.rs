#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

//! Frozen shared SQL-over-HTTP contract (`N-P01`, Option B decided 2026-12-20):
//! `/v1/{branches,databases}/:name/{query,execute}` share identical JSON
//! request/response/error envelopes across Nano, Lite, and Full.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use heliosdb_nano::api::routes::v1_routes;
use heliosdb_nano::api::server::AppState;
use heliosdb_nano::EmbeddedDatabase;
use serde_json::{json, Value};
use tower::ServiceExt;

fn test_router(db: Arc<EmbeddedDatabase>) -> axum::Router<()> {
    let state = AppState {
        db,
        query_registry: Arc::new(heliosdb_nano::compute::QueryRegistry::new()),
        auth_bridge: None,
        oauth_registry: None,
        change_notifier: None,
    };
    v1_routes().with_state(state)
}

async fn post_json(router: axum::Router<()>, uri: &str, payload: Value) -> (StatusCode, Value) {
    let resp = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    let body: Value =
        serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }));
    (status, body)
}

#[tokio::test]
async fn v1_databases_and_branches_share_frozen_json_contract_and_isolation() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 'main_row')").unwrap();
    db.execute("CREATE BRANCH feat AS OF NOW").unwrap();

    // Execute via /v1/branches/feat/execute
    let (st, exec_body) = post_json(
        test_router(Arc::clone(&db)),
        "/branches/feat/execute",
        json!({ "sql": "INSERT INTO items VALUES (2, 'feat_row')" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{exec_body}");
    for key in ["statement_type", "affected_rows", "execution_time_ms"] {
        assert!(
            exec_body.get(key).is_some(),
            "missing {key} in ExecuteResponse: {exec_body}"
        );
    }
    assert_eq!(exec_body["affected_rows"], 1);

    // Query main via /v1/databases/heliosdb/query — must NOT see feat_row
    let (st, db_q) = post_json(
        test_router(Arc::clone(&db)),
        "/databases/heliosdb/query",
        json!({ "sql": "SELECT id, name FROM items ORDER BY id" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{db_q}");
    for key in ["columns", "column_types", "rows", "row_count", "execution_time_ms"] {
        assert!(db_q.get(key).is_some(), "missing {key} in QueryResponse: {db_q}");
    }
    assert_eq!(db_q["row_count"], 1, "main must remain isolated from feat: {db_q}");

    // Query branch via /v1/branches/feat/query — MUST match exact keys and see both rows
    let (st, br_q) = post_json(
        test_router(Arc::clone(&db)),
        "/branches/feat/query",
        json!({ "sql": "SELECT id, name FROM items ORDER BY id" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{br_q}");
    for key in ["columns", "column_types", "rows", "row_count", "execution_time_ms"] {
        assert!(br_q.get(key).is_some(), "missing {key} in branch QueryResponse: {br_q}");
    }
    assert_eq!(br_q["row_count"], 2, "feat must see both rows: {br_q}");

    // Execute via /v1/databases/default/execute — must see identical schema
    let (st, db_exec) = post_json(
        test_router(Arc::clone(&db)),
        "/databases/default/execute",
        json!({ "sql": "INSERT INTO items VALUES (3, 'db_row')" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{db_exec}");
    assert_eq!(db_exec["affected_rows"], 1);

    // Unknown branch/database error envelope pins ApiError contract fields
    let (st, err_body) = post_json(
        test_router(Arc::clone(&db)),
        "/branches/no_such_branch/query",
        json!({ "sql": "SELECT 1" }),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "{err_body}");
    assert!(err_body.get("error").is_some(), "missing error in ApiError: {err_body}");
    assert!(
        err_body.get("message").is_some(),
        "missing message in ApiError: {err_body}"
    );
}
