//! End-to-end tests for OADS Wave 2 (`OADS-007`–`OADS-013`): ToolDDL + MCP auto-serving,
//! LiveBind RFC-6902 deltas, GhostBranch masking, AgentWASM fail-closed `0A000`,
//! SemCacheWire isolation + epoch invalidation, ContractSQL ephemeral rehearsal, and DataLease.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
};
use heliosdb_nano::{
    api::ApiServer,
    mcp::{handle_rpc_with_db, RpcRequest},
    Config, EmbeddedDatabase,
};
use tower::ServiceExt;

fn open_temp_db(path: &std::path::Path) -> Arc<EmbeddedDatabase> {
    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(path.to_path_buf());
    Arc::new(EmbeddedDatabase::with_config(cfg).unwrap())
}

async fn req_json(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let req = match body {
        Some(v) => Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(v.to_string()))
            .unwrap(),
        None => Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::empty())
            .unwrap(),
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 4 * 1024 * 1024).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or_else(|_| serde_json::json!({}));
    (status, json)
}

#[tokio::test]
async fn oads_wave2_007_013_full_stack() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_temp_db(dir.path());
    db.execute("CREATE TABLE users (id INT PRIMARY KEY, email TEXT)")
        .unwrap();
    db.execute("INSERT INTO users VALUES (1, 'alice@example.com')")
        .unwrap();
    let app = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db)).into_router();

    // OADS-007 ToolDDL + MCP tools/list & tools/call auto-serving + TD001 read-only guard.
    let (st, tool) = req_json(
        &app,
        "POST",
        "/v1/toolddl/tools",
        Some(serde_json::json!({"name": "get_users", "source_object": "users", "description": "list users", "read_only": true})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tool["name"], "get_users");
    let (st, inv) = req_json(
        &app,
        "POST",
        "/v1/toolddl/tools/get_users/invoke",
        Some(serde_json::json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(inv["row_count"], 1);
    let (st, td_err) = req_json(
        &app,
        "POST",
        "/v1/toolddl/tools/get_users/invoke",
        Some(serde_json::json!({"sql": "DELETE FROM users WHERE id = 1"})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(td_err["code"], "TD001");

    let list_rpc = handle_rpc_with_db(
        &db,
        RpcRequest {
            jsonrpc: "2.0".into(),
            id: Some(serde_json::json!(1)),
            method: "tools/list".into(),
            params: serde_json::json!({}),
        },
    );
    assert!(list_rpc.result.unwrap().to_string().contains("get_users"));
    let call_rpc = handle_rpc_with_db(
        &db,
        RpcRequest {
            jsonrpc: "2.0".into(),
            id: Some(serde_json::json!(2)),
            method: "tools/call".into(),
            params: serde_json::json!({"name": "get_users", "arguments": {}}),
        },
    );
    assert!(call_rpc.result.unwrap().to_string().contains("alice@example.com"));

    // OADS-008 LiveBind: RFC-6902 diff detects newly inserted row.
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/livebind/bindings",
        Some(serde_json::json!({"name": "users_feed", "query_sql": "SELECT id, email FROM users ORDER BY id", "target_channel": "ch1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    db.execute("INSERT INTO users VALUES (2, 'bob@example.com')").unwrap();
    let (st, poll) = req_json(&app, "POST", "/v1/livebind/bindings/users_feed/poll", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(poll["version"], 2);
    assert_eq!(poll["patches"][0]["op"], "add");

    // OADS-009 GhostBranch: deterministic synthetic masking hides plaintext email.
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/ghostbranch/branches",
        Some(serde_json::json!({"name": "ghost_u", "parent": "main", "masks": [{"table": "users", "column": "email", "kind": "SYNTHETIC"}]})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, gq) = req_json(
        &app,
        "POST",
        "/v1/ghostbranch/branches/ghost_u/query",
        Some(serde_json::json!({"sql": "SELECT id, email FROM users WHERE id = 1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let masked = gq["rows"][0][1].as_str().unwrap();
    assert!(masked.ends_with("@example.invalid"));
    assert!(!masked.contains("alice"));

    // OADS-010 AgentWASM: bad magic -> 403/AW001; valid header -> stored; exec -> 501/0A000.
    let (st, aw_err) = req_json(
        &app,
        "POST",
        "/v1/agentwasm/functions",
        Some(serde_json::json!({"name": "bad_w", "wasm_hex": "deadbeef00000000", "fuel_limit": 100})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(aw_err["code"], "AW001");
    let (st, wrec) = req_json(
        &app,
        "POST",
        "/v1/agentwasm/functions",
        Some(serde_json::json!({"name": "ok_w", "wasm_hex": "0061736d01000000", "fuel_limit": 1000})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(wrec["digest"].as_str().unwrap().starts_with("sha256:"));
    let (st, ex_err) = req_json(&app, "POST", "/v1/agentwasm/functions/ok_w/exec", None).await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(ex_err["code"], "0A000");

    // OADS-011 SemCacheWire: tenant isolation + epoch invalidation on write.
    let (st, put) = req_json(
        &app,
        "POST",
        "/v1/semcache/put",
        Some(serde_json::json!({"role": "agent", "tenant_id": "t1", "query": "list active users", "response": "alice"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(put["status"], "cached");
    let (st, hit) = req_json(
        &app,
        "POST",
        "/v1/semcache/get",
        Some(serde_json::json!({"role": "agent", "tenant_id": "t1", "query": "list active users"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(hit["hit"], true);
    let (st, miss_other_tenant) = req_json(
        &app,
        "POST",
        "/v1/semcache/get",
        Some(serde_json::json!({"role": "agent", "tenant_id": "t2", "query": "list active users"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(miss_other_tenant["hit"], false);
    db.execute("INSERT INTO users VALUES (3, 'carol@example.com')").unwrap();
    let (st, miss_after_write) = req_json(
        &app,
        "POST",
        "/v1/semcache/get",
        Some(serde_json::json!({"role": "agent", "tenant_id": "t1", "query": "list active users"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(miss_after_write["hit"], false);

    // OADS-012 ContractSQL: ephemeral DDL rehearsal blocks dropping required column (422/CS001).
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/contractsql/contracts",
        Some(serde_json::json!({"name": "users_v1", "version": 1, "table": "users", "required_columns": ["id", "email"]})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, cs_err) = req_json(
        &app,
        "POST",
        "/v1/contractsql/validate",
        Some(serde_json::json!({"table": "users", "ddl_sql": "ALTER TABLE users DROP COLUMN email"})),
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(cs_err["code"], "CS001");
    let (st, cs_ok) = req_json(
        &app,
        "POST",
        "/v1/contractsql/validate",
        Some(serde_json::json!({"table": "users", "ddl_sql": "ALTER TABLE users ADD COLUMN note TEXT"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cs_ok["valid"], true);

    // OADS-013 DataLease: enforces allowlist, row cap, and revocation (403/DL001).
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/datalease/leases",
        Some(serde_json::json!({"lease_id": "l1", "principal": "bot", "tables": ["users"], "max_rows": 10, "ttl_secs": 60})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/datalease/check",
        Some(serde_json::json!({"lease_id": "l1", "table": "users", "requested_rows": 5})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, dl_err) = req_json(
        &app,
        "POST",
        "/v1/datalease/check",
        Some(serde_json::json!({"lease_id": "l1", "table": "users", "requested_rows": 50})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(dl_err["code"], "DL001");
    let (st, _) = req_json(&app, "POST", "/v1/datalease/leases/l1/revoke", None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, dl_rev) = req_json(
        &app,
        "POST",
        "/v1/datalease/check",
        Some(serde_json::json!({"lease_id": "l1", "table": "users", "requested_rows": 1})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(dl_rev["code"], "DL001");
}
