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
        None => Request::builder().method(method).uri(uri).body(Body::empty()).unwrap(),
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
    db.execute("INSERT INTO users VALUES (1, 'alice@example.com')").unwrap();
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
        Some(
            serde_json::json!({"role": "agent", "tenant_id": "t1", "query": "list active users", "response": "alice"}),
        ),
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

    // OADS-007: SKILL.md emitter lists registered tools.
    let skill_req = Request::builder()
        .method("GET")
        .uri("/v1/toolddl/skills.md")
        .body(Body::empty())
        .unwrap();
    let skill_resp = app.clone().oneshot(skill_req).await.unwrap();
    assert_eq!(skill_resp.status(), StatusCode::OK);
    let skill_md = String::from_utf8(to_bytes(skill_resp.into_body(), 1024 * 1024).await.unwrap().to_vec()).unwrap();
    assert!(skill_md.contains("get_users"));

    // OADS-008: LiveBind delta event history persisted.
    let (st, evs) = req_json(&app, "GET", "/v1/livebind/bindings/users_feed/events", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(evs.as_array().unwrap().len(), 1);

    // OADS-009: GhostBranch one-way merge barrier + masked .ghost export.
    let merge_err = db.execute("MERGE BRANCH ghost_u INTO main").unwrap_err().to_string();
    assert!(merge_err.contains("GB001"), "expected GB001, got {merge_err}");
    let (st, gexp) = req_json(
        &app,
        "POST",
        "/v1/ghostbranch/branches/ghost_u/export",
        Some(serde_json::json!({"table": "users"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(gexp["magic"], "OADSGHST");
    assert!(gexp["digest"].as_str().unwrap().starts_with("sha256:"));

    // OADS-011: SemCacheWire embedding cosine similarity hit vs miss.
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/semcache/put",
        Some(serde_json::json!({
            "role": "agent",
            "tenant_id": "t_vec",
            "query": "revenue forecast",
            "response": "42M",
            "embedding": [1.0, 0.0]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, v_hit) = req_json(
        &app,
        "POST",
        "/v1/semcache/get",
        Some(serde_json::json!({
            "role": "agent",
            "tenant_id": "t_vec",
            "query": "completely different wording",
            "embedding": [0.99, 0.05]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v_hit["hit"], true);

    // OADS-012: code-graph AST guard blocks dropping column referenced in indexed source.
    #[cfg(feature = "code-graph")]
    {
        db.execute("CREATE TABLE _hdb_code_files (node_id BIGINT PRIMARY KEY, path TEXT)")
            .unwrap();
        db.execute("CREATE TABLE _hdb_code_symbols (node_id BIGINT PRIMARY KEY, file_id BIGINT, name TEXT, qualified TEXT, kind TEXT, line_start INT, signature TEXT)")
            .unwrap();
        db.execute("CREATE TABLE _hdb_code_symbol_refs (file_id BIGINT, from_symbol BIGINT, to_symbol BIGINT, line INT, kind TEXT)")
            .unwrap();
        db.execute("INSERT INTO _hdb_code_files VALUES (1, 'src/billing.rs')")
            .unwrap();
        db.execute(
            "INSERT INTO _hdb_code_symbols VALUES (10, 1, 'email', 'users.email', 'field', 12, 'email: String')",
        )
        .unwrap();
        db.execute("INSERT INTO _hdb_code_symbol_refs VALUES (1, NULL, 10, 42, 'read')")
            .unwrap();
        db.execute("CREATE TABLE ast_tbl (id INT PRIMARY KEY, email TEXT)")
            .unwrap();
        let (st, ast_err) = req_json(
            &app,
            "POST",
            "/v1/contractsql/validate",
            Some(serde_json::json!({"table": "ast_tbl", "ddl_sql": "ALTER TABLE ast_tbl DROP COLUMN email"})),
        )
        .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "ast_err={ast_err}");
        assert_eq!(ast_err["code"], "CS001", "ast_err={ast_err}");
        assert!(
            ast_err["message"]
                .as_str()
                .unwrap_or("")
                .contains("code-graph AST guard"),
            "ast_err={ast_err}"
        );
    }

    // OADS-013: Leased SQL execution enforces allowlist and max_rows.
    let (st, _) = req_json(
        &app,
        "POST",
        "/v1/datalease/leases",
        Some(serde_json::json!({"lease_id": "l_exec", "principal": "bot", "tables": ["users"], "max_rows": 2, "ttl_secs": 60})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, le_ok) = req_json(
        &app,
        "POST",
        "/v1/datalease/leases/l_exec/execute",
        Some(serde_json::json!({"table": "users", "sql": "SELECT id FROM users LIMIT 2"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(le_ok["row_count"], 2);
    let (st, le_cap) = req_json(
        &app,
        "POST",
        "/v1/datalease/leases/l_exec/execute",
        Some(serde_json::json!({"table": "users", "sql": "SELECT id FROM users"})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(le_cap["code"], "DL001");
}

async fn assert_ghost_query_gb001(app: &axum::Router, branch: &str, sql: &str) {
    let (st, err) = req_json(
        app,
        "POST",
        &format!("/v1/ghostbranch/branches/{branch}/query"),
        Some(serde_json::json!({"sql": sql})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{sql} -> {err}");
    assert_eq!(err["code"], "GB001", "{sql} -> {err}");
}

async fn assert_ghost_query_masked_ok(app: &axum::Router, branch: &str, sql: &str) {
    let (st, resp) = req_json(
        app,
        "POST",
        &format!("/v1/ghostbranch/branches/{branch}/query"),
        Some(serde_json::json!({"sql": sql})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{sql} -> {resp}");
    assert!(
        !resp.to_string().contains("secret@corp.com"),
        "{sql} leaked PII: {resp}"
    );
}

#[tokio::test]
async fn oads_ghostbranch_d5_fail_closed_masking_and_unmasked_endpoints() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_temp_db(dir.path());
    db.execute("CREATE TABLE customers (id INT PRIMARY KEY, email TEXT, ssn TEXT)").unwrap();
    db.execute("INSERT INTO customers VALUES (1, 'secret@corp.com', '123-45-6789')").unwrap();
    db.execute("CREATE TABLE other_tbl (id INT PRIMARY KEY, email TEXT)").unwrap();
    db.execute("INSERT INTO other_tbl VALUES (1, 'leak@corp.com')").unwrap();
    let app = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db)).into_router();

    let (st, empty_gb) = req_json(
        &app,
        "POST",
        "/v1/ghostbranch/branches",
        Some(serde_json::json!({"name": "gb_empty", "parent": "main", "masks": []})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{empty_gb}");
    assert_eq!(empty_gb["code"], "GB001", "{empty_gb}");

    let (st, ok_gb) = req_json(
        &app,
        "POST",
        "/v1/ghostbranch/branches",
        Some(serde_json::json!({
            "name": "gb_d5",
            "parent": "main",
            "masks": [
                {"table": "customers", "column": "email", "kind": "REDACT"},
                {"table": "customers", "column": "ssn", "kind": "REDACT"}
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ok_gb}");

    for ok_sql in [
        "SELECT id, email FROM customers",
        "SELECT id, email FROM customers WHERE id = 1",
        "SELECT id, email FROM customers ORDER BY id ASC LIMIT 5",
        "SELECT DISTINCT id FROM customers",
        "SELECT count(*) FROM customers WHERE id = 1",
        "SELECT email AS e FROM customers",
        "SELECT email AS id FROM customers",
    ] {
        assert_ghost_query_masked_ok(&app, "gb_d5", ok_sql).await;
    }

    for bypass_sql in [
        "SELECT substr(email, 1, 50) FROM customers",
        "SELECT email || '' FROM customers",
        "SELECT c.email FROM customers c JOIN customers c2 ON c.id = c2.id",
        "WITH cte AS (SELECT email FROM customers) SELECT email FROM cte",
        "SELECT id FROM customers WHERE email = 'secret@corp.com'",
        "SELECT id FROM customers WHERE email LIKE 's%'",
        "SELECT id FROM customers WHERE substr(email, 1, 1) = 's'",
        "SELECT count(*) FROM customers WHERE ssn = '123-45-6789'",
        "SELECT id FROM customers WHERE customers.email = 'secret@corp.com'",
        "SELECT id FROM customers WHERE EXISTS (SELECT 1 FROM other_tbl)",
        "SELECT id FROM customers WHERE id IN (SELECT id FROM other_tbl)",
        "SELECT id FROM customers ORDER BY email ASC",
        "SELECT email AS sort_k, id FROM customers ORDER BY sort_k",
        "SELECT email AS id FROM customers ORDER BY id",
        "SELECT id, email FROM customers ORDER BY 2",
        "SELECT * FROM customers ORDER BY 2",
        "SELECT id FROM customers GROUP BY id, email",
        "SELECT id FROM customers GROUP BY id HAVING email LIKE 's%'",
        "SELECT DISTINCT email FROM customers",
        "SELECT * FROM hdb_branch_diff('gb_d5', 'main')",
    ] {
        assert_ghost_query_gb001(&app, "gb_d5", bypass_sql).await;
    }

    let (st, exp_err) = req_json(
        &app,
        "POST",
        "/v1/ghostbranch/branches/gb_d5/export",
        Some(serde_json::json!({"table": "other_tbl"})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{exp_err}");
    assert_eq!(exp_err["code"], "GB001", "{exp_err}");

    let (st, clone_http) = req_json(
        &app,
        "POST",
        "/v1/branches",
        Some(serde_json::json!({"name": "gb_clone", "parent": "gb_d5"})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{clone_http}");
    assert_eq!(clone_http["code"], "GB001", "{clone_http}");
    assert!(db.execute("CREATE BRANCH gb_clone_sql FROM gb_d5").unwrap_err().to_string().contains("[GB001]"));
}

#[tokio::test]
async fn oads_ghostbranch_d5_blocks_unmasked_endpoints_and_sql_diff_tvfs() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_temp_db(dir.path());
    db.execute("CREATE TABLE customers (id INT PRIMARY KEY, email TEXT)")
        .unwrap();
    db.execute("INSERT INTO customers VALUES (1, 'secret@corp.com')")
        .unwrap();
    db.execute("CREATE BRANCH dev").unwrap();
    let app = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db)).into_router();

    for (gb_name, parent) in [("gb_d5", "main"), ("gb_from_dev", "dev")] {
        let (st, ok_gb) = req_json(
            &app,
            "POST",
            "/v1/ghostbranch/branches",
            Some(serde_json::json!({
                "name": gb_name,
                "parent": parent,
                "masks": [{"table": "customers", "column": "email", "kind": "REDACT"}]
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{ok_gb}");
    }

    for (method, uri, body) in [
        ("POST", "/v1/branches/gb_d5/query", Some(serde_json::json!({"sql": "SELECT email FROM customers"}))),
        ("GET", "/v1/gb_d5/tables/customers/data", None),
        ("GET", "/v1/branches/gb_d5/diff", None),
    ] {
        let (st, resp) = req_json(&app, method, uri, body).await;
        assert_eq!(st, StatusCode::FORBIDDEN, "{method} {uri} -> {resp}");
        assert_eq!(resp["code"], "GB001", "{method} {uri} -> {resp}");
    }

    let gql_req = Request::builder()
        .method("POST")
        .uri("/graphql/v1")
        .header("content-type", "application/json")
        .header("X-Helios-Branch", "gb_d5")
        .body(Body::from(
            serde_json::json!({"query": "{ customers { id email } }"}).to_string(),
        ))
        .unwrap();
    let gql_resp = app.clone().oneshot(gql_req).await.unwrap();
    assert!(matches!(gql_resp.status(), StatusCode::BAD_REQUEST | StatusCode::FORBIDDEN));
    let gql_bytes = to_bytes(gql_resp.into_body(), 1024 * 1024).await.unwrap();
    assert!(String::from_utf8_lossy(&gql_bytes).contains("GB001"));

    for tvf_sql in [
        "SELECT * FROM hdb_branch_diff('gb_d5', 'main')",
        "SELECT * FROM hdb_branch_diff_summary('gb_d5', 'main')",
        "SELECT * FROM hdb_branch_schema_diff('gb_d5', 'main')",
        "SELECT * FROM hdb_branch_patch('gb_d5', 'main')",
        "SELECT * FROM hdb_branch_conflicts('gb_d5', 'main')",
        "SELECT * FROM pg_compare_branches('gb_d5', 'main')",
        "SELECT * FROM hdb_branch_diff('gb_from_dev', 'main')",
        "SELECT * FROM hdb_branch_diff('gb_from_dev AS OF NOW', 'main')",
    ] {
        let err = db.query_params(tvf_sql, &[]).unwrap_err().to_string();
        assert!(err.contains("[GB001]"), "{tvf_sql} -> {err}");
    }

    let use_err = db.execute("USE BRANCH gb_d5").unwrap_err().to_string();
    assert!(use_err.contains("[GB001]"), "{use_err}");
}

async fn assert_ghost_branch_local_base_table_ok(app: &axum::Router, db: &EmbeddedDatabase) {
    db.execute("CREATE BRANCH dev").unwrap();
    db.execute("USE BRANCH dev").unwrap();
    db.execute("CREATE TABLE branch_pii (id INT PRIMARY KEY, email TEXT)")
        .unwrap();
    db.execute("INSERT INTO branch_pii VALUES (1, 'branch@corp.internal')")
        .unwrap();
    db.execute("USE BRANCH main").unwrap();

    let (st, dev_gb) = req_json(
        app,
        "POST",
        "/v1/ghostbranch/branches",
        Some(serde_json::json!({
            "name": "gb_dev",
            "parent": "dev",
            "masks": [{"table": "*", "column": "email", "kind": "REDACT"}]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{dev_gb}");
    let (st, dev_q) = req_json(
        app,
        "POST",
        "/v1/ghostbranch/branches/gb_dev/query",
        Some(serde_json::json!({"sql": "SELECT id, email FROM branch_pii"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{dev_q}");
    assert!(!dev_q.to_string().contains("branch@corp.internal"), "{dev_q}");
}

#[tokio::test]
async fn oads_ghostbranch_d5_blocks_views_matviews_and_system_relations() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_temp_db(dir.path());
    db.execute("CREATE TABLE pii_users (id INT PRIMARY KEY, email TEXT, ssn TEXT)")
        .unwrap();
    db.execute("INSERT INTO pii_users VALUES (1, 'zoe@corp.internal', '999-00-0001')")
        .unwrap();
    db.execute("CREATE VIEW v_pii AS SELECT id, email AS e FROM pii_users")
        .unwrap();
    db.execute("CREATE VIEW \"V_PII_QUOTED\" AS SELECT id, email AS e FROM pii_users")
        .unwrap();
    db.execute("CREATE MATERIALIZED VIEW mv_pii AS SELECT id, email AS e FROM pii_users")
        .unwrap();
    db.execute("REFRESH MATERIALIZED VIEW mv_pii").unwrap();
    let app = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db)).into_router();

    let (st, ok_gb) = req_json(
        &app,
        "POST",
        "/v1/ghostbranch/branches",
        Some(serde_json::json!({
            "name": "gb_wild",
            "parent": "main",
            "masks": [{"table": "*", "column": "email", "kind": "REDACT"}]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ok_gb}");

    let (st, ok_q) = req_json(
        &app,
        "POST",
        "/v1/ghostbranch/branches/gb_wild/query",
        Some(serde_json::json!({"sql": "SELECT id, email FROM pii_users"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ok_q}");
    assert!(!ok_q.to_string().contains("zoe@corp.internal"), "{ok_q}");

    for blocked_sql in [
        "SELECT id, e FROM v_pii",
        "SELECT id FROM v_pii WHERE e LIKE 'z%'",
        "SELECT id, e FROM V_PII",
        "SELECT id, e FROM public.v_pii",
        "SELECT id, e FROM \"Public\".\"v_pii\"",
        "SELECT id, e FROM other_schema.v_pii",
        "SELECT id, e FROM \"V_PII_QUOTED\"",
        "SELECT id, e FROM mv_pii",
        "SELECT * FROM __mv_mv_pii",
        "SELECT viewname, definition FROM pg_views",
        "SELECT viewname, definition FROM pg_catalog.pg_views",
        "SELECT viewname, definition FROM \"PG_CATALOG\".\"PG_VIEWS\"",
        "SELECT tablename FROM pg_tables",
        "SELECT table_name FROM information_schema.tables",
        "SELECT table_name FROM \"information_schema\".\"TABLES\"",
        "SELECT * FROM hdb_branches",
        "SELECT * FROM sqlite_master",
    ] {
        assert_ghost_query_gb001(&app, "gb_wild", blocked_sql).await;
    }

    for blocked_tbl in ["v_pii", "mv_pii", "__mv_mv_pii", "pg_views"] {
        let (st, exp_err) = req_json(
            &app,
            "POST",
            "/v1/ghostbranch/branches/gb_wild/export",
            Some(serde_json::json!({"table": blocked_tbl})),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{blocked_tbl} -> {exp_err}");
        assert_eq!(exp_err["code"], "GB001", "{blocked_tbl} -> {exp_err}");
    }

    assert_ghost_branch_local_base_table_ok(&app, &db).await;
}
