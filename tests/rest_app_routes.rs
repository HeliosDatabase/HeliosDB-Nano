#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use axum::{
    body::Body,
    http::{Request, StatusCode},
    routing::post,
    Json, Router,
};
use base64::Engine as _;
use heliosdb_nano::{
    api::{attach_http_auth, ApiServer, HttpAuthPolicy},
    config::Config,
    privileges,
    protocol::postgres::{AuthManager, AuthMethod, InMemoryPasswordStore, PasswordStore, SharedPasswordStore},
    EmbeddedDatabase,
};
use serde_json::{json, Value as JsonValue};
use std::net::SocketAddr;
use std::sync::Arc;
use tower::ServiceExt;

async fn start_mock_ai() -> SocketAddr {
    let app = Router::new()
        .route(
            "/v1/embeddings",
            post(|Json(body): Json<JsonValue>| async move {
                let inputs: Vec<String> = match &body["input"] {
                    JsonValue::String(s) => vec![s.clone()],
                    JsonValue::Array(arr) => arr.iter().filter_map(|v| v.as_str().map(ToString::to_string)).collect(),
                    _ => vec![String::new()],
                };
                let data: Vec<JsonValue> = inputs
                    .iter()
                    .enumerate()
                    .map(|(idx, t)| {
                        let v = if t.to_lowercase().contains("orbit") {
                            vec![1.0, 0.0, 0.0]
                        } else {
                            vec![0.0, 1.0, 0.0]
                        };
                        json!({ "object": "embedding", "index": idx, "embedding": v })
                    })
                    .collect();
                (
                    StatusCode::OK,
                    Json(json!({
                        "object": "list",
                        "data": data,
                        "model": "mock-embed",
                        "usage": { "prompt_tokens": 4, "total_tokens": 4 }
                    })),
                )
            }),
        )
        .route(
            "/v1/chat/completions",
            post(|Json(body): Json<JsonValue>| async move {
                let text = serde_json::to_string(&body["messages"]).unwrap_or_default();
                (
                    StatusCode::OK,
                    Json(json!({
                        "id": "chatcmpl-1",
                        "object": "chat.completion",
                        "model": "mock-chat",
                        "choices": [{
                            "index": 0,
                            "message": { "role": "assistant", "content": format!("reply:{text}") },
                            "finish_reason": "stop"
                        }],
                        "usage": { "prompt_tokens": 10, "completion_tokens": 6, "total_tokens": 16 }
                    })),
                )
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

fn build_gated_router(db: &Arc<EmbeddedDatabase>, users: &[(&str, &str)]) -> Router {
    let api = ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(db)).into_router();
    let gated = privileges::request::attach_role_gate(api, Arc::clone(db));
    let mut store = InMemoryPasswordStore::new();
    for (u, p) in users {
        store.add_user(*u, *p).unwrap();
    }
    let mgr = AuthManager::with_password_store(AuthMethod::ScramSha256, SharedPasswordStore::new(store));
    let policy = Arc::new(HttpAuthPolicy::from_auth_manager(Some(Arc::new(mgr)), None, false));
    attach_http_auth(gated, policy)
}

async fn send_json(
    router: &Router,
    user_pw: Option<(&str, &str)>,
    method: &str,
    uri: &str,
    body: Option<JsonValue>,
) -> (StatusCode, JsonValue) {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some((u, p)) = user_pw {
        let token = base64::engine::general_purpose::STANDARD.encode(format!("{u}:{p}"));
        req = req.header("authorization", format!("Basic {token}"));
    }
    let bytes = match body {
        Some(v) => {
            req = req.header("content-type", "application/json");
            serde_json::to_vec(&v).unwrap()
        }
        None => Vec::new(),
    };
    let resp = router
        .clone()
        .oneshot(req.body(Body::from(bytes)).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let raw = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    let parsed =
        serde_json::from_slice(&raw).unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&raw).to_string() }));
    (status, parsed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn documents_and_agents_persist_in_hdb_app_with_role_grants_rls_and_pagination() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE ROLE alice LOGIN PASSWORD 'pw'").unwrap();
    db.execute("CREATE ROLE bob LOGIN PASSWORD 'pw'").unwrap();
    db.execute("CREATE ROLE outsider LOGIN PASSWORD 'pw'").unwrap();

    let router = build_gated_router(
        &db,
        &[("postgres", "pw"), ("alice", "pw"), ("bob", "pw"), ("outsider", "pw")],
    );

    // Outsider has no grants on hdb_app -> 403 Forbidden in unified ApiError shape!
    let (st_out, err_out) = send_json(&router, Some(("outsider", "pw")), "GET", "/v1/documents/", None).await;
    assert_eq!(st_out, StatusCode::FORBIDDEN, "{err_out:?}");
    assert!(err_out.get("error").is_some() && err_out.get("message").is_some());

    // Grant hdb_app table privileges + enable owner RLS on documents and agent_sessions!
    db.execute("GRANT USAGE ON SCHEMA hdb_app TO alice, bob").unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON hdb_app.documents TO alice, bob")
        .unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON hdb_app.document_chunks TO alice, bob")
        .unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON hdb_app.agent_sessions TO alice, bob")
        .unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON hdb_app.agent_messages TO alice, bob")
        .unwrap();
    db.execute("ALTER TABLE hdb_app.documents ENABLE ROW LEVEL SECURITY")
        .unwrap();
    db.execute(
        "CREATE POLICY app_docs_owner ON hdb_app.documents FOR ALL USING (owner = current_user) WITH CHECK (owner = current_user)",
    )
    .unwrap();
    db.execute("ALTER TABLE hdb_app.agent_sessions ENABLE ROW LEVEL SECURITY")
        .unwrap();
    db.execute(
        "CREATE POLICY app_sess_owner ON hdb_app.agent_sessions FOR ALL USING (owner = current_user) WITH CHECK (owner = current_user)",
    )
    .unwrap();

    // Alice creates 3 documents, chunks one, searches, and paginates.
    let (st_c1, doc1) = send_json(
        &router,
        Some(("alice", "pw")),
        "POST",
        "/v1/documents/",
        Some(
            json!({ "content": "HeliosDB orbital telemetry manual section one. Section two details.", "embed": false }),
        ),
    )
    .await;
    assert!(st_c1.is_success(), "{st_c1}: {doc1:?}");
    let doc1_id = doc1["id"].as_str().unwrap().to_string();
    assert_ne!(doc1_id, "document_id", "must persist a real ID, not stub literal");

    let (st_batch, batch_res) = send_json(
        &router,
        Some(("alice", "pw")),
        "POST",
        "/v1/documents/batch",
        Some(json!({
            "documents": [
                { "content": "Second document about Consensus", "embed": false },
                { "content": "Third document about orbital navigation", "embed": false }
            ]
        })),
    )
    .await;
    assert!(st_batch.is_success(), "{st_batch}: {batch_res:?}");

    // Pagination (`limit=2&offset=0` vs `limit=2&offset=2`).
    let (st_p1, page1) = send_json(
        &router,
        Some(("alice", "pw")),
        "GET",
        "/v1/documents/?limit=2&offset=0",
        None,
    )
    .await;
    assert_eq!(st_p1, StatusCode::OK);
    assert_eq!(page1["documents"].as_array().unwrap().len(), 2);

    let (st_p2, page2) = send_json(
        &router,
        Some(("alice", "pw")),
        "GET",
        "/v1/documents/?limit=2&offset=2",
        None,
    )
    .await;
    assert_eq!(st_p2, StatusCode::OK);
    assert_eq!(page2["documents"].as_array().unwrap().len(), 1);

    // Bob sees 0 documents due to RLS!
    let (st_bob_list, bob_docs) = send_json(&router, Some(("bob", "pw")), "GET", "/v1/documents/", None).await;
    assert_eq!(st_bob_list, StatusCode::OK);
    assert_eq!(bob_docs["documents"].as_array().unwrap().len(), 0);
    let (st_bob_get, _) = send_json(
        &router,
        Some(("bob", "pw")),
        "GET",
        &format!("/v1/documents/{doc1_id}"),
        None,
    )
    .await;
    assert_eq!(st_bob_get, StatusCode::NOT_FOUND);

    // Chunking & searching Alice's documents.
    let (st_chk, chk_res) = send_json(
        &router,
        Some(("alice", "pw")),
        "POST",
        &format!("/v1/documents/{doc1_id}/chunk"),
        Some(json!({ "config": { "chunk_size": 32, "overlap": 4 }, "embed": false })),
    )
    .await;
    assert_eq!(st_chk, StatusCode::OK, "{chk_res:?}");
    assert!(!chk_res["chunks"].as_array().unwrap().is_empty());
    assert!(!chk_res["chunks"][0]["content"].as_str().unwrap().is_empty());

    let (st_srch, srch_res) = send_json(
        &router,
        Some(("alice", "pw")),
        "POST",
        "/v1/documents/search",
        Some(json!({ "query": "orbital", "highlight": true })),
    )
    .await;
    assert_eq!(st_srch, StatusCode::OK, "{srch_res:?}");
    assert!(!srch_res["results"].as_array().unwrap().is_empty());

    // Agent sessions + messages + context + fork + clear.
    let (st_s, sess) = send_json(
        &router,
        Some(("alice", "pw")),
        "POST",
        "/v1/agents/memory",
        Some(json!({ "session_id": "s-alice-1" })),
    )
    .await;
    assert!(st_s.is_success(), "{st_s}: {sess:?}");

    let (st_m, _) = send_json(
        &router,
        Some(("alice", "pw")),
        "POST",
        "/v1/agents/memory/s-alice-1/add",
        Some(json!({ "role": "user", "content": "Remember code 7749" })),
    )
    .await;
    assert!(st_m.is_success());

    let (st_ctx, ctx_res) = send_json(
        &router,
        Some(("alice", "pw")),
        "POST",
        "/v1/agents/memory/s-alice-1/context",
        Some(json!({ "max_tokens": 200 })),
    )
    .await;
    assert_eq!(st_ctx, StatusCode::OK);
    assert!(!ctx_res["messages"].as_array().unwrap().is_empty());

    let (st_fork, fork_res) = send_json(
        &router,
        Some(("alice", "pw")),
        "POST",
        "/v1/agents/memory/s-alice-1/fork",
        Some(json!({ "new_session_id": "s-alice-fork" })),
    )
    .await;
    assert!(st_fork.is_success(), "{fork_res:?}");

    // Bob cannot read Alice's session due to RLS.
    let (st_bob_sess, _) = send_json(&router, Some(("bob", "pw")), "GET", "/v1/agents/memory/s-alice-1", None).await;
    assert_eq!(st_bob_sess, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chat_schema_and_deleted_routes_behave_honestly() {
    // 1. Unconfigured provider -> 422 (never 200 empty stub or 500!).
    let unconf_db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let unconf_router = ApiServer::new("127.0.0.1:0".parse().unwrap(), unconf_db).into_router();
    let (st_unconf, body_unconf) = send_json(
        &unconf_router,
        None,
        "POST",
        "/v1/chat/completions",
        Some(json!({ "messages": [{ "role": "user", "content": "hi" }] })),
    )
    .await;
    assert_eq!(st_unconf, StatusCode::UNPROCESSABLE_ENTITY, "{body_unconf:?}");
    assert!(body_unconf["message"].as_str().unwrap().contains("[ai] default_chat"));

    // 2. Removed pretend routes answer 404 Not Found!
    for removed in [
        "/v1/schema/generate",
        "/v1/schema/optimize",
        "/v1/schema/infer/file",
        "/v1/schema/templates",
        "/v1/schema/templates/instantiate",
    ] {
        let method = if removed.ends_with("/templates") { "GET" } else { "POST" };
        let (st, _) = send_json(&unconf_router, None, method, removed, Some(json!({}))).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "expected 404 for removed route {removed}");
    }

    // 3. Remaining schema routes (/validate and /compare) work over real SQL AST!
    let (st_val, val_res) = send_json(
        &unconf_router,
        None,
        "POST",
        "/v1/schema/validate",
        Some(json!({ "ddl": "CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT NOT NULL);" })),
    )
    .await;
    assert_eq!(st_val, StatusCode::OK, "{val_res:?}");
    assert_eq!(val_res["valid"], json!(true));

    let (st_cmp, cmp_res) = send_json(
        &unconf_router,
        None,
        "POST",
        "/v1/schema/compare",
        Some(json!({
            "source": "CREATE TABLE accounts (id INT PRIMARY KEY);",
            "target": "CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT);"
        })),
    )
    .await;
    assert_eq!(st_cmp, StatusCode::OK, "{cmp_res:?}");
    assert!(!cmp_res["changes"].as_array().unwrap().is_empty());

    // 4. Configured mock provider powers /v1/chat/completions, /v1/chat/embeddings, /v1/chat/models!
    let addr = start_mock_ai().await;
    let toml = format!(
        r#"
[storage]
memory_only = true

[ai]
default_embedding = "mock"
default_chat = "mock"

[ai.provider.mock]
kind = "openai-compatible"
base_url = "http://{addr}"
model = "mock-chat"
"#
    );
    let (cfg, _) = Config::load_report(&toml).unwrap();
    let ai_db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    let ai_router = ApiServer::new("127.0.0.1:0".parse().unwrap(), ai_db).into_router();

    let (st_models, models_res) = send_json(&ai_router, None, "GET", "/v1/chat/models", None).await;
    assert_eq!(st_models, StatusCode::OK);
    assert_eq!(models_res["data"].as_array().unwrap().len(), 1);

    let (st_chat, chat_res) = send_json(
        &ai_router,
        None,
        "POST",
        "/v1/chat/completions",
        Some(json!({ "messages": [{ "role": "user", "content": "ping" }] })),
    )
    .await;
    assert_eq!(st_chat, StatusCode::OK, "{chat_res:?}");
    assert!(chat_res["choices"][0]["message"]["content"]
        .as_str()
        .unwrap()
        .contains("reply:"));

    let (st_emb, emb_res) = send_json(
        &ai_router,
        None,
        "POST",
        "/v1/chat/embeddings",
        Some(json!({ "input": "orbit" })),
    )
    .await;
    assert_eq!(st_emb, StatusCode::OK, "{emb_res:?}");
    assert_eq!(emb_res["data"][0]["embedding"], json!([1.0, 0.0, 0.0]));
}

#[test]
fn deep_expressions_and_ddl_reject_54001_over_http_on_2mib_stack() {
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build current_thread runtime");
            rt.block_on(async {
                let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("open memory db"));
                let router = ApiServer::new("127.0.0.1:0".parse().unwrap(), db).into_router();

                for sql in [
                    format!("SELECT 1{}", " + t.on".repeat(50_000)),
                    format!("SELECT ARRAY[1]{}", "[1]".repeat(50_000)),
                    format!("SELECT 1{}", " IN (1)".repeat(50_000)),
                    format!("SELECT 'a'{}", " LIKE 'a'".repeat(50_000)),
                    format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(50_000)),
                ] {
                    let (st, body) = send_json(
                        &router,
                        None,
                        "POST",
                        "/v1/branches/main/query",
                        Some(json!({ "sql": sql })),
                    )
                    .await;
                    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "{body:?}");
                }

                for ddl in [
                    format!("CREATE TABLE tc_v (a INT CHECK (1{} > 0))", " + t.on".repeat(50_000)),
                    format!("CREATE TABLE tc4 (a INT CHECK (1{} > 0))", " + 1".repeat(300)),
                ] {
                    let (st, body) = send_json(
                        &router,
                        None,
                        "POST",
                        "/v1/schema/validate",
                        Some(json!({ "ddl": ddl })),
                    )
                    .await;
                    assert_eq!(st, StatusCode::OK, "{body:?}");
                    assert_eq!(body["valid"], json!(false), "{body:?}");
                    assert_eq!(body["errors"][0]["code"], json!("54001"), "{body:?}");
                }

                let (st_ok, body_ok) = send_json(
                    &router,
                    None,
                    "POST",
                    "/v1/branches/main/query",
                    Some(json!({ "sql": "SELECT 1" })),
                )
                .await;
                assert_eq!(st_ok, StatusCode::OK, "{body_ok:?}");
            });
        })
        .expect("spawn 2MiB HTTP thread");
    handle.join().expect("2MiB HTTP thread completed without stack overflow");
}
