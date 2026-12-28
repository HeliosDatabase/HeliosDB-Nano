//! The HTTP API checks statements as the account that authenticated.
//!
//! The router here is the one the daemon serves: the REST and SQL routes, the
//! role gate, then the authentication layer. Requests go through
//! `tower::oneshot`, so no port is bound.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use heliosdb_nano::api::{attach_http_auth, ApiServer, HttpAuthPolicy};
use heliosdb_nano::config::ApiConfig;
use heliosdb_nano::privileges::request::attach_role_gate;
use heliosdb_nano::protocol::postgres::{
    AuthManager, AuthMethod, InMemoryPasswordStore, PasswordStore, SharedPasswordStore,
};
use heliosdb_nano::{EmbeddedDatabase, Value};
use tower::ServiceExt;

const PASSWORD: &str = "http-pw-1";

/// A database with two tables, a role that may read one of them, a superuser
/// role, and three accounts that can log in over HTTP: `postgres`, `reader`
/// (a role in the catalog), `boss` (a superuser role) and `svc` (an account
/// that names no role).
fn database() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, total INT)")
        .unwrap();
    db.execute("INSERT INTO orders VALUES (1, 10), (2, 20)").unwrap();
    db.execute("CREATE TABLE secrets (id INT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.execute("INSERT INTO secrets VALUES (1, 'classified')").unwrap();
    db.execute("CREATE ROLE reader LOGIN").unwrap();
    db.execute("CREATE ROLE boss LOGIN SUPERUSER").unwrap();
    db.execute("GRANT SELECT ON orders TO reader").unwrap();
    db
}

fn policy(required: bool) -> Arc<HttpAuthPolicy> {
    if !required {
        return Arc::new(HttpAuthPolicy::disabled());
    }
    let mut store = InMemoryPasswordStore::new();
    for user in ["postgres", "reader", "boss", "svc"] {
        store.add_user(user, PASSWORD).unwrap();
    }
    let manager = AuthManager::with_password_store(AuthMethod::ScramSha256, SharedPasswordStore::new(store));
    Arc::new(HttpAuthPolicy::from_auth_manager(Some(Arc::new(manager)), None, false))
}

/// The composition of `run_http_listener` in `src/main.rs`.
fn router(db: &Arc<EmbeddedDatabase>, required: bool) -> axum::Router {
    let (server, _warnings) =
        ApiServer::from_config("127.0.0.1:0".parse().unwrap(), Arc::clone(db), &ApiConfig::default());
    let app = server.into_router();
    #[cfg(feature = "mcp-endpoint")]
    let app = heliosdb_nano::mcp::attach_mcp_routes(app, heliosdb_nano::mcp::McpState::new(Arc::clone(db)));
    let app = attach_role_gate(app, Arc::clone(db));
    attach_http_auth(app, policy(required))
}

fn basic(user: &str) -> String {
    use base64::Engine as _;
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{user}:{PASSWORD}"))
    )
}

async fn call(
    router: &axum::Router,
    user: Option<&str>,
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(user) = user {
        request = request.header(header::AUTHORIZATION, basic(user));
    }
    let request = match body {
        Some(body) => request
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => request.body(Body::empty()).unwrap(),
    };
    let response = router.clone().oneshot(request).await.expect("router response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, json)
}

async fn query(router: &axum::Router, user: Option<&str>, sql: &str) -> (StatusCode, serde_json::Value) {
    call(
        router,
        user,
        "POST",
        "/v1/branches/main/query",
        Some(serde_json::json!({ "sql": sql })),
    )
    .await
}

async fn execute(router: &axum::Router, user: Option<&str>, sql: &str) -> (StatusCode, serde_json::Value) {
    call(
        router,
        user,
        "POST",
        "/v1/branches/main/execute",
        Some(serde_json::json!({ "sql": sql })),
    )
    .await
}

/// The first value of the first row of a query answer.
fn first_value(answer: &serde_json::Value) -> String {
    answer["rows"][0]
        .as_object()
        .and_then(|row| row.values().next())
        .and_then(|value| value.as_str())
        .unwrap_or_default()
        .to_string()
}

fn assert_refused(answer: &(StatusCode, serde_json::Value), text: &str, context: &str) {
    assert_eq!(answer.0, StatusCode::FORBIDDEN, "{context}: {answer:?}");
    let message = answer.1["message"].as_str().unwrap_or_default();
    assert!(message.contains(text), "{context}: expected `{text}`, got: {message}");
}

#[tokio::test]
async fn a_role_reads_what_it_was_granted_and_nothing_else_over_the_sql_endpoint() {
    let db = database();
    let router = router(&db, true);
    let granted = query(&router, Some("reader"), "SELECT id FROM orders ORDER BY id").await;
    assert_eq!(granted.0, StatusCode::OK, "{granted:?}");
    assert_eq!(granted.1["row_count"], 2, "{granted:?}");
    for sql in [
        "SELECT * FROM secrets",
        "SELECT body FROM secrets WHERE id = 1",
        "SELECT count(*) FROM secrets",
        "SELECT o.id FROM orders o JOIN secrets s ON s.id = o.id",
    ] {
        // Warm every cache as accounts that may read.
        for _ in 0..4 {
            assert_eq!(query(&router, Some("postgres"), sql).await.0, StatusCode::OK, "{sql}");
            db.query(sql, &[]).unwrap();
        }
        assert_refused(
            &query(&router, Some("reader"), sql).await,
            "permission denied for table secrets",
            sql,
        );
    }
}

#[tokio::test]
async fn a_role_writes_only_what_it_was_granted_over_the_sql_endpoint() {
    let db = database();
    let router = router(&db, true);
    for sql in [
        "INSERT INTO orders VALUES (3, 30)",
        "UPDATE orders SET total = 0 WHERE id = 1",
        "DELETE FROM orders WHERE id = 1",
        "DROP TABLE orders",
        "CREATE TABLE sneaky (id INT)",
        "GRANT SELECT ON secrets TO reader",
        "CREATE ROLE helper",
    ] {
        let answer = execute(&router, Some("reader"), sql).await;
        assert_eq!(answer.0, StatusCode::FORBIDDEN, "{sql}: {answer:?}");
    }
    let rows = db.query("SELECT id, total FROM orders ORDER BY id", &[]).unwrap();
    assert_eq!(rows.len(), 2, "nothing was written");
    assert!(db.query("SELECT * FROM sneaky", &[]).is_err(), "nothing was created");

    db.execute("GRANT INSERT ON orders TO reader").unwrap();
    let answer = execute(&router, Some("reader"), "INSERT INTO orders VALUES (3, 30)").await;
    assert_eq!(answer.0, StatusCode::OK, "{answer:?}");
    // And a revoke reaches the next request.
    db.execute("REVOKE INSERT ON orders FROM reader").unwrap();
    assert_refused(
        &execute(&router, Some("reader"), "INSERT INTO orders VALUES (4, 40)").await,
        "permission denied for table orders",
        "after REVOKE",
    );
}

#[tokio::test]
async fn the_table_endpoints_check_the_role_too() {
    let db = database();
    let router = router(&db, true);
    let (status, rows) = call(&router, Some("reader"), "GET", "/rest/v1/orders", None).await;
    assert_eq!(status, StatusCode::OK, "{rows:?}");
    assert_eq!(rows.as_array().map(Vec::len), Some(2));
    assert_refused(
        &call(&router, Some("reader"), "GET", "/rest/v1/secrets", None).await,
        "permission denied for table secrets",
        "GET /rest/v1/secrets",
    );
    assert_refused(
        &call(
            &router,
            Some("reader"),
            "POST",
            "/rest/v1/orders",
            Some(serde_json::json!({ "id": 9, "total": 90 })),
        )
        .await,
        "permission denied for table orders",
        "POST /rest/v1/orders",
    );
    assert_refused(
        &call(&router, Some("reader"), "DELETE", "/rest/v1/orders?id=eq.1", None).await,
        "permission denied for table orders",
        "DELETE /rest/v1/orders",
    );
    assert_eq!(db.query("SELECT * FROM orders", &[]).unwrap().len(), 2);
}

#[tokio::test]
async fn superusers_and_accounts_that_are_not_roles_keep_full_access() {
    let db = database();
    let router = router(&db, true);
    for user in ["postgres", "boss", "svc"] {
        let answer = query(&router, Some(user), "SELECT * FROM secrets").await;
        assert_eq!(answer.0, StatusCode::OK, "{user}: {answer:?}");
        assert_eq!(answer.1["row_count"], 1, "{user}");
        let (status, _) = call(&router, Some(user), "GET", "/v1/branches", None).await;
        assert_eq!(status, StatusCode::OK, "{user}: branch listing");
    }
    // No credential is still no access at all.
    assert_eq!(query(&router, None, "SELECT 1").await.0, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_role_reaches_the_sql_endpoints_only() {
    let db = database();
    let router = router(&db, true);
    for (method, path, body) in [
        ("GET", "/v1/branches", None),
        ("POST", "/v1/branches", Some(serde_json::json!({ "name": "b1" }))),
        ("DELETE", "/v1/branches/b1", None),
        ("GET", "/v1/branches/main/tables", None),
        ("GET", "/v1/vectors/stores", None),
        // `/v1/documents/*` and `/v1/agents/memory*` now run as SQL endpoints over `hdb_app.*` (tested below).
        ("GET", "/v1/queries/", None),
        (
            "POST",
            "/auth/v1/signup",
            Some(serde_json::json!({ "email": "a@b.c", "password": "x" })),
        ),
    ] {
        let answer = call(&router, Some("reader"), method, path, body).await;
        assert_refused(&answer, "may use the SQL endpoints only", &format!("{method} {path}"));
    }
    // `/rest/v1/rpc/:function` is a SQL statement endpoint governed by EXECUTE privileges.
    db.execute("CREATE FUNCTION rpc_secret_num() RETURNS INT LANGUAGE SQL AS $$ SELECT 7 $$")
        .unwrap();
    db.execute("REVOKE EXECUTE ON FUNCTION rpc_secret_num FROM PUBLIC")
        .unwrap();
    let rpc_denied = call(
        &router,
        Some("reader"),
        "POST",
        "/rest/v1/rpc/rpc_secret_num",
        Some(serde_json::json!({})),
    )
    .await;
    assert_eq!(rpc_denied.0, StatusCode::FORBIDDEN, "{rpc_denied:?}");
    // `/v1/documents/` and `/v1/agents/memory` enforce SQL grants on `hdb_app.*` (`403` for ungranted `reader`).
    for app_path in ["/v1/documents/", "/v1/agents/memory"] {
        let app_denied = call(&router, Some("reader"), "GET", app_path, None).await;
        assert_eq!(app_denied.0, StatusCode::FORBIDDEN, "{app_path}: {app_denied:?}");
    }
    // The pages that describe the server stay readable.
    let (status, _) = call(&router, Some("reader"), "GET", "/version", None).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn current_user_answers_the_account_and_set_role_is_refused_on_a_request() {
    let db = database();
    let router = router(&db, true);
    for function in ["current_user", "session_user"] {
        let sql = format!("SELECT {function}");
        // Repeated and interleaved: the answer of one account is never served
        // to another, nor to the embedded API.
        for _ in 0..3 {
            for user in ["reader", "postgres", "svc"] {
                let who = query(&router, Some(user), &sql).await;
                assert_eq!(who.0, StatusCode::OK, "{who:?}");
                assert_eq!(first_value(&who.1), user, "{sql} as {user}: {who:?}");
            }
            let rows = db.query(&sql, &[]).unwrap();
            assert_eq!(
                rows[0].values[0],
                Value::String("heliosdb".into()),
                "{sql} on the embedded API"
            );
        }
    }

    for user in ["reader", "postgres"] {
        let answer = execute(&router, Some(user), "SET ROLE boss").await;
        assert_ne!(answer.0, StatusCode::OK, "{user}: {answer:?}");
        let message = answer.1["message"].as_str().unwrap_or_default();
        assert!(
            message.contains("SET ROLE on an HTTP request is not supported"),
            "{user}: {message}"
        );
    }
    // Nothing switched: not this account's next request, not the embedded API.
    assert_refused(
        &query(&router, Some("reader"), "SELECT * FROM secrets").await,
        "permission denied for table secrets",
        "after the refused SET ROLE",
    );
    assert_eq!(db.query("SELECT * FROM secrets", &[]).unwrap().len(), 1);
    let rows = db.query("SELECT current_user", &[]).unwrap();
    assert_eq!(rows[0].values[0], Value::String("heliosdb".into()));
}

#[tokio::test]
async fn under_trust_the_account_a_request_names_is_the_role() {
    let db = database();
    let router = router(&db, false);
    // No name: the server's own account, as before.
    let answer = query(&router, None, "SELECT * FROM secrets").await;
    assert_eq!(answer.0, StatusCode::OK, "{answer:?}");
    // A name that is a role: checked as that role, as on a trust wire listener.
    assert_refused(
        &query(&router, Some("reader"), "SELECT * FROM secrets").await,
        "permission denied for table secrets",
        "trust, named role",
    );
    assert_eq!(
        query(&router, Some("reader"), "SELECT * FROM orders").await.0,
        StatusCode::OK
    );
    assert_eq!(
        query(&router, Some("postgres"), "SELECT * FROM secrets").await.0,
        StatusCode::OK
    );
}

#[cfg(feature = "mcp-endpoint")]
#[tokio::test]
async fn the_mcp_endpoint_is_for_superusers_and_accounts_that_are_not_roles() {
    let db = database();
    let router = router(&db, true);
    let call_tool = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": "heliosdb_query", "arguments": { "sql": "SELECT * FROM secrets" } },
    });
    for (method, path, body) in [
        ("POST", "/mcp", Some(call_tool.clone())),
        ("GET", "/mcp/info", None),
        ("GET", "/mcp/sse", None),
    ] {
        let answer = call(&router, Some("reader"), method, path, body).await;
        assert_refused(&answer, "may use the SQL endpoints only", &format!("{method} {path}"));
    }
    for user in ["postgres", "boss", "svc"] {
        let (status, answer) = call(&router, Some(user), "POST", "/mcp", Some(call_tool.clone())).await;
        assert_eq!(status, StatusCode::OK, "{user}: {answer:?}");
        assert_eq!(answer["result"]["isError"], false, "{user}: {answer:?}");
    }
}

#[tokio::test]
async fn d5_sql_created_login_role_authenticates_over_http_basic_and_rejects_nologin_expired() {
    let db = database();
    db.execute("CREATE ROLE app_user WITH LOGIN PASSWORD 'app-secret'")
        .unwrap();
    db.execute("GRANT SELECT ON orders TO app_user").unwrap();
    db.execute("CREATE ROLE nologin_user WITH NOLOGIN PASSWORD 'app-secret'")
        .unwrap();
    db.execute("CREATE ROLE expired_user WITH LOGIN PASSWORD 'app-secret' VALID UNTIL '2000-01-01T00:00:00Z'")
        .unwrap();

    let (server, _warnings) =
        ApiServer::from_config("127.0.0.1:0".parse().unwrap(), Arc::clone(&db), &ApiConfig::default());
    let app = server.into_router();
    let app = attach_role_gate(app, Arc::clone(&db));
    let auth_policy = policy(true);
    auth_policy.attach_storage(Arc::clone(&db.storage));
    let app = attach_http_auth(app, auth_policy);

    let basic_for = |user: &str, pw: &str| {
        use base64::Engine as _;
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pw}"))
        )
    };
    let send_q = |auth: String, sql: &str| {
        let app = app.clone();
        let sql = sql.to_string();
        async move {
            let req = Request::builder()
                .method("POST")
                .uri("/v1/branches/main/query")
                .header(header::AUTHORIZATION, auth)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::json!({ "sql": sql }).to_string()))
                .unwrap();
            let resp = app.oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
            let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
            (status, json)
        }
    };

    // Valid SQL-created LOGIN role authenticates and inherits granted SELECT on orders.
    let (st, ok_body) = send_q(basic_for("app_user", "app-secret"), "SELECT id FROM orders ORDER BY id").await;
    assert_eq!(st, StatusCode::OK, "{ok_body:?}");
    assert_eq!(ok_body["row_count"], 2, "{ok_body:?}");

    // Granted RBAC still applies (app_user cannot read secrets).
    let (st, denied_body) = send_q(basic_for("app_user", "app-secret"), "SELECT * FROM secrets").await;
    assert_eq!(st, StatusCode::FORBIDDEN, "{denied_body:?}");

    // Wrong password, NOLOGIN role, and expired VALID UNTIL role must all return 401.
    for (user, pw, label) in [
        ("app_user", "wrong-secret", "wrong password"),
        ("nologin_user", "app-secret", "NOLOGIN role"),
        ("expired_user", "app-secret", "expired VALID UNTIL"),
    ] {
        let (st, body) = send_q(basic_for(user, pw), "SELECT 1").await;
        assert_eq!(st, StatusCode::UNAUTHORIZED, "{label} must return 401, got {st} {body:?}");
    }
}
