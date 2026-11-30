#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! REST RPC (`/rest/v1/rpc/:function` via POST and GET) and query column
//! metadata (`POST /v1/databases/:name/query` and `POST /v1/branches/:name/query`).

use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use heliosdb_nano::api::auth_bridge::AuthBridge;
use heliosdb_nano::api::ApiServer;
use heliosdb_nano::audit::chain::EventClass;
use heliosdb_nano::audit::{sink as audit_sink, AuditConfig};
use heliosdb_nano::config::ApiConfig;
use heliosdb_nano::EmbeddedDatabase;
use jsonwebtoken::{encode, EncodingKey, Header};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tower::ServiceExt;

static AUDIT_LOCK: Mutex<()> = Mutex::new(());

const JWT_SECRET: &str = "rest5-test-jwt-secret-key-0123456789abcdef";

#[derive(Debug, Serialize, Deserialize)]
struct RoleJwtClaims {
    sub: String,
    role: String,
    exp: u64,
    iat: u64,
}

fn role_jwt(role: &str) -> String {
    let now = 1_900_000_000u64;
    let claims = RoleJwtClaims {
        sub: format!("user-{role}"),
        role: role.to_string(),
        exp: now + 86_400,
        iat: now,
    };
    encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(JWT_SECRET.as_bytes()),
    )
    .unwrap()
}

fn app_with_db(db: Arc<EmbeddedDatabase>) -> axum::Router {
    let mut cfg = ApiConfig::default();
    cfg.jwt_secret = JWT_SECRET.to_string();
    cfg.jwt_secret_is_ephemeral = false;
    let bridge = Arc::new(AuthBridge::new(Arc::clone(&db), &cfg.jwt_secret));
    let _ = bridge.bootstrap();
    ApiServer::new("127.0.0.1:0".parse().unwrap(), db)
        .with_auth_bridge(bridge)
        .into_router()
}

async fn send(
    app: &axum::Router,
    method: &str,
    uri: &str,
    bearer: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = bearer {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let req = match body {
        Some(v) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(v.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

#[tokio::test]
async fn rpc_post_and_get_invoke_sql_and_plpgsql_functions_with_named_args() {
    use heliosdb_nano::sql::functions::StoredFunction;
    use heliosdb_nano::sql::logical_plan::{FunctionParam, LogicalExpr, ParamMode};
    use heliosdb_nano::{DataType, Value as DbValue};

    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute(
        "CREATE FUNCTION add_tax(amount INT, rate INT) RETURNS INT \
         AS $$ SELECT $1 + $2 $$ LANGUAGE sql",
    )
    .unwrap();
    db.execute(
        "CREATE FUNCTION greet_user(prefix TEXT, who TEXT) RETURNS TEXT LANGUAGE plpgsql \
         AS $$ BEGIN RETURN $1 || ', ' || $2; END $$",
    )
    .unwrap();
    db.function_registry
        .register_function(StoredFunction {
            name: "apply_discount".to_string(),
            or_replace: true,
            params: vec![
                FunctionParam {
                    name: "price".to_string(),
                    data_type: DataType::Int4,
                    mode: ParamMode::In,
                    default: None,
                },
                FunctionParam {
                    name: "discount".to_string(),
                    data_type: DataType::Int4,
                    mode: ParamMode::In,
                    default: Some(LogicalExpr::Literal(DbValue::Int4(10))),
                },
            ],
            return_type: Some(DataType::Int4),
            body: "SELECT $1 - $2".to_string(),
            language: "sql".to_string(),
            volatility: Some("IMMUTABLE".to_string()),
            created_at: 0,
        })
        .unwrap();
    let app = app_with_db(Arc::clone(&db));

    // POST with out-of-order named arguments
    let (status, val) = send(
        &app,
        "POST",
        "/rest/v1/rpc/add_tax",
        None,
        Some(json!({ "rate": 25, "amount": 100 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "POST rpc add_tax failed: {val}");
    assert_eq!(val, json!(125));

    // Missing required argument without DEFAULT returns 400 BadRequest
    let (status, err_val) = send(
        &app,
        "POST",
        "/rest/v1/rpc/add_tax",
        None,
        Some(json!({ "amount": 50 })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "expected 400: {err_val}");

    // POST using DEFAULT parameter value when omitted on function with default expression
    let (status, val) = send(
        &app,
        "POST",
        "/rest/v1/rpc/apply_discount",
        None,
        Some(json!({ "price": 50 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "POST rpc default arg failed: {val}");
    assert_eq!(val, json!(40));

    // Overriding DEFAULT parameter explicitly
    let (status, val) = send(
        &app,
        "POST",
        "/rest/v1/rpc/apply_discount",
        None,
        Some(json!({ "discount": 15, "price": 50 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "POST rpc override default failed: {val}");
    assert_eq!(val, json!(35));

    // GET with query-string named arguments on PL/pgSQL function
    let (status, val) = send(
        &app,
        "GET",
        "/rest/v1/rpc/greet_user?who=Alice&prefix=Hello",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "GET rpc greet_user failed: {val}");
    assert_eq!(val, json!("Hello, Alice"));

    // Table-valued function via named arguments (with optional step omitted and supplied)
    let (status, rows) = send(
        &app,
        "POST",
        "/rest/v1/rpc/generate_series",
        None,
        Some(json!({ "start": 1, "stop": 3 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "POST rpc generate_series failed: {rows}");
    assert_eq!(rows.as_array().map(Vec::len), Some(3), "{rows}");

    let (status, stepped) = send(
        &app,
        "POST",
        "/rest/v1/rpc/generate_series",
        None,
        Some(json!({ "stop": 5, "step": 2, "start": 1 })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "POST rpc generate_series step failed: {stepped}"
    );
    assert_eq!(stepped.as_array().map(Vec::len), Some(3), "{stepped}");
}

#[tokio::test]
async fn rpc_procedure_executes_on_post_and_is_refused_on_get() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE rpc_events (id INT PRIMARY KEY, tag TEXT)")
        .unwrap();
    db.execute(
        "CREATE PROCEDURE record_event(eid INT, label TEXT) LANGUAGE sql \
         AS $$ INSERT INTO rpc_events VALUES ($1, $2) $$",
    )
    .unwrap();
    let app = app_with_db(Arc::clone(&db));

    // GET must not execute procedures
    let (status, _) = send(&app, "GET", "/rest/v1/rpc/record_event?eid=1&label=bad", None, None).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(db.query("SELECT * FROM rpc_events", &[]).unwrap().len(), 0);

    // POST invokes the procedure with named arguments
    let (status, _) = send(
        &app,
        "POST",
        "/rest/v1/rpc/record_event",
        None,
        Some(json!({ "label": "created", "eid": 7 })),
    )
    .await;
    assert!(
        status == StatusCode::OK || status == StatusCode::NO_CONTENT,
        "unexpected status {status}"
    );
    let rows = db.query("SELECT id, tag FROM rpc_events", &[]).unwrap();
    assert_eq!(rows.len(), 1);
}

#[tokio::test]
async fn rpc_enforces_execute_privilege_table_grants_and_rls_for_authenticated_role() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE ROLE alice LOGIN").unwrap();
    db.execute("CREATE ROLE bob LOGIN").unwrap();
    db.execute("CREATE ROLE denied_role LOGIN").unwrap();

    db.execute("CREATE TABLE invoices (id INT PRIMARY KEY, owner TEXT, amount INT)")
        .unwrap();
    db.execute("INSERT INTO invoices VALUES (1, 'alice', 40), (2, 'alice', 60), (3, 'bob', 99)")
        .unwrap();
    db.execute("ALTER TABLE invoices ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY invoice_owner ON invoices USING (owner = current_user)")
        .unwrap();
    db.execute("GRANT SELECT ON invoices TO alice").unwrap();
    db.execute("GRANT SELECT ON invoices TO bob").unwrap();

    db.execute(
        "CREATE FUNCTION my_invoice_total(bonus INT) RETURNS INT LANGUAGE sql \
         AS $$ SELECT COALESCE(SUM(amount), 0) + $1 FROM invoices $$",
    )
    .unwrap();
    db.execute("REVOKE EXECUTE ON FUNCTION my_invoice_total FROM PUBLIC")
        .unwrap();
    db.execute("GRANT EXECUTE ON FUNCTION my_invoice_total TO alice")
        .unwrap();
    db.execute("GRANT EXECUTE ON FUNCTION my_invoice_total TO bob").unwrap();

    let app = app_with_db(Arc::clone(&db));

    // Role without EXECUTE privilege is refused with 403 Forbidden
    let (status, body) = send(
        &app,
        "POST",
        "/rest/v1/rpc/my_invoice_total",
        Some(&role_jwt("denied_role")),
        Some(json!({ "bonus": 5 })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "expected 403 for denied_role: {body}");

    // alice sees only alice's rows (40 + 60 + 5 = 105)
    let (status, val) = send(
        &app,
        "POST",
        "/rest/v1/rpc/my_invoice_total",
        Some(&role_jwt("alice")),
        Some(json!({ "bonus": 5 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "alice rpc failed: {val}");
    assert_eq!(val, json!(105));

    // bob sees only bob's rows (99 + 1 = 100)
    let (status, val) = send(
        &app,
        "GET",
        "/rest/v1/rpc/my_invoice_total?bonus=1",
        Some(&role_jwt("bob")),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bob rpc failed: {val}");
    assert_eq!(val, json!(100));

    // Revoking table SELECT from bob blocks caller's-rights function access immediately
    db.execute("REVOKE SELECT ON invoices FROM bob").unwrap();
    let (status, _) = send(
        &app,
        "POST",
        "/rest/v1/rpc/my_invoice_total",
        Some(&role_jwt("bob")),
        Some(json!({ "bonus": 0 })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn database_query_endpoint_returns_real_column_names_and_types() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE products (product_id INT PRIMARY KEY, title TEXT NOT NULL, active BOOLEAN)")
        .unwrap();
    db.execute("INSERT INTO products VALUES (10, 'Notebook', true)")
        .unwrap();
    let app = app_with_db(Arc::clone(&db));

    // Non-empty result on /v1/databases/:name/query
    let (status, body) = send(
        &app,
        "POST",
        "/v1/databases/main/query",
        None,
        Some(json!({
            "sql": "SELECT product_id, title AS product_title, active FROM products WHERE product_id = $1",
            "params": [{ "type": "int4", "value": 10 }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "databases query failed: {body}");
    assert_eq!(body["columns"], json!(["product_id", "product_title", "active"]));
    assert_eq!(body["column_types"], json!(["int4", "text", "boolean"]));
    assert_eq!(body["row_count"], json!(1));
    assert_eq!(body["rows"][0]["product_id"], json!(10));
    assert_eq!(body["rows"][0]["product_title"], json!("Notebook"));
    assert_eq!(body["rows"][0]["active"], json!(true));
    assert!(body["rows"][0].get("column_0").is_none());

    // Empty result still carries declared column names and types from Schema
    let (status, empty) = send(
        &app,
        "POST",
        "/v1/databases/heliosdb/query",
        None,
        Some(json!({
            "sql": "SELECT product_id, title FROM products WHERE product_id = 999"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "empty databases query failed: {empty}");
    assert_eq!(empty["row_count"], json!(0));
    assert_eq!(empty["columns"], json!(["product_id", "title"]));
    assert_eq!(empty["column_types"], json!(["int4", "text"]));
}

#[tokio::test]
async fn http_query_execute_and_rpc_record_entries_in_audit_sink() {
    let _guard = AUDIT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = AuditConfig::default();
    cfg.enabled = true;
    cfg.log_path = Some(dir.path().to_path_buf());
    cfg.events = vec![EventClass::Read, EventClass::Write, EventClass::Ddl];
    audit_sink::install(&cfg, Some(dir.path()), "test-node").unwrap();

    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE items (id INT PRIMARY KEY)").unwrap();
    db.execute("CREATE FUNCTION ping_num() RETURNS INT AS $$ SELECT 42 $$ LANGUAGE sql")
        .unwrap();
    let app = app_with_db(Arc::clone(&db));

    let before = audit_sink::counters().0;
    let (s1, _) = send(
        &app,
        "POST",
        "/v1/databases/main/execute",
        None,
        Some(json!({ "sql": "INSERT INTO items VALUES (1)" })),
    )
    .await;
    assert_eq!(s1, StatusCode::OK);

    let (s2, _) = send(
        &app,
        "POST",
        "/v1/databases/main/query",
        None,
        Some(json!({ "sql": "SELECT id FROM items" })),
    )
    .await;
    assert_eq!(s2, StatusCode::OK);

    let (s3, v3) = send(&app, "POST", "/rest/v1/rpc/ping_num", None, Some(json!({}))).await;
    assert_eq!(s3, StatusCode::OK);
    assert_eq!(v3, json!(42));

    let after = audit_sink::counters().0;
    audit_sink::uninstall();
    assert!(
        after >= before + 3,
        "expected at least 3 audit entries recorded (before={before}, after={after})"
    );
}
