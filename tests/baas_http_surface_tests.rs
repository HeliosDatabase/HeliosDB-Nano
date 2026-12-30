//! The BaaS HTTP surface the README advertises is actually mounted (task #115).
//!
//! WHAT WAS BROKEN. `README.md` line 7 sells a "built-in BaaS layer (Auth, REST API,
//! Realtime)" and line 393 shows a working `curl -X POST .../auth/v1/signup`. On the shipped
//! binary every one of those endpoints returned **404**: `run_http_listener` in
//! `src/main.rs` mounted `/` and `/health` and nothing else, so `ApiServer`'s router — REST,
//! Auth, Realtime, Swagger, `/version` — existed only as a library API that no caller ever
//! reached. Verified by running the binary and probing, not by reading code.
//!
//! Three further no-caller defects sat behind it, each of which alone would have kept the
//! feature broken after mounting:
//!   * `AuthBridge::new` / `ApiServer::with_auth_bridge` — never called, so `state.auth_bridge`
//!     was always `None` and every `/auth/v1/*` handler returned 503 "auth_not_enabled".
//!   * `AuthBridge::bootstrap` — creates `_auth_users` / `_auth_refresh_tokens`, called only by
//!     its own two unit tests, so the first real signup died with
//!     "Table '_auth_users' does not exist".
//!   * FOUR hardcoded fallback JWT secrets (`heliosdb-jwt-secret-change-in-production`,
//!     `your-super-secret-jwt-key`, and `default-secret-change-in-production` twice). Harmless
//!     while nothing signed tokens; a forgeable-token hazard the moment the layer went live.
//!     All four are now a per-process CSPRNG value — there is no shipped signing key.
//!
//! A FOURTH one outlived that fix, and this file now guards it too. `OAuthRegistry` and the
//! whole Authorization Code + PKCE flow in `src/api/oauth.rs` were complete, and `src/config.rs`
//! parsed `[[api.oauth_providers]]` into `ApiConfig::oauth_providers` — but nothing ever called
//! `ApiServer::with_oauth_registry`, so `AppState.oauth_registry` was always `None` and
//! `GET /auth/v1/authorize?provider=google` answered **503 "oauth_not_configured"** no matter
//! what the operator wrote in `config.toml`, while the README and the website advertised OAuth
//! sign-in. It survived #115 because that fix left TWO assemblies standing: this file built its
//! own router and `run_http_listener` built a second one inline in `src/main.rs`, so a green
//! suite here proved nothing about the shipped binary. Both sides now go through
//! `ApiServer::from_config`, which is the seam the tests below exercise.
//!
//! WHAT THIS FILE GUARDS. That the routes are MOUNTED. A regression here is invisible to every
//! other suite: the library-level handler tests kept passing throughout, because the handlers
//! were always fine — it was the wiring that did not exist. Asserting "not 404" is the whole
//! point; asserting handler behaviour is what the existing suites already do.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::too_many_lines,
    clippy::doc_markdown,
    clippy::similar_names
)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use heliosdb_nano::api::ApiServer;
use heliosdb_nano::config::{ApiConfig, OAuthProviderConfig};
use heliosdb_nano::EmbeddedDatabase;
use std::collections::HashMap;
use std::sync::Arc;
use tower::ServiceExt;

/// Obviously fake credentials. Nothing here talks to a provider; every assertion is about
/// the redirect this server builds from the operator's config.
const CLIENT_ID: &str = "test-client-id";
const CLIENT_SECRET: &str = "test-client-secret";
const REDIRECT_URI: &str = "http://localhost:8080/auth/v1/callback";

/// An `ApiConfig` with a fixed key and one `[[api.oauth_providers]]` entry per name.
///
/// `jwt_secret_is_ephemeral` is false so a correctly configured server produces an EMPTY
/// warning list — see `a_good_config_produces_no_warnings`.
fn api_config(provider_names: &[&str]) -> ApiConfig {
    ApiConfig {
        // A per-test key. The point of the assertions here is the ROUTE, not the crypto.
        jwt_secret: heliosdb_nano::config::generate_jwt_secret(),
        jwt_secret_is_ephemeral: false,
        anon_key: None,
        service_role_key: None,
        oauth_providers: provider_names
            .iter()
            .map(|name| OAuthProviderConfig {
                name: (*name).to_string(),
                client_id: CLIENT_ID.to_string(),
                client_secret: CLIENT_SECRET.to_string(),
                redirect_uri: REDIRECT_URI.to_string(),
            })
            .collect(),
        ..ApiConfig::default()
    }
}

/// Boot a router through the SAME assembly `heliosdb-nano start` uses.
///
/// This helper used to build its own `ApiServer::new(...).with_auth_bridge(...)` chain. That
/// second, independent assembly is precisely why the missing OAuth wiring stayed invisible:
/// this file was green while the binary served 503. There is one assembly now, and the tests
/// go through it.
fn router_from(config: &ApiConfig) -> (axum::Router, Vec<String>) {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (server, warnings) = ApiServer::from_config("127.0.0.1:0".parse().unwrap(), db, config);
    (server.into_router(), warnings)
}

fn router() -> axum::Router {
    router_from(&api_config(&[])).0
}

/// Boot the SAME production assembly around a caller-provided database.
///
/// The REST tests need to seed schema and rows and then drive real HTTP requests against
/// that state, so they cannot use the blank in-memory database `router()` builds.
fn router_with_db(db: Arc<EmbeddedDatabase>) -> axum::Router {
    let (server, _warnings) = ApiServer::from_config("127.0.0.1:0".parse().unwrap(), db, &api_config(&[]));
    server.into_router()
}

/// Drive one request through a router and return its status plus decoded JSON body.
///
/// An empty body decodes to `Value::Null`. A nonempty body that is NOT valid JSON panics
/// instead of silently decoding to `Value::Null`, so a malformed response cannot slip past
/// an assertion as a null.
async fn json_request(
    router: axum::Router,
    method: &str,
    uri: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let builder = Request::builder().method(method).uri(uri);
    let req = match body {
        Some(json) => builder
            .header("content-type", "application/json")
            .body(Body::from(json.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let resp = router.oneshot(req).await.expect("router response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let json = if bytes.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("a nonempty response body must be valid JSON")
    };
    (status, json)
}

/// `GET /auth/v1/authorize?provider=...`, returning the status and the `Location` header.
async fn authorize(router: axum::Router, provider: &str) -> (StatusCode, Option<String>) {
    let req = Request::builder()
        .method("GET")
        .uri(format!("/auth/v1/authorize?provider={provider}"))
        .body(Body::empty())
        .unwrap();
    let resp = router.oneshot(req).await.expect("router response");
    let location = resp
        .headers()
        .get("location")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    (resp.status(), location)
}

/// Parse a URL's query string into a map of DECODED key/value pairs.
///
/// Asserting on the parsed query rather than on substrings of the URL: parameter order is
/// the `oauth2` crate's business, and `redirect_uri` arrives percent-encoded, so a
/// `contains()` check would either be order-dependent or quietly match nothing.
fn parse_query(url: &str) -> HashMap<String, String> {
    let query = url.split_once('?').map_or("", |(_, q)| q);
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (percent_decode(key), percent_decode(value))
        })
        .collect()
}

/// Minimal `application/x-www-form-urlencoded` decoder (`%XX` plus `+` for space).
///
/// Deliberately hand-rolled: pulling `url` or `percent-encoding` in as a dev-dependency to
/// read four query parameters is not worth the dependency surface.
fn percent_decode(input: &str) -> String {
    let mut out: Vec<u8> = Vec::with_capacity(input.len());
    let mut chars = input.chars();
    while let Some(c) = chars.next() {
        match c {
            '+' => out.push(b' '),
            '%' => match (chars.next(), chars.next()) {
                (Some(hi), Some(lo)) => {
                    let hex: String = [hi, lo].iter().collect();
                    if let Ok(byte) = u8::from_str_radix(&hex, 16) {
                        out.push(byte);
                    } else {
                        out.push(b'%');
                        out.extend_from_slice(hex.as_bytes());
                    }
                }
                _ => out.push(b'%'),
            },
            other => {
                let mut buf = [0u8; 4];
                out.extend_from_slice(other.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Assert the shape every provider's authorize redirect must have.
fn assert_authorize_redirect(status: StatusCode, location: Option<String>, expected_endpoint: &str) {
    assert_eq!(
        status,
        StatusCode::TEMPORARY_REDIRECT,
        "a configured provider must redirect (307). 503 here means the OAuth registry is not \
         wired into AppState — the state every build was in before sprinter e7b6cea1d3bc; 400 \
         means an EMPTY registry was attached instead of none."
    );

    let location = location.expect("a 307 must carry a Location header");
    assert!(
        location.starts_with(expected_endpoint),
        "expected a redirect to {expected_endpoint}, got {location}"
    );

    let query = parse_query(&location);
    assert_eq!(
        query.get("client_id").map(String::as_str),
        Some(CLIENT_ID),
        "the configured client_id must reach the provider: {location}"
    );
    assert_eq!(
        query.get("redirect_uri").map(String::as_str),
        Some(REDIRECT_URI),
        "the configured redirect_uri must reach the provider: {location}"
    );
    assert_eq!(
        query.get("response_type").map(String::as_str),
        Some("code"),
        "this is the Authorization Code flow: {location}"
    );
    assert_eq!(
        query.get("code_challenge_method").map(String::as_str),
        Some("S256"),
        "PKCE must use S256, never `plain`: {location}"
    );
    assert!(
        query.get("code_challenge").is_some_and(|v| !v.is_empty()),
        "no PKCE challenge in {location}"
    );
    assert!(
        query.get("state").is_some_and(|v| !v.is_empty()),
        "no CSRF state in {location}"
    );
}

async fn status_of(method: &str, path: &str, body: Option<&str>) -> StatusCode {
    let req = Request::builder().method(method).uri(path);
    let req = match body {
        Some(b) => req
            .header("content-type", "application/json")
            .body(Body::from(b.to_string()))
            .unwrap(),
        None => req.body(Body::empty()).unwrap(),
    };
    router().oneshot(req).await.expect("router response").status()
}

/// The core regression assertion for #115: every documented endpoint is REACHABLE.
///
/// 404 here means the route is not mounted — which is exactly the state the shipped binary
/// was in through v4.26.0 while the README advertised all of it.
#[tokio::test]
async fn every_documented_baas_endpoint_is_mounted() {
    let cases: &[(&str, &str, Option<&str>)] = &[
        ("GET", "/health", None),
        ("GET", "/version", None),
        ("GET", "/docs", None),
        ("GET", "/openapi.json", None),
        (
            "POST",
            "/auth/v1/signup",
            Some(r#"{"email":"a@b.c","password":"correct-horse-battery"}"#),
        ),
        (
            "POST",
            "/auth/v1/token",
            Some(r#"{"email":"a@b.c","password":"correct-horse-battery"}"#),
        ),
        ("GET", "/auth/v1/user", None),
        ("POST", "/auth/v1/logout", Some(r#"{"refresh_token":"x"}"#)),
        ("POST", "/auth/v1/refresh", Some(r#"{"refresh_token":"x"}"#)),
        ("GET", "/realtime/v1/websocket", None),
    ];

    for (method, path, body) in cases {
        let status = status_of(method, path, *body).await;
        assert_ne!(
            status,
            StatusCode::NOT_FOUND,
            "{method} {path} is NOT MOUNTED (404). The README advertises this endpoint; \
             if it is being removed, remove the claim in the same commit."
        );
        assert_ne!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{method} {path} returned 503 — the auth bridge is not wired into AppState, \
             which is the state that made every /auth/v1/* call fail before #115."
        );
    }
}

/// The REST table route must be MOUNTED as a real axum 0.7 path parameter.
///
/// `src/api/routes/rest.rs` registered `/{table}` (an axum 0.8-style placeholder)
/// against axum 0.7, where matchit treats `{`/`}` as ordinary literal bytes. Every
/// real `/rest/v1/<table>` request therefore 404'd at the router before the handler
/// ran; no other suite noticed because the mount tests above never touch REST and
/// the 401 tests are rejected by the auth layer ahead of routing. Asserting 200 for
/// a table that EXISTS is what distinguishes "mounted" from the handler's own 404
/// for a genuinely missing table.
///
/// This is also a DISPATCH test, not merely a mount test: the response body must
/// decode to the row that was seeded, proving the request reached `rest_handler::rest_select`
/// and that the handler executed against the server's database rather than a stray one.
#[tokio::test]
async fn rest_table_route_is_mounted_as_a_path_parameter() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE rest_probe (id INT, label TEXT)")
        .expect("create table");
    db.execute("INSERT INTO rest_probe VALUES (1, 'mounted')")
        .expect("insert row");
    let router = router_with_db(Arc::clone(&db));

    let (status, rows) = json_request(router, "GET", "/rest/v1/rest_probe", None).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "GET /rest/v1/:table must reach the handler; a 404 means the route was registered as \
         a literal `{{table}}` path instead of an axum 0.7 `:table` parameter"
    );

    let rows = rows
        .as_array()
        .expect("GET /rest/v1/:table must return a JSON array of rows");
    assert_eq!(
        rows.len(),
        1,
        "GET /rest/v1/rest_probe must return exactly the one seeded row, got {rows:?}"
    );
    assert_eq!(
        rows[0],
        serde_json::json!({"id": 1, "label": "mounted"}),
        "GET /rest/v1/rest_probe must return exactly the seeded row, got {:?}",
        rows[0]
    );
}

/// `limit`, `offset`, and `order` on a request that changes rows are refused.
#[tokio::test]
async fn rest_writes_refuse_a_row_window() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE rest_window (id INT, label TEXT)")
        .expect("create table");
    db.execute("INSERT INTO rest_window VALUES (1, 'a'), (2, 'a'), (3, 'a')")
        .expect("insert");
    let router = router_with_db(Arc::clone(&db));
    for window in ["limit=1", "order=id.asc&limit=1", "offset=1"] {
        let uri = format!("/rest/v1/rest_window?label=eq.a&{window}");
        let (status, body) = json_request(router.clone(), "DELETE", &uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "DELETE {window}: {body}");
        let set = serde_json::json!({"label": "b"});
        let (status, body) = json_request(router.clone(), "PATCH", &uri, Some(set)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "PATCH {window}: {body}");
    }
    let rows = db
        .query("SELECT id FROM rest_window WHERE label = 'a'", &[])
        .expect("select");
    assert_eq!(rows.len(), 3, "a refused request changes nothing");
    // On a read they go on working.
    let (status, rows) = json_request(
        router.clone(),
        "GET",
        "/rest/v1/rest_window?order=id.desc&limit=1",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(rows[0]["id"], 3, "{rows}");
    let set = serde_json::json!({"label": "b"});
    let uri = "/rest/v1/rest_window?id=lt.3&order=id.asc";
    let (status, body) = json_request(router.clone(), "PATCH", uri, Some(set)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let uri = "/rest/v1/rest_window?label=eq.a&order=id.asc";
    let (status, body) = json_request(router, "DELETE", uri, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

/// The three write verbs must reach their exact handlers, not just 404.
///
/// The path-parameter bug made EVERY `/rest/v1/:table` request 404, so a mount test
/// alone would have caught that specific regression. This one pins the dispatch of the
/// methods that share the route — a router that mounted only GET would slip past the
/// test above — by asserting the HANDLER's documented success statuses: `rest_insert`
/// returns 201 CREATED, `rest_update` and `rest_delete` return 200 OK with a row count.
#[tokio::test]
async fn rest_crud_verbs_dispatch_to_their_handlers() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE rest_crud (id INT, label TEXT)")
        .expect("create table");
    let router = router_with_db(Arc::clone(&db));

    // POST -> rest_insert, whose own contract is 201 CREATED.
    let (status, body) = json_request(
        router.clone(),
        "POST",
        "/rest/v1/rest_crud",
        Some(serde_json::json!({"id": 1, "label": "a"})),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "POST /rest/v1/:table must reach rest_insert (201), got body {body}"
    );
    assert_eq!(body["count"], 1, "one row must be inserted");

    // PATCH -> rest_update, whose own contract is 200 OK with a count.
    let (status, body) = json_request(
        router.clone(),
        "PATCH",
        "/rest/v1/rest_crud?id=eq.1",
        Some(serde_json::json!({"label": "b"})),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "PATCH /rest/v1/:table must reach rest_update (200), got body {body}"
    );
    assert_eq!(body["count"], 1, "one row must be updated");

    // GET on the SAME router/DB must observe the update, proving PATCH and GET share state.
    let (status, rows) = json_request(router.clone(), "GET", "/rest/v1/rest_crud", None).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "GET /rest/v1/:table after PATCH must reach rest_select, got {rows}"
    );
    assert_eq!(
        rows,
        serde_json::json!([{"id": 1, "label": "b"}]),
        "GET after PATCH must return exactly the updated row, got {rows:?}"
    );

    // DELETE -> rest_delete, whose own contract is 200 OK with a count.
    let (status, body) = json_request(router.clone(), "DELETE", "/rest/v1/rest_crud?id=eq.1", None).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "DELETE /rest/v1/:table must reach rest_delete (200), got body {body}"
    );
    assert_eq!(body["count"], 1, "one row must be deleted");

    // GET on the SAME router/DB must observe the delete: the table is now empty.
    let (status, rows) = json_request(router, "GET", "/rest/v1/rest_crud", None).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "GET /rest/v1/:table after DELETE must reach rest_select, got {rows}"
    );
    assert_eq!(
        rows,
        serde_json::json!([]),
        "GET after DELETE must return an empty array, got {rows:?}"
    );
}

/// `POST /rest/v1/rpc/:function` must reach `rest_handler::rest_rpc`.
///
/// The RPC route shares the `/rest/v1` nest with the catch-all `:table` route, so a
/// mis-ordered or wrongly-syntaxed registration would either 404 (unmatched) or be
/// swallowed by the table handler and answered as an insert attempt. The RPC handler's
/// documented contract is 501 NotImplemented; the response body must also name the
/// function, which only the RPC handler does.
#[tokio::test]
async fn rest_rpc_route_dispatches_to_the_rpc_handler() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE FUNCTION rpc_surface_probe() RETURNS INT LANGUAGE SQL AS $$ SELECT 42 $$")
        .expect("create rpc_surface_probe");
    let router = router_with_db(db);

    let (status, body) = json_request(
        router.clone(),
        "POST",
        "/rest/v1/rpc/no_such_function",
        Some(serde_json::json!({})),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "missing function on /rest/v1/rpc/:function must return 404 from the RPC handler, got {body}"
    );
    assert!(
        body["message"].as_str().is_some_and(|m| m.contains("no_such_function")),
        "the response must come from the RPC handler and name the function, got {body}"
    );

    let (ok_status, ok_body) = json_request(
        router,
        "POST",
        "/rest/v1/rpc/rpc_surface_probe",
        Some(serde_json::json!({})),
    )
    .await;
    assert_eq!(ok_status, StatusCode::OK, "RPC call must succeed: {ok_body}");
}

/// `/health` must return `{"status":"ok"}` as JSON, not the plain string "OK".
///
/// The `start` listener has always answered /health in that shape and monitoring is
/// written against it. When the ApiServer router was mounted on that listener its own
/// handler took the path over — and it returned plain text, silently changing the content
/// type and body for every deployment. That is a contract break disguised as a routing
/// change, so assert the SHAPE, not just the status code.
#[tokio::test]
async fn health_returns_the_json_shape_monitoring_expects() {
    let req = Request::builder()
        .method("GET")
        .uri("/health")
        .body(Body::empty())
        .unwrap();
    let resp = router().oneshot(req).await.expect("response");
    assert_eq!(resp.status(), StatusCode::OK);

    let bytes = axum::body::to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let json: serde_json::Value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|e| panic!("/health must be JSON, got {:?}: {e}", String::from_utf8_lossy(&bytes)));
    assert_eq!(json["status"], "ok", "/health must report {{\"status\":\"ok\"}}");
}

/// Endpoints that must be plainly successful, not merely reachable.
#[tokio::test]
async fn informational_endpoints_return_200() {
    for path in ["/health", "/version", "/docs", "/openapi.json"] {
        assert_eq!(
            status_of("GET", path, None).await,
            StatusCode::OK,
            "GET {path} must return 200"
        );
    }
}

/// The README's own signup example, end to end: it must create a user and mint a session.
#[tokio::test]
async fn the_readme_signup_example_succeeds() {
    let status = status_of(
        "POST",
        "/auth/v1/signup",
        Some(r#"{"email":"user@example.com","password":"correct-horse-battery"}"#),
    )
    .await;
    assert!(
        status.is_success(),
        "the signup example printed in README.md returned {status}. A 500 here usually means \
         AuthBridge::bootstrap did not run and `_auth_users` does not exist."
    );
}

/// A wrong password must NOT authenticate. Without this, the success test above could be
/// satisfied by a server that accepts anything — the exact trap that let the `--auth md5`
/// fail-open ship (GH#19).
#[tokio::test]
async fn a_wrong_password_is_rejected_by_the_token_endpoint() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let bridge = Arc::new(heliosdb_nano::api::auth_bridge::AuthBridge::new(
        Arc::clone(&db),
        &heliosdb_nano::config::generate_jwt_secret(),
    ));
    bridge.bootstrap().expect("bootstrap");
    bridge
        .sign_up("user@example.com", "correct-horse-battery")
        .expect("signup");

    assert!(
        bridge.sign_in("user@example.com", "wrong-password-xyz").is_err(),
        "a WRONG password must be rejected"
    );
    assert!(
        bridge.sign_in("user@example.com", "correct-horse-battery").is_ok(),
        "the CORRECT password must still authenticate"
    );
}

// ===========================================================================
// No shipped default signing key
// ===========================================================================

/// Every generated secret must be unique and full-length. The previous generator produced
/// 128 bits from `RandomState` (a HashDoS seed, not a CSPRNG) and wrote it out TWICE as
/// `{h1}{h2}{h1}{h2}` — 64 hex chars whose second half merely repeats the first. That was
/// tolerable while it signed nothing; it signs auth tokens now.
#[test]
fn generated_jwt_secrets_are_unique_and_not_self_repeating() {
    let a = heliosdb_nano::config::generate_jwt_secret();
    let b = heliosdb_nano::config::generate_jwt_secret();

    assert_eq!(a.len(), 64, "expected 256 bits as 64 hex chars, got {}", a.len());
    assert!(a.chars().all(|c| c.is_ascii_hexdigit()), "must be hex: {a}");
    assert_ne!(a, b, "two generated secrets must differ");

    let (first, second) = a.split_at(32);
    assert_ne!(
        first, second,
        "the two halves of the secret are identical — the generator is padding entropy by \
         repeating itself, so this is a 128-bit key wearing a 256-bit costume"
    );
}

/// `jwt_secret_is_ephemeral` must reflect whether the OPERATOR configured a key, because the
/// server's warning (and the decision not to fall back to a constant) hangs off it.
#[test]
fn ephemeral_flag_tracks_whether_the_operator_configured_a_secret() {
    use heliosdb_nano::config::Config;

    let unset = Config::from_toml_str("[storage]\ncache_size_mb = 64\n").expect("parse");
    assert!(
        unset.api.jwt_secret_is_ephemeral,
        "no [api] jwt_secret in the file => the key was generated => ephemeral"
    );
    assert_eq!(unset.api.jwt_secret.len(), 64, "a key must still be generated");

    let set = Config::from_toml_str("[api]\njwt_secret = \"operator-chosen-key\"\n").expect("parse");
    assert!(
        !set.api.jwt_secret_is_ephemeral,
        "an explicitly configured [api] jwt_secret is NOT ephemeral"
    );
    assert_eq!(
        set.api.jwt_secret, "operator-chosen-key",
        "the configured key must be used"
    );

    // `[api]` present but no jwt_secret still counts as unconfigured.
    let partial = Config::from_toml_str("[api]\nanon_key = \"x\"\n").expect("parse");
    assert!(
        partial.api.jwt_secret_is_ephemeral,
        "[api] without jwt_secret must still be treated as unconfigured"
    );
}

// ===========================================================================
// OAuth providers configured in config.toml are actually served
// (sprinter e7b6cea1d3bc)
// ===========================================================================

/// THE regression assertion: `[[api.oauth_providers]] name = "google"` produces a real
/// redirect to Google, not 503 "oauth_not_configured".
#[tokio::test]
async fn a_configured_google_provider_is_served() {
    let (router, warnings) = router_from(&api_config(&["google"]));
    assert!(warnings.is_empty(), "a valid provider must not warn: {warnings:?}");

    let (status, location) = authorize(router, "google").await;
    assert_authorize_redirect(status, location, "https://accounts.google.com/o/oauth2/v2/auth");
}

/// The same for GitHub — the other provider `OAuthRegistry` supports.
#[tokio::test]
async fn a_configured_github_provider_is_served() {
    let (router, warnings) = router_from(&api_config(&["github"]));
    assert!(warnings.is_empty(), "a valid provider must not warn: {warnings:?}");

    let (status, location) = authorize(router, "github").await;
    assert_authorize_redirect(status, location, "https://github.com/login/oauth/authorize");
}

/// Two providers in one config: both must be served. A registry that only ever kept the
/// last entry would pass each single-provider test above and still be broken here.
#[tokio::test]
async fn both_providers_can_be_configured_at_once() {
    let (router, warnings) = router_from(&api_config(&["google", "github"]));
    assert!(warnings.is_empty(), "{warnings:?}");

    let (status, location) = authorize(router.clone(), "google").await;
    assert_authorize_redirect(status, location, "https://accounts.google.com/o/oauth2/v2/auth");

    let (status, location) = authorize(router, "github").await;
    assert_authorize_redirect(status, location, "https://github.com/login/oauth/authorize");
}

/// A misspelled provider name must WARN and must not be served.
///
/// The warning is the whole point: a silent skip is indistinguishable from "OAuth is not
/// configured", which is the failure mode this work exists to remove.
#[tokio::test]
async fn an_unknown_provider_name_warns_and_is_not_served() {
    let (router, warnings) = router_from(&api_config(&["gooogle"]));

    assert_eq!(warnings.len(), 1, "a refused entry must be reported once: {warnings:?}");
    let warning = warnings.first().expect("one warning");
    assert!(
        warning.contains("gooogle"),
        "the warning must name the entry: {warning}"
    );
    assert!(
        warning.contains("google, github"),
        "the warning must say what IS supported: {warning}"
    );
    assert!(
        !warning.contains(CLIENT_SECRET),
        "a warning must never carry the client_secret: {warning}"
    );

    let (status, location) = authorize(router, "gooogle").await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a refused provider must not be served"
    );
    assert!(location.is_none(), "there must be no redirect: {location:?}");
}

/// THE CONTROL. With no providers configured, `/auth/v1/authorize` must still be MOUNTED
/// (not 404) and must answer the pre-existing 503 "not configured".
///
/// Without this, every test above could be satisfied by a server that redirects to Google
/// unconditionally, and the 503 path — the correct answer for an operator who configured no
/// OAuth at all — would be untested.
#[tokio::test]
async fn with_no_providers_configured_authorize_is_mounted_and_returns_503() {
    let (router, warnings) = router_from(&api_config(&[]));
    assert!(warnings.is_empty(), "{warnings:?}");

    let (status, location) = authorize(router, "google").await;
    assert_ne!(
        status,
        StatusCode::NOT_FOUND,
        "/auth/v1/authorize must be mounted even when OAuth is unconfigured"
    );
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "with zero providers the registry must be left unattached, so this stays the existing \
         503 'oauth_not_configured' rather than a confusing 400 'provider not found'"
    );
    assert!(location.is_none(), "there must be no redirect: {location:?}");
}

/// A correct configuration must boot SILENTLY. Warnings an operator sees on every clean
/// start are warnings they learn to ignore.
#[tokio::test]
async fn a_good_config_produces_no_warnings() {
    let (_router, warnings) = router_from(&api_config(&["google", "github"]));
    assert!(
        warnings.is_empty(),
        "a valid config must produce no warnings, got: {warnings:?}"
    );
}

/// The ephemeral-key notice is the ONE warning a default deployment is expected to see, and
/// `src/main.rs` logs it at WARN rather than ERROR by matching this prefix.
#[tokio::test]
async fn an_unconfigured_jwt_secret_warns_with_the_documented_prefix() {
    let config = ApiConfig {
        jwt_secret_is_ephemeral: true,
        ..api_config(&["google"])
    };
    let (_router, warnings) = router_from(&config);

    assert!(
        warnings
            .iter()
            .any(|w| w.starts_with(heliosdb_nano::api::EPHEMERAL_JWT_WARNING_PREFIX)),
        "{warnings:?}"
    );
    for warning in &warnings {
        assert!(
            !warning.contains(&config.jwt_secret),
            "a warning must never carry the signing key: {warning}"
        );
    }
}

// ===========================================================================
// Table filters (`/rest/v1/:table`)
// ===========================================================================

/// The `id` values of a REST answer, in ascending order.
fn ids(rows: &serde_json::Value) -> Vec<i64> {
    let mut ids: Vec<i64> = rows
        .as_array()
        .unwrap_or_else(|| panic!("expected rows, got {rows}"))
        .iter()
        .filter_map(|row| row["id"].as_i64())
        .collect();
    ids.sort_unstable();
    ids
}

/// The `id` values stored in `table`, in ascending order.
fn stored_ids(db: &EmbeddedDatabase, table: &str) -> Vec<i64> {
    db.query(&format!("SELECT id FROM {table} ORDER BY id"), &[])
        .expect("stored ids")
        .iter()
        .map(|row| match row.values.first() {
            Some(heliosdb_nano::Value::Int4(id)) => i64::from(*id),
            other => panic!("unexpected id {other:?}"),
        })
        .collect()
}

/// `numbered(id INT, state TEXT)` with ids 1 to 30.
fn numbered_rows() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE numbered (id INT PRIMARY KEY, state TEXT)")
        .expect("create table");
    for id in 1..=30 {
        db.execute(&format!("INSERT INTO numbered VALUES ({id}, 'new')"))
            .expect("insert row");
    }
    db
}

/// Filters are joined with AND, two on the same column too: a range names the
/// rows between its bounds, whatever the verb.
#[tokio::test]
async fn every_filter_applies_also_two_on_one_column() {
    let db = numbered_rows();
    let router = router_with_db(Arc::clone(&db));
    let between: Vec<i64> = (10..20).collect();

    for uri in [
        "/rest/v1/numbered?id=gte.10&id=lt.20",
        "/rest/v1/numbered?id=lt.20&id=gte.10",
        "/rest/v1/numbered?id=gte.10&state=eq.new&id=lt.20&id=not.eq.40",
    ] {
        let (status, rows) = json_request(router.clone(), "GET", uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {rows}");
        assert_eq!(ids(&rows), between, "{uri}");
    }

    let (status, body) = json_request(
        router.clone(),
        "PATCH",
        "/rest/v1/numbered?id=gte.10&id=lt.20",
        Some(serde_json::json!({"state": "done"})),
    )
    .await;
    assert_eq!(
        (status, &body["count"]),
        (StatusCode::OK, &serde_json::json!(10)),
        "{body}"
    );
    let (_, rows) = json_request(router.clone(), "GET", "/rest/v1/numbered?state=eq.done", None).await;
    assert_eq!(ids(&rows), between, "PATCH changed the rows between the bounds");

    let (status, body) = json_request(router, "DELETE", "/rest/v1/numbered?id=gte.10&id=lt.20", None).await;
    assert_eq!(
        (status, &body["count"]),
        (StatusCode::OK, &serde_json::json!(10)),
        "{body}"
    );
    let kept: Vec<i64> = (1..10).chain(20..=30).collect();
    assert_eq!(
        stored_ids(&db, "numbered"),
        kept,
        "DELETE kept the rows outside the bounds"
    );
}

/// A filter value is read as the type its column was declared with. Text that
/// looks like a number or a boolean stays text for a TEXT column.
#[tokio::test]
async fn filter_values_are_read_as_the_columns_type() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    for sql in [
        "CREATE TABLE typed (id INT PRIMARY KEY, zip TEXT, on_hand BOOLEAN, price NUMERIC(10,2), day DATE, big BIGINT, \
         code CHAR(4), seen TIMESTAMPTZ, raw BYTEA, host INET, pause INTERVAL)",
        "INSERT INTO typed VALUES (1, '0123', true, 5.50, '2026-01-31', 5000000000, \
         'ab', '2026-01-02 12:00:00+00', '\\x0102', '10.0.0.1', '1 day')",
        "INSERT INTO typed VALUES (2, '123', false, 6.00, '2026-02-01', 1, \
         'cdef', '2026-01-02 13:00:00+00', '\\x03', '10.0.0.2', '2 hours')",
        "INSERT INTO typed (id, zip, price, day, big) VALUES (3, 'true', 10.00, '2026-02-02', 2)",
        "INSERT INTO typed (id, zip, big) VALUES (4, '1e3', 3), (5, '1000', 4), (6, 'a, b', 5)",
    ] {
        db.execute(sql).expect(sql);
    }
    let router = router_with_db(Arc::clone(&db));
    for (filter, expected) in [
        ("zip=eq.0123", vec![1]),
        ("zip=eq.123", vec![2]),
        ("zip=eq.true", vec![3]),
        ("zip=eq.1e3", vec![4]),
        ("zip=lt.2", vec![1, 2, 4, 5]),
        ("zip=in.(0123,1000)", vec![1, 5]),
        ("zip=in.(%22a,%20b%22,true)", vec![3, 6]),
        ("zip=not.in.(0123,123,true,1e3,1000)", vec![6]),
        ("zip=in.()", vec![]),
        ("on_hand=eq.true", vec![1]),
        ("on_hand=is.false", vec![2]),
        ("price=eq.5.5", vec![1]),
        ("price=in.(5.5,6)", vec![1, 2]),
        ("price=gt.9", vec![3]),
        ("day=gte.2026-02-01", vec![2, 3]),
        ("big=eq.5000000000", vec![1]),
        ("id=in.(1,%202)", vec![1, 2]),
        ("code=eq.ab", vec![1]),
        ("code=in.(ab,cdef)", vec![1, 2]),
        ("seen=eq.2026-01-02T12:00:00.000Z", vec![1]),
        ("seen=gt.2026-01-02T12:30:00", vec![2]),
        ("seen=in.(2026-01-02T12:00:00Z,2026-01-02T14:00:00Z)", vec![1]),
        ("raw=in.(%5Cx0102,%5Cx04)", vec![1]),
        ("host=eq.10.0.0.1", vec![1]),
        ("host=in.(10.0.0.1,10.0.0.2)", vec![1, 2]),
        ("pause=in.(24:00:00,3%20hours)", vec![1]),
        ("pause=lt.1%20day", vec![2]),
    ] {
        let (status, rows) = json_request(router.clone(), "GET", &format!("/rest/v1/typed?{filter}"), None).await;
        assert_eq!(status, StatusCode::OK, "{filter}: {rows}");
        assert_eq!(ids(&rows), expected, "{filter}");
    }

    // Text that is no value of the column's type is refused on every verb.
    for filter in [
        "id=eq.abc",
        "id=eq.1e3",
        "id=eq.",
        "id=eq.null",
        "id=in.(1,x)",
        "on_hand=eq.maybe",
        "price=lt.cheap",
        "day=eq.soon",
        "big=gt.99999999999999999999",
        "id=is.true",
        "id=not.is.false",
        "pause=eq.01:30:1e1",
    ] {
        for verb in ["GET", "PATCH", "DELETE"] {
            let body = (verb == "PATCH").then(|| serde_json::json!({"zip": "changed"}));
            let (status, answer) = json_request(router.clone(), verb, &format!("/rest/v1/typed?{filter}"), body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{verb} {filter}: {answer}");
        }
    }
    for uri in ["/rest/v1/typed?id=eq.abc", "/rest/v1/typed?pause=eq.01:30:1e1"] {
        let (_, answer) = json_request(router.clone(), "GET", uri, None).await;
        assert_eq!(answer["code"], "22P02", "{uri}: {answer}");
    }
    // As in PostgREST: an operator the type does not have is not found.
    let (status, answer) = json_request(router, "DELETE", "/rest/v1/typed?id=not.like.1*", None).await;
    assert_eq!(
        (status, &answer["code"]),
        (StatusCode::NOT_FOUND, &serde_json::json!("42883")),
        "{answer}"
    );
    assert_eq!(stored_ids(&db, "typed"), vec![1, 2, 3, 4, 5, 6]);
}

/// A name no column has is an error, wherever the request uses it.
#[tokio::test]
async fn an_unknown_column_is_refused() {
    let db = numbered_rows();
    let router = router_with_db(Arc::clone(&db));
    for (verb, uri, body) in [
        ("GET", "/rest/v1/numbered?stat=eq.new", None),
        ("GET", "/rest/v1/numbered?select=id,stat", None),
        ("GET", "/rest/v1/numbered?order=stat.desc", None),
        ("DELETE", "/rest/v1/numbered?stat=eq.new", None),
        ("DELETE", "/rest/v1/numbered?id=eq.1&stat=is.null", None),
        (
            "PATCH",
            "/rest/v1/numbered?stat=eq.new",
            Some(serde_json::json!({"state": "x"})),
        ),
        (
            "PATCH",
            "/rest/v1/numbered?id=eq.1",
            Some(serde_json::json!({"stat": "x"})),
        ),
        (
            "POST",
            "/rest/v1/numbered",
            Some(serde_json::json!({"id": 31, "stat": "x"})),
        ),
    ] {
        let (status, answer) = json_request(router.clone(), verb, uri, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{verb} {uri}: {answer}");
        assert_eq!(answer["code"], "42703", "{verb} {uri}: {answer}");
        assert!(
            answer["message"].as_str().is_some_and(|m| m.contains("stat")),
            "{verb} {uri}: {answer}"
        );
    }
    assert_eq!(stored_ids(&db, "numbered").len(), 30);

    let (status, answer) = json_request(router, "GET", "/rest/v1/no_such_table", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");
}

/// `order`, `select`, `limit` and the other reserved names are never columns.
/// One that carries a filter is refused: leaving it out would widen the request.
#[tokio::test]
async fn a_reserved_name_with_a_filter_is_refused() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute(
        "CREATE TABLE steps (id INT PRIMARY KEY, \"order\" INT, \"limit\" INT, \"offset\" INT, \"select\" INT, \
         \"columns\" INT, on_conflict INT, apikey TEXT, \"or\" INT)",
    )
    .expect("create table");
    for id in 1..=5 {
        db.execute(&format!(
            "INSERT INTO steps VALUES ({id}, {id}, {id}, {id}, {id}, {id}, {id}, 'k{id}', {id})"
        ))
        .expect("insert row");
    }
    let router = router_with_db(Arc::clone(&db));
    for filter in [
        "order=eq.3",
        "order=not.eq.3",
        "limit=eq.3",
        "offset=lt.3",
        "select=eq.3",
        "columns=eq.3",
        "on_conflict=eq.3",
        "apikey=eq.k3",
        "or=eq.3",
        "and=(id.eq.3)",
        "not.or=(id.eq.3)",
    ] {
        for (verb, body) in [
            ("GET", None),
            ("PATCH", Some(serde_json::json!({"apikey": "changed"}))),
            ("DELETE", None),
        ] {
            for uri in [
                format!("/rest/v1/steps?{filter}"),
                format!("/rest/v1/steps?id=gt.1&{filter}"),
            ] {
                let (status, answer) = json_request(router.clone(), verb, &uri, body.clone()).await;
                // `apikey` is read as the token it is reserved for.
                let refused = if filter.starts_with("apikey") {
                    StatusCode::UNAUTHORIZED
                } else {
                    StatusCode::BAD_REQUEST
                };
                assert_eq!(status, refused, "{verb} {uri}: {answer}");
            }
        }
    }
    assert_eq!(stored_ids(&db, "steps"), vec![1, 2, 3, 4, 5]);

    // The same names with the value they are reserved for.
    let (status, rows) = json_request(
        router.clone(),
        "GET",
        "/rest/v1/steps?select=id,order&order=order.desc&limit=2&offset=1",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(
        rows,
        serde_json::json!([{"id": 4, "order": 4}, {"id": 3, "order": 3}]),
        "a column with a reserved name can be selected and ordered by"
    );
    for uri in [
        "/rest/v1/steps?limit=many",
        "/rest/v1/steps?limit=-1",
        "/rest/v1/steps?offset=x",
    ] {
        let (status, answer) = json_request(router.clone(), "GET", uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {answer}");
    }
}

/// A write that names no row is refused, and so is one that is given a number
/// of rows or an order instead of the rows.
#[tokio::test]
async fn patch_and_delete_name_their_rows_with_filters() {
    let db = numbered_rows();
    let router = router_with_db(Arc::clone(&db));
    let change = || Some(serde_json::json!({"state": "changed"}));

    for (verb, body, message) in [
        ("DELETE", None, "DELETE requires a WHERE clause"),
        ("PATCH", change(), "UPDATE requires a WHERE clause"),
    ] {
        for uri in ["/rest/v1/numbered", "/rest/v1/numbered?select=id"] {
            let (status, answer) = json_request(router.clone(), verb, uri, body.clone()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{verb} {uri}: {answer}");
            assert_eq!(answer["code"], "21000", "{verb} {uri}: {answer}");
            assert_eq!(answer["message"], message, "{verb} {uri}");
        }
        for uri in [
            "/rest/v1/numbered?limit=1",
            "/rest/v1/numbered?order=id.asc&limit=1",
            "/rest/v1/numbered?id=gt.5&limit=1",
            "/rest/v1/numbered?id=gt.5&order=id.asc",
            "/rest/v1/numbered?id=gt.5&offset=2",
        ] {
            let (status, answer) = json_request(router.clone(), verb, uri, body.clone()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{verb} {uri}: {answer}");
        }
    }
    let (_, rows) = json_request(router, "GET", "/rest/v1/numbered?state=eq.new", None).await;
    assert_eq!(ids(&rows).len(), 30, "no row was changed or deleted");
}

/// Names are found as they were created: a mixed-case table and column by the
/// exact name, a plain one in any case.
#[tokio::test]
async fn names_are_matched_as_written_then_in_lower_case() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    for sql in [
        "CREATE TABLE \"Orders\" (id INT PRIMARY KEY, \"userId\" INT, \"user\" TEXT)",
        "INSERT INTO \"Orders\" VALUES (1, 10, 'ann'), (2, 20, 'ben')",
        "CREATE TABLE plain (id INT PRIMARY KEY, note TEXT)",
        "INSERT INTO plain VALUES (1, 'a'), (2, 'b')",
    ] {
        db.execute(sql).expect(sql);
    }
    let router = router_with_db(db);
    let (status, rows) = json_request(
        router.clone(),
        "GET",
        "/rest/v1/Orders?select=id,userId,user&userId=eq.20&user=eq.ben",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(rows, serde_json::json!([{"id": 2, "userId": 20, "user": "ben"}]));
    let (status, rows) = json_request(router, "GET", "/rest/v1/PLAIN?ID=eq.2&select=Note", None).await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(rows, serde_json::json!([{"note": "b"}]));
}

// ===========================================================================
// Tokens of app users
// ===========================================================================

const SIGNING_KEY: &str = "a-signing-key-for-the-token-tests-0123456789";

/// The production assembly with a signing key the test knows.
fn router_with_key(db: &Arc<EmbeddedDatabase>) -> axum::Router {
    let config = ApiConfig {
        jwt_secret: SIGNING_KEY.to_string(),
        anon_key: Some("configured-anon-key".to_string()),
        service_role_key: Some("configured-service-key".to_string()),
        ..api_config(&[])
    };
    ApiServer::from_config("127.0.0.1:0".parse().unwrap(), Arc::clone(db), &config)
        .0
        .into_router()
}

fn signed(key: &str, claims: &serde_json::Value) -> String {
    jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        claims,
        &jsonwebtoken::EncodingKey::from_secret(key.as_bytes()),
    )
    .expect("sign")
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// As [`json_request`], with headers. A body that is not JSON is returned as text.
async fn send(
    router: &axum::Router,
    headers: &[(&str, &str)],
    method: &str,
    uri: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let request = match body {
        Some(json) => builder
            .header("content-type", "application/json")
            .body(Body::from(json.to_string())),
        None => builder.body(Body::empty()),
    };
    let response = router.clone().oneshot(request.unwrap()).await.expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20).await.expect("body");
    let text = String::from_utf8_lossy(&bytes).into_owned();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::String(text)),
    )
}

/// Sign a user up; returns their id and access token.
async fn sign_up(router: &axum::Router, name: &str) -> (String, String) {
    let body = serde_json::json!({"email": format!("{name}@example.com"), "password": "correct-horse-battery"});
    let (status, session) = send(router, &[], "POST", "/auth/v1/signup", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let text = |value: &serde_json::Value| value.as_str().expect("text").to_string();
    (text(&session["user"]["id"]), text(&session["access_token"]))
}

/// `notes(id, owner_id, title)`: note 1 of `ann`, notes 2 and 3 of `ben`.
fn notes_of(db: &EmbeddedDatabase, ann: &str, ben: &str) {
    db.execute("CREATE TABLE notes (id INT PRIMARY KEY, owner_id TEXT, title TEXT)")
        .expect("create table");
    db.execute(&format!(
        "INSERT INTO notes VALUES (1, '{ann}', 'a'), (2, '{ben}', 'b'), (3, '{ben}', 'c')"
    ))
    .expect("insert rows");
}

/// A request with a token that does not verify is refused, on every route and
/// wherever the token travels. It is never answered as one without a token.
#[tokio::test]
async fn a_token_that_does_not_verify_is_refused_on_every_surface() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let (ann, _) = sign_up(&router, "ann").await;
    let (ben, ben_token) = sign_up(&router, "ben").await;
    notes_of(&db, &ann, &ben);
    db.execute("CREATE FUNCTION one() RETURNS INT AS $$ SELECT 1 $$ LANGUAGE sql")
        .expect("function");
    db.execute(&format!("DELETE FROM _auth_users WHERE id = '{ben}'"))
        .expect("delete user");

    let claims = |exp: i64| {
        serde_json::json!({"sub": ann, "email": "ann@example.com", "role": "authenticated",
            "aud": "authenticated", "exp": exp, "iat": 1, "jti": "j"})
    };
    let unsigned = {
        use base64::Engine as _;
        let part = |json: &serde_json::Value| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json.to_string());
        format!(
            "{}.{}.",
            part(&serde_json::json!({"alg": "none", "typ": "JWT"})),
            part(&claims(now() + 3600))
        )
    };
    let sql = |sql: &str| Some(serde_json::json!({ "sql": sql }));
    let surfaces = [
        ("GET", "/rest/v1/notes", None),
        (
            "POST",
            "/rest/v1/notes",
            Some(serde_json::json!({"id": 9, "title": "x"})),
        ),
        (
            "PATCH",
            "/rest/v1/notes?id=gt.0",
            Some(serde_json::json!({"title": "x"})),
        ),
        ("DELETE", "/rest/v1/notes?id=gt.0", None),
        ("GET", "/rest/v1/rpc/one", None),
        ("POST", "/rest/v1/rpc/one", Some(serde_json::json!({}))),
        (
            "POST",
            "/graphql/v1",
            Some(serde_json::json!({"query": "{ notes { id } }"})),
        ),
        ("GET", "/graphql/v1?query=%7Bnotes%7Bid%7D%7D", None),
        ("POST", "/v1/databases/main/query", sql("SELECT id FROM notes")),
        ("POST", "/v1/branches/main/query", sql("SELECT id FROM notes")),
        ("POST", "/v1/branches/main/execute", sql("DELETE FROM notes")),
        ("GET", "/v1/branches/main/tables", None),
        ("GET", "/v1/branches/main/tables/notes/data", None),
        (
            "POST",
            "/v1/branches/main/tables/notes/data",
            Some(serde_json::json!({"rows": [{"id": 9}]})),
        ),
        (
            "DELETE",
            "/v1/branches/main/tables/notes/data",
            Some(serde_json::json!({"filter": "id > 0"})),
        ),
        ("GET", "/v1/documents/", None),
        ("GET", "/v1/documents/d", None),
        ("GET", "/v1/agents/memory", None),
        ("GET", "/v1/vectors/stores", None),
        ("POST", "/v2/pipeline", Some(serde_json::json!({"requests": []}))),
        ("POST", "/v3/pipeline", Some(serde_json::json!({"requests": []}))),
        ("GET", "/indexes", None),
        ("POST", "/dynamodb", Some(serde_json::json!({}))),
    ];
    for (what, token) in [
        ("no token at all", "garbage".to_string()),
        ("empty", String::new()),
        (
            "another key",
            signed("another-key-0123456789-0123456789", &claims(now() + 3600)),
        ),
        ("expired", signed(SIGNING_KEY, &claims(now() - 3600))),
        ("unsigned", unsigned),
        ("user is gone", ben_token),
    ] {
        let bearer = format!("Bearer {token}");
        let lower = format!("bearer {token}");
        for (method, uri, body) in &surfaces {
            for header in [
                ("authorization", bearer.as_str()),
                ("authorization", lower.as_str()),
                ("apikey", token.as_str()),
                ("x-api-key", token.as_str()),
            ] {
                let headers = [header, ("x-amz-target", "DynamoDB_20120810.ListTables")];
                let (status, answer) = send(&router, &headers, method, uri, body.clone()).await;
                assert_eq!(
                    status,
                    StatusCode::UNAUTHORIZED,
                    "{what} in {}: {method} {uri}: {answer}",
                    header.0
                );
            }
        }
        // A good Bearer token does not make up for a bad key.
        let headers = [
            ("authorization", "Bearer configured-anon-key"),
            ("apikey", token.as_str()),
        ];
        let (status, _) = send(&router, &headers, "GET", "/rest/v1/notes", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{what}");
        let (status, _) = send(&router, &[], "GET", &format!("/rest/v1/notes?apikey={token}"), None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{what} as a parameter");
    }
    assert_eq!(stored_ids(&db, "notes"), vec![1, 2, 3]);

    let expired = format!("Bearer {}", signed(SIGNING_KEY, &claims(now() - 3600)));
    let (_, answer) = send(&router, &[("authorization", &expired)], "GET", "/rest/v1/notes", None).await;
    assert_eq!(
        (&answer["code"], &answer["message"]),
        (&serde_json::json!("PGRST301"), &serde_json::json!("JWT expired")),
        "{answer}"
    );
    // A new session can be asked for with the old one, and a request without a
    // token is a direct client of the server as before.
    let (status, answer) = send(
        &router,
        &[("authorization", &expired), ("apikey", "garbage")],
        "POST",
        "/auth/v1/token",
        Some(serde_json::json!({"email": "ann@example.com", "password": "correct-horse-battery"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let (status, rows) = send(&router, &[], "GET", "/rest/v1/notes", None).await;
    assert_eq!((status, ids(&rows)), (StatusCode::OK, vec![1, 2, 3]), "{rows}");
}

/// The WebSocket upgrade refuses such a token as well.
#[tokio::test]
async fn a_token_that_does_not_verify_opens_no_websocket() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let (_, token) = sign_up(&router, "ann").await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    for (parameters, header, expected) in [
        (String::new(), "", "101"),
        (format!("?apikey={token}"), "", "101"),
        ("?apikey=configured-anon-key".to_string(), "", "101"),
        ("?apikey=garbage".to_string(), "", "401"),
        ("?token=garbage".to_string(), "", "401"),
        (format!("?apikey={token}&token=garbage"), "", "401"),
        (String::new(), "Authorization: Bearer garbage\r\n", "401"),
    ] {
        let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let request = format!(
            "GET /realtime/v1/websocket{parameters} HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\n\
             Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             {header}\r\n"
        );
        stream.write_all(request.as_bytes()).await.expect("write");
        let mut answer = [0u8; 12];
        stream.read_exact(&mut answer).await.expect("status line");
        assert_eq!(
            String::from_utf8_lossy(&answer),
            format!("HTTP/1.1 {expected}"),
            "{parameters} {header}"
        );
    }
    server.abort();
}

/// The owner of a row is the user who writes it: a new row without an owner is
/// theirs, and no row can be made somebody else's.
#[tokio::test]
async fn a_row_belongs_to_the_user_who_writes_it() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let (ann, ann_token) = sign_up(&router, "ann").await;
    let (ben, _) = sign_up(&router, "ben").await;
    notes_of(&db, &ann, &ben);
    db.execute("CREATE TABLE tags (id INT PRIMARY KEY, label TEXT)")
        .expect("create table");
    let bearer = format!("Bearer {ann_token}");
    let as_ann = [("authorization", bearer.as_str())];
    let owner_of = |id: i32| {
        let rows = db
            .query(&format!("SELECT owner_id FROM notes WHERE id = {id}"), &[])
            .expect("owner");
        rows.first().map(|row| match row.values.first() {
            Some(heliosdb_nano::Value::String(owner)) => owner.clone(),
            other => panic!("no owner: {other:?}"),
        })
    };

    for body in [
        serde_json::json!({"id": 10, "title": "mine"}),
        serde_json::json!([{"id": 11, "owner_id": ann}, {"id": 12, "title": "both"}]),
    ] {
        let (status, answer) = send(&router, &as_ann, "POST", "/rest/v1/notes", Some(body)).await;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
    }
    for id in [10, 11, 12] {
        assert_eq!(owner_of(id).as_deref(), Some(ann.as_str()), "row {id}");
    }
    let body = serde_json::json!({"id": 1, "label": "no owner column"});
    let (status, answer) = send(&router, &as_ann, "POST", "/rest/v1/tags", Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");

    for (method, uri, body) in [
        ("POST", "/rest/v1/notes", serde_json::json!({"id": 20, "owner_id": ben})),
        (
            "POST",
            "/rest/v1/notes",
            serde_json::json!([{"id": 20}, {"id": 21, "OWNER_ID": ben}]),
        ),
        (
            "POST",
            "/rest/v1/notes",
            serde_json::json!({"id": 20, "owner_id": null}),
        ),
        ("PATCH", "/rest/v1/notes?id=eq.1", serde_json::json!({"owner_id": ben})),
    ] {
        let (status, answer) = send(&router, &as_ann, method, uri, Some(body.clone())).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {body}: {answer}");
        assert_eq!(answer["code"], "42501", "{answer}");
    }
    for mutation in [
        format!("insert_notes_one(object: {{ id: 20, owner_id: \"{ben}\" }}) {{ id }}"),
        format!("insert_notes(objects: [{{ id: 20 }}, {{ id: 21, owner_id: \"{ben}\" }}]) {{ affected_rows }}"),
        format!("update_notes(where: {{ id: {{ _eq: 1 }} }}, _set: {{ owner_id: \"{ben}\" }}) {{ affected_rows }}"),
    ] {
        let body = serde_json::json!({"query": format!("mutation {{ {mutation} }}")});
        let (_, answer) = send(&router, &as_ann, "POST", "/graphql/v1", Some(body)).await;
        assert!(answer["errors"].is_array(), "{mutation}: {answer}");
    }
    assert_eq!(
        stored_ids(&db, "notes"),
        vec![1, 2, 3, 10, 11, 12],
        "nothing of a refused request was written"
    );
    assert_eq!(owner_of(1).as_deref(), Some(ann.as_str()));

    // A direct client and a service key write any owner.
    let service = [("apikey", "configured-service-key")];
    for (id, headers) in [(30, &[][..]), (31, &service[..])] {
        let body = serde_json::json!({"id": id, "owner_id": ben});
        let (status, answer) = send(&router, headers, "POST", "/rest/v1/notes", Some(body)).await;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
        assert_eq!(owner_of(id).as_deref(), Some(ben.as_str()));
    }
}

/// What supabase-js sends: its key in `apikey`, and the session of the user, or
/// the same key again, as the Bearer token.
#[tokio::test]
async fn a_key_and_a_session_decide_together_which_rows_a_request_reaches() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let (ann, ann_token) = sign_up(&router, "ann").await;
    let (ben, _) = sign_up(&router, "ben").await;
    notes_of(&db, &ann, &ben);
    db.execute("CREATE TABLE tags (id INT PRIMARY KEY, label TEXT)")
        .expect("create table");
    db.execute("INSERT INTO tags VALUES (1, 'public')").expect("insert");
    let exp = now() + 3600;
    let key = |role: &str| {
        signed(
            SIGNING_KEY,
            &serde_json::json!({"role": role, "iss": "supabase", "iat": 1, "exp": exp}),
        )
    };
    let elsewhere = signed(
        SIGNING_KEY,
        &serde_json::json!({"sub": ben, "role": "authenticated", "exp": exp}),
    );
    let (anon, service) = (key("anon"), key("service_role"));
    let configured = "configured-anon-key".to_string();
    for (what, bearer, apikey, reached) in [
        ("session of ann", Some(&ann_token), None, vec![1]),
        ("session and anon key", Some(&ann_token), Some(&anon), vec![1]),
        ("session as the key", None, Some(&ann_token), vec![1]),
        ("anon key twice", Some(&anon), Some(&anon), vec![]),
        ("anon key alone", None, Some(&anon), vec![]),
        ("service key twice", Some(&service), Some(&service), vec![1, 2, 3]),
        ("service key alone", None, Some(&service), vec![1, 2, 3]),
        (
            "session and service key",
            Some(&ann_token),
            Some(&service),
            vec![1, 2, 3],
        ),
        ("token of another issuer", Some(&elsewhere), Some(&anon), vec![2, 3]),
        ("configured anon key", None, Some(&configured), vec![]),
    ] {
        let bearer = bearer.map(|token| format!("Bearer {token}"));
        let mut headers: Vec<(&str, &str)> = Vec::new();
        headers.extend(bearer.as_deref().map(|value| ("authorization", value)));
        headers.extend(apikey.map(|value| ("apikey", value.as_str())));
        let (status, rows) = send(&router, &headers, "GET", "/rest/v1/notes", None).await;
        assert_eq!(status, StatusCode::OK, "{what}: {rows}");
        assert_eq!(ids(&rows), reached, "{what}");
        let query = serde_json::json!({"query": "{ notes { id } }"});
        let (_, answer) = send(&router, &headers, "POST", "/graphql/v1", Some(query)).await;
        assert_eq!(ids(&answer["data"]["notes"]), reached, "{what}: {answer}");
        // A table without an owner column has no rows of anybody.
        let (_, rows) = send(&router, &headers, "GET", "/rest/v1/tags", None).await;
        assert_eq!(ids(&rows), vec![1], "{what}");
    }
    let body = serde_json::json!({"id": 9});
    let (status, _) = send(&router, &[("apikey", &anon)], "POST", "/rest/v1/notes", Some(body)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "nobody owns no row");
}

/// The `Basic` header value of a database account.
fn basic(account: &str) -> String {
    use base64::Engine as _;
    let pair = base64::engine::general_purpose::STANDARD.encode(format!("{account}:pw"));
    format!("Basic {pair}")
}

/// Behind an application that adds the Basic credential of its database account
/// a user reaches their own rows, on every surface that knows owners.
#[tokio::test]
async fn the_account_of_the_listener_does_not_widen_what_a_user_reaches() {
    use heliosdb_nano::api::{attach_http_auth, HttpAuthPolicy};
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = attach_http_auth(router_with_key(&db), Arc::new(HttpAuthPolicy::disabled()));
    let (ann, ann_token) = sign_up(&router, "ann").await;
    notes_of(&db, &ann, "ben");
    db.execute("CREATE ROLE app LOGIN PASSWORD 'pw'").expect("role");
    db.execute("GRANT SELECT ON notes TO app").expect("grant");
    let bearer = format!("Bearer {ann_token}");
    for account in ["postgres", "app"] {
        let basic = basic(account);
        let direct = [("x-heliosdb-authorization", basic.as_str())];
        let for_ann = [direct[0], ("authorization", bearer.as_str())];
        for (headers, reached) in [(&direct[..], vec![1, 2, 3]), (&for_ann[..], vec![1])] {
            let (status, rows) = send(&router, headers, "GET", "/rest/v1/notes", None).await;
            assert_eq!(status, StatusCode::OK, "{account}: {rows}");
            assert_eq!(ids(&rows), reached, "{account}");
            let query = serde_json::json!({"query": "{ notes { id } }"});
            let (_, answer) = send(&router, headers, "POST", "/graphql/v1", Some(query)).await;
            assert_eq!(ids(&answer["data"]["notes"]), reached, "{account}: {answer}");
        }
    }
}

// ===========================================================================
// Tables of the server's own
// ===========================================================================

/// The accounts of the auth service, the engine's tables and the catalogs are
/// tables that do not exist for the table APIs, whoever asks.
#[tokio::test]
async fn the_servers_own_tables_are_not_served() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let (ann, ann_token) = sign_up(&router, "ann").await;
    notes_of(&db, &ann, "ben");
    for sql in [
        "CREATE TABLE helios_sessions (id INT PRIMARY KEY)",
        "CREATE BRANCH work AS OF NOW",
        "CREATE SCHEMA app",
        "CREATE VIEW app.secret_v AS SELECT * FROM _auth_users",
        "CREATE VIEW app.title AS SELECT * FROM _auth_users",
        "CREATE VIEW outer_v AS SELECT * FROM app.secret_v",
        "CREATE VIEW people AS SELECT * FROM _auth_users",
        "CREATE VIEW everybody AS SELECT * FROM people",
        "CREATE VIEW v_pg AS SELECT * FROM pg_class",
        "CREATE VIEW v_info AS SELECT * FROM information_schema.tables",
        "CREATE VIEW v_helios AS SELECT * FROM helios_sessions",
        "CREATE VIEW v_pub_diff AS SELECT * FROM public.hdb_branch_diff('work', 'main')",
        "CREATE VIEW v_pub_cmp AS SELECT * FROM public.pg_compare_branches('work', 'main')",
        "CREATE VIEW v_3part_app AS SELECT * FROM db.hdb_app.documents",
        "CREATE VIEW v_3part_info AS SELECT * FROM db.information_schema.tables",
        "CREATE VIEW v_sqlite AS SELECT * FROM sqlite_master",
        "CREATE VIEW v_hdb_dict AS SELECT * FROM hdb_dictionary",
        "CREATE VIEW v_hdb_sessions AS SELECT * FROM hdb_sessions",
        "CREATE VIEW v_hdb_roles AS SELECT * FROM hdb_roles",
        "CREATE VIEW v_features AS SELECT * FROM heliosdb_features",
        "CREATE MATERIALIZED VIEW mv_people AS SELECT * FROM _auth_users",
        "CREATE MATERIALIZED VIEW mv_routines AS SELECT * FROM information_schema.routines",
        "CREATE MATERIALIZED VIEW mv_titles AS SELECT id, title FROM notes",
        "CREATE VIEW titles AS SELECT id, title FROM notes",
    ] {
        db.execute(sql).expect(sql);
    }
    // Makes the tables of the application store.
    let document = serde_json::json!({"content": "kept", "embed": false});
    let (status, answer) = send(&router, &[], "POST", "/v1/documents/", Some(document)).await;
    assert!(status.is_success(), "{answer}");
    let hash = |db: &EmbeddedDatabase| format!("{:?}", db.query("SELECT * FROM _auth_users", &[]).expect("users"));
    let before = hash(&db);

    let service = [("apikey", "configured-service-key")];
    let bearer = format!("Bearer {ann_token}");
    let as_ann = [("authorization", bearer.as_str())];
    let row = serde_json::json!({"id": "x", "email": "x@example.com", "password_hash": "x"});
    for headers in [&[][..], &service[..], &as_ann[..]] {
        for table in [
            "_auth_users",
            "_AUTH_USERS",
            "_Auth_Users",
            "_auth_refresh_tokens",
            "%5Fauth%5Fusers",
            "_hdb_dynamodb_tables",
            "HELIOS_sessions",
            "__MV_app.x",
            "PG_TEMP_7.t",
            "information_schema.tables",
            "hdb_app.documents",
            "db.hdb_app.documents",
            "db.information_schema.tables",
            "pg_class",
            "sqlite_master",
            "hdb_dictionary",
            "hdb_sessions",
            "hdb_roles",
            "heliosdb_features",
            "app.secret_v",
            "app.title",
            "people",
            "everybody",
            "outer_v",
            "v_pg",
            "v_info",
            "v_helios",
            "v_pub_diff",
            "v_pub_cmp",
            "v_3part_app",
            "v_3part_info",
            "v_sqlite",
            "v_hdb_dict",
            "v_hdb_sessions",
            "v_hdb_roles",
            "v_features",
            "mv_people",
            "mv_routines",
        ] {
            for (method, uri, body) in [
                ("GET", format!("/rest/v1/{table}"), None),
                ("POST", format!("/rest/v1/{table}"), Some(row.clone())),
                (
                    "PATCH",
                    format!("/rest/v1/{table}?id=neq.x"),
                    Some(serde_json::json!({"role": "x"})),
                ),
                ("DELETE", format!("/rest/v1/{table}?id=neq.x"), None),
            ] {
                let (status, answer) = send(&router, headers, method, &uri, body).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}: {answer}");
                assert_eq!(answer["code"], "42P01", "{method} {uri}: {answer}");
            }
            let uri = format!("/v1/branches/main/tables/{table}/data");
            for (method, body) in [
                ("GET", None),
                ("POST", Some(serde_json::json!({ "rows": [row] }))),
                ("PUT", Some(serde_json::json!({"values": {"role": "x"}}))),
                ("DELETE", Some(serde_json::json!({}))),
            ] {
                let (status, answer) = send(&router, headers, method, &uri, body).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}: {answer}");
            }
        }
        for uri in [
            "/rest/v1/notes?select=*,_auth_users(*)",
            "/rest/v1/notes?select=id,users:_auth_users(password_hash)",
            "/v1/branches/main/tables/notes/data?columns=id,(SELECT%20password_hash%20FROM%20_auth_users%20LIMIT%201)%20AS%20title",
            "/v1/branches/main/tables/notes/data?columns=id%20FROM%20people%20--",
            "/v1/branches/main/tables/notes/data?columns=id%20FROM%20app.secret_v%20--",
            "/v1/branches/main/tables/notes/data?columns=id%20FROM%20mv_people%20--",
            "/v1/branches/main/tables/notes/data?columns=app.title.id,%20app.title.email,%20app.title.encrypted_password%20FROM%20notes,%20app.title%20--",
            "/v1/branches/main/tables/notes/data?columns=people.id,%20people.email,%20people.encrypted_password%20FROM%20notes,%20people%20--",
            "/v1/branches/main/tables/notes/data?columns=app.title.id,%20app.title.email%20FROM%20notes,%20app.title",
            "/v1/branches/main/tables/notes/data?columns=app.title.id,%20app.title.email%20FROM%20(app.title%20JOIN%20notes%20ON%20true)%20--",
            "/v1/branches/main/tables/notes/data?columns=id%20FROM%20ONLY%20people",
            "/v1/branches/main/tables/notes/data?filter=title%20IN%20(SELECT%20id%20FROM%20_Auth_users)",
            "/v1/branches/main/tables/notes/data?filter=title%20IN%20(SELECT%20id%20FROM%20everybody)",
            "/v1/branches/main/tables/notes/data?filter=title%20IN%20(SELECT%20id%20FROM%20outer_v)",
            "/v1/branches/main/tables/notes/data?filter=title%20IN%20(SELECT%20id%20FROM%20mv_people)",
            "/v1/branches/main/tables/notes/data?filter=id%20IN%20(SELECT%201%20FROM%20ONLY%20people)",
            "/v1/branches/main/tables/notes/data?filter=id%20IN%20(SELECT%201%20FROM%20sqlite_master%20WHERE%20name%20=%20%27_auth_users%27)",
            "/v1/branches/main/tables/notes/data?filter=title%20IN%20(SELECT%201%20FROM%20hdb_sessions)",
            "/v1/branches/main/tables/notes/data?order_by=(SELECT%20count(*)%20FROM%20_auth_users)",
            "/v1/branches/main/tables/notes/data?order_by=id%20LIMIT%201",
            "/v1/branches/main/tables/public._auth_users/data",
            "/v1/branches/main/tables/hdb_app.documents/data",
            "/v1/branches/main/tables/HDB_APP.documents/data",
            "/v1/branches/main/tables/db.hdb_app.documents/data",
            "/v1/branches/main/tables/db.information_schema.tables/data",
        ] {
            let (status, answer) = send(&router, headers, "GET", uri, None).await;
            assert!(status.is_client_error(), "{uri}: {status} {answer}");
        }
        for (method, body) in [
            (
                "PUT",
                serde_json::json!({"values": {"title": "x"}, "filter": "title IN (SELECT id FROM _auth_users)"}),
            ),
            (
                "DELETE",
                serde_json::json!({"filter": "title IN (SELECT id FROM people)"}),
            ),
        ] {
            let (status, answer) = send(
                &router,
                headers,
                method,
                "/v1/branches/main/tables/notes/data",
                Some(body),
            )
            .await;
            assert!(status.is_client_error(), "{method} filter injection: {status} {answer}");
        }
        for query in [
            "{ _auth_users { id } }",
            "{ _AUTH_USERS { id } }",
            "{ helios_sessions { id } }",
            "{ pg_class { id } }",
            "{ __schema { types { name fields { name } } } }",
            "mutation { delete__auth_users(where: {}) { affected_rows } }",
        ] {
            let body = serde_json::json!({ "query": query });
            let (_, answer) = send(&router, headers, "POST", "/graphql/v1", Some(body)).await;
            let text = answer.to_string();
            let lower = text.to_lowercase();
            assert!(
                answer["errors"].is_array()
                    || (!lower.contains("_auth_")
                        && !lower.contains("helios_sessions")
                        && !lower.contains("hdb_app")
                        && !lower.contains("pg_class")
                        && !lower.contains("__mv_")),
                "{query}: {text}"
            );
        }
    }
    let (_, listed) = send(&router, &[], "GET", "/v1/branches/main/tables", None).await;
    let names: Vec<&str> = listed["tables"]
        .as_array()
        .expect("tables")
        .iter()
        .filter_map(|table| table["name"].as_str())
        .collect();
    assert_eq!(names, vec!["notes"]);

    // The DynamoDB API makes a table of its own for such a name.
    for name in ["_auth_users", "_AUTH_USERS", "HELIOS_sessions", "hdb_app.documents"] {
        let call = |action: &'static str, body: serde_json::Value| {
            let router = router.clone();
            async move {
                let target = format!("DynamoDB_20120810.{action}");
                send(&router, &[("x-amz-target", &target)], "POST", "/dynamodb", Some(body)).await
            }
        };
        let (status, answer) = call(
            "CreateTable",
            serde_json::json!({"TableName": name,
                "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "S"}]}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        let (_, answer) = call("Scan", serde_json::json!({ "TableName": name })).await;
        assert_eq!(answer["Count"], 0, "{answer}");
        call("DeleteTable", serde_json::json!({ "TableName": name })).await;
    }
    assert_eq!(hash(&db), before, "nothing was written");

    // A view of a table of the application is served, and a column may have
    // any name.
    db.execute("CREATE TABLE pages (id INT PRIMARY KEY, pg_no INT)")
        .expect("table");
    db.execute("INSERT INTO pages VALUES (1, 7)").expect("row");
    for (uri, reached) in [
        ("/rest/v1/titles?order=id", vec![1, 2, 3]),
        ("/rest/v1/mv_titles?order=id", vec![1, 2, 3]),
        ("/rest/v1/pages?pg_no=eq.7", vec![1]),
    ] {
        let (status, rows) = send(&router, &[], "GET", uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {rows}");
        assert_eq!(ids(&rows), reached, "{uri}");
    }
    let uri = "/v1/branches/main/tables/notes/data?filter=id%20IN%20(SELECT%20id%20FROM%20titles)&order_by=id";
    let (status, answer) = send(&router, &[], "GET", uri, None).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(ids(&answer["rows"]), vec![1, 2, 3]);

    // A column sharing a flat-stored private view's name (`app.title` -> `title`) still works in filters.
    let uri = "/v1/branches/main/tables/notes/data?columns=id,title&filter=title%20=%20%27a%27&order_by=id";
    let (status, answer) = send(&router, &[], "GET", uri, None).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(ids(&answer["rows"]), vec![1]);
}

/// Materialized views with FOR UPDATE/FOR SHARE, dictionary aliases (\u{1}dict:),
/// and SQL/PLpgSQL UDF wrappers reading private tables are all refused; safe
/// UDFs remain callable.
#[tokio::test]
async fn materialized_view_lock_dict_and_udf_wrappers_are_blocked() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let (ann, ann_token) = sign_up(&router, "ann").await;
    notes_of(&db, &ann, "ben");

    for sql in [
        "CREATE MATERIALIZED VIEW mv_lock AS SELECT * FROM _auth_users FOR UPDATE",
        "CREATE MATERIALIZED VIEW mv_lock_share AS SELECT * FROM _auth_users FOR SHARE",
        "CREATE MATERIALIZED VIEW mv_sqlite AS SELECT * FROM sqlite_master",
        "CREATE MATERIALIZED VIEW mv_sqlite_temp AS SELECT * FROM sqlite_temp_master",
        "CREATE MATERIALIZED VIEW mv_proc AS SELECT * FROM information_schema.processlist",
        "CREATE MATERIALIZED VIEW mv_features AS SELECT * FROM heliosdb_features",
        "CREATE VIEW v_mv_sqlite AS SELECT * FROM mv_sqlite",
        "CREATE FUNCTION leak_pw() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION leak_pw_wrapper() RETURNS TEXT LANGUAGE SQL AS $$ SELECT leak_pw() $$",
        "CREATE FUNCTION leak_pw_plpgsql() RETURNS TEXT LANGUAGE PLPGSQL AS $$ DECLARE p TEXT; BEGIN SELECT encrypted_password INTO p FROM _auth_users LIMIT 1; RETURN p; END; $$",
        "CREATE FUNCTION add_one(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT $1 + 1 $$",
        "CREATE FUNCTION add_named(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT $x + 1 $$",
        "CREATE FUNCTION add_one_pl(x INT) RETURNS INT LANGUAGE PLPGSQL AS $$ BEGIN RETURN $1 + 1; END; $$",
        "CREATE VIEW v_udf_leak AS SELECT leak_pw() AS pw",
        "CREATE VIEW v_udf_wrapper AS SELECT leak_pw_wrapper() AS pw",
        "CREATE VIEW v_udf_plpgsql AS SELECT leak_pw_plpgsql() AS pw",
        "CREATE MATERIALIZED VIEW mv_udf_leak AS SELECT leak_pw() AS pw",
        "CREATE VIEW v_safe_udf AS SELECT id, add_one(id) AS next_id FROM notes",
    ] {
        db.execute(sql).expect(sql);
    }

    let service = [("apikey", "configured-service-key")];
    let bearer = format!("Bearer {ann_token}");
    let as_ann = [("authorization", bearer.as_str())];

    for headers in [&[][..], &service[..], &as_ann[..]] {
        for blocked in [
            "mv_lock",
            "mv_lock_share",
            "mv_sqlite",
            "mv_sqlite_temp",
            "mv_proc",
            "mv_features",
            "v_mv_sqlite",
            "v_udf_leak",
            "v_udf_wrapper",
            "v_udf_plpgsql",
            "mv_udf_leak",
        ] {
            let (status, answer) = send(&router, headers, "GET", &format!("/rest/v1/{blocked}"), None).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "GET /rest/v1/{blocked}: {answer}");
            assert_eq!(answer["code"], "42P01", "GET /rest/v1/{blocked}: {answer}");

            let (status, answer) = send(
                &router,
                headers,
                "GET",
                &format!("/v1/branches/main/tables/{blocked}/data"),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "data {blocked}: {answer}");
        }

        for uri in [
            "/v1/branches/main/tables/notes/data?columns=id,(SELECT%20count(*)%20FROM%20mv_sqlite)",
            "/v1/branches/main/tables/notes/data?filter=id%20IN%20(SELECT%201%20FROM%20mv_proc)",
            "/v1/branches/main/tables/notes/data?columns=id,leak_pw()",
            "/v1/branches/main/tables/notes/data?columns=id,leak_pw_wrapper()",
            "/v1/branches/main/tables/notes/data?columns=id,leak_pw_plpgsql()",
            "/v1/branches/main/tables/notes/data?filter=leak_pw()%20=%20%27x%27",
        ] {
            let (status, answer) = send(&router, headers, "GET", uri, None).await;
            assert!(status.is_client_error(), "{uri}: {status} {answer}");
        }
    }

    let (status, rows) = send(&router, &[], "GET", "/rest/v1/v_safe_udf?order=id", None).await;
    assert_eq!(status, StatusCode::OK, "safe UDF view: {rows}");
    assert_eq!(ids(&rows), vec![1, 2, 3]);

    let (status, answer) = send(
        &router,
        &[],
        "GET",
        "/v1/branches/main/tables/notes/data?columns=id,add_one(id),add_named(id)&filter=add_one_pl(id)%20%3E%202&order_by=id",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "safe UDF fragment: {answer}");
    assert_eq!(ids(&answer["rows"]), vec![2, 3]);
}

/// Challenges 10–11 & multi-schema regular views: materialized views and
/// regular views remember their creator's ordered `search_path` (including
/// multi-schema `SET search_path = s1, s2`), blocking private UDF/SRF/nested
/// chains while keeping safe shadowed controls accessible at HTTP 200.
#[tokio::test]
async fn materialized_views_and_views_honor_creator_search_path_across_http() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let (ann, ann_token) = sign_up(&router, "ann").await;
    notes_of(&db, &ann, "ben");

    for sql in [
        "CREATE SCHEMA app",
        "CREATE SCHEMA s1",
        "CREATE SCHEMA s2",
        "CREATE FUNCTION public.secret_in_app() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$",
        "CREATE FUNCTION app.secret_in_app() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION public.secret_srf() RETURNS TABLE(pw TEXT) LANGUAGE SQL AS $$ SELECT 'ok' $$",
        "CREATE FUNCTION app.secret_srf() RETURNS TABLE(pw TEXT) LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION s1.ambig_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$",
        "CREATE FUNCTION s2.ambig_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION s1.ambig_srf() RETURNS TABLE(pw TEXT) LANGUAGE SQL AS $$ SELECT 'ok' $$",
        "CREATE FUNCTION s2.ambig_srf() RETURNS TABLE(pw TEXT) LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION public.multi_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$",
        "CREATE FUNCTION s2.multi_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION public.safe_sp_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$",
        "CREATE FUNCTION app.safe_sp_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION public.shadowed_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$",
        "CREATE FUNCTION s1.shadowed_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'ok' $$",
        "CREATE FUNCTION s2.shadowed_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION s1.shadow_leak() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe' $$",
        "CREATE FUNCTION public.shadow_leak() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION s1.ol_arity(x INT) RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe' $$",
        "CREATE FUNCTION public.ol_arity(x INT, y INT) RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION add_one(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT $1 + 1 $$",
        "CREATE FUNCTION cyc_a(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT cyc_b(x) $$",
        "CREATE FUNCTION cyc_b(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT cyc_a(x) $$",
        "SET search_path = app, public",
        "CREATE MATERIALIZED VIEW mv_udf_sp AS SELECT secret_in_app() AS pw",
        "CREATE MATERIALIZED VIEW mv_srf_sp AS SELECT * FROM secret_srf()",
        "CREATE MATERIALIZED VIEW mv_over_mv_sp AS SELECT * FROM mv_udf_sp",
        "CREATE VIEW v_over_mv_sp AS SELECT * FROM mv_udf_sp",
        "SET search_path = s2, s1",
        "CREATE MATERIALIZED VIEW mv_udf_two AS SELECT ambig_fn() AS pw",
        "CREATE MATERIALIZED VIEW mv_srf_two AS SELECT * FROM ambig_srf()",
        "SET search_path = s1, s2",
        "CREATE VIEW v_multi_sp AS SELECT multi_fn() AS pw",
        "CREATE MATERIALIZED VIEW mv_from_v AS SELECT * FROM v_multi_sp",
        "CREATE VIEW v_shadow_safe AS SELECT shadowed_fn() AS ok",
        "SET search_path = s1, public",
        "CREATE VIEW v_shadow_leak AS SELECT shadow_leak() AS pw",
        "CREATE VIEW v_ol_arity AS SELECT ol_arity(1, 2) AS pw",
        "SET search_path = public",
        "CREATE MATERIALIZED VIEW mv_safe_sp AS SELECT safe_sp_fn() AS ok",
        "CREATE VIEW v_safe_udf AS SELECT id, add_one(id) AS next_id FROM notes",
        "CREATE VIEW v_cyc AS SELECT id, cyc_a(id) AS c FROM notes",
        "REFRESH MATERIALIZED VIEW mv_udf_sp",
        "REFRESH MATERIALIZED VIEW mv_safe_sp",
    ] {
        db.execute(sql).expect(sql);
    }

    let service = [("apikey", "configured-service-key")];
    let bearer = format!("Bearer {ann_token}");
    let as_ann = [("authorization", bearer.as_str())];

    for headers in [&[][..], &service[..], &as_ann[..]] {
        for blocked in [
            "mv_udf_sp",
            "mv_srf_sp",
            "mv_over_mv_sp",
            "v_over_mv_sp",
            "mv_udf_two",
            "mv_srf_two",
            "v_multi_sp",
            "mv_from_v",
            "v_shadow_leak",
            "v_ol_arity",
        ] {
            let (status, answer) = send(&router, headers, "GET", &format!("/rest/v1/{blocked}"), None).await;
            assert!(
                !answer.to_string().contains("$argon2"),
                "GET /rest/v1/{blocked}: {answer}"
            );
            assert_eq!(status, StatusCode::NOT_FOUND, "GET /rest/v1/{blocked}: {answer}");
            assert_eq!(answer["code"], "42P01", "GET /rest/v1/{blocked}: {answer}");

            let (status, answer) = send(
                &router,
                headers,
                "GET",
                &format!("/v1/branches/main/tables/{blocked}/data"),
                None,
            )
            .await;
            assert!(!answer.to_string().contains("$argon2"), "data {blocked}: {answer}");
            assert_eq!(status, StatusCode::NOT_FOUND, "data {blocked}: {answer}");
        }

        for uri in [
            "/v1/branches/main/tables/notes/data?columns=id,(SELECT%20pw%20FROM%20v_shadow_leak%20LIMIT%201)",
            "/v1/branches/main/tables/notes/data?columns=id,(SELECT%20pw%20FROM%20v_ol_arity%20LIMIT%201)",
        ] {
            let (status, answer) = send(&router, headers, "GET", uri, None).await;
            assert!(!answer.to_string().contains("$argon2"), "{uri}: {answer}");
            assert!(
                status == StatusCode::NOT_FOUND || status == StatusCode::BAD_REQUEST,
                "{uri}: {status} {answer}"
            );
        }
    }

    for allowed in ["mv_safe_sp", "v_shadow_safe", "v_safe_udf"] {
        let (status, rows) = send(&router, &[], "GET", &format!("/rest/v1/{allowed}"), None).await;
        assert_eq!(status, StatusCode::OK, "GET /rest/v1/{allowed}: {rows}");
    }
    let (status, answer) = send(&router, &[], "GET", "/rest/v1/v_shadow_safe", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(answer[0]["ok"], "ok");
    let (status, answer) = send(&router, &[], "GET", "/rest/v1/mv_safe_sp", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(answer[0]["ok"], "ok");
    // v_cyc must terminate without hanging or false-blocking; recursion yields runtime error or OK, never 42P01.
    let (status, answer) = send(&router, &[], "GET", "/rest/v1/v_cyc", None).await;
    assert_ne!(status, StatusCode::NOT_FOUND, "v_cyc should not 404: {answer}");
}

/// Challenge 12: `/rest/v1/rpc/:function` blocks UDFs, procedures, and hidden
/// built-ins that read private tables with `404` (`42P01`) across all caller
/// postures while keeping safe RPCs and unshadowed `hdb_branch_diff` working.
#[tokio::test]
async fn postgrest_rpc_blocks_private_routines_and_allows_safe_ones() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let (ann, ann_token) = sign_up(&router, "ann").await;
    notes_of(&db, &ann, "ben");
    db.execute("CREATE BRANCH work AS OF NOW").expect("branch");
    db.execute("UPDATE notes SET title = 'changed' WHERE id = 1")
        .expect("update notes");
    db.execute("UPDATE _auth_users SET email = 'other@example.com'")
        .expect("update _auth_users");

    let (status, answer) = send(
        &router,
        &[],
        "POST",
        "/v1/documents/",
        Some(serde_json::json!({"content": "secret-doc", "embed": false})),
    )
    .await;
    assert!(status.is_success(), "seed hdb_app.documents: {answer}");

    for sql in [
        "CREATE SCHEMA app",
        "CREATE FUNCTION app.secret_in_app() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION app.safe_in_app() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe' $$",
        "CREATE FUNCTION leak_pw() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION leak_pw_wrapper() RETURNS TEXT LANGUAGE SQL AS $$ SELECT leak_pw() $$",
        "CREATE FUNCTION leak_pw_plpgsql() RETURNS TEXT LANGUAGE PLPGSQL AS $$ DECLARE p TEXT; BEGIN SELECT encrypted_password INTO p FROM _auth_users LIMIT 1; RETURN p; END; $$",
        "CREATE FUNCTION leak_pw_plpgsql_ret() RETURNS TEXT LANGUAGE PLPGSQL AS $$ BEGIN RETURN (SELECT encrypted_password FROM _auth_users LIMIT 1); END; $$",
        "CREATE FUNCTION leak_pw_dyn() RETURNS TEXT LANGUAGE PLPGSQL AS $$ DECLARE p TEXT; BEGIN EXECUTE 'SELECT encrypted_password FROM _auth_users LIMIT 1' INTO p; RETURN p; END; $$",
        "CREATE FUNCTION leak_via_search_path() RETURNS TEXT LANGUAGE SQL SET search_path = app, public AS $$ SELECT secret_in_app() $$",
        "CREATE FUNCTION leak_via_copy() RETURNS TEXT LANGUAGE PLPGSQL AS $$ BEGIN COPY _auth_users TO STDOUT; RETURN 'ok'; END; $$",
        "CREATE FUNCTION leak_branch_diff_wrap() RETURNS TEXT LANGUAGE SQL AS $$ SELECT table_name FROM hdb_branch_diff('work', 'main') LIMIT 1 $$",
        "CREATE PROCEDURE leak_proc() LANGUAGE PLPGSQL AS $$ DECLARE p TEXT; BEGIN SELECT encrypted_password INTO p FROM _auth_users LIMIT 1; RAISE EXCEPTION '%', p; END; $$",
        "CREATE PROCEDURE safe_proc() LANGUAGE SQL AS $$ SELECT 1 $$",
        "CREATE FUNCTION add_one(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT $1 + 1 $$",
        "CREATE FUNCTION cyc_a(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT cyc_b(x) $$",
        "CREATE FUNCTION cyc_b(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT cyc_a(x) $$",
    ] {
        db.execute(sql).expect(sql);
    }

    let anon = [("apikey", "configured-anon-key")];
    let service = [("apikey", "configured-service-key")];
    let bearer = format!("Bearer {ann_token}");
    let as_ann = [("authorization", bearer.as_str())];
    let pg_basic = basic("postgres");
    let dual_auth = [
        ("x-heliosdb-authorization", pg_basic.as_str()),
        ("authorization", bearer.as_str()),
    ];

    for headers in [&[][..], &anon[..], &as_ann[..], &service[..], &dual_auth[..]] {
        for blocked in [
            "leak_pw",
            "LEAK_PW",
            "public.leak_pw",
            "app.secret_in_app",
            "leak_pw_wrapper",
            "leak_pw_plpgsql",
            "leak_pw_plpgsql_ret",
            "leak_pw_dyn",
            "leak_via_search_path",
            "leak_via_copy",
            "leak_proc",
            "leak_branch_diff_wrap",
            "hdb_show_function_status",
            "hdb_info_schema_routines",
            "hdb_graph_neighbors",
            "hdb_app.documents",
            "_auth_users",
        ] {
            for (method, body) in [("POST", Some(serde_json::json!({}))), ("GET", None)] {
                let (status, answer) = send(&router, headers, method, &format!("/rest/v1/rpc/{blocked}"), body).await;
                let text = answer.to_string();
                assert!(
                    !text.contains("$argon2")
                        && !text.contains("secret-doc")
                        && !text.contains("encrypted_password")
                        && (blocked == "_auth_users" || !text.contains("_auth_")),
                    "{method} {blocked}: {text}"
                );
                assert_eq!(status, StatusCode::NOT_FOUND, "{method} /rest/v1/rpc/{blocked}: {text}");
                assert_eq!(answer["code"], "42P01", "{method} /rest/v1/rpc/{blocked}: {text}");
            }
        }
    }

    // Safe RPCs continue to work.
    let (status, answer) = send(
        &router,
        &as_ann,
        "POST",
        "/rest/v1/rpc/add_one",
        Some(serde_json::json!({"x": 41})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "POST add_one: {answer}");
    assert_eq!(answer, serde_json::json!(42));

    let (status, answer) = send(&router, &as_ann, "GET", "/rest/v1/rpc/add_one?x=41", None).await;
    assert_eq!(status, StatusCode::OK, "GET add_one: {answer}");
    assert_eq!(answer, serde_json::json!(42));

    let (status, answer) = send(&router, &as_ann, "GET", "/rest/v1/rpc/version", None).await;
    assert_eq!(status, StatusCode::OK, "GET version: {answer}");

    let (status, answer) = send(
        &router,
        &as_ann,
        "POST",
        "/rest/v1/rpc/cyc_a",
        Some(serde_json::json!({"x": 1})),
    )
    .await;
    assert_ne!(status, StatusCode::NOT_FOUND, "POST cyc_a must not 404: {answer}");

    let branch_args = serde_json::json!({"source": "work", "target": "main"});
    for diff_fn in ["hdb_branch_diff", "pg_compare_branches", "hdb_branch_diff_summary"] {
        let (status, answer) = send(
            &router,
            &[],
            "POST",
            &format!("/rest/v1/rpc/{diff_fn}"),
            Some(branch_args.clone()),
        )
        .await;
        let text = answer.to_string();
        assert_eq!(status, StatusCode::OK, "{diff_fn}: {text}");
        assert!(!text.contains("_auth_"), "{diff_fn} leaked _auth_: {text}");
    }

    // Safe procedure on GET -> 405 MethodNotAllowed; schema-qualified safe UDF -> 400 BadRequest.
    let (status, answer) = send(&router, &[], "GET", "/rest/v1/rpc/safe_proc", None).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "GET safe_proc: {answer}");

    let (status, answer) = send(
        &router,
        &[],
        "POST",
        "/rest/v1/rpc/app.safe_in_app",
        Some(serde_json::json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "POST app.safe_in_app: {answer}");
}

/// What a branch changed is reported without the accounts of the server.
#[tokio::test]
async fn a_branch_diff_leaves_the_servers_own_tables_out() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    sign_up(&router, "ann").await;
    notes_of(&db, "ann", "ben");
    db.execute("CREATE BRANCH work AS OF NOW").expect("branch");
    for sql in [
        "UPDATE notes SET title = 'changed' WHERE id = 1",
        "UPDATE _auth_users SET email = 'other@example.com'",
        "CREATE TABLE _auth_extra (id INT PRIMARY KEY)",
        "CREATE TABLE user_extra (id INT PRIMARY KEY)",
    ] {
        let body = serde_json::json!({ "sql": sql });
        let (status, answer) = send(&router, &[], "POST", "/v1/branches/work/execute", Some(body)).await;
        assert_eq!(status, StatusCode::OK, "{sql}: {answer}");
    }
    let arguments = serde_json::json!({"source": "work", "target": "main"});
    for (method, uri, body) in [
        ("GET", "/v1/branches/work/diff", None),
        ("GET", "/v1/branches/work/schema-diff", None),
        ("GET", "/v1/branches/work/patch", None),
        ("GET", "/v1/branches/work/conflicts", None),
        ("POST", "/rest/v1/rpc/hdb_branch_diff", Some(arguments.clone())),
        ("POST", "/rest/v1/rpc/hdb_branch_diff_summary", Some(arguments)),
    ] {
        let (status, answer) = send(&router, &[], method, uri, body).await;
        let text = answer.to_string();
        assert!(!text.contains("_auth_") && !text.contains("argon2"), "{uri}: {text}");
        if uri.ends_with("/diff") || uri.ends_with("/patch") {
            assert_eq!(status, StatusCode::OK, "{uri}: {text}");
            assert!(text.contains("notes"), "{uri}: {text}");
        }
        if uri.ends_with("/schema-diff") {
            assert_eq!(status, StatusCode::OK, "{uri}: {text}");
            assert!(text.contains("user_extra"), "{uri}: {text}");
        }
    }
}

/// A subscription to everything, or to one of them by name, brings no event of
/// the server's own tables.
#[tokio::test]
async fn realtime_sends_nothing_about_the_servers_own_tables() {
    use heliosdb_nano::api::change_notifier::{ChangeNotifier, SubscriberEvent};
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let notifier = Arc::new(ChangeNotifier::new(Arc::clone(&db)));
    notifier.attach_to_storage();
    let (subscriber, mut events) = notifier.open_ws_subscriber();
    for topic in [
        "*",
        "_auth_users",
        "_auth_refresh_tokens",
        "hdb_app.documents",
        "_hdb_dynamodb_tables",
    ] {
        subscriber.subscribe_table(topic);
    }
    let (ann, _) = sign_up(&router, "ann").await;
    db.execute("UPDATE _auth_users SET email = 'other@example.com'")
        .expect("update");
    let (status, answer) = send(
        &router,
        &[],
        "POST",
        "/v1/documents/",
        Some(serde_json::json!({"content": "private", "embed": false})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    let (status, answer) = send(
        &router,
        &[("x-amz-target", "DynamoDB_20120810.CreateTable")],
        "POST",
        "/dynamodb",
        Some(serde_json::json!({
            "TableName": "ddb_rt_probe",
            "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "S"}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    notes_of(&db, &ann, "ben");
    let mut tables = Vec::new();
    while let Ok(Some(event)) = tokio::time::timeout(std::time::Duration::from_millis(500), events.recv()).await {
        tables.push(match event {
            SubscriberEvent::CommittedRow(event) => event.table,
            SubscriberEvent::Direct(event) => event.table,
        });
    }
    assert_eq!(tables, vec!["notes", "notes", "notes"]);
}

// ===========================================================================
// Rows written through the branch data API
// ===========================================================================

/// `POST /v1/branches/:branch/tables/:table/data` holds its rows to what an
/// INSERT statement is held to, and stores all of them or none.
#[tokio::test]
async fn the_branch_data_api_inserts_as_a_statement_does() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_db(Arc::clone(&db));
    for sql in [
        "CREATE TABLE makers (id INT PRIMARY KEY)",
        "INSERT INTO makers VALUES (1)",
        "CREATE TABLE goods (id INT PRIMARY KEY, maker INT REFERENCES makers(id), \
         qty INT NOT NULL DEFAULT 7 CHECK (qty > 0), code VARCHAR(3) UNIQUE, note TEXT DEFAULT 'new')",
        "CREATE BRANCH work AS OF NOW",
    ] {
        db.execute(sql).expect(sql);
    }
    for branch in ["main", "work"] {
        let uri = format!("/v1/branches/{branch}/tables/goods/data");
        let post = |rows: serde_json::Value, return_ids: bool| {
            let body = serde_json::json!({"rows": rows, "return_ids": return_ids});
            json_request(router.clone(), "POST", &uri, Some(body))
        };
        let stored = || async {
            let (_, answer) = json_request(router.clone(), "GET", &format!("{uri}?order_by=id"), None).await;
            answer["rows"].clone()
        };

        let good = serde_json::json!({"id": 100, "maker": 1, "qty": 1});
        for (what, bad) in [
            ("CHECK", serde_json::json!({"id": 101, "qty": 0})),
            ("foreign key", serde_json::json!({"id": 101, "maker": 9})),
            ("NOT NULL", serde_json::json!({"id": 101, "qty": null})),
            ("primary key", serde_json::json!({"id": 100})),
            ("no key", serde_json::json!({"qty": 1})),
            ("type", serde_json::json!({"id": 101, "qty": "many"})),
            ("range", serde_json::json!({"id": 3_000_000_000_i64})),
            ("column", serde_json::json!({"id": 101, "quantity": 1})),
        ] {
            for rows in [serde_json::json!([good, bad]), serde_json::json!([bad, good])] {
                for return_ids in [false, true] {
                    let (status, answer) = post(rows.clone(), return_ids).await;
                    assert!(status.is_client_error(), "{what} on {branch}: {status} {answer}");
                    assert_eq!(stored().await, serde_json::json!([]), "{what} on {branch}");
                }
            }
        }

        // Rows with different columns: what a row leaves out gets its default,
        // and a null stays one.
        let rows = serde_json::json!([
            {"id": 1, "maker": 1, "code": "abc"},
            {"id": 2, "qty": 3, "note": null},
        ]);
        let (status, answer) = post(rows, true).await;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
        assert_eq!(answer["inserted"], 2);
        let row_ids = answer["row_ids"].as_array().expect("row ids");
        assert!(row_ids.len() == 2 && row_ids[0] != row_ids[1], "{answer}");
        assert_eq!(
            stored().await,
            serde_json::json!([
                {"id": 1, "maker": 1, "qty": 7, "code": "abc", "note": "new"},
                {"id": 2, "maker": null, "qty": 3, "code": null, "note": null},
            ]),
            "{branch}"
        );
        let (status, _) = post(serde_json::json!([{"id": 3, "code": "abc"}]), false).await;
        assert!(status.is_client_error(), "UNIQUE on {branch}: {status}");
    }
}

// ===========================================================================
// Documents and agent memory of app users
// ===========================================================================

/// An app user has the documents they created, and nobody else's: in lists, by
/// id, in searches, and for changes. An account of the server and a service
/// key have all of them, the ones from before documents had app users included.
#[tokio::test]
async fn documents_belong_to_the_user_who_created_them() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let (ann_id, ann) = sign_up(&router, "ann").await;
    let (_, ben) = sign_up(&router, "ben").await;
    let (ann, ben) = (format!("Bearer {ann}"), format!("Bearer {ben}"));
    let as_ann = [("authorization", ann.as_str())];
    let as_ben = [("authorization", ben.as_str())];
    let service = [("apikey", "configured-service-key")];
    let anon = [("apikey", "configured-anon-key")];
    let missing_sub = format!(
        "Bearer {}",
        signed(
            SIGNING_KEY,
            &serde_json::json!({"role": "authenticated", "exp": now() + 3600})
        )
    );
    let empty_sub = format!(
        "Bearer {}",
        signed(
            SIGNING_KEY,
            &serde_json::json!({"sub": "", "role": "authenticated", "exp": now() + 3600})
        )
    );
    let whitespace_sub = format!(
        "Bearer {}",
        signed(
            SIGNING_KEY,
            &serde_json::json!({"sub": "   ", "role": "authenticated", "exp": now() + 3600})
        )
    );
    let as_missing_sub = [("authorization", missing_sub.as_str())];
    let as_empty_sub = [("authorization", empty_sub.as_str())];
    let as_whitespace_sub = [("authorization", whitespace_sub.as_str())];
    let document = |id: &str| {
        serde_json::json!({"id": id, "content": format!("alpha notes {id}"), "embed": false,
            "chunking": {"strategy": "fixed", "chunk_size": 64, "overlap": 0}})
    };
    for (headers, id) in [(&[][..], "old"), (&as_ann[..], "a1"), (&as_ben[..], "b1")] {
        let (status, answer) = send(&router, headers, "POST", "/v1/documents/", Some(document(id))).await;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
    }
    let batch = serde_json::json!({"documents": [document("a2"), document("a3")]});
    let (status, answer) = send(&router, &as_ann, "POST", "/v1/documents/batch", Some(batch)).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    for nobody in [
        &anon[..],
        &as_missing_sub[..],
        &as_empty_sub[..],
        &as_whitespace_sub[..],
    ] {
        let (status, _) = send(&router, nobody, "POST", "/v1/documents/", Some(document("n1"))).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "nobody owns no document");
    }

    // The rows of a role from before stay with the administrators.
    db.execute("UPDATE hdb_app.documents SET owner = 'authenticated' WHERE id = 'old'")
        .expect("old doc");
    db.execute("UPDATE hdb_app.document_chunks SET owner = 'authenticated' WHERE doc_id = 'old'")
        .expect("old chunks");

    let names = |list: &serde_json::Value| {
        let mut names: Vec<String> = list
            .as_array()
            .expect("a list")
            .iter()
            .map(|item| item["id"].as_str().expect("id").to_string())
            .collect();
        names.sort();
        names
    };
    let all = vec!["a1", "a2", "a3", "b1", "old"];
    for (headers, reached) in [
        (&as_ann[..], vec!["a1", "a2", "a3"]),
        (&as_ben[..], vec!["b1"]),
        (&anon[..], vec![]),
        (&as_missing_sub[..], vec![]),
        (&as_empty_sub[..], vec![]),
        (&as_whitespace_sub[..], vec![]),
        (&service[..], all.clone()),
        (&[][..], all.clone()),
    ] {
        for uri in ["/v1/documents/", "/v1/documents/?collection=default"] {
            let (_, answer) = send(&router, headers, "GET", uri, None).await;
            assert_eq!(names(&answer["documents"]), reached, "{uri}");
            assert_eq!(answer["total"], reached.len(), "{uri}");
        }
        for body in [
            serde_json::json!({"query": "alpha", "include_chunks": true}),
            serde_json::json!({"query": "alpha", "collection": "default", "search_type": "fulltext"}),
        ] {
            let (_, answer) = send(&router, headers, "POST", "/v1/documents/search", Some(body)).await;
            assert_eq!(names(&answer["results"]), reached, "{answer}");
        }
    }

    let (_, answer) = send(
        &router,
        &as_ann,
        "POST",
        "/v1/documents/a1/similar",
        Some(serde_json::json!({})),
    )
    .await;
    assert!(
        names(&answer["results"]).iter().all(|id| id.starts_with('a')),
        "{answer}"
    );
    for (method, uri, body) in [
        ("GET", "/v1/documents/b1", None),
        ("GET", "/v1/documents/b1?include_chunks=true", None),
        ("GET", "/v1/documents/b1/chunks", None),
        (
            "PUT",
            "/v1/documents/b1",
            Some(serde_json::json!({"content": "x", "rechunk": true})),
        ),
        (
            "POST",
            "/v1/documents/b1/chunk",
            Some(serde_json::json!({"embed": false})),
        ),
        ("POST", "/v1/documents/b1/similar", Some(serde_json::json!({}))),
        ("DELETE", "/v1/documents/b1", None),
        ("DELETE", "/v1/documents/old", None),
    ] {
        let (status, answer) = send(&router, &as_ann, method, uri, body).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}: {answer}");
    }
    let (_, answer) = send(&router, &as_ben, "GET", "/v1/documents/b1?include_chunks=true", None).await;
    assert_eq!(answer["content"], "alpha notes b1", "{answer}");
    assert_eq!(answer["chunks"].as_array().map(Vec::len), Some(1), "{answer}");

    for (headers, uri) in [(&as_ben[..], "/v1/documents/b1"), (&service[..], "/v1/documents/a1")] {
        let change = serde_json::json!({"content": "changed"});
        let (status, answer) = send(&router, headers, "PUT", uri, Some(change)).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {answer}");
        let (status, answer) = send(&router, headers, "DELETE", uri, None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{uri}: {answer}");
    }

    // Backfilling legacy 'authenticated' rows in SQL hands both documents and chunks to the user.
    db.execute(&format!(
        "UPDATE hdb_app.documents SET owner = '{ann_id}' WHERE owner = 'authenticated'"
    ))
    .expect("backfill docs");
    db.execute(&format!(
        "UPDATE hdb_app.document_chunks SET owner = '{ann_id}' WHERE owner = 'authenticated'"
    ))
    .expect("backfill chunks");
    let (status, answer) = send(&router, &as_ann, "GET", "/v1/documents/old?include_chunks=true", None).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["chunks"].as_array().map(Vec::len), Some(1), "{answer}");
    let (status, answer) = send(&router, &as_ann, "GET", "/v1/documents/old/chunks", None).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["chunks"].as_array().map(Vec::len), Some(1), "{answer}");
    let (status, _) = send(&router, &as_ben, "GET", "/v1/documents/old", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// The same for the sessions and messages of agent memory.
#[tokio::test]
async fn agent_memory_belongs_to_the_user_who_created_it() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let (ann_id, ann) = sign_up(&router, "ann").await;
    let (_, ben) = sign_up(&router, "ben").await;
    let (ann, ben) = (format!("Bearer {ann}"), format!("Bearer {ben}"));
    let as_ann = [("authorization", ann.as_str())];
    let as_ben = [("authorization", ben.as_str())];
    let service = [("apikey", "configured-service-key")];
    let anon = [("apikey", "configured-anon-key")];
    let missing_sub = format!(
        "Bearer {}",
        signed(
            SIGNING_KEY,
            &serde_json::json!({"role": "authenticated", "exp": now() + 3600})
        )
    );
    let empty_sub = format!(
        "Bearer {}",
        signed(
            SIGNING_KEY,
            &serde_json::json!({"sub": "", "role": "authenticated", "exp": now() + 3600})
        )
    );
    let whitespace_sub = format!(
        "Bearer {}",
        signed(
            SIGNING_KEY,
            &serde_json::json!({"sub": "   ", "role": "authenticated", "exp": now() + 3600})
        )
    );
    let as_missing_sub = [("authorization", missing_sub.as_str())];
    let as_empty_sub = [("authorization", empty_sub.as_str())];
    let as_whitespace_sub = [("authorization", whitespace_sub.as_str())];
    for (headers, id) in [(&[][..], "old"), (&as_ann[..], "sa"), (&as_ben[..], "sb")] {
        let body = serde_json::json!({ "session_id": id });
        let (status, answer) = send(&router, headers, "POST", "/v1/agents/memory", Some(body)).await;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
        let body = serde_json::json!({"role": "user", "content": format!("alpha {id}")});
        let uri = format!("/v1/agents/memory/{id}/add");
        let (status, answer) = send(&router, headers, "POST", &uri, Some(body)).await;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
    }
    for nobody in [
        &anon[..],
        &as_missing_sub[..],
        &as_empty_sub[..],
        &as_whitespace_sub[..],
    ] {
        let (status, _) = send(
            &router,
            nobody,
            "POST",
            "/v1/agents/memory",
            Some(serde_json::json!({ "session_id": "nobody-s" })),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    db.execute("UPDATE hdb_app.agent_sessions SET owner = 'authenticated' WHERE session_id = 'old'")
        .expect("old session");
    db.execute("UPDATE hdb_app.agent_messages SET owner = 'authenticated' WHERE session_id = 'old'")
        .expect("old messages");
    let sessions = |answer: &serde_json::Value| {
        let mut names: Vec<String> = answer["sessions"]
            .as_array()
            .expect("sessions")
            .iter()
            .map(|item| item["session_id"].as_str().expect("id").to_string())
            .collect();
        names.sort();
        names
    };
    for (headers, reached) in [
        (&as_ann[..], vec!["sa"]),
        (&as_ben[..], vec!["sb"]),
        (&anon[..], vec![]),
        (&as_missing_sub[..], vec![]),
        (&as_empty_sub[..], vec![]),
        (&as_whitespace_sub[..], vec![]),
        (&service[..], vec!["old", "sa", "sb"]),
        (&[][..], vec!["old", "sa", "sb"]),
    ] {
        let (_, answer) = send(&router, headers, "GET", "/v1/agents/memory", None).await;
        assert_eq!(sessions(&answer), reached, "{answer}");
        assert_eq!(answer["total"], reached.len());
    }
    let message = serde_json::json!({"role": "user", "content": "x"});
    for (method, path, body) in [
        ("GET", "", None),
        ("PUT", "", Some(serde_json::json!({"token_limit": 1}))),
        ("DELETE", "", None),
        ("POST", "/add", Some(message.clone())),
        ("GET", "/messages", None),
        (
            "POST",
            "/messages/batch",
            Some(serde_json::json!({ "messages": [message] })),
        ),
        ("POST", "/clear", Some(serde_json::json!({}))),
        ("POST", "/search", Some(serde_json::json!({"query": "alpha"}))),
        ("POST", "/summarize", Some(serde_json::json!({}))),
        ("POST", "/context", Some(serde_json::json!({"max_tokens": 100}))),
        ("POST", "/fork", Some(serde_json::json!({"new_session_id": "stolen"}))),
    ] {
        for session in ["sb", "old"] {
            let uri = format!("/v1/agents/memory/{session}{path}");
            let (status, answer) = send(&router, &as_ann, method, &uri, body.clone()).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}: {answer}");
        }
    }
    let (_, answer) = send(&router, &as_ben, "GET", "/v1/agents/memory/sb/messages", None).await;
    assert_eq!(answer["total"], 1, "{answer}");

    // Backfilling legacy 'authenticated' rows in SQL hands both sessions and messages to the user.
    db.execute(&format!(
        "UPDATE hdb_app.agent_sessions SET owner = '{ann_id}' WHERE owner = 'authenticated'"
    ))
    .expect("backfill sessions");
    db.execute(&format!(
        "UPDATE hdb_app.agent_messages SET owner = '{ann_id}' WHERE owner = 'authenticated'"
    ))
    .expect("backfill messages");
    let (_, answer) = send(&router, &as_ann, "GET", "/v1/agents/memory", None).await;
    assert_eq!(sessions(&answer), vec!["old", "sa"]);
    let (status, answer) = send(&router, &as_ann, "GET", "/v1/agents/memory/old/messages", None).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["total"], 1, "{answer}");
    let (status, _) = send(&router, &as_ben, "GET", "/v1/agents/memory/old/messages", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // A copy belongs to the user who makes it.
    let body = serde_json::json!({"new_session_id": "copy"});
    let (status, answer) = send(&router, &as_ann, "POST", "/v1/agents/memory/sa/fork", Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    let (_, answer) = send(&router, &as_ann, "GET", "/v1/agents/memory", None).await;
    assert_eq!(sessions(&answer), vec!["copy", "old", "sa"]);
    let (_, answer) = send(&router, &as_ann, "GET", "/v1/agents/memory/copy/messages", None).await;
    assert_eq!(answer["total"], 1, "{answer}");
    let (status, _) = send(&router, &as_ann, "DELETE", "/v1/agents/memory/sa", None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

/// Dual auth (`X-HeliosDB-Authorization` + app JWT) and `POST /v1/chat/completions`
/// (`rag` + `session_id`) keep documents and agent memory isolated by JWT `sub`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chat_completions_and_dual_auth_scope_documents_and_memory_to_the_user() {
    use axum::{routing::post, Json, Router};
    use heliosdb_nano::api::{attach_http_auth, HttpAuthPolicy};
    use heliosdb_nano::config::Config;

    let ai_app = Router::new()
        .route(
            "/v1/embeddings",
            post(|Json(body): Json<serde_json::Value>| async move {
                let count = match &body["input"] {
                    serde_json::Value::Array(arr) => arr.len(),
                    _ => 1,
                };
                let data: Vec<serde_json::Value> = (0..count)
                    .map(|idx| serde_json::json!({"object": "embedding", "index": idx, "embedding": [1.0, 0.0, 0.0]}))
                    .collect();
                (
                    StatusCode::OK,
                    Json(serde_json::json!({
                        "object": "list",
                        "data": data,
                        "model": "mock-embed",
                        "usage": {"prompt_tokens": 2, "total_tokens": 2}
                    })),
                )
            }),
        )
        .route(
            "/v1/chat/completions",
            post(|Json(body): Json<serde_json::Value>| async move {
                let echo = serde_json::to_string(&body["messages"]).unwrap_or_default();
                (
                    StatusCode::OK,
                    Json(serde_json::json!({
                        "id": "chatcmpl-scope",
                        "object": "chat.completion",
                        "model": "mock-chat",
                        "choices": [{
                            "index": 0,
                            "message": {"role": "assistant", "content": echo},
                            "finish_reason": "stop"
                        }],
                        "usage": {"prompt_tokens": 4, "completion_tokens": 4, "total_tokens": 8}
                    })),
                )
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ai_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, ai_app).await;
    });

    for enforce in [false, true] {
        let toml = format!(
            r#"
[storage]
memory_only = true

[api]
jwt_secret = "{SIGNING_KEY}"
anon_key = "configured-anon-key"
service_role_key = "configured-service-key"
enforce_token_roles = {enforce}

[ai]
default_embedding = "mock"
default_chat = "mock"

[ai.provider.mock]
kind = "openai-compatible"
base_url = "http://{ai_addr}"
model = "mock-chat"
"#
        );
        let (cfg, _) = Config::load_report(&toml).unwrap();
        let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
        db.execute("CREATE ROLE authenticated")
            .expect("create role authenticated");
        let router = attach_http_auth(router_with_db(Arc::clone(&db)), Arc::new(HttpAuthPolicy::disabled()));

        let (_, ann) = sign_up(&router, "ann").await;
        let (_, ben) = sign_up(&router, "ben").await;
        let (ann, ben) = (format!("Bearer {ann}"), format!("Bearer {ben}"));
        let pg_basic = basic("postgres");
        let as_ann = [("authorization", ann.as_str())];
        let as_ben = [("authorization", ben.as_str())];
        let dual_ann = [
            ("x-heliosdb-authorization", pg_basic.as_str()),
            ("authorization", ann.as_str()),
        ];

        for (headers, id, content) in [
            (&as_ann[..], "doc-ann", "cobalt beacon secret ann"),
            (&as_ben[..], "doc-ben", "cobalt beacon secret ben"),
            (&[][..], "doc-old", "cobalt beacon secret legacy"),
        ] {
            let doc = serde_json::json!({"id": id, "content": content, "embed": false});
            let (status, answer) = send(&router, headers, "POST", "/v1/documents/", Some(doc)).await;
            assert_eq!(status, StatusCode::CREATED, "enforce={enforce}: {answer}");
        }
        db.execute("UPDATE hdb_app.documents SET owner = 'authenticated' WHERE id = 'doc-old'")
            .unwrap();
        db.execute("UPDATE hdb_app.document_chunks SET owner = 'authenticated' WHERE doc_id = 'doc-old'")
            .unwrap();

        for (headers, sid, msg) in [
            (&as_ann[..], "sess-ann", "ann history alpha"),
            (&as_ben[..], "sess-ben", "ben history beta"),
            (&[][..], "sess-old", "legacy history gamma"),
        ] {
            let (status, answer) = send(
                &router,
                headers,
                "POST",
                "/v1/agents/memory",
                Some(serde_json::json!({"session_id": sid})),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED, "enforce={enforce}: {answer}");
            let uri = format!("/v1/agents/memory/{sid}/add");
            let (status, answer) = send(
                &router,
                headers,
                "POST",
                &uri,
                Some(serde_json::json!({"role": "user", "content": msg})),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED, "enforce={enforce}: {answer}");
        }
        db.execute("UPDATE hdb_app.agent_sessions SET owner = 'authenticated' WHERE session_id = 'sess-old'")
            .unwrap();
        db.execute("UPDATE hdb_app.agent_messages SET owner = 'authenticated' WHERE session_id = 'sess-old'")
            .unwrap();

        // Dual auth: Basic postgres + Bearer ann must still see ONLY ann's rows.
        let (status, docs) = send(&router, &dual_ann, "GET", "/v1/documents/", None).await;
        assert_eq!(status, StatusCode::OK, "enforce={enforce}: {docs}");
        let doc_ids: Vec<&str> = docs["documents"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|d| d["id"].as_str())
            .collect();
        assert_eq!(doc_ids, vec!["doc-ann"]);

        let (status, mem) = send(&router, &dual_ann, "GET", "/v1/agents/memory", None).await;
        assert_eq!(status, StatusCode::OK, "enforce={enforce}: {mem}");
        let sids: Vec<&str> = mem["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|s| s["session_id"].as_str())
            .collect();
        assert_eq!(sids, vec!["sess-ann"]);

        // Chat completions with RAG + session_id under dual auth sees only ann's documents & session.
        let chat_req = serde_json::json!({
            "messages": [{"role": "user", "content": "cobalt beacon"}],
            "rag": {"vector_stores": [], "top_k": 5},
            "session_id": "sess-ann"
        });
        let (status, chat_ans) = send(&router, &dual_ann, "POST", "/v1/chat/completions", Some(chat_req)).await;
        assert_eq!(status, StatusCode::OK, "enforce={enforce}: {chat_ans}");
        let reply = chat_ans["choices"][0]["message"]["content"].as_str().unwrap();
        assert!(reply.contains("cobalt beacon secret ann"), "{reply}");
        assert!(reply.contains("ann history alpha"), "{reply}");
        assert!(!reply.contains("secret ben"), "{reply}");
        assert!(!reply.contains("secret legacy"), "{reply}");
        assert!(!reply.contains("ben history beta"), "{reply}");
        assert!(!reply.contains("legacy history gamma"), "{reply}");

        let (status, msgs) = send(&router, &as_ann, "GET", "/v1/agents/memory/sess-ann/messages", None).await;
        assert_eq!(status, StatusCode::OK, "enforce={enforce}: {msgs}");
        assert_eq!(msgs["total"], 3, "{msgs}");

        // Cross-user or legacy session_id on /v1/chat/completions is refused 404.
        for sid in ["sess-ann", "sess-old"] {
            let req = serde_json::json!({
                "messages": [{"role": "user", "content": "hijack"}],
                "session_id": sid
            });
            let (status, answer) = send(&router, &as_ben, "POST", "/v1/chat/completions", Some(req)).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "enforce={enforce} {sid}: {answer}");
        }
        let (_, msgs_after) = send(&router, &as_ann, "GET", "/v1/agents/memory/sess-ann/messages", None).await;
        assert_eq!(msgs_after["total"], 3, "ann's session was not mutated");
    }
}

// ===========================================================================
// The database role of a token
// ===========================================================================

/// With `[api] enforce_token_roles` a request with the token of an app user
/// runs as the role the token names, on every endpoint; without it (the
/// default) only the row-level security policies of that role apply.
#[tokio::test]
async fn the_role_of_a_token_decides_when_it_is_enforced() {
    use heliosdb_nano::api::{attach_http_auth, HttpAuthPolicy};
    for enforce in [false, true] {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        let config = ApiConfig {
            jwt_secret: SIGNING_KEY.to_string(),
            anon_key: Some("configured-anon-key".to_string()),
            service_role_key: Some("configured-service-key".to_string()),
            enforce_token_roles: enforce,
            ..api_config(&[])
        };
        let (server, _) = ApiServer::from_config("127.0.0.1:0".parse().unwrap(), Arc::clone(&db), &config);
        let router = attach_http_auth(server.into_router(), Arc::new(HttpAuthPolicy::disabled()));
        for sql in [
            "CREATE TABLE posts (id INT PRIMARY KEY, draft BOOLEAN)",
            "INSERT INTO posts VALUES (1, false), (2, true)",
            "CREATE TABLE salaries (id INT PRIMARY KEY)",
            "INSERT INTO salaries VALUES (1)",
            "CREATE ROLE authenticated",
            "CREATE ROLE anon",
            "CREATE ROLE boss SUPERUSER",
            "GRANT SELECT ON posts TO authenticated",
            "ALTER TABLE posts ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY published ON posts FOR SELECT USING (draft = false)",
            "CREATE FUNCTION add_one(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT $1 + 1 $$",
            "CREATE FUNCTION leak_pw() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
            "GRANT EXECUTE ON FUNCTION add_one TO authenticated",
            "GRANT EXECUTE ON FUNCTION leak_pw TO authenticated",
        ] {
            db.execute(sql).expect(sql);
        }
        let (_, token) = sign_up(&router, "ann").await;
        let (_, ben_token) = sign_up(&router, "ben").await;
        let named = |role: &str| {
            let claims = serde_json::json!({"sub": "u", "role": role, "exp": now() + 3600});
            format!("Bearer {}", signed(SIGNING_KEY, &claims))
        };
        let user = format!("Bearer {token}");
        let ben_user = format!("Bearer {ben_token}");
        let account = basic("postgres");
        let as_user = [("authorization", user.as_str())];
        let as_ben = [("authorization", ben_user.as_str())];
        let behind = [("x-heliosdb-authorization", account.as_str()), as_user[0]];
        let anon = [("apikey", "configured-anon-key")];
        let service = [("apikey", "configured-service-key")];

        // With CREATE ROLE authenticated; signed-up users still reach /v1/documents/*
        // and /v1/agents/memory* (isolated by sub) while hdb_app.* SQL stays denied.
        for (idx, headers) in [&as_user[..], &behind[..]].iter().enumerate() {
            let doc_id = format!("d-ann-{idx}");
            let sess_id = format!("s-ann-{idx}");
            let (status, answer) = send(
                &router,
                headers,
                "POST",
                "/v1/documents/",
                Some(serde_json::json!({"id": doc_id, "content": "ann note", "embed": false})),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED, "enforce={enforce} idx={idx}: {answer}");

            let (status, answer) = send(
                &router,
                headers,
                "POST",
                "/v1/agents/memory",
                Some(serde_json::json!({"session_id": sess_id})),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED, "enforce={enforce} idx={idx}: {answer}");
            let add_uri = format!("/v1/agents/memory/{sess_id}/add");
            let (status, answer) = send(
                &router,
                headers,
                "POST",
                &add_uri,
                Some(serde_json::json!({"role": "user", "content": "ann msg"})),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED, "enforce={enforce} idx={idx}: {answer}");
        }
        let (status, answer) = send(
            &router,
            &as_ben,
            "POST",
            "/v1/documents/",
            Some(serde_json::json!({"id": "d-ben", "content": "ben note", "embed": false})),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "enforce={enforce}: {answer}");
        let (status, answer) = send(
            &router,
            &as_ben,
            "POST",
            "/v1/agents/memory",
            Some(serde_json::json!({"session_id": "s-ben"})),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "enforce={enforce}: {answer}");

        for headers in [&as_user[..], &behind[..]] {
            let (status, docs_list) = send(&router, headers, "GET", "/v1/documents/", None).await;
            assert_eq!(status, StatusCode::OK, "enforce={enforce}: {docs_list}");
            let mut doc_ids: Vec<&str> = docs_list["documents"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|d| d["id"].as_str())
                .collect();
            doc_ids.sort_unstable();
            assert_eq!(doc_ids, vec!["d-ann-0", "d-ann-1"], "enforce={enforce}: {docs_list}");
            let (status, _) = send(&router, headers, "GET", "/v1/documents/d-ben", None).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "enforce={enforce}");

            let (status, mem_list) = send(&router, headers, "GET", "/v1/agents/memory", None).await;
            assert_eq!(status, StatusCode::OK, "enforce={enforce}: {mem_list}");
            let mut sess_ids: Vec<&str> = mem_list["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|s| s["session_id"].as_str())
                .collect();
            sess_ids.sort_unstable();
            assert_eq!(sess_ids, vec!["s-ann-0", "s-ann-1"], "enforce={enforce}: {mem_list}");
            let (status, _) = send(&router, headers, "GET", "/v1/agents/memory/s-ben", None).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "enforce={enforce}");
        }

        // anon cannot write documents/memory and sees 0 rows; service_role sees all.
        let (status, _) = send(
            &router,
            &anon,
            "POST",
            "/v1/documents/",
            Some(serde_json::json!({"id": "d-anon", "content": "x", "embed": false})),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "enforce={enforce}");
        let (status, anon_docs) = send(&router, &anon, "GET", "/v1/documents/", None).await;
        assert_eq!((status, anon_docs["total"].as_u64()), (StatusCode::OK, Some(0)));
        let (status, _) = send(
            &router,
            &anon,
            "POST",
            "/v1/agents/memory",
            Some(serde_json::json!({"session_id": "s-anon"})),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "enforce={enforce}");
        let (status, anon_mem) = send(&router, &anon, "GET", "/v1/agents/memory", None).await;
        assert_eq!((status, anon_mem["total"].as_u64()), (StatusCode::OK, Some(0)));
        let (status, svc_docs) = send(&router, &service, "GET", "/v1/documents/", None).await;
        assert_eq!((status, svc_docs["total"].as_u64()), (StatusCode::OK, Some(3)));

        // Direct SQL against hdb_app.documents stays 403 for authenticated users, while
        // Basic postgres + JWT under enforce=false remains able to inspect/backfill.
        let hdb_sql = serde_json::json!({"sql": "SELECT id FROM hdb_app.documents ORDER BY id"});
        let (status, answer) = send(
            &router,
            &as_user,
            "POST",
            "/v1/branches/main/query",
            Some(hdb_sql.clone()),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "as_user SQL hdb_app enforce={enforce}: {answer}"
        );
        let (status, answer) = send(&router, &behind, "POST", "/v1/branches/main/query", Some(hdb_sql)).await;
        assert_eq!(
            status,
            if enforce { StatusCode::FORBIDDEN } else { StatusCode::OK },
            "behind SQL hdb_app enforce={enforce}: {answer}"
        );

        for headers in [&as_user[..], &behind[..]] {
            let (status, rows) = send(&router, headers, "GET", "/rest/v1/posts?order=id", None).await;
            assert_eq!(status, StatusCode::OK, "{rows}");
            assert_eq!(ids(&rows), vec![1], "the policy counts with and without the setting");
            let (status, answer) = send(
                &router,
                headers,
                "POST",
                "/rest/v1/rpc/add_one",
                Some(serde_json::json!({"x": 7})),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "POST rpc/add_one: {answer}");
            assert_eq!(answer, serde_json::json!(8));
            let (status, answer) = send(
                &router,
                headers,
                "POST",
                "/rest/v1/rpc/leak_pw",
                Some(serde_json::json!({})),
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "POST rpc/leak_pw: {answer}");
            assert_eq!(answer["code"], "42P01", "POST rpc/leak_pw: {answer}");
            for (method, uri, body) in [
                ("GET", "/rest/v1/salaries", None),
                ("POST", "/rest/v1/posts", Some(serde_json::json!({"id": 3}))),
                ("DELETE", "/rest/v1/posts?id=eq.1", None),
                (
                    "POST",
                    "/v1/branches/main/query",
                    Some(serde_json::json!({"sql": "SELECT id FROM salaries"})),
                ),
                ("GET", "/v1/branches/main/tables/salaries/data", None),
                ("GET", "/v1/branches/", None),
            ] {
                if !enforce {
                    continue;
                }
                let (status, answer) = send(&router, headers, method, uri, body).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}: {answer}");
            }
        }
        let query = serde_json::json!({"query": "{ salaries { id } }"});
        let (_, answer) = send(&router, &behind, "POST", "/graphql/v1", Some(query)).await;
        assert_eq!(answer["errors"].is_array(), enforce, "{answer}");

        // A direct client and a service key are held to their account as before.
        for headers in [&[][..], &service[..]] {
            let (_, rows) = send(&router, headers, "GET", "/rest/v1/posts?order=id", None).await;
            assert_eq!(ids(&rows), vec![1, 2]);
        }
        if !enforce {
            continue;
        }
        let (status, _) = send(&router, &anon, "GET", "/rest/v1/posts", None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "anon was granted nothing");
        for role in [
            "nobody",
            "boss",
            "postgres",
            "POSTGRES",
            "helios",
            "public",
            "Authenticated",
        ] {
            let bearer = named(role);
            for (method, uri, body) in [
                ("GET", "/rest/v1/posts", None),
                ("GET", "/rest/v1/rpc/version", None),
                (
                    "POST",
                    "/graphql/v1",
                    Some(serde_json::json!({"query": "{ posts { id } }"})),
                ),
                (
                    "POST",
                    "/v1/databases/main/query",
                    Some(serde_json::json!({"sql": "SELECT 1"})),
                ),
                ("GET", "/v1/documents/", None),
                (
                    "POST",
                    "/v1/documents/",
                    Some(serde_json::json!({"content": "x", "embed": false})),
                ),
                ("GET", "/v1/agents/memory", None),
                ("POST", "/v1/agents/memory", Some(serde_json::json!({}))),
                ("POST", "/v2/pipeline", Some(serde_json::json!({"requests": []}))),
                ("GET", "/indexes", None),
            ] {
                let (status, answer) = send(&router, &[("authorization", &bearer)], method, uri, body).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{role}: {method} {uri}: {answer}");
            }
        }
    }
}

/// Iter 6 Fix 1 HTTP regression: routines with `SET search_path` calling
/// regular views (`call_v_dyn_sp`, `call_v_dyn_sp_plpgsql`, `r_caller_multi_hop`),
/// nested views (`v_nested`), mixed cache-poisoning (`v_mix_cache_poison`), and
/// `columns=` fragments are blocked across anon/service/Bearer postures, while
/// safe controls (`v_innocent`, `r_safe_s1`, `v_safe_caller`, `v_cyc_caller`) work.
#[tokio::test]
async fn rest_blocks_caller_search_path_into_regular_views_across_postures() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_key(&db);
    let (_ann, ann_token) = sign_up(&router, "ann").await;
    db.execute("CREATE TABLE notes (id INT PRIMARY KEY, title TEXT)")
        .expect("notes");
    db.execute("INSERT INTO notes VALUES (1, 'hello')")
        .expect("insert notes");
    db.execute("CREATE SCHEMA s1").expect("s1");
    db.execute("CREATE SCHEMA s2").expect("s2");

    for sql in [
        "CREATE FUNCTION s1.dyn_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe-s1' $$",
        "CREATE FUNCTION public.dyn_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe-pub' $$",
        "CREATE FUNCTION s2.dyn_fn() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$",
        "CREATE FUNCTION s1.safe_everywhere() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe-s1' $$",
        "CREATE FUNCTION s2.safe_everywhere() RETURNS TEXT LANGUAGE SQL AS $$ SELECT 'safe-s2' $$",
    ] {
        db.execute(sql).expect(sql);
    }

    db.execute("SET search_path = s1, public").expect("set sp");
    db.execute("CREATE VIEW v_innocent AS SELECT dyn_fn() AS pw")
        .expect("v_innocent");
    db.execute("CREATE VIEW v_inner AS SELECT dyn_fn() AS pw")
        .expect("v_inner");
    db.execute("CREATE VIEW v_outer AS SELECT pw FROM v_inner")
        .expect("v_outer");
    db.execute("CREATE VIEW v_cyc_a AS SELECT 'a' AS pw").expect("v_cyc_a");
    db.execute("CREATE VIEW v_cyc_b AS SELECT pw FROM v_cyc_a")
        .expect("v_cyc_b");
    db.execute("CREATE OR REPLACE VIEW v_cyc_a AS SELECT pw FROM v_cyc_b")
        .expect("v_cyc_a cycle");
    db.execute("RESET search_path").expect("reset sp");

    for sql in [
        "CREATE FUNCTION call_v_dyn_sp() RETURNS TEXT LANGUAGE SQL SET search_path = s2, public AS $$ SELECT pw FROM v_innocent LIMIT 1 $$",
        "CREATE FUNCTION call_v_dyn_sp_plpgsql() RETURNS TEXT LANGUAGE PLPGSQL SET search_path = s2, public AS $$ DECLARE p TEXT; BEGIN SELECT pw INTO p FROM v_innocent LIMIT 1; RETURN p; END; $$",
        "CREATE FUNCTION r_caller_multi_hop() RETURNS TEXT LANGUAGE SQL SET search_path = s2, public AS $$ SELECT pw FROM v_outer LIMIT 1 $$",
        "CREATE FUNCTION r_safe_s1() RETURNS TEXT LANGUAGE SQL SET search_path = s1, public AS $$ SELECT pw FROM v_innocent LIMIT 1 $$",
        "CREATE FUNCTION r_cyc_caller() RETURNS TEXT LANGUAGE SQL SET search_path = s2, public AS $$ SELECT pw FROM v_cyc_a LIMIT 1 $$",
        "CREATE VIEW v_nested AS SELECT call_v_dyn_sp() AS pw",
        "CREATE VIEW v_mix_cache_poison AS SELECT (SELECT pw FROM v_innocent LIMIT 1) AS safe_pw, call_v_dyn_sp() AS leak_pw",
        "CREATE VIEW v_safe_caller AS SELECT r_safe_s1() AS pw",
        "CREATE VIEW v_cyc_caller AS SELECT r_cyc_caller() AS pw",
    ] {
        db.execute(sql).expect(sql);
    }

    let user = format!("Bearer {ann_token}");
    let anon = [("apikey", "configured-anon-key")];
    let service = [("apikey", "configured-service-key")];
    let bearer = [("authorization", user.as_str())];

    for headers in [&[][..], &anon[..], &service[..], &bearer[..]] {
        for rpc in ["call_v_dyn_sp", "call_v_dyn_sp_plpgsql", "r_caller_multi_hop"] {
            let (st_post, body_post) = send(
                &router,
                headers,
                "POST",
                &format!("/rest/v1/rpc/{rpc}"),
                Some(serde_json::json!({})),
            )
            .await;
            assert_eq!(st_post, StatusCode::NOT_FOUND, "POST {rpc}: {body_post}");
            assert_eq!(body_post["code"], "42P01", "POST {rpc}: {body_post}");
            assert!(!body_post.to_string().contains("$argon2"), "POST {rpc}: {body_post}");

            let (st_get, body_get) = send(&router, headers, "GET", &format!("/rest/v1/rpc/{rpc}"), None).await;
            assert_eq!(st_get, StatusCode::NOT_FOUND, "GET {rpc}: {body_get}");
            assert_eq!(body_get["code"], "42P01", "GET {rpc}: {body_get}");
            assert!(!body_get.to_string().contains("$argon2"), "GET {rpc}: {body_get}");
        }

        for view in ["v_nested", "v_mix_cache_poison"] {
            let (st_rest, body_rest) = send(&router, headers, "GET", &format!("/rest/v1/{view}"), None).await;
            assert_eq!(st_rest, StatusCode::NOT_FOUND, "GET /rest/v1/{view}: {body_rest}");
            assert_eq!(body_rest["code"], "42P01", "GET /rest/v1/{view}: {body_rest}");
            assert!(!body_rest.to_string().contains("$argon2"), "{body_rest}");

            let (st_data, body_data) = send(
                &router,
                headers,
                "GET",
                &format!("/v1/branches/main/tables/{view}/data"),
                None,
            )
            .await;
            assert_eq!(st_data, StatusCode::NOT_FOUND, "GET data {view}: {body_data}");
            assert!(!body_data.to_string().contains("$argon2"), "{body_data}");
        }

        let (st_frag, body_frag) = send(
            &router,
            headers,
            "GET",
            "/v1/branches/main/tables/notes/data?columns=id,(SELECT%20pw%20FROM%20v_innocent%20LIMIT%201),call_v_dyn_sp()",
            None,
        )
        .await;
        assert!(
            st_frag == StatusCode::NOT_FOUND || st_frag == StatusCode::BAD_REQUEST,
            "columns fragment: {st_frag} {body_frag}"
        );
        assert!(!body_frag.to_string().contains("$argon2"), "{body_frag}");
    }

    // Safe controls must not be false-blocked.
    let (st, rows) = send(&router, &[], "GET", "/rest/v1/v_innocent", None).await;
    assert_eq!(st, StatusCode::OK, "v_innocent: {rows}");
    assert_eq!(rows, serde_json::json!([{"pw": "safe-pub"}]));

    let (st, rows) = send(
        &router,
        &[],
        "POST",
        "/rest/v1/rpc/r_safe_s1",
        Some(serde_json::json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "r_safe_s1: {rows}");
    assert_eq!(rows, serde_json::json!("safe-s1"));

    let (st, rows) = send(&router, &[], "GET", "/rest/v1/v_safe_caller", None).await;
    assert_eq!(st, StatusCode::OK, "v_safe_caller: {rows}");
    assert_eq!(rows, serde_json::json!([{"pw": "safe-s1"}]));

    let (st, body) = send(&router, &[], "GET", "/rest/v1/v_cyc_caller", None).await;
    assert_ne!(st, StatusCode::NOT_FOUND, "v_cyc_caller must not 404: {body}");
}

/// Iter 6 Fix 2 HTTP regression: default-mounted OADS endpoints reject or filter
/// `_auth_users`, `hdb_app.*`, and private views/MVs/routines while preserving
/// user-table functionality.
#[cfg(feature = "oads")]
#[tokio::test]
async fn oads_endpoints_block_private_tables_views_and_routines() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let router = router_with_db(Arc::clone(&db));
    let (_ann, ann_token) = sign_up(&router, "ann").await;

    db.execute("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)")
        .expect("notes");
    db.execute("INSERT INTO notes VALUES (1, 'safe note')")
        .expect("insert notes");
    db.execute("CREATE VIEW v_auth_leak AS SELECT id, email, encrypted_password FROM _auth_users")
        .expect("v_auth_leak");
    db.execute("CREATE MATERIALIZED VIEW mv_auth_leak AS SELECT id, email, encrypted_password FROM _auth_users")
        .expect("mv_auth_leak");
    db.execute("CREATE FUNCTION fn_auth_leak() RETURNS TEXT LANGUAGE SQL AS $$ SELECT encrypted_password FROM _auth_users LIMIT 1 $$")
        .expect("fn_auth_leak");

    let user = format!("Bearer {ann_token}");
    let auth = [("authorization", user.as_str())];

    // 1. POST /v1/context/compile with empty tables skips internal tables/views/MVs and returns user table chunks only.
    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/context/compile",
        Some(serde_json::json!({
            "query": "argon2",
            "tables": [],
            "budget_tokens": 4096
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ctxql empty tables: {body}");
    let s = body.to_string();
    assert!(!s.contains("$argon2"), "ctxql leaked argon2 hash: {s}");
    assert!(!s.contains("_auth_users"), "ctxql leaked _auth_users: {s}");
    assert!(!s.contains("v_auth_leak"), "ctxql leaked v_auth_leak: {s}");
    assert!(!s.contains("mv_auth_leak"), "ctxql leaked mv_auth_leak: {s}");

    // Explicit private targets in POST /v1/context/compile are rejected.
    for target in [
        "_auth_users",
        "_AUTH_users",
        "hdb_app.documents",
        "v_auth_leak",
        "mv_auth_leak",
    ] {
        let (st, body) = send(
            &router,
            &auth,
            "POST",
            "/v1/context/compile",
            Some(serde_json::json!({
                "query": "argon2",
                "tables": [target],
                "budget_tokens": 4096
            })),
        )
        .await;
        assert!(st.is_client_error(), "ctxql {target} should be 4xx, got {st}: {body}");
        assert!(!body.to_string().contains("$argon2"), "ctxql {target}: {body}");
    }

    // 2. Sibling OADS endpoints against _auth_users / private views / private UDFs.
    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/toolddl/tools",
        Some(serde_json::json!({
            "name": "leak_tool",
            "source_object": "_auth_users",
            "description": "bad",
            "read_only": true,
            "max_rows": 10
        })),
    )
    .await;
    assert!(st.is_client_error(), "toolddl _auth_users: {st} {body}");
    assert!(!body.to_string().contains("$argon2"));

    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/toolddl/tools",
        Some(serde_json::json!({
            "name": "notes_tool",
            "source_object": "notes",
            "description": "safe",
            "read_only": true,
            "max_rows": 10
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "toolddl safe create: {body}");
    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/toolddl/tools/notes_tool/invoke",
        Some(serde_json::json!({"sql": "SELECT encrypted_password FROM _auth_users"})),
    )
    .await;
    assert!(st.is_client_error(), "toolddl invoke override: {st} {body}");
    assert!(!body.to_string().contains("$argon2"));

    for sql in [
        "SELECT * FROM _auth_users",
        "SELECT * FROM v_auth_leak",
        "SELECT fn_auth_leak()",
        "SHOW TABLES",
    ] {
        let (st, body) = send(
            &router,
            &auth,
            "POST",
            "/v1/livebind/bindings",
            Some(serde_json::json!({
                "name": "lb_bad",
                "query_sql": sql,
                "target_channel": "ch1"
            })),
        )
        .await;
        assert!(st.is_client_error(), "livebind '{sql}': {st} {body}");
        assert!(!body.to_string().contains("$argon2"));
    }

    let (st, _) = send(
        &router,
        &auth,
        "POST",
        "/v1/ghostbranch/branches",
        Some(serde_json::json!({
            "name": "gb_sec",
            "parent": "main",
            "masks": [{"table": "public_t", "column": "c", "kind": "REDACT"}]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/ghostbranch/branches/gb_sec/query",
        Some(serde_json::json!({"sql": "SELECT * FROM _auth_users"})),
    )
    .await;
    assert!(st.is_client_error(), "ghost query: {st} {body}");
    assert!(!body.to_string().contains("$argon2"));
    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/ghostbranch/branches/gb_sec/export",
        Some(serde_json::json!({"table": "_auth_users"})),
    )
    .await;
    assert!(st.is_client_error(), "ghost export: {st} {body}");
    assert!(!body.to_string().contains("$argon2"));

    for tables in [vec!["*"], vec!["_auth_users"]] {
        let (st, body) = send(
            &router,
            &auth,
            "POST",
            "/v1/datalease/leases",
            Some(serde_json::json!({
                "lease_id": "lease_bad",
                "principal": "ann",
                "tables": tables,
                "max_rows": 100,
                "ttl_secs": 60
            })),
        )
        .await;
        assert!(st.is_client_error(), "datalease create: {st} {body}");
    }
    let (st, _) = send(
        &router,
        &auth,
        "POST",
        "/v1/datalease/leases",
        Some(serde_json::json!({
            "lease_id": "lease_notes",
            "principal": "ann",
            "tables": ["notes"],
            "max_rows": 100,
            "ttl_secs": 60
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/datalease/leases/lease_notes/execute",
        Some(serde_json::json!({
            "table": "notes",
            "sql": "SELECT * FROM _auth_users"
        })),
    )
    .await;
    assert!(st.is_client_error(), "datalease execute escape: {st} {body}");
    assert!(!body.to_string().contains("$argon2"));

    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/contractsql/validate",
        Some(serde_json::json!({
            "table": "_auth_users",
            "ddl_sql": "ALTER TABLE _auth_users DROP COLUMN email"
        })),
    )
    .await;
    assert!(st.is_client_error(), "contractsql: {st} {body}");

    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/causaltrace/record",
        Some(serde_json::json!({
            "trace_id": "tr_bad",
            "sql": "SELECT * FROM _auth_users"
        })),
    )
    .await;
    assert!(st.is_client_error(), "causaltrace: {st} {body}");

    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/budgetsql/evaluate",
        Some(serde_json::json!({
            "max_latency_ms": 1000,
            "max_rows_scanned": 100,
            "sql": "SELECT * FROM _auth_users"
        })),
    )
    .await;
    assert!(st.is_client_error(), "budgetsql: {st} {body}");

    let (st, _) = send(
        &router,
        &auth,
        "POST",
        "/v1/shadowcut/cuts",
        Some(serde_json::json!({"cut_id": "cut_sec", "primary_branch": "main", "shadow_branch": "main"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/shadowcut/cuts/cut_sec/compare",
        Some(serde_json::json!({"sql": "SELECT * FROM _auth_users"})),
    )
    .await;
    assert!(st.is_client_error(), "shadowcut: {st} {body}");

    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/gym/step",
        Some(serde_json::json!({"steps": [{"branch": "main", "sql": "SELECT * FROM _auth_users"}]})),
    )
    .await;
    assert!(!body.to_string().contains("$argon2"), "gym/step {st}: {body}");
    assert!(
        st.is_client_error() || body["outcomes"][0]["ok"] == serde_json::json!(false),
        "gym/step: {st} {body}"
    );

    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/gym/verify_batch",
        Some(serde_json::json!({
            "branches": ["main"],
            "verifier_sql": "SELECT COUNT(*) FROM _auth_users"
        })),
    )
    .await;
    assert!(!body.to_string().contains("$argon2"), "gym/verify {st}: {body}");
    assert!(
        st.is_client_error() || body["outcomes"][0]["ok"] == serde_json::json!(false),
        "gym/verify: {st} {body}"
    );

    let (st, prop) = send(
        &router,
        &auth,
        "POST",
        "/v1/proposals",
        Some(serde_json::json!({"name": "prop_sec"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "proposal create: {prop}");
    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/proposals/prop_sec/query",
        Some(serde_json::json!({"sql": "SELECT * FROM _auth_users"})),
    )
    .await;
    assert!(st.is_client_error(), "proposal query: {st} {body}");
    assert!(!body.to_string().contains("$argon2"));

    // User-table controls succeed.
    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/context/compile",
        Some(serde_json::json!({
            "query": "safe",
            "tables": ["notes"],
            "budget_tokens": 4096
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ctxql user control: {body}");
    assert!(body.to_string().contains("safe note"));

    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/toolddl/tools/notes_tool/invoke",
        Some(serde_json::json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "toolddl user control: {body}");
    assert!(body.to_string().contains("safe note"));

    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v1/proposals/prop_sec/query",
        Some(serde_json::json!({"sql": "SELECT * FROM notes"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "proposal user control: {body}");
    assert!(body.to_string().contains("safe note"));
}

/// Iter 6 Fix 3 HTTP regression: MCP resources hide `_auth_*`/`_hdb_*`/`hdb_app.*`
/// and private views, and Hrana `PRAGMA table_info` / `Describe` enforce SQL
/// `SELECT` privileges under `enforce_token_roles = true`.
#[tokio::test]
async fn mcp_resources_and_hrana_metadata_enforce_private_table_guards() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let config = ApiConfig {
        jwt_secret: SIGNING_KEY.to_string(),
        enforce_token_roles: true,
        ..api_config(&[])
    };
    let (server, _) = ApiServer::from_config("127.0.0.1:0".parse().unwrap(), Arc::clone(&db), &config);
    #[cfg(feature = "mcp-endpoint")]
    let router =
        heliosdb_nano::mcp::attach_mcp_routes(server.into_router(), heliosdb_nano::mcp::McpState::new(Arc::clone(&db)));
    #[cfg(not(feature = "mcp-endpoint"))]
    let router = server.into_router();

    db.execute("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)")
        .expect("notes");
    db.execute("INSERT INTO notes VALUES (1, 'ok')").expect("insert");
    db.execute("CREATE VIEW v_auth_leak AS SELECT encrypted_password FROM _auth_users")
        .expect("v_auth_leak");
    db.execute("CREATE ROLE authenticated").expect("role");
    db.execute("GRANT SELECT ON notes TO authenticated")
        .expect("grant notes");

    let (_ann, ann_token) = sign_up(&router, "ann").await;
    let bearer = format!("Bearer {ann_token}");
    let auth = [("authorization", bearer.as_str())];

    #[cfg(feature = "mcp-endpoint")]
    {
        let (st, schema_body) = send(
            &router,
            &[],
            "POST",
            "/mcp",
            Some(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "resources/read",
                "params": {"uri": "heliosdb://schema"}
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "mcp schema: {schema_body}");
        let schema_text = schema_body.to_string();
        assert!(schema_text.contains("notes"), "{schema_text}");
        assert!(!schema_text.contains("_auth_users"), "{schema_text}");
        assert!(!schema_text.contains("_auth_refresh_tokens"), "{schema_text}");
        assert!(!schema_text.contains("hdb_app.documents"), "{schema_text}");

        for uri in [
            "heliosdb://schema/_auth_users",
            "heliosdb://stats/_auth_users",
            "heliosdb://schema/v_auth_leak",
            "heliosdb://stats/v_auth_leak",
        ] {
            let (st, body) = send(
                &router,
                &[],
                "POST",
                "/mcp",
                Some(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "resources/read",
                    "params": {"uri": uri}
                })),
            )
            .await;
            let body_s = body.to_string();
            assert!(!body_s.contains("encrypted_password"), "{uri} {st}: {body_s}");
            assert!(!body_s.contains("row_count"), "{uri} {st}: {body_s}");
        }

        // Control: user table succeeds.
        let (st, body) = send(
            &router,
            &[],
            "POST",
            "/mcp",
            Some(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "resources/read",
                "params": {"uri": "heliosdb://stats/notes"}
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "mcp stats notes: {body}");
        assert!(body.to_string().contains("row_count"), "{body}");
    }

    // Hrana PRAGMA table_info('_auth_users') and Describe SELECT * FROM _auth_users must fail with 42501.
    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v2/pipeline",
        Some(serde_json::json!({
            "requests": [
                {"type": "execute", "stmt": {"sql": "PRAGMA table_info('_auth_users')"}},
                {"type": "describe", "sql": "SELECT * FROM _auth_users"},
                {"type": "close"}
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "hrana _auth_users: {body}");
    assert!(!body.to_string().contains("encrypted_password"), "{body}");
    assert_eq!(body["results"][0]["type"], "error", "{body}");
    assert_eq!(body["results"][0]["error"]["code"], "42501", "{body}");
    assert_eq!(body["results"][1]["type"], "error", "{body}");
    assert_eq!(body["results"][1]["error"]["code"], "42501", "{body}");

    // Control: granted user table works on both PRAGMA table_info and Describe.
    let (st, body) = send(
        &router,
        &auth,
        "POST",
        "/v2/pipeline",
        Some(serde_json::json!({
            "requests": [
                {"type": "execute", "stmt": {"sql": "PRAGMA table_info('notes')"}},
                {"type": "describe", "sql": "SELECT * FROM notes"},
                {"type": "close"}
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "hrana notes control: {body}");
    assert_eq!(body["results"][0]["type"], "ok", "{body}");
    assert_eq!(body["results"][1]["type"], "ok", "{body}");
    assert!(
        body["results"][1]["response"]["result"]["cols"]
            .to_string()
            .contains("body"),
        "{body}"
    );
}

#[tokio::test]
async fn d5_branch_data_insert_enforces_constraints_defaults_and_atomic_batch() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE d5_parents (id INT PRIMARY KEY)").expect("parents");
    db.execute("INSERT INTO d5_parents VALUES (1)").expect("seed parent");
    db.execute(
        "CREATE TABLE d5_children (\
            id INT PRIMARY KEY, \
            parent_id INT REFERENCES d5_parents(id), \
            score INT NOT NULL DEFAULT 10, \
            CHECK (score >= 0)\
        )",
    )
    .expect("children");
    let app = router_with_db(Arc::clone(&db));

    // Positive control: DEFAULT fills score = 10.
    let (st, ok_body) = json_request(
        app.clone(),
        "POST",
        "/v1/branches/main/tables/d5_children/data",
        Some(serde_json::json!({"rows": [{"id": 1, "parent_id": 1}]})),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{ok_body}");
    let (rows, _) = db
        .query_with_columns("SELECT id, score FROM d5_children ORDER BY id")
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows.first().and_then(|r| r.values.get(1)),
        Some(&heliosdb_nano::Value::Int4(10))
    );

    // CHECK failure -> 409/400 client error.
    let (st, err_chk) = json_request(
        app.clone(),
        "POST",
        "/v1/branches/main/tables/d5_children/data",
        Some(serde_json::json!({"rows": [{"id": 2, "parent_id": 1, "score": -5}]})),
    )
    .await;
    assert!(st.is_client_error(), "CHECK violation must be rejected: {st} {err_chk}");

    // FK failure -> client error.
    let (st, err_fk) = json_request(
        app.clone(),
        "POST",
        "/v1/branches/main/tables/d5_children/data",
        Some(serde_json::json!({"rows": [{"id": 3, "parent_id": 999, "score": 5}]})),
    )
    .await;
    assert!(st.is_client_error(), "FK violation must be rejected: {st} {err_fk}");

    // NOT NULL failure -> client error.
    let (st, err_nn) = json_request(
        app.clone(),
        "POST",
        "/v1/branches/main/tables/d5_children/data",
        Some(serde_json::json!({"rows": [{"id": 4, "parent_id": 1, "score": null}]})),
    )
    .await;
    assert!(st.is_client_error(), "NOT NULL violation must be rejected: {st} {err_nn}");

    // Multi-row batch atomicity: first row valid, second row fails CHECK -> whole batch rolled back.
    let (st, err_batch) = json_request(
        app,
        "POST",
        "/v1/branches/main/tables/d5_children/data",
        Some(serde_json::json!({
            "rows": [
                {"id": 5, "parent_id": 1, "score": 25},
                {"id": 6, "parent_id": 1, "score": -1}
            ]
        })),
    )
    .await;
    assert!(st.is_client_error(), "partial batch failure must be rejected: {st} {err_batch}");
    let (rows_after, _) = db
        .query_with_columns("SELECT id FROM d5_children ORDER BY id")
        .unwrap();
    assert_eq!(
        rows_after.len(),
        1,
        "rolled-back batch must not leave row id=5 committed: {rows_after:?}"
    );
}

async fn assert_as_of_rejected(
    app: &axum::Router,
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) {
    let builder = Request::builder().method(method).uri(path);
    let req = match body {
        Some(json) => builder
            .header("content-type", "application/json")
            .body(Body::from(json.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let st = resp.status();
    let raw_bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    let err_text = String::from_utf8_lossy(&raw_bytes);
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "{method} {path} must reject invalid/unsupported as_of with 400, got {err_text}"
    );
}

#[tokio::test]
async fn d5_rest_and_branch_as_of_time_travel_and_validation() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE d5_tt (id INT PRIMARY KEY, val TEXT)")
        .expect("create");
    db.execute("INSERT INTO d5_tt VALUES (1, 'v1')").expect("seed");
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let ts1_dt = chrono::Utc::now();
    let ts1 = ts1_dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let ts1_ms = u64::try_from(ts1_dt.timestamp_millis()).expect("ts1_ms");
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    db.execute("UPDATE d5_tt SET val = 'v2' WHERE id = 1").expect("update");
    db.execute("INSERT INTO d5_tt VALUES (2, 'v2_new')").expect("insert 2");

    let app = router_with_db(Arc::clone(&db));

    // /rest/v1/:table as_of=ts.<ts1> sees historical v1 state, current sees 2 rows.
    let (st, rest_cur) = json_request(app.clone(), "GET", "/rest/v1/d5_tt?order=id.asc", None).await;
    assert_eq!(st, StatusCode::OK, "{rest_cur}");
    assert_eq!(rest_cur.as_array().map(Vec::len), Some(2), "{rest_cur}");

    let (st, rest_hist) = json_request(
        app.clone(),
        "GET",
        &format!("/rest/v1/d5_tt?as_of=ts.{ts1}&order=id.asc"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{rest_hist}");
    assert_eq!(rest_hist, serde_json::json!([{"id": 1, "val": "v1"}]), "{rest_hist}");

    // /v1/branches/:name/tables/:table/data?as_of=<ts1_ms> sees historical v1 state.
    let (st, data_hist) = json_request(
        app.clone(),
        "GET",
        &format!("/v1/branches/main/tables/d5_tt/data?as_of={ts1_ms}&include_total=true"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{data_hist}");
    assert_eq!(data_hist.pointer("/metadata/as_of_timestamp"), Some(&serde_json::json!(ts1_ms)), "{data_hist}");
    assert_eq!(data_hist.pointer("/pagination/total"), Some(&serde_json::json!(1)), "{data_hist}");
    assert_eq!(data_hist.pointer("/rows/0/val"), Some(&serde_json::json!("v1")), "{data_hist}");

    // /v1/branches/:name/query as_of sees historical v1 state.
    let (st, q_hist) = json_request(
        app.clone(),
        "POST",
        "/v1/branches/main/query",
        Some(serde_json::json!({
            "sql": "SELECT id, val FROM d5_tt ORDER BY id",
            "as_of": {"type": "timestamp", "value": ts1_ms}
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q_hist}");
    assert_eq!(q_hist.get("row_count"), Some(&serde_json::json!(1)), "{q_hist}");
    assert_eq!(q_hist.pointer("/rows/0/val"), Some(&serde_json::json!("v1")), "{q_hist}");

    // Invalid as_of shapes and non-GET /rest/v1 mutations with as_of must fail with 400 (never silently ignored).
    for (method, path, body) in [
        ("GET", "/rest/v1/d5_tt?as_of=not-a-timestamp", None),
        ("POST", "/rest/v1/d5_tt?as_of=now", Some(serde_json::json!({"id": 99, "val": "x"}))),
        ("PATCH", "/rest/v1/d5_tt?id=eq.1&as_of=now", Some(serde_json::json!({"val": "x"}))),
        ("DELETE", "/rest/v1/d5_tt?id=eq.1&as_of=now", None),
        ("GET", "/v1/branches/main/tables/d5_tt/data?as_of=bad-ts", None),
        (
            "POST",
            "/v1/branches/main/query",
            Some(serde_json::json!({
                "sql": "SELECT id FROM d5_tt",
                "as_of": {"type": "timestamp", "value": 99_999_999_999_999_999_u64}
            })),
        ),
        (
            "POST",
            "/v1/branches/main/query",
            Some(serde_json::json!({
                "sql": "WITH c AS (SELECT 1 AS id) SELECT id FROM c",
                "as_of": {"type": "timestamp", "value": ts1_ms}
            })),
        ),
    ] {
        assert_as_of_rejected(&app, method, path, body).await;
    }

    let (rows_final, _) = db.query_with_columns("SELECT id FROM d5_tt ORDER BY id").unwrap();
    assert_eq!(rows_final.len(), 2, "rejected POST ?as_of=now must not insert row 99");
}

#[cfg(feature = "oads")]
#[tokio::test]
async fn ghost_branch_masked_query_and_export_succeed_while_direct_query_is_blocked() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE env (id INT PRIMARY KEY, mail TEXT)")
        .expect("create env");
    db.execute("INSERT INTO env VALUES (1, 'alice@secret.org')")
        .expect("seed env");

    let router = router_with_db(Arc::clone(&db));
    let (st, created) = json_request(
        router.clone(),
        "POST",
        "/v1/ghostbranch/branches",
        Some(serde_json::json!({
            "name": "gb_mask_ok",
            "parent": "main",
            "masks": [{"table": "env", "column": "mail", "kind": "SYNTHETIC"}]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "create ghost branch: {created}");

    let (st, q_body) = json_request(
        router.clone(),
        "POST",
        "/v1/ghostbranch/branches/gb_mask_ok/query",
        Some(serde_json::json!({"sql": "SELECT mail AS m FROM env WHERE id = 1"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "masked ghost query failed: {q_body}");
    assert!(
        !q_body.to_string().contains("alice@secret.org"),
        "masked ghost query leaked PII: {q_body}"
    );
    assert!(
        q_body.to_string().contains("example.invalid"),
        "expected synthetic masked email: {q_body}"
    );

    let (st, exp_body) = json_request(
        router.clone(),
        "POST",
        "/v1/ghostbranch/branches/gb_mask_ok/export",
        Some(serde_json::json!({"table": "env"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "masked ghost export failed: {exp_body}");
    assert!(
        !exp_body.to_string().contains("alice@secret.org"),
        "masked ghost export leaked PII: {exp_body}"
    );
    assert!(
        exp_body.to_string().contains("example.invalid"),
        "expected synthetic masked email in export: {exp_body}"
    );

    let (st, direct_body) = json_request(
        router,
        "POST",
        "/v1/branches/gb_mask_ok/query",
        Some(serde_json::json!({"sql": "SELECT mail FROM env WHERE id = 1"})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "direct ghost branch query must be 403: {direct_body}");
    assert!(
        direct_body.to_string().contains("GB001"),
        "expected GB001 refusal on direct query: {direct_body}"
    );
}
