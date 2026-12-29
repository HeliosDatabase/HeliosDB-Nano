//! Row-level security for the user of a token, on the HTTP surfaces.
//!
//! A request may carry two identities: the account of the listener
//! (`X-HeliosDB-Authorization: Basic`) and the token of the app user it acts
//! for. On a table with row-level security enabled the token decides which
//! rows are read and written, with and without an account beside it; the
//! account keeps deciding about endpoints and grants. Requests without a token
//! and `service_role` keys are not affected.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine as _;
use futures::{SinkExt, StreamExt};
use heliosdb_nano::api::{attach_http_auth, ApiServer, HttpAuthPolicy};
use heliosdb_nano::config::ApiConfig;
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::EmbeddedDatabase;
use serde_json::{json, Value as Json};
use std::sync::Arc;
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message;
use tower::ServiceExt;

const KEY: &str = "a-signing-key-for-the-policy-tests-0123456789";

/// `member` is a role with policies, `keeper` owns a table, `boss` is a
/// superuser, `freepass` has BYPASSRLS. No token names a role `stranger` that
/// exists.
const SETUP: &[&str] = &[
    "CREATE ROLE member",
    "CREATE ROLE anon",
    "CREATE ROLE keeper",
    "CREATE ROLE boss SUPERUSER",
    "CREATE ROLE freepass BYPASSRLS",
    // Policies for one role.
    "CREATE TABLE docs (id INT PRIMARY KEY, org TEXT, title TEXT DEFAULT 'untitled')",
    "INSERT INTO docs VALUES (1, 'acme', 'a'), (2, 'acme', 'b'), (3, 'other', 'c')",
    "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
    "CREATE POLICY docs_member ON docs TO member USING (org = 'acme') WITH CHECK (org = 'acme')",
    // A policy for everybody.
    "CREATE TABLE notices (id INT PRIMARY KEY, org TEXT)",
    "INSERT INTO notices VALUES (1, 'acme'), (2, 'other')",
    "ALTER TABLE notices ENABLE ROW LEVEL SECURITY",
    "CREATE POLICY notices_all ON notices FOR SELECT USING (org = 'acme')",
    // No policy at all.
    "CREATE TABLE sealed (id INT PRIMARY KEY, org TEXT)",
    "INSERT INTO sealed VALUES (1, 'acme')",
    "ALTER TABLE sealed ENABLE ROW LEVEL SECURITY",
    // Not protected.
    "CREATE TABLE plain (id INT PRIMARY KEY, org TEXT)",
    "INSERT INTO plain VALUES (1, 'acme'), (2, 'other')",
    "CREATE TABLE remarks (id INT PRIMARY KEY, doc_id INT REFERENCES docs(id))",
    "INSERT INTO remarks VALUES (1, 1), (3, 3)",
    "GRANT ALL ON docs, notices, sealed, plain, remarks TO member, anon, keeper, freepass",
];

fn database() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    run(&db, SETUP);
    db
}

fn run(db: &EmbeddedDatabase, statements: &[&str]) {
    for sql in statements {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The production assembly, behind the authentication layer of the listener.
fn app(db: &Arc<EmbeddedDatabase>) -> axum::Router {
    let config = ApiConfig {
        jwt_secret: KEY.to_string(),
        jwt_secret_is_ephemeral: false,
        anon_key: Some("the-anon-key".to_string()),
        service_role_key: Some("the-service-key".to_string()),
        ..ApiConfig::default()
    };
    let (server, _) = ApiServer::from_config("127.0.0.1:0".parse().unwrap(), Arc::clone(db), &config);
    attach_http_auth(server.into_router(), Arc::new(HttpAuthPolicy::disabled()))
}

fn signed(mut claims: Json) -> String {
    claims["exp"] = json!(chrono::Utc::now().timestamp() + 3600);
    let key = jsonwebtoken::EncodingKey::from_secret(KEY.as_bytes());
    jsonwebtoken::encode(&jsonwebtoken::Header::default(), &claims, &key).expect("sign")
}

fn bearer(sub: &str, role: &str) -> String {
    format!("Bearer {}", signed(json!({"sub": sub, "role": role})))
}

fn basic(account: &str) -> String {
    let pair = base64::engine::general_purpose::STANDARD.encode(format!("{account}:pw"));
    format!("Basic {pair}")
}

/// The headers of a request with the token `authorization`, alone and beside
/// the account `postgres`.
fn both(authorization: &str) -> [Vec<(&'static str, String)>; 2] {
    let token = ("authorization", authorization.to_string());
    [
        vec![token.clone()],
        vec![token, ("x-heliosdb-authorization", basic("postgres"))],
    ]
}

async fn send(
    app: &axum::Router,
    headers: &[(&'static str, String)],
    method: &str,
    uri: &str,
    body: Option<Json>,
) -> (StatusCode, Json) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    for (name, value) in headers {
        builder = builder.header(*name, value);
    }
    let body = body.map_or_else(Body::empty, |json| Body::from(json.to_string()));
    let response = app
        .clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20).await.expect("body");
    let text = String::from_utf8_lossy(&bytes).into_owned();
    (status, serde_json::from_slice(&bytes).unwrap_or(Json::String(text)))
}

async fn graphql(app: &axum::Router, headers: &[(&'static str, String)], query: &str) -> Json {
    let (_, answer) = send(app, headers, "POST", "/graphql/v1", Some(json!({ "query": query }))).await;
    answer
}

/// Every `id` in an answer, in order of size.
fn ids(answer: &Json) -> Vec<i64> {
    fn collect(value: &Json, found: &mut Vec<i64>) {
        match value {
            Json::Array(items) => items.iter().for_each(|item| collect(item, found)),
            Json::Object(fields) => fields.iter().for_each(|(name, value)| match value.as_i64() {
                Some(id) if name == "id" => found.push(id),
                _ => collect(value, found),
            }),
            _ => {}
        }
    }
    let mut found = Vec::new();
    collect(answer, &mut found);
    found.sort_unstable();
    found
}

fn stored(db: &EmbeddedDatabase, sql: &str) -> String {
    let rows = db.query(sql, &[]).expect(sql);
    let row = |row: &heliosdb_nano::Tuple| {
        let values: Vec<String> = row.values.iter().map(|v| v.to_string().replace('\'', "")).collect();
        values.join(":")
    };
    rows.iter().map(row).collect::<Vec<_>>().join(" ")
}

/// Which rows a request reads, by the role of its token.
#[tokio::test]
async fn a_token_reads_what_the_policies_give_its_role() {
    let db = database();
    let app = app(&db);
    let tables = ["docs", "notices", "sealed", "plain"];
    let public_only = [vec![], vec![1], vec![], vec![1, 2]];
    let cases = [
        (
            "member",
            bearer("u1", "member"),
            [vec![1, 2], vec![1], vec![], vec![1, 2]],
        ),
        ("no such role", bearer("u1", "stranger"), public_only.clone()),
        ("a superuser", bearer("u1", "boss"), public_only.clone()),
        ("BYPASSRLS", bearer("u1", "freepass"), public_only.clone()),
        ("a reserved name", bearer("u1", "postgres"), public_only.clone()),
        ("another one", bearer("u1", "Helios"), public_only.clone()),
        (
            "no role",
            format!("Bearer {}", signed(json!({"sub": "u1"}))),
            public_only.clone(),
        ),
        ("the anon key", "Bearer the-anon-key".to_string(), public_only),
    ];
    for (what, token, reached) in &cases {
        for headers in both(token) {
            let account = headers.len() - 1;
            for (table, expected) in tables.iter().zip(reached) {
                let (status, rows) = send(&app, &headers, "GET", &format!("/rest/v1/{table}"), None).await;
                assert_eq!(status, StatusCode::OK, "{what}: {rows}");
                assert_eq!(&ids(&rows), expected, "REST, {what}, {table}, {account} account");
                let answer = graphql(&app, &headers, &format!("{{ {table} {{ id }} }}")).await;
                assert!(answer["errors"].is_null(), "{what}, {table}: {answer}");
                assert_eq!(&ids(&answer), expected, "GraphQL, {what}, {table}, {account} account");
                let query = format!("{{ {table}_aggregate {{ aggregate {{ count }} }} }}");
                let answer = graphql(&app, &headers, &query).await;
                let count = &answer["data"][format!("{table}_aggregate")]["aggregate"]["count"];
                assert_eq!(count, &json!(expected.len()), "{what}, {table}: {answer}");
            }
        }
    }
}

/// A `service_role` key and a request without a token are held to the account.
#[tokio::test]
async fn a_service_key_and_a_request_without_a_token_are_as_before() {
    let db = database();
    let app = app(&db);
    let account = ("x-heliosdb-authorization", basic("postgres"));
    let admin = ("x-heliosdb-authorization", basic("admin"));
    let service = ("apikey", "the-service-key".to_string());
    let service_jwt = ("authorization", bearer("svc", "service_role"));
    let (_, rows) = send(&app, &[], "GET", "/rest/v1/docs", None).await;
    assert_eq!(ids(&rows), vec![1, 2, 3], "direct REST without headers");
    for headers in [
        vec![account.clone()],
        vec![admin.clone()],
        vec![service.clone()],
        vec![service_jwt.clone()],
        vec![service.clone(), admin.clone()],
        vec![service_jwt, admin],
        vec![service.clone(), account.clone()],
        vec![service, account, ("authorization", bearer("u1", "member"))],
    ] {
        let (_, rows) = send(&app, &headers, "GET", "/rest/v1/docs", None).await;
        assert_eq!(ids(&rows), vec![1, 2, 3], "{headers:?}");
        assert_eq!(
            ids(&graphql(&app, &headers, "{ docs { id } }").await),
            vec![1, 2, 3],
            "{headers:?}"
        );
    }
    // An account that is itself held to policies, without a token.
    let headers = [("x-heliosdb-authorization", basic("member"))];
    let (_, rows) = send(&app, &headers, "GET", "/rest/v1/docs", None).await;
    assert_eq!(ids(&rows), vec![1, 2]);
}

/// USING and WITH CHECK for the role of the token, on `/rest/v1`.
#[tokio::test]
async fn rest_writes_are_held_to_the_policies() {
    for account in [false, true] {
        let db = database();
        let app = app(&db);
        let headers = |role: &str| both(&bearer("u1", role))[usize::from(account)].clone();
        let member = headers("member");
        let refused = |(status, answer): (StatusCode, Json), what: &str| {
            assert_eq!(status, StatusCode::FORBIDDEN, "{what}, account {account}: {answer}");
            assert_eq!(answer["code"], "42501", "{what}: {answer}");
        };
        let docs = "/rest/v1/docs";

        let own = json!([{"id": 10, "org": "acme"}, {"id": 11, "title": "t", "org": "acme"}]);
        let (status, answer) = send(&app, &member, "POST", docs, Some(own)).await;
        assert_eq!((status, &answer["count"]), (StatusCode::CREATED, &json!(2)), "{answer}");
        for body in [
            json!({"id": 20, "org": "other"}),
            json!({"id": 20}),
            json!([{"id": 20, "org": "acme"}, {"id": 21, "org": "other"}]),
        ] {
            refused(
                send(&app, &member, "POST", docs, Some(body.clone())).await,
                &body.to_string(),
            );
        }
        let moved = Some(json!({"org": "other"}));
        refused(
            send(&app, &member, "PATCH", "/rest/v1/docs?id=eq.1", moved).await,
            "moved away",
        );
        let title = Some(json!({"title": "changed"}));
        let (status, answer) = send(&app, &member, "PATCH", "/rest/v1/docs?id=in.(2,3)", title.clone()).await;
        assert_eq!((status, &answer["count"]), (StatusCode::OK, &json!(1)), "{answer}");
        let (status, answer) = send(&app, &member, "DELETE", "/rest/v1/docs?id=in.(3,10)", None).await;
        assert_eq!((status, &answer["count"]), (StatusCode::OK, &json!(1)), "{answer}");

        for role in ["stranger", "boss", "freepass", "postgres"] {
            let headers = headers(role);
            let row = Some(json!({"id": 30, "org": "acme"}));
            refused(send(&app, &headers, "POST", docs, row).await, role);
            let (_, answer) = send(&app, &headers, "PATCH", "/rest/v1/docs?id=gt.0", title.clone()).await;
            assert_eq!(answer["count"], 0, "{role}: {answer}");
            let (_, answer) = send(&app, &headers, "DELETE", "/rest/v1/docs?id=gt.0", None).await;
            assert_eq!(answer["count"], 0, "{role}: {answer}");
        }
        assert_eq!(
            stored(&db, "SELECT id, org, title FROM docs ORDER BY id"),
            "1:acme:a 2:acme:changed 3:other:c 11:acme:t",
            "account {account}"
        );
        // A table without row-level security takes any row.
        let (status, answer) = send(&app, &member, "POST", "/rest/v1/plain", Some(json!({"id": 9}))).await;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
    }
}

/// The same for the GraphQL mutations, which all read back what they wrote.
#[tokio::test]
async fn graphql_writes_are_held_to_the_policies() {
    for account in [false, true] {
        let db = database();
        let app = app(&db);
        let headers = |role: &str| both(&bearer("u1", role))[usize::from(account)].clone();
        let member = headers("member");
        let own =
            "mutation { insert_docs(objects: [{ id: 10, org: \"acme\" }, { id: 11, title: \"t\", org: \"acme\" }]) \
                   { affected_rows returning { id } } }";
        assert_eq!(ids(&graphql(&app, &member, own).await), vec![10, 11]);
        for (role, mutation) in [
            ("member", "insert_docs_one(object: { id: 20, org: \"other\" }) { id }"),
            (
                "member",
                "insert_docs(objects: [{ id: 20, org: \"acme\" }, { id: 21, org: \"other\" }]) { affected_rows }",
            ),
            (
                "member",
                "update_docs(where: { id: { _eq: 1 } }, _set: { org: \"other\" }) { affected_rows }",
            ),
            ("stranger", "insert_docs_one(object: { id: 20, org: \"acme\" }) { id }"),
            ("boss", "insert_docs_one(object: { id: 20, org: \"acme\" }) { id }"),
        ] {
            let answer = graphql(&app, &headers(role), &format!("mutation {{ {mutation} }}")).await;
            let message = answer["errors"][0]["message"].as_str().unwrap_or_default();
            assert!(message.contains("row-level security"), "{role}: {mutation}: {answer}");
        }
        for (role, mutation, reached) in [
            (
                "member",
                "update_docs(where: { id: { _gt: 1 } }, _set: { title: \"x\" })",
                vec![2, 10, 11],
            ),
            ("member", "delete_docs(where: { id: { _in: [3, 10] } })", vec![10]),
            (
                "stranger",
                "update_docs(where: { id: { _gt: 0 } }, _set: { title: \"y\" })",
                vec![],
            ),
            ("stranger", "delete_docs(where: { id: { _gt: 0 } })", vec![]),
        ] {
            let query = format!("mutation {{ {mutation} {{ returning {{ id }} }} }}");
            let answer = graphql(&app, &headers(role), &query).await;
            assert!(answer["errors"].is_null(), "{answer}");
            assert_eq!(ids(&answer), reached, "{role}: {mutation}: {answer}");
        }
        assert_eq!(
            stored(&db, "SELECT id, org, title FROM docs ORDER BY id"),
            "1:acme:a 2:acme:x 3:other:c 11:acme:x",
            "account {account}"
        );
        // A row reached through a relation is held to the policies as well.
        let nested = graphql(
            &app,
            &member,
            "{ remarks(order_by: { id: asc }) { doc_id doc { title } } }",
        )
        .await;
        let text = nested["data"].to_string();
        assert!(text.contains("\"a\""), "{nested}");
        assert!(!text.contains("\"c\""), "{nested}");
    }
}

/// The owner of a table is exempt from its policies until they are forced.
#[tokio::test]
async fn the_owner_of_a_table_is_exempt_unless_forced() {
    let db = database();
    run(&db, &["GRANT CREATE ON SCHEMA public TO keeper"]);
    let keeper = db
        .create_session("keeper", IsolationLevel::ReadCommitted)
        .expect("session");
    for sql in ["CREATE TABLE kept (id INT PRIMARY KEY)", "INSERT INTO kept VALUES (1)"] {
        db.execute_in_session(keeper, sql).expect(sql);
    }
    let app = app(&db);
    for (statement, reached) in [
        ("ALTER TABLE kept ENABLE ROW LEVEL SECURITY", vec![1]),
        ("ALTER TABLE kept FORCE ROW LEVEL SECURITY", vec![]),
    ] {
        run(&db, &[statement]);
        for headers in both(&bearer("u1", "keeper")) {
            let (_, rows) = send(&app, &headers, "GET", "/rest/v1/kept", None).await;
            assert_eq!(ids(&rows), reached, "{statement}");
            assert_eq!(ids(&graphql(&app, &headers, "{ kept { id } }").await), reached);
        }
    }
}

/// Rows and grants are decided apart: the policies need no setting, the grants
/// of the token's role count only with `enforce_token_roles`.
#[tokio::test]
async fn grants_stay_with_the_account() {
    let db = database();
    run(
        &db,
        &[
            "REVOKE ALL ON docs FROM member",
            "CREATE ROLE web",
            "CREATE ROLE authenticated",
            "GRANT SELECT ON docs TO web",
        ],
    );
    let app = app(&db);
    let token = ("authorization", bearer("u1", "member"));
    let (status, rows) = send(&app, std::slice::from_ref(&token), "GET", "/rest/v1/docs", None).await;
    assert_eq!((status, ids(&rows)), (StatusCode::OK, vec![1, 2]), "{rows}");
    let headers = [token, ("x-heliosdb-authorization", basic("web"))];
    let (status, rows) = send(&app, &headers, "GET", "/rest/v1/docs", None).await;
    assert_eq!((status, ids(&rows)), (StatusCode::OK, vec![1, 2]), "{rows}");
    let row = Some(json!({"id": 10, "org": "acme"}));
    let (status, answer) = send(&app, &headers, "POST", "/rest/v1/docs", row).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "web may not insert: {answer}");

    // Basic non-superuser catalog role without hdb_app grants still blocks /v1/documents/*
    // under enforce_token_roles = false, whereas the authenticated JWT alone succeeds.
    let ann_auth = ("authorization", bearer("ann", "authenticated"));
    let (status, answer) = send(
        &app,
        std::slice::from_ref(&ann_auth),
        "POST",
        "/v1/documents/",
        Some(json!({"id": "d1", "content": "ok", "embed": false})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    let web_with_jwt = [ann_auth, ("x-heliosdb-authorization", basic("web"))];
    let (status, answer) = send(&app, &web_with_jwt, "GET", "/v1/documents/", None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "web lacks hdb_app grant: {answer}");
    let (status, answer) = send(
        &app,
        &web_with_jwt,
        "POST",
        "/v1/documents/",
        Some(json!({"id": "d2", "content": "no", "embed": false})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "web lacks hdb_app grant: {answer}");
}

/// What a policy can compare with: the role and the id of the token, directly,
/// in a subquery and as a claim. Requests of two users alternate.
#[tokio::test]
async fn a_policy_sees_the_user_of_the_token() {
    let db = database();
    run(
        &db,
        &[
            "CREATE TABLE people (id INT PRIMARY KEY, name TEXT, org TEXT)",
            "INSERT INTO people VALUES (1, 'member', 'acme'), (2, 'postgres', 'other'), (3, 'heliosdb', 'other')",
            "CREATE TABLE by_role (id INT PRIMARY KEY, who TEXT)",
            "INSERT INTO by_role VALUES (1, 'member'), (2, 'keeper'), (3, 'postgres'), (4, 'heliosdb'), (5, 'boss')",
            "CREATE POLICY p ON by_role USING (who = current_user)",
            "CREATE TABLE by_lookup (id INT PRIMARY KEY, org TEXT)",
            "INSERT INTO by_lookup VALUES (1, 'acme'), (2, 'other')",
            "CREATE POLICY p ON by_lookup USING (org IN (SELECT org FROM people WHERE name = current_user))",
            "CREATE TABLE by_id (id INT PRIMARY KEY, uid TEXT)",
            "INSERT INTO by_id VALUES (1, 'u1'), (2, 'u2')",
            "CREATE POLICY p ON by_id USING (uid = current_setting('request.jwt.claim.sub', true))",
            "CREATE TABLE by_claim (id INT PRIMARY KEY, team TEXT)",
            "INSERT INTO by_claim VALUES (1, 'red'), (2, 'blue')",
            "CREATE POLICY p ON by_claim USING (team = (current_setting('request.jwt.claims', true)::json ->> 'team'))",
        ],
    );
    let tables = ["by_role", "by_lookup", "by_id", "by_claim"];
    for table in tables {
        run(&db, &[&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")]);
        run(&db, &[&format!("GRANT ALL ON {table}, people TO member, keeper")]);
    }
    let app = app(&db);
    let token = |sub: &str, role: &str, team: &str| {
        let claims = json!({"sub": sub, "role": role, "team": team});
        both(&format!("Bearer {}", signed(claims)))
    };
    let first = token("u1", "member", "red");
    let second = token("u2", "keeper", "blue");
    let boss = token("u3", "boss", "red");
    for _ in 0..3 {
        for (headers, reached) in [
            (&first, [vec![1], vec![1], vec![1], vec![1]]),
            (&second, [vec![2], vec![], vec![2], vec![2]]),
            // A role a token may not name is no value of `current_user` either.
            (&boss, [vec![], vec![], vec![], vec![1]]),
        ] {
            for headers in headers {
                for (table, expected) in tables.iter().zip(&reached) {
                    let (status, rows) = send(&app, headers, "GET", &format!("/rest/v1/{table}"), None).await;
                    assert_eq!(status, StatusCode::OK, "{table}: {rows}");
                    assert_eq!(&ids(&rows), expected, "{table} {headers:?}");
                    let answer = graphql(&app, headers, &format!("{{ {table} {{ id }} }}")).await;
                    assert_eq!(&ids(&answer), expected, "{table}: {answer}");
                }
            }
        }
    }
    // The WITH CHECK side of the same.
    for (table, column, mine, theirs) in [
        ("by_role", "who", "member", "keeper"),
        ("by_lookup", "org", "acme", "other"),
        ("by_id", "uid", "u1", "u2"),
        ("by_claim", "team", "red", "blue"),
    ] {
        for (value, expected) in [(theirs, StatusCode::FORBIDDEN), (mine, StatusCode::CREATED)] {
            let row = Some(json!({"id": 10, column: value}));
            let (status, answer) = send(&app, &first[1], "POST", &format!("/rest/v1/{table}"), row).await;
            assert_eq!(status, expected, "{table}: {answer}");
        }
    }
}

/// The user who signed up here is seen by a policy as their id.
#[tokio::test]
async fn a_policy_sees_the_user_who_signed_up() {
    let db = database();
    let app = app(&db);
    let body = json!({"email": "ann@example.com", "password": "correct-horse-battery"});
    let (status, session) = send(&app, &[], "POST", "/auth/v1/signup", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let id = session["user"]["id"].as_str().expect("id");
    run(
        &db,
        &[
            "CREATE TABLE tasks (id INT PRIMARY KEY, uid TEXT)",
            &format!("INSERT INTO tasks VALUES (1, '{id}'), (2, 'somebody')"),
            "ALTER TABLE tasks ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY own ON tasks USING (uid = current_setting('request.jwt.claim.sub', true))",
        ],
    );
    let token = format!("Bearer {}", session["access_token"].as_str().expect("token"));
    for headers in both(&token) {
        let (_, rows) = send(&app, &headers, "GET", "/rest/v1/tasks", None).await;
        assert_eq!(ids(&rows), vec![1], "{rows}");
    }
}

/// Views, partitioned tables and the owner column, on both surfaces.
#[tokio::test]
async fn views_partitions_and_owner_columns_keep_their_rules() {
    let db = database();
    run(
        &db,
        &[
            "CREATE VIEW docs_as_reader AS SELECT id, org FROM docs",
            "CREATE VIEW docs_as_owner WITH (security_invoker = false) AS SELECT id, org FROM docs",
            "CREATE TABLE parts (id INT, org TEXT) PARTITION BY RANGE (id)",
            "CREATE TABLE parts_low PARTITION OF parts FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE parts_high PARTITION OF parts FOR VALUES FROM (10) TO (20)",
            "INSERT INTO parts VALUES (1, 'acme'), (2, 'other'), (11, 'acme'), (12, 'other')",
            "ALTER TABLE parts ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY p ON parts USING (org = 'acme')",
            "CREATE TABLE owned (id INT PRIMARY KEY, owner_id TEXT, org TEXT)",
            "INSERT INTO owned VALUES (1, 'u1', 'acme'), (2, 'u1', 'other'), (3, 'u2', 'acme')",
            "ALTER TABLE owned ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY p ON owned USING (org = 'acme')",
        ],
    );
    let app = app(&db);
    for headers in both(&bearer("u1", "stranger")) {
        for (table, reached) in [
            ("docs_as_reader", vec![]),
            ("docs_as_owner", vec![1, 2, 3]),
            ("parts", vec![1, 11]),
            ("owned", vec![1]),
        ] {
            let (status, rows) = send(&app, &headers, "GET", &format!("/rest/v1/{table}"), None).await;
            assert_eq!(status, StatusCode::OK, "{table}: {rows}");
            assert_eq!(ids(&rows), reached, "{table}");
        }
        let row = Some(json!({"id": 13, "org": "other"}));
        let (status, answer) = send(&app, &headers, "POST", "/rest/v1/parts", row).await;
        // v5.5.x refuses DML through partitioned tables while RLS applies (0A000 -> 422).
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{answer}");
        assert_eq!(ids(&graphql(&app, &headers, "{ owned { id } }").await), vec![1]);
    }
}

/// The other routes that run statements: free SQL, the branch data API, Hrana,
/// functions, and the `DynamoDB` API.
#[tokio::test]
async fn the_policies_hold_on_every_statement_route() {
    let db = database();
    run(
        &db,
        &[
            "CREATE FUNCTION count_docs() RETURNS BIGINT LANGUAGE sql AS $$ SELECT count(*) FROM docs $$",
            "CREATE FUNCTION count_all_docs() RETURNS BIGINT LANGUAGE sql SECURITY DEFINER \
             AS $$ SELECT count(*) FROM docs $$",
        ],
    );
    let app = app(&db);
    for (role, reached) in [("member", vec![1, 2]), ("stranger", vec![]), ("boss", vec![])] {
        for headers in both(&bearer("u1", role)) {
            let what = format!("{role}, {} account", headers.len() - 1);
            let (status, answer) = send(&app, &headers, "GET", "/v1/branches/main/tables/docs/data", None).await;
            assert_eq!(status, StatusCode::OK, "{what}: {answer}");
            assert_eq!(ids(&answer), reached, "{what}: {answer}");
            let sql = json!({"sql": "SELECT id FROM docs"});
            for route in ["/v1/branches/main/query", "/v1/databases/main/query"] {
                let (status, answer) = send(&app, &headers, "POST", route, Some(sql.clone())).await;
                assert_eq!(status, StatusCode::OK, "{what}: {answer}");
                assert_eq!(ids(&answer), reached, "{route}, {what}: {answer}");
            }
            let off = json!({"requests": [
                {"type": "execute", "stmt": {"sql": "SELECT count(*) FROM docs"}},
                {"type": "execute", "stmt": {"sql": "SET row_security = off"}},
                {"type": "execute", "stmt": {"sql": "SELECT count(*) FROM docs"}},
                {"type": "close"},
            ]});
            let (status, answer) = send(&app, &headers, "POST", "/v2/pipeline", Some(off)).await;
            assert_eq!(status, StatusCode::OK, "{what}: {answer}");
            let first = &answer["results"][0]["response"]["result"]["rows"][0][0]["value"];
            assert_eq!(first, &json!(reached.len().to_string()), "{what}: {answer}");
            assert_eq!(answer["results"][2]["type"], "error", "{what}: {answer}");
            let (status, answer) = send(&app, &headers, "POST", "/rest/v1/rpc/count_docs", None).await;
            assert_eq!((status, answer), (StatusCode::OK, json!(reached.len())), "{what}");
            let (status, answer) = send(&app, &headers, "POST", "/rest/v1/rpc/count_all_docs", None).await;
            assert_eq!(
                (status, answer),
                (StatusCode::OK, json!(3)),
                "runs as its owner: {what}"
            );
            for (route, body) in [
                (
                    "/v1/branches/main/execute",
                    json!({"sql": "INSERT INTO docs VALUES (3, 'acme') ON CONFLICT (id) DO UPDATE SET title = 'x'"}),
                ),
                (
                    "/v1/branches/main/tables/docs/data",
                    json!({"rows": [{"id": 40, "org": "other"}]}),
                ),
            ] {
                let (status, answer) = send(&app, &headers, "POST", route, Some(body)).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{route}, {what}: {answer}");
            }
        }
    }
    assert_eq!(
        stored(&db, "SELECT id, org, title FROM docs ORDER BY id"),
        "1:acme:a 2:acme:b 3:other:c"
    );
    // Without a token or with `service_role`, the same function counts every row.
    for headers in [
        vec![("x-heliosdb-authorization", basic("postgres"))],
        vec![("apikey", "the-service-key".to_string())],
    ] {
        let (_, answer) = send(&app, &headers, "POST", "/rest/v1/rpc/count_docs", None).await;
        assert_eq!(answer, json!(3), "{headers:?}");
    }
}

/// Without a token, with a non-catalog operator account, or with `service_role`
/// (JWT or API key, alone or paired with an operator account), every route bypasses RLS.
#[tokio::test]
async fn service_role_and_operator_accounts_bypass_rls_on_every_route() {
    let db = database();
    run(
        &db,
        &["CREATE FUNCTION count_docs() RETURNS BIGINT LANGUAGE sql AS $$ SELECT count(*) FROM docs $$"],
    );
    let app = app(&db);
    let service_key = ("apikey", "the-service-key".to_string());
    let service_jwt = ("authorization", bearer("svc", "service_role"));
    let admin = ("x-heliosdb-authorization", basic("admin"));
    for headers in [
        vec![("x-heliosdb-authorization", basic("postgres"))],
        vec![admin.clone()],
        vec![service_key.clone()],
        vec![service_jwt.clone()],
        vec![service_key, admin.clone()],
        vec![service_jwt, admin],
    ] {
        let (status, rows) = send(&app, &headers, "GET", "/rest/v1/docs", None).await;
        assert_eq!((status, ids(&rows)), (StatusCode::OK, vec![1, 2, 3]), "{headers:?}");
        let (status, answer) = send(&app, &headers, "POST", "/rest/v1/rpc/count_docs", None).await;
        assert_eq!((status, answer), (StatusCode::OK, json!(3)), "{headers:?}");
        let answer = graphql(&app, &headers, "{ docs { id } }").await;
        assert_eq!(ids(&answer), vec![1, 2, 3], "{headers:?}");
        let (status, answer) = send(&app, &headers, "GET", "/v1/branches/main/tables/docs/data", None).await;
        assert_eq!((status, ids(&answer)), (StatusCode::OK, vec![1, 2, 3]), "{headers:?}");
        let sql = json!({"sql": "SELECT id FROM docs ORDER BY id"});
        for route in ["/v1/branches/main/query", "/v1/databases/main/query"] {
            let (status, answer) = send(&app, &headers, "POST", route, Some(sql.clone())).await;
            assert_eq!(
                (status, ids(&answer)),
                (StatusCode::OK, vec![1, 2, 3]),
                "{route}, {headers:?}"
            );
        }
        let pipeline = json!({"requests": [
            {"type": "execute", "stmt": {"sql": "SELECT count(*) FROM docs"}},
            {"type": "close"},
        ]});
        let (status, answer) = send(&app, &headers, "POST", "/v2/pipeline", Some(pipeline)).await;
        assert_eq!(status, StatusCode::OK, "{headers:?}: {answer}");
        assert_eq!(
            answer["results"][0]["response"]["result"]["rows"][0][0]["value"],
            json!("3"),
            "{headers:?}: {answer}"
        );
        let (status, answer) = send(
            &app,
            &headers,
            "POST",
            "/v1/branches/main/execute",
            Some(json!({"sql": "INSERT INTO docs VALUES (90, 'other', 'svc')"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{headers:?}: {answer}");
        let (status, answer) = send(
            &app,
            &headers,
            "POST",
            "/v1/branches/main/execute",
            Some(json!({"sql": "DELETE FROM docs WHERE id = 90"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{headers:?}: {answer}");
        let (status, answer) = send(
            &app,
            &headers,
            "POST",
            "/rest/v1/docs",
            Some(json!({"id": 91, "org": "other"})),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{headers:?}: {answer}");
        let (status, answer) = send(&app, &headers, "DELETE", "/rest/v1/docs?id=eq.91", None).await;
        assert_eq!(status, StatusCode::OK, "{headers:?}: {answer}");
    }
}

/// Tables of the Pinecone and `DynamoDB` APIs can have policies too.
#[tokio::test]
async fn the_policies_hold_on_the_vector_and_item_routes() {
    let db = database();
    let app = app(&db);
    let account = vec![("x-heliosdb-authorization", basic("postgres"))];
    let index = json!({"name": "vecs", "dimension": 2, "metric": "cosine"});
    let (status, created) = send(&app, &account, "POST", "/indexes", Some(index)).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let vectors = json!({"vectors": [{"id": "a", "values": [1.0, 0.0]}, {"id": "b", "values": [0.0, 1.0]}]});
    let (status, answer) = send(&app, &account, "POST", "/indexes/vecs/vectors/upsert", Some(vectors)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let item = |action: &str, body: Json| {
        let request = |headers: &[(&'static str, String)]| {
            let mut headers = headers.to_vec();
            headers.push(("x-amz-target", format!("DynamoDB_20120810.{action}")));
            headers
        };
        (request(&account), body)
    };
    let (headers, body) = item(
        "CreateTable",
        json!({
            "TableName": "items",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        }),
    );
    let (status, answer) = send(&app, &headers, "POST", "/dynamodb", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let (headers, body) = item("PutItem", json!({"TableName": "items", "Item": {"pk": {"S": "one"}}}));
    let (status, answer) = send(&app, &headers, "POST", "/dynamodb", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");

    let sql_table = created["sql_table"].as_str().expect("table");
    let query = json!({"vector": [1.0, 0.0], "topK": 5});
    let scan = json!({"TableName": "items"});
    let behind = both(&bearer("u1", "stranger"))[1].clone();
    let mut scanning = behind.clone();
    scanning.push(("x-amz-target", "DynamoDB_20120810.Scan".to_string()));
    for (protect, matches, items) in [(false, 2, 1), (true, 0, 0)] {
        if protect {
            run(&db, &[&format!("ALTER TABLE {sql_table} ENABLE ROW LEVEL SECURITY")]);
            run(&db, &["ALTER TABLE items ENABLE ROW LEVEL SECURITY"]);
        }
        let (_, answer) = send(&app, &behind, "POST", "/indexes/vecs/query", Some(query.clone())).await;
        assert_eq!(answer["matches"].as_array().map(Vec::len), Some(matches), "{answer}");
        let (_, answer) = send(&app, &scanning, "POST", "/dynamodb", Some(scan.clone())).await;
        assert_eq!(answer["Count"], items, "{answer}");
    }
    let service_key = ("apikey", "the-service-key".to_string());
    let service_jwt = ("authorization", bearer("svc", "service_role"));
    let admin = ("x-heliosdb-authorization", basic("admin"));
    for headers in [vec![service_key], vec![service_jwt.clone()], vec![service_jwt, admin]] {
        let (status, answer) = send(&app, &headers, "POST", "/indexes/vecs/query", Some(query.clone())).await;
        assert_eq!(status, StatusCode::OK, "{headers:?}: {answer}");
        assert_eq!(
            answer["matches"].as_array().map(Vec::len),
            Some(2),
            "{headers:?}: {answer}"
        );
        let mut ddb = headers.clone();
        ddb.push(("x-amz-target", "DynamoDB_20120810.Scan".to_string()));
        let (status, answer) = send(&app, &ddb, "POST", "/dynamodb", Some(scan.clone())).await;
        assert_eq!(status, StatusCode::OK, "{headers:?}: {answer}");
        assert_eq!(answer["Count"], 1, "{headers:?}: {answer}");
    }
}

/// A Hrana stream belongs to the user who opened it, and a client cannot
/// replace what its token says.
#[tokio::test]
async fn a_hrana_stream_is_kept_to_the_user_who_opened_it() {
    let db = database();
    run(
        &db,
        &[
            "CREATE TABLE by_id (id INT PRIMARY KEY, uid TEXT)",
            "INSERT INTO by_id VALUES (1, 'u1'), (2, 'u2')",
            "ALTER TABLE by_id ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY p ON by_id USING (uid = current_setting('request.jwt.claim.sub', true))",
        ],
    );
    let app = app(&db);
    let execute = |sql: &str| json!({"type": "execute", "stmt": {"sql": sql}});
    let first = both(&bearer("u1", "member"))[1].clone();
    let second = both(&bearer("u2", "member"))[1].clone();
    let body = json!({"requests": [
        execute("SET request.jwt.claim.sub = 'u2'"),
        execute("SELECT id FROM by_id"),
    ]});
    let (status, answer) = send(&app, &first, "POST", "/v2/pipeline", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let rows = &answer["results"][1]["response"]["result"]["rows"];
    assert_eq!(rows.as_array().map(Vec::len), Some(1), "{answer}");
    assert_eq!(rows[0][0]["value"], "1", "{answer}");
    let next = json!({"baton": answer["baton"], "requests": [execute("SELECT 1")]});
    let (status, answer) = send(&app, &second, "POST", "/v2/pipeline", Some(next)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{answer}");
}

/// A comparison of branches leaves out the tables whose rows a policy keeps
/// from the user.
#[tokio::test]
async fn a_branch_comparison_leaves_protected_tables_out() {
    let db = database();
    db.create_branch("dev").expect("branch");
    let app = app(&db);
    let account = vec![("x-heliosdb-authorization", basic("postgres"))];
    for table in ["docs", "plain"] {
        let body = json!({"sql": format!("INSERT INTO {table} (id, org) VALUES (50, 'other')")});
        let (status, answer) = send(&app, &account, "POST", "/v1/branches/dev/execute", Some(body)).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
    }
    let behind = both(&bearer("u1", "member"))[1].clone();
    let sql = json!({"sql": "SELECT * FROM hdb_branch_diff('dev', 'main')"});
    for (method, uri, body) in [
        ("GET", "/v1/branches/dev/diff", None),
        ("GET", "/v1/branches/dev/patch", None),
        ("POST", "/v1/branches/main/query", Some(sql)),
    ] {
        for (headers, sees_docs) in [(&account, true), (&behind, false)] {
            let (status, answer) = send(&app, headers, method, uri, body.clone()).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {answer}");
            let text = answer.to_string();
            assert!(text.contains("\"plain\""), "{uri}: {answer}");
            assert_eq!(text.contains("\"docs\""), sees_docs, "{uri}: {answer}");
        }
    }
}

/// A subscriber with a token gets the events of the rows the policies let
/// them read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn realtime_events_are_held_to_the_policies() {
    let db = database();
    let router = app(&db);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let mut sockets = Vec::new();
    for (key, reached) in [
        (signed(json!({"sub": "u1", "role": "member"})), vec![60]),
        (signed(json!({"sub": "u1", "role": "stranger"})), vec![]),
        (signed(json!({"sub": "u1", "role": "boss"})), vec![]),
        ("the-service-key".to_string(), vec![60, 61]),
    ] {
        let url = format!("ws://{addr}/realtime/v1/websocket?apikey={key}");
        let (mut socket, _) = tokio_tungstenite::connect_async(url).await.expect("connect");
        let join = json!({
            "event": "phx_join", "topic": "realtime:public:docs", "ref": "1",
            "payload": {"config": {"postgres_changes": [{"event": "*", "schema": "public", "table": "docs"}]}}
        });
        socket.send(Message::Text(join.to_string())).await.expect("join");
        let reply = tokio::time::timeout(Duration::from_secs(5), socket.next()).await;
        assert!(matches!(reply, Ok(Some(Ok(_)))), "{reply:?}");
        sockets.push((socket, reached));
    }
    run(
        &db,
        &[
            "INSERT INTO docs VALUES (60, 'acme', 'n')",
            "INSERT INTO docs VALUES (61, 'other', 'n')",
        ],
    );
    for (socket, reached) in &mut sockets {
        let mut seen = Vec::new();
        while let Ok(Some(Ok(message))) = tokio::time::timeout(Duration::from_millis(700), socket.next()).await {
            if let Message::Text(text) = message {
                let event: Json = serde_json::from_str(&text).expect("json");
                seen.extend(ids(&event["payload"]["record"]));
            }
        }
        assert_eq!(&seen, reached);
    }
    server.abort();
}

/// Non-superuser catalog JWT alone (`member`) works on Pinecone and `DynamoDB`
/// (even before `_hdb_*` metadata tables exist) without escalating privileges
/// onto ungranted tables, DDL/ownership actions, or other branches.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn member_jwt_alone_works_on_pinecone_and_dynamodb_without_escalation() {
    let db = database();
    let app = app(&db);
    let member_alone = vec![("authorization", bearer("u1", "member"))];
    let member_behind = both(&bearer("u1", "member"))[1].clone();
    let postgres = vec![("x-heliosdb-authorization", basic("postgres"))];

    // Before _hdb_* metadata tables exist on a fresh DB, member JWT alone succeeds.
    let (status, answer) = send(&app, &member_alone, "GET", "/indexes", None).await;
    assert_eq!(status, StatusCode::OK, "fresh GET /indexes: {answer}");
    assert_eq!(answer["indexes"], json!([]));

    let mut ddb_list = member_alone.clone();
    ddb_list.push(("x-amz-target", "DynamoDB_20120810.ListTables".to_string()));
    let (status, answer) = send(&app, &ddb_list, "POST", "/dynamodb", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK, "fresh ListTables: {answer}");
    assert_eq!(answer["TableNames"], json!([]));

    // Superuser creates granted & ungranted Pinecone indexes and DynamoDB tables.
    let (status, vecs_meta) = send(
        &app,
        &postgres,
        "POST",
        "/indexes",
        Some(json!({"name": "vecs", "dimension": 2, "metric": "cosine"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{vecs_meta}");
    let (status, secret_meta) = send(
        &app,
        &postgres,
        "POST",
        "/indexes",
        Some(json!({"name": "secret-vecs", "dimension": 2, "metric": "cosine"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{secret_meta}");
    let (status, answer) = send(
        &app,
        &postgres,
        "POST",
        "/indexes/vecs/vectors/upsert",
        Some(json!({"vectors": [{"id": "a", "values": [1.0, 0.0]}, {"id": "b", "values": [0.0, 1.0]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let (status, answer) = send(
        &app,
        &postgres,
        "POST",
        "/indexes/secret-vecs/vectors/upsert",
        Some(json!({"vectors": [{"id": "s1", "values": [1.0, 0.0]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{answer}");

    let ddb_pg = |action: &str, body: Json| {
        let mut h = postgres.clone();
        h.push(("x-amz-target", format!("DynamoDB_20120810.{action}")));
        (h, body)
    };
    for tbl in ["items", "secret_items"] {
        let (h, b) = ddb_pg(
            "CreateTable",
            json!({
                "TableName": tbl,
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            }),
        );
        let (status, answer) = send(&app, &h, "POST", "/dynamodb", Some(b)).await;
        assert_eq!(status, StatusCode::OK, "{tbl}: {answer}");
    }
    for (tbl, pk) in [("items", "one"), ("items", "two"), ("secret_items", "sec")] {
        let (h, b) = ddb_pg("PutItem", json!({"TableName": tbl, "Item": {"pk": {"S": pk}}}));
        let (status, answer) = send(&app, &h, "POST", "/dynamodb", Some(b)).await;
        assert_eq!(status, StatusCode::OK, "{tbl}/{pk}: {answer}");
    }

    let vecs_sql = vecs_meta["sql_table"].as_str().unwrap();
    run(
        &db,
        &[
            &format!("GRANT ALL ON {vecs_sql}, items TO member"),
            &format!("ALTER TABLE {vecs_sql} ENABLE ROW LEVEL SECURITY"),
            &format!("CREATE POLICY vecs_m ON {vecs_sql} TO member USING (id IN ('a', 'c')) WITH CHECK (id IN ('a', 'c'))"),
            "ALTER TABLE items ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY items_m ON items TO member USING (pk IN ('one', 'three')) WITH CHECK (pk IN ('one', 'three'))",
        ],
    );

    // member JWT alone and Basic postgres + member JWT both see only RLS-allowed rows.
    for headers in [&member_alone, &member_behind] {
        let (status, answer) = send(
            &app,
            headers,
            "POST",
            "/indexes/vecs/query",
            Some(json!({"vector": [1.0, 0.0], "topK": 5})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        let match_ids: Vec<&str> = answer["matches"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|m| m["id"].as_str())
            .collect();
        assert_eq!(match_ids, vec!["a"], "{answer}");

        let mut x_idx = headers.clone();
        x_idx.push(("x-pinecone-index", "vecs".to_string()));
        let (status, answer) = send(
            &app,
            &x_idx,
            "POST",
            "/query",
            Some(json!({"vector": [1.0, 0.0], "topK": 5})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "POST /query: {answer}");
        assert_eq!(answer["matches"].as_array().map(Vec::len), Some(1), "{answer}");

        let (status, answer) = send(&app, headers, "GET", "/indexes/vecs", None).await;
        assert_eq!(status, StatusCode::OK, "GET /indexes/vecs: {answer}");

        let mut scan_h = headers.clone();
        scan_h.push(("x-amz-target", "DynamoDB_20120810.Scan".to_string()));
        let (status, answer) = send(&app, &scan_h, "POST", "/dynamodb", Some(json!({"TableName": "items"}))).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["Count"], 1, "{answer}");
        assert_eq!(answer["Items"][0]["pk"]["S"], "one", "{answer}");

        let mut get_h = headers.clone();
        get_h.push(("x-amz-target", "DynamoDB_20120810.GetItem".to_string()));
        let (status, answer) = send(
            &app,
            &get_h,
            "POST",
            "/dynamodb",
            Some(json!({"TableName": "items", "Key": {"pk": {"S": "two"}}})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert!(answer.get("Item").is_none(), "{answer}");

        let mut put_h = headers.clone();
        put_h.push(("x-amz-target", "DynamoDB_20120810.PutItem".to_string()));
        let (status, answer) = send(
            &app,
            &put_h,
            "POST",
            "/dynamodb",
            Some(json!({"TableName": "items", "Item": {"pk": {"S": "two"}}})),
        )
        .await;
        assert!(!status.is_success(), "WITH CHECK must refuse pk=two: {status} {answer}");
    }

    // Zero privilege escalation for member JWT alone.
    let (status, answer) = send(
        &app,
        &member_alone,
        "POST",
        "/indexes/secret-vecs/query",
        Some(json!({"vector": [1.0, 0.0], "topK": 5})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "ungranted pinecone: {answer}");

    let mut sec_scan = member_alone.clone();
    sec_scan.push(("x-amz-target", "DynamoDB_20120810.Scan".to_string()));
    let (status, answer) = send(
        &app,
        &sec_scan,
        "POST",
        "/dynamodb",
        Some(json!({"TableName": "secret_items"})),
    )
    .await;
    assert!(!status.is_success(), "ungranted dynamodb: {status} {answer}");

    let (status, answer) = send(
        &app,
        &member_alone,
        "POST",
        "/indexes",
        Some(json!({"name": "rogue", "dimension": 2, "metric": "cosine"})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "create_index without CREATE: {answer}");

    let mut create_tbl = member_alone.clone();
    create_tbl.push(("x-amz-target", "DynamoDB_20120810.CreateTable".to_string()));
    let (status, answer) = send(
        &app,
        &create_tbl,
        "POST",
        "/dynamodb",
        Some(json!({
            "TableName": "rogue",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        })),
    )
    .await;
    assert!(!status.is_success(), "CreateTable without CREATE: {status} {answer}");

    let (status, answer) = send(
        &app,
        &member_alone,
        "PATCH",
        "/indexes/vecs",
        Some(json!({"deletion_protection": "enabled"})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "non-owner PATCH index: {answer}");

    let (status, answer) = send(&app, &member_alone, "DELETE", "/indexes/vecs", None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "non-owner DELETE index: {answer}");

    for (action, body) in [
        ("DeleteTable", json!({"TableName": "items"})),
        (
            "UpdateTimeToLive",
            json!({"TableName": "items", "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "ttl"}}),
        ),
    ] {
        let mut h = member_alone.clone();
        h.push(("x-amz-target", format!("DynamoDB_20120810.{action}")));
        let (status, answer) = send(&app, &h, "POST", "/dynamodb", Some(body)).await;
        assert!(!status.is_success(), "non-owner {action}: {status} {answer}");
    }

    // Metadata and tables remain intact after refused non-owner mutations.
    let (status, desc) = send(&app, &member_alone, "GET", "/indexes/vecs", None).await;
    assert_eq!(status, StatusCode::OK, "{desc}");
    assert_eq!(desc["deletion_protection"], "disabled");

    let (status, idx_list) = send(&app, &member_alone, "GET", "/indexes", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        !idx_list["indexes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["name"].as_str() == Some("rogue")),
        "{idx_list}"
    );

    let (status, tbl_list) = send(&app, &ddb_list, "POST", "/dynamodb", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        !tbl_list["TableNames"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some("rogue")),
        "{tbl_list}"
    );

    let mut ttl_desc = member_alone.clone();
    ttl_desc.push(("x-amz-target", "DynamoDB_20120810.DescribeTimeToLive".to_string()));
    let (status, ttl_ans) = send(
        &app,
        &ttl_desc,
        "POST",
        "/dynamodb",
        Some(json!({"TableName": "items"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ttl_ans}");
    assert_eq!(ttl_ans["TimeToLiveDescription"]["TimeToLiveStatus"], "DISABLED");

    // X-Helios-Branch isolation for member JWT alone.
    db.create_branch("feat").expect("branch feat");
    let mut pg_feat = postgres.clone();
    pg_feat.push(("x-helios-branch", "feat".to_string()));
    let (status, answer) = send(
        &app,
        &pg_feat,
        "POST",
        "/indexes/vecs/vectors/upsert",
        Some(json!({"vectors": [{"id": "c", "values": [1.0, 0.0]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let mut pg_ddb_feat = pg_feat.clone();
    pg_ddb_feat.push(("x-amz-target", "DynamoDB_20120810.PutItem".to_string()));
    let (status, answer) = send(
        &app,
        &pg_ddb_feat,
        "POST",
        "/dynamodb",
        Some(json!({"TableName": "items", "Item": {"pk": {"S": "three"}}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{answer}");

    let mut m_feat = member_alone.clone();
    m_feat.push(("x-helios-branch", "feat".to_string()));
    let (status, feat_q) = send(
        &app,
        &m_feat,
        "POST",
        "/indexes/vecs/query",
        Some(json!({"vector": [1.0, 0.0], "topK": 5})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{feat_q}");
    assert_eq!(feat_q["matches"].as_array().map(Vec::len), Some(2), "{feat_q}");

    let (status, main_q) = send(
        &app,
        &member_alone,
        "POST",
        "/indexes/vecs/query",
        Some(json!({"vector": [1.0, 0.0], "topK": 5})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{main_q}");
    assert_eq!(main_q["matches"].as_array().map(Vec::len), Some(1), "{main_q}");

    let mut m_ddb_feat = m_feat.clone();
    m_ddb_feat.push(("x-amz-target", "DynamoDB_20120810.Scan".to_string()));
    let (status, feat_scan) = send(
        &app,
        &m_ddb_feat,
        "POST",
        "/dynamodb",
        Some(json!({"TableName": "items"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{feat_scan}");
    assert_eq!(feat_scan["Count"], 2, "{feat_scan}");

    let mut m_ddb_main = member_alone.clone();
    m_ddb_main.push(("x-amz-target", "DynamoDB_20120810.Scan".to_string()));
    let (status, main_scan) = send(
        &app,
        &m_ddb_main,
        "POST",
        "/dynamodb",
        Some(json!({"TableName": "items"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{main_scan}");
    assert_eq!(main_scan["Count"], 1, "{main_scan}");
}

/// With `CREATE ROLE authenticated;` and `enforce_token_roles = true`,
/// `/realtime/v1/websocket` enforces `GRANT SELECT` and RLS policies on events
/// both for JWT alone and for `Basic postgres` + JWT.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn realtime_events_enforce_token_roles_with_catalog_role() {
    let db = database();
    run(
        &db,
        &[
            "CREATE ROLE authenticated",
            "CREATE POLICY docs_auth ON docs FOR SELECT TO authenticated USING (org = 'acme')",
        ],
    );
    let config = ApiConfig {
        jwt_secret: KEY.to_string(),
        jwt_secret_is_ephemeral: false,
        anon_key: Some("the-anon-key".to_string()),
        service_role_key: Some("the-service-key".to_string()),
        enforce_token_roles: true,
        ..ApiConfig::default()
    };
    let (server, _) = ApiServer::from_config("127.0.0.1:0".parse().unwrap(), Arc::clone(&db), &config);
    let router = attach_http_auth(server.into_router(), Arc::new(HttpAuthPolicy::disabled()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move { axum::serve(listener, router).await });

    let jwt = signed(json!({"sub": "u-auth", "role": "authenticated"}));
    let connect_ws = |with_basic: bool| {
        let jwt = jwt.clone();
        async move {
            let url = format!("ws://{addr}/realtime/v1/websocket?apikey={jwt}");
            let mut req =
                tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(url).expect("ws req");
            if with_basic {
                req.headers_mut()
                    .insert("x-heliosdb-authorization", basic("postgres").parse().unwrap());
            }
            let (mut socket, _) = tokio_tungstenite::connect_async(req).await.expect("connect");
            let join = json!({
                "event": "phx_join", "topic": "realtime:public:docs", "ref": "1",
                "payload": {"config": {"postgres_changes": [{"event": "*", "schema": "public", "table": "docs"}]}}
            });
            socket.send(Message::Text(join.to_string())).await.expect("join");
            let reply = tokio::time::timeout(Duration::from_secs(5), socket.next()).await;
            assert!(matches!(reply, Ok(Some(Ok(_)))), "{reply:?}");
            socket
        }
    };

    // Before GRANT SELECT ON docs TO authenticated -> 0 events for both alone and Basic postgres + JWT.
    let mut ws_alone_before = connect_ws(false).await;
    let mut ws_behind_before = connect_ws(true).await;
    run(
        &db,
        &[
            "INSERT INTO docs VALUES (70, 'acme', 'n')",
            "INSERT INTO docs VALUES (71, 'other', 'n')",
        ],
    );
    for socket in [&mut ws_alone_before, &mut ws_behind_before] {
        let mut seen = Vec::new();
        while let Ok(Some(Ok(Message::Text(text)))) =
            tokio::time::timeout(Duration::from_millis(500), socket.next()).await
        {
            let event: Json = serde_json::from_str(&text).expect("json");
            seen.extend(ids(&event["payload"]["record"]));
        }
        assert!(seen.is_empty(), "without GRANT SELECT expected [], got {seen:?}");
    }

    // After GRANT SELECT ON docs TO authenticated -> only org='acme' event delivered.
    run(&db, &["GRANT SELECT ON docs TO authenticated"]);
    let mut ws_alone_after = connect_ws(false).await;
    let mut ws_behind_after = connect_ws(true).await;
    run(
        &db,
        &[
            "INSERT INTO docs VALUES (72, 'acme', 'n')",
            "INSERT INTO docs VALUES (73, 'other', 'n')",
        ],
    );
    for socket in [&mut ws_alone_after, &mut ws_behind_after] {
        let mut seen = Vec::new();
        while let Ok(Some(Ok(Message::Text(text)))) =
            tokio::time::timeout(Duration::from_millis(700), socket.next()).await
        {
            let event: Json = serde_json::from_str(&text).expect("json");
            seen.extend(ids(&event["payload"]["record"]));
        }
        assert_eq!(seen, vec![72]);
    }
    server.abort();
}
