#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
//! End-to-end HTTP tests for GraphQL `/graphql/v1` (`N-P07`).

use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use heliosdb_nano::{api::ApiServer, config::ApiConfig, EmbeddedDatabase};
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;
use tower::ServiceExt;

fn test_router(db: Arc<EmbeddedDatabase>) -> axum::Router {
    let addr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = ApiConfig::default();
    cfg.jwt_secret = "test-gql-secret-key-at-least-32-bytes!!!!".to_string();
    let (server, _) = ApiServer::from_config(addr, Arc::clone(&db), &cfg);
    heliosdb_nano::privileges::request::attach_role_gate(server.into_router(), db)
}

async fn gql_post(
    app: &axum::Router,
    headers: &[(&str, &str)],
    body: JsonValue,
) -> (StatusCode, JsonValue) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/graphql/v1")
        .header("content-type", "application/json");
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = builder.body(Body::from(serde_json::to_vec(&body).unwrap())).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024).await.unwrap();
    let parsed: JsonValue = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (status, parsed)
}

#[tokio::test]
async fn graphql_introspection_relations_pagination_mutations_vector_bm25_and_501() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE authors (id INT PRIMARY KEY, name TEXT NOT NULL)").unwrap();
    db.execute(
        "CREATE TABLE posts (\
            id INT PRIMARY KEY, \
            author_id INT REFERENCES authors(id), \
            title TEXT NOT NULL, \
            body TEXT, \
            embedding VECTOR(3)\
        )",
    )
    .unwrap();
    db.execute("INSERT INTO authors VALUES (1, 'Ada'), (2, 'Grace')").unwrap();
    db.execute(
        "INSERT INTO posts VALUES \
            (1, 1, 'Analytical Engine', 'early computing math notes', '[1.0, 0.0, 0.0]'), \
            (2, 1, 'Algorithm Notes', 'bernoulli numbers program', '[0.9, 0.1, 0.0]'), \
            (3, 2, 'COBOL Compiler', 'compiler linker natural language', '[0.0, 1.0, 0.0]')",
    )
    .unwrap();
    // Create an internal table that must be hidden from GraphQL introspection
    db.execute("CREATE TABLE _hdb_internal_secret (id INT PRIMARY KEY)").unwrap();

    let app = test_router(Arc::clone(&db));

    // 1. Fail-closed 501 on subscription
    let (st, sub_err) = gql_post(&app, &[], json!({ "query": "subscription { posts { id } }" })).await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED, "{sub_err}");

    // 2. __schema + __type introspection (internal tables hidden!)
    let (st, intro) = gql_post(
        &app,
        &[],
        json!({
            "query": "{ __schema { queryType { name } types { name } } __type(name: \"posts\") { name fields { name } } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{intro}");
    assert!(intro.get("errors").is_none(), "{intro}");
    let type_names: Vec<&str> = intro["data"]["__schema"]["types"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(type_names.contains(&"authors"));
    assert!(type_names.contains(&"posts"));
    assert!(!type_names.contains(&"_hdb_internal_secret"));
    assert!(!type_names.contains(&"_auth_users"));

    // 3. GET read-only query works; GET mutation rejected
    let get_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/graphql/v1?query=%7B%20authors(order_by:%20%7B%20id:%20asc%20%7D)%20%7B%20id%20name%20%7D%20%7D")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    let get_mut = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/graphql/v1?query=mutation%20%7B%20insert_authors_one(object:%20%7Bid:%209%20name:%20%22X%22%7D)%20%7B%20id%20%7D%20%7D")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_mut.status(), StatusCode::METHOD_NOT_ALLOWED);

    // 4. Nested FK relations + aliases + fragments + @include/@skip + variables + defaults
    let (st, q_rel) = gql_post(
        &app,
        &[],
        json!({
            "query": "
                fragment AuthorCore on authors { id name }
                query GetAuthors($withPosts: Boolean = true, $skipExtra: Boolean = true) {
                    writers: authors(order_by: { id: asc }) {
                        ...AuthorCore
                        posts(order_by: { id: asc }) @include(if: $withPosts) {
                            id
                            title
                            author { name }
                        }
                        extra: name @skip(if: $skipExtra)
                    }
                    one: posts_by_pk(id: 3) { title author { name } }
                    stats: posts_aggregate(where: { author_id: { _eq: 1 } }) { aggregate { count } }
                }
            "
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q_rel}");
    assert!(q_rel.get("errors").is_none(), "{q_rel}");
    let writers = q_rel["data"]["writers"].as_array().unwrap();
    assert_eq!(writers.len(), 2);
    assert_eq!(writers[0]["posts"].as_array().unwrap().len(), 2);
    assert_eq!(writers[0]["posts"][0]["author"]["name"], "Ada");
    assert!(writers[0].get("extra").is_none());
    assert_eq!(q_rel["data"]["one"]["author"]["name"], "Grace");
    assert_eq!(q_rel["data"]["stats"]["aggregate"]["count"], 2);

    // 5. Keyset cursor `after` pagination + where operators
    let cursor = BASE64.encode("1");
    let (st, q_cur) = gql_post(
        &app,
        &[],
        json!({
            "query": format!("{{ posts(after: \"{cursor}\", limit: 2, where: {{ title: {{ _ilike: \"%\" }} }}) {{ id title }} }}")
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q_cur}");
    assert!(q_cur.get("errors").is_none(), "{q_cur}");
    let p_rows = q_cur["data"]["posts"].as_array().unwrap();
    assert_eq!(p_rows.len(), 2);
    assert_eq!(p_rows[0]["id"], 2);
    assert_eq!(p_rows[1]["id"], 3);

    // 6. Native vector kNN `near` & BM25 `search`
    let (st, q_vec) = gql_post(
        &app,
        &[],
        json!({
            "query": "{ posts(near: { column: \"embedding\", vector: [0.0, 1.0, 0.0], metric: \"cosine\" }, limit: 1) { id title } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q_vec}");
    assert!(q_vec.get("errors").is_none(), "{q_vec}");
    assert_eq!(q_vec["data"]["posts"][0]["id"], 3);

    let (st, q_bm25) = gql_post(
        &app,
        &[],
        json!({
            "query": "{ posts(search: { column: \"body\", query: \"compiler linker\" }, limit: 1) { id } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q_bm25}");
    assert!(q_bm25.get("errors").is_none(), "{q_bm25}");
    assert_eq!(q_bm25["data"]["posts"][0]["id"], 3);

    // 7. All 6 mutation forms
    let (st, m1) = gql_post(
        &app,
        &[],
        json!({
            "query": "mutation { insert_authors(objects: [{ id: 10, name: \"Linus\" }, { id: 11, name: \"Ken\" }]) { affected_rows returning { id } } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{m1}");
    assert_eq!(m1["data"]["insert_authors"]["affected_rows"], 2);

    let (st, m2) = gql_post(
        &app,
        &[],
        json!({
            "query": "mutation { insert_authors_one(object: { id: 12, name: \"Dennis\" }) { id name } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{m2}");
    assert_eq!(m2["data"]["insert_authors_one"]["name"], "Dennis");

    let (st, m3) = gql_post(
        &app,
        &[],
        json!({
            "query": "mutation { update_authors(where: { id: { _in: [10, 11] } }, _set: { name: \"Updated\" }) { affected_rows } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{m3}");
    assert_eq!(m3["data"]["update_authors"]["affected_rows"], 2);

    let (st, m4) = gql_post(
        &app,
        &[],
        json!({
            "query": "mutation { update_authors_by_pk(pk_columns: { id: 12 }, _set: { name: \"DMR\" }) { name } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{m4}");
    assert_eq!(m4["data"]["update_authors_by_pk"]["name"], "DMR");

    let (st, m5) = gql_post(
        &app,
        &[],
        json!({
            "query": "mutation { delete_authors_by_pk(id: 12) { id } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{m5}");
    assert_eq!(m5["data"]["delete_authors_by_pk"]["id"], 12);

    let (st, m6) = gql_post(
        &app,
        &[],
        json!({
            "query": "mutation { delete_authors(where: { id: { _gte: 10 } }) { affected_rows } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{m6}");
    assert_eq!(m6["data"]["delete_authors"]["affected_rows"], 2);
}

#[tokio::test]
async fn graphql_rls_and_branch_isolation() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE ROLE alice LOGIN").unwrap();
    db.execute("CREATE TABLE secrets (id INT PRIMARY KEY, owner TEXT, val TEXT)").unwrap();
    db.execute("INSERT INTO secrets VALUES (1, 'alice', 'a_secret'), (2, 'bob', 'b_secret')")
        .unwrap();
    db.execute("ALTER TABLE secrets ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("ALTER TABLE secrets FORCE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY own_sec ON secrets FOR SELECT USING (owner = current_user)")
        .unwrap();
    db.execute("CREATE POLICY ins_sec ON secrets FOR INSERT WITH CHECK (true)")
        .unwrap();
    db.execute("GRANT SELECT ON secrets TO alice").unwrap();

    db.create_branch("pr-42").unwrap();
    let app = test_router(Arc::clone(&db));

    // Catalog-role RLS enforcement
    let (st, r_alice) = heliosdb_nano::privileges::request::scope(
        Some("alice"),
        gql_post(&app, &[], json!({ "query": "{ secrets { id val } }" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{r_alice}");
    assert!(r_alice.get("errors").is_none(), "{r_alice}");
    let srows = r_alice["data"]["secrets"].as_array().unwrap();
    assert_eq!(srows.len(), 1);
    assert_eq!(srows[0]["val"], "a_secret");

    // Branch isolation via X-Helios-Branch header (owner matches unauthenticated current_user for RETURNING *)
    let (st, br_ins) = gql_post(
        &app,
        &[("x-helios-branch", "pr-42")],
        json!({
            "query": "mutation { insert_secrets_one(object: { id: 99, owner: \"heliosdb\", val: \"branch_only\" }) { id } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{br_ins}");
    assert!(br_ins.get("errors").is_none(), "{br_ins}");

    let (_, main_agg) = gql_post(&app, &[], json!({ "query": "{ secrets_aggregate { aggregate { count } } }" })).await;
    let (_, br_agg) = gql_post(
        &app,
        &[("x-helios-branch", "pr-42")],
        json!({ "query": "{ secrets_aggregate { aggregate { count } } }" }),
    )
    .await;
    // Under FORCE ROW LEVEL SECURITY, unauthenticated `heliosdb` sees only rows owned by `heliosdb`:
    // 0 on main, 1 on branch pr-42.
    assert_eq!(main_agg["data"]["secrets_aggregate"]["aggregate"]["count"], 0);
    assert_eq!(br_agg["data"]["secrets_aggregate"]["aggregate"]["count"], 1);
}

#[tokio::test]
async fn graphql_baas_jwt_owner_rls_and_service_role_bypass() {
    let secret = "test-gql-secret-key-at-least-32-bytes!!!!";
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE notes (id INT PRIMARY KEY, owner_id TEXT NOT NULL, title TEXT NOT NULL)")
        .unwrap();
    let app = test_router(Arc::clone(&db));

    // Sign up two BaaS users via /auth/v1/signup
    let signup = |email: &str| {
        let app_c = app.clone();
        let email_s = email.to_string();
        async move {
            let req = Request::builder()
                .method(Method::POST)
                .uri("/auth/v1/signup")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "email": email_s, "password": "StrongPassword123!" })).unwrap(),
                ))
                .unwrap();
            let resp = app_c.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(resp.into_body(), 65536).await.unwrap();
            let body: JsonValue = serde_json::from_slice(&bytes).unwrap();
            let token = body["access_token"].as_str().unwrap().to_string();
            let uid = body["user"]["id"].as_str().unwrap().to_string();
            (token, uid)
        }
    };
    let (tok_a, uid_a) = signup("alice@example.com").await;
    let (tok_b, uid_b) = signup("bob@example.com").await;

    // Seed rows via service_role JWT or directly
    db.execute(&format!(
        "INSERT INTO notes VALUES (1, '{uid_a}', 'Alice Note'), (2, '{uid_b}', 'Bob Note')"
    ))
    .unwrap();

    // Alice sees only her own note
    let auth_a = format!("Bearer {tok_a}");
    let (st, ra) = gql_post(&app, &[("authorization", &auth_a)], json!({ "query": "{ notes { id title } }" })).await;
    assert_eq!(st, StatusCode::OK, "{ra}");
    assert!(ra.get("errors").is_none(), "{ra}");
    assert_eq!(ra["data"]["notes"].as_array().unwrap().len(), 1);
    assert_eq!(ra["data"]["notes"][0]["title"], "Alice Note");

    // Alice inserts without specifying owner_id -> auto-stamped to uid_a
    let (st, ins_a) = gql_post(
        &app,
        &[("authorization", &auth_a)],
        json!({ "query": "mutation { insert_notes_one(object: { id: 3, title: \"Alice Two\" }) { id owner_id } }" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ins_a}");
    assert_eq!(ins_a["data"]["insert_notes_one"]["owner_id"], uid_a);

    // Bob sees only his 1 note
    let auth_b = format!("Bearer {tok_b}");
    let (st, rb) = gql_post(&app, &[("authorization", &auth_b)], json!({ "query": "{ notes { id title } }" })).await;
    assert_eq!(st, StatusCode::OK, "{rb}");
    assert_eq!(rb["data"]["notes"].as_array().unwrap().len(), 1);
    assert_eq!(rb["data"]["notes"][0]["title"], "Bob Note");

    // service_role apikey bypasses BaaS RLS and sees all 3 rows
    let now = chrono::Utc::now().timestamp() as u64;
    let sr_claims = heliosdb_nano::api::auth_bridge::Claims {
        sub: "service-role".to_string(),
        email: "service@heliosdb.local".to_string(),
        role: "service_role".to_string(),
        aud: "heliosdb".to_string(),
        exp: now + 3600,
        iat: now,
        jti: uuid::Uuid::new_v4().to_string(),
    };
    let sr_key = jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &sr_claims,
        &jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()),
    )
    .unwrap();
    let (st, rs) = gql_post(
        &app,
        &[("apikey", &sr_key)],
        json!({ "query": "{ notes(order_by: { id: asc }) { id title } }" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{rs}");
    assert!(rs.get("errors").is_none(), "{rs}");
    assert_eq!(rs["data"]["notes"].as_array().unwrap().len(), 3);
}

fn authors_router() -> axum::Router {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE authors (id INT PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO authors VALUES (1, 'Ada')").unwrap();
    test_router(db)
}

/// A document that nests without end is refused, and the requests after it are
/// answered.
#[tokio::test]
async fn graphql_documents_nested_too_deep_are_refused() {
    let app = authors_router();
    let deep = 100_000;
    for query in [
        format!("{}{}", "{ a ".repeat(deep), "}".repeat(deep)),
        format!(
            "{{ authors {}id{} }}",
            "{ ... on authors ".repeat(deep),
            "}".repeat(deep)
        ),
        format!(
            "{{ authors(where: {}1{}) {{ id }} }}",
            "[".repeat(deep),
            "]".repeat(deep)
        ),
        format!(
            "{{ authors(where: {}1{}) {{ id }} }}",
            "{ a: ".repeat(deep),
            "}".repeat(deep)
        ),
        format!(
            "query q($a: {}Int{}) {{ authors {{ id }} }}",
            "[".repeat(deep),
            "]".repeat(deep)
        ),
    ] {
        let start: String = query.chars().take(60).collect();
        let (st, refused) = gql_post(&app, &[], json!({ "query": query })).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{start}: {refused}");
        assert!(
            refused["errors"].to_string().contains("nested too deeply"),
            "{start}: {refused}"
        );
    }

    // Each fragment spreads the next one, ten thousand times.
    let mut query = "{ authors { ...f0 } }".to_string();
    for step in 0..10_000 {
        query.push_str(&format!(" fragment f{step} on authors {{ ...f{} }}", step + 1));
    }
    let (_, refused) = gql_post(&app, &[], json!({ "query": query })).await;
    assert!(refused["errors"].to_string().contains("nested too deeply"), "{refused}");

    let query =
        "{ authors { ...f } } fragment f on authors { id ... on authors { ...g } } fragment g on authors { name }";
    let (st, answer) = gql_post(&app, &[], json!({ "query": query })).await;
    assert_eq!(st, StatusCode::OK, "{answer}");
    assert_eq!(answer["data"]["authors"], json!([{ "id": 1, "name": "Ada" }]));
}

/// The specification does not allow a fragment that contains itself, or a variable
/// in the default of another. Both have always been answered where the data or the
/// document ends them, and still are.
#[tokio::test]
async fn graphql_documents_the_specification_refuses_are_answered_as_before() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE staff (id INT PRIMARY KEY, manager_id INT REFERENCES staff(id))")
        .unwrap();
    db.execute("INSERT INTO staff VALUES (1, NULL)").unwrap();
    db.execute("INSERT INTO staff VALUES (2, 1)").unwrap();
    db.execute("INSERT INTO staff VALUES (3, 2)").unwrap();
    let app = test_router(db);
    let chain = json!({ "id": 3, "manager": { "id": 2, "manager": { "id": 1, "manager": null } } });
    for query in [
        // Ended by the row that has no manager.
        "{ staff_by_pk(id: 3) { ...f } } fragment f on staff { id manager { ...f } }",
        // Spread within itself in the same selection set: that adds nothing.
        "{ staff_by_pk(id: 3) { ...f } } fragment f on staff { id manager { ...f } ...f }",
        // Never spread.
        "{ staff_by_pk(id: 3) { id manager { id manager { id manager { id } } } } } fragment g on staff { ...g }",
        "query q($a: Int = 3, $b: Int = $a) { staff_by_pk(id: $b) { ...f } } fragment f on staff { id manager { ...f } }",
    ] {
        let (st, answer) = gql_post(&app, &[], json!({ "query": query })).await;
        assert_eq!(st, StatusCode::OK, "{query}: {answer}");
        assert!(answer.get("errors").is_none(), "{query}: {answer}");
        assert_eq!(answer["data"]["staff_by_pk"], chain, "{query}");
    }
    let query = "query q($a: Int = 2, $w: Filter = { _or: [{ id: { _eq: $a } }, { id: { _eq: 3 } }] }) \
                 { staff(where: $w, order_by: { id: asc }) { id } }";
    let (st, answer) = gql_post(&app, &[], json!({ "query": query })).await;
    assert_eq!(st, StatusCode::OK, "{answer}");
    assert_eq!(answer["data"]["staff"], json!([{ "id": 2 }, { "id": 3 }]), "{answer}");
}

/// Data that goes round in a circle does not end a fragment that contains itself,
/// and defaults that repeat the one before them double with each variable.
#[test]
fn graphql_answers_without_end_are_refused() {
    let thread = std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
                db.execute("CREATE TABLE staff (id INT PRIMARY KEY, manager_id INT REFERENCES staff(id))")
                    .unwrap();
                db.execute("INSERT INTO staff VALUES (1, NULL)").unwrap();
                db.execute("INSERT INTO staff VALUES (2, 1)").unwrap();
                db.execute("UPDATE staff SET manager_id = 2 WHERE id = 1").unwrap();
                let app = test_router(db);
                for query in [
                    "{ staff_by_pk(id: 1) { ...f } } fragment f on staff { id manager { ...f } }",
                    "{ staff { ...f } } fragment f on staff { id staff { ...f } manager { ...f } }",
                ] {
                    let (_, refused) = gql_post(&app, &[], json!({ "query": query })).await;
                    assert!(refused["errors"][0]["message"].is_string(), "{query}: {refused}");
                }

                let mut variables = "$v0: T = [1, 1]".to_string();
                for step in 1..60 {
                    let before = step - 1;
                    variables.push_str(&format!(", $v{step}: T = [$v{before}, $v{before}]"));
                }
                let query = format!("query q({variables}) {{ staff(limit: 1) {{ id }} }}");
                let (st, refused) = gql_post(&app, &[], json!({ "query": query })).await;
                assert_eq!(st, StatusCode::BAD_REQUEST, "{refused}");
                assert!(refused["errors"].to_string().contains("too large"), "{refused}");

                let query = "{ staff_by_pk(id: 1) { id } }";
                let (st, answer) = gql_post(&app, &[], json!({ "query": query })).await;
                assert_eq!(st, StatusCode::OK, "{answer}");
                assert_eq!(answer["data"]["staff_by_pk"], json!({ "id": 1 }));
            });
        })
        .unwrap();
    thread.join().unwrap();
}

/// A fragment counts once in a selection set (GraphQL, 6.3.2). Fragments that
/// spread the next one twice used to double the work with each of them.
#[test]
fn graphql_fragments_that_spread_each_other_twice_are_read_once() {
    let (done, answer) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let response = runtime.block_on(async {
            let app = authors_router();
            let mut query = "{ authors { ...f0 } } fragment f40 on authors { id name }".to_string();
            for step in 0..40 {
                let next = step + 1;
                query.push_str(&format!(" fragment f{step} on authors {{ ...f{next} ...f{next} }}"));
            }
            gql_post(&app, &[], json!({ "query": query })).await
        });
        let _ = done.send(response);
    });
    let (st, answer) = answer
        .recv_timeout(std::time::Duration::from_secs(60))
        .expect("an answer in a minute");
    assert_eq!(st, StatusCode::OK, "{answer}");
    assert_eq!(answer["data"]["authors"], json!([{ "id": 1, "name": "Ada" }]));
}

#[tokio::test]
async fn graphql_d1_recursion_and_fragment_cycle_bounds_and_valid_recursive_fk() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE staff (id INT PRIMARY KEY, name TEXT NOT NULL, manager_id INT REFERENCES staff(id))")
        .unwrap();
    db.execute("INSERT INTO staff VALUES (1, 'CEO', NULL), (2, 'VP', 1), (3, 'Eng', 2)")
        .unwrap();
    let app = test_router(Arc::clone(&db));

    // 1. Valid self-referential FK fragment terminates cleanly when data hits NULL
    let (st, ok_rec) = gql_post(
        &app,
        &[],
        json!({
            "query": "
                fragment StaffChain on staff { id name manager { ...StaffChain } }
                { staff_by_pk(id: 3) { ...StaffChain } }
            "
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ok_rec}");
    assert!(ok_rec.get("errors").is_none(), "{ok_rec}");
    assert_eq!(ok_rec["data"]["staff_by_pk"]["manager"]["manager"]["name"], "CEO");

    // 2. Direct & mutual fragment cycles in the same selection set terminate without stack overflow
    let (st, cyc1) = gql_post(
        &app,
        &[],
        json!({
            "query": "
                fragment F on staff { id ...F }
                { staff_by_pk(id: 1) { ...F } }
            "
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{cyc1}");
    assert_eq!(cyc1["data"]["staff_by_pk"]["id"], 1);

    let (st, cyc2) = gql_post(
        &app,
        &[],
        json!({
            "query": "
                fragment A on staff { id ...B }
                fragment B on staff { name ...A }
                { staff_by_pk(id: 1) { ...A } }
            "
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{cyc2}");
    assert_eq!(cyc2["data"]["staff_by_pk"]["name"], "CEO");

    // 3. Deeply nested selection set, list input, type ref, and where _and -> rejected cleanly (400 / error)
    let deep_sel = format!("{}staff {{ id }}{}", "{ ".repeat(300), " }".repeat(300));
    let (st, r_deep) = gql_post(&app, &[], json!({ "query": deep_sel })).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{r_deep}");

    let deep_type = format!("query($x: {}Int{}) {{ staff {{ id }} }}", "[".repeat(300), "]".repeat(300));
    let (st, r_type) = gql_post(&app, &[], json!({ "query": deep_type })).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{r_type}");

    let mut deep_where = json!({ "id": { "_eq": 1 } });
    for _ in 0..300 {
        deep_where = json!({ "_and": [deep_where] });
    }
    let (st, r_where) = gql_post(
        &app,
        &[],
        json!({
            "query": "query($w: staff_bool_exp) { staff(where: $w) { id } }",
            "variables": { "w": deep_where }
        }),
    )
    .await;
    assert!(
        st == StatusCode::BAD_REQUEST
            || (st == StatusCode::OK && r_where["errors"].as_array().is_some_and(|e| !e.is_empty())),
        "deep where variable must be rejected cleanly: {st} {r_where}"
    );

    // 4. Exponential variable default amplification -> 400
    let (st, r_amp) = gql_post(
        &app,
        &[],
        json!({
            "query": "
                query(
                    $a: JSON = 1,
                    $b: JSON = [$a,$a,$a,$a,$a,$a,$a,$a,$a,$a],
                    $c: JSON = [$b,$b,$b,$b,$b,$b,$b,$b,$b,$b],
                    $d: JSON = [$c,$c,$c,$c,$c,$c,$c,$c,$c,$c],
                    $e: JSON = [$d,$d,$d,$d,$d,$d,$d,$d,$d,$d],
                    $f: JSON = [$e,$e,$e,$e,$e,$e,$e,$e,$e,$e],
                    $g: JSON = [$f,$f,$f,$f,$f,$f,$f,$f,$f,$f]
                ) { staff { id } }
            "
        }),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{r_amp}");
}

#[tokio::test]
async fn graphql_d4_int_bounds_and_multi_row_insert_atomicity() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, small SMALLINT NOT NULL, big BIGINT NOT NULL, qty INT NOT NULL CHECK (qty > 0))")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 10, 100, 5)").unwrap();
    let app = test_router(Arc::clone(&db));

    // 1. Out-of-range Int4 (4294967297 == 1 mod 2^32) must NOT wrap around to affect row id = 1!
    for q in [
        json!({ "query": "mutation { delete_items_by_pk(id: 4294967297) { id } }" }),
        json!({ "query": "mutation { update_items_by_pk(pk_columns: { id: 4294967297 }, _set: { qty: 99 }) { id } }" }),
        json!({ "query": "{ items_by_pk(id: 4294967297) { id } }" }),
        json!({ "query": "{ items(where: { id: { _eq: 4294967297 } }) { id } }" }),
        json!({ "query": "mutation { insert_items_one(object: { id: 2, small: 65537, big: 1, qty: 1 }) { id } }" }),
        json!({
            "query": "mutation($b: Int) { insert_items_one(object: { id: 2, small: 1, big: $b, qty: 1 }) { id } }",
            "variables": { "b": 9_223_372_036_854_775_808_u64 }
        }),
        json!({
            "query": "mutation($q: Int) { insert_items_one(object: { id: 2, small: 1, big: 1, qty: $q }) { id } }",
            "variables": { "q": 1.5 }
        }),
    ] {
        let (st, resp) = gql_post(&app, &[], q).await;
        assert_eq!(st, StatusCode::OK, "{resp}");
        assert!(
            resp["errors"].as_array().is_some_and(|e| !e.is_empty()),
            "expected GraphQL error for out-of-range Int, got {resp}"
        );
    }

    // Negative limit must be rejected rather than ignored
    let (st, lim_err) = gql_post(&app, &[], json!({ "query": "{ items(limit: -1) { id } }" })).await;
    assert_eq!(st, StatusCode::OK, "{lim_err}");
    assert!(lim_err["errors"].as_array().is_some_and(|e| !e.is_empty()), "{lim_err}");

    // Row 1 must remain untouched
    let rows = db.query("SELECT id, qty FROM items", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values[1], heliosdb_nano::Value::Int4(5));

    // 2. Multi-row insert atomicity: row 0 valid, row 1 fails PK/CHECK -> row 0 rolled back!
    let (st, bad_batch) = gql_post(
        &app,
        &[],
        json!({
            "query": "mutation { insert_items(objects: [{ id: 100, small: 1, big: 2, qty: 3 }, { id: 1, small: 1, big: 2, qty: 3 }]) { affected_rows } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{bad_batch}");
    assert!(bad_batch["errors"].as_array().is_some_and(|e| !e.is_empty()), "{bad_batch}");

    let (st, bad_check) = gql_post(
        &app,
        &[],
        json!({
            "query": "mutation { insert_items(objects: [{ id: 101, small: 1, big: 2, qty: 3 }, { id: 102, small: 1, big: 2, qty: -5 }]) { affected_rows } }"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{bad_check}");
    assert!(bad_check["errors"].as_array().is_some_and(|e| !e.is_empty()), "{bad_check}");

    let rows_after = db.query("SELECT id FROM items ORDER BY id", &[]).unwrap();
    assert_eq!(rows_after.len(), 1, "partial multi-row insert leaked: {rows_after:?}");
}
