#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Feature truth, REST: no route may be mounted that only pretends.
//!
//! The routes are read from the source of `src/api/routes/*.rs`, so a new route is in
//! this test the moment it is mounted. Each one is asked once, and its handler is read.
//! A route is a stub when
//!
//! - it answers 501, or its answer says "not implemented" (asked), or
//! - its handler's own text says the work is not done (read): the markers below.
//!
//! Every stub must be in `tests/feature_truth/rest_routes.txt` under `[known_stubs]`
//! with the package that owns it and how it shows, and every entry there must still be
//! a stub: a package that finishes a route removes its line, and a route that starts to
//! pretend fails this test. `[not_stubs]` holds handlers whose 501 refuses one option
//! or a feature that is switched off.

#[path = "feature_truth_support/lists.rs"]
mod lists;

use axum::body::Body;
use axum::http::Request;
use heliosdb_nano::api::server::AppState;
use heliosdb_nano::EmbeddedDatabase;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use tower::ServiceExt;

/// Text in an answer that says the route did nothing.
const ANSWER_MARKERS: &[&str] = &["not yet implemented", "not implemented", "not yet fully implemented"];

/// Text in a handler that says the handler is not finished.
const SOURCE_MARKERS: &[&str] = &[
    "NOT_IMPLEMENTED",
    "not yet implemented",
    "not implemented",
    "not yet fully implemented",
    "doesn't exist yet",
    "Placeholder",
    "placeholder",
    "For now",
    "In a real implementation",
    "In production",
    "mock provider",
];

#[derive(Debug, Clone)]
struct Route {
    file: String,
    method: String,
    path: String,
    /// `module::function`, or `function` for a handler in the routes file itself.
    handler: String,
}

impl Route {
    fn key(&self) -> String {
        format!("{} {} {}", self.method, self.file, self.path)
    }
}

fn source(relative: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(relative);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// The text between a `(` at `open` and its matching `)`.
fn balanced(text: &str, open: usize) -> &str {
    let mut depth = 0usize;
    for (i, c) in text[open..].char_indices() {
        match c {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return &text[open + 1..open + i];
                }
            }
            _ => {}
        }
    }
    panic!("unbalanced parenthesis at byte {open}");
}

/// Every `.route("path", method(handler)…)` of one routes file, outside its tests.
fn routes_of(file: &str) -> Vec<Route> {
    let text = source(&format!("src/api/routes/{file}.rs"));
    let text = text.split("#[cfg(test)]").next().unwrap();
    let mut out = Vec::new();
    let mut from = 0;
    while let Some(at) = text[from..].find(".route(") {
        let open = from + at + ".route".len();
        let inner = balanced(text, open);
        from = open + inner.len();
        let first_quote = inner.find('"').expect("a route path");
        let path_end = inner[first_quote + 1..].find('"').unwrap() + first_quote + 1;
        let path = &inner[first_quote + 1..path_end];
        let rest = &inner[path_end + 1..];
        for method in ["get", "post", "put", "patch", "delete"] {
            let mut search = 0;
            while let Some(hit) = rest[search..].find(&format!("{method}(")) {
                let start = search + hit;
                search = start + method.len();
                let before = rest[..start].chars().next_back();
                if before.is_some_and(|c| c.is_alphanumeric() || c == '_') {
                    continue;
                }
                let handler = balanced(rest, start + method.len()).trim();
                let handler = handler.rsplit("handlers::").next().unwrap().trim().to_string();
                out.push(Route {
                    file: file.to_string(),
                    method: method.to_uppercase(),
                    path: path.to_string(),
                    handler,
                });
            }
        }
    }
    out
}

fn route_files() -> Vec<String> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/api/routes");
    let mut files: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter_map(|n| n.strip_suffix(".rs").map(str::to_string))
        .filter(|n| n != "mod")
        .filter(|n| {
            #[cfg(not(feature = "oads"))]
            {
                !matches!(n.as_str(), "gym" | "oads" | "proposals")
            }
            #[cfg(feature = "oads")]
            {
                let _ = n;
                true
            }
        })
        .collect();
    files.sort();
    files
}

fn router_of(file: &str) -> axum::Router<AppState> {
    use heliosdb_nano::api::routes;
    match file {
        "agents" => routes::agents::routes(),
        "branches" => routes::branches::routes(),
        "cancellation" => routes::cancellation::routes(),
        "chat" => routes::chat::routes(),
        "data" => routes::data::routes(),
        "documents" => routes::documents::routes(),
        "dynamodb" => routes::dynamodb::routes(),
        "graphql" => routes::graphql::routes(),
        #[cfg(feature = "oads")]
        "gym" => routes::gym::routes(),
        "hrana" => routes::hrana::routes(),
        #[cfg(feature = "oads")]
        "oads" => routes::oads::mount_v1(axum::Router::new()),
        "pinecone" => routes::pinecone::routes(),
        #[cfg(feature = "oads")]
        "proposals" => routes::proposals::proposals_routes().merge(routes::proposals::spectx_routes()),
        "query" => routes::query::routes(),
        "rest" => routes::rest::routes(),
        "schema" => routes::schema::routes(),
        "vectors" => routes::vectors::routes(),
        "webhooks" => routes::webhooks::routes(),
        other => panic!("src/api/routes/{other}.rs is new: add it to router_of in this test"),
    }
}

/// The body of `fn name` in `text`: from the brace after its parameter list to the
/// matching brace.
fn function_body<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    let at = text.find(&format!("fn {name}("))?;
    let open = at + format!("fn {name}").len();
    let params = balanced(text, open);
    let after = open + params.len() + 2;
    let brace = after + text[after..].find('{')?;
    let mut depth = 0usize;
    for (i, c) in text[brace..].char_indices() {
        match c {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(&text[brace..=brace + i]);
                }
            }
            _ => {}
        }
    }
    None
}

/// The marker a handler's own text carries, if any.
fn source_marker(route: &Route) -> Option<&'static str> {
    let (text, name) = match route.handler.split_once("::") {
        Some((module, name)) => (source(&format!("src/api/handlers/{module}.rs")), name.to_string()),
        None => (
            source(&format!("src/api/routes/{}.rs", route.file)),
            route.handler.clone(),
        ),
    };
    let body = function_body(&text, &name)
        .unwrap_or_else(|| panic!("handler {} of {} not found in its source", route.handler, route.key()));
    SOURCE_MARKERS.iter().copied().find(|m| body.contains(m))
}

fn state() -> AppState {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE ft_items (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    db.execute("INSERT INTO ft_items VALUES (1, 'one')").unwrap();
    AppState {
        db,
        query_registry: Arc::new(heliosdb_nano::compute::QueryRegistry::new()),
        auth_bridge: None,
        oauth_registry: None,
        change_notifier: None,
    }
}

/// A small request for a route: path parameters filled in, and a body where one is taken.
fn request_for(route: &Route) -> Request<Body> {
    let uri: String = route
        .path
        .split('/')
        .map(|segment| match segment {
            ":name" => "main",
            ":table" => "ft_items",
            ":function" => "version",
            ":query_id" => "1",
            s if s.starts_with(':') => "x1",
            s => s,
        })
        .collect::<Vec<_>>()
        .join("/");
    let uri = if route.file == "graphql" && route.method == "GET" {
        format!("{uri}?query=%7B%20__typename%20%7D")
    } else {
        uri
    };
    let body = valid_body(route);
    let mut builder = Request::builder().method(route.method.as_str()).uri(uri);
    if route.file == "webhooks" && route.path == "/github" {
        builder = builder.header("x-github-event", "pull_request");
    }
    if route.file == "dynamodb" && route.method == "POST" {
        builder = builder.header("x-amz-target", "DynamoDB_20120810.ListTables");
    }
    if !body.is_empty() {
        builder = builder.header("content-type", "application/json");
    }
    builder.body(Body::from(body)).unwrap()
}

/// A minimal VALID body for a route that takes one. A body the route's request type
/// rejects answers 422 before the handler runs, which says nothing about the route:
/// the test fails for such a route, so a new route with a required field must get its
/// body here.
fn valid_body(route: &Route) -> &'static str {
    match (route.file.as_str(), route.method.as_str(), route.path.as_str()) {
        ("hrana", "POST", "/pipeline") => {
            r#"{"requests":[{"type":"execute","stmt":{"sql":"SELECT 1"}},{"type":"close"}]}"#
        }
        ("dynamodb", "POST", _) => r#"{"TableName":"ft_items"}"#,
        ("graphql", "POST", "/v1") => r#"{"query":"{ __typename }"}"#,
        ("pinecone", "POST", "/indexes") => r#"{"name":"ft-idx","dimension":3,"metric":"cosine"}"#,
        ("pinecone", "PATCH", "/indexes/:index_name") => r#"{"deletion_protection":"disabled"}"#,
        ("pinecone", "POST", path) if path.ends_with("/vectors/upsert") => r#"{"vectors":[]}"#,
        ("pinecone", "POST", path) if path.ends_with("/query") => r#"{"vector":[1.0,0.0,0.0],"topK":1}"#,
        ("pinecone", "POST", path) if path.ends_with("/vectors/update") => r#"{"id":"x1"}"#,
        ("pinecone", "POST", path) if path.ends_with("/vectors/delete") => r#"{"ids":["x1"]}"#,
        ("pinecone", "POST", _) => "{}",
        ("query", "POST", _) => r#"{"sql":"SELECT 1"}"#,
        ("data", "DELETE", _) => "{}",
        (_, "GET" | "DELETE", _) => "",
        ("webhooks", "POST", "/github") => {
            r#"{"action":"opened","number":1,"pull_request":{"head":{"ref":"a","sha":"1"},"base":{"ref":"main","sha":"2"}},"repository":{"full_name":"o/r"}}"#
        }
        ("webhooks", "POST", "/gitlab") => {
            r#"{"event_type":"merge_request","object_attributes":{"iid":1,"action":"open","source_branch":"a","target_branch":"main","state":"opened"},"project":{"path_with_namespace":"o/r"}}"#
        }
        ("webhooks", "POST", "/generic") => r#"{"event_type":"push","source_branch":"main"}"#,
        ("schema", "POST", "/compare") => r#"{"source":"CREATE TABLE a (x INT)","target":"CREATE TABLE b (y TEXT)"}"#,
        ("schema", "POST", "/infer") => r#"{"samples":[{"a":1}]}"#,
        ("schema", "POST", "/infer/batch") => r#"{"tables":[{"name":"t","samples":[{"a":1}]}]}"#,
        ("schema", "POST", "/infer/file") => r#"{"format":"csv","content":"a,b\n1,2"}"#,
        ("schema", "POST", "/optimize") => r#"{"current_ddl":"CREATE TABLE a (x INT)"}"#,
        ("schema", "POST", "/validate") => r#"{"ddl":"CREATE TABLE a (x INT)"}"#,
        ("schema", "POST", "/generate") => r#"{"description":"a table of users"}"#,
        ("schema", "POST", "/templates/instantiate") => r#"{"template_id":"users","parameters":{}}"#,
        ("chat", "POST", "/completions") => r#"{"messages":[{"role":"user","content":"hello"}]}"#,
        ("chat", "POST", "/embeddings") => r#"{"input":"hello"}"#,
        ("documents", "POST", "/") => r#"{"content":"hello","embed":false}"#,
        ("documents", "POST", "/batch") => r#"{"documents":[{"content":"hello","embed":false}]}"#,
        ("documents", "PUT", _) => r#"{"content":"hello"}"#,
        ("documents", "POST", "/search") => r#"{"query":"hello"}"#,
        ("documents", "POST", "/:doc_id/chunk") => r#"{"config":{},"embed":false}"#,
        ("agents", "POST", "/memory/:session_id/add") => r#"{"role":"user","content":"hello"}"#,
        ("agents", "POST", "/memory/:session_id/messages/batch") => {
            r#"{"messages":[{"role":"user","content":"hello"}]}"#
        }
        ("agents", "POST", "/memory/:session_id/search") => r#"{"query":"hello"}"#,
        ("agents", "POST", "/memory/:session_id/context") => r#"{"max_tokens":100}"#,
        ("vectors", "POST", "/stores") => r#"{"name":"ft_store","dimensions":3}"#,
        ("vectors", "POST", "/stores/:store_name/vectors") => r#"{"vectors":[[1.0,2.0,3.0]]}"#,
        ("vectors", "POST", "/stores/:store_name/upsert") => r#"{"vectors":[{"id":"a","values":[1.0,2.0,3.0]}]}"#,
        ("vectors", "POST", "/stores/:store_name/search") => r#"{"vector":[1.0,2.0,3.0]}"#,
        ("vectors", "POST", "/stores/:store_name/search/text") => r#"{"text":"hello"}"#,
        ("vectors", "POST", "/stores/:store_name/search/hybrid") => r#"{"text":"hello"}"#,
        ("vectors", "POST", "/stores/:store_name/texts") => r#"{"texts":["hello"]}"#,
        ("branches", "POST", "/") => r#"{"name":"ft_branch"}"#,
        ("branches", "POST", "/:name/merge") => r#"{"target":"main"}"#,
        ("cancellation", "POST", "/cancel-session") => r#"{"session_id":1}"#,
        ("data", "POST", _) => r#"{"rows":[{"id":2,"name":"two"}]}"#,
        ("data", "PUT", _) => r#"{"values":{"name":"uno"},"filter":"id = 1"}"#,
        // OADS-002 BranchGym (/v1/gym/*) — 11 POST routes
        ("gym", "POST", "/capture" | "/snapshots" | "/snapshots/capture") => {
            r#"{"name":"x1","branch":"main"}"#
        }
        ("gym", "POST", "/fork" | "/fork_batch") => {
            r#"{"batch_id":"x1","parent":"main","count":1}"#
        }
        ("gym", "POST", "/destroy") => r#"{"batch_id":"x1"}"#,
        ("gym", "POST", "/reset") => r#"{"branch":"main"}"#,
        ("gym", "POST", "/step" | "/step_batch") => {
            r#"{"steps":[{"branch":"main","sql":"SELECT 1"}]}"#
        }
        ("gym", "POST", "/reward" | "/verify_batch") => {
            r#"{"branches":["main"],"verifier_sql":"SELECT 1"}"#
        }
        // OADS-001 SpecTX (/v1/proposals/*, /v1/spectx/*)
        ("proposals", "POST", "/") => r#"{"name":"ft_prop"}"#,
        ("proposals", "POST", "/race") => r#"{"proposals":["x1"],"score_expr":"SELECT 1"}"#,
        ("proposals", "POST", "/:id/execute") => r#"{"sql":"SELECT 1"}"#,
        ("proposals", "POST", "/:id/query") => r#"{"sql":"SELECT 1"}"#,
        ("proposals", "POST", "/guards") => {
            r#"{"name":"ft_guard","kind":{"kind":"no_ddl_drop"},"severity":"block"}"#
        }
        ("proposals", "POST", "/verify") => {
            r#"{"spec_version":"0.1","proposal_id":"x1","proposal_name":"x1","branch_name":"main","parent_branch":"main","base_scn":0,"head_scn":0,"author":"test","rows_inserted":0,"rows_updated":0,"rows_deleted":0,"schema_changes":0,"affected_tables":[],"pk_merkle_root":"","guard_verdicts":[],"all_block_guards_passed":true,"created_at_rfc3339":"2026-01-01T00:00:00Z","signature_alg":"none"}"#
        }
        // OADS Wave 1–3 (/v1/*)
        ("oads", "POST", "/tags") => r#"{"name":"x1","branch":"main"}"#,
        ("oads", "POST", "/trusttags/policies") => {
            r#"{"name":"ft_pol","mask":1,"protected_tables":["ft_items"]}"#
        }
        ("oads", "POST", "/trusttags/check") => r#"{"session_mask":0,"table":"ft_items"}"#,
        ("oads", "POST", "/trusttags/tag") => r#"{"table":"ft_items","pk":"1","mask":1}"#,
        ("oads", "POST", "/trusttags/envelope") => r#"{"action":"sign","session_id":"s1","mask":1}"#,
        ("oads", "POST", "/context/compile") => {
            r#"{"query":"SELECT * FROM ft_items","budget_tokens":100}"#
        }
        ("oads", "POST", "/mind/export") => r#"{"name":"x1","branch":"main"}"#,
        ("oads", "POST", "/mind/hibernate" | "/mind/wake" | "/mind/archive") => r#"{"name":"x1"}"#,
        ("oads", "POST", "/mind/import") => r#"{"bundle_b64":""}"#,
        ("oads", "POST", "/polyspec/validate") => r#"{"name":"ft_stack","bindings":[]}"#,
        ("oads", "POST", "/polyspec/validate-yaml") => r#"{"yaml":"name: ft_stack\n"}"#,
        ("oads", "POST", "/toolddl/tools") => r#"{"name":"ft_tool","source_object":"ft_items"}"#,
        ("oads", "POST", "/livebind/bindings") => {
            r#"{"name":"ft_bind","query_sql":"SELECT 1","target_channel":"ch1"}"#
        }
        ("oads", "POST", "/ghostbranch/branches") => r#"{"name":"ft_ghost"}"#,
        ("oads", "POST", "/ghostbranch/branches/:name/query") => r#"{"sql":"SELECT 1"}"#,
        ("oads", "POST", "/ghostbranch/branches/:name/export") => r#"{"table":"ft_items"}"#,
        ("oads", "POST", "/agentwasm/functions") => r#"{"name":"ft_wasm","wasm_hex":"0061736d01000000"}"#,
        ("oads", "POST", "/semcache/put") => {
            r#"{"role":"user","tenant_id":"t1","query":"q1","response":"r1"}"#
        }
        ("oads", "POST", "/semcache/get") => r#"{"role":"user","tenant_id":"t1","query":"q1"}"#,
        ("oads", "POST", "/contractsql/contracts") => {
            r#"{"name":"ft_c","version":1,"table":"ft_items","required_columns":["id"]}"#
        }
        ("oads", "POST", "/contractsql/validate") => {
            r#"{"table":"ft_items","ddl_sql":"ALTER TABLE ft_items ADD COLUMN c INT"}"#
        }
        ("oads", "POST", "/datalease/leases") => {
            r#"{"lease_id":"x1","principal":"u1","tables":["ft_items"],"max_rows":10,"ttl_secs":60}"#
        }
        ("oads", "POST", "/datalease/check") => r#"{"lease_id":"x1","table":"ft_items","requested_rows":1}"#,
        ("oads", "POST", "/datalease/leases/:id/execute") => r#"{"table":"ft_items","sql":"SELECT 1"}"#,
        ("oads", "POST", "/awp/worlds") => r#"{"world_id":"x1"}"#,
        ("oads", "POST", "/awp/worlds/:id/join") => r#"{"agent_id":"a1"}"#,
        ("oads", "POST", "/awp/worlds/:id/blackboard") => {
            r#"{"kind":"BELIEF","key":"k1","value":1}"#
        }
        ("oads", "POST", "/kvsql/blocks") => {
            r#"{"namespace":"ns1","prefix_hash":"h1","layer_index":0,"payload_b64":"AA=="}"#
        }
        ("oads", "POST", "/causaltrace/record") => r#"{"trace_id":"x1","sql":"SELECT 1"}"#,
        ("oads", "POST", "/budgetsql/evaluate") => r#"{"max_latency_ms":100,"max_rows_scanned":100}"#,
        ("oads", "POST", "/semanticsql/constraints") => {
            r#"{"name":"ft_sc","table":"ft_items","column":"name","min_similarity":0.5}"#
        }
        ("oads", "POST", "/semanticsql/check") => r#"{"name":"ft_sc","vector":[1.0,0.0]}"#,
        ("oads", "POST", "/semanticsql/validate-row") => {
            r#"{"table":"ft_items","column":"name","vector":[1.0,0.0]}"#
        }
        ("oads", "POST", "/meshsync/deltas") => {
            r#"{"peer_id":"p1","clock_seq":1,"ciphertext_digest":"d1","ciphertext_bytes":16,"key_id":"k1"}"#
        }
        ("oads", "POST", "/meshsync/export-branch") => {
            r#"{"source_branch":"main","peer_id":"p1","key_id":"k1"}"#
        }
        ("oads", "POST", "/shadowcut/cuts") => r#"{"cut_id":"x1"}"#,
        ("oads", "POST", "/shadowcut/cuts/:id/compare") => r#"{"sql":"SELECT 1"}"#,
        _ => "{}",
    }
}

/// Text in an answer that says the request body was refused before the handler ran.
const REFUSED_BEFORE_HANDLER: &[&str] = &[
    "failed to deserialize",
    "failed to parse the request body",
    "missing field",
    "missing x-",
    "expected request with",
];

/// How a route shows as a stub, if it does: `answers 501`, `answers "<marker>"`, or
/// `handler says "<marker>"`.
async fn stub_evidence(route: &Route) -> Option<String> {
    let router: axum::Router<()> = router_of(&route.file).with_state(state());
    let response = router.oneshot(request_for(route)).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 1 << 22).await.unwrap();
    let text = String::from_utf8_lossy(&body).to_lowercase();
    let refused = REFUSED_BEFORE_HANDLER.iter().any(|m| text.contains(m));
    if status == axum::http::StatusCode::UNSUPPORTED_MEDIA_TYPE
        || (refused
            && (status == axum::http::StatusCode::UNPROCESSABLE_ENTITY
                || status == axum::http::StatusCode::BAD_REQUEST))
    {
        return Some(format!("NOT ASKED: {status} before the handler ran: {text}"));
    }
    if status == axum::http::StatusCode::NOT_IMPLEMENTED {
        return Some("answers 501".to_string());
    }
    if let Some(marker) = ANSWER_MARKERS.iter().find(|m| text.contains(**m)) {
        return Some(format!("answers \"{marker}\""));
    }
    source_marker(route).map(|marker| format!("handler says \"{marker}\""))
}

#[test]
fn the_route_reader_finds_every_form() {
    let data = routes_of("data");
    let keys: BTreeSet<String> = data.iter().map(Route::key).collect();
    for expected in [
        "GET data /:name/tables",
        "GET data /:name/tables/:table/data",
        "POST data /:name/tables/:table/data",
        "PUT data /:name/tables/:table/data",
        "DELETE data /:name/tables/:table/data",
    ] {
        assert!(keys.contains(expected), "{expected} not found in {keys:?}");
    }
    assert_eq!(data.len(), 5);
    assert!(routes_of("rest")
        .iter()
        .any(|r| r.method == "PATCH" && r.handler == "rest_handler::rest_update"));
    assert!(routes_of("webhooks")
        .iter()
        .any(|r| r.method == "GET" && r.handler == "health_check"));
    let all: usize = route_files().iter().map(|f| routes_of(f).len()).sum();
    assert!(all >= 70, "only {all} routes found");
    let text = "async fn a(State(AppState { db, .. }): State<AppState>) -> X { if x { 1 } else { 2 } }\nfn b() {}";
    assert_eq!(function_body(text, "a"), Some("{ if x { 1 } else { 2 } }"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_mounted_route_does_something_or_is_a_known_stub() {
    let mut found: BTreeMap<String, String> = BTreeMap::new();
    let mut all: BTreeSet<String> = BTreeSet::new();
    for file in route_files() {
        for route in routes_of(&file) {
            all.insert(route.key());
            if let Some(evidence) = stub_evidence(&route).await {
                found.insert(route.key(), evidence);
            }
        }
    }
    let file = lists::load("rest_routes", 1);
    let known: BTreeMap<&str, (&str, &str)> = lists::section(&file, "known_stubs")
        .iter()
        .map(|e| (e.key.as_str(), (e.field(1), e.field(0))))
        .collect();
    let excused: BTreeMap<&str, &str> = lists::section(&file, "not_stubs")
        .iter()
        .map(|e| (e.key.as_str(), e.field(0)))
        .collect();

    let mut problems = Vec::new();
    for (key, evidence) in &found {
        if evidence.starts_with("NOT ASKED") {
            problems.push(format!("{key}: {evidence}: give it a valid body in valid_body"));
            continue;
        }
        match (known.get(key.as_str()), excused.get(key.as_str())) {
            (Some(_), Some(_)) => problems.push(format!("{key}: in both lists")),
            (Some((how, _)), None) if how != evidence => {
                problems.push(format!("{key}: listed as `{how}`, it now shows as `{evidence}`"))
            }
            (Some(_), None) => {}
            (None, Some(_)) if evidence.starts_with("handler says") || evidence == "answers 501" => {}
            (None, _) => problems.push(format!("new stub: {key} | <owner> | {evidence}")),
        }
    }
    for (key, (_, owner)) in &known {
        if !all.contains(*key) {
            problems.push(format!("{key}: listed for {owner}, no such route is mounted"));
        } else if !found.contains_key(*key) {
            problems.push(format!(
                "{key}: no longer a stub: remove its line from rest_routes.txt (owner {owner})"
            ));
        }
    }
    for key in excused.keys() {
        if !all.contains(*key) {
            problems.push(format!("{key}: in [not_stubs], no such route is mounted"));
        } else if !found.contains_key(*key) {
            problems.push(format!("{key}: in [not_stubs] and shows nothing: remove it"));
        }
    }
    assert!(
        problems.is_empty(),
        "{} routes, {} stubs listed, {} problems:\n{}",
        all.len(),
        known.len(),
        problems.len(),
        problems.join("\n")
    );
}
