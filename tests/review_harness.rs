#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Review cases for the correctness and crash harnesses.
//!
//! - The SQL Logic Test reader must take the public corpus unchanged (the brief's spike).
//! - The crash harness must hold on seeds and plans other than the ones its own tests use.
//! - The REST feature-truth list must name every route whose handler answers "not yet
//!   implemented" to a minimal valid request (the brief's wording), not only those that
//!   answer so to an empty JSON object.

#[allow(dead_code)]
#[path = "crash_torture_support/harness.rs"]
mod harness;
#[allow(dead_code)]
#[path = "slt_support/script.rs"]
mod script;
#[allow(dead_code)]
#[path = "crash_torture_support/workload.rs"]
mod workload;

use axum::body::Body;
use axum::http::Request;
use heliosdb_nano::api::server::AppState;
use heliosdb_nano::EmbeddedDatabase;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tower::ServiceExt;

/// The child roles of the crash harness (it starts this binary again).
#[test]
fn crash_torture_child() {
    if let Ok(spec) = std::env::var(harness::CHILD_ENV) {
        harness::child_main(&spec);
    }
}

// ---------------------------------------------------------------------------
// SQL Logic Test: the public corpus parses unchanged
// ---------------------------------------------------------------------------

fn corpus_dir() -> Option<PathBuf> {
    if let Ok(dir) = std::env::var("REVIEW_SLT_CORPUS_DIR") {
        return Some(PathBuf::from(dir));
    }
    let default = Path::new(
        "/home/admin/HDB/Nano-evidence/ga-5.0/state/harness/review/slt-corpus/c93ac416f05635ff5cc490009add936d9753d01d/test",
    );
    default.is_dir().then(|| default.to_path_buf())
}

fn test_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path()).collect();
    entries.sort();
    for p in entries {
        if p.is_dir() {
            test_files(&p, out);
        } else if p.extension().is_some_and(|e| e == "test") {
            out.push(p);
        }
    }
}

/// The spike of the brief: every script of the pinned public corpus is read without an
/// error, and records exist for both engine labels the interfaces run under. Without the
/// corpus on disk (fetched by scripts/slt_fetch_corpus.sh) there is nothing to read.
#[test]
fn review_the_public_corpus_parses_unchanged() {
    let Some(root) = corpus_dir() else {
        eprintln!("review: no SQL Logic Test corpus on disk; set REVIEW_SLT_CORPUS_DIR");
        return;
    };
    let mut files = Vec::new();
    test_files(&root, &mut files);
    assert_eq!(files.len(), 622, "the pinned corpus has 622 scripts");
    let mut errors = Vec::new();
    let (mut records, mut pg, mut my) = (0usize, 0usize, 0usize);
    for f in &files {
        let text = String::from_utf8_lossy(&std::fs::read(f).unwrap()).into_owned();
        match script::parse(&text) {
            Ok(r) => {
                records += r.len();
                pg += r.iter().filter(|x| x.applies_to("postgresql")).count();
                my += r.iter().filter(|x| x.applies_to("mysql")).count();
            }
            Err(e) => errors.push(format!("{}: {e}", f.display())),
        }
    }
    eprintln!(
        "review: {} files, {records} records, {pg} for postgresql, {my} for mysql",
        files.len()
    );
    assert!(
        errors.is_empty(),
        "{} scripts not read:\n{}",
        errors.len(),
        errors.join("\n")
    );
    assert!(pg > 1_000_000 && my > 1_000_000, "{pg} / {my}");
}

// ---------------------------------------------------------------------------
// Crash torture: other seeds, other plans
// ---------------------------------------------------------------------------

fn run_seeds(seeds: &[u64], plan: &harness::Plan) -> Vec<harness::IterationReport> {
    let scratch = harness::private_tempdir();
    let next = std::sync::atomic::AtomicUsize::new(0);
    let out = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| loop {
                let at = next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let Some(seed) = seeds.get(at) else { break };
                let r = harness::run_iteration(*seed, plan, scratch.path());
                out.lock().unwrap().push(r);
            });
        }
    });
    out.into_inner().unwrap()
}

/// Seeds the harness's own tests never use, every kill kind.
#[test]
fn review_crash_torture_other_seeds() {
    let seeds: Vec<u64> = (91_000..91_016).collect();
    let reports = run_seeds(&seeds, &harness::Plan::default());
    let found: Vec<String> = reports.iter().flat_map(|r| r.violations.clone()).collect();
    assert!(found.is_empty(), "violations:\n{}", found.join("\n"));
}

/// Longer rounds and more restarts per seed: the state carried across restarts grows, so
/// a row counter or sequence that goes back after a restart has more to collide with.
#[test]
fn review_crash_torture_longer_rounds() {
    let plan = harness::Plan {
        rounds: 5,
        ops_per_round: 80,
        ..harness::Plan::default()
    };
    let reports = run_seeds(&[92_001, 92_002, 92_003, 92_004], &plan);
    let found: Vec<String> = reports.iter().flat_map(|r| r.violations.clone()).collect();
    assert!(found.is_empty(), "violations:\n{}", found.join("\n"));
    assert!(reports.iter().all(|r| r.rounds.len() == 5));
}

// ---------------------------------------------------------------------------
// REST feature truth: a minimal valid request
// ---------------------------------------------------------------------------

fn state() -> AppState {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    AppState {
        db,
        query_registry: Arc::new(heliosdb_nano::compute::QueryRegistry::new()),
        auth_bridge: None,
        oauth_registry: None,
        change_notifier: None,
    }
}

fn known_stubs() -> Vec<String> {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/feature_truth/rest_routes.txt"
    ))
    .unwrap();
    let mut out = Vec::new();
    let mut in_section = false;
    for line in text.lines().map(str::trim) {
        if line.starts_with('[') {
            in_section = line == "[known_stubs]";
            continue;
        }
        if in_section && !line.is_empty() && !line.starts_with('#') {
            out.push(line.split(" | ").next().unwrap().to_string());
        }
    }
    out
}

/// Was failing in review (fixed: tests/feature_truth_rest.rs now sends a valid body). The old test asked every
/// POST route with `{}`. A route whose request type has a required field answered 422 before its
/// handler runs, and is counted as "does something". With a minimal valid body these
/// routes answer "... not yet implemented" and are in no list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_rest_routes_stub_with_a_valid_body_are_listed() {
    use heliosdb_nano::api::routes;
    let cases: Vec<(&str, axum::Router<AppState>, &str, &str)> = vec![
        (
            "POST chat /completions",
            routes::chat::routes(),
            "/completions",
            r#"{"messages":[{"role":"user","content":"hello"}]}"#,
        ),
        (
            "POST chat /embeddings",
            routes::chat::routes(),
            "/embeddings",
            r#"{"input":"hello"}"#,
        ),
        (
            "POST documents /",
            routes::documents::routes(),
            "/",
            r#"{"content":"hello","embed":false}"#,
        ),
        (
            "POST agents /memory/:session_id/add",
            routes::agents::routes(),
            "/memory/x1/add",
            r#"{"role":"user","content":"hello"}"#,
        ),
    ];
    let listed = known_stubs();
    let mut missing = Vec::new();
    for (key, router, uri, body) in cases {
        let empty = router
            .clone()
            .with_state(state())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status();
        let response = router
            .with_state(state())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let text =
            String::from_utf8_lossy(&axum::body::to_bytes(response.into_body(), 1 << 20).await.unwrap()).to_lowercase();
        eprintln!(
            "review: {key}: `{{}}` -> {empty}; valid body -> {status} {}",
            text.chars().take(160).collect::<String>()
        );
        let stub = status == axum::http::StatusCode::NOT_IMPLEMENTED || text.contains("not yet implemented");
        if stub && !listed.iter().any(|l| l == key) {
            missing.push(format!("{key}: `{{}}` -> {empty}, valid body -> {status}: {text}"));
        }
    }
    assert!(
        missing.is_empty(),
        "stub routes not in tests/feature_truth/rest_routes.txt:\n{}",
        missing.join("\n")
    );
}
