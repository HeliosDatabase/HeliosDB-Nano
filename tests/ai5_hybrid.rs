#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use axum::{http::StatusCode, routing::post, Json, Router};
use heliosdb_nano::{config::Config, session::IsolationLevel, EmbeddedDatabase, Value};
use serde_json::{json, Value as JsonValue};
use std::net::SocketAddr;

fn topic_vec(text: &str) -> Vec<f32> {
    let lower = text.to_ascii_lowercase();
    if lower.contains("semantic") || lower.contains("meaning") || lower.contains("neural") {
        vec![1.0, 0.0, 0.0, 0.0]
    } else if lower.contains("raft") || lower.contains("consensus") {
        vec![0.0, 1.0, 0.0, 0.0]
    } else if lower.contains("storage") || lower.contains("lsm") {
        vec![0.0, 0.0, 1.0, 0.0]
    } else {
        vec![0.0, 0.0, 0.0, 1.0]
    }
}

async fn start_embed_mock() -> SocketAddr {
    let app = Router::new().route(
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
                .map(|(idx, t)| json!({ "object": "embedding", "index": idx, "embedding": topic_vec(t) }))
                .collect();
            (
                StatusCode::OK,
                Json(json!({
                    "object": "list",
                    "data": data,
                    "model": "mock-embed-4d",
                    "usage": { "prompt_tokens": 8, "total_tokens": 8 }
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

fn q(db: &EmbeddedDatabase, sql: &str) -> heliosdb_nano::Result<Vec<heliosdb_nano::Tuple>> {
    db.query_params(sql, &[])
}

fn q_sess(
    db: &EmbeddedDatabase,
    sid: heliosdb_nano::session::SessionId,
    sql: &str,
) -> heliosdb_nano::Result<Vec<heliosdb_nano::Tuple>> {
    db.query_params_for_session(sid, sql, &[])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn embedded_store_texts_text_search_and_hybrid_search_work_and_refuse_when_unconfigured() {
    let unconf = EmbeddedDatabase::new_in_memory().unwrap();
    let err1 = unconf.text_search("hello").unwrap_err().to_string();
    assert!(err1.contains("[ai] default_embedding"), "got: {err1}");
    let err2 = unconf.store_texts("s", vec!["hello".into()]).unwrap_err().to_string();
    assert!(err2.contains("[ai] default_embedding"), "got: {err2}");
    let err3 = unconf.hybrid_search("s", "hello", 5).unwrap_err().to_string();
    assert!(err3.contains("[ai] default_embedding"), "got: {err3}");

    let addr = start_embed_mock().await;
    let toml = format!(
        r#"
[storage]
memory_only = true

[ai]
default_embedding = "mock"

[ai.provider.mock]
kind = "openai-compatible"
base_url = "http://{addr}"
model = "mock-embed-4d"
"#
    );
    let (cfg, warnings) = Config::load_report(&toml).unwrap();
    assert!(warnings.is_empty(), "{warnings:?}");
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    db.create_vector_store("kb", 4).unwrap();
    let ids = db
        .store_texts(
            "kb",
            vec![
                "exact keyword wal_checkpoint neural notes".into(),
                "pure neural representation without that token".into(),
                "raft consensus protocol election".into(),
            ],
        )
        .unwrap();
    assert_eq!(ids.len(), 3);

    let sem = db.text_search("semantic meaning").unwrap();
    assert!(!sem.is_empty());
    assert!(sem.contains(&ids[0]) || sem.contains(&ids[1]));

    // Hybrid search fuses BM25 ("wal_checkpoint" matches ids[0]) + vector ("semantic" matches ids[0] & ids[1]),
    // so ids[0] ranks #1 by reciprocal rank fusion (k=60).
    let fused = db.hybrid_search("kb", "wal_checkpoint semantic", 3).unwrap();
    assert!(!fused.is_empty());
    assert_eq!(fused[0].0, ids[0], "RRF top hit must combine BM25 + vector: {fused:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_hdb_hybrid_search_requires_both_indexes_fuses_rrf_and_enforces_rls() {
    let addr = start_embed_mock().await;
    let toml = format!(
        r#"
[storage]
memory_only = true

[ai]
default_embedding = "mock"

[ai.provider.mock]
kind = "openai-compatible"
base_url = "http://{addr}"
model = "mock-embed-4d"
"#
    );
    let (cfg, _) = Config::load_report(&toml).unwrap();
    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, owner TEXT NOT NULL, body TEXT NOT NULL, vec VECTOR(4))")
        .unwrap();
    db.execute(
        "INSERT INTO docs VALUES \
         (1, 'alice', 'exact_token_xyz and neural retrieval', '[1.0, 0.0, 0.0, 0.0]'), \
         (2, 'alice', 'neural retrieval overview', '[0.95, 0.05, 0.0, 0.0]'), \
         (3, 'bob',   'exact_token_xyz and neural retrieval secret', '[1.0, 0.0, 0.0, 0.0]'), \
         (4, 'bob',   'exact_token_xyz unrelated topic', '[0.0, 0.0, 0.0, 1.0]')",
    )
    .unwrap();

    // Missing both indexes -> refused.
    let no_idx = q(
        &db,
        "SELECT * FROM hdb_hybrid_search('docs', 'body', 'vec', 'exact_token_xyz semantic', 3)",
    )
    .unwrap_err()
    .to_string();
    assert!(no_idx.to_lowercase().contains("index"), "got: {no_idx}");

    // Add vector index only -> still refused because text index is missing.
    db.execute("CREATE INDEX docs_vec_idx ON docs USING hnsw (vec)")
        .unwrap();
    let no_fts = q(
        &db,
        "SELECT * FROM hdb_hybrid_search('docs', 'body', 'vec', 'exact_token_xyz semantic', 3)",
    )
    .unwrap_err()
    .to_string();
    assert!(no_fts.to_lowercase().contains("index"), "got: {no_fts}");

    // Add text GIN index -> now hdb_hybrid_search succeeds!
    db.execute("CREATE INDEX docs_body_gin ON docs USING gin (body)")
        .unwrap();
    let rows = q(
        &db,
        "SELECT doc_id, rrf_score FROM hdb_hybrid_search('docs', 'body', 'vec', 'exact_token_xyz semantic', 4)",
    )
    .unwrap();
    assert!(rows.len() >= 2, "got: {rows:?}");
    // Docs 1 and 3 match BOTH BM25 and vector rank #1/#2.
    let top_two: Vec<String> = rows[..2].iter().map(|r| r.values[0].to_string()).collect();
    assert!(top_two.iter().any(|s| s.contains('1')), "top_two={top_two:?}");

    // Enable RLS + role grants: bob may only see bob's rows (3 and 4), never alice's (1 and 2).
    db.execute("CREATE ROLE bob LOGIN").unwrap();
    db.execute("CREATE ROLE eve LOGIN").unwrap();
    db.execute("GRANT SELECT ON docs TO bob").unwrap();
    db.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY docs_owner_pol ON docs FOR SELECT USING (owner = current_user)")
        .unwrap();

    let eve_sid = db.create_session("eve", IsolationLevel::ReadCommitted).unwrap();
    let eve_err = q_sess(
        &db,
        eve_sid,
        "SELECT * FROM hdb_hybrid_search('docs', 'body', 'vec', 'exact_token_xyz semantic', 4)",
    )
    .unwrap_err();
    assert!(eve_err.to_string().to_lowercase().contains("permission denied"));

    let bob_sid = db.create_session("bob", IsolationLevel::ReadCommitted).unwrap();
    let bob_rows = q_sess(
        &db,
        bob_sid,
        "SELECT doc_id FROM hdb_hybrid_search('docs', 'body', 'vec', 'exact_token_xyz semantic', 4)",
    )
    .unwrap();
    assert!(!bob_rows.is_empty());
    for r in &bob_rows {
        let id_txt = match &r.values[0] {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        assert!(
            id_txt == "3" || id_txt == "4",
            "RLS leaked non-bob row in hdb_hybrid_search: {id_txt}"
        );
    }
}
