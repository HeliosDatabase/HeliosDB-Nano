#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use heliosdb_nano::{
    audit::{self, chain::EventClass, AuditConfig},
    config::Config,
    session::IsolationLevel,
    EmbeddedDatabase, Value,
};
use serde_json::{json, Value as JsonValue};
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

static AUDIT_SERIAL: Mutex<()> = Mutex::new(());

struct AuditGuard;
impl Drop for AuditGuard {
    fn drop(&mut self) {
        audit::sink::uninstall();
    }
}

#[derive(Default)]
struct MockAiState {
    embed_calls: AtomicUsize,
    openai_chat_calls: AtomicUsize,
    anthropic_chat_calls: AtomicUsize,
    seen_bearer_keys: Mutex<Vec<String>>,
    seen_anthropic_keys: Mutex<Vec<String>>,
}

fn deterministic_vec(text: &str) -> Vec<f32> {
    let lower = text.to_ascii_lowercase();
    if lower.contains("alpha") {
        vec![1.0, 0.0, 0.0]
    } else if lower.contains("beta") {
        vec![0.0, 1.0, 0.0]
    } else {
        vec![0.0, 0.0, 1.0]
    }
}

async fn start_mock_ai_server() -> (SocketAddr, Arc<MockAiState>) {
    let state = Arc::new(MockAiState::default());
    let s = Arc::clone(&state);

    let app = Router::new()
        .route(
            "/v1/embeddings",
            post(
                |State(st): State<Arc<MockAiState>>, headers: HeaderMap, Json(body): Json<JsonValue>| async move {
                    st.embed_calls.fetch_add(1, Ordering::SeqCst);
                    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
                        st.seen_bearer_keys.lock().unwrap().push(auth.to_string());
                    }
                    let inputs: Vec<String> = match &body["input"] {
                        JsonValue::String(t) => vec![t.clone()],
                        JsonValue::Array(arr) => {
                            arr.iter().filter_map(|v| v.as_str().map(ToString::to_string)).collect()
                        }
                        _ => vec![String::new()],
                    };
                    let data: Vec<JsonValue> = inputs
                        .iter()
                        .enumerate()
                        .map(|(idx, text)| {
                            json!({
                                "object": "embedding",
                                "index": idx,
                                "embedding": deterministic_vec(text),
                            })
                        })
                        .collect();
                    let prompt_tokens = (inputs.len() * 4) as u64;
                    (
                        StatusCode::OK,
                        Json(json!({
                            "object": "list",
                            "data": data,
                            "model": body["model"],
                            "usage": {
                                "prompt_tokens": prompt_tokens,
                                "total_tokens": prompt_tokens
                            }
                        })),
                    )
                },
            ),
        )
        .route(
            "/v1/chat/completions",
            post(
                |State(st): State<Arc<MockAiState>>, headers: HeaderMap, Json(body): Json<JsonValue>| async move {
                    st.openai_chat_calls.fetch_add(1, Ordering::SeqCst);
                    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
                        st.seen_bearer_keys.lock().unwrap().push(auth.to_string());
                    }
                    let last = body["messages"]
                        .as_array()
                        .and_then(|m| m.last())
                        .and_then(|m| m["content"].as_str())
                        .unwrap_or("");
                    (
                        StatusCode::OK,
                        Json(json!({
                            "id": "chatcmpl-mock",
                            "object": "chat.completion",
                            "model": body["model"],
                            "choices": [{
                                "index": 0,
                                "message": { "role": "assistant", "content": format!("oai:{last}") },
                                "finish_reason": "stop"
                            }],
                            "usage": {
                                "prompt_tokens": 7,
                                "completion_tokens": 5,
                                "total_tokens": 12
                            }
                        })),
                    )
                },
            ),
        )
        .route(
            "/v1/messages",
            post(
                |State(st): State<Arc<MockAiState>>, headers: HeaderMap, Json(body): Json<JsonValue>| async move {
                    st.anthropic_chat_calls.fetch_add(1, Ordering::SeqCst);
                    if let Some(k) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
                        st.seen_anthropic_keys.lock().unwrap().push(k.to_string());
                    }
                    let last = body["messages"]
                        .as_array()
                        .and_then(|m| m.last())
                        .and_then(|m| m["content"].as_str())
                        .unwrap_or("");
                    (
                        StatusCode::OK,
                        Json(json!({
                            "id": "msg_mock",
                            "type": "message",
                            "role": "assistant",
                            "model": body["model"],
                            "content": [{ "type": "text", "text": format!("claude:{last}") }],
                            "usage": {
                                "input_tokens": 9,
                                "output_tokens": 6
                            }
                        })),
                    )
                },
            ),
        )
        .with_state(s);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, state)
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

#[test]
fn unconfigured_embed_and_generate_refuse_and_legacy_arithmetic_hooks_are_removed() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    let embed_err = q(&db, "SELECT embed('hello')").unwrap_err();
    let embed_msg = embed_err.to_string();
    assert!(
        embed_msg.contains("[ai] default_embedding"),
        "expected [ai] default_embedding in refusal, got: {embed_msg}"
    );
    assert!(
        matches!(embed_err.raised_sqlstate(), Some("0A000" | "55000")),
        "expected SQLSTATE 0A000 or 55000, got: {embed_err:?}"
    );

    let gen_err = q(&db, "SELECT generate('summarize')").unwrap_err();
    let gen_msg = gen_err.to_string();
    assert!(
        gen_msg.contains("[ai] default_chat"),
        "expected [ai] default_chat in refusal, got: {gen_msg}"
    );
    assert!(
        matches!(gen_err.raised_sqlstate(), Some("0A000" | "55000")),
        "expected SQLSTATE 0A000 or 55000, got: {gen_err:?}"
    );

    // Arithmetic stand-ins predict() and infer() are removed.
    assert!(
        q(&db, "SELECT predict('sum', ARRAY[1.0, 2.0])").is_err(),
        "predict() should no longer exist"
    );
    assert!(
        q(&db, "SELECT infer('mean', ARRAY[1.0, 2.0])").is_err(),
        "infer() should no longer exist"
    );

    // RERANK BY is an explicit syntax/unsupported error naming RERANK BY.
    let rerank_err = q(
        &db,
        "SELECT * FROM _hdb_graph_nodes WITH CONTEXT ('seed' EXPAND 1 HOPS RERANK BY bm25)",
    )
    .unwrap_err()
    .to_string();
    assert!(
        rerank_err.contains("RERANK BY"),
        "expected RERANK BY error, got: {rerank_err}"
    );

    // hdb_features reports unconfigured AI capabilities as false.
    let rows = q(
        &db,
        "SELECT name, compiled FROM hdb_features WHERE name IN ('ai-embedding', 'ai-chat') ORDER BY name",
    )
    .unwrap();
    assert_eq!(rows.len(), 2, "expected ai-chat and ai-embedding rows in hdb_features");
    assert_eq!(
        rows[0].values,
        vec![Value::String("ai-chat".into()), Value::Boolean(false)]
    );
    assert_eq!(
        rows[1].values,
        vec![Value::String("ai-embedding".into()), Value::Boolean(false)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn configured_providers_embed_once_per_statement_reload_keys_enforce_caps_and_audit() {
    let _serial = AUDIT_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let _audit_guard = AuditGuard;

    let (addr, mock) = start_mock_ai_server().await;
    let dir = tempfile::tempdir().unwrap();
    let oai_key_path = dir.path().join("oai.key");
    let claude_key_path = dir.path().join("claude.key");
    std::fs::write(&oai_key_path, "sk-super-secret-oai-v1\n").unwrap();
    std::fs::write(&claude_key_path, "sk-ant-secret-v1\n").unwrap();

    // Non-loopback plain HTTP is rejected at config validation.
    let bad_http_toml = format!(
        r#"
[ai]
default_embedding = "bad"
[ai.provider.bad]
kind = "openai-compatible"
base_url = "http://example.com/v1"
model = "text-embedding-3-small"
api_key_file = "{}"
"#,
        oai_key_path.display()
    );
    let (bad_cfg, _) = Config::load_report(&bad_http_toml).unwrap();
    let mut provider_copy = Config::in_memory();
    provider_copy.ai.provider = bad_cfg.ai.provider.clone();
    assert!(!provider_copy.ai.provider.is_empty());
    assert!(
        bad_cfg.validate().is_err(),
        "non-loopback http base_url must fail validate"
    );

    // Inline api_key in TOML is rejected (must use api_key_file).
    let inline_key_toml = r#"
[ai]
default_embedding = "bad"
[ai.provider.bad]
kind = "openai-compatible"
base_url = "https://api.example.com"
model = "m"
api_key = "sk-inline-forbidden"
"#;
    let inline_check = Config::load_report(inline_key_toml);
    assert!(
        inline_check.is_err() || inline_check.as_ref().is_ok_and(|(_, warnings)| !warnings.is_empty()),
        "inline api_key in [ai.provider] must not be accepted silently"
    );

    let data_dir = dir.path().join("db");
    let config_path = dir.path().join("heliosdb.toml");
    let toml_body = format!(
        r#"
[storage]
path = "{}"
memory_only = false

[audit]
enabled = true
log_ai_content = false

[ai]
default_embedding = "oai"
default_chat = "claude"

[ai.provider.oai]
kind = "openai-compatible"
base_url = "http://{addr}"
api_key_file = "{}"
model = "mock-embed-v1"
connect_timeout_ms = 3000
request_timeout_ms = 5000
rate_per_role_per_min = 50
spend_cap_tokens_per_role_per_day = 500

[ai.provider.claude]
kind = "anthropic"
base_url = "http://{addr}"
api_key_file = "{}"
model = "claude-mock-v1"
connect_timeout_ms = 3000
request_timeout_ms = 5000
rate_per_role_per_min = 3
spend_cap_tokens_per_role_per_day = 100
"#,
        data_dir.display(),
        oai_key_path.display(),
        claude_key_path.display()
    );
    std::fs::write(&config_path, &toml_body).unwrap();
    let (cfg, warnings) = Config::load_report(&toml_body).unwrap();
    assert!(warnings.is_empty(), "unexpected config warnings: {warnings:?}");
    cfg.validate().unwrap();

    // Secret never appears in Debug output.
    let debug_str = format!("{cfg:?}");
    assert!(!debug_str.contains("sk-super-secret-oai-v1"));
    assert!(!debug_str.contains("sk-ant-secret-v1"));

    let audit_dir = dir.path().join("audit");
    let mut audit_cfg = AuditConfig {
        enabled: true,
        log_path: Some(audit_dir.clone()),
        events: vec![EventClass::Read, EventClass::Write, EventClass::Admin],
        ..AuditConfig::default()
    };
    let _ = &mut audit_cfg;
    audit::sink::install(&audit_cfg, Some(&data_dir), "ai-test").unwrap();

    let db = EmbeddedDatabase::with_config(cfg).unwrap();

    // Secret never appears in SHOW ALL or hdb_settings.
    let settings_rows = q(&db, "SELECT name, value FROM hdb_settings").unwrap();
    for row in &settings_rows {
        let rendered = format!("{row:?}");
        assert!(!rendered.contains("sk-super-secret-oai-v1"));
        assert!(!rendered.contains("sk-ant-secret-v1"));
    }

    // hdb_features reports both AI capabilities as configured.
    let feat = q(
        &db,
        "SELECT name, compiled FROM hdb_features WHERE name IN ('ai-chat', 'ai-embedding') ORDER BY name",
    )
    .unwrap();
    assert_eq!(
        feat[0].values,
        vec![Value::String("ai-chat".into()), Value::Boolean(true)]
    );
    assert_eq!(
        feat[1].values,
        vec![Value::String("ai-embedding".into()), Value::Boolean(true)]
    );

    // ORDER BY v <=> embed('<const>') evaluates embed() ONCE per statement across a 6-row table!
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, v VECTOR(3))")
        .unwrap();
    for (id, v) in [
        (1, "[1.0, 0.0, 0.0]"),
        (2, "[0.9, 0.1, 0.0]"),
        (3, "[0.0, 1.0, 0.0]"),
        (4, "[0.0, 0.9, 0.1]"),
        (5, "[0.0, 0.0, 1.0]"),
        (6, "[0.1, 0.0, 0.9]"),
    ] {
        db.execute(&format!("INSERT INTO items VALUES ({id}, '{v}')")).unwrap();
    }

    let before_embed = mock.embed_calls.load(Ordering::SeqCst);
    let top = q(&db, "SELECT id FROM items ORDER BY v <=> embed('alpha topic') LIMIT 2").unwrap();
    let after_embed = mock.embed_calls.load(Ordering::SeqCst);
    assert_eq!(
        after_embed - before_embed,
        1,
        "embed('<const>') in ORDER BY must be evaluated once per statement, not per row"
    );
    assert_eq!(top[0].values[0], Value::Int4(1));
    assert_eq!(top[1].values[0], Value::Int4(2));

    // Parameterized form (`embed($1)`) also evaluates once per statement.
    let before_param = mock.embed_calls.load(Ordering::SeqCst);
    let top_param = db
        .query_params(
            "SELECT id FROM items ORDER BY v <=> embed($1) LIMIT 2",
            &[Value::String("beta topic".into())],
        )
        .unwrap();
    assert_eq!(mock.embed_calls.load(Ordering::SeqCst) - before_param, 1);
    assert_eq!(top_param[0].values[0], Value::Int4(3));

    // generate() uses default_chat (anthropic) or explicit provider option (oai).
    let g1 = q(&db, "SELECT generate('sensitive prompt text')").unwrap();
    assert_eq!(g1[0].values[0], Value::String("claude:sensitive prompt text".into()));

    let g2 = q(&db, "SELECT generate('hello openai', '{\"provider\":\"oai\"}'::jsonb)").unwrap();
    assert_eq!(g2[0].values[0], Value::String("oai:hello openai".into()));

    // Rotate api_key_file on disk and reload via SELECT pg_reload_conf().
    std::fs::write(&claude_key_path, "sk-ant-rotated-v2\n").unwrap();
    q(&db, "SELECT pg_reload_conf()").unwrap();
    let _ = q(&db, "SELECT generate('post reload')").unwrap();
    assert_eq!(
        mock.seen_anthropic_keys.lock().unwrap().last().map(String::as_str),
        Some("sk-ant-rotated-v2")
    );

    // Rate cap per role (claude has rate_per_role_per_min = 3; role `analyst` gets fresh bucket).
    db.execute("CREATE ROLE analyst LOGIN").unwrap();
    let sid = db.create_session("analyst", IsolationLevel::ReadCommitted).unwrap();
    for _ in 0..3 {
        q_sess(&db, sid, "SELECT generate('ping')").unwrap();
    }
    let rate_err = q_sess(&db, sid, "SELECT generate('fourth call')").unwrap_err();
    assert_eq!(rate_err.raised_sqlstate(), Some("53400"), "got: {rate_err:?}");

    // Audit records include provider, model, token counts, and omit prompt/output when log_ai_content = false.
    let records = audit::chain::read_all(&audit_dir).unwrap();
    let ai_entries: Vec<_> = records
        .iter()
        .filter(|r| r.entry.statement.contains("provider="))
        .collect();
    assert!(!ai_entries.is_empty(), "expected AI audit entries in {records:?}");
    for rec in &ai_entries {
        assert!(rec.entry.statement.contains("prompt_tokens="));
        assert!(!rec.entry.statement.contains("sensitive prompt text"));
    }

    // Reinstall audit sink with log_ai_content = true (via TOML) and verify content is included when opted in.
    let audit_dir2 = dir.path().join("audit_with_content");
    let (cfg_with_content, _) = Config::load_report(&format!(
        "[audit]\nenabled = true\nlog_path = \"{}\"\nlog_ai_content = true\n",
        audit_dir2.display()
    ))
    .unwrap();
    audit::sink::install(&cfg_with_content.audit, Some(&data_dir), "ai-test").unwrap();
    let _ = q(
        &db,
        "SELECT generate('audited content marker', '{\"provider\":\"oai\"}'::jsonb)",
    )
    .unwrap();
    let records2 = audit::chain::read_all(&audit_dir2).unwrap();
    assert!(
        records2
            .iter()
            .any(|r| r.entry.statement.contains("audited content marker")),
        "expected prompt content when [audit] log_ai_content = true: {records2:?}"
    );
}
