#![cfg(feature = "oads")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::sync::{Arc, Once};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request as HttpRequest, StatusCode};
use heliosdb_nano::api::routes::v1_routes;
use heliosdb_nano::api::server::AppState;
use heliosdb_nano::config::Config;
use heliosdb_nano::oads::core::spectx::DataPrManifest;
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};
use serde_json::{json, Value as JsonValue};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

const TEST_APPROVAL_KEY: &str = "oads-test-approval-secret-v01";
static INIT_APPROVAL_ENV: Once = Once::new();

fn open_db() -> EmbeddedDatabase {
    INIT_APPROVAL_ENV.call_once(|| {
        std::env::set_var("HELIOS_SPECTRX_APPROVAL_KEY", TEST_APPROVAL_KEY);
    });
    let mut cfg = Config::default();
    cfg.storage.memory_only = true;
    cfg.storage.time_travel_enabled = true;
    EmbeddedDatabase::with_config(cfg).expect("open db")
}

fn make_app(db: Arc<EmbeddedDatabase>) -> axum::Router<()> {
    let state = AppState {
        db,
        query_registry: Arc::new(heliosdb_nano::compute::QueryRegistry::new()),
        auth_bridge: None,
        oauth_registry: None,
        change_notifier: None,
    };
    v1_routes().with_state(state)
}

async fn http_json(
    app: &axum::Router<()>,
    method: &str,
    uri: &str,
    body: Option<JsonValue>,
    role: Option<&str>,
) -> (StatusCode, JsonValue) {
    let mut builder = HttpRequest::builder().method(method).uri(uri);
    let payload = match body {
        Some(v) => {
            builder = builder.header("content-type", "application/json");
            Body::from(serde_json::to_vec(&v).unwrap())
        }
        None => Body::empty(),
    };
    if let Some(r) = role {
        builder = builder.header("x-helios-role", r);
    }
    let resp = app.clone().oneshot(builder.body(payload).unwrap()).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    let json = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes).to_string() }));
    (status, json)
}

fn hmac_sha256_hex(key: &[u8], msg: &[u8]) -> String {
    const BLOCK_SIZE: usize = 64;
    let mut k_block = [0u8; BLOCK_SIZE];
    k_block[..key.len()].copy_from_slice(key);
    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= k_block[i];
        opad[i] ^= k_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(msg);
    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner.finalize());
    hex::encode(outer.finalize())
}

fn scalar_i64(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).expect(sql);
    match &rows[0].values[0] {
        Value::Int2(v) => i64::from(*v),
        Value::Int4(v) => i64::from(*v),
        Value::Int8(v) => *v,
        Value::Numeric(s) | Value::String(s) => s.trim().parse().expect("parse i64"),
        other => panic!("unexpected scalar value for {sql}: {other:?}"),
    }
}

#[test]
fn spx_at_01_full_lifecycle_commit_stays_in_proposal() {
    let db = open_db();
    db.execute("CREATE TABLE accounts (id INT PRIMARY KEY, balance INT)")
        .unwrap();
    db.execute("INSERT INTO accounts VALUES (1, 100), (2, 200)").unwrap();

    db.execute("BEGIN PROPOSAL reprice WITH (ttl = '10m', author = 'bot-a', reason = 'adjust')")
        .unwrap();
    db.execute("UPDATE accounts SET balance = 150 WHERE id = 1").unwrap();
    db.execute("COMMIT").unwrap();
    let notices = db.take_embedded_notices();
    assert!(
        notices.iter().any(|n| n.code == "01S01"),
        "expected 01S01 notice on proposal COMMIT, got {notices:?}"
    );
    assert_eq!(scalar_i64(&db, "SELECT balance FROM accounts WHERE id = 1"), 150);

    // Main must still be untouched before PROMOTE.
    let main_bal = {
        let sid = db.create_session("heliosdb", IsolationLevel::ReadCommitted).unwrap();
        let (rows, _) = db
            .query_with_columns_for_session(sid, "SELECT balance FROM accounts WHERE id = 1")
            .unwrap();
        let _ = db.destroy_session(sid);
        match &rows[0].values[0] {
            Value::Int4(v) => i64::from(*v),
            Value::Int8(v) => *v,
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(main_bal, 100);

    let (prove_rows, _) = db.query_with_columns("PROVE PROPOSAL reprice").unwrap();
    assert_eq!(prove_rows.len(), 1);
    assert_eq!(prove_rows[0].values[3], Value::Boolean(true));

    db.execute("PROMOTE PROPOSAL reprice REQUIRE PROOF WITH REBASE")
        .unwrap();
    assert_eq!(scalar_i64(&db, "SELECT balance FROM accounts WHERE id = 1"), 150);
}

#[test]
fn spx_at_02_all_six_guards_warn_and_block() {
    let db = open_db();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, qty INT)").unwrap();
    db.execute("INSERT INTO items VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
        .unwrap();

    db.execute("CREATE GUARD g_no_drop (NO_DDL_DROP) SEVERITY BLOCK")
        .unwrap();
    db.execute("CREATE GUARD g_no_trunc (NO_TRUNCATE) SEVERITY BLOCK")
        .unwrap();
    db.execute("CREATE GUARD g_max_rows (MAX_ROWS_AFFECTED 2) SEVERITY BLOCK")
        .unwrap();
    db.execute("CREATE GUARD g_del_ratio ON items (MAX_DELETE_RATIO 0.25) SEVERITY BLOCK")
        .unwrap();
    db.execute("CREATE GUARD g_non_neg ON items CHECK (qty >= 0) SEVERITY BLOCK")
        .unwrap();
    db.execute(
        "CREATE GUARD g_warn_sum (ASSERT_INVARIANT sum_gt_200 AS (SELECT SUM(qty) > 200 FROM items)) SEVERITY WARN",
    )
    .unwrap();

    // Test WARN notice when sum <= 200 but all BLOCK guards pass.
    db.execute("BEGIN PROPOSAL ok_warn").unwrap();
    db.execute("UPDATE items SET qty = 15 WHERE id = 1").unwrap();
    let _ = db.query_with_columns("PROVE PROPOSAL ok_warn").unwrap();
    let notices = db.take_embedded_notices();
    assert!(notices.iter().any(|n| n.code == "01S01"), "expected WARN 01S01 notice");
    db.execute("ABORT PROPOSAL ok_warn").unwrap();

    // Fast-fail NO_DDL_DROP & NO_TRUNCATE.
    db.execute("BEGIN PROPOSAL bad_ddl").unwrap();
    let err = db.execute("DROP TABLE items").unwrap_err().to_string();
    assert!(err.contains("[SX001]"), "expected [SX001], got {err}");
    let err_t = db.execute("TRUNCATE TABLE items").unwrap_err().to_string();
    assert!(err_t.contains("[SX001]"), "expected [SX001], got {err_t}");
    db.execute("ABORT PROPOSAL bad_ddl").unwrap();

    // MAX_ROWS_AFFECTED + MAX_DELETE_RATIO + CHECK failures at PROVE.
    db.execute("BEGIN PROPOSAL bad_rows").unwrap();
    db.execute("UPDATE items SET qty = -5 WHERE id = 1").unwrap();
    db.execute("DELETE FROM items WHERE id = 2").unwrap();
    db.execute("DELETE FROM items WHERE id = 3").unwrap();
    let err_p = db
        .query_with_columns("PROVE PROPOSAL bad_rows")
        .unwrap_err()
        .to_string();
    assert!(err_p.contains("[SX001]"), "expected [SX001], got {err_p}");
    db.execute("ABORT PROPOSAL bad_rows").unwrap();
}

#[tokio::test]
async fn spx_at_03_ed25519_signing_tamper_and_anti_swap() {
    let db = Arc::new(open_db());
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    let app = make_app(Arc::clone(&db));

    db.execute("BEGIN PROPOSAL sig_test").unwrap();
    db.execute("UPDATE t SET v = 20 WHERE id = 1").unwrap();

    let (st, m_json) = http_json(&app, "POST", "/spectx/proposals/sig_test/prove", Some(json!({})), None).await;
    assert_eq!(st, StatusCode::OK, "{m_json}");
    let manifest: DataPrManifest = serde_json::from_value(m_json.clone()).unwrap();
    assert_eq!(manifest.signature_alg, "ed25519");

    let (_, v_ok) = http_json(&app, "POST", "/spectx/verify", Some(m_json), None).await;
    assert_eq!(v_ok["valid"], json!(true));

    let mut tampered = manifest.clone();
    tampered.rows_updated = 99;
    let (_, v_bad) = http_json(
        &app,
        "POST",
        "/spectx/verify",
        Some(serde_json::to_value(&tampered).unwrap()),
        None,
    )
    .await;
    assert_eq!(v_bad["valid"], json!(false));

    // SIGN WITH NONE dev mode.
    let (st, dev_json) = http_json(
        &app,
        "POST",
        "/spectx/proposals/sig_test/prove",
        Some(json!({"sign_mode": "none"})),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{dev_json}");
    let dev: DataPrManifest = serde_json::from_value(dev_json.clone()).unwrap();
    assert_eq!(dev.signature_alg, "none");
    let (_, v_dev) = http_json(&app, "POST", "/spectx/verify", Some(dev_json), None).await;
    assert_eq!(v_dev["valid"], json!(true));

    // Anti-swap: mutate branch after PROVE, then REQUIRE PROOF must fail with [SX005].
    let digest = dev.manifest_sha256.clone().unwrap();
    db.execute("UPDATE t SET v = 30 WHERE id = 1").unwrap();
    let err = db
        .execute(&format!("PROMOTE PROPOSAL sig_test REQUIRE PROOF '{digest}'"))
        .unwrap_err()
        .to_string();
    assert!(err.contains("[SX005]"), "expected [SX005], got {err}");
}

#[tokio::test]
async fn spx_at_04_toctou_write_skew_blocked_at_promote() {
    let db = Arc::new(open_db());
    db.execute("CREATE TABLE accounts (id INT PRIMARY KEY, balance INT)")
        .unwrap();
    db.execute("INSERT INTO accounts VALUES (1, 60), (2, 60)").unwrap();
    db.execute("CREATE GUARD total_min (ASSERT_INVARIANT sum_ge_50 AS (SELECT SUM(balance) >= 50 FROM accounts)) SEVERITY BLOCK").unwrap();
    let app = make_app(Arc::clone(&db));

    let (s1, _) = http_json(&app, "POST", "/proposals", Some(json!({"name": "p1"})), None).await;
    let (s2, _) = http_json(&app, "POST", "/proposals", Some(json!({"name": "p2"})), None).await;
    assert_eq!(s1, StatusCode::OK);
    assert_eq!(s2, StatusCode::OK);

    // Disjoint row writes: each alone leaves sum = 60 >= 50, both together yield sum = 0 < 50!
    let (e1, _) = http_json(
        &app,
        "POST",
        "/proposals/p1/execute",
        Some(json!({"sql": "UPDATE accounts SET balance = 0 WHERE id = 1"})),
        None,
    )
    .await;
    let (e2, _) = http_json(
        &app,
        "POST",
        "/proposals/p2/execute",
        Some(json!({"sql": "UPDATE accounts SET balance = 0 WHERE id = 2"})),
        None,
    )
    .await;
    assert_eq!(e1, StatusCode::OK);
    assert_eq!(e2, StatusCode::OK);

    // Both pass PROVE independently.
    let (pv1, b1) = http_json(&app, "POST", "/proposals/p1/prove", Some(json!({})), None).await;
    let (pv2, b2) = http_json(&app, "POST", "/proposals/p2/prove", Some(json!({})), None).await;
    assert_eq!(pv1, StatusCode::OK, "{b1}");
    assert_eq!(pv2, StatusCode::OK, "{b2}");

    // First promotes cleanly (sum = 60).
    let (pm1, r1) = http_json(
        &app,
        "POST",
        "/proposals/p1/promote",
        Some(json!({"require_proof": true, "with_rebase": true})),
        None,
    )
    .await;
    assert_eq!(pm1, StatusCode::OK, "{r1}");
    assert_eq!(scalar_i64(&db, "SELECT SUM(balance) FROM accounts"), 60);

    // Second hits post-rebase invariant check inside the atomic transaction -> [SX001]!
    let (pm2, r2) = http_json(
        &app,
        "POST",
        "/proposals/p2/promote",
        Some(json!({"require_proof": true, "with_rebase": true})),
        None,
    )
    .await;
    assert_ne!(pm2, StatusCode::OK, "second promote must fail: {r2}");
    let text = r2.to_string();
    assert!(text.contains("[SX001]"), "expected [SX001], got {text}");
    assert_eq!(scalar_i64(&db, "SELECT balance FROM accounts WHERE id = 1"), 0);
    assert_eq!(scalar_i64(&db, "SELECT balance FROM accounts WHERE id = 2"), 60);
}

#[test]
fn spx_at_05_revert_restores_and_detects_post_promote_divergence() {
    let db = open_db();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO t VALUES (1, 100), (2, 200)").unwrap();

    db.execute("BEGIN PROPOSAL r1").unwrap();
    db.execute("UPDATE t SET v = 111 WHERE id = 1").unwrap();
    db.execute("PROMOTE PROPOSAL r1").unwrap();
    assert_eq!(scalar_i64(&db, "SELECT v FROM t WHERE id = 1"), 111);

    db.execute("REVERT PROPOSAL r1").unwrap();
    assert_eq!(scalar_i64(&db, "SELECT v FROM t WHERE id = 1"), 100);

    // Diverged row after promote must fail REVERT with [SX003].
    db.execute("BEGIN PROPOSAL r2").unwrap();
    db.execute("UPDATE t SET v = 222 WHERE id = 2").unwrap();
    db.execute("PROMOTE PROPOSAL r2").unwrap();
    db.execute("UPDATE t SET v = 999 WHERE id = 2").unwrap();

    let err = db.execute("REVERT PROPOSAL r2").unwrap_err().to_string();
    assert!(err.contains("[SX003]"), "expected [SX003], got {err}");
    assert_eq!(scalar_i64(&db, "SELECT v FROM t WHERE id = 2"), 999);
}

#[tokio::test]
async fn spx_at_06_race_proposals_scores_promotes_and_discards() {
    let db = Arc::new(open_db());
    db.execute("CREATE TABLE scores (id INT PRIMARY KEY, val INT)").unwrap();
    db.execute("INSERT INTO scores VALUES (1, 10)").unwrap();
    let app = make_app(Arc::clone(&db));

    let (_, b1) = http_json(&app, "POST", "/proposals", Some(json!({"name": "cand_low"})), None).await;
    let (_, b2) = http_json(&app, "POST", "/proposals", Some(json!({"name": "cand_high"})), None).await;
    let loser_branch = b1["branch_name"].as_str().unwrap().to_string();
    let _ = b2;

    http_json(
        &app,
        "POST",
        "/proposals/cand_low/execute",
        Some(json!({"sql": "UPDATE scores SET val = 25 WHERE id = 1"})),
        None,
    )
    .await;
    http_json(
        &app,
        "POST",
        "/proposals/cand_high/execute",
        Some(json!({"sql": "UPDATE scores SET val = 95 WHERE id = 1"})),
        None,
    )
    .await;

    let (rows, _) = db
        .query_with_columns(
            "RACE 2 PROPOSALS (cand_low, cand_high) SCORE BY (SELECT val FROM scores WHERE id = 1) DESC TIMEOUT 5s DISCARD LOSERS PROMOTE WINNER",
        )
        .unwrap();
    assert_eq!(rows[0].values[0], Value::String("cand_high".into()));
    assert_eq!(rows[0].values[1], Value::Boolean(true));
    assert_eq!(scalar_i64(&db, "SELECT val FROM scores WHERE id = 1"), 95);
    assert!(
        db.storage.resolve_active_branch(&loser_branch).is_err(),
        "loser must be discarded"
    );
}

#[tokio::test]
async fn spx_at_07_privileges_and_detached_approval_token() {
    let db = Arc::new(open_db());
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT)").unwrap();
    db.execute("INSERT INTO docs VALUES (1, 'orig')").unwrap();
    db.execute("CREATE ROLE agent_u LOGIN").unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE ON docs TO agent_u").unwrap();
    let app = make_app(Arc::clone(&db));

    let (st, _) = http_json(
        &app,
        "POST",
        "/proposals",
        Some(json!({"name": "priv_p"})),
        Some("agent_u"),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, ex) = http_json(
        &app,
        "POST",
        "/proposals/priv_p/execute",
        Some(json!({"sql": "UPDATE docs SET body = 'updated' WHERE id = 1"})),
        Some("agent_u"),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ex}");

    let (st, m_json) = http_json(
        &app,
        "POST",
        "/proposals/priv_p/prove",
        Some(json!({})),
        Some("agent_u"),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{m_json}");
    let digest = m_json["manifest_sha256"].as_str().unwrap().to_string();

    // Non-superuser PROMOTE without token must fail with permission denied (403 / 42501).
    let (st_deny, deny_body) = http_json(
        &app,
        "POST",
        "/proposals/priv_p/promote",
        Some(json!({"require_proof": true})),
        Some("agent_u"),
    )
    .await;
    assert_eq!(
        st_deny,
        StatusCode::FORBIDDEN,
        "expected 403, got {st_deny}: {deny_body}"
    );

    // With valid detached HMAC-SHA256 approval token, non-superuser succeeds!
    let token = hmac_sha256_hex(TEST_APPROVAL_KEY.as_bytes(), digest.as_bytes());
    let (st_ok, ok_body) = http_json(
        &app,
        "POST",
        "/proposals/priv_p/promote",
        Some(json!({"require_proof": true, "expected_sha256": digest, "approval_token": token})),
        Some("agent_u"),
    )
    .await;
    assert_eq!(st_ok, StatusCode::OK, "{ok_body}");
    let rows = db.query("SELECT body FROM docs WHERE id = 1", &[]).unwrap();
    assert_eq!(rows[0].values[0], Value::String("updated".into()));
}

#[tokio::test]
async fn spx_at_08_zero_tax_100_open_proposals() {
    let db = Arc::new(open_db());
    db.execute("CREATE TABLE kv (id INT PRIMARY KEY, v INT)").unwrap();
    for i in 1..=100 {
        db.execute(&format!("INSERT INTO kv VALUES ({i}, {})", i * 10)).unwrap();
    }
    let app = make_app(Arc::clone(&db));

    let measure_tps = |db: &Arc<EmbeddedDatabase>| -> f64 {
        let mut samples = Vec::new();
        for _ in 0..3 {
            let start = Instant::now();
            let stop = start + Duration::from_millis(80);
            let total: usize = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..8)
                    .map(|tid| {
                        let db = Arc::clone(db);
                        scope.spawn(move || {
                            let mut ops = 0usize;
                            let mut k = tid + 1;
                            while Instant::now() < stop {
                                let id = ((k + ops) % 100) + 1;
                                let _ = db.query(&format!("SELECT v FROM kv WHERE id = {id}"), &[]);
                                ops += 1;
                                k += 1;
                            }
                            ops
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).sum()
            });
            samples.push(total as f64 / start.elapsed().as_secs_f64());
        }
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        samples[1]
    };

    let _ = measure_tps(&db);
    let baseline = measure_tps(&db);

    for i in 0..100 {
        let (st, _) = http_json(
            &app,
            "POST",
            "/proposals",
            Some(json!({"name": format!("idle_p_{i}")})),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }
    let with_100 = measure_tps(&db);
    let ratio = with_100 / baseline.max(1.0);
    println!("SPX-AT-08 baseline={baseline:.0} qps, 100_proposals={with_100:.0} qps, ratio={ratio:.3}x");
    assert!(
        ratio >= 0.90,
        "severe throughput drop with 100 open proposals: ratio={ratio:.3}x (baseline={baseline:.0}, with_100={with_100:.0})"
    );
}

#[tokio::test]
async fn http_and_mcp_spectx_end_to_end() {
    let db = Arc::new(open_db());
    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, amount INT)")
        .unwrap();
    db.execute("INSERT INTO orders VALUES (1, 50)").unwrap();
    let app = make_app(Arc::clone(&db));

    let (st, _) = http_json(
        &app,
        "POST",
        "/proposals",
        Some(json!({"name": "http_p", "reason": "http test"})),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = http_json(
        &app,
        "POST",
        "/proposals/http_p/execute",
        Some(json!({"sql": "INSERT INTO orders VALUES (2, 75)"})),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, m_json) = http_json(&app, "POST", "/spectx/proposals/http_p/prove", Some(json!({})), None).await;
    assert_eq!(st, StatusCode::OK);
    let manifest: DataPrManifest = serde_json::from_value(m_json.clone()).unwrap();
    assert_eq!(manifest.rows_inserted, 1);

    let (st, v_json) = http_json(&app, "POST", "/spectx/verify", Some(m_json), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v_json["valid"], json!(true));

    let (st, _) = http_json(
        &app,
        "POST",
        "/proposals/http_p/promote",
        Some(json!({"require_proof": true})),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(scalar_i64(&db, "SELECT COUNT(*) FROM orders"), 2);

    // MCP spectx/* tools + should_route_to_proposal check.
    let tools = heliosdb_nano::mcp::tools::list_tools();
    for expected in [
        "spectx/begin_proposal",
        "spectx/exec_in_proposal",
        "spectx/diff_proposal",
        "spectx/prove_proposal",
        "spectx/race_proposals",
        "spectx/promote_proposal",
        "spectx/revert_proposal",
    ] {
        assert!(tools.iter().any(|t| t.name == expected), "missing MCP tool {expected}");
    }

    let b = heliosdb_nano::mcp::tools::call_tool(Some(&db), "spectx/begin_proposal", json!({"name": "mcp_p"}));
    assert!(!b.is_error, "{:?}", b.payload);
    let e = heliosdb_nano::mcp::tools::call_tool(
        Some(&db),
        "spectx/exec_in_proposal",
        json!({"proposal": "mcp_p", "sql": "INSERT INTO orders VALUES (3, 99)"}),
    );
    assert!(!e.is_error, "{:?}", e.payload);
    let d = heliosdb_nano::mcp::tools::call_tool(Some(&db), "spectx/diff_proposal", json!({"proposal": "mcp_p"}));
    assert!(!d.is_error, "{:?}", d.payload);
    let pv = heliosdb_nano::mcp::tools::call_tool(Some(&db), "spectx/prove_proposal", json!({"proposal": "mcp_p"}));
    assert!(!pv.is_error, "{:?}", pv.payload);
    let pm = heliosdb_nano::mcp::tools::call_tool(
        Some(&db),
        "spectx/promote_proposal",
        json!({"proposal": "mcp_p", "require_proof": true}),
    );
    assert!(!pm.is_error, "{:?}", pm.payload);
    assert_eq!(scalar_i64(&db, "SELECT COUNT(*) FROM orders"), 3);

    let mut mcp_cfg = heliosdb_nano::config::McpConfig::default();
    assert!(!heliosdb_nano::mcp::tools::should_route_to_proposal(
        &mcp_cfg,
        "INSERT INTO x VALUES (1)"
    ));
    mcp_cfg.proposal_by_default = true;
    assert!(heliosdb_nano::mcp::tools::should_route_to_proposal(
        &mcp_cfg,
        "INSERT INTO x VALUES (1)"
    ));
    assert!(!heliosdb_nano::mcp::tools::should_route_to_proposal(
        &mcp_cfg,
        "SELECT * FROM x"
    ));
}

#[tokio::test]
async fn spectx_d5_inline_guards_enforced_across_prove_promote_race_and_ddl() {
    let db = Arc::new(open_db());
    db.execute("CREATE TABLE d5_acct (id INT PRIMARY KEY, balance INT)")
        .unwrap();
    db.execute("INSERT INTO d5_acct VALUES (1, 100)").unwrap();
    let app = make_app(Arc::clone(&db));

    // Malformed inline guard is rejected upfront at begin_proposal.
    let (st, bad_begin) = http_json(
        &app,
        "POST",
        "/proposals",
        Some(json!({"name": "bad_guard_p", "inline_guards": ["NOT VALID GUARD SYNTAX ???"]})),
        None,
    )
    .await;
    assert!(st.is_client_error(), "invalid inline guard must fail upfront: {st} {bad_begin}");

    // SQL BEGIN PROPOSAL with inline CHECK guard blocks PROVE, PROMOTE, and fast-fail DDL.
    db.execute("BEGIN PROPOSAL sql_g GUARD 'ON d5_acct CHECK (balance >= 0) SEVERITY BLOCK'")
        .unwrap();
    db.execute("UPDATE d5_acct SET balance = -10 WHERE id = 1").unwrap();
    let prove_err = db.query_with_columns("PROVE PROPOSAL sql_g").unwrap_err().to_string();
    assert!(prove_err.contains("[SX001]"), "expected [SX001] on PROVE, got {prove_err}");
    let promote_err = db
        .execute("PROMOTE PROPOSAL sql_g")
        .unwrap_err()
        .to_string();
    assert!(
        promote_err.contains("[SX001]") || promote_err.contains("[SX004]"),
        "expected guard/proof failure on PROMOTE, got {promote_err}"
    );
    db.execute("ABORT PROPOSAL sql_g").unwrap();

    // Fast-fail DDL inline guard checked inside record_and_check_proposal_ddl.
    db.execute("BEGIN PROPOSAL ddl_g WITH (guard = 'NO_DDL_DROP')").unwrap();
    let ddl_err = db.execute("DROP TABLE d5_acct").unwrap_err().to_string();
    assert!(ddl_err.contains("[SX001]"), "expected [SX001] fast-fail DDL, got {ddl_err}");
    db.execute("ABORT PROPOSAL ddl_g").unwrap();

    // HTTP race_proposals must also enforce inline guards on candidates.
    let (st, _) = http_json(
        &app,
        "POST",
        "/proposals",
        Some(json!({
            "name": "race_bad",
            "inline_guards": ["ON d5_acct CHECK (balance >= 0) SEVERITY BLOCK"]
        })),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = http_json(
        &app,
        "POST",
        "/proposals/race_bad/execute",
        Some(json!({"sql": "UPDATE d5_acct SET balance = -1 WHERE id = 1"})),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = http_json(
        &app,
        "POST",
        "/proposals",
        Some(json!({
            "name": "race_good",
            "inline_guards": ["ON d5_acct CHECK (balance >= 0) SEVERITY BLOCK"]
        })),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = http_json(
        &app,
        "POST",
        "/proposals/race_good/execute",
        Some(json!({"sql": "UPDATE d5_acct SET balance = 200 WHERE id = 1"})),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, race_resp) = http_json(
        &app,
        "POST",
        "/proposals/race",
        Some(json!({
            "proposals": ["race_bad", "race_good"],
            "score_expr": "SELECT balance FROM d5_acct WHERE id = 1",
            "promote_winner": true
        })),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{race_resp}");
    assert_eq!(race_resp["winner"], json!("race_good"), "{race_resp}");
    assert_eq!(scalar_i64(&db, "SELECT balance FROM d5_acct WHERE id = 1"), 200);
}

#[tokio::test]
async fn spectx_http_branch_execute_allows_proposal_verbs_and_rejects_plain_begin() {
    let db = Arc::new(open_db());
    db.execute("CREATE TABLE d5_acct (id INT PRIMARY KEY, balance INT)").unwrap();
    let full_app = heliosdb_nano::api::ApiServer::new("127.0.0.1:0".parse().unwrap(), Arc::clone(&db)).into_router();

    let (st_prop, resp_prop) = http_json(
        &full_app,
        "POST",
        "/v1/branches/main/execute",
        Some(json!({"sql": "BEGIN PROPOSAL http_g GUARD 'ON d5_acct CHECK (balance >= 0) SEVERITY BLOCK'"})),
        None,
    )
    .await;
    assert_eq!(st_prop, StatusCode::OK, "{resp_prop}");
    let (st_abort, resp_abort) = http_json(
        &full_app,
        "POST",
        "/v1/branches/main/execute",
        Some(json!({"sql": "ABORT PROPOSAL http_g"})),
        None,
    )
    .await;
    assert_eq!(st_abort, StatusCode::OK, "{resp_abort}");

    let (st_begin, resp_begin) = http_json(
        &full_app,
        "POST",
        "/v1/branches/main/execute",
        Some(json!({"sql": "BEGIN"})),
        None,
    )
    .await;
    assert_eq!(st_begin, StatusCode::UNPROCESSABLE_ENTITY, "{resp_begin}");
}
