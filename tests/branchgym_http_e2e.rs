#![cfg(feature = "oads")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request as HttpRequest, StatusCode};
use heliosdb_nano::api::routes::v1_routes;
use heliosdb_nano::api::server::AppState;
use heliosdb_nano::config::Config;
use heliosdb_nano::oads::core::branchgym::{ForkBatchRequest, StepBatchRequest, StepItem, VerifyBatchRequest};
use heliosdb_nano::{EmbeddedDatabase, Value};
use serde_json::{json, Value as JsonValue};
use tower::ServiceExt;

fn open_db() -> EmbeddedDatabase {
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
) -> (StatusCode, JsonValue) {
    let mut builder = HttpRequest::builder().method(method).uri(uri);
    let payload = match body {
        Some(v) => {
            builder = builder.header("content-type", "application/json");
            Body::from(serde_json::to_vec(&v).unwrap())
        }
        None => Body::empty(),
    };
    let resp = app.clone().oneshot(builder.body(payload).unwrap()).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    let json = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes).to_string() }));
    (status, json)
}

#[test]
fn bgym_at_01_fork_batch_64_isolated() {
    let db = open_db();
    db.execute("CREATE TABLE env (id INT PRIMARY KEY, score INT)").unwrap();
    db.execute("INSERT INTO env VALUES (1, 0)").unwrap();

    let resp = db
        .gym_fork_batch(ForkBatchRequest {
            batch_id: Some("b64".into()),
            parent: "main".into(),
            count: 64,
            ttl_ms: Some(60_000),
            max_delta_bytes: None,
        })
        .unwrap();
    assert_eq!(resp.branches.len(), 64);
    println!("BGYM-AT-01 fork_batch(64) elapsed_ms={:.2}", resp.elapsed_ms);

    let steps: Vec<StepItem> = resp
        .branches
        .iter()
        .enumerate()
        .map(|(i, b)| StepItem {
            branch: b.clone(),
            sql: format!("UPDATE env SET score = {} WHERE id = 1", i + 1),
        })
        .collect();
    let step_resp = db
        .gym_step_batch(StepBatchRequest {
            steps,
            step_timeout_ms: 5_000,
        })
        .unwrap();
    assert!(step_resp.outcomes.iter().all(|o| o.ok));

    // Main must remain untouched at 0.
    let main_rows = db.query("SELECT score FROM env WHERE id = 1", &[]).unwrap();
    assert_eq!(main_rows[0].values[0], Value::Int4(0));

    let verify = db
        .gym_verify_batch(VerifyBatchRequest {
            branches: resp.branches.clone(),
            verifier_sql: "SELECT score FROM env WHERE id = 1".into(),
            timeout_ms: 5_000,
            include_diff_hash: false,
            base_branch: "main".into(),
        })
        .unwrap();
    assert_eq!(verify.outcomes.len(), 64);
    assert!((verify.mean_reward - 32.5).abs() < 1e-6);

    let dropped = db.gym_destroy_batch("b64").unwrap();
    assert_eq!(dropped, 64);
}

#[test]
fn bgym_at_02_reset_branch_sub_ms_latency() {
    let db = open_db();
    db.execute("CREATE TABLE env (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO env VALUES (1, 42)").unwrap();
    let fork = db
        .gym_fork_batch(ForkBatchRequest {
            batch_id: Some("lat".into()),
            parent: "main".into(),
            count: 1,
            ttl_ms: Some(60_000),
            max_delta_bytes: None,
        })
        .unwrap();
    let br = &fork.branches[0];

    let mut samples_us = Vec::with_capacity(50);
    for iter in 0..50 {
        let step = db
            .gym_step_batch(StepBatchRequest {
                steps: vec![StepItem {
                    branch: br.clone(),
                    sql: format!("UPDATE env SET v = {} WHERE id = 1", 100 + iter),
                }],
                step_timeout_ms: 5_000,
            })
            .unwrap();
        assert!(step.outcomes[0].ok);
        let reset = db.gym_reset_branch(br, true).unwrap();
        samples_us.push(reset.elapsed_us);
    }
    samples_us.sort_unstable();
    let p50 = samples_us[samples_us.len() / 2];
    let p99 = samples_us[(samples_us.len() * 99) / 100];
    println!("BGYM-AT-02 reset_branch p50={p50}us p99={p99}us");
    assert!(p50 < 2_000, "reset_branch p50 too high: {p50}us");

    // Verify restored to original 42.
    let v = db
        .gym_verify_batch(VerifyBatchRequest {
            branches: vec![br.clone()],
            verifier_sql: "SELECT v FROM env WHERE id = 1".into(),
            timeout_ms: 5_000,
            include_diff_hash: false,
            base_branch: "main".into(),
        })
        .unwrap();
    assert_eq!(v.outcomes[0].reward, 42.0);
    let _ = db.gym_destroy_batch("lat");
}

#[test]
fn bgym_at_03_04_quota_bg001_and_parallel_isolation() {
    let db = open_db();
    db.execute("CREATE TABLE blob (id INT PRIMARY KEY, body TEXT)").unwrap();
    let fork = db
        .gym_fork_batch(ForkBatchRequest {
            batch_id: Some("quota".into()),
            parent: "main".into(),
            count: 2,
            ttl_ms: Some(60_000),
            max_delta_bytes: Some(512),
        })
        .unwrap();
    let b0 = &fork.branches[0];
    let b1 = &fork.branches[1];

    let big = "x".repeat(900);
    let steps = db
        .gym_step_batch(StepBatchRequest {
            steps: vec![
                StepItem {
                    branch: b0.clone(),
                    sql: format!("INSERT INTO blob VALUES (1, '{big}')"),
                },
                StepItem {
                    branch: b1.clone(),
                    sql: "INSERT INTO blob VALUES (1, 'tiny')".into(),
                },
            ],
            step_timeout_ms: 5_000,
        })
        .unwrap();
    assert!(!steps.outcomes[0].ok, "oversized write must fail BG001");
    assert_eq!(steps.outcomes[0].sqlstate.as_deref(), Some("53100"));
    assert!(
        steps.outcomes[0].error.as_deref().unwrap_or("").contains("[BG001]"),
        "expected [BG001], got {:?}",
        steps.outcomes[0].error
    );
    assert!(
        steps.outcomes[1].ok,
        "sibling branch must succeed: {:?}",
        steps.outcomes[1].error
    );

    // After RESET, quota resets to 0 so a small write succeeds on b0.
    db.gym_reset_branch(b0, true).unwrap();
    let retry = db
        .gym_step_batch(StepBatchRequest {
            steps: vec![StepItem {
                branch: b0.clone(),
                sql: "INSERT INTO blob VALUES (1, 'ok')".into(),
            }],
            step_timeout_ms: 5_000,
        })
        .unwrap();
    assert!(
        retry.outcomes[0].ok,
        "post-reset write should succeed: {:?}",
        retry.outcomes[0].error
    );
    let _ = db.gym_destroy_batch("quota");
}

#[test]
fn bgym_at_05_readonly_verifier_grpo_and_diff_hash() {
    let db = open_db();
    db.execute("CREATE TABLE env (id INT PRIMARY KEY, r INT)").unwrap();
    db.execute("INSERT INTO env VALUES (1, 0)").unwrap();
    let fork = db
        .gym_fork_batch(ForkBatchRequest {
            batch_id: Some("ver".into()),
            parent: "main".into(),
            count: 2,
            ttl_ms: Some(60_000),
            max_delta_bytes: None,
        })
        .unwrap();
    let _ = db
        .gym_step_batch(StepBatchRequest {
            steps: vec![
                StepItem {
                    branch: fork.branches[0].clone(),
                    sql: "UPDATE env SET r = 1 WHERE id = 1".into(),
                },
                StepItem {
                    branch: fork.branches[1].clone(),
                    sql: "UPDATE env SET r = 3 WHERE id = 1".into(),
                },
            ],
            step_timeout_ms: 5_000,
        })
        .unwrap();

    // Mutating verifier SQL must be rejected!
    assert!(db
        .gym_verify_batch(VerifyBatchRequest {
            branches: fork.branches.clone(),
            verifier_sql: "DELETE FROM env".into(),
            timeout_ms: 5_000,
            include_diff_hash: false,
            base_branch: "main".into(),
        })
        .is_err());

    let res = db
        .gym_verify_batch(VerifyBatchRequest {
            branches: fork.branches.clone(),
            verifier_sql: "SELECT r FROM env WHERE id = 1".into(),
            timeout_ms: 5_000,
            include_diff_hash: true,
            base_branch: "main".into(),
        })
        .unwrap();
    assert!((res.outcomes[0].advantage + 1.0).abs() < 1e-6);
    assert!((res.outcomes[1].advantage - 1.0).abs() < 1e-6);
    assert_eq!(res.outcomes[0].diff_hash.as_deref().map(str::len), Some(64));
    assert_ne!(res.outcomes[0].diff_hash, res.outcomes[1].diff_hash);
    let _ = db.gym_destroy_batch("ver");
}

#[tokio::test]
async fn bgym_at_06_sql_and_http_routes() {
    let db = Arc::new(open_db());
    db.execute("CREATE TABLE env (id INT PRIMARY KEY, s INT)").unwrap();
    db.execute("INSERT INTO env VALUES (1, 10)").unwrap();

    // SQL verbs
    let (rows, _) = db
        .query_with_columns("FORK GYM BATCH sql_b COUNT 4 FROM main MAX_DELTA_BYTES 65536 TTL 60s")
        .unwrap();
    assert_eq!(rows.len(), 1);
    let (shown, _) = db.query_with_columns("SHOW GYM BATCHES").unwrap();
    assert!(shown.iter().any(|r| r.values[0] == Value::String("sql_b".into())));
    db.execute("DESTROY GYM BATCH sql_b").unwrap();

    // HTTP /v1/gym/* full lifecycle
    let app = make_app(Arc::clone(&db));
    let (st, cap) = http_json(
        &app,
        "POST",
        "/gym/snapshots/capture",
        Some(json!({"name": "base1", "branch": "main"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{cap}");

    let (st, forked) = http_json(
        &app,
        "POST",
        "/gym/fork_batch",
        Some(json!({"batch_id": "hb", "count": 2})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{forked}");
    let b0 = forked["branches"][0].as_str().unwrap().to_string();
    let b1 = forked["branches"][1].as_str().unwrap().to_string();

    let (st, stepped) = http_json(
        &app,
        "POST",
        "/gym/step_batch",
        Some(json!({
            "steps": [
                {"branch": b0, "sql": "UPDATE env SET s = 20 WHERE id = 1"},
                {"branch": b1, "sql": "UPDATE env SET s = 40 WHERE id = 1"}
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{stepped}");

    let (st, ver) = http_json(
        &app,
        "POST",
        "/gym/verify_batch",
        Some(json!({
            "branches": [b0, b1],
            "verifier_sql": "SELECT s FROM env WHERE id = 1",
            "include_diff_hash": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ver}");
    assert_eq!(ver["mean_reward"], json!(30.0));

    let (st, rst) = http_json(
        &app,
        "POST",
        "/gym/reset",
        Some(json!({"branch": b0, "keep_snapshot": true})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{rst}");

    let (st, del) = http_json(&app, "DELETE", "/gym/batches/hb", None).await;
    assert_eq!(st, StatusCode::OK, "{del}");
    assert_eq!(del["dropped_branches"], json!(2));
}

#[tokio::test]
async fn branchgym_d5_blocks_main_non_gym_branches_sql_escapes_and_merges() {
    let db = Arc::new(open_db());
    db.execute("CREATE TABLE gym_docs (id INT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.execute("INSERT INTO gym_docs VALUES (1, 'before_fork')").unwrap();
    let app = make_app(Arc::clone(&db));

    // Fork a batch at snapshot before inserting a post-fork row on main.
    let (st, forked) = http_json(
        &app,
        "POST",
        "/gym/fork_batch",
        Some(json!({"batch_id": "d5_sec", "count": 1})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{forked}");
    let gym_branch = forked["branches"][0].as_str().unwrap().to_string();

    db.execute("INSERT INTO gym_docs VALUES (2, 'after_fork')").unwrap();

    // Snapshot isolation: gym branch must NOT see post-fork write on main.
    let (st, step_snap) = http_json(
        &app,
        "POST",
        "/gym/step_batch",
        Some(json!({"steps": [{"branch": gym_branch, "sql": "SELECT COUNT(*) AS c FROM gym_docs"}]})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{step_snap}");
    assert_eq!(step_snap["outcomes"][0]["rows"][0][0], json!(1), "{step_snap}");

    // Stepping on main or a non-gym branch must fail.
    db.execute("CREATE BRANCH user_non_gym").unwrap();
    for target in ["main", "user_non_gym"] {
        let (st, resp) = http_json(
            &app,
            "POST",
            "/gym/step_batch",
            Some(json!({"steps": [{"branch": target, "sql": "SELECT 1"}]})),
        )
        .await;
        assert!(
            st.is_client_error() || st.is_server_error(),
            "stepping on {target} must be rejected: {st} {resp}"
        );
    }

    // SQL branch-escape / admin / multi-statement payloads inside step_batch must be blocked.
    for evil_sql in [
        "USE BRANCH main",
        "SET heliosdb.branch = 'main'",
        "MERGE BRANCH d5_sec_b INTO main",
        "SELECT 1; DELETE FROM gym_docs",
    ] {
        let (st, resp) = http_json(
            &app,
            "POST",
            "/gym/step_batch",
            Some(json!({"steps": [{"branch": gym_branch, "sql": evil_sql}]})),
        )
        .await;
        assert!(
            st.is_client_error() || resp["outcomes"][0]["error"].is_string(),
            "evil SQL `{evil_sql}` must fail in gym step: {st} {resp}"
        );
    }

    // Merging an EPHEMERAL/gym branch into main or any non-ephemeral branch, or forking from it, must be blocked.
    let merge_err = db
        .execute(&format!("MERGE BRANCH {gym_branch} INTO main"))
        .unwrap_err()
        .to_string();
    assert!(
        merge_err.contains("[BG001]"),
        "expected [BG001] ephemeral merge rejection, got {merge_err}"
    );
    let fork_err = db
        .execute(&format!("CREATE BRANCH child_from_gym FROM {gym_branch}"))
        .unwrap_err()
        .to_string();
    assert!(
        fork_err.contains("[BG001]"),
        "expected [BG001] ephemeral fork rejection, got {fork_err}"
    );
    db.execute("CREATE BRANCH dev_target").unwrap();
    let indirect_merge_err = db
        .execute(&format!("MERGE BRANCH {gym_branch} INTO dev_target"))
        .unwrap_err()
        .to_string();
    assert!(
        indirect_merge_err.contains("[BG001]"),
        "expected [BG001] indirect ephemeral merge rejection, got {indirect_merge_err}"
    );
    assert_ephemeral_fork_batch_rejected(&app, &db, &gym_branch).await;
}

async fn assert_ephemeral_fork_batch_rejected(
    app: &axum::Router,
    db: &EmbeddedDatabase,
    gym_branch: &str,
) {
    let (st, resp) = http_json(
        app,
        "POST",
        "/gym/fork_batch",
        Some(json!({"parent": gym_branch, "count": 1})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{resp}");
    assert_eq!(resp["code"], "BG001", "{resp}");

    let storage_err = db
        .storage
        .fork_ephemeral_batch(gym_branch, "nested_pool", 1, None, None, None)
        .unwrap_err()
        .to_string();
    assert!(
        storage_err.contains("[BG001]"),
        "expected [BG001] from fork_ephemeral_batch, got {storage_err}"
    );

    let sql_err = db
        .execute(&format!("FORK GYM BATCH nested_sql COUNT 1 FROM {gym_branch}"))
        .unwrap_err()
        .to_string();
    assert!(
        sql_err.contains("[BG001]"),
        "expected [BG001] from FORK GYM BATCH, got {sql_err}"
    );
}
