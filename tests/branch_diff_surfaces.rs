#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! The branch diff and the merge strategies through the REST branch routes.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::Json;
use heliosdb_nano::api::handlers::branch_handler::{diff_branch, merge_branch};
use heliosdb_nano::api::models::branch::MergeStrategyDto;
use heliosdb_nano::api::models::MergeBranchRequest;
use heliosdb_nano::{EmbeddedDatabase, Value};

fn state(db: Arc<EmbeddedDatabase>) -> heliosdb_nano::api::server::AppState {
    heliosdb_nano::api::server::AppState {
        db,
        query_registry: Arc::new(heliosdb_nano::compute::QueryRegistry::new()),
        auth_bridge: None,
        oauth_registry: None,
        change_notifier: None,
    }
}

/// Row 1 changed on the branch only, row 2 on both sides differently.
fn conflicting() -> Arc<EmbeddedDatabase> {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").unwrap();
    db.execute("INSERT INTO t VALUES (1,'a'),(2,'b')").unwrap();
    db.execute("CREATE BRANCH b AS OF NOW").unwrap();
    db.execute("USE BRANCH b").unwrap();
    db.execute("UPDATE t SET v = 'b1' WHERE id = 1").unwrap();
    db.execute("UPDATE t SET v = 'b2' WHERE id = 2").unwrap();
    db.execute("USE BRANCH main").unwrap();
    db.execute("UPDATE t SET v = 'm2' WHERE id = 2").unwrap();
    Arc::new(db)
}

fn v(db: &EmbeddedDatabase, id: i32) -> String {
    let rows = db.query(&format!("SELECT v FROM t WHERE id = {id}"), &[]).unwrap();
    match &rows[0].values[0] {
        Value::String(s) => s.clone(),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn rest_diff_route_returns_the_rows_and_the_counts() {
    let db = conflicting();
    let mut params = HashMap::new();
    params.insert("target".to_string(), "main".to_string());
    let Json(body) = diff_branch(State(state(Arc::clone(&db))), Path("b".to_string()), Query(params))
        .await
        .ok()
        .expect("the diff route answers");
    assert_eq!(body["conflicts_known"], serde_json::json!(true), "{body}");
    assert_eq!(body["conflicts"], serde_json::json!(1), "{body}");
    let rows = body["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2, "{body}");
    let row2 = rows.iter().find(|row| row["row_key_json"]["id"] == 2).unwrap();
    assert_eq!(row2["change"], "update");
    assert_eq!(row2["conflict"], true);
    assert_eq!(row2["base_row"]["v"], "b");
    assert_eq!(row2["source_row"]["v"], "b2");
    assert_eq!(row2["target_row"]["v"], "m2");
    assert_eq!(body["summary"][0]["updated"], 2, "{body}");

    let missing = diff_branch(
        State(state(Arc::clone(&db))),
        Path("nope".to_string()),
        Query(HashMap::new()),
    )
    .await;
    assert!(missing.is_err());
}

#[tokio::test]
async fn rest_merge_route_honours_each_strategy() {
    let db = conflicting();
    let refused = merge_branch(
        State(state(Arc::clone(&db))),
        Path("b".to_string()),
        Json(MergeBranchRequest {
            target: "main".to_string(),
            strategy: MergeStrategyDto::Manual,
        }),
    )
    .await;
    assert!(refused.is_err(), "manual (= fail) refuses the conflicting row");
    assert_eq!(v(&db, 1), "a", "and nothing was merged");

    let Json(merged) = merge_branch(
        State(state(Arc::clone(&db))),
        Path("b".to_string()),
        Json(MergeBranchRequest {
            target: "main".to_string(),
            strategy: MergeStrategyDto::Ours,
        }),
    )
    .await
    .ok()
    .expect("ours (= target_wins) merges");
    assert!(merged.completed);
    assert_eq!(v(&db, 1), "b1", "the branch-only change is carried");
    assert_eq!(v(&db, 2), "m2", "the conflict keeps main's row");
}

#[test]
fn sql_and_rest_agree_on_the_rows() {
    let db = conflicting();
    let rows = db.query("SELECT * FROM hdb_branch_diff('b', 'main')", &[]).unwrap();
    let comparison = db.storage.compare_branches("b", "main", None).unwrap();
    let json = heliosdb_nano::sql::branch_diff_functions::diff_json(&comparison);
    assert_eq!(rows.len(), json["rows"].as_array().unwrap().len());
}

#[test]
fn shell_branch_commands_parse() {
    use heliosdb_nano::repl::MetaCommand;
    assert_eq!(
        MetaCommand::parse("\\branch diff dev main"),
        Some(MetaCommand::BranchDiff {
            source: "dev".into(),
            target: "main".into(),
            table: None
        })
    );
    assert_eq!(
        MetaCommand::parse("\\branch diff dev main orders"),
        Some(MetaCommand::BranchDiff {
            source: "dev".into(),
            target: "main".into(),
            table: Some("orders".into())
        })
    );
    assert_eq!(
        MetaCommand::parse("\\branch merge dev main --dry-run --strategy target_wins"),
        Some(MetaCommand::BranchMerge {
            source: "dev".into(),
            target: "main".into(),
            dry_run: true,
            strategy: Some("target_wins".into())
        })
    );
    assert_eq!(MetaCommand::parse("\\branch merge dev"), None);
    assert_eq!(MetaCommand::parse("\\branch merge dev main --force"), None);
}

#[cfg(feature = "mcp-endpoint")]
#[test]
fn mcp_branch_tools_diff_and_merge_with_a_strategy() {
    use heliosdb_nano::mcp::tools::call_tool;
    use serde_json::json;
    let db = conflicting();
    let diff = call_tool(
        Some(db.as_ref()),
        "heliosdb_branch_diff",
        json!({ "source": "b", "target": "main" }),
    );
    assert!(!diff.is_error, "{:?}", diff.payload);
    assert_eq!(diff.payload["conflicts"], 1, "{:?}", diff.payload);

    let dry = call_tool(
        Some(db.as_ref()),
        "heliosdb_branch_merge",
        json!({ "source": "b", "dry_run": true }),
    );
    assert!(!dry.is_error, "{:?}", dry.payload);
    assert_eq!(v(&db, 1), "a", "a dry run writes nothing");

    let refused = call_tool(
        Some(db.as_ref()),
        "heliosdb_branch_merge",
        json!({ "source": "b", "strategy": "fail" }),
    );
    assert!(refused.is_error);
    let merged = call_tool(
        Some(db.as_ref()),
        "heliosdb_branch_merge",
        json!({ "source": "b", "strategy": "target_wins" }),
    );
    assert!(!merged.is_error, "{:?}", merged.payload);
    assert_eq!(v(&db, 1), "b1");
    assert_eq!(v(&db, 2), "m2");
}

#[test]
fn diff_and_dry_run_are_refused_to_a_role_that_is_not_superuser() {
    use heliosdb_nano::session::IsolationLevel;
    let db = conflicting();
    db.execute("CREATE ROLE reader LOGIN").unwrap();
    db.execute("GRANT SELECT ON t TO reader").unwrap();
    let session = db.create_session("reader", IsolationLevel::ReadCommitted).unwrap();
    let err = db
        .query_in_session(session, "SELECT * FROM hdb_branch_diff('b', 'main')", &[])
        .unwrap_err()
        .to_string();
    assert!(err.contains("permission denied to compare branches"), "{err}");
    let err = db
        .query_in_session(session, "MERGE BRANCH b INTO main WITH (dry_run = true)", &[])
        .unwrap_err()
        .to_string();
    assert!(err.contains("permission denied"), "{err}");
    let err = db
        .query_in_session(session, "MERGE BRANCH b ABORT", &[])
        .unwrap_err()
        .to_string();
    assert!(err.contains("permission denied to merge a branch"), "{err}");
    // A superuser role may.
    db.execute("CREATE ROLE boss LOGIN SUPERUSER").unwrap();
    let boss = db.create_session("boss", IsolationLevel::ReadCommitted).unwrap();
    let rows = db
        .query_in_session(boss, "SELECT * FROM hdb_branch_diff('b', 'main')", &[])
        .unwrap();
    assert_eq!(rows.len(), 2);
}
