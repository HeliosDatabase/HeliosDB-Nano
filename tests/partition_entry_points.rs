//! Routes into a partitioned table other than SQL statements: the REST insert
//! route, and MERGE BRANCH. Each either puts a row in the partition it belongs
//! to or refuses it; none leaves a row in the partitioned table's own storage
//! or in a partition whose bound excludes it.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::Json;
use heliosdb_nano::api::handlers::data_handler::insert_data;
use heliosdb_nano::api::models::data::InsertDataRequest;
use heliosdb_nano::api::server::AppState;
use heliosdb_nano::compute::QueryRegistry;
use heliosdb_nano::{EmbeddedDatabase, Value};

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| match &r.values[0] {
            Value::Int2(i) => i64::from(*i),
            Value::Int4(i) => i64::from(*i),
            Value::Int8(i) => *i,
            other => panic!("not an integer: {other:?}"),
        })
        .collect()
}

/// `m`: ids 0..10 in `m_1`, 10..20 in `m_2`.
fn table(db: &EmbeddedDatabase) {
    db.execute("CREATE TABLE m (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE m_2 PARTITION OF m FOR VALUES FROM (10) TO (20)")
        .unwrap();
}

fn request(ids: &[i64], return_ids: bool) -> InsertDataRequest {
    InsertDataRequest {
        rows: ids
            .iter()
            .map(|id| {
                let mut row = HashMap::new();
                row.insert("id".to_string(), serde_json::json!(id));
                row.insert("v".to_string(), serde_json::json!("rest"));
                row
            })
            .collect(),
        return_ids,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_rest_insert_route_routes_and_checks_bounds() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    table(&db);
    let state = AppState {
        db: Arc::clone(&db),
        query_registry: Arc::new(QueryRegistry::new()),
        auth_bridge: None,
        oauth_registry: None,
        change_notifier: None,
    };
    let insert = |table: &str, ids: &[i64], return_ids: bool| {
        insert_data(
            State(state.clone()),
            Path(("main".to_string(), table.to_string())),
            Json(request(ids, return_ids)),
        )
    };

    // through the partitioned table: each row in its partition
    let (_, Json(response)) = insert("m", &[1, 11, 2], false).await.unwrap();
    assert_eq!(response.inserted, 3);
    assert_eq!(ints(&db, "SELECT id FROM m_1 ORDER BY id"), vec![1, 2]);
    assert_eq!(ints(&db, "SELECT id FROM m_2"), vec![11]);
    assert_eq!(
        ints(&db, "SELECT count(*) FROM ONLY m"),
        vec![0],
        "a row stayed in the table itself"
    );
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![1, 2, 11]);

    // a row no partition accepts: nothing of the request is stored
    assert!(insert("m", &[3, 50], false).await.is_err());
    // a row outside the bound of the partition it is sent to
    assert!(insert("m_1", &[15], false).await.is_err());
    // row ids cannot be given for routed rows: refused, not made up
    assert!(insert("m", &[4], true).await.is_err());
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![1, 2, 11]);

    // straight to a partition, inside its bound
    let (_, Json(response)) = insert("m_2", &[12], false).await.unwrap();
    assert_eq!(response.inserted, 1);
    assert_eq!(ints(&db, "SELECT id FROM m_2 ORDER BY id"), vec![11, 12]);

    // an ordinary table keeps the direct route and its row ids
    db.execute("CREATE TABLE plain (id INT, v TEXT)").unwrap();
    let (_, Json(response)) = insert("plain", &[7], true).await.unwrap();
    assert_eq!(response.row_ids.map(|ids| ids.len()), Some(1));
}

#[test]
fn merge_branch_refuses_a_row_that_no_longer_belongs_in_its_partition() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE m (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE m_d PARTITION OF m DEFAULT").unwrap();
    db.execute("INSERT INTO m VALUES (1, 'main')").unwrap();

    db.execute("CREATE BRANCH dev AS OF NOW").unwrap();
    db.execute("USE BRANCH dev").unwrap();
    db.execute("INSERT INTO m VALUES (3, 'dev'), (15, 'dev')").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m_d"), vec![15]);
    db.execute("USE BRANCH main").unwrap();

    // on main, a partition now claims the key the branch put in the default one
    db.execute("CREATE TABLE m_2 PARTITION OF m FOR VALUES FROM (10) TO (20)")
        .unwrap();
    let err = db.execute("MERGE BRANCH dev INTO main").unwrap_err().to_string();
    assert!(
        err.contains("m_d") && err.contains("would be violated by some row"),
        "{err}"
    );
    assert_eq!(
        ints(&db, "SELECT id FROM m ORDER BY id"),
        vec![1],
        "part of the branch was merged"
    );
    assert_eq!(ints(&db, "SELECT count(*) FROM m_d"), vec![0]);

    // the row is taken off the branch: the merge goes through, routed rows in place
    db.execute("USE BRANCH dev").unwrap();
    db.execute("DELETE FROM m_d WHERE id = 15").unwrap();
    db.execute("USE BRANCH main").unwrap();
    db.execute("MERGE BRANCH dev INTO main").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![1, 3]);
    assert_eq!(ints(&db, "SELECT id FROM m_1 ORDER BY id"), vec![1, 3]);
    assert_eq!(ints(&db, "SELECT count(*) FROM m_d"), vec![0]);
    assert_eq!(ints(&db, "SELECT count(*) FROM m_2"), vec![0]);
}
