#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
//! End-to-end HTTP tests for the DynamoDB-compatible JSON API (`N-P04`).

use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
    routing::get,
    Json,
};
use heliosdb_nano::{api::ApiServer, config::ApiConfig, EmbeddedDatabase};
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;
use tower::ServiceExt;

fn test_router_with_main_health(db: Arc<EmbeddedDatabase>) -> axum::Router {
    let addr = "127.0.0.1:0".parse().unwrap();
    let mut cfg = ApiConfig::default();
    cfg.jwt_secret = "test-ddb-secret-key-at-least-32-bytes!!!!".to_string();
    let (server, _) = ApiServer::from_config(addr, Arc::clone(&db), &cfg);
    // Mirrors `src/main.rs:10701`: verifies `GET /` health merges cleanly with `POST /` DynamoDB!
    server
        .into_router()
        .route("/", get(|| async { Json(json!({ "status": "ok" })) }))
}

async fn ddb_call(
    app: &axum::Router,
    uri: &str,
    action: &str,
    headers: &[(&str, &str)],
    body: JsonValue,
) -> (StatusCode, JsonValue) {
    let target = format!("DynamoDB_20120810.{action}");
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header("content-type", "application/x-amz-json-1.0")
        .header("x-amz-target", target);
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
async fn dynamodb_all_16_actions_acid_txns_ttl_gsi_sql_and_501() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router_with_main_health(Arc::clone(&db));

    // GET / health check coexists with POST / DynamoDB dispatch
    let h_resp = app
        .clone()
        .oneshot(Request::builder().method(Method::GET).uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(h_resp.status(), StatusCode::OK);

    // Unsupported action fails closed with 501
    let (st, err) = ddb_call(&app, "/", "CreateBackup", &[], json!({ "TableName": "x" })).await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED, "{err}");
    assert!(err["__type"].as_str().unwrap().ends_with("UnsupportedOperationException"));

    // 1. CreateTable (PK + SK + GSI)
    let (st, ct) = ddb_call(
        &app,
        "/",
        "CreateTable",
        &[],
        json!({
            "TableName": "Orders",
            "AttributeDefinitions": [
                { "AttributeName": "pk", "AttributeType": "S" },
                { "AttributeName": "sk", "AttributeType": "S" },
                { "AttributeName": "status", "AttributeType": "S" }
            ],
            "KeySchema": [
                { "AttributeName": "pk", "KeyType": "HASH" },
                { "AttributeName": "sk", "KeyType": "RANGE" }
            ],
            "GlobalSecondaryIndexes": [
                {
                    "IndexName": "status-idx",
                    "KeySchema": [
                        { "AttributeName": "status", "KeyType": "HASH" },
                        { "AttributeName": "sk", "KeyType": "RANGE" }
                    ],
                    "Projection": { "ProjectionType": "ALL" }
                }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ct}");
    assert_eq!(ct["TableDescription"]["TableStatus"], "ACTIVE");

    // 2. DescribeTable + ListTables
    let (st, dt) = ddb_call(&app, "/", "DescribeTable", &[], json!({ "TableName": "Orders" })).await;
    assert_eq!(st, StatusCode::OK, "{dt}");
    assert_eq!(dt["Table"]["TableName"], "Orders");

    let (st, lt) = ddb_call(&app, "/dynamodb", "ListTables", &[], json!({})).await;
    assert_eq!(st, StatusCode::OK, "{lt}");
    assert_eq!(lt["TableNames"], json!(["Orders"]));

    // 3. PutItem + conditional put failure
    let (st, _) = ddb_call(
        &app,
        "/",
        "PutItem",
        &[],
        json!({
            "TableName": "Orders",
            "Item": {
                "pk": { "S": "acct#1" },
                "sk": { "S": "ord#001" },
                "status": { "S": "open" },
                "total": { "N": "100.50" },
                "tags": { "L": [{ "S": "fast" }] },
                "roles": { "SS": ["vip", "beta"] }
            },
            "ConditionExpression": "attribute_not_exists(pk)"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, cfail) = ddb_call(
        &app,
        "/",
        "PutItem",
        &[],
        json!({
            "TableName": "Orders",
            "Item": { "pk": { "S": "acct#1" }, "sk": { "S": "ord#001" } },
            "ConditionExpression": "attribute_not_exists(pk)"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{cfail}");
    assert!(cfail["__type"].as_str().unwrap().ends_with("ConditionalCheckFailedException"));

    // 4. UpdateItem (SET + arithmetic + if_not_exists + list_append + ADD + DELETE + REMOVE)
    let (st, upd) = ddb_call(
        &app,
        "/",
        "UpdateItem",
        &[],
        json!({
            "TableName": "Orders",
            "Key": { "pk": { "S": "acct#1" }, "sk": { "S": "ord#001" } },
            "UpdateExpression": "SET total = total + :inc, note = if_not_exists(note, :dflt), tags = list_append(tags, :newtag) ADD visits :one DELETE roles :rem",
            "ExpressionAttributeValues": {
                ":inc": { "N": "9.75" },
                ":dflt": { "S": "priority" },
                ":newtag": { "L": [{ "S": "rush" }] },
                ":one": { "N": "1" },
                ":rem": { "SS": ["beta"] }
            },
            "ReturnValues": "ALL_NEW"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{upd}");
    assert_eq!(upd["Attributes"]["total"]["N"], "110.25");
    assert_eq!(upd["Attributes"]["note"]["S"], "priority");
    assert_eq!(upd["Attributes"]["tags"]["L"].as_array().unwrap().len(), 2);
    assert_eq!(upd["Attributes"]["visits"]["N"], "1");
    assert_eq!(upd["Attributes"]["roles"]["SS"], json!(["vip"]));

    // 5. BatchWriteItem + BatchGetItem
    let (st, _) = ddb_call(
        &app,
        "/",
        "BatchWriteItem",
        &[],
        json!({
            "RequestItems": {
                "Orders": [
                    { "PutRequest": { "Item": { "pk": { "S": "acct#1" }, "sk": { "S": "ord#002" }, "status": { "S": "paid" }, "total": { "N": "50" } } } },
                    { "PutRequest": { "Item": { "pk": { "S": "acct#1" }, "sk": { "S": "ord#003" }, "status": { "S": "open" }, "total": { "N": "200" } } } },
                    { "PutRequest": { "Item": { "pk": { "S": "acct#2" }, "sk": { "S": "ord#010" }, "status": { "S": "open" }, "total": { "N": "10" } } } }
                ]
            }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, bg) = ddb_call(
        &app,
        "/",
        "BatchGetItem",
        &[],
        json!({
            "RequestItems": {
                "Orders": {
                    "Keys": [
                        { "pk": { "S": "acct#1" }, "sk": { "S": "ord#001" } },
                        { "pk": { "S": "acct#1" }, "sk": { "S": "ord#002" } }
                    ],
                    "ProjectionExpression": "pk, sk, #st",
                    "ExpressionAttributeNames": { "#st": "status" }
                }
            }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{bg}");
    assert_eq!(bg["Responses"]["Orders"].as_array().unwrap().len(), 2);
    assert!(bg["Responses"]["Orders"][0].get("total").is_none());

    // 6. Query with begins_with + ScanIndexForward: false + pagination + FilterExpression + COUNT
    let (st, q1) = ddb_call(
        &app,
        "/",
        "Query",
        &[],
        json!({
            "TableName": "Orders",
            "KeyConditionExpression": "pk = :p AND begins_with(sk, :pre)",
            "ExpressionAttributeValues": { ":p": { "S": "acct#1" }, ":pre": { "S": "ord#" } },
            "ScanIndexForward": false,
            "Limit": 2
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q1}");
    assert_eq!(q1["Items"][0]["sk"]["S"], "ord#003");
    assert_eq!(q1["Items"][1]["sk"]["S"], "ord#002");
    assert!(q1.get("LastEvaluatedKey").is_some(), "{q1}");

    let (st, q2) = ddb_call(
        &app,
        "/",
        "Query",
        &[],
        json!({
            "TableName": "Orders",
            "KeyConditionExpression": "pk = :p AND begins_with(sk, :pre)",
            "ExpressionAttributeValues": { ":p": { "S": "acct#1" }, ":pre": { "S": "ord#" } },
            "ScanIndexForward": false,
            "ExclusiveStartKey": q1["LastEvaluatedKey"]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q2}");
    assert_eq!(q2["Items"].as_array().unwrap().len(), 1);
    assert_eq!(q2["Items"][0]["sk"]["S"], "ord#001");

    // GSI Query
    let (st, gsi) = ddb_call(
        &app,
        "/",
        "Query",
        &[],
        json!({
            "TableName": "Orders",
            "IndexName": "status-idx",
            "KeyConditionExpression": "#st = :s AND sk BETWEEN :a AND :b",
            "ExpressionAttributeNames": { "#st": "status" },
            "ExpressionAttributeValues": { ":s": { "S": "open" }, ":a": { "S": "ord#001" }, ":b": { "S": "ord#005" } },
            "Select": "COUNT"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{gsi}");
    assert_eq!(gsi["Count"], 2, "{gsi}");

    // 7. Scan with FilterExpression
    let (st, sc) = ddb_call(
        &app,
        "/",
        "Scan",
        &[],
        json!({
            "TableName": "Orders",
            "FilterExpression": "total >= :min",
            "ExpressionAttributeValues": { ":min": { "N": "100" } }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{sc}");
    assert_eq!(sc["Count"], 2, "{sc}");

    // 8. TransactWriteItems atomic ROLLBACK on ConditionCheck failure
    let (st, tx_fail) = ddb_call(
        &app,
        "/",
        "TransactWriteItems",
        &[],
        json!({
            "TransactItems": [
                {
                    "Put": {
                        "TableName": "Orders",
                        "Item": { "pk": { "S": "acct#rollback" }, "sk": { "S": "ord#999" }, "status": { "S": "ghost" } }
                    }
                },
                {
                    "ConditionCheck": {
                        "TableName": "Orders",
                        "Key": { "pk": { "S": "acct#1" }, "sk": { "S": "ord#001" } },
                        "ConditionExpression": "total > :huge",
                        "ExpressionAttributeValues": { ":huge": { "N": "999999" } }
                    }
                }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{tx_fail}");
    assert_eq!(tx_fail["CancellationReasons"][1]["Code"], "ConditionalCheckFailed");
    let (_, check_ghost) = ddb_call(
        &app,
        "/",
        "GetItem",
        &[],
        json!({ "TableName": "Orders", "Key": { "pk": { "S": "acct#rollback" }, "sk": { "S": "ord#999" } } }),
    )
    .await;
    assert!(check_ghost.get("Item").is_none(), "rollback failed: {check_ghost}");

    // 9. TransactWriteItems atomic COMMIT + TransactGetItems
    let (st, _) = ddb_call(
        &app,
        "/",
        "TransactWriteItems",
        &[],
        json!({
            "TransactItems": [
                {
                    "Update": {
                        "TableName": "Orders",
                        "Key": { "pk": { "S": "acct#1" }, "sk": { "S": "ord#002" } },
                        "UpdateExpression": "SET #st = :shipped",
                        "ExpressionAttributeNames": { "#st": "status" },
                        "ExpressionAttributeValues": { ":shipped": { "S": "shipped" } }
                    }
                },
                {
                    "Put": {
                        "TableName": "Orders",
                        "Item": { "pk": { "S": "acct#3" }, "sk": { "S": "ord#020" }, "status": { "S": "new" } }
                    }
                }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, tg) = ddb_call(
        &app,
        "/",
        "TransactGetItems",
        &[],
        json!({
            "TransactItems": [
                { "Get": { "TableName": "Orders", "Key": { "pk": { "S": "acct#1" }, "sk": { "S": "ord#002" } } } },
                { "Get": { "TableName": "Orders", "Key": { "pk": { "S": "acct#3" }, "sk": { "S": "ord#020" } } } }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{tg}");
    assert_eq!(tg["Responses"][0]["Item"]["status"]["S"], "shipped");
    assert_eq!(tg["Responses"][1]["Item"]["status"]["S"], "new");

    // 10. TTL: UpdateTimeToLive + DescribeTimeToLive + expired item hidden
    let (st, _) = ddb_call(
        &app,
        "/",
        "UpdateTimeToLive",
        &[],
        json!({
            "TableName": "Orders",
            "TimeToLiveSpecification": { "Enabled": true, "AttributeName": "expires_at" }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, tdesc) = ddb_call(&app, "/", "DescribeTimeToLive", &[], json!({ "TableName": "Orders" })).await;
    assert_eq!(st, StatusCode::OK, "{tdesc}");
    assert_eq!(tdesc["TimeToLiveDescription"]["TimeToLiveStatus"], "ENABLED");

    let past = chrono::Utc::now().timestamp() - 60;
    let future = chrono::Utc::now().timestamp() + 3600;
    let _ = ddb_call(
        &app,
        "/",
        "PutItem",
        &[],
        json!({
            "TableName": "Orders",
            "Item": { "pk": { "S": "ttl" }, "sk": { "S": "expired" }, "expires_at": { "N": past.to_string() } }
        }),
    )
    .await;
    let _ = ddb_call(
        &app,
        "/",
        "PutItem",
        &[],
        json!({
            "TableName": "Orders",
            "Item": { "pk": { "S": "ttl" }, "sk": { "S": "live" }, "expires_at": { "N": future.to_string() } }
        }),
    )
    .await;
    let (_, g_exp) = ddb_call(
        &app,
        "/",
        "GetItem",
        &[],
        json!({ "TableName": "Orders", "Key": { "pk": { "S": "ttl" }, "sk": { "S": "expired" } } }),
    )
    .await;
    assert!(g_exp.get("Item").is_none(), "expired item must be hidden: {g_exp}");
    let (_, g_live) = ddb_call(
        &app,
        "/",
        "GetItem",
        &[],
        json!({ "TableName": "Orders", "Key": { "pk": { "S": "ttl" }, "sk": { "S": "live" } } }),
    )
    .await;
    assert!(g_live.get("Item").is_some());

    // 11. SQL interoperability: read DynamoDB table directly via SQL!
    let sql_rows = db
        .query("SELECT pk, sk FROM \"Orders\" WHERE pk = 'acct#3'", &[])
        .unwrap();
    assert_eq!(sql_rows.len(), 1);
    assert_eq!(sql_rows[0].values[1], heliosdb_nano::Value::String("ord#020".into()));

    // 12. DeleteItem + DeleteTable
    let (st, del) = ddb_call(
        &app,
        "/",
        "DeleteItem",
        &[],
        json!({
            "TableName": "Orders",
            "Key": { "pk": { "S": "acct#3" }, "sk": { "S": "ord#020" } },
            "ReturnValues": "ALL_OLD"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{del}");
    assert_eq!(del["Attributes"]["status"]["S"], "new");

    let (st, _) = ddb_call(&app, "/", "DeleteTable", &[], json!({ "TableName": "Orders" })).await;
    assert_eq!(st, StatusCode::OK);
    let (_, lt2) = ddb_call(&app, "/", "ListTables", &[], json!({})).await;
    assert_eq!(lt2["TableNames"], json!([]));
}

#[tokio::test]
async fn dynamodb_branch_isolation_and_disk_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ddb-persist");
    {
        let db = Arc::new(EmbeddedDatabase::new(&path).unwrap());
        let app = test_router_with_main_health(Arc::clone(&db));
        let (st, _) = ddb_call(
            &app,
            "/",
            "CreateTable",
            &[],
            json!({
                "TableName": "Items",
                "AttributeDefinitions": [{ "AttributeName": "id", "AttributeType": "S" }],
                "KeySchema": [{ "AttributeName": "id", "KeyType": "HASH" }]
            }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let _ = ddb_call(
            &app,
            "/",
            "PutItem",
            &[],
            json!({ "TableName": "Items", "Item": { "id": { "S": "base" }, "v": { "S": "main" } } }),
        )
        .await;

        db.create_branch("ci-test-1").unwrap();
        let (st, _) = ddb_call(
            &app,
            "/",
            "PutItem",
            &[("x-helios-branch", "ci-test-1")],
            json!({ "TableName": "Items", "Item": { "id": { "S": "branch-only" }, "v": { "S": "branch" } } }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        let (_, on_main) = ddb_call(&app, "/", "Scan", &[], json!({ "TableName": "Items" })).await;
        assert_eq!(on_main["Count"], 1);
        let (_, on_branch) = ddb_call(
            &app,
            "/",
            "Scan",
            &[("x-helios-branch", "ci-test-1")],
            json!({ "TableName": "Items" }),
        )
        .await;
        assert_eq!(on_branch["Count"], 2);
    }

    // Reopen from disk — main item persisted!
    {
        let db = Arc::new(EmbeddedDatabase::new(&path).unwrap());
        let app = test_router_with_main_health(Arc::clone(&db));
        let (st, g) = ddb_call(
            &app,
            "/",
            "GetItem",
            &[],
            json!({ "TableName": "Items", "Key": { "id": { "S": "base" } } }),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{g}");
        assert_eq!(g["Item"]["v"]["S"], "main");
    }
}

/// An expression that nests deeper than it can be read is a ValidationException,
/// and the requests after it are answered.
#[tokio::test]
async fn dynamodb_expressions_nested_too_deep_are_refused() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router_with_main_health(db);
    let (st, created) = ddb_call(
        &app,
        "/",
        "CreateTable",
        &[],
        json!({
            "TableName": "Items",
            "AttributeDefinitions": [{ "AttributeName": "id", "AttributeType": "S" }],
            "KeySchema": [{ "AttributeName": "id", "KeyType": "HASH" }]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{created}");

    let put = |condition: String| json!({ "TableName": "Items", "Item": { "id": { "S": "a" }, "n": { "N": "1" } }, "ConditionExpression": condition });
    let update = |expression: String| {
        json!({
            "TableName": "Items",
            "Key": { "id": { "S": "a" } },
            "UpdateExpression": expression,
            "ExpressionAttributeValues": { ":one": { "N": "1" } },
            "ReturnValues": "ALL_NEW"
        })
    };
    let missing = "attribute_not_exists(id)";
    for (action, body) in [
        (
            "PutItem",
            put(format!("{}{missing}{}", "(".repeat(50_000), ")".repeat(50_000))),
        ),
        ("PutItem", put(format!("{}{missing}", "NOT ".repeat(50_000)))),
        (
            "UpdateItem",
            update(format!(
                "SET m = {}:one{}",
                "if_not_exists(m, ".repeat(5_000),
                ")".repeat(5_000)
            )),
        ),
        (
            "UpdateItem",
            update(format!("SET m = {}:one", ":one + ".repeat(50_000))),
        ),
    ] {
        let (st, refused) = ddb_call(&app, "/", action, &[], body).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{refused}");
        assert!(
            refused["__type"].as_str().unwrap().ends_with("ValidationException"),
            "{refused}"
        );
    }

    let (st, stored) = ddb_call(&app, "/", "PutItem", &[], put(format!("((({missing})))"))).await;
    assert_eq!(st, StatusCode::OK, "{stored}");
    let nested = "SET m = if_not_exists(m, if_not_exists(k, :one)), n = n + :one".to_string();
    let (st, updated) = ddb_call(&app, "/", "UpdateItem", &[], update(nested)).await;
    assert_eq!(st, StatusCode::OK, "{updated}");
    assert_eq!(updated["Attributes"]["m"]["N"], "1");
    assert_eq!(updated["Attributes"]["n"]["N"], "2");
}
