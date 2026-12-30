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

#[tokio::test]
async fn dynamodb_d1_bounded_expression_recursion_returns_validation_exception() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router_with_main_health(Arc::clone(&db));

    let (st, _) = ddb_call(
        &app,
        "/",
        "CreateTable",
        &[],
        json!({
            "TableName": "ExprTbl",
            "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
            "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let _ = ddb_call(
        &app,
        "/",
        "PutItem",
        &[],
        json!({ "TableName": "ExprTbl", "Item": { "pk": { "S": "k1" }, "n": { "N": "1" }, "s": { "S": "abc" } } }),
    )
    .await;

    // Deeply nested parens, NOT chains, and size(size(...)) -> 400 ValidationException
    let deep_parens = format!("{}pk = :k{}", "(".repeat(200), ")".repeat(200));
    let deep_not = format!("{}pk = :k", "NOT ".repeat(200));
    let deep_size = format!("{}s{} = :n", "size(".repeat(200), ")".repeat(200));
    for cond in [deep_parens, deep_not, deep_size] {
        let (st, resp) = ddb_call(
            &app,
            "/",
            "PutItem",
            &[],
            json!({
                "TableName": "ExprTbl",
                "Item": { "pk": { "S": "k1" }, "n": { "N": "2" } },
                "ConditionExpression": cond,
                "ExpressionAttributeValues": { ":k": { "S": "k1" }, ":n": { "N": "1" } }
            }),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{resp}");
        assert!(
            resp["__type"].as_str().unwrap_or("").contains("ValidationException"),
            "{resp}"
        );
    }

    // Deeply nested UpdateExpression (if_not_exists + arithmetic chain) -> 400 ValidationException
    let mut deep_if = ":one".to_string();
    for _ in 0..100 {
        deep_if = format!("if_not_exists(missing, {deep_if})");
    }
    let deep_arith = std::iter::repeat_n("n", 100).collect::<Vec<_>>().join(" + ");
    for uexpr in [format!("SET x = {deep_if}"), format!("SET x = {deep_arith}")] {
        let (st, resp) = ddb_call(
            &app,
            "/",
            "UpdateItem",
            &[],
            json!({
                "TableName": "ExprTbl",
                "Key": { "pk": { "S": "k1" } },
                "UpdateExpression": uexpr,
                "ExpressionAttributeValues": { ":one": { "N": "1" } }
            }),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{resp}");
        assert!(
            resp["__type"].as_str().unwrap_or("").contains("ValidationException"),
            "{resp}"
        );
    }

    // Server remains healthy afterwards
    let (st, g) = ddb_call(
        &app,
        "/",
        "GetItem",
        &[],
        json!({ "TableName": "ExprTbl", "Key": { "pk": { "S": "k1" } } }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{g}");
    assert_eq!(g["Item"]["n"]["N"], "1");
}

#[tokio::test]
async fn dynamodb_d2_concurrent_atomic_counters_and_conditional_writes_no_lost_updates() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router_with_main_health(Arc::clone(&db));

    let (st, _) = ddb_call(
        &app,
        "/",
        "CreateTable",
        &[],
        json!({
            "TableName": "Counters",
            "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
            "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 1. 16 concurrent UpdateItem atomic increments starting from non-existent key
    let mut handles = Vec::new();
    for _ in 0..16 {
        let app_c = app.clone();
        handles.push(tokio::spawn(async move {
            ddb_call(
                &app_c,
                "/",
                "UpdateItem",
                &[],
                json!({
                    "TableName": "Counters",
                    "Key": { "pk": { "S": "hits" } },
                    "UpdateExpression": "ADD visits :one SET total = if_not_exists(total, :zero) + :ten",
                    "ExpressionAttributeValues": {
                        ":one": { "N": "1" },
                        ":zero": { "N": "0" },
                        ":ten": { "N": "10" }
                    }
                }),
            )
            .await
        }));
    }
    for h in handles {
        let (st, body) = h.await.unwrap();
        assert_eq!(st, StatusCode::OK, "{body}");
    }
    let (_, got) = ddb_call(
        &app,
        "/",
        "GetItem",
        &[],
        json!({ "TableName": "Counters", "Key": { "pk": { "S": "hits" } } }),
    )
    .await;
    assert_eq!(got["Item"]["visits"]["N"], "16", "{got}");
    assert_eq!(got["Item"]["total"]["N"], "160", "{got}");

    // 2. 16 concurrent PutItem with attribute_not_exists(pk) -> exactly 1 winner
    let mut put_handles = Vec::new();
    for i in 0..16 {
        let app_c = app.clone();
        put_handles.push(tokio::spawn(async move {
            ddb_call(
                &app_c,
                "/",
                "PutItem",
                &[],
                json!({
                    "TableName": "Counters",
                    "Item": { "pk": { "S": "leader" }, "owner": { "N": i.to_string() } },
                    "ConditionExpression": "attribute_not_exists(pk)"
                }),
            )
            .await
        }));
    }
    let mut ok_count = 0usize;
    let mut cond_fail = 0usize;
    for h in put_handles {
        let (st, body) = h.await.unwrap();
        if st == StatusCode::OK {
            ok_count += 1;
        } else {
            assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");
            assert!(
                body["__type"]
                    .as_str()
                    .unwrap_or("")
                    .contains("ConditionalCheckFailedException"),
                "{body}"
            );
            cond_fail += 1;
        }
    }
    assert_eq!(ok_count, 1, "expected exactly 1 conditional PutItem winner");
    assert_eq!(cond_fail, 15);
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn dynamodb_d2_concurrent_transact_write_items_and_write_skew_safety() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router_with_main_health(Arc::clone(&db));

    let (st, _) = ddb_call(
        &app,
        "/",
        "CreateTable",
        &[],
        json!({
            "TableName": "TxAccounts",
            "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
            "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let _ = ddb_call(
        &app,
        "/",
        "PutItem",
        &[],
        json!({ "TableName": "TxAccounts", "Item": { "pk": { "S": "A" }, "bal": { "N": "100" } } }),
    )
    .await;
    let _ = ddb_call(
        &app,
        "/",
        "PutItem",
        &[],
        json!({ "TableName": "TxAccounts", "Item": { "pk": { "S": "B" }, "bal": { "N": "100" } } }),
    )
    .await;
    let _ = ddb_call(
        &app,
        "/",
        "PutItem",
        &[],
        json!({ "TableName": "TxAccounts", "Item": { "pk": { "S": "shared" }, "c": { "N": "0" } } }),
    )
    .await;

    // Concurrent TransactWriteItems incrementing shared counter: committed_count == final c, conflicts are 400 (never 500)
    let mut tx_handles = Vec::new();
    for i in 0..8 {
        let app_c = app.clone();
        tx_handles.push(tokio::spawn(async move {
            ddb_call(
                &app_c,
                "/",
                "TransactWriteItems",
                &[],
                json!({
                    "TransactItems": [
                        {
                            "Update": {
                                "TableName": "TxAccounts",
                                "Key": { "pk": { "S": "shared" } },
                                "UpdateExpression": "SET c = c + :one",
                                "ExpressionAttributeValues": { ":one": { "N": "1" } }
                            }
                        },
                        {
                            "Put": {
                                "TableName": "TxAccounts",
                                "Item": { "pk": { "S": format!("audit#{i}") }, "ok": { "BOOL": true } }
                            }
                        }
                    ]
                }),
            )
            .await
        }));
    }
    let mut committed = 0i64;
    for h in tx_handles {
        let (st, body) = h.await.unwrap();
        assert_ne!(st, StatusCode::INTERNAL_SERVER_ERROR, "must never 500: {body}");
        if st == StatusCode::OK {
            committed += 1;
        } else {
            assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");
        }
    }
    assert!(committed >= 1);
    let (_, shared) = ddb_call(
        &app,
        "/",
        "GetItem",
        &[],
        json!({ "TableName": "TxAccounts", "Key": { "pk": { "S": "shared" } } }),
    )
    .await;
    assert_eq!(
        shared["Item"]["c"]["N"].as_str().unwrap().parse::<i64>().unwrap(),
        committed,
        "lost update in TransactWriteItems: {shared}"
    );

    // Write-skew guard via ConditionCheck + FOR UPDATE: T1 checks A>=100 & debits B, T2 checks B>=100 & debits A
    let app1 = app.clone();
    let app2 = app.clone();
    let t1 = tokio::spawn(async move {
        ddb_call(
            &app1,
            "/",
            "TransactWriteItems",
            &[],
            json!({
                "TransactItems": [
                    {
                        "ConditionCheck": {
                            "TableName": "TxAccounts",
                            "Key": { "pk": { "S": "A" } },
                            "ConditionExpression": "bal >= :min",
                            "ExpressionAttributeValues": { ":min": { "N": "100" } }
                        }
                    },
                    {
                        "Update": {
                            "TableName": "TxAccounts",
                            "Key": { "pk": { "S": "B" } },
                            "UpdateExpression": "SET bal = bal - :amt",
                            "ExpressionAttributeValues": { ":amt": { "N": "100" } }
                        }
                    }
                ]
            }),
        )
        .await
    });
    let t2 = tokio::spawn(async move {
        ddb_call(
            &app2,
            "/",
            "TransactWriteItems",
            &[],
            json!({
                "TransactItems": [
                    {
                        "ConditionCheck": {
                            "TableName": "TxAccounts",
                            "Key": { "pk": { "S": "B" } },
                            "ConditionExpression": "bal >= :min",
                            "ExpressionAttributeValues": { ":min": { "N": "100" } }
                        }
                    },
                    {
                        "Update": {
                            "TableName": "TxAccounts",
                            "Key": { "pk": { "S": "A" } },
                            "UpdateExpression": "SET bal = bal - :amt",
                            "ExpressionAttributeValues": { ":amt": { "N": "100" } }
                        }
                    }
                ]
            }),
        )
        .await
    });
    let (r1, r2) = tokio::join!(t1, t2);
    let (s1, b1) = r1.unwrap();
    let (s2, b2) = r2.unwrap();
    assert_ne!(s1, StatusCode::INTERNAL_SERVER_ERROR, "{b1}");
    assert_ne!(s2, StatusCode::INTERNAL_SERVER_ERROR, "{b2}");
    let (_, a_after) = ddb_call(
        &app,
        "/",
        "GetItem",
        &[],
        json!({ "TableName": "TxAccounts", "Key": { "pk": { "S": "A" } } }),
    )
    .await;
    let (_, b_after) = ddb_call(
        &app,
        "/",
        "GetItem",
        &[],
        json!({ "TableName": "TxAccounts", "Key": { "pk": { "S": "B" } } }),
    )
    .await;
    let sum = a_after["Item"]["bal"]["N"].as_str().unwrap().parse::<i64>().unwrap()
        + b_after["Item"]["bal"]["N"].as_str().unwrap().parse::<i64>().unwrap();
    assert!(sum >= 100, "write skew drained both A and B: A={a_after} B={b_after}");
}

#[tokio::test]
async fn dynamodb_d2_sql_table_namespace_isolation() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE sql_orders (id INT PRIMARY KEY, note TEXT)")
        .unwrap();
    db.execute("INSERT INTO sql_orders VALUES (1, 'keep')").unwrap();
    let app = test_router_with_main_health(Arc::clone(&db));

    // CreateTable with same name as existing SQL table -> 400 ResourceInUseException
    let (st, resp) = ddb_call(
        &app,
        "/",
        "CreateTable",
        &[],
        json!({
            "TableName": "sql_orders",
            "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
            "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{resp}");
    assert!(
        resp["__type"].as_str().unwrap_or("").contains("ResourceInUseException"),
        "{resp}"
    );

    let (_, listed) = ddb_call(&app, "/", "ListTables", &[], json!({})).await;
    assert_eq!(listed["TableNames"], json!([]));

    let (st, desc) = ddb_call(&app, "/", "DescribeTable", &[], json!({ "TableName": "sql_orders" })).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{desc}");
    assert!(
        desc["__type"].as_str().unwrap_or("").contains("ResourceNotFoundException"),
        "{desc}"
    );

    let (st, del) = ddb_call(&app, "/", "DeleteTable", &[], json!({ "TableName": "sql_orders" })).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{del}");
    assert!(
        del["__type"].as_str().unwrap_or("").contains("ResourceNotFoundException"),
        "{del}"
    );

    // SQL table must remain completely intact!
    let rows = db.query("SELECT id, note FROM sql_orders", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values[1], heliosdb_nano::Value::String("keep".into()));
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn dynamodb_d2_gsi_and_lsi_multi_page_pagination() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router_with_main_health(Arc::clone(&db));

    let (st, _) = ddb_call(
        &app,
        "/",
        "CreateTable",
        &[],
        json!({
            "TableName": "Catalog",
            "AttributeDefinitions": [
                { "AttributeName": "pk", "AttributeType": "S" },
                { "AttributeName": "sk", "AttributeType": "S" },
                { "AttributeName": "status", "AttributeType": "S" },
                { "AttributeName": "cat", "AttributeType": "S" },
                { "AttributeName": "score", "AttributeType": "N" },
                { "AttributeName": "created", "AttributeType": "N" }
            ],
            "KeySchema": [
                { "AttributeName": "pk", "KeyType": "HASH" },
                { "AttributeName": "sk", "KeyType": "RANGE" }
            ],
            "GlobalSecondaryIndexes": [
                {
                    "IndexName": "status-only-idx",
                    "KeySchema": [{ "AttributeName": "status", "KeyType": "HASH" }]
                },
                {
                    "IndexName": "cat-score-idx",
                    "KeySchema": [
                        { "AttributeName": "cat", "KeyType": "HASH" },
                        { "AttributeName": "score", "KeyType": "RANGE" }
                    ]
                }
            ],
            "LocalSecondaryIndexes": [
                {
                    "IndexName": "pk-created-idx",
                    "KeySchema": [
                        { "AttributeName": "pk", "KeyType": "HASH" },
                        { "AttributeName": "created", "KeyType": "RANGE" }
                    ]
                }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let items = [
        json!({ "pk": { "S": "p1" }, "sk": { "S": "s1" }, "status": { "S": "open" }, "cat": { "S": "books" }, "score": { "N": "10" }, "created": { "N": "100" } }),
        json!({ "pk": { "S": "p1" }, "sk": { "S": "s2" }, "status": { "S": "open" }, "cat": { "S": "books" }, "score": { "N": "10" }, "created": { "N": "100" } }),
        json!({ "pk": { "S": "p1" }, "sk": { "S": "s3" }, "status": { "S": "open" }, "cat": { "S": "books" }, "score": { "N": "20" }, "created": { "N": "200" } }),
        json!({ "pk": { "S": "p1" }, "sk": { "S": "s4" }, "status": { "S": "open" }, "cat": { "S": "books" }, "score": { "N": "10" }, "created": { "N": "300" } }),
        // Sparse item: omits `created` (must be excluded from pk-created-idx LSI!)
        json!({ "pk": { "S": "p1" }, "sk": { "S": "s5" }, "status": { "S": "open" }, "cat": { "S": "books" }, "score": { "N": "30" } }),
    ];
    for it in items {
        let (st, _) = ddb_call(&app, "/", "PutItem", &[], json!({ "TableName": "Catalog", "Item": it })).await;
        assert_eq!(st, StatusCode::OK);
    }

    // 1. HASH-only GSI multi-page Query (Limit: 2 -> pages 2, 2, 1)
    let mut seen_hash_only = Vec::new();
    let mut start_key: Option<JsonValue> = None;
    let mut pages = 0usize;
    loop {
        let mut req = json!({
            "TableName": "Catalog",
            "IndexName": "status-only-idx",
            "KeyConditionExpression": "#st = :open",
            "ExpressionAttributeNames": { "#st": "status" },
            "ExpressionAttributeValues": { ":open": { "S": "open" } },
            "Limit": 2
        });
        if let Some(ref esk) = start_key {
            req["ExclusiveStartKey"] = esk.clone();
        }
        let (st, page) = ddb_call(&app, "/", "Query", &[], req).await;
        assert_eq!(st, StatusCode::OK, "{page}");
        pages += 1;
        for row in page["Items"].as_array().unwrap() {
            seen_hash_only.push(row["sk"]["S"].as_str().unwrap().to_string());
        }
        if let Some(lek) = page.get("LastEvaluatedKey").cloned() {
            assert!(lek.get("pk").is_some() && lek.get("sk").is_some(), "LastEvaluatedKey must include base keys: {lek}");
            start_key = Some(lek);
        } else {
            break;
        }
    }
    assert_eq!(pages, 3);
    assert_eq!(seen_hash_only, vec!["s1", "s2", "s3", "s4", "s5"]);

    // 2. HASH+RANGE GSI with tied score=10, both forward and reverse pagination
    for forward in [true, false] {
        let mut collected = Vec::new();
        let mut esk: Option<JsonValue> = None;
        loop {
            let mut req = json!({
                "TableName": "Catalog",
                "IndexName": "cat-score-idx",
                "KeyConditionExpression": "cat = :c",
                "ExpressionAttributeValues": { ":c": { "S": "books" } },
                "ScanIndexForward": forward,
                "Limit": 2
            });
            if let Some(ref k) = esk {
                req["ExclusiveStartKey"] = k.clone();
            }
            let (st, page) = ddb_call(&app, "/", "Query", &[], req).await;
            assert_eq!(st, StatusCode::OK, "{page}");
            for row in page["Items"].as_array().unwrap() {
                collected.push(row["sk"]["S"].as_str().unwrap().to_string());
            }
            match page.get("LastEvaluatedKey") {
                Some(lek) => esk = Some(lek.clone()),
                None => break,
            }
        }
        assert_eq!(collected.len(), 5, "forward={forward}: {collected:?}");
        if forward {
            assert_eq!(collected, vec!["s1", "s2", "s4", "s3", "s5"]);
        } else {
            assert_eq!(collected, vec!["s5", "s3", "s4", "s2", "s1"]);
        }
    }

    // 3. LSI sparse index + multi-page pagination (s5 omitted because it lacks `created`)
    let mut lsi_items = Vec::new();
    let mut esk: Option<JsonValue> = None;
    loop {
        let mut req = json!({
            "TableName": "Catalog",
            "IndexName": "pk-created-idx",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": { ":p": { "S": "p1" } },
            "Limit": 2
        });
        if let Some(ref k) = esk {
            req["ExclusiveStartKey"] = k.clone();
        }
        let (st, page) = ddb_call(&app, "/", "Query", &[], req).await;
        assert_eq!(st, StatusCode::OK, "{page}");
        for row in page["Items"].as_array().unwrap() {
            lsi_items.push(row["sk"]["S"].as_str().unwrap().to_string());
        }
        match page.get("LastEvaluatedKey") {
            Some(lek) => esk = Some(lek.clone()),
            None => break,
        }
    }
    assert_eq!(lsi_items, vec!["s1", "s2", "s3", "s4"]);

    // 4. GSI Scan multi-page pagination
    let mut scan_items = Vec::new();
    let mut esk: Option<JsonValue> = None;
    loop {
        let mut req = json!({
            "TableName": "Catalog",
            "IndexName": "cat-score-idx",
            "Limit": 2
        });
        if let Some(ref k) = esk {
            req["ExclusiveStartKey"] = k.clone();
        }
        let (st, page) = ddb_call(&app, "/", "Scan", &[], req).await;
        assert_eq!(st, StatusCode::OK, "{page}");
        for row in page["Items"].as_array().unwrap() {
            scan_items.push(row["sk"]["S"].as_str().unwrap().to_string());
        }
        match page.get("LastEvaluatedKey") {
            Some(lek) => esk = Some(lek.clone()),
            None => break,
        }
    }
    assert_eq!(scan_items, vec!["s1", "s2", "s4", "s3", "s5"]);
}

async fn assert_bad_esk_rejected(
    app: &axum::Router,
    op: &str,
    index_name: Option<&str>,
    bad_esk: JsonValue,
) {
    let mut req = json!({ "TableName": "CursorTbl", "ExclusiveStartKey": bad_esk });
    if let Some(idx) = index_name {
        req["IndexName"] = json!(idx);
    }
    if op == "Query" {
        if index_name.is_some() {
            req["KeyConditionExpression"] = json!("cat = :c");
            req["ExpressionAttributeValues"] = json!({ ":c": { "S": "books" } });
        } else {
            req["KeyConditionExpression"] = json!("pk = :p");
            req["ExpressionAttributeValues"] = json!({ ":p": { "S": "p1" } });
        }
    }
    let (st, resp) = ddb_call(app, "/", op, &[], req).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{op} {index_name:?} {bad_esk} -> {resp}");
    assert!(
        resp["__type"].as_str().is_some_and(|t| t.contains("ValidationException")),
        "{op} {index_name:?} {bad_esk} -> {resp}"
    );
}

#[tokio::test]
async fn ddb_query_and_scan_reject_invalid_exclusive_start_key() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router_with_main_health(db);

    let (st, _) = ddb_call(
        &app,
        "/",
        "CreateTable",
        &[],
        json!({
            "TableName": "CursorTbl",
            "KeySchema": [
                { "AttributeName": "pk", "KeyType": "HASH" },
                { "AttributeName": "sk", "KeyType": "RANGE" }
            ],
            "AttributeDefinitions": [
                { "AttributeName": "pk", "AttributeType": "S" },
                { "AttributeName": "sk", "AttributeType": "S" },
                { "AttributeName": "cat", "AttributeType": "S" },
                { "AttributeName": "score", "AttributeType": "N" }
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "cat-score-idx",
                "KeySchema": [
                    { "AttributeName": "cat", "KeyType": "HASH" },
                    { "AttributeName": "score", "KeyType": "RANGE" }
                ],
                "Projection": { "ProjectionType": "ALL" }
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = ddb_call(
        &app,
        "/",
        "PutItem",
        &[],
        json!({
            "TableName": "CursorTbl",
            "Item": {
                "pk": { "S": "p1" },
                "sk": { "S": "s1" },
                "cat": { "S": "books" },
                "score": { "N": "10" }
            }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    for bad_esk in [
        json!({}),
        json!("not-a-map"),
        json!({ "unrelated": { "S": "x" } }),
        json!({ "pk": { "S": "p1" } }),
        json!({ "pk": { "S": "p1" }, "sk": { "S": "s1" }, "extra": { "S": "z" } }),
        json!({ "pk": { "N": "123" }, "sk": { "S": "s1" } }),
    ] {
        for op in ["Query", "Scan"] {
            assert_bad_esk_rejected(&app, op, None, bad_esk.clone()).await;
        }
    }

    // Partial GSI key (missing base pk/sk) and extra attribute on GSI must also fail with 400 ValidationException.
    for bad_gsi_esk in [
        json!({ "cat": { "S": "books" }, "score": { "N": "10" } }),
        json!({ "cat": { "S": "books" }, "score": { "N": "10" }, "pk": { "S": "p1" }, "sk": { "S": "s1" }, "extra": { "S": "x" } }),
        json!({ "cat": { "S": "books" }, "score": { "S": "wrong-type" }, "pk": { "S": "p1" }, "sk": { "S": "s1" } }),
    ] {
        for op in ["Query", "Scan"] {
            assert_bad_esk_rejected(&app, op, Some("cat-score-idx"), bad_gsi_esk.clone()).await;
        }
    }
}

async fn assert_bad_limit_rejected(app: &axum::Router, action: &str, body: JsonValue) {
    let (st, resp) = ddb_call(app, "/", action, &[], body.clone()).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{action} {body} -> {resp}");
    assert!(
        resp["__type"].as_str().unwrap_or("").contains("ValidationException"),
        "{action} {body} -> {resp}"
    );
}

async fn setup_limit_tables(app: &axum::Router) {
    for tbl in ["LimitTbl", "LimitTbl2"] {
        let (st, _) = ddb_call(
            app,
            "/",
            "CreateTable",
            &[],
            json!({
                "TableName": tbl,
                "KeySchema": [
                    { "AttributeName": "pk", "KeyType": "HASH" },
                    { "AttributeName": "sk", "KeyType": "RANGE" }
                ],
                "AttributeDefinitions": [
                    { "AttributeName": "pk", "AttributeType": "S" },
                    { "AttributeName": "sk", "AttributeType": "S" }
                ],
                "BillingMode": "PAY_PER_REQUEST"
            }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }

    for sk in ["s1", "s2"] {
        let (st, _) = ddb_call(
            app,
            "/",
            "PutItem",
            &[],
            json!({
                "TableName": "LimitTbl",
                "Item": { "pk": { "S": "p1" }, "sk": { "S": sk } }
            }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }
}

async fn assert_limit_valid_pagination(app: &axum::Router) {
    for extra in [json!({}), json!({ "Limit": null })] {
        let mut q_body = json!({
            "TableName": "LimitTbl",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": { ":p": { "S": "p1" } }
        });
        let mut s_body = json!({ "TableName": "LimitTbl" });
        if let Some(lim) = extra.get("Limit") {
            q_body.as_object_mut().unwrap().insert("Limit".to_string(), lim.clone());
            s_body.as_object_mut().unwrap().insert("Limit".to_string(), lim.clone());
        }
        let (st, q_resp) = ddb_call(app, "/", "Query", &[], q_body).await;
        assert_eq!(st, StatusCode::OK, "{q_resp}");
        assert_eq!(q_resp["Count"], 2, "{q_resp}");
        let (st, s_resp) = ddb_call(app, "/", "Scan", &[], s_body).await;
        assert_eq!(st, StatusCode::OK, "{s_resp}");
        assert_eq!(s_resp["Count"], 2, "{s_resp}");
        let (st, lt_resp) = ddb_call(app, "/", "ListTables", &[], extra).await;
        assert_eq!(st, StatusCode::OK, "{lt_resp}");
        assert_eq!(lt_resp["TableNames"].as_array().unwrap().len(), 2, "{lt_resp}");
    }

    let (st, q1) = ddb_call(
        app,
        "/",
        "Query",
        &[],
        json!({
            "TableName": "LimitTbl",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": { ":p": { "S": "p1" } },
            "Limit": 1
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{q1}");
    assert_eq!(q1["Count"], 1, "{q1}");
    assert!(q1.get("LastEvaluatedKey").is_some(), "{q1}");

    let (st, s1) = ddb_call(app, "/", "Scan", &[], json!({ "TableName": "LimitTbl", "Limit": 1 })).await;
    assert_eq!(st, StatusCode::OK, "{s1}");
    assert_eq!(s1["Count"], 1, "{s1}");
    assert!(s1.get("LastEvaluatedKey").is_some(), "{s1}");

    let (st, lt1) = ddb_call(app, "/", "ListTables", &[], json!({ "Limit": 1 })).await;
    assert_eq!(st, StatusCode::OK, "{lt1}");
    assert_eq!(lt1["TableNames"].as_array().unwrap().len(), 1, "{lt1}");
    assert!(lt1.get("LastEvaluatedTableName").is_some(), "{lt1}");
}

#[tokio::test]
async fn ddb_query_scan_and_list_tables_limit_validation() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let app = test_router_with_main_health(Arc::clone(&db));
    setup_limit_tables(&app).await;

    let over_i64_max = u64::try_from(i64::MAX).unwrap() + 1;
    for bad_lim in [
        json!(0),
        json!(-1),
        json!("1"),
        json!(1.5),
        json!(0.0),
        json!(true),
        json!(over_i64_max),
        json!(u64::MAX),
        json!(1e30),
    ] {
        assert_bad_limit_rejected(
            &app,
            "Query",
            json!({
                "TableName": "LimitTbl",
                "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": { ":p": { "S": "p1" } },
                "Limit": bad_lim
            }),
        )
        .await;
        assert_bad_limit_rejected(&app, "Scan", json!({ "TableName": "LimitTbl", "Limit": bad_lim })).await;
    }

    for bad_list_lim in [
        json!(0),
        json!(-1),
        json!("1"),
        json!(1.5),
        json!(true),
        json!(101),
        json!(u64::MAX),
    ] {
        assert_bad_limit_rejected(&app, "ListTables", json!({ "Limit": bad_list_lim })).await;
    }

    assert_limit_valid_pagination(&app).await;
}
