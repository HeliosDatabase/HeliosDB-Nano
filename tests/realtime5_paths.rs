#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

mod mysql_wire_client;

use axum::http::header;
use base64::Engine as _;
use futures::{SinkExt, StreamExt};
#[cfg(feature = "mcp-endpoint")]
use heliosdb_nano::mcp::principal::{call_tool_in_session, McpSession};
use heliosdb_nano::{
    api::{attach_http_auth, ApiServer, HttpAuthPolicy},
    privileges,
    protocol::postgres::{
        server::{PgServer, PgServerConfig},
        AuthManager, AuthMethod, InMemoryPasswordStore, PasswordStore, SharedPasswordStore,
    },
    EmbeddedDatabase,
};
use serde_json::{json, Value as JsonValue};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres::NoTls;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
};

async fn start_http_server(db: Arc<EmbeddedDatabase>, users: &[(&str, &str)]) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let api = ApiServer::new(addr, Arc::clone(&db)).into_router();
    let gated = privileges::request::attach_role_gate(api, Arc::clone(&db));
    let mut store = InMemoryPasswordStore::new();
    for (u, p) in users {
        store.add_user(*u, *p).unwrap();
    }
    let mgr = AuthManager::with_password_store(AuthMethod::ScramSha256, SharedPasswordStore::new(store));
    let policy = Arc::new(HttpAuthPolicy::from_auth_manager(Some(Arc::new(mgr)), None, false));
    let app = attach_http_auth(gated, policy);
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

async fn start_pg_server(db: Arc<EmbeddedDatabase>) -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr), db).unwrap();
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    addr.port()
}

async fn ws_subscribe(
    addr: SocketAddr,
    user: &str,
    pw: &str,
    table: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let url = format!("ws://{addr}/realtime/v1/websocket");
    let mut req = url.into_client_request().unwrap();
    let token = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pw}"));
    req.headers_mut()
        .insert(header::AUTHORIZATION, format!("Basic {token}").parse().unwrap());
    let (mut ws, _) = connect_async(req).await.unwrap();
    let join = json!({
        "event": "phx_join",
        "topic": format!("realtime:public:{table}"),
        "ref": "1",
        "payload": {
            "config": {
                "postgres_changes": [{ "event": "*", "schema": "public", "table": table }]
            }
        }
    });
    ws.send(Message::Text(join.to_string())).await.unwrap();
    // Drain phx_reply
    let reply = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let txt = reply.into_text().unwrap();
    assert!(txt.contains("phx_reply"), "expected phx_reply, got: {txt}");
    ws
}

async fn next_change(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    timeout_ms: u64,
) -> Option<JsonValue> {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    while let Ok(Some(Ok(msg))) = tokio::time::timeout_at(deadline, ws.next()).await {
        if let Message::Text(txt) = msg {
            if let Ok(v) = serde_json::from_str::<JsonValue>(&txt) {
                if v["event"] == "postgres_changes" {
                    return Some(v["payload"].clone());
                }
            }
        }
    }
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_across_embedded_pgwire_mysql_hrana_rest_and_mcp_reach_ws_filtered_by_grants_and_rls() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE rt_events (id INT PRIMARY KEY, owner TEXT NOT NULL, note TEXT NOT NULL)")
        .unwrap();
    db.execute("CREATE ROLE alice LOGIN PASSWORD 'pw'").unwrap();
    db.execute("CREATE ROLE denied_role LOGIN PASSWORD 'pw'").unwrap();
    db.execute("GRANT SELECT ON rt_events TO alice").unwrap();
    db.execute("ALTER TABLE rt_events ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY rt_owner_pol ON rt_events FOR SELECT USING (owner = current_user)")
        .unwrap();

    let http_addr = start_http_server(
        Arc::clone(&db),
        &[("postgres", "pw"), ("alice", "pw"), ("denied_role", "pw")],
    )
    .await;
    let pg_port = start_pg_server(Arc::clone(&db)).await;

    let mut ws_super = ws_subscribe(http_addr, "postgres", "pw", "rt_events").await;
    let mut ws_alice = ws_subscribe(http_addr, "alice", "pw", "rt_events").await;
    let mut ws_denied = ws_subscribe(http_addr, "denied_role", "pw", "rt_events").await;

    // 1. Embedded API write (owner = 'alice')
    db.execute("INSERT INTO rt_events VALUES (1, 'alice', 'from-embedded')")
        .unwrap();

    // 2. PostgreSQL wire write (owner = 'bob' -> hidden from alice by RLS!)
    let (pg, pg_conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={pg_port} user=postgres dbname=heliosdb"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = pg_conn.await;
    });
    pg.execute("INSERT INTO rt_events VALUES (2, 'bob', 'from-pgwire')", &[])
        .await
        .unwrap();

    // 3. MySQL wire write (owner = 'alice')
    let mut my = mysql_wire_client::trust_session_as(&db, mysql_wire_client::CAPS, "postgres").await;
    my.query("INSERT INTO rt_events VALUES (3, 'alice', 'from-mysql')")
        .await;

    // 4. Hrana /v2/pipeline write (owner = 'alice')
    let basic_pg = base64::engine::general_purpose::STANDARD.encode("postgres:pw");
    let client = reqwest::Client::new();
    let hrana_res = client
        .post(format!("http://{http_addr}/v2/pipeline"))
        .header("authorization", format!("Basic {basic_pg}"))
        .json(&json!({
            "requests": [
                { "type": "execute", "stmt": { "sql": "INSERT INTO rt_events VALUES (4, 'alice', 'from-hrana')" } },
                { "type": "close" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert!(hrana_res.status().is_success());

    // 5. REST /rest/v1/rt_events write (must arrive ONCE, not duplicated!)
    let rest_res = client
        .post(format!("http://{http_addr}/rest/v1/rt_events"))
        .header("authorization", format!("Basic {basic_pg}"))
        .json(&json!({ "id": 5, "owner": "alice", "note": "from-rest" }))
        .send()
        .await
        .unwrap();
    assert!(rest_res.status().is_success());

    // 6. MCP tool write (when compiled with mcp-endpoint)
    #[cfg(feature = "mcp-endpoint")]
    {
        db.execute("GRANT INSERT ON rt_events TO alice").unwrap();
        db.execute("CREATE POLICY rt_owner_ins ON rt_events FOR INSERT WITH CHECK (owner = current_user)")
            .unwrap();
        let mcp_sess = Arc::new(McpSession::new(Some("alice")));
        let res = call_tool_in_session(
            Some(&db),
            &mcp_sess,
            "heliosdb_insert",
            json!({
                "table": "rt_events",
                "rows": [{ "id": 6, "owner": "alice", "note": "from-mcp" }]
            }),
        );
        assert!(!res.is_error, "MCP write failed: {res:?}");
    }

    let expected_super = if cfg!(feature = "mcp-endpoint") {
        vec![1, 2, 3, 4, 5, 6]
    } else {
        vec![1, 2, 3, 4, 5]
    };

    let mut super_ids = Vec::new();
    for _ in 0..expected_super.len() {
        let ev = next_change(&mut ws_super, 2500)
            .await
            .expect("expected superuser change event");
        super_ids.push(ev["record"]["id"].as_i64().unwrap());
    }
    assert_eq!(super_ids, expected_super, "superuser must see all commits in order");
    // Ensure no duplicate event from REST!
    assert!(
        next_change(&mut ws_super, 150).await.is_none(),
        "unexpected duplicate change event"
    );

    // Alice has SELECT + RLS `owner = current_user`, so she sees 1, 3, 4, 5[, 6] and NEVER sees row 2 ('bob')!
    let expected_alice: Vec<i64> = expected_super.into_iter().filter(|id| *id != 2).collect();
    let mut alice_ids = Vec::new();
    for _ in 0..expected_alice.len() {
        let ev = next_change(&mut ws_alice, 2500)
            .await
            .expect("expected alice RLS-permitted event");
        alice_ids.push(ev["record"]["id"].as_i64().unwrap());
    }
    assert_eq!(alice_ids, expected_alice);
    assert!(
        next_change(&mut ws_alice, 150).await.is_none(),
        "RLS leaked row to alice"
    );

    // `denied_role` lacks SELECT on `rt_events` -> receives ZERO events!
    assert!(
        next_change(&mut ws_denied, 250).await.is_none(),
        "unprivileged subscriber received table rows without SELECT grant"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_websocket_subscriber_is_disconnected_with_reason_without_blocking_commits() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE burst_t (id INT PRIMARY KEY, payload TEXT)")
        .unwrap();

    let http_addr = start_http_server(Arc::clone(&db), &[("postgres", "pw")]).await;

    // Subscribe and then stop reading from `ws_slow` while flooding commits.
    let mut ws_slow = ws_subscribe(http_addr, "postgres", "pw", "burst_t").await;

    let start = std::time::Instant::now();
    // Commit a 350-row burst in one transaction (exceeding SUBSCRIBER_QUEUE_CAPACITY = 256)
    // followed by autocommit inserts so the bounded queue deterministically overflows.
    db.execute("BEGIN").unwrap();
    for i in 1..=350 {
        db.execute(&format!("INSERT INTO burst_t VALUES ({i}, 'burst-{i}')"))
            .unwrap();
    }
    db.execute("COMMIT").unwrap();
    for i in 351..=400 {
        db.execute(&format!("INSERT INTO burst_t VALUES ({i}, 'burst-{i}')"))
            .unwrap();
    }
    assert!(
        start.elapsed() < Duration::from_secs(10),
        "commits must never block on a slow WebSocket subscriber"
    );

    // Drain frames until Close frame (with non-empty reason) or stream EOF arrives.
    let mut saw_disconnect_reason = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while let Ok(item) = tokio::time::timeout_at(deadline, ws_slow.next()).await {
        match item {
            Some(Ok(Message::Close(Some(frame)))) => {
                assert!(
                    !frame.reason.is_empty(),
                    "slow subscriber close frame must carry a reason"
                );
                saw_disconnect_reason = true;
                break;
            }
            Some(Ok(Message::Text(txt)))
                if txt.contains("slow") || txt.contains("lagged") || txt.contains("overflow") =>
            {
                saw_disconnect_reason = true;
            }
            Some(Ok(_)) => continue,
            Some(Err(_)) | None => break,
        }
    }
    assert!(
        saw_disconnect_reason,
        "slow subscriber must be disconnected with an explicit backpressure reason"
    );
}
