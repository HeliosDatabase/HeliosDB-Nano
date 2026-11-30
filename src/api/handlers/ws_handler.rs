//! WebSocket handler for realtime DB change notifications.
//!
//! Serves `/realtime/v1/websocket` with:
//! - Post-commit row events across all write surfaces in commit order per table
//! - Per-subscriber `SELECT` privilege and RLS `SELECT` policy filtering
//! - Bounded per-subscriber outbound queues that disconnect slow subscribers
//!   with an explicit close reason (`1008 Policy Violation`) without blocking commits.

use axum::{
    extract::{
        ws::{close_code, CloseFrame, Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    http::HeaderMap,
    response::IntoResponse,
};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tracing::{debug, info, warn};

use crate::api::change_notifier::{SubscriberEvent, WsSubscriberGuard};
use crate::api::server::AppState;
use crate::privileges::gate::{Gate, RequiredColumns};
use crate::sql::Evaluator;
use crate::storage::commit_bus::{tuple_to_json_record, CommittedRowEvent, RowOp};
use crate::{EmbeddedDatabase, Schema, Tuple, Value};

const SLOW_SUBSCRIBER_REASON: &str = "slow subscriber: outbound queue overflow";

/// HTTP upgrade handler for `/realtime/v1/websocket`.
pub async fn ws_upgrade(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    let role = resolve_ws_subscriber_role(&headers, &params, &state);
    ws.write_buffer_size(4 * 1024)
        .max_write_buffer_size(16 * 1024)
        .on_upgrade(move |socket| handle_ws(socket, state, role))
}

fn resolve_ws_subscriber_role(
    headers: &HeaderMap,
    params: &HashMap<String, String>,
    state: &AppState,
) -> Option<String> {
    if let Some(account) = crate::privileges::request::account() {
        if !account.is_empty() {
            return Some(account.to_string());
        }
    }
    let bearer = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")))
        .map(ToString::to_string)
        .or_else(|| params.get("apikey").or_else(|| params.get("token")).cloned());
    if let (Some(tok), Some(bridge)) = (bearer, &state.auth_bridge) {
        if let Ok(Some(role)) = bridge.decode_role_claim(&tok) {
            return Some(role);
        }
    }
    None
}

/// Evaluate whether `subscriber_role` may observe `ev` under catalog `SELECT`
/// privileges and row-level security `SELECT` policies, returning the sanitized
/// `(new_record, old_record)` JSON pair when visible, or `None` when hidden.
fn filter_event_for_subscriber(
    db: &EmbeddedDatabase,
    subscriber_role: Option<&str>,
    ev: &CommittedRowEvent,
) -> Option<(Option<serde_json::Value>, Option<serde_json::Value>)> {
    let Ok(schema) = db.storage.catalog().get_table_schema(&ev.table) else {
        return None;
    };

    let catalog_role = match subscriber_role {
        Some("service_role") | None => None,
        Some(r) if crate::storage::is_reserved_role_name(r) => None,
        Some(r) => {
            let snap = crate::privileges::catalog::snapshot(&db.storage).ok()?;
            match snap.role(r) {
                Some(entry) if entry.rolsuper => None,
                Some(_) => Some(r),
                None => None,
            }
        }
    };

    let Some(restricted_role) = catalog_role else {
        let new_json = ev.new_tuple.as_ref().map(|t| tuple_to_json_record(&schema, t));
        let old_json = ev.old_tuple.as_ref().map(|t| tuple_to_json_record(&schema, t));
        return Some((new_json, old_json));
    };

    let _pin = crate::privileges::request::pin_account(restricted_role);

    // 1. Table-level SELECT privilege check (fail-closed).
    if let Some(gate) = Gate::current(&db.storage).ok()? {
        if gate
            .require_relation(&ev.table, "SELECT", &RequiredColumns::AllColumns)
            .is_err()
        {
            return None;
        }
    }

    // 2. Row-level security SELECT policy check (fail-closed).
    let rls_pred = EmbeddedDatabase::storage_rls_select_predicate(&db.storage, &ev.table, None).ok()?;
    let row_visible = |tuple: &Tuple| -> bool {
        let Some(ref pred) = rls_pred else {
            return true;
        };
        let eval = Evaluator::new(Arc::new(Schema::clone(&schema)));
        matches!(eval.evaluate(pred, tuple), Ok(Value::Boolean(true)))
    };

    match ev.op {
        RowOp::Insert => {
            let new_t = ev.new_tuple.as_ref()?;
            if !row_visible(new_t) {
                return None;
            }
            Some((Some(tuple_to_json_record(&schema, new_t)), None))
        }
        RowOp::Delete => {
            if let Some(old_t) = ev.old_tuple.as_ref() {
                if !row_visible(old_t) {
                    return None;
                }
                Some((None, Some(tuple_to_json_record(&schema, old_t))))
            } else {
                // Physical standby delete without pre-image: hide if RLS is active on the table.
                if rls_pred.is_some() {
                    None
                } else {
                    Some((None, None))
                }
            }
        }
        RowOp::Update => {
            let new_vis = ev
                .new_tuple
                .as_ref()
                .filter(|t| row_visible(t))
                .map(|t| tuple_to_json_record(&schema, t));
            let old_vis = ev
                .old_tuple
                .as_ref()
                .filter(|t| row_visible(t))
                .map(|t| tuple_to_json_record(&schema, t));
            if new_vis.is_none() && old_vis.is_none() {
                return None;
            }
            Some((new_vis, old_vis))
        }
    }
}

async fn disconnect_slow_subscriber(socket: &mut WebSocket) {
    let sys_msg = serde_json::json!({
        "event": "system",
        "payload": {
            "status": "error",
            "message": SLOW_SUBSCRIBER_REASON,
        }
    });
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        socket.send(Message::Text(sys_msg.to_string())),
    )
    .await;
    let close = CloseFrame {
        code: close_code::POLICY,
        reason: Cow::Borrowed(SLOW_SUBSCRIBER_REASON),
    };
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        socket.send(Message::Close(Some(close))),
    )
    .await;
}

/// Main loop for a single WebSocket connection.
async fn handle_ws(mut socket: WebSocket, state: AppState, subscriber_role: Option<String>) {
    info!(role = ?subscriber_role, "WS client connected");

    let Some(notifier) = state.change_notifier.clone() else {
        let err = serde_json::json!({
            "event": "system",
            "payload": {
                "status": "error",
                "message": "Realtime notifications are not enabled on this server"
            }
        });
        let _ = socket.send(Message::Text(err.to_string())).await;
        return;
    };

    let (sub_guard, mut rx) = notifier.open_ws_subscriber();
    let overflowed = Arc::clone(&sub_guard.overflowed);
    let overflow_notify = Arc::clone(&sub_guard.overflow_notify);
    let mut subscribed_tables: Vec<String> = Vec::new();
    let mut disconnect_due_to_overflow = false;

    loop {
        if overflowed.load(Ordering::Acquire) {
            disconnect_due_to_overflow = true;
            break;
        }

        tokio::select! {
            biased;

            () = overflow_notify.notified() => {
                disconnect_due_to_overflow = true;
                break;
            }

            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        handle_client_message(
                            &text,
                            &mut socket,
                            &sub_guard,
                            &mut subscribed_tables,
                        )
                        .await;
                    }
                    Some(Ok(Message::Ping(data))) => {
                        if socket.send(Message::Pong(data)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => {
                        debug!("WS client disconnected");
                        break;
                    }
                    Some(Err(e)) => {
                        warn!("WS recv error: {e}");
                        break;
                    }
                    _ => {}
                }
            }

            maybe_ev = rx.recv() => {
                let Some(item) = maybe_ev else {
                    if overflowed.load(Ordering::Acquire) {
                        disconnect_due_to_overflow = true;
                    }
                    break;
                };

                let payload_opt = match item {
                    SubscriberEvent::CommittedRow(ev) => {
                        filter_event_for_subscriber(&state.db, subscriber_role.as_deref(), &ev)
                            .map(|(new_rec, old_rec)| {
                                serde_json::json!({
                                    "event": "postgres_changes",
                                    "payload": {
                                        "type": ev.op.as_str(),
                                        "table": ev.table,
                                        "record": new_rec,
                                        "old_record": old_rec,
                                        "commit_timestamp": ev.timestamp_rfc3339,
                                    }
                                })
                            })
                    }
                    SubscriberEvent::Direct(ev) => {
                        Some(serde_json::json!({
                            "event": "postgres_changes",
                            "payload": {
                                "type": ev.event_type,
                                "table": ev.table,
                                "record": ev.new_record,
                                "old_record": ev.old_record,
                                "commit_timestamp": ev.timestamp,
                            }
                        }))
                    }
                };

                if let Some(payload) = payload_opt {
                    tokio::select! {
                        biased;
                        () = overflow_notify.notified() => {
                            disconnect_due_to_overflow = true;
                            break;
                        }
                        send_res = socket.send(Message::Text(payload.to_string())) => {
                            if send_res.is_err() {
                                if overflowed.load(Ordering::Acquire) {
                                    disconnect_due_to_overflow = true;
                                }
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    drop(sub_guard);
    drop(rx);
    if disconnect_due_to_overflow {
        disconnect_slow_subscriber(&mut socket).await;
    }
    info!(
        "WS client disconnected, {} subscriptions cleaned up",
        subscribed_tables.len()
    );
}

async fn handle_client_message(
    text: &str,
    socket: &mut WebSocket,
    sub_guard: &WsSubscriberGuard,
    subscribed_tables: &mut Vec<String>,
) {
    let msg: serde_json::Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(e) => {
            debug!("WS ignoring non-JSON message: {e}");
            return;
        }
    };

    let event = msg.get("event").and_then(|e| e.as_str()).unwrap_or("");
    let topic = msg.get("topic").and_then(|t| t.as_str()).unwrap_or("");
    let msg_ref = msg.get("ref").and_then(|r| r.as_str());

    match event {
        "phx_join" => {
            let table = extract_table_from_join(&msg, topic);
            if !table.is_empty() && !subscribed_tables.contains(&table) {
                sub_guard.subscribe_table(&table);
                subscribed_tables.push(table.clone());
                info!("WS subscribed to table: {table}");
            }

            let reply = serde_json::json!({
                "event": "phx_reply",
                "topic": topic,
                "ref": msg_ref,
                "payload": {
                    "status": "ok",
                    "response": {}
                }
            });
            let _ = socket.send(Message::Text(reply.to_string())).await;
        }

        "phx_leave" => {
            let table = extract_table_from_topic(topic);
            if let Some(pos) = subscribed_tables.iter().position(|t| t == &table) {
                sub_guard.unsubscribe_table(&table);
                subscribed_tables.remove(pos);
                info!("WS unsubscribed from table: {table}");
            }

            let reply = serde_json::json!({
                "event": "phx_reply",
                "topic": topic,
                "ref": msg_ref,
                "payload": {
                    "status": "ok",
                    "response": {}
                }
            });
            let _ = socket.send(Message::Text(reply.to_string())).await;
        }

        "heartbeat" => {
            let reply = serde_json::json!({
                "event": "phx_reply",
                "topic": "phoenix",
                "ref": msg_ref,
                "payload": {
                    "status": "ok",
                    "response": {}
                }
            });
            let _ = socket.send(Message::Text(reply.to_string())).await;
        }

        other => {
            debug!("WS unknown event: {other}");
        }
    }
}

fn extract_table_from_join(msg: &serde_json::Value, topic: &str) -> String {
    if let Some(table) = msg
        .get("payload")
        .and_then(|p| p.get("config"))
        .and_then(|c| c.get("postgres_changes"))
        .and_then(|pcs| pcs.as_array())
        .and_then(|arr| arr.first())
        .and_then(|pc| pc.get("table"))
        .and_then(|t| t.as_str())
    {
        return table.to_string();
    }
    extract_table_from_topic(topic)
}

fn extract_table_from_topic(topic: &str) -> String {
    topic.rsplit(':').next().unwrap_or(topic).to_string()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_table_from_topic_full() {
        assert_eq!(extract_table_from_topic("realtime:public:users"), "users");
    }

    #[test]
    fn test_extract_table_from_topic_short() {
        assert_eq!(extract_table_from_topic("realtime:orders"), "orders");
    }

    #[test]
    fn test_extract_table_from_topic_plain() {
        assert_eq!(extract_table_from_topic("items"), "items");
    }

    #[test]
    fn test_extract_table_from_topic_wildcard() {
        assert_eq!(extract_table_from_topic("realtime:*"), "*");
    }

    #[test]
    fn test_extract_table_from_join_with_config() {
        let msg = serde_json::json!({
            "event": "phx_join",
            "topic": "realtime:public:users",
            "payload": {
                "config": {
                    "postgres_changes": [
                        { "event": "*", "schema": "public", "table": "orders" }
                    ]
                }
            }
        });
        assert_eq!(extract_table_from_join(&msg, "realtime:public:users"), "orders");
    }

    #[test]
    fn test_extract_table_from_join_fallback_to_topic() {
        let msg = serde_json::json!({
            "event": "phx_join",
            "topic": "realtime:public:users",
            "payload": {}
        });
        assert_eq!(extract_table_from_join(&msg, "realtime:public:users"), "users");
    }
}
