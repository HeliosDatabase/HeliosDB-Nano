//! Realtime DB Change Notifications
//!
//! Subscribes to [`crate::storage::commit_bus::CommitBus`] so committed row
//! mutations from every write surface (PostgreSQL wire, MySQL wire, Embedded API,
//! REST, Hrana `/v2/pipeline`, MCP, and node-local standby replay) fan out in
//! commit order to bounded per-subscriber WebSocket queues without ever blocking
//! storage commits.
//!
//! ## Node-Local Standby Behavior
//! Each `ChangeNotifier` is bound to its local `StorageEngine`. On a physical or
//! logical standby, WebSocket subscribers connected to that standby receive events
//! locally as replicated write batches are applied on that node.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;
use tokio::sync::{mpsc, Notify};

use crate::api::internal_tables::is_hidden_table;
use crate::storage::commit_bus::{CommitListener, CommittedRowEvent};
use crate::EmbeddedDatabase;

/// Default bounded per-subscriber queue depth. Slow subscribers whose queue
/// fills past this capacity are disconnected with a close reason without ever
/// blocking database commits.
pub const SUBSCRIBER_QUEUE_CAPACITY: usize = 256;

/// A serialized DML change event for legacy/direct broadcast consumers.
#[derive(Clone, Debug, serde::Serialize)]
pub struct ChangeEvent {
    pub table: String,
    pub event_type: String,
    pub new_record: Option<serde_json::Value>,
    pub old_record: Option<serde_json::Value>,
    pub timestamp: String,
}

/// Item delivered over a subscriber's bounded queue.
#[derive(Clone, Debug)]
pub enum SubscriberEvent {
    CommittedRow(CommittedRowEvent),
    Direct(ChangeEvent),
}

struct SubscriberEntry {
    tables: HashSet<String>,
    tx: mpsc::Sender<SubscriberEvent>,
    overflowed: Arc<AtomicBool>,
    overflow_notify: Arc<Notify>,
}

/// Handle owned by a single WebSocket connection; unregisters automatically on drop.
pub struct WsSubscriberGuard {
    id: u64,
    notifier: Arc<ChangeNotifier>,
    pub overflowed: Arc<AtomicBool>,
    pub overflow_notify: Arc<Notify>,
}

impl WsSubscriberGuard {
    pub fn subscribe_table(&self, table: &str) {
        self.notifier.add_ws_subscription(self.id, table);
    }

    pub fn unsubscribe_table(&self, table: &str) {
        self.notifier.remove_ws_subscription(self.id, table);
    }
}

impl Drop for WsSubscriberGuard {
    fn drop(&mut self) {
        self.notifier.unregister_ws_subscriber(self.id);
    }
}

/// Manages table-level subscriptions and non-blocking post-commit fan-out.
pub struct ChangeNotifier {
    pub(crate) db: Arc<EmbeddedDatabase>,
    subscriptions: RwLock<HashMap<String, usize>>,
    ws_subscribers: RwLock<HashMap<u64, SubscriberEntry>>,
    next_subscriber_id: AtomicU64,
    sender: tokio::sync::broadcast::Sender<ChangeEvent>,
}

impl ChangeNotifier {
    /// Create a new `ChangeNotifier`. Call [`Self::attach_to_storage`] once wrapped in `Arc`.
    pub fn new(db: Arc<EmbeddedDatabase>) -> Self {
        let (sender, _) = tokio::sync::broadcast::channel(1024);
        Self {
            db,
            subscriptions: RwLock::new(HashMap::new()),
            ws_subscribers: RwLock::new(HashMap::new()),
            next_subscriber_id: AtomicU64::new(1),
            sender,
        }
    }

    /// Register this notifier with `db.storage.commit_bus()`.
    pub fn attach_to_storage(self: &Arc<Self>) {
        let weak: std::sync::Weak<dyn CommitListener> = Arc::downgrade(self) as std::sync::Weak<dyn CommitListener>;
        self.db.storage.commit_bus().register(weak);
    }

    /// Obtain a broadcast receiver (legacy/in-process consumers).
    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<ChangeEvent> {
        self.sender.subscribe()
    }

    /// Open a bounded per-connection WebSocket subscriber channel.
    pub fn open_ws_subscriber(self: &Arc<Self>) -> (WsSubscriberGuard, mpsc::Receiver<SubscriberEvent>) {
        let id = self.next_subscriber_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(SUBSCRIBER_QUEUE_CAPACITY);
        let overflowed = Arc::new(AtomicBool::new(false));
        let overflow_notify = Arc::new(Notify::new());
        self.ws_subscribers.write().insert(
            id,
            SubscriberEntry {
                tables: HashSet::new(),
                tx,
                overflowed: Arc::clone(&overflowed),
                overflow_notify: Arc::clone(&overflow_notify),
            },
        );
        (
            WsSubscriberGuard {
                id,
                notifier: Arc::clone(self),
                overflowed,
                overflow_notify,
            },
            rx,
        )
    }

    fn add_ws_subscription(&self, id: u64, table: &str) {
        let inserted = {
            let mut ws = self.ws_subscribers.write();
            ws.get_mut(&id)
                .is_some_and(|entry| entry.tables.insert(table.to_string()))
        };
        if inserted {
            self.add_table_subscription(table);
        }
    }

    fn remove_ws_subscription(&self, id: u64, table: &str) {
        let removed = {
            let mut ws = self.ws_subscribers.write();
            ws.get_mut(&id).is_some_and(|entry| entry.tables.remove(table))
        };
        if removed {
            self.remove_table_subscription(table);
        }
    }

    fn unregister_ws_subscriber(&self, id: u64) {
        let tables = {
            let mut ws = self.ws_subscribers.write();
            ws.remove(&id).map(|e| e.tables)
        };
        if let Some(set) = tables {
            for t in set {
                self.remove_table_subscription(&t);
            }
        }
    }

    /// Push a direct `ChangeEvent` without blocking.
    pub fn notify(
        &self,
        table: &str,
        event_type: &str,
        new_record: Option<serde_json::Value>,
        old_record: Option<serde_json::Value>,
    ) {
        if !self.is_table_subscribed(table) {
            return;
        }
        let event = ChangeEvent {
            table: table.to_string(),
            event_type: event_type.to_string(),
            new_record,
            old_record,
            timestamp: chrono::Utc::now().to_rfc3339(),
        };
        let _ = self.sender.send(event.clone());
        self.fan_out_ws_item(table, SubscriberEvent::Direct(event));
    }

    fn fan_out_ws_item(&self, table: &str, item: SubscriberEvent) {
        let mut evicted_ids: Vec<u64> = Vec::new();
        {
            let ws = self.ws_subscribers.read();
            for (&id, entry) in ws.iter() {
                if !entry.tables.contains(table) && !entry.tables.contains("*") {
                    continue;
                }
                match entry.tx.try_send(item.clone()) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        entry.overflowed.store(true, Ordering::Release);
                        entry.overflow_notify.notify_one();
                        evicted_ids.push(id);
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        evicted_ids.push(id);
                    }
                }
            }
        }
        for id in evicted_ids {
            self.unregister_ws_subscriber(id);
        }
    }

    /// Increment the subscriber count for `table`.
    pub fn add_table_subscription(&self, table: &str) {
        let mut subs = self.subscriptions.write();
        *subs.entry(table.to_string()).or_insert(0) += 1;
    }

    /// Decrement the subscriber count for `table`.
    pub fn remove_table_subscription(&self, table: &str) {
        let mut subs = self.subscriptions.write();
        if let Some(count) = subs.get_mut(table) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                subs.remove(table);
            }
        }
    }

    /// Return the current subscriber count for a table (mainly for tests).
    #[cfg(test)]
    pub fn subscriber_count(&self, table: &str) -> usize {
        let subs = self.subscriptions.read();
        subs.get(table).copied().unwrap_or(0)
    }
}

impl CommitListener for ChangeNotifier {
    fn is_table_subscribed(&self, table: &str) -> bool {
        let subscribed = {
            let subs = self.subscriptions.read();
            subs.contains_key(table) || subs.contains_key("*")
        };
        // The server's own tables send no events, whatever was subscribed to.
        subscribed && !is_hidden_table(table)
    }

    fn on_committed_rows(&self, events: &[CommittedRowEvent]) {
        for ev in events {
            if !self.is_table_subscribed(&ev.table) {
                continue;
            }
            self.fan_out_ws_item(&ev.table, SubscriberEvent::CommittedRow(ev.clone()));
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn make_notifier() -> Arc<ChangeNotifier> {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let n = Arc::new(ChangeNotifier::new(db));
        n.attach_to_storage();
        n
    }

    #[test]
    fn test_subscribe_and_unsubscribe() {
        let n = make_notifier();
        assert_eq!(n.subscriber_count("users"), 0);

        n.add_table_subscription("users");
        assert_eq!(n.subscriber_count("users"), 1);

        n.add_table_subscription("users");
        assert_eq!(n.subscriber_count("users"), 2);

        n.remove_table_subscription("users");
        assert_eq!(n.subscriber_count("users"), 1);

        n.remove_table_subscription("users");
        assert_eq!(n.subscriber_count("users"), 0);

        n.remove_table_subscription("users");
        assert_eq!(n.subscriber_count("users"), 0);
    }

    #[tokio::test]
    async fn test_notify_with_subscriber() {
        let n = make_notifier();
        let mut rx = n.subscribe();
        n.add_table_subscription("orders");

        n.notify("orders", "INSERT", Some(serde_json::json!({"id": 1})), None);

        let ev = rx.recv().await.unwrap();
        assert_eq!(ev.table, "orders");
        assert_eq!(ev.event_type, "INSERT");
        assert_eq!(ev.new_record, Some(serde_json::json!({"id": 1})));
        assert!(ev.old_record.is_none());
    }

    #[tokio::test]
    async fn test_notify_without_subscriber_is_noop() {
        let n = make_notifier();
        let mut rx = n.subscribe();

        n.notify("orders", "INSERT", Some(serde_json::json!({"id": 1})), None);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_wildcard_subscription() {
        let n = make_notifier();
        let mut rx = n.subscribe();
        n.add_table_subscription("*");

        n.notify("any_table", "DELETE", None, Some(serde_json::json!({"id": 42})));

        let ev = rx.recv().await.unwrap();
        assert_eq!(ev.table, "any_table");
        assert_eq!(ev.event_type, "DELETE");
    }
}
