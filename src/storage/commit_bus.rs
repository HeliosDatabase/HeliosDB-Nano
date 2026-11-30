//! Post-commit row change publication bus for Realtime WebSocket subscriptions.
//!
//! Emits [`CommittedRowEvent`]s strictly *after* a RocksDB write group has
//! committed on any write path (embedded SQL, PostgreSQL wire, MySQL wire,
//! REST, Hrana, MCP, fast-path DML, transactions, or node-local standby replay).
//! Never blocks commits: when zero listeners are attached, [`CommitBus::has_any_listeners`]
//! and [`CommitBus::has_table_subscribers`] cost a single relaxed atomic load.

use crate::{DataType, Schema, Tuple, Value};
use chrono::Utc;
use parking_lot::RwLock;
use serde_json::{json, Value as JsonValue};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Weak;

/// Row mutation kind emitted after commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOp {
    Insert,
    Update,
    Delete,
}

impl RowOp {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        }
    }
}

/// One committed row mutation in commit order.
#[derive(Debug, Clone)]
pub struct CommittedRowEvent {
    pub table: String,
    pub op: RowOp,
    pub row_id: u64,
    pub old_tuple: Option<Tuple>,
    pub new_tuple: Option<Tuple>,
    pub timestamp_rfc3339: String,
}

/// Non-blocking post-commit subscriber interface (`ChangeNotifier`).
pub trait CommitListener: Send + Sync {
    /// True if at least one active subscriber wants events for `table` (or `"*"`).
    fn is_table_subscribed(&self, table: &str) -> bool;

    /// Receive committed row events in commit order. Must never block!
    fn on_committed_rows(&self, events: &[CommittedRowEvent]);
}

/// Engine-wide registry of post-commit listeners.
#[derive(Default)]
pub struct CommitBus {
    listener_count: AtomicUsize,
    listeners: RwLock<Vec<Weak<dyn CommitListener>>>,
}

impl std::fmt::Debug for CommitBus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitBus")
            .field("listener_count", &self.listener_count.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl CommitBus {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a weak listener reference.
    pub fn register(&self, listener: Weak<dyn CommitListener>) {
        let mut guard = self.listeners.write();
        guard.retain(|w| w.strong_count() > 0);
        guard.push(listener);
        self.listener_count.store(guard.len(), Ordering::Release);
    }

    /// Fast relaxed check: true when at least one listener was registered.
    #[inline]
    pub fn has_any_listeners(&self) -> bool {
        self.listener_count.load(Ordering::Relaxed) > 0
    }

    /// True if any live listener has an active subscription for `table`.
    #[inline]
    pub fn has_table_subscribers(&self, table: &str) -> bool {
        if !self.has_any_listeners() {
            return false;
        }
        if table.starts_with("__mv_") {
            return false;
        }
        let guard = self.listeners.read();
        let mut any_alive = false;
        let mut matched = false;
        for weak in guard.iter() {
            if let Some(arc) = weak.upgrade() {
                any_alive = true;
                if arc.is_table_subscribed(table) {
                    matched = true;
                    break;
                }
            }
        }
        drop(guard);
        if !any_alive {
            let mut w = self.listeners.write();
            w.retain(|x| x.strong_count() > 0);
            self.listener_count.store(w.len(), Ordering::Release);
        }
        matched
    }

    /// Publish a slice of committed row events to all live listeners.
    pub fn publish(&self, events: &[CommittedRowEvent]) {
        if events.is_empty() || !self.has_any_listeners() {
            return;
        }
        let live: Vec<_> = {
            let guard = self.listeners.read();
            guard.iter().filter_map(Weak::upgrade).collect()
        };
        if live.is_empty() {
            let mut w = self.listeners.write();
            w.retain(|x| x.strong_count() > 0);
            self.listener_count.store(w.len(), Ordering::Release);
            return;
        }
        for listener in live {
            listener.on_committed_rows(events);
        }
    }

    /// Convenience helper for single-row commits.
    pub fn publish_single(
        &self,
        table: &str,
        op: RowOp,
        row_id: u64,
        old_tuple: Option<Tuple>,
        new_tuple: Option<Tuple>,
    ) {
        let ev = CommittedRowEvent {
            table: table.to_string(),
            op,
            row_id,
            old_tuple,
            new_tuple,
            timestamp_rfc3339: Utc::now().to_rfc3339(),
        };
        self.publish(std::slice::from_ref(&ev));
    }
}

/// Convert a SQL [`Value`] into a JSON representation for Realtime change payloads.
pub fn sql_value_to_json(val: &Value) -> JsonValue {
    match val {
        Value::Null => JsonValue::Null,
        Value::Boolean(b) => JsonValue::Bool(*b),
        Value::Int2(v) => json!(*v),
        Value::Int4(v) => json!(*v),
        Value::Int8(v) => json!(*v),
        Value::Float4(v) => json!(*v),
        Value::Float8(v) => json!(*v),
        Value::Numeric(d) => json!(d.to_string()),
        Value::String(s) => JsonValue::String(s.clone()),
        Value::Bytes(b) => JsonValue::String(hex::encode(b)),
        Value::Timestamp(ts) => json!(ts.to_rfc3339()),
        Value::Date(d) => json!(d.to_string()),
        Value::Time(t) => json!(t.to_string()),
        Value::Uuid(u) => json!(u.to_string()),
        Value::Json(s) => serde_json::from_str::<JsonValue>(s).unwrap_or_else(|_| JsonValue::String(s.clone())),
        Value::Vector(v) => json!(v.as_slice()),
        Value::Array(items) => JsonValue::Array(items.iter().map(sql_value_to_json).collect()),
        other => JsonValue::String(other.to_string()),
    }
}

/// Convert a [`Tuple`] and its [`Schema`] into a JSON object `{ column_name: value }`.
pub fn tuple_to_json_record(schema: &Schema, tuple: &Tuple) -> JsonValue {
    let mut map = serde_json::Map::with_capacity(schema.columns.len());
    for (idx, col) in schema.columns.iter().enumerate() {
        let val = tuple.values.get(idx).unwrap_or(&Value::Null);
        if matches!(col.data_type, DataType::Json | DataType::Jsonb) {
            if let Value::String(s) = val {
                let parsed = serde_json::from_str::<JsonValue>(s).unwrap_or_else(|_| JsonValue::String(s.clone()));
                map.insert(col.name.clone(), parsed);
                continue;
            }
        }
        map.insert(col.name.clone(), sql_value_to_json(val));
    }
    JsonValue::Object(map)
}
