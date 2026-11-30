//! Prepared statement and portal management for extended query protocol
//!
//! This module implements storage and execution of prepared statements and portals
//! for the PostgreSQL extended query protocol.

use crate::sql::interpolate::value_to_sql_literal;
use crate::sql::logical_plan::LogicalPlan;
use crate::{Error, Result, Schema, Tuple, Value};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Prepared statement with optional cached plan
#[derive(Debug, Clone)]
pub struct PreparedStatement {
    /// Statement name (empty string for unnamed)
    pub name: String,
    /// Original SQL query text
    pub query: String,
    /// Parameter type OIDs (0 = infer)
    pub param_types: Vec<i32>,
    /// Result schema (if available)
    pub result_schema: Option<Schema>,
    /// Cached logical plan, populated at first Execute (R5.W2). The plan
    /// contains Parameter nodes that are resolved at execution time, so it
    /// is reusable across Executes with different bound values.
    pub cached_plan: Option<Arc<LogicalPlan>>,
    /// Plan-cache invalidation epoch captured when `cached_plan` was
    /// populated. If the engine's plan cache has been cleared since (DDL),
    /// the cached plan is considered stale and re-fetched.
    pub cached_plan_epoch: u64,
    /// Spec R5.6: the layout epochs `cached_plan` was built under. The pin is used
    /// only while they are current; a schema change of one of its tables since makes
    /// Execute plan again.
    pub cached_plan_layout: crate::storage::LayoutStamp,
    /// Catalog-dispatcher decision made once at Parse (R5.W2):
    /// - `Some(true)`  — the pg_catalog / information_schema emulator
    ///   serves this query; Execute runs the (substituted) catalog path.
    /// - `Some(false)` — engine query; Execute skips both the per-Execute
    ///   `substitute_parameters` call and the catalog regex scan.
    /// - `None` — undecided (Parse-time probe errored, or the statement
    ///   was created outside `handle_parse_extended`); Execute keeps the
    ///   legacy per-Execute scan.
    pub is_catalog: Option<bool>,
    /// What Execute compares a plan's output with (decision 2(h), spec R5.2).
    pub result_shape: ResultShapeState,
}

/// What a prepared statement promised its client about the shape of its rows,
/// and how fresh `PreparedStatement::result_schema` is (decision 2(h), spec R5.2).
#[derive(Debug, Clone, Default)]
pub struct ResultShapeState {
    /// The row description this client was last sent for the statement, by a
    /// Describe of the statement or of one of its portals. `None`: nothing was
    /// sent, so nothing was promised, and a portal gets whatever shape the
    /// statement has when it runs.
    pub described: Option<Schema>,
    /// `(plan-cache epoch, schema generation)` read before `result_schema` was
    /// derived. Both move on a schema change; while neither has, no parse or plan
    /// is spent on the question.
    pub stamp: (u64, u64),
    /// The session's name resolution `result_schema` was derived under (its
    /// schema, `search_path` and branch), `None` for the default. Derived again
    /// when the session's differs.
    pub scope: Option<String>,
    /// `result_schema` is the statement text's guess (the planner refused it at
    /// Parse: `synthesise_schema_from_ast`), every column TEXT, one per select
    /// item. Described that way it cannot be compared with a plan.
    pub synthesised: bool,
}

/// Portal (bound statement ready for execution)
#[derive(Debug, Clone)]
pub struct Portal {
    /// Portal name (empty string for unnamed)
    pub name: String,
    /// Statement name this portal is bound to
    pub statement_name: String,
    /// Bound parameter values
    pub params: Vec<Option<Vec<u8>>>,
    /// Parameter formats (0 = text, 1 = binary)
    pub param_formats: Vec<i16>,
    /// Result column formats (0 = text, 1 = binary)
    pub result_formats: Vec<i16>,
    /// Current execution state
    pub state: PortalState,
    /// What this portal promised its client about its rows (decision 2(h)).
    pub shape: PortalShape,
}

/// What a portal promised: a Describe of the portal binds it, and otherwise its
/// statement's Describe does, as in PostgreSQL.
#[derive(Debug, Clone, Default)]
pub struct PortalShape {
    /// The row description a Describe of this portal sent.
    pub described: Option<Schema>,
    /// The statement's result width when Bind took the result format codes.
    pub width_at_bind: Option<usize>,
}

/// Portal execution state
#[derive(Debug, Clone, PartialEq)]
pub enum PortalState {
    /// Portal created, not executed
    Ready,
    /// Portal executing with suspended state
    Suspended {
        /// Number of rows already returned
        rows_returned: usize,
        /// Cached results (if available)
        cached_results: Option<Vec<Tuple>>,
    },
    /// Portal execution complete
    Complete,
}

/// Prepared statement and portal manager
pub struct PreparedStatementManager {
    /// Prepared statements (name → statement)
    statements: Arc<RwLock<HashMap<String, PreparedStatement>>>,
    /// Portals (name → portal)
    portals: Arc<RwLock<HashMap<String, Portal>>>,
    /// Maximum number of statements to cache
    max_statements: usize,
    /// Maximum number of portals
    max_portals: usize,
    /// Statement creation order for LRU eviction
    statement_order: Arc<RwLock<Vec<String>>>,
    /// The session whose `pg_prepared_statements` lists the named statements
    /// kept here, once the connection has one.
    listing: std::sync::OnceLock<Arc<crate::session::scoped::SessionScopedState>>,
}

impl PreparedStatementManager {
    /// Create a new prepared statement manager
    pub fn new() -> Self {
        Self::with_capacity(1000, 500) // Increased limits
    }

    /// Create manager with custom capacity limits
    pub fn with_capacity(max_statements: usize, max_portals: usize) -> Self {
        Self {
            statements: Arc::new(RwLock::new(HashMap::new())),
            portals: Arc::new(RwLock::new(HashMap::new())),
            max_statements,
            max_portals,
            statement_order: Arc::new(RwLock::new(Vec::new())),
            listing: std::sync::OnceLock::new(),
        }
    }

    /// Is the session that lists these statements known yet?
    pub(crate) fn listing_attached(&self) -> bool {
        self.listing.get().is_some()
    }

    /// Name the session whose `pg_prepared_statements` lists these statements.
    pub(crate) fn attach_listing(&self, session: Arc<crate::session::scoped::SessionScopedState>) {
        let _ = self.listing.set(session);
    }

    /// The listing of the session, when one is attached.
    fn listed(&self) -> Option<&crate::sql_prepared::SessionPrepared> {
        self.listing.get().map(|session| session.prepared())
    }

    /// Store a prepared statement with LRU eviction
    pub fn store_statement(&self, statement: PreparedStatement) -> Result<()> {
        use crate::error::LockResultExt;
        let mut statements = self
            .statements
            .write()
            .map_lock_err("Failed to acquire write lock on statements")?;
        let mut order = self
            .statement_order
            .write()
            .map_lock_err("Failed to acquire write lock on statement order")?;

        let is_new = !statements.contains_key(&statement.name);

        // If at capacity and this is a new statement, evict oldest
        if is_new && statements.len() >= self.max_statements {
            // Evict oldest non-unnamed statements first (keep unnamed)
            let mut evicted = false;
            for name in order.iter() {
                if !name.is_empty() && statements.contains_key(name) {
                    statements.remove(name);
                    if let Some(listed) = self.listed() {
                        listed.forget(name, false);
                    }
                    tracing::debug!("Evicted prepared statement '{}' due to capacity limit", name);
                    evicted = true;
                    break;
                }
            }
            // If no named statements to evict, evict unnamed as last resort
            if !evicted && statements.len() >= self.max_statements {
                if let Some(first) = order.first().cloned() {
                    statements.remove(&first);
                    tracing::debug!("Evicted prepared statement '{}' due to capacity limit", first);
                }
            }
            // Clean up order list
            order.retain(|n| statements.contains_key(n));
        }

        // Remove from order if replacing existing
        if !is_new {
            order.retain(|n| n != &statement.name);
        }

        // Add to order (most recent at end)
        order.push(statement.name.clone());
        // The unnamed statement is not listed, as in PostgreSQL.
        if let Some(listed) = self.listed().filter(|_| !statement.name.is_empty()) {
            let types: Vec<String> = statement
                .param_types
                .iter()
                .map(|oid| crate::sql_prepared::type_name_of_oid(*oid))
                .collect();
            listed.note(
                &statement.name,
                &statement.query,
                Some(format!("{{{}}}", types.join(","))),
                false,
            );
        }
        statements.insert(statement.name.clone(), statement);
        Ok(())
    }

    /// Get a prepared statement
    pub fn get_statement(&self, name: &str) -> Result<Option<PreparedStatement>> {
        use crate::error::LockResultExt;
        let statements = self
            .statements
            .read()
            .map_lock_err("Failed to acquire read lock on statements")?;
        Ok(statements.get(name).cloned())
    }

    /// Remove a prepared statement
    pub fn remove_statement(&self, name: &str) -> Result<bool> {
        use crate::error::LockResultExt;
        let mut statements = self
            .statements
            .write()
            .map_lock_err("Failed to acquire write lock on statements")?;
        let mut order = self
            .statement_order
            .write()
            .map_lock_err("Failed to acquire write lock on statement order")?;

        let removed = statements.remove(name).is_some();
        if removed {
            order.retain(|n| n != name);
            if let Some(listed) = self.listed() {
                listed.forget(name, false);
            }
        }
        Ok(removed)
    }

    /// Store a portal
    pub fn store_portal(&self, portal: Portal) -> Result<()> {
        use crate::error::LockResultExt;
        let mut portals = self
            .portals
            .write()
            .map_lock_err("Failed to acquire write lock on portals")?;

        // Check capacity
        if portals.len() >= self.max_portals && !portals.contains_key(&portal.name) {
            return Err(Error::resource_limit(format!(
                "Maximum number of portals ({}) reached",
                self.max_portals
            )));
        }

        portals.insert(portal.name.clone(), portal);
        Ok(())
    }

    /// Get a portal
    /// The query text of the statement the portal `name` is bound to, without
    /// copying the portal's parameters (the audit log asks for every Execute).
    pub fn portal_query(&self, name: &str) -> Option<String> {
        let statement_name = self.portals.read().ok()?.get(name)?.statement_name.clone();
        let query = self.statements.read().ok()?.get(&statement_name)?.query.clone();
        Some(query)
    }

    pub fn get_portal(&self, name: &str) -> Result<Option<Portal>> {
        use crate::error::LockResultExt;
        let portals = self
            .portals
            .read()
            .map_lock_err("Failed to acquire read lock on portals")?;
        Ok(portals.get(name).cloned())
    }

    /// Update portal state
    pub fn update_portal_state(&self, name: &str, state: PortalState) -> Result<()> {
        use crate::error::LockResultExt;
        let mut portals = self
            .portals
            .write()
            .map_lock_err("Failed to acquire write lock on portals")?;

        if let Some(portal) = portals.get_mut(name) {
            portal.state = state;
            Ok(())
        } else {
            Err(Error::query_execution(format!("Portal '{}' not found", name)))
        }
    }

    /// Populate (or refresh) a statement's cached plan (R5.W2).
    /// No-op if the statement has been evicted in the meantime.
    pub fn set_cached_plan(
        &self,
        name: &str,
        plan: Arc<LogicalPlan>,
        epoch: u64,
        layout: crate::storage::LayoutStamp,
    ) -> Result<()> {
        use crate::error::LockResultExt;
        let mut statements = self
            .statements
            .write()
            .map_lock_err("Failed to acquire write lock on statements")?;
        if let Some(stmt) = statements.get_mut(name) {
            stmt.cached_plan = Some(plan);
            stmt.cached_plan_epoch = epoch;
            stmt.cached_plan_layout = layout;
        }
        Ok(())
    }

    /// Change one stored statement's result schema and its freshness.
    pub fn set_result_schema(
        &self,
        name: &str,
        schema: Schema,
        stamp: (u64, u64),
        scope: Option<String>,
    ) -> Result<()> {
        use crate::error::LockResultExt;
        let mut statements = self
            .statements
            .write()
            .map_lock_err("Failed to acquire write lock on statements")?;
        if let Some(stmt) = statements.get_mut(name) {
            stmt.result_schema = Some(schema);
            stmt.result_shape.stamp = stamp;
            stmt.result_shape.scope = scope;
            stmt.result_shape.synthesised = false;
        }
        Ok(())
    }

    /// Record the row description a Describe of one portal just sent.
    pub fn set_portal_described(&self, name: &str, described: Option<Schema>) -> Result<()> {
        use crate::error::LockResultExt;
        let mut portals = self
            .portals
            .write()
            .map_lock_err("Failed to acquire write lock on portals")?;
        if let Some(portal) = portals.get_mut(name) {
            portal.shape.described = described;
        }
        Ok(())
    }

    /// Record the row description a Describe just sent for one stored statement.
    pub fn set_described(&self, name: &str, described: Option<Schema>) -> Result<()> {
        use crate::error::LockResultExt;
        let mut statements = self
            .statements
            .write()
            .map_lock_err("Failed to acquire write lock on statements")?;
        if let Some(stmt) = statements.get_mut(name) {
            stmt.result_shape.described = described;
        }
        Ok(())
    }

    /// Remove a portal
    pub fn remove_portal(&self, name: &str) -> Result<bool> {
        use crate::error::LockResultExt;
        let mut portals = self
            .portals
            .write()
            .map_lock_err("Failed to acquire write lock on portals")?;
        Ok(portals.remove(name).is_some())
    }

    /// v01.4: `DEALLOCATE ALL`. Drops every NAMED statement and keeps the
    /// unnamed statement and every portal, so a `DEALLOCATE ALL` sent through
    /// Parse/Bind/Execute on the unnamed statement completes its own portal.
    pub fn clear_named_statements(&self) -> Result<()> {
        use crate::error::LockResultExt;
        let mut statements = self
            .statements
            .write()
            .map_lock_err("Failed to acquire write lock on statements")?;
        let mut order = self
            .statement_order
            .write()
            .map_lock_err("Failed to acquire write lock on statement order")?;
        statements.retain(|name, _| name.is_empty());
        order.retain(|name| name.is_empty());
        if let Some(listed) = self.listed() {
            listed.forget_all(false);
        }
        Ok(())
    }

    /// Clear all statements and portals
    pub fn clear_all(&self) -> Result<()> {
        use crate::error::LockResultExt;
        let mut statements = self
            .statements
            .write()
            .map_lock_err("Failed to acquire write lock on statements")?;
        let mut portals = self
            .portals
            .write()
            .map_lock_err("Failed to acquire write lock on portals")?;
        let mut order = self
            .statement_order
            .write()
            .map_lock_err("Failed to acquire write lock on statement order")?;

        statements.clear();
        portals.clear();
        order.clear();
        if let Some(listed) = self.listed() {
            listed.forget_all(false);
        }
        Ok(())
    }

    /// Get statement count
    pub fn statement_count(&self) -> Result<usize> {
        use crate::error::LockResultExt;
        let statements = self
            .statements
            .read()
            .map_lock_err("Failed to acquire read lock on statements")?;
        Ok(statements.len())
    }

    /// Get portal count
    pub fn portal_count(&self) -> Result<usize> {
        use crate::error::LockResultExt;
        let portals = self
            .portals
            .read()
            .map_lock_err("Failed to acquire read lock on portals")?;
        Ok(portals.len())
    }

    /// True if any bound portal is currently in [`PortalState::Suspended`].
    pub fn has_suspended_portal(&self) -> bool {
        self.portals
            .read()
            .map(|portals| {
                portals
                    .values()
                    .any(|p| matches!(p.state, PortalState::Suspended { .. }))
            })
            .unwrap_or(false)
    }
}

impl Default for PreparedStatementManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Convert PostgreSQL wire format parameter to HeliosDB Value
pub fn decode_parameter(data: &[u8], format: i16, type_oid: i32) -> Result<Value> {
    // format: 0 = text, 1 = binary
    if format == 0 {
        // Text format
        decode_text_parameter(data, type_oid)
    } else {
        // Binary format
        decode_binary_parameter(data, type_oid)
    }
}

/// Decode text format parameter
fn decode_text_parameter(data: &[u8], type_oid: i32) -> Result<Value> {
    let text = std::str::from_utf8(data).map_err(|e| Error::protocol(format!("Invalid UTF-8 in parameter: {}", e)))?;
    if let Some(elem) = super::param_infer::element_oid_of(type_oid) {
        return super::array_params::decode_text(text, elem);
    }

    match type_oid {
        16 => {
            // Boolean
            let val = text == "t" || text == "true" || text == "1";
            Ok(Value::Boolean(val))
        }
        21 => {
            // Int2
            let val = text
                .parse::<i16>()
                .map_err(|e| Error::protocol(format!("Invalid Int2 parameter: {}", e)))?;
            Ok(Value::Int2(val))
        }
        23 => {
            // Int4
            let val = text
                .parse::<i32>()
                .map_err(|e| Error::protocol(format!("Invalid Int4 parameter: {}", e)))?;
            Ok(Value::Int4(val))
        }
        20 => {
            // Int8
            let val = text
                .parse::<i64>()
                .map_err(|e| Error::protocol(format!("Invalid Int8 parameter: {}", e)))?;
            Ok(Value::Int8(val))
        }
        700 => {
            // Float4
            let val = text
                .parse::<f32>()
                .map_err(|e| Error::protocol(format!("Invalid Float4 parameter: {}", e)))?;
            Ok(Value::Float4(val))
        }
        701 => {
            // Float8
            let val = text
                .parse::<f64>()
                .map_err(|e| Error::protocol(format!("Invalid Float8 parameter: {}", e)))?;
            Ok(Value::Float8(val))
        }
        25 | 1043 => {
            // Text, Varchar
            Ok(Value::String(text.to_string()))
        }
        26 => {
            // sprinter 6ac716be10ea: `oid`. Parse now describes a parameter
            // compared against a `pg_catalog` OID column as 26 (PostgreSQL's
            // own type for it) rather than the `int4` Nano stores it as —
            // tokio-postgres' TYPEINFO lookup binds `WHERE t.oid = $1` as an
            // `Oid`, and `ToSql for u32` accepts `Type::OID` and nothing else.
            // Decoded to `Int4` because that is what the catalogue views
            // declare the column as; the unsigned top half widens to `Int8`
            // rather than wrapping negative.
            let val = text
                .parse::<u32>()
                .map_err(|e| Error::protocol(format!("Invalid Oid parameter: {}", e)))?;
            Ok(oid_value(val))
        }
        114 | 3802 => {
            // Json, Jsonb
            let _json: serde_json::Value =
                serde_json::from_str(text).map_err(|e| Error::protocol(format!("Invalid JSON parameter: {}", e)))?;
            // Value::Json stores the JSON as a String for bincode compatibility
            Ok(Value::Json(text.to_string()))
        }
        3614 | 3615 => {
            // HDB-002: tsvector / tsquery. The text spelling — plain text or
            // PostgreSQL's quoted-lexeme form — is carried through as a
            // `Value::String`; `Evaluator::cast_value` is what turns it into
            // the canonical token array, because it is the only place that
            // knows the target column's declared type. (The `_` default below
            // would do the same thing; the arm is explicit so the binary
            // sibling in `decode_binary_parameter` has an obvious counterpart.)
            Ok(Value::String(text.to_string()))
        }
        17 => {
            // Bytea. PostgreSQL's text format is hex (`\x..`) or the legacy
            // escape form. A text-format bytea Bind param must be decoded to raw
            // bytes, not stored as the literal `\x..` string (which would then
            // round-trip back the ASCII text, corrupting the value). Mirrors
            // Evaluator::cast_value's DataType::Bytea arm. Embedded NULs are
            // preserved (the data already arrived length-prefixed, and hex
            // decode is NUL-agnostic).
            let trimmed = text.trim();
            if let Some(hex_str) = trimmed.strip_prefix("\\x").or_else(|| trimmed.strip_prefix("0x")) {
                hex::decode(hex_str)
                    .map(Value::Bytes)
                    .map_err(|e| Error::protocol(format!("Invalid bytea hex parameter: {}", e)))
            } else {
                Ok(Value::Bytes(text.as_bytes().to_vec()))
            }
        }
        _ => {
            // Unknown type - treat as text
            Ok(Value::String(text.to_string()))
        }
    }
}

/// One PostgreSQL `oid` value as the `Value` the catalogue views compare
/// against. They declare their OID columns `Int4` (`crate::DataType` has no
/// `oid` variant), so an OID that fits stays `Int4`; the unsigned top half
/// widens to `Int8` instead of wrapping to a negative `Int4` that would match
/// nothing. sprinter 6ac716be10ea.
fn oid_value(oid: u32) -> Value {
    match i32::try_from(oid) {
        Ok(narrow) => Value::Int4(narrow),
        Err(_) => Value::Int8(i64::from(oid)),
    }
}

/// Decode binary format parameter
// SAFETY: All array accesses below are guarded by length checks immediately before use.
#[allow(clippy::indexing_slicing)]
fn decode_binary_parameter(data: &[u8], type_oid: i32) -> Result<Value> {
    if let Some(elem) = super::param_infer::element_oid_of(type_oid) {
        return super::array_params::decode_binary(data, elem);
    }
    if let Some(decoded) = super::wire_types::decode_binary_param(data, type_oid) {
        return decoded;
    }
    match type_oid {
        16 => {
            // Boolean (1 byte)
            if data.is_empty() {
                return Err(Error::protocol("Empty boolean parameter"));
            }
            Ok(Value::Boolean(data[0] != 0))
        }
        21 => {
            // Int2 (2 bytes, big-endian)
            if data.len() < 2 {
                return Err(Error::protocol("Invalid Int2 parameter length"));
            }
            let val = i16::from_be_bytes([data[0], data[1]]);
            Ok(Value::Int2(val))
        }
        23 => {
            // Int4 (4 bytes, big-endian)
            if data.len() < 4 {
                return Err(Error::protocol("Invalid Int4 parameter length"));
            }
            let val = i32::from_be_bytes([data[0], data[1], data[2], data[3]]);
            Ok(Value::Int4(val))
        }
        20 => {
            // Int8 (8 bytes, big-endian)
            if data.len() < 8 {
                return Err(Error::protocol("Invalid Int8 parameter length"));
            }
            let bytes: [u8; 8] = data[0..8]
                .try_into()
                .map_err(|_| Error::protocol("Invalid Int8 parameter"))?;
            let val = i64::from_be_bytes(bytes);
            Ok(Value::Int8(val))
        }
        700 => {
            // Float4 (4 bytes, big-endian)
            if data.len() < 4 {
                return Err(Error::protocol("Invalid Float4 parameter length"));
            }
            let bytes: [u8; 4] = data[0..4]
                .try_into()
                .map_err(|_| Error::protocol("Invalid Float4 parameter"))?;
            let val = f32::from_be_bytes(bytes);
            Ok(Value::Float4(val))
        }
        701 => {
            // Float8 (8 bytes, big-endian)
            if data.len() < 8 {
                return Err(Error::protocol("Invalid Float8 parameter length"));
            }
            let bytes: [u8; 8] = data[0..8]
                .try_into()
                .map_err(|_| Error::protocol("Invalid Float8 parameter"))?;
            let val = f64::from_be_bytes(bytes);
            Ok(Value::Float8(val))
        }
        1114 | 1184 => {
            // Timestamp/Timestamptz (8-byte signed microseconds since 2000-01-01)
            if data.len() != 8 {
                return Err(Error::protocol("Invalid Timestamp parameter length"));
            }
            let bytes: [u8; 8] = data
                .try_into()
                .map_err(|_| Error::protocol("Invalid Timestamp parameter"))?;
            const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;
            let unix_micros = i64::from_be_bytes(bytes)
                .checked_add(PG_EPOCH_OFFSET_MICROS)
                .ok_or_else(|| Error::protocol("Timestamp parameter out of range"))?;
            let timestamp = chrono::DateTime::from_timestamp_micros(unix_micros)
                .ok_or_else(|| Error::protocol("Timestamp parameter out of range"))?;
            Ok(Value::Timestamp(timestamp))
        }
        1082 => {
            // GitHub #54: DATE — int32 days since 2000-01-01 (`date_send`).
            // psycopg 3 binds a `datetime.date` this way; the `_` arm below
            // used to hand the engine `Bytes` ("Cannot cast Bytes([0, 0, 35,
            // 80]) to DATE").
            let bytes: [u8; 4] = data
                .try_into()
                .map_err(|_| Error::protocol("Invalid Date parameter length"))?;
            let days = i32::from_be_bytes(bytes);
            if days == i32::MAX || days == i32::MIN {
                return Err(Error::protocol("Date parameter 'infinity' is not supported"));
            }
            let epoch = chrono::NaiveDate::from_ymd_opt(2000, 1, 1)
                .ok_or_else(|| Error::protocol("Date parameter out of range"))?;
            let date = epoch
                .checked_add_signed(chrono::Duration::days(i64::from(days)))
                .ok_or_else(|| Error::protocol("Date parameter out of range"))?;
            Ok(Value::Date(date))
        }
        1083 => {
            // GitHub #54: TIME — int64 microseconds since midnight (`time_send`).
            let bytes: [u8; 8] = data
                .try_into()
                .map_err(|_| Error::protocol("Invalid Time parameter length"))?;
            let micros = i64::from_be_bytes(bytes);
            if !(0..=86_400_000_000).contains(&micros) {
                return Err(Error::protocol("Time parameter out of range"));
            }
            let secs = u32::try_from(micros / 1_000_000).map_err(|_| Error::protocol("Time parameter out of range"))?;
            let nanos = u32::try_from((micros % 1_000_000) * 1_000)
                .map_err(|_| Error::protocol("Time parameter out of range"))?;
            // 24:00:00 is a legal PostgreSQL time; chrono has no such value, so
            // it is the last representable instant of the day.
            let time = if micros == 86_400_000_000 {
                chrono::NaiveTime::from_hms_micro_opt(23, 59, 59, 999_999)
            } else {
                chrono::NaiveTime::from_num_seconds_from_midnight_opt(secs, nanos)
            }
            .ok_or_else(|| Error::protocol("Time parameter out of range"))?;
            Ok(Value::Time(time))
        }
        1700 => {
            // GitHub #54: NUMERIC in `numeric_send` form, decoded to the exact
            // decimal text the text-format twin would have carried.
            decode_numeric_binary(data)
                .map(Value::Numeric)
                .ok_or_else(|| Error::protocol("Invalid Numeric parameter"))
        }
        2950 => {
            // UUID (16 RFC 4122 bytes)
            if data.len() != 16 {
                return Err(Error::protocol("Invalid UUID parameter length"));
            }
            let bytes: [u8; 16] = data.try_into().map_err(|_| Error::protocol("Invalid UUID parameter"))?;
            Ok(Value::Uuid(uuid::Uuid::from_bytes(bytes)))
        }
        17 => {
            // Bytea (raw binary bytes)
            Ok(Value::Bytes(data.to_vec()))
        }
        25 | 1043 => {
            // Text, Varchar (variable length, UTF-8)
            let text = std::str::from_utf8(data)
                .map_err(|e| Error::protocol(format!("Invalid UTF-8 in text parameter: {}", e)))?;
            Ok(Value::String(text.to_string()))
        }
        26 => {
            // sprinter 6ac716be10ea: `oid` — 4 bytes big-endian, UNSIGNED
            // (`postgres_protocol::types::oid_from_sql`). This is the arm
            // tokio-postgres' own TYPEINFO lookup lands in: it binds binary by
            // default, so without it `WHERE t.oid = $1` decoded to
            // `Value::Bytes` and matched nothing. See the text twin above.
            if data.len() < 4 {
                return Err(Error::protocol("Invalid Oid parameter length"));
            }
            let bytes: [u8; 4] = data
                .get(0..4)
                .and_then(|b| <[u8; 4]>::try_from(b).ok())
                .ok_or_else(|| Error::protocol("Invalid Oid parameter"))?;
            Ok(oid_value(u32::from_be_bytes(bytes)))
        }
        705 => {
            // sprinter 6ac716be10ea: `unknown` — the type Parse now reports for
            // a parameter no context determines (a bare `SELECT $1`, a function
            // argument). A client binding against `unknown` is sending the
            // value's TEXT form: `ToSql for str` is what accepts
            // `Type::UNKNOWN`, and it writes plain UTF-8 under format 1. Read
            // it as text so the engine coerces it exactly as the text-format
            // twin does, and fall back to raw bytes if it is not UTF-8.
            //
            // Deliberately NOT merged with OID 0. A 0 the CLIENT declared is
            // node-pg's `useBinary` Buffer path (`wire_tests::gh25_*`), whose
            // payload is genuinely raw bytes; 705 is a type NANO chose to
            // advertise, so the provenance — and the right reading — differs.
            match std::str::from_utf8(data) {
                Ok(text) => Ok(Value::String(text.to_string())),
                Err(_) => Ok(Value::Bytes(data.to_vec())),
            }
        }
        3614 | 3615 => {
            // HDB-002: tsvector / tsquery in BINARY format.
            //
            // PostgreSQL's binary `tsvector` layout (an int32 lexeme count
            // followed by NUL-terminated lexemes with position arrays) is NOT
            // implemented here — Nano stores a token array and carries no
            // positions, so there is nothing to decode it into that the text
            // form does not already give. The payload is read as UTF-8 and
            // handed on as a `Value::String`, exactly like the text arm, so
            // `Evaluator::cast_value` applies the one input rule.
            //
            // Without this arm the `_` default below produced `Value::Bytes`,
            // and the coercion then answered `Cannot cast Bytes([..]) to
            // TSVECTOR` — reachable from any client that binds by type
            // (`prepare_typed(sql, &[Type::TS_VECTOR])`; tokio-postgres binds
            // binary by default).
            let text = std::str::from_utf8(data)
                .map_err(|e| Error::protocol(format!("Invalid UTF-8 in tsvector parameter: {}", e)))?;
            Ok(Value::String(text.to_string()))
        }
        _ => {
            // Unknown type - store as bytes
            Ok(Value::Bytes(data.to_vec()))
        }
    }
}

/// GitHub #54: PostgreSQL's `numeric_send` form (`ndigits`, `weight`, `sign`,
/// `dscale`, then `ndigits` base-10000 groups) as decimal text, or `None` when
/// the payload is malformed. NaN and the infinities come back as PostgreSQL
/// spells them.
fn decode_numeric_binary(data: &[u8]) -> Option<String> {
    let word = |i: usize| -> Option<u16> {
        let b = data.get(i * 2..i * 2 + 2)?;
        Some(u16::from_be_bytes([*b.first()?, *b.get(1)?]))
    };
    let ndigits = usize::try_from(i16::from_be_bytes(word(0)?.to_be_bytes())).ok()?;
    let weight = i64::from(i16::from_be_bytes(word(1)?.to_be_bytes()));
    let sign = word(2)?;
    let dscale = usize::try_from(i16::from_be_bytes(word(3)?.to_be_bytes())).ok()?;
    if data.len() != 8 + 2 * ndigits {
        return None;
    }
    match sign {
        0xC000 => return Some("NaN".to_string()),
        0xD000 => return Some("Infinity".to_string()),
        0xF000 => return Some("-Infinity".to_string()),
        0x0000 | 0x4000 => {}
        _ => return None,
    }
    let mut digits = Vec::with_capacity(ndigits);
    for i in 0..ndigits {
        let d = word(4 + i)?;
        if d >= 10_000 {
            return None;
        }
        digits.push(d);
    }
    // Group at decimal position p (10000^p) is digits[weight - p].
    let group = |p: i64| -> u16 {
        usize::try_from(weight - p)
            .ok()
            .and_then(|i| digits.get(i).copied())
            .unwrap_or(0)
    };
    let mut out = String::new();
    if sign == 0x4000 {
        out.push('-');
    }
    if weight < 0 {
        out.push('0');
    } else {
        out.push_str(&group(weight).to_string());
        let mut p = weight - 1;
        while p >= 0 {
            out.push_str(&format!("{:04}", group(p)));
            p -= 1;
        }
    }
    if dscale > 0 {
        let mut frac = String::with_capacity(dscale + 4);
        let mut p = -1i64;
        while frac.len() < dscale {
            frac.push_str(&format!("{:04}", group(p)));
            p -= 1;
        }
        frac.truncate(dscale);
        out.push('.');
        out.push_str(&frac);
    }
    if out == "-0" || (out.starts_with("-0") && out.trim_start_matches(['-', '0', '.']).is_empty()) {
        out.remove(0);
    }
    Some(out)
}

/// Substitute parameters in SQL query.
///
/// Values are rendered by the SHARED `crate::sql::interpolate::value_to_sql_literal` —
/// the same renderer the routine-body interpolator uses. This module used to carry its
/// own copy, whose catch-all arm re-quoted `Display for Value` (which already emits its
/// own quotes for Date / Time / Uuid / String / Json / Timestamp), so DATE, TIME and UUID
/// parameters came out triple-quoted (`'''2026-08-16'''`) and could not be cast. See the
/// renderer's doc comment for the per-variant table.
///
/// Consumer note: on the live extended-protocol path this text is handed ONLY to the
/// regex-driven catalog dispatcher (`handler_extended.rs:302`); real execution threads
/// the `Value`s through `query_params` / `execute_params`. The renderer's contract
/// ("valid SQL that re-parses to an equal `Value`") is therefore strictly stronger than
/// what this caller needs, which is why one renderer can serve both.
pub fn substitute_parameters(sql: &str, params: &[Value]) -> Result<String> {
    if params.is_empty() {
        return Ok(sql.to_string());
    }

    // Build result by scanning for $N placeholders character by character.
    // This correctly handles $10+ (multi-digit) and $N::type cast syntax.
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut result = String::with_capacity(sql.len() + params.len() * 8);
    let mut i = 0;

    while i < len {
        if bytes[i] == b'$' && i + 1 < len && bytes[i + 1].is_ascii_digit() {
            // Parse the full parameter number (handles $1 through $999+)
            let start = i + 1;
            let mut end = start;
            while end < len && bytes[end].is_ascii_digit() {
                end += 1;
            }
            #[allow(clippy::indexing_slicing)]
            let param_num: usize = sql[start..end].parse().unwrap_or(0);
            if param_num >= 1 && param_num <= params.len() {
                #[allow(clippy::indexing_slicing)]
                result.push_str(&value_to_sql_literal(&params[param_num - 1]));
            } else {
                // Unknown parameter — keep as-is
                #[allow(clippy::indexing_slicing)]
                result.push_str(&sql[i..end]);
            }
            i = end;
        } else {
            // Safe: we advance by the full char length to handle UTF-8
            #[allow(clippy::indexing_slicing)]
            let ch = sql[i..].chars().next().unwrap_or(' ');
            result.push(ch);
            i += ch.len_utf8();
        }
    }

    Ok(result)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn decode_text_bytea_param_preserves_embedded_nul() {
        // OID 17 = bytea. A text-format bytea Bind param in hex form (`\x..`)
        // must decode to raw bytes with embedded NULs preserved. Regression:
        // previously bytea fell through to `Value::String`, so the literal
        // `\x..` text round-tripped back as ASCII, corrupting BLOB/RAW values.
        let v = decode_parameter(b"\\x00010203", 0, 17).unwrap();
        assert_eq!(v, Value::Bytes(vec![0x00, 0x01, 0x02, 0x03]));
        let v2 = decode_parameter(b"\\xDEADBE00EF", 0, 17).unwrap();
        assert_eq!(v2, Value::Bytes(vec![0xDE, 0xAD, 0xBE, 0x00, 0xEF]));
        // Binary-format (1) bytea already passed through raw — also NUL-safe.
        let v3 = decode_parameter(&[0xDE, 0xAD, 0xBE, 0x00, 0xEF], 1, 17).unwrap();
        assert_eq!(v3, Value::Bytes(vec![0xDE, 0xAD, 0xBE, 0x00, 0xEF]));
    }

    #[test]
    fn test_statement_manager() {
        let manager = PreparedStatementManager::new();

        let stmt = PreparedStatement {
            name: "test_stmt".to_string(),
            query: "SELECT * FROM users WHERE id = $1".to_string(),
            param_types: vec![23], // INT4
            result_schema: None,
            cached_plan: None,
            cached_plan_epoch: 0,
            cached_plan_layout: crate::storage::LayoutStamp::empty(),
            is_catalog: None,
            result_shape: Default::default(),
        };

        manager.store_statement(stmt.clone()).unwrap();
        assert_eq!(manager.statement_count().unwrap(), 1);

        let retrieved = manager.get_statement("test_stmt").unwrap();
        assert!(retrieved.is_some());
        assert_eq!(retrieved.as_ref().unwrap().query, stmt.query);

        manager.remove_statement("test_stmt").unwrap();
        assert_eq!(manager.statement_count().unwrap(), 0);
    }

    #[test]
    fn test_portal_manager() {
        let manager = PreparedStatementManager::new();

        let portal = Portal {
            name: "test_portal".to_string(),
            statement_name: "test_stmt".to_string(),
            params: vec![Some(b"123".to_vec())],
            param_formats: vec![0],
            result_formats: vec![0],
            state: PortalState::Ready,
            shape: Default::default(),
        };

        manager.store_portal(portal.clone()).unwrap();
        assert_eq!(manager.portal_count().unwrap(), 1);

        let retrieved = manager.get_portal("test_portal").unwrap();
        assert!(retrieved.is_some());
        assert_eq!(retrieved.as_ref().unwrap().statement_name, portal.statement_name);
    }

    #[test]
    fn test_decode_text_parameter() {
        // Int4
        let val = decode_text_parameter(b"123", 23).unwrap();
        assert_eq!(val, Value::Int4(123));

        // Text
        let val = decode_text_parameter(b"hello", 25).unwrap();
        assert_eq!(val, Value::String("hello".to_string()));

        // Boolean
        let val = decode_text_parameter(b"t", 16).unwrap();
        assert_eq!(val, Value::Boolean(true));
    }

    #[test]
    fn test_decode_binary_parameter() {
        // Int4
        let data = 123i32.to_be_bytes();
        let val = decode_binary_parameter(&data, 23).unwrap();
        assert_eq!(val, Value::Int4(123));

        // Boolean
        let val = decode_binary_parameter(&[1], 16).unwrap();
        assert_eq!(val, Value::Boolean(true));
    }

    #[test]
    fn test_substitute_parameters() {
        let sql = "SELECT * FROM users WHERE id = $1 AND name = $2";
        let params = vec![Value::Int4(123), Value::String("Alice".to_string())];

        let result = substitute_parameters(sql, &params).unwrap();
        assert_eq!(result, "SELECT * FROM users WHERE id = 123 AND name = 'Alice'");
    }

    #[test]
    fn test_substitute_parameters_10_plus() {
        // Regression: $10 was incorrectly parsed as $1 + "0"
        let sql = "INSERT INTO t VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)";
        let params: Vec<Value> = (1..=11).map(|i| Value::Int4(i)).collect();
        let result = substitute_parameters(sql, &params).unwrap();
        assert_eq!(result, "INSERT INTO t VALUES (1,2,3,4,5,6,7,8,9,10,11)");
    }

    #[test]
    fn test_substitute_parameters_with_cast() {
        // $1::text should replace $1 and preserve ::text
        let sql = "SELECT $1::text, $2::int";
        let params = vec![Value::String("hello".to_string()), Value::Int4(42)];
        let result = substitute_parameters(sql, &params).unwrap();
        assert_eq!(result, "SELECT 'hello'::text, 42::int");
    }

    #[test]
    fn test_capacity_limits() {
        let manager = PreparedStatementManager::with_capacity(2, 2);

        // Add statements up to limit
        for i in 0..2 {
            let stmt = PreparedStatement {
                name: format!("stmt{}", i),
                query: "SELECT 1".to_string(),
                param_types: vec![],
                result_schema: None,
                cached_plan: None,
                cached_plan_epoch: 0,
                cached_plan_layout: crate::storage::LayoutStamp::empty(),
                is_catalog: None,
                result_shape: Default::default(),
            };
            manager.store_statement(stmt).unwrap();
        }

        // Adding one more should succeed via LRU eviction
        let stmt = PreparedStatement {
            name: "stmt3".to_string(),
            query: "SELECT 1".to_string(),
            param_types: vec![],
            result_schema: None,
            cached_plan: None,
            cached_plan_epoch: 0,
            cached_plan_layout: crate::storage::LayoutStamp::empty(),
            is_catalog: None,
            result_shape: Default::default(),
        };
        let result = manager.store_statement(stmt);
        assert!(result.is_ok(), "LRU eviction should allow new statement");

        // Verify stmt0 was evicted (oldest) and stmt1/stmt3 remain
        assert!(
            manager.get_statement("stmt0").unwrap().is_none(),
            "stmt0 should have been evicted"
        );
        assert!(
            manager.get_statement("stmt1").unwrap().is_some(),
            "stmt1 should still exist"
        );
        assert!(manager.get_statement("stmt3").unwrap().is_some(), "stmt3 should exist");
    }
}
