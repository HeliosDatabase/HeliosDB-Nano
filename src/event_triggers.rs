#![forbid(unsafe_code)]
//! PostgreSQL-compatible `EVENT TRIGGER` catalog persistence, DDL parsing, and zero-cost dispatch.
//!
//! Supported forms:
//! - `CREATE EVENT TRIGGER name ON { ddl_command_start | ddl_command_end | sql_drop } [WHEN TAG IN (...)] EXECUTE FUNCTION fn()`
//! - `DROP EVENT TRIGGER [IF EXISTS] name [CASCADE | RESTRICT]`
//! - `ALTER EVENT TRIGGER name { ENABLE [REPLICA | ALWAYS] | DISABLE | RENAME TO new_name | OWNER TO role }`

use crate::sql::sql_scan::{self, Tok, TokKind};
use crate::storage::{self, StorageEngine};
use crate::{Error, Result};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

const EVENT_TRIGGER_META_PREFIX: &str = "meta:event_trigger:";

/// Global count of active (enabled) event triggers across all engines.
/// Fast-path queries and DDLs perform a single relaxed/acquire load and skip
/// all locking when `0`.
static EVENT_TRIGGER_COUNT: AtomicUsize = AtomicUsize::new(0);

static REGISTRIES: OnceLock<RwLock<HashMap<u64, Vec<EventTriggerDef>>>> = OnceLock::new();

fn registries() -> &'static RwLock<HashMap<u64, Vec<EventTriggerDef>>> {
    REGISTRIES.get_or_init(|| RwLock::new(HashMap::new()))
}

thread_local! {
    static EVENT_TRIGGER_ENV: RefCell<Option<(String, String)>> = const { RefCell::new(None) };
    static EVENT_TRIGGER_ACTIVE: Cell<bool> = const { Cell::new(false) };
}

/// Persisted definition of a database event trigger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventTriggerDef {
    pub name: String,
    /// `ddl_command_start`, `ddl_command_end`, or `sql_drop`.
    pub event: String,
    /// Normalized uppercase command tags (empty matches all DDL tags for the event).
    pub tags: Vec<String>,
    /// Function name invoked by `EXECUTE FUNCTION`/`EXECUTE PROCEDURE`.
    pub function_name: String,
    pub enabled: bool,
    pub owner: String,
}

#[derive(Debug, Clone)]
pub(crate) enum EventTriggerDdl {
    Create {
        name: String,
        event: String,
        tags: Vec<String>,
        function_name: String,
    },
    Drop {
        name: String,
        if_exists: bool,
    },
    AlterEnable {
        name: String,
        enabled: bool,
    },
    AlterRename {
        name: String,
        new_name: String,
    },
    AlterOwner {
        name: String,
        owner: String,
    },
}

/// RAII scope exposing `(TG_EVENT, TG_TAG)` while an event trigger executes.
pub(crate) struct EventTriggerExecGuard {
    prev_env: Option<(String, String)>,
    prev_active: bool,
}

impl Drop for EventTriggerExecGuard {
    fn drop(&mut self) {
        EVENT_TRIGGER_ENV.with(|env| *env.borrow_mut() = self.prev_env.take());
        EVENT_TRIGGER_ACTIVE.with(|a| a.set(self.prev_active));
    }
}

pub(crate) fn enter_event_trigger_scope(event: &str, tag: &str) -> EventTriggerExecGuard {
    let prev_env = EVENT_TRIGGER_ENV.with(|env| env.borrow_mut().replace((event.to_string(), tag.to_string())));
    let prev_active = EVENT_TRIGGER_ACTIVE.with(|a| a.replace(true));
    EventTriggerExecGuard { prev_env, prev_active }
}

/// Return active `(TG_EVENT, TG_TAG)` when executing inside an event trigger.
#[inline]
pub(crate) fn current_event_context() -> Option<(String, String)> {
    if !EVENT_TRIGGER_ACTIVE.with(Cell::get) {
        return None;
    }
    EVENT_TRIGGER_ENV.with(|env| env.borrow().clone())
}

#[inline]
pub(crate) fn has_active_event_triggers() -> bool {
    EVENT_TRIGGER_COUNT.load(Ordering::Acquire) != 0 && !EVENT_TRIGGER_ACTIVE.with(Cell::get)
}

fn recompute_global_enabled_count(map: &HashMap<u64, Vec<EventTriggerDef>>) {
    let total = map.values().flat_map(|v| v.iter()).filter(|t| t.enabled).count();
    EVENT_TRIGGER_COUNT.store(total, Ordering::Release);
}

fn meta_key(name: &str) -> Vec<u8> {
    format!("{EVENT_TRIGGER_META_PREFIX}{name}").into_bytes()
}

/// Load persisted event triggers from storage at database open.
pub(crate) fn hydrate_for_engine(storage: &StorageEngine) -> Result<()> {
    let mut defs = Vec::new();
    for (_name, blob) in storage.meta_blobs_with_prefix(EVENT_TRIGGER_META_PREFIX)? {
        if let Ok(def) = serde_json::from_slice::<EventTriggerDef>(&blob) {
            defs.push(def);
        }
    }
    defs.sort_by(|a, b| a.name.cmp(&b.name));
    let mut guard = registries().write();
    guard.insert(storage.instance_id(), defs);
    recompute_global_enabled_count(&guard);
    Ok(())
}

/// Drop in-memory event trigger state for a closed engine instance.
pub(crate) fn unregister_engine(engine_id: u64) {
    if EVENT_TRIGGER_COUNT.load(Ordering::Acquire) == 0 && registries().read().is_empty() {
        return;
    }
    let mut guard = registries().write();
    if guard.remove(&engine_id).is_some() {
        recompute_global_enabled_count(&guard);
    }
}

/// List matching enabled event triggers for an engine, event, and DDL command tag.
pub(crate) fn matching_triggers(engine_id: u64, event: &str, tag: &str) -> Vec<EventTriggerDef> {
    if EVENT_TRIGGER_COUNT.load(Ordering::Acquire) == 0 {
        return Vec::new();
    }
    let guard = registries().read();
    let Some(list) = guard.get(&engine_id) else {
        return Vec::new();
    };
    list.iter()
        .filter(|def| {
            def.enabled
                && def.event.eq_ignore_ascii_case(event)
                && (def.tags.is_empty() || def.tags.iter().any(|t| t.eq_ignore_ascii_case(tag)))
        })
        .cloned()
        .collect()
}

/// List all registered event triggers for catalog views / inspection.
pub(crate) fn list_for_engine(engine_id: u64) -> Vec<EventTriggerDef> {
    let guard = registries().read();
    guard.get(&engine_id).cloned().unwrap_or_default()
}

/// Register a newly created event trigger cleanly and durably.
pub(crate) fn create_event_trigger(storage: &StorageEngine, def: EventTriggerDef) -> Result<()> {
    let engine_id = storage.instance_id();
    let encoded = serde_json::to_vec(&def).map_err(|e| Error::internal(format!("serialize event trigger: {e}")))?;
    {
        let guard = registries().read();
        if guard
            .get(&engine_id)
            .is_some_and(|entry| entry.iter().any(|existing| existing.name == def.name))
        {
            return Err(Error::sql_state(
                "42710",
                format!("event trigger \"{}\" already exists", def.name),
            ));
        }
    }
    let mut ddl = storage::DdlBatch::new(storage);
    ddl.put(meta_key(&def.name), &encoded)?;
    {
        let mut guard = registries().write();
        let entry = guard.entry(engine_id).or_default();
        if entry.iter().any(|existing| existing.name == def.name) {
            return Err(Error::sql_state(
                "42710",
                format!("event trigger \"{}\" already exists", def.name),
            ));
        }
        entry.push(def.clone());
        entry.sort_by(|a, b| a.name.cmp(&b.name));
        recompute_global_enabled_count(&guard);
    }
    let drop_name = def.name.clone();
    ddl.on_abort_engine(move |st| {
        let mut guard = registries().write();
        if let Some(entry) = guard.get_mut(&st.instance_id()) {
            entry.retain(|t| t.name != drop_name);
        }
        recompute_global_enabled_count(&guard);
    });
    ddl.commit()?.wait_replicated();
    Ok(())
}

/// Drop an event trigger cleanly and durably.
pub(crate) fn drop_event_trigger(storage: &StorageEngine, name: &str, if_exists: bool) -> Result<()> {
    let engine_id = storage.instance_id();
    let existing = {
        let guard = registries().read();
        guard
            .get(&engine_id)
            .and_then(|list| list.iter().find(|t| t.name == name))
            .cloned()
    };
    let Some(prev) = existing else {
        if if_exists {
            return Ok(());
        }
        return Err(Error::sql_state(
            "42704",
            format!("event trigger \"{name}\" does not exist"),
        ));
    };
    let mut ddl = storage::DdlBatch::new(storage);
    ddl.delete(meta_key(name));
    {
        let mut guard = registries().write();
        if let Some(entry) = guard.get_mut(&engine_id) {
            entry.retain(|t| t.name != name);
        }
        recompute_global_enabled_count(&guard);
    }
    ddl.on_abort_engine(move |st| {
        let mut guard = registries().write();
        let entry = guard.entry(st.instance_id()).or_default();
        if !entry.iter().any(|t| t.name == prev.name) {
            entry.push(prev);
            entry.sort_by(|a, b| a.name.cmp(&b.name));
        }
        recompute_global_enabled_count(&guard);
    });
    ddl.commit()?.wait_replicated();
    Ok(())
}

/// Modify an existing event trigger (`ENABLE`/`DISABLE`/`RENAME`/`OWNER`).
pub(crate) fn alter_event_trigger(storage: &StorageEngine, cmd: &EventTriggerDdl) -> Result<()> {
    let engine_id = storage.instance_id();
    let (target_name, updated, old_key_to_delete) = match cmd {
        EventTriggerDdl::AlterEnable { name, enabled } => {
            let mut guard = registries().write();
            let list = guard.entry(engine_id).or_default();
            let Some(def) = list.iter_mut().find(|t| t.name == *name) else {
                return Err(Error::sql_state(
                    "42704",
                    format!("event trigger \"{name}\" does not exist"),
                ));
            };
            let prev = def.clone();
            def.enabled = *enabled;
            let next = def.clone();
            recompute_global_enabled_count(&guard);
            (prev, next, None)
        }
        EventTriggerDdl::AlterOwner { name, owner } => {
            let mut guard = registries().write();
            let list = guard.entry(engine_id).or_default();
            let Some(def) = list.iter_mut().find(|t| t.name == *name) else {
                return Err(Error::sql_state(
                    "42704",
                    format!("event trigger \"{name}\" does not exist"),
                ));
            };
            let prev = def.clone();
            def.owner = owner.clone();
            let next = def.clone();
            (prev, next, None)
        }
        EventTriggerDdl::AlterRename { name, new_name } => {
            let mut guard = registries().write();
            let list = guard.entry(engine_id).or_default();
            if list.iter().any(|t| t.name == *new_name) {
                return Err(Error::sql_state(
                    "42710",
                    format!("event trigger \"{new_name}\" already exists"),
                ));
            }
            let Some(def) = list.iter_mut().find(|t| t.name == *name) else {
                return Err(Error::sql_state(
                    "42704",
                    format!("event trigger \"{name}\" does not exist"),
                ));
            };
            let prev = def.clone();
            let old_name = def.name.clone();
            def.name = new_name.clone();
            let next = def.clone();
            list.sort_by(|a, b| a.name.cmp(&b.name));
            (prev, next, Some(old_name))
        }
        _ => return Ok(()),
    };
    let encoded = serde_json::to_vec(&updated).map_err(|e| Error::internal(format!("serialize event trigger: {e}")))?;
    let mut ddl = storage::DdlBatch::new(storage);
    if let Some(old_name) = old_key_to_delete {
        ddl.delete(meta_key(&old_name));
    }
    ddl.put(meta_key(&updated.name), &encoded)?;
    ddl.on_abort_engine(move |st| {
        let mut guard = registries().write();
        if let Some(list) = guard.get_mut(&st.instance_id()) {
            list.retain(|t| t.name != updated.name && t.name != target_name.name);
            list.push(target_name);
            list.sort_by(|a, b| a.name.cmp(&b.name));
        }
        recompute_global_enabled_count(&guard);
    });
    ddl.commit()?.wait_replicated();
    Ok(())
}

fn syntax(msg: impl Into<String>) -> Error {
    Error::sql_state("42601", msg)
}

fn is_ident(tok: &Tok, sql: &str) -> bool {
    matches!(tok.kind, TokKind::Word | TokKind::Quoted) && !tok.text(sql).starts_with('\'')
}

fn strip_single_quotes(raw: &str) -> String {
    if let Some(inner) = raw.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
        inner.replace("''", "'")
    } else {
        raw.to_string()
    }
}

/// Fast-path recognizer & parser for `CREATE|DROP|ALTER EVENT TRIGGER`.
pub(crate) fn try_parse_event_trigger_ddl(sql: &str) -> Result<Option<EventTriggerDdl>> {
    let body = sql_scan::statement_text(sql);
    let head_upper = body.get(..body.len().min(64)).unwrap_or(body).to_ascii_uppercase();
    if !head_upper.contains("EVENT") || !head_upper.contains("TRIGGER") {
        return Ok(None);
    }
    let toks = sql_scan::tokens(body);
    let Some(first) = toks.first() else {
        return Ok(None);
    };

    if first.is_word(body, "CREATE")
        && toks.get(1).is_some_and(|t| t.is_word(body, "EVENT"))
        && toks.get(2).is_some_and(|t| t.is_word(body, "TRIGGER"))
    {
        let name = toks
            .get(3)
            .filter(|t| is_ident(t, body))
            .map(|t| sql_scan::ident_value(t, body))
            .ok_or_else(|| syntax("CREATE EVENT TRIGGER: expected trigger name"))?;
        if !toks.get(4).is_some_and(|t| t.is_word(body, "ON")) {
            return Err(syntax("CREATE EVENT TRIGGER: expected ON <event>"));
        }
        let raw_event = toks
            .get(5)
            .filter(|t| is_ident(t, body))
            .map(|t| sql_scan::ident_value(t, body))
            .ok_or_else(|| syntax("CREATE EVENT TRIGGER: expected event name"))?;
        let event = raw_event.to_ascii_lowercase();
        if !matches!(
            event.as_str(),
            "ddl_command_start" | "ddl_command_end" | "sql_drop" | "table_rewrite"
        ) {
            return Err(syntax(format!(
                "unrecognized event name \"{raw_event}\" (expected ddl_command_start, ddl_command_end, or sql_drop)"
            )));
        }
        let mut idx = 6usize;
        let mut tags = Vec::new();
        if toks.get(idx).is_some_and(|t| t.is_word(body, "WHEN")) {
            idx += 1;
            if !toks.get(idx).is_some_and(|t| t.is_word(body, "TAG"))
                || !toks.get(idx + 1).is_some_and(|t| t.is_word(body, "IN"))
                || !toks.get(idx + 2).is_some_and(|t| t.is_punct(body, '('))
            {
                return Err(syntax("CREATE EVENT TRIGGER: expected WHEN TAG IN ('...', ...)"));
            }
            let close = toks
                .iter()
                .enumerate()
                .skip(idx + 3)
                .find(|(_, t)| t.depth == 0 && t.is_punct(body, ')'))
                .map(|(i, _)| i)
                .ok_or_else(|| syntax("CREATE EVENT TRIGGER: unclosed WHEN TAG IN (...) list"))?;
            for tok in toks.get(idx + 3..close).unwrap_or(&[]) {
                if tok.is_punct(body, ',') {
                    continue;
                }
                let raw = tok.text(body);
                if raw.starts_with('\'') {
                    tags.push(strip_single_quotes(raw).to_ascii_uppercase());
                } else {
                    return Err(syntax(format!(
                        "CREATE EVENT TRIGGER: expected quoted command tag in WHEN TAG IN (...), got {raw}"
                    )));
                }
            }
            idx = close + 1;
        }
        if !toks.get(idx).is_some_and(|t| t.is_word(body, "EXECUTE"))
            || !toks
                .get(idx + 1)
                .is_some_and(|t| t.is_word(body, "FUNCTION") || t.is_word(body, "PROCEDURE"))
        {
            return Err(syntax("CREATE EVENT TRIGGER: expected EXECUTE FUNCTION <fn>()"));
        }
        idx += 2;
        let first_fn = toks
            .get(idx)
            .filter(|t| is_ident(t, body))
            .map(|t| sql_scan::ident_value(t, body))
            .ok_or_else(|| syntax("CREATE EVENT TRIGGER: expected function name"))?;
        idx += 1;
        let mut fn_parts = vec![first_fn];
        while toks.get(idx).is_some_and(|t| t.is_punct(body, '.')) {
            let next_fn = toks
                .get(idx + 1)
                .filter(|t| is_ident(t, body))
                .map(|t| sql_scan::ident_value(t, body))
                .ok_or_else(|| syntax("CREATE EVENT TRIGGER: expected qualified function name"))?;
            fn_parts.push(next_fn);
            idx += 2;
        }
        let function_name = match fn_parts.as_slice() {
            [only] => only.to_ascii_lowercase(),
            [schema, bare] if schema.eq_ignore_ascii_case("public") || schema.eq_ignore_ascii_case("pg_catalog") => {
                bare.to_ascii_lowercase()
            }
            _ => fn_parts.join(".").to_ascii_lowercase(),
        };
        if !toks.get(idx).is_some_and(|t| t.is_punct(body, '('))
            || !toks.get(idx + 1).is_some_and(|t| t.is_punct(body, ')'))
        {
            return Err(syntax(
                "CREATE EVENT TRIGGER: function arguments are not permitted; use fn()",
            ));
        }
        return Ok(Some(EventTriggerDdl::Create {
            name,
            event,
            tags,
            function_name,
        }));
    }

    if first.is_word(body, "DROP")
        && toks.get(1).is_some_and(|t| t.is_word(body, "EVENT"))
        && toks.get(2).is_some_and(|t| t.is_word(body, "TRIGGER"))
    {
        let mut idx = 3usize;
        let mut if_exists = false;
        if toks.get(idx).is_some_and(|t| t.is_word(body, "IF"))
            && toks.get(idx + 1).is_some_and(|t| t.is_word(body, "EXISTS"))
        {
            if_exists = true;
            idx += 2;
        }
        let name = toks
            .get(idx)
            .filter(|t| is_ident(t, body))
            .map(|t| sql_scan::ident_value(t, body))
            .ok_or_else(|| syntax("DROP EVENT TRIGGER: expected trigger name"))?;
        return Ok(Some(EventTriggerDdl::Drop { name, if_exists }));
    }

    if first.is_word(body, "ALTER")
        && toks.get(1).is_some_and(|t| t.is_word(body, "EVENT"))
        && toks.get(2).is_some_and(|t| t.is_word(body, "TRIGGER"))
    {
        let name = toks
            .get(3)
            .filter(|t| is_ident(t, body))
            .map(|t| sql_scan::ident_value(t, body))
            .ok_or_else(|| syntax("ALTER EVENT TRIGGER: expected trigger name"))?;
        let action = toks
            .get(4)
            .ok_or_else(|| syntax("ALTER EVENT TRIGGER: expected action"))?;
        if action.is_word(body, "DISABLE") {
            return Ok(Some(EventTriggerDdl::AlterEnable { name, enabled: false }));
        }
        if action.is_word(body, "ENABLE") {
            return Ok(Some(EventTriggerDdl::AlterEnable { name, enabled: true }));
        }
        if action.is_word(body, "RENAME") && toks.get(5).is_some_and(|t| t.is_word(body, "TO")) {
            let new_name = toks
                .get(6)
                .filter(|t| is_ident(t, body))
                .map(|t| sql_scan::ident_value(t, body))
                .ok_or_else(|| syntax("ALTER EVENT TRIGGER: expected new name"))?;
            return Ok(Some(EventTriggerDdl::AlterRename { name, new_name }));
        }
        if action.is_word(body, "OWNER") && toks.get(5).is_some_and(|t| t.is_word(body, "TO")) {
            let owner = toks
                .get(6)
                .filter(|t| is_ident(t, body))
                .map(|t| sql_scan::ident_value(t, body))
                .ok_or_else(|| syntax("ALTER EVENT TRIGGER: expected owner name"))?;
            return Ok(Some(EventTriggerDdl::AlterOwner { name, owner }));
        }
        return Err(syntax("ALTER EVENT TRIGGER: unsupported action"));
    }

    Ok(None)
}

/// Map a top-level DDL statement to its PostgreSQL command tag (`CREATE TABLE`, `DROP INDEX`, etc.).
/// Returns `None` for non-DDL statements and for `EVENT TRIGGER` DDL itself (no recursion).
pub(crate) fn classify_ddl_tag(sql: &str) -> Option<&'static str> {
    let body = sql_scan::statement_text(sql);
    let toks = sql_scan::tokens(body);
    let verb = toks.first()?;
    if !(verb.is_word(body, "CREATE")
        || verb.is_word(body, "ALTER")
        || verb.is_word(body, "DROP")
        || verb.is_word(body, "REFRESH"))
    {
        return None;
    }
    if verb.is_word(body, "CREATE") {
        let mut idx = 1usize;
        if toks.get(idx).is_some_and(|t| t.is_word(body, "OR"))
            && toks.get(idx + 1).is_some_and(|t| t.is_word(body, "REPLACE"))
        {
            idx += 2;
        }
        while toks.get(idx).is_some_and(|t| {
            t.is_word(body, "TEMP")
                || t.is_word(body, "TEMPORARY")
                || t.is_word(body, "UNLOGGED")
                || t.is_word(body, "UNIQUE")
                || t.is_word(body, "CONSTRAINT")
        }) {
            idx += 1;
        }
        let obj = toks.get(idx)?;
        if obj.is_word(body, "EVENT") && toks.get(idx + 1).is_some_and(|t| t.is_word(body, "TRIGGER")) {
            return None;
        }
        if obj.is_word(body, "MATERIALIZED") && toks.get(idx + 1).is_some_and(|t| t.is_word(body, "VIEW")) {
            return Some("CREATE MATERIALIZED VIEW");
        }
        return if obj.is_word(body, "TABLE") {
            Some("CREATE TABLE")
        } else if obj.is_word(body, "INDEX") {
            Some("CREATE INDEX")
        } else if obj.is_word(body, "VIEW") {
            Some("CREATE VIEW")
        } else if obj.is_word(body, "FUNCTION") {
            Some("CREATE FUNCTION")
        } else if obj.is_word(body, "PROCEDURE") {
            Some("CREATE PROCEDURE")
        } else if obj.is_word(body, "TRIGGER") {
            Some("CREATE TRIGGER")
        } else if obj.is_word(body, "TYPE") {
            Some("CREATE TYPE")
        } else if obj.is_word(body, "DOMAIN") {
            Some("CREATE DOMAIN")
        } else if obj.is_word(body, "SCHEMA") {
            Some("CREATE SCHEMA")
        } else if obj.is_word(body, "SEQUENCE") {
            Some("CREATE SEQUENCE")
        } else {
            None
        };
    }
    if verb.is_word(body, "ALTER") {
        let obj = toks.get(1)?;
        if obj.is_word(body, "EVENT") && toks.get(2).is_some_and(|t| t.is_word(body, "TRIGGER")) {
            return None;
        }
        if obj.is_word(body, "MATERIALIZED") && toks.get(2).is_some_and(|t| t.is_word(body, "VIEW")) {
            return Some("ALTER MATERIALIZED VIEW");
        }
        return if obj.is_word(body, "TABLE") {
            Some("ALTER TABLE")
        } else if obj.is_word(body, "VIEW") {
            Some("ALTER VIEW")
        } else if obj.is_word(body, "INDEX") {
            Some("ALTER INDEX")
        } else if obj.is_word(body, "FUNCTION") {
            Some("ALTER FUNCTION")
        } else if obj.is_word(body, "PROCEDURE") {
            Some("ALTER PROCEDURE")
        } else if obj.is_word(body, "TRIGGER") {
            Some("ALTER TRIGGER")
        } else if obj.is_word(body, "TYPE") {
            Some("ALTER TYPE")
        } else if obj.is_word(body, "DOMAIN") {
            Some("ALTER DOMAIN")
        } else if obj.is_word(body, "SCHEMA") {
            Some("ALTER SCHEMA")
        } else if obj.is_word(body, "SEQUENCE") {
            Some("ALTER SEQUENCE")
        } else {
            None
        };
    }
    if verb.is_word(body, "DROP") {
        let obj = toks.get(1)?;
        if obj.is_word(body, "EVENT") && toks.get(2).is_some_and(|t| t.is_word(body, "TRIGGER")) {
            return None;
        }
        if obj.is_word(body, "MATERIALIZED") && toks.get(2).is_some_and(|t| t.is_word(body, "VIEW")) {
            return Some("DROP MATERIALIZED VIEW");
        }
        return if obj.is_word(body, "TABLE") {
            Some("DROP TABLE")
        } else if obj.is_word(body, "INDEX") {
            Some("DROP INDEX")
        } else if obj.is_word(body, "VIEW") {
            Some("DROP VIEW")
        } else if obj.is_word(body, "FUNCTION") {
            Some("DROP FUNCTION")
        } else if obj.is_word(body, "PROCEDURE") {
            Some("DROP PROCEDURE")
        } else if obj.is_word(body, "TRIGGER") {
            Some("DROP TRIGGER")
        } else if obj.is_word(body, "TYPE") {
            Some("DROP TYPE")
        } else if obj.is_word(body, "DOMAIN") {
            Some("DROP DOMAIN")
        } else if obj.is_word(body, "SCHEMA") {
            Some("DROP SCHEMA")
        } else if obj.is_word(body, "SEQUENCE") {
            Some("DROP SEQUENCE")
        } else {
            None
        };
    }
    if verb.is_word(body, "REFRESH")
        && toks.get(1).is_some_and(|t| t.is_word(body, "MATERIALIZED"))
        && toks.get(2).is_some_and(|t| t.is_word(body, "VIEW"))
    {
        return Some("REFRESH MATERIALIZED VIEW");
    }
    None
}
