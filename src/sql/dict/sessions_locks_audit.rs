//! Producers and schemas for live session, lock, and audit dictionary views:
//! `pg_stat_activity`, `pg_locks`, `hdb_locks`, `hdb_audit_log`, and `hdb_audit_verify`.

use std::collections::HashMap;

use super::context::DictContext;
use super::oid::{stable_oid, OidClass};
use crate::advisory_lock::{self, AdvisoryKey};
use crate::privileges::gate;
use crate::session::functions::{caller_is_superuser, may_signal_backend, resolve_audit_dir};
use crate::sql::phase3::system_views::{SystemViewRegistry, SystemViewSchema};
use crate::storage::row_locks::RowLocks;
use crate::storage::table_locks::{TableKey, MAIN_LEVEL};
use crate::storage::{BUILTIN_HELIOS_ROLE_OID, BUILTIN_POSTGRES_ROLE_OID};
use crate::{Column, ColumnStorageMode, DataType, Error, Result, Schema, Tuple, Value};

fn col(name: &str, data_type: DataType) -> Column {
    Column {
        name: name.to_string(),
        data_type,
        nullable: true,
        primary_key: false,
        source_table: None,
        source_table_name: None,
        default_expr: None,
        unique: false,
        storage_mode: ColumnStorageMode::Default,
    }
}

fn ts_from_micros(us: i64) -> Value {
    let secs = us.div_euclid(1_000_000);
    let rem_us = u32::try_from(us.rem_euclid(1_000_000)).unwrap_or(0);
    chrono::DateTime::from_timestamp(secs, rem_us.saturating_mul(1_000)).map_or(Value::Null, Value::Timestamp)
}

/// Schema of `pg_stat_activity` (22 columns; first 14 preserve legacy column positions).
pub(crate) fn pg_stat_activity_schema() -> Schema {
    Schema {
        columns: vec![
            col("datid", DataType::Int4),
            col("datname", DataType::Text),
            col("pid", DataType::Int4),
            col("usesysid", DataType::Int4),
            col("usename", DataType::Text),
            col("application_name", DataType::Text),
            col("client_addr", DataType::Text),
            col("client_port", DataType::Int4),
            col("backend_start", DataType::Timestamp),
            col("state_change", DataType::Timestamp),
            col("state", DataType::Text),
            col("query", DataType::Text),
            col("listener", DataType::Text),
            col("auth_method", DataType::Text),
            col("xact_start", DataType::Timestamp),
            col("query_start", DataType::Timestamp),
            col("wait_event_type", DataType::Text),
            col("wait_event", DataType::Text),
            col("backend_xid", DataType::Int4),
            col("backend_xmin", DataType::Int4),
            col("backend_type", DataType::Text),
            col("branch", DataType::Text),
        ],
    }
}

/// Schema of `pg_locks` (16 PostgreSQL-standard columns).
pub(crate) fn pg_locks_schema() -> Schema {
    Schema {
        columns: vec![
            col("locktype", DataType::Text),
            col("database", DataType::Int4),
            col("relation", DataType::Int4),
            col("page", DataType::Int4),
            col("tuple", DataType::Int8),
            col("virtualxid", DataType::Text),
            col("transactionid", DataType::Int8),
            col("classid", DataType::Int4),
            col("objid", DataType::Int4),
            col("objsubid", DataType::Int4),
            col("virtualtransaction", DataType::Text),
            col("pid", DataType::Int4),
            col("mode", DataType::Text),
            col("granted", DataType::Boolean),
            col("fastpath", DataType::Boolean),
            col("waitstart", DataType::Timestamp),
        ],
    }
}

/// Column definitions for `hdb_locks`.
pub(crate) fn hdb_locks_columns() -> Vec<(&'static str, DataType)> {
    vec![
        ("lock_kind", DataType::Text),
        ("class_id", DataType::Int4),
        ("object_id", DataType::Int4),
        ("sub_id", DataType::Int4),
        ("session_id", DataType::Int8),
        ("session_locks", DataType::Int8),
        ("transaction_locks", DataType::Int8),
        ("lock_mode", DataType::Text),
        ("pid", DataType::Int4),
        ("table_name", DataType::Text),
        ("table_oid", DataType::Int4),
        ("row_id", DataType::Int8),
        ("is_granted", DataType::Boolean),
        ("wait_started_at", DataType::Timestamp),
        ("blocking_pids", DataType::Array(Box::new(DataType::Int4))),
    ]
}

/// Column definitions for `hdb_audit_log`.
pub(crate) fn hdb_audit_log_columns() -> Vec<(&'static str, DataType)> {
    vec![
        ("seq", DataType::Int8),
        ("recorded_at", DataType::Text),
        ("node_id", DataType::Text),
        ("session_id", DataType::Int8),
        ("role_name", DataType::Text),
        ("client_address", DataType::Text),
        ("database_name", DataType::Text),
        ("branch_name", DataType::Text),
        ("event_class", DataType::Text),
        ("statement", DataType::Text),
        ("objects", DataType::Array(Box::new(DataType::Text))),
        ("outcome", DataType::Text),
        ("rows_affected", DataType::Int8),
        ("prev_hash", DataType::Text),
        ("hash", DataType::Text),
    ]
}

/// Column definitions for `hdb_audit_verify`.
pub(crate) fn hdb_audit_verify_columns() -> Vec<(&'static str, DataType)> {
    vec![
        ("is_valid", DataType::Boolean),
        ("records_verified", DataType::Int8),
        ("broken_segment", DataType::Text),
        ("broken_line", DataType::Int8),
        ("reason", DataType::Text),
    ]
}

/// Register `pg_stat_activity` and `pg_locks` before projections run.
pub(crate) fn register_pg_views(registry: &mut SystemViewRegistry) {
    registry.register_view(SystemViewSchema {
        name: "pg_stat_activity".to_string(),
        schema: pg_stat_activity_schema(),
        description: "One row per live backend (connection), joinable on pg_backend_pid()".to_string(),
    });
    registry.register_view(SystemViewSchema {
        name: "pg_locks".to_string(),
        schema: pg_locks_schema(),
        description: "Locks currently held or awaited by open transactions and sessions".to_string(),
    });
}

fn role_oid_map(ctx: &DictContext<'_>) -> HashMap<String, i32> {
    let mut map = HashMap::new();
    map.insert(
        "postgres".to_string(),
        i32::try_from(BUILTIN_POSTGRES_ROLE_OID).unwrap_or(10),
    );
    map.insert(
        "helios".to_string(),
        i32::try_from(BUILTIN_HELIOS_ROLE_OID).unwrap_or(11),
    );
    map.insert("heliosdb".to_string(), 10);
    if let Ok(roles) = ctx.storage().catalog().list_roles() {
        for r in roles {
            map.insert(r.name.to_ascii_lowercase(), i32::try_from(r.oid).unwrap_or(10));
        }
    }
    map
}

/// Produce rows of `pg_stat_activity`.
pub(crate) fn pg_stat_activity_rows(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let storage = ctx.storage();
    let viewer = crate::session_scoped_state_tls();
    let self_pid = viewer.as_ref().map(|s| s.backend_pid());
    let role_oids = role_oid_map(ctx);

    let snapshots = crate::session::scoped::snapshot_live_backends(storage.instance_id());
    let mut rows = Vec::with_capacity(snapshots.len());
    for b in snapshots {
        let start = chrono::DateTime::from_timestamp(b.backend_start, 0).unwrap_or_default();
        // When there is no viewer TLS at all, fail closed and mask every row.
        let own = if viewer.is_none() {
            false
        } else {
            may_signal_backend(storage, b.pid, &b.username).unwrap_or(false)
        };
        let display_user = if b.username.is_empty() {
            "heliosdb".to_string()
        } else {
            b.username.clone()
        };
        let usesysid = role_oids.get(&display_user.to_ascii_lowercase()).copied().unwrap_or(10);
        let state_str = if self_pid == Some(b.pid) { "active" } else { b.state };
        let query_val = if !own {
            Value::Null
        } else if self_pid == Some(b.pid) && b.query.is_none() {
            Value::String("SELECT * FROM pg_stat_activity".to_string())
        } else {
            b.query.map_or(Value::Null, Value::String)
        };
        rows.push(Tuple::new(vec![
            Value::Int4(1),
            Value::String(b.database_name),
            Value::Int4(b.pid),
            Value::Int4(usesysid),
            Value::String(display_user),
            Value::String(b.application_name),
            if own {
                b.client_addr.map_or(Value::Null, Value::String)
            } else {
                Value::Null
            },
            if own {
                b.client_port.map_or(Value::Null, Value::Int4)
            } else {
                Value::Null
            },
            if own { Value::Timestamp(start) } else { Value::Null },
            if own {
                ts_from_micros(b.state_change_us)
            } else {
                Value::Null
            },
            if own {
                Value::String(state_str.to_string())
            } else {
                Value::Null
            },
            query_val,
            b.listener.map_or(Value::Null, |name| Value::String(name.to_string())),
            b.auth_method
                .map_or(Value::Null, |name| Value::String(name.to_string())),
            if own {
                b.xact_start_us.map_or(Value::Null, ts_from_micros)
            } else {
                Value::Null
            },
            if own {
                b.query_start_us.map_or(Value::Null, ts_from_micros)
            } else {
                Value::Null
            },
            if own {
                b.wait_event_type.map_or(Value::Null, |t| Value::String(t.to_string()))
            } else {
                Value::Null
            },
            if own {
                b.wait_event.map_or(Value::Null, |e| Value::String(e.to_string()))
            } else {
                Value::Null
            },
            if own {
                b.backend_xid.map_or(Value::Null, Value::Int4)
            } else {
                Value::Null
            },
            Value::Null,
            Value::String("client backend".to_string()),
            Value::String(b.branch_name),
        ]));
    }
    Ok(rows)
}

struct TableHashMaps {
    by_table_key: HashMap<(u64, u64), (String, i32)>,
    by_row_hash: HashMap<u64, (String, i32)>,
}

fn build_table_hash_maps(ctx: &DictContext<'_>) -> TableHashMaps {
    let storage = ctx.storage();
    let mut by_table_key = HashMap::new();
    let mut by_row_hash = HashMap::new();
    let tables = storage.catalog().list_tables().unwrap_or_default();
    let branch_ids: Vec<u64> = storage
        .list_branches()
        .unwrap_or_default()
        .into_iter()
        .map(|b| b.branch_id)
        .collect();

    for table in tables {
        let oid = stable_oid(OidClass::Table, &table);
        let main_tk = TableKey::key_for(MAIN_LEVEL, &table);
        by_table_key.insert((main_tk.level(), main_tk.table_hash()), (table.clone(), oid));
        by_row_hash.insert(RowLocks::table_hash_for(&table), (table.clone(), oid));
        for &bid in &branch_ids {
            let b_tk = TableKey::key_for(bid, &table);
            by_table_key.insert((b_tk.level(), b_tk.table_hash()), (table.clone(), oid));
            by_row_hash.insert(RowLocks::branch_table_hash_for(bid, &table), (table.clone(), oid));
        }
    }
    TableHashMaps {
        by_table_key,
        by_row_hash,
    }
}

fn advisory_parts(key: AdvisoryKey) -> (&'static str, i32, i32, i32) {
    match key.classid() {
        None => {
            let k = key.objid();
            let hi = ((k >> 32) & 0xFFFF_FFFF) as i32;
            let lo = (k & 0xFFFF_FFFF) as i32;
            ("bigint", hi, lo, 1)
        }
        Some(key1) => ("pair", key1, key.objid() as i32, 2),
    }
}

/// Produce rows of `pg_locks`.
pub(crate) fn pg_locks_rows(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let storage = ctx.storage();
    let maps = build_table_hash_maps(ctx);
    let mut rows = Vec::new();

    for tl in storage.table_locks().snapshot_locks() {
        let resolved = tl
            .table_name
            .as_deref()
            .map(|n| (n.to_string(), stable_oid(OidClass::Table, n)))
            .or_else(|| maps.by_table_key.get(&(tl.level, tl.table_hash)).cloned());
        let rel_oid = resolved.map_or(Value::Null, |(_, oid)| Value::Int4(oid));
        let pid_val = (tl.pid > 0).then_some(tl.pid);
        let vxid = pid_val.map_or(Value::Null, |p| Value::String(format!("{p}/0")));
        let xid = if tl.is_transaction {
            i64::try_from(tl.owner_id).map_or(Value::Null, Value::Int8)
        } else {
            Value::Null
        };
        rows.push(Tuple::new(vec![
            Value::String("relation".to_string()),
            Value::Int4(1),
            rel_oid,
            Value::Null,
            Value::Null,
            Value::Null,
            xid,
            Value::Null,
            Value::Null,
            Value::Null,
            vxid,
            pid_val.map_or(Value::Null, Value::Int4),
            Value::String(tl.mode.to_string()),
            Value::Boolean(tl.granted),
            Value::Boolean(false),
            tl.wait_start_us.map_or(Value::Null, ts_from_micros),
        ]));
    }

    for rl in storage.row_locks().snapshot_locks() {
        let resolved = rl
            .table_name
            .as_deref()
            .map(|n| (n.to_string(), stable_oid(OidClass::Table, n)))
            .or_else(|| maps.by_row_hash.get(&rl.table_hash).cloned());
        let rel_oid = resolved.map_or(Value::Null, |(_, oid)| Value::Int4(oid));
        let pid_val = (rl.pid > 0).then_some(rl.pid);
        let vxid = pid_val.map_or(Value::Null, |p| Value::String(format!("{p}/0")));
        let xid = if rl.is_transaction {
            i64::try_from(rl.owner).map_or(Value::Null, Value::Int8)
        } else {
            Value::Null
        };
        rows.push(Tuple::new(vec![
            Value::String("tuple".to_string()),
            Value::Int4(1),
            rel_oid,
            Value::Null,
            i64::try_from(rl.row_id).map_or(Value::Null, Value::Int8),
            Value::Null,
            xid,
            Value::Null,
            Value::Null,
            Value::Null,
            vxid,
            pid_val.map_or(Value::Null, Value::Int4),
            Value::String(rl.mode.to_string()),
            Value::Boolean(rl.granted),
            Value::Boolean(false),
            rl.wait_start_us.map_or(Value::Null, ts_from_micros),
        ]));
    }

    let db_id = storage.instance_id();
    for al in advisory_lock::manager().snapshot_for_database(db_id) {
        let (_, classid, objid, objsubid) = advisory_parts(al.key);
        let pid_val = (al.pid > 0).then_some(al.pid);
        let vxid = pid_val.map_or(Value::Null, |p| Value::String(format!("{p}/0")));
        rows.push(Tuple::new(vec![
            Value::String("advisory".to_string()),
            Value::Int4(1),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Int4(classid),
            Value::Int4(objid),
            Value::Int4(objsubid),
            vxid,
            pid_val.map_or(Value::Null, Value::Int4),
            Value::String("ExclusiveLock".to_string()),
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Null,
        ]));
    }
    for aw in advisory_lock::manager().snapshot_waiters_for_database(db_id) {
        let (_, classid, objid, objsubid) = advisory_parts(aw.key);
        let pid_val = (aw.pid > 0).then_some(aw.pid);
        let vxid = pid_val.map_or(Value::Null, |p| Value::String(format!("{p}/0")));
        rows.push(Tuple::new(vec![
            Value::String("advisory".to_string()),
            Value::Int4(1),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Int4(classid),
            Value::Int4(objid),
            Value::Int4(objsubid),
            vxid,
            pid_val.map_or(Value::Null, Value::Int4),
            Value::String("ExclusiveLock".to_string()),
            Value::Boolean(false),
            Value::Boolean(false),
            if aw.wait_start_us > 0 {
                ts_from_micros(aw.wait_start_us)
            } else {
                Value::Null
            },
        ]));
    }

    Ok(rows)
}

fn blocking_array(ctx: &DictContext<'_>, pid: i32, granted: bool) -> Value {
    if granted || pid <= 0 {
        return Value::Array(Vec::new());
    }
    let storage = ctx.storage();
    let mut blockers = Vec::new();
    blockers.extend(storage.table_locks().blocking_pids_of(pid));
    blockers.extend(storage.row_locks().blocking_pids_of(pid));
    blockers.extend(advisory_lock::manager().blocking_pids_of(storage.instance_id(), pid));
    blockers.retain(|&b| b > 0 && b != pid);
    blockers.sort_unstable();
    blockers.dedup();
    Value::Array(blockers.into_iter().map(Value::Int4).collect())
}

/// Produce rows of `hdb_locks` (table, row, and advisory locks).
pub(crate) fn hdb_locks_rows(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let storage = ctx.storage();
    let maps = build_table_hash_maps(ctx);
    let mut rows = Vec::new();

    for tl in storage.table_locks().snapshot_locks() {
        let resolved = tl
            .table_name
            .as_deref()
            .map(|n| (n.to_string(), stable_oid(OidClass::Table, n)))
            .or_else(|| maps.by_table_key.get(&(tl.level, tl.table_hash)).cloned());
        let (rel_name, rel_oid) = match resolved {
            Some((name, oid)) => (Value::String(name), Value::Int4(oid)),
            None => (Value::Null, Value::Null),
        };
        let pid_opt = (tl.pid > 0).then_some(tl.pid);
        rows.push(Tuple::new(vec![
            Value::String("relation".to_string()),
            Value::Null,
            rel_oid.clone(),
            Value::Null,
            pid_opt.map_or(Value::Null, |p| Value::Int8(i64::from(p))),
            Value::Int8(i64::from(!tl.is_transaction && tl.granted)),
            Value::Int8(i64::from(tl.is_transaction && tl.granted)),
            Value::String(tl.mode.to_string()),
            pid_opt.map_or(Value::Null, Value::Int4),
            rel_name,
            rel_oid,
            Value::Null,
            Value::Boolean(tl.granted),
            tl.wait_start_us.map_or(Value::Null, ts_from_micros),
            blocking_array(ctx, tl.pid, tl.granted),
        ]));
    }

    for rl in storage.row_locks().snapshot_locks() {
        let resolved = rl
            .table_name
            .as_deref()
            .map(|n| (n.to_string(), stable_oid(OidClass::Table, n)))
            .or_else(|| maps.by_row_hash.get(&rl.table_hash).cloned());
        let (rel_name, rel_oid) = match resolved {
            Some((name, oid)) => (Value::String(name), Value::Int4(oid)),
            None => (Value::Null, Value::Null),
        };
        let pid_opt = (rl.pid > 0).then_some(rl.pid);
        let row_val = i64::try_from(rl.row_id).map_or(Value::Null, Value::Int8);
        rows.push(Tuple::new(vec![
            Value::String("tuple".to_string()),
            Value::Null,
            rel_oid.clone(),
            Value::Null,
            pid_opt.map_or(Value::Null, |p| Value::Int8(i64::from(p))),
            Value::Int8(i64::from(!rl.is_transaction && rl.granted)),
            Value::Int8(i64::from(rl.is_transaction && rl.granted)),
            Value::String(rl.mode.to_string()),
            pid_opt.map_or(Value::Null, Value::Int4),
            rel_name,
            rel_oid,
            row_val,
            Value::Boolean(rl.granted),
            rl.wait_start_us.map_or(Value::Null, ts_from_micros),
            blocking_array(ctx, rl.pid, rl.granted),
        ]));
    }

    let db_id = storage.instance_id();
    for al in advisory_lock::manager().snapshot_for_database(db_id) {
        let (kind, classid, objid, subid) = advisory_parts(al.key);
        let pid_opt = (al.pid > 0).then_some(al.pid);
        rows.push(Tuple::new(vec![
            Value::String(kind.to_string()),
            Value::Int4(classid),
            Value::Int4(objid),
            Value::Int4(subid),
            i64::try_from(al.owner.0).map_or(Value::Null, Value::Int8),
            i64::try_from(al.session_count).map_or(Value::Null, Value::Int8),
            i64::try_from(al.xact_count).map_or(Value::Null, Value::Int8),
            Value::String("ExclusiveLock".to_string()),
            pid_opt.map_or(Value::Null, Value::Int4),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Boolean(true),
            Value::Null,
            Value::Array(Vec::new()),
        ]));
    }
    for aw in advisory_lock::manager().snapshot_waiters_for_database(db_id) {
        let (kind, classid, objid, subid) = advisory_parts(aw.key);
        let pid_opt = (aw.pid > 0).then_some(aw.pid);
        rows.push(Tuple::new(vec![
            Value::String(kind.to_string()),
            Value::Int4(classid),
            Value::Int4(objid),
            Value::Int4(subid),
            i64::try_from(aw.owner.0).map_or(Value::Null, Value::Int8),
            Value::Int8(0),
            Value::Int8(0),
            Value::String("ExclusiveLock".to_string()),
            pid_opt.map_or(Value::Null, Value::Int4),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Boolean(false),
            if aw.wait_start_us > 0 {
                ts_from_micros(aw.wait_start_us)
            } else {
                Value::Null
            },
            blocking_array(ctx, aw.pid, false),
        ]));
    }

    Ok(rows)
}

fn event_class_name(class: Option<crate::audit::chain::EventClass>) -> &'static str {
    use crate::audit::chain::EventClass;
    match class {
        Some(EventClass::Connection) => "connection",
        Some(EventClass::Ddl) => "ddl",
        Some(EventClass::Role) => "role",
        Some(EventClass::Admin) => "admin",
        Some(EventClass::Write) => "write",
        Some(EventClass::Read) => "read",
        Some(EventClass::Ai) => "ai",
        None => "other",
    }
}

/// Produce rows of `hdb_audit_log` (superuser-only `42501`).
pub(crate) fn hdb_audit_log_rows(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let storage = ctx.storage();
    if !caller_is_superuser(storage)? {
        return Err(gate::denied_to("read view hdb_audit_log: must be superuser"));
    }
    let Some(dir) = resolve_audit_dir(storage) else {
        return Ok(Vec::new());
    };
    if let Some(sink) = crate::audit::sink::active() {
        let _ = sink;
    }
    let records = crate::audit::chain::read_all(&dir)
        .map_err(|e| Error::io(format!("failed to read audit log {}: {e}", dir.display())))?;
    let mut rows = Vec::with_capacity(records.len());
    for rec in records {
        let objs = Value::Array(rec.entry.objects.into_iter().map(Value::String).collect());
        rows.push(Tuple::new(vec![
            i64::try_from(rec.seq).map_or(Value::Null, Value::Int8),
            Value::String(rec.time),
            Value::String(rec.entry.node),
            i64::try_from(rec.entry.session).map_or(Value::Null, Value::Int8),
            Value::String(rec.entry.role),
            Value::String(rec.entry.client),
            Value::String(rec.entry.database),
            Value::String(rec.entry.branch),
            Value::String(event_class_name(rec.entry.class).to_string()),
            Value::String(rec.entry.statement),
            objs,
            Value::String(rec.entry.outcome),
            i64::try_from(rec.entry.rows).map_or(Value::Null, Value::Int8),
            Value::String(rec.prev),
            Value::String(rec.hash),
        ]));
    }
    Ok(rows)
}

/// Produce rows of `hdb_audit_verify` / `hdb_audit_verify()` (superuser-only `42501`).
pub(crate) fn hdb_audit_verify_rows(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let storage = ctx.storage();
    if !caller_is_superuser(storage)? {
        return Err(gate::denied_to("run hdb_audit_verify: must be superuser"));
    }
    let Some(dir) = resolve_audit_dir(storage) else {
        return Ok(vec![Tuple::new(vec![
            Value::Boolean(true),
            Value::Int8(0),
            Value::Null,
            Value::Null,
            Value::Null,
        ])]);
    };
    let report = crate::audit::chain::verify(&dir, None, None)
        .map_err(|e| Error::io(format!("failed to verify audit log {}: {e}", dir.display())))?;
    let row = match report {
        crate::audit::chain::VerifyReport::Ok { records } => Tuple::new(vec![
            Value::Boolean(true),
            i64::try_from(records).map_or(Value::Null, Value::Int8),
            Value::Null,
            Value::Null,
            Value::Null,
        ]),
        crate::audit::chain::VerifyReport::Broken { segment, line, reason } => Tuple::new(vec![
            Value::Boolean(false),
            Value::Int8(0),
            Value::String(segment),
            i64::try_from(line).map_or(Value::Null, Value::Int8),
            Value::String(reason),
        ]),
    };
    Ok(vec![row])
}
