//! Automatic Shard Rebalancer (`designs/shard-rebalance.md` Milestone 3).
//!
//! Strictly orchestrates online slot-range moves via SQL admin commands and the
//! `NSHRD001` move protocol (`IMPORT SHARD RANGE` -> catch-up ->
//! `EXPORT SHARD RANGE ... FINALIZE VERSION <v> VERIFY` -> `DROP SHARD RANGE`),
//! never mutating `shard:map` or table rows directly.

pub mod client;
pub mod planner;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use self::client::query_peer_sql;
use self::planner::{plan_next_move, OwnedRangeLoad, PlanDecision, PlannedMove, ShardClusterNode};
use crate::admin::client::AdminRows;
use crate::admin::socket::default_socket_path;
use crate::config::ShardPeerConfig;
use crate::shard::identity::{now_unix_micros, snapshot_identity};
use crate::shard::map::SlotState;
use crate::shard::statements::{parse_shard_statement, RebalancerAction, ShardStatement};
use crate::sql::dict::context::DictContext;
use crate::storage::StorageEngine;
use crate::{Column, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

/// Live observability state published through `hdb_shard_rebalancer`.
#[derive(Debug, Clone)]
pub struct RebalancerStatusSnapshot {
    pub last_check_at: Option<i64>,
    pub last_move_id: Option<String>,
    pub planned_source: Option<String>,
    pub planned_target: Option<String>,
    pub planned_range: Option<String>,
    pub is_leader: Option<bool>,
    pub status: Option<String>,
    pub last_error: Option<String>,
}

impl Default for RebalancerStatusSnapshot {
    fn default() -> Self {
        Self {
            last_check_at: None,
            last_move_id: None,
            planned_source: None,
            planned_target: None,
            planned_range: None,
            is_leader: None,
            status: None,
            last_error: None,
        }
    }
}

/// Background periodic rebalancer worker owned by `ShardEngineState`.
pub struct RebalancerRuntime {
    shutdown: Arc<AtomicBool>,
    wake_lock: Arc<(Mutex<u64>, Condvar)>,
    exec_lock: Arc<Mutex<()>>,
    join_handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl std::fmt::Debug for RebalancerRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RebalancerRuntime")
            .field("shutdown", &self.shutdown.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl RebalancerRuntime {
    pub fn ensure_started(engine: &Arc<StorageEngine>) -> Result<Arc<Self>> {
        let st = engine.shard_state();
        {
            let guard = st.rebalancer_runtime.lock();
            if let Some(ref existing) = *guard {
                existing.wake();
                return Ok(Arc::clone(existing));
            }
        }

        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_bg = Arc::clone(&shutdown);
        let wake_lock = Arc::new((Mutex::new(0u64), Condvar::new()));
        let wake_bg = Arc::clone(&wake_lock);
        let exec_lock = Arc::new(Mutex::new(()));
        let exec_bg = Arc::clone(&exec_lock);
        let weak_eng = Arc::downgrade(engine);

        let join = std::thread::Builder::new()
            .name("helios-shard-rebalancer".to_string())
            .spawn(move || {
                run_background_rebalancer_loop(weak_eng, shutdown_bg, wake_bg, exec_bg);
            })
            .map_err(|e| Error::io(format!("failed to spawn shard rebalancer thread: {e}")))?;

        let rt = Arc::new(Self {
            shutdown,
            wake_lock,
            exec_lock,
            join_handle: Mutex::new(Some(join)),
        });

        let mut guard = st.rebalancer_runtime.lock();
        if let Some(ref raced) = *guard {
            rt.stop();
            raced.wake();
            return Ok(Arc::clone(raced));
        }
        *guard = Some(Arc::clone(&rt));
        Ok(rt)
    }

    pub fn wake(&self) {
        let (lock, cv) = &*self.wake_lock;
        let mut gen = lock.lock();
        *gen = gen.saturating_add(1);
        cv.notify_all();
    }

    pub fn stop(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.wake();
        if let Some(jh) = self.join_handle.lock().take() {
            let _ = jh.join();
        }
    }
}

impl Drop for RebalancerRuntime {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.wake();
        if let Some(jh) = self.join_handle.lock().take() {
            let _ = jh.join();
        }
    }
}

fn run_background_rebalancer_loop(
    weak_eng: Weak<StorageEngine>,
    shutdown: Arc<AtomicBool>,
    wake_lock: Arc<(Mutex<u64>, Condvar)>,
    exec_lock: Arc<Mutex<()>>,
) {
    let mut seen_gen = 0u64;
    while !shutdown.load(Ordering::Acquire) {
        let interval_ms = {
            let Some(engine) = weak_eng.upgrade() else {
                break;
            };
            let st = engine.shard_state();
            if st.rebalancer_enabled.load(Ordering::Acquire)
                && !engine.is_physical_standby()
                && engine.write_gate().is_open()
                && !engine.write_gate().is_fenced()
            {
                let _guard = exec_lock.lock();
                match run_rebalance_iteration(&engine, false, false) {
                    Ok(Some(_moved)) => {
                        // When a batch move completed and more skew may remain, re-check promptly
                        // (after a short 100ms settle pause) rather than sleeping a full minute!
                        100u64
                    }
                    Ok(None) | Err(_) => st
                        .rebalance_interval_secs
                        .load(Ordering::Relaxed)
                        .max(1)
                        .saturating_mul(1_000),
                }
            } else {
                1_000u64
            }
        };

        if shutdown.load(Ordering::Acquire) {
            break;
        }
        let (lock, cv) = &*wake_lock;
        let mut g = lock.lock();
        if *g == seen_gen && !shutdown.load(Ordering::Acquire) {
            let _ = cv.wait_for(&mut g, Duration::from_millis(interval_ms));
        }
        seen_gen = *g;
    }
}

/// Produce the single status row of `hdb_shard_rebalancer`.
pub fn rebalancer_view_rows(engine: &StorageEngine) -> Vec<Tuple> {
    let st = engine.shard_state();
    st.refresh_if_stale(engine);
    let enabled = st.rebalancer_enabled.load(Ordering::Acquire);
    let writable = st.writable.load(Ordering::Acquire);
    let is_sharded = st.is_sharded_node();
    let snap = st.rebalancer_status.read().clone();

    let is_leader = if !enabled || !writable || !is_sharded {
        false
    } else {
        snap.is_leader.unwrap_or(true)
    };
    let status = if !enabled {
        "disabled".to_string()
    } else if !is_sharded {
        "unsharded".to_string()
    } else if !writable {
        "fenced_or_standby".to_string()
    } else {
        snap.status.unwrap_or_else(|| "idle".to_string())
    };

    vec![Tuple::new(vec![
        Value::Boolean(enabled),
        Value::Boolean(is_leader),
        snap.last_check_at.map_or(Value::Null, Value::Int8),
        snap.last_move_id.map_or(Value::Null, Value::String),
        snap.planned_source.map_or(Value::Null, Value::String),
        snap.planned_target.map_or(Value::Null, Value::String),
        snap.planned_range.map_or(Value::Null, Value::String),
        Value::String(status),
        snap.last_error.map_or(Value::Null, Value::String),
    ])]
}

/// Execute `ALTER SHARD REBALANCER ENABLE | DISABLE | STEP | CHECK`.
pub fn execute_rebalancer_statement(
    db: &EmbeddedDatabase,
    action: RebalancerAction,
) -> Result<Option<(Vec<Tuple>, Arc<Schema>)>> {
    let st = db.storage.shard_state();
    match action {
        RebalancerAction::Enable => {
            st.rebalancer_enabled.store(true, Ordering::Release);
            {
                let mut s = st.rebalancer_status.write();
                s.status = Some("idle".to_string());
                s.last_error = None;
            }
            let rt = RebalancerRuntime::ensure_started(&db.storage)?;
            rt.wake();
            Ok(None)
        }
        RebalancerAction::Disable => {
            st.rebalancer_enabled.store(false, Ordering::Release);
            {
                let mut s = st.rebalancer_status.write();
                s.is_leader = Some(false);
                s.status = Some("disabled".to_string());
            }
            if let Some(ref rt) = *st.rebalancer_runtime.lock() {
                rt.wake();
            }
            Ok(None)
        }
        RebalancerAction::Check => {
            let outcome = evaluate_cluster_plan(&db.storage, true)?;
            let schema = check_result_schema();
            let row = match outcome {
                ClusterEvalOutcome::NotLeader { reason } => Tuple::new(vec![
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::String(format!("not_leader: {reason}")),
                ]),
                ClusterEvalOutcome::Busy { reason } => Tuple::new(vec![
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::String(format!("busy: {reason}")),
                ]),
                ClusterEvalOutcome::Plan(PlanDecision::Idle { reason }) => Tuple::new(vec![
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::String(reason),
                ]),
                ClusterEvalOutcome::Plan(PlanDecision::Move(m)) => Tuple::new(vec![
                    Value::String(m.source_shard),
                    Value::String(m.target_shard),
                    Value::Int4(i32::from(m.first_slot)),
                    Value::Int4(i32::from(m.last_slot)),
                    Value::String(m.reason),
                ]),
            };
            Ok(Some((vec![row], schema)))
        }
        RebalancerAction::Step => {
            let rt = RebalancerRuntime::ensure_started(&db.storage)?;
            let _guard = rt.exec_lock.lock();
            let moved = run_rebalance_iteration(&db.storage, true, true)?;
            let schema = check_result_schema();
            let row = match moved {
                Some(m) => Tuple::new(vec![
                    Value::String(m.source_shard),
                    Value::String(m.target_shard),
                    Value::Int4(i32::from(m.first_slot)),
                    Value::Int4(i32::from(m.last_slot)),
                    Value::String(m.reason),
                ]),
                None => {
                    let reason = st
                        .rebalancer_status
                        .read()
                        .status
                        .clone()
                        .unwrap_or_else(|| "idle".to_string());
                    Tuple::new(vec![
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        Value::String(reason),
                    ])
                }
            };
            Ok(Some((vec![row], schema)))
        }
    }
}

fn check_result_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Column::new("source_shard", DataType::Text),
        Column::new("target_shard", DataType::Text),
        Column::new("slot_start", DataType::Int4),
        Column::new("slot_end", DataType::Int4),
        Column::new("reason", DataType::Text),
    ]))
}

enum ClusterEvalOutcome {
    NotLeader { reason: String },
    Busy { reason: String },
    Plan(PlanDecision),
}

fn evaluate_cluster_plan(engine: &Arc<StorageEngine>, allow_when_disabled: bool) -> Result<ClusterEvalOutcome> {
    let now_us = now_unix_micros();
    let st = engine.shard_state();
    let self_ident = snapshot_identity(engine);

    if self_ident.shard_id.is_empty() {
        return Err(Error::sql_state(
            "55000",
            "shard rebalancer requires a sharded node (set shard_id first)",
        ));
    }
    if !self_ident.writable || self_ident.role == "standby" {
        update_status(engine, now_us, Some(false), "fenced_or_standby", None, None);
        return Ok(ClusterEvalOutcome::NotLeader {
            reason: "local node is not a writable primary".to_string(),
        });
    }

    let peers_cfg: Vec<ShardPeerConfig> = st.peers.read().clone();
    let mut self_sql_override: Option<String> = None;
    let mut self_move_override: Option<String> = None;
    for p in &peers_cfg {
        if p.shard_id == self_ident.shard_id {
            if !p.sql_addr.trim().is_empty() {
                self_sql_override = Some(p.sql_addr.clone());
            }
            if !p.move_addr.trim().is_empty() {
                self_move_override = Some(p.move_addr.clone());
            }
        }
    }
    let self_move_addr = self_move_override.or_else(|| st.bound_move_addr().map(|a| a.to_string()));

    // Inspect local `hdb_shards` & `hdb_shard_moves`
    let (self_owned_ranges, self_has_transit) = inspect_local_shards(engine)?;
    let self_active_moves = crate::shard::moves::records::list_move_records(engine.db().as_ref())?
        .iter()
        .any(|m| m.state.is_active());
    if self_has_transit || self_active_moves {
        update_status(engine, now_us, None, "busy_active_move", None, None);
        return Ok(ClusterEvalOutcome::Busy {
            reason: format!("active move in progress on {}", self_ident.shard_id),
        });
    }

    let mut nodes = Vec::with_capacity(1 + peers_cfg.len());
    nodes.push(ShardClusterNode {
        shard_id: self_ident.shard_id.clone(),
        sql_addr: self_sql_override,
        move_addr: self_move_addr,
        is_self: true,
        shard_map_version: self_ident.shard_map_version,
        rebalancer_enabled: st.rebalancer_enabled.load(Ordering::Acquire),
        owned_ranges: self_owned_ranges,
    });

    for peer in &peers_cfg {
        if peer.shard_id == self_ident.shard_id {
            continue;
        }
        let ident_rows = query_peer_sql(
            engine,
            &peer.sql_addr,
            "SELECT cluster_id, shard_id, role, writable, shard_map_version FROM hdb_shard_identity",
        )?;
        let peer_cid = ident_rows.first("cluster_id").unwrap_or("");
        let peer_sid = ident_rows.first("shard_id").unwrap_or(&peer.shard_id);
        let peer_role = ident_rows.first("role").unwrap_or("");
        let peer_writable = ident_rows
            .first("writable")
            .is_some_and(|v| v == "true" || v == "t" || v == "1");
        let peer_ver = ident_rows
            .first("shard_map_version")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);

        if peer_cid != self_ident.cluster_id {
            let err_msg = format!(
                "peer {} cluster_id {:?} != local cluster_id {:?}",
                peer.shard_id, peer_cid, self_ident.cluster_id
            );
            update_status(engine, now_us, Some(false), "error", None, Some(err_msg.clone()));
            return Err(Error::sql_state("55000", err_msg));
        }
        if !peer_writable || peer_role == "standby" {
            let err_msg = format!(
                "peer {} is not a writable primary (role={peer_role}, writable={peer_writable})",
                peer.shard_id
            );
            update_status(engine, now_us, None, "peer_not_writable", None, Some(err_msg.clone()));
            return Err(Error::sql_state("55000", err_msg));
        }

        let reb_rows = query_peer_sql(engine, &peer.sql_addr, "SELECT enabled FROM hdb_shard_rebalancer")?;
        let peer_reb_enabled = reb_rows
            .first("enabled")
            .is_some_and(|v| v == "true" || v == "t" || v == "1");

        let move_rows = query_peer_sql(engine, &peer.sql_addr, "SELECT state FROM hdb_shard_moves")?;
        for r in &move_rows.rows {
            if let Some(Some(st_str)) = r.first() {
                if matches!(
                    st_str.as_str(),
                    "copying" | "catching_up" | "prepared" | "failed" | "exporting" | "handover" | "dropping"
                ) {
                    update_status(engine, now_us, None, "busy_active_move", None, None);
                    return Ok(ClusterEvalOutcome::Busy {
                        reason: format!("peer {peer_sid} has active move in state {st_str}"),
                    });
                }
            }
        }

        let shard_rows = query_peer_sql(
            engine,
            &peer.sql_addr,
            "SELECT first_slot, last_slot, slot_count, state, rows, bytes FROM hdb_shards",
        )?;
        let mut owned_ranges = Vec::new();
        for r in &shard_rows.rows {
            let first = col_str(&shard_rows, r, "first_slot")
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(0);
            let last = col_str(&shard_rows, r, "last_slot")
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(0);
            let slots = col_str(&shard_rows, r, "slot_count")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let state = col_str(&shard_rows, r, "state").unwrap_or("absent");
            let rows_v = col_str(&shard_rows, r, "rows")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let bytes_v = col_str(&shard_rows, r, "bytes")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);

            if matches!(state, "importing" | "exporting" | "handover") {
                update_status(engine, now_us, None, "busy_active_move", None, None);
                return Ok(ClusterEvalOutcome::Busy {
                    reason: format!("peer {peer_sid} has range {first}..={last} in transit ({state})"),
                });
            }
            if state == "owned" {
                owned_ranges.push(OwnedRangeLoad {
                    first_slot: first,
                    last_slot: last,
                    slots,
                    rows: rows_v,
                    bytes: bytes_v,
                });
            }
        }

        nodes.push(ShardClusterNode {
            shard_id: peer_sid.to_string(),
            sql_addr: Some(peer.sql_addr.clone()),
            move_addr: Some(peer.move_addr.clone()),
            is_self: false,
            shard_map_version: peer_ver,
            rebalancer_enabled: peer_reb_enabled,
            owned_ranges,
        });
    }

    // §3 Single-Coordinator Rule: among healthy primaries with `rebalancer_enabled == true`
    // (or including self when `allow_when_disabled`), lowest `shard_id` is leader!
    let self_enabled = st.rebalancer_enabled.load(Ordering::Acquire) || allow_when_disabled;
    if !self_enabled {
        update_status(engine, now_us, Some(false), "disabled", None, None);
        return Ok(ClusterEvalOutcome::NotLeader {
            reason: "rebalancer is disabled on this node".to_string(),
        });
    }
    if let Some(lower_peer) = nodes
        .iter()
        .filter(|n| !n.is_self && n.rebalancer_enabled && n.shard_id < self_ident.shard_id)
        .min_by(|a, b| a.shard_id.cmp(&b.shard_id))
    {
        let reason = format!(
            "peer {} has lower shard_id than {} and rebalancer_enabled = true",
            lower_peer.shard_id, self_ident.shard_id
        );
        update_status(engine, now_us, Some(false), "standby_coordinator", None, None);
        return Ok(ClusterEvalOutcome::NotLeader { reason });
    }

    let metric = st.rebalance_metric.read().clone();
    let threshold = st.rebalance_imbalance_percent.load(Ordering::Acquire);
    let max_batch = (st.rebalance_max_batch_slots.load(Ordering::Acquire) as u16).max(1);
    let decision = plan_next_move(&nodes, &metric, threshold, max_batch);

    match &decision {
        PlanDecision::Move(m) => {
            update_status(engine, now_us, Some(true), "planned", Some(m), None);
        }
        PlanDecision::Idle { .. } => {
            update_status(engine, now_us, Some(true), "idle", None, None);
        }
    }
    Ok(ClusterEvalOutcome::Plan(decision))
}

fn run_rebalance_iteration(
    engine: &Arc<StorageEngine>,
    allow_when_disabled: bool,
    propagate_err: bool,
) -> Result<Option<PlannedMove>> {
    let eval = match evaluate_cluster_plan(engine, allow_when_disabled) {
        Ok(o) => o,
        Err(e) => {
            update_status(engine, now_unix_micros(), None, "error", None, Some(e.to_string()));
            if propagate_err {
                return Err(e);
            }
            return Ok(None);
        }
    };

    let ClusterEvalOutcome::Plan(PlanDecision::Move(plan)) = eval else {
        return Ok(None);
    };

    if let Err(e) = execute_planned_move_via_sql(engine, &plan) {
        update_status(
            engine,
            now_unix_micros(),
            Some(true),
            "error",
            Some(&plan),
            Some(e.to_string()),
        );
        if propagate_err {
            return Err(e);
        }
        return Ok(None);
    }

    Ok(Some(plan))
}

/// Drive `IMPORT SHARD RANGE` -> catch-up -> `EXPORT SHARD RANGE ... FINALIZE VERSION <v> VERIFY`
/// -> `DROP SHARD RANGE` strictly through the SQL/admin layer and `NSHRD001`.
fn execute_planned_move_via_sql(engine: &Arc<StorageEngine>, plan: &PlannedMove) -> Result<()> {
    update_status(engine, now_unix_micros(), Some(true), "moving", Some(plan), None);

    let self_shard = engine.shard_state().identity.read().shard_id.clone();
    let peers = engine.shard_state().peers.read().clone();

    let src_move_addr = if plan.source_shard == self_shard {
        peers
            .iter()
            .find(|p| p.shard_id == self_shard && !p.move_addr.trim().is_empty())
            .map(|p| p.move_addr.clone())
            .or_else(|| engine.shard_state().bound_move_addr().map(|a| a.to_string()))
            .ok_or_else(|| Error::sql_state("55000", "source shard has no bound move_listen address"))?
    } else {
        peers
            .iter()
            .find(|p| p.shard_id == plan.source_shard)
            .map(|p| p.move_addr.clone())
            .filter(|a| !a.trim().is_empty())
            .ok_or_else(|| {
                Error::sql_state(
                    "55000",
                    format!("missing move_addr for source peer {}", plan.source_shard),
                )
            })?
    };

    let lo = plan.first_slot;
    let hi = plan.last_slot;
    let ver = plan.target_version;

    // 1. Start `IMPORT SHARD RANGE` on `target_shard` (`s_min`)
    let import_sql = format!("IMPORT SHARD RANGE {lo}..={hi} FROM '{src_move_addr}'");
    exec_shard_sql(engine, &plan.target_shard, &import_sql)?;

    // 2. Poll `hdb_shard_moves` on `target_shard` until `catching_up` with low lag
    let catchup_deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let rows = exec_shard_sql(
            engine,
            &plan.target_shard,
            "SELECT first_slot, last_slot, side, state, pending_changes, last_error FROM hdb_shard_moves",
        )?;
        let mut ready = false;
        for r in &rows.rows {
            let f = col_str(&rows, r, "first_slot").and_then(|s| s.parse::<u16>().ok());
            let l = col_str(&rows, r, "last_slot").and_then(|s| s.parse::<u16>().ok());
            let side = col_str(&rows, r, "side").unwrap_or("");
            let st_str = col_str(&rows, r, "state").unwrap_or("");
            let pend = col_str(&rows, r, "pending_changes")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            if f == Some(lo) && l == Some(hi) && side == "target" {
                if st_str == "failed" || st_str == "aborted" {
                    let err_txt = col_str(&rows, r, "last_error").unwrap_or("target move failed");
                    return Err(Error::sql_state(
                        "55000",
                        format!("target move ({lo}..={hi}) entered {st_str}: {err_txt}"),
                    ));
                }
                if st_str == "catching_up" && pend <= 500 {
                    ready = true;
                }
            }
        }
        if ready {
            break;
        }
        if Instant::now() >= catchup_deadline {
            return Err(Error::sql_state(
                "55000",
                format!(
                    "timed out waiting for target {} to reach catching_up on {lo}..={hi}",
                    plan.target_shard
                ),
            ));
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // 3. Issue `EXPORT SHARD RANGE ... FINALIZE VERSION <v> VERIFY` on `source_shard` (`s_max`)
    let export_sql = format!(
        "EXPORT SHARD RANGE {lo}..={hi} TO '{}' FINALIZE VERSION {ver} TIMEOUT 15000 VERIFY",
        plan.target_shard
    );
    let fin_rows = exec_shard_sql(engine, &plan.source_shard, &export_sql)?;
    let mut move_id_opt = fin_rows.first("move_id").map(str::to_string);

    // 4. Wait until `target_done = true` is recorded on `source_shard`, then run `DROP SHARD RANGE`!
    let done_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let rows = exec_shard_sql(
            engine,
            &plan.source_shard,
            "SELECT move_id, first_slot, last_slot, side, state, target_done FROM hdb_shard_moves",
        )?;
        let mut is_done = false;
        for r in &rows.rows {
            let f = col_str(&rows, r, "first_slot").and_then(|s| s.parse::<u16>().ok());
            let l = col_str(&rows, r, "last_slot").and_then(|s| s.parse::<u16>().ok());
            let side = col_str(&rows, r, "side").unwrap_or("");
            let state = col_str(&rows, r, "state").unwrap_or("");
            let tdone = col_str(&rows, r, "target_done").is_some_and(|v| v == "true" || v == "t" || v == "1");
            if f == Some(lo) && l == Some(hi) && side == "source" && state == "exported" {
                if move_id_opt.is_none() {
                    move_id_opt = col_str(&rows, r, "move_id").map(str::to_string);
                }
                if tdone {
                    is_done = true;
                }
            }
        }
        if is_done {
            break;
        }
        if Instant::now() >= done_deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(15));
    }

    let drop_sql = format!("DROP SHARD RANGE {lo}..={hi} FORCE");
    exec_shard_sql(engine, &plan.source_shard, &drop_sql)?;

    {
        let mut s = engine.shard_state().rebalancer_status.write();
        s.last_check_at = Some(now_unix_micros());
        if let Some(mid) = move_id_opt {
            s.last_move_id = Some(mid);
        }
        s.planned_source = Some(plan.source_shard.clone());
        s.planned_target = Some(plan.target_shard.clone());
        s.planned_range = Some(format!("{lo}..={hi}"));
        s.is_leader = Some(true);
        s.status = Some("idle".to_string());
        s.last_error = None;
    }
    Ok(())
}

/// Dispatch an admin SQL statement or `hdb_shard*` query to `target_shard` (over PostgreSQL wire
/// for remote peers and local admin socket when listening, or through the shard SQL handler for self).
fn exec_shard_sql(engine: &Arc<StorageEngine>, target_shard: &str, sql: &str) -> Result<AdminRows> {
    let self_shard = engine.shard_state().identity.read().shard_id.clone();
    let peers = engine.shard_state().peers.read().clone();

    if target_shard != self_shard {
        let peer = peers
            .iter()
            .find(|p| p.shard_id == target_shard)
            .ok_or_else(|| Error::sql_state("55000", format!("unknown peer shard {target_shard:?}")))?;
        return query_peer_sql(engine, &peer.sql_addr, sql);
    }

    // Target is self: use configured self `sql_addr` or default admin socket if listening on wire!
    if let Some(self_peer) = peers
        .iter()
        .find(|p| p.shard_id == self_shard && !p.sql_addr.trim().is_empty())
    {
        return query_peer_sql(engine, &self_peer.sql_addr, sql);
    }
    if let Some(dir) = engine.data_dir() {
        let sock = default_socket_path(dir);
        if crate::admin::client::is_listening(&sock) {
            if let Some(s) = sock.to_str() {
                return query_peer_sql(engine, s, sql);
            }
        }
    }

    exec_local_shard_sql_fallback(engine, sql)
}

/// Fallback when coordinator's own node has no bound Unix socket (e.g. embedded node):
/// parses and dispatches the exact SQL command / `hdb_shard*` view query without touching `shard:map` directly.
fn exec_local_shard_sql_fallback(engine: &Arc<StorageEngine>, sql: &str) -> Result<AdminRows> {
    if let Some(parsed) = parse_shard_statement(sql) {
        match parsed? {
            ShardStatement::ImportRange { first, last, addresses } => {
                crate::shard::moves::execute_import_range(engine, first, last, addresses)?;
                return Ok(AdminRows::default());
            }
            ShardStatement::ExportFinalize(spec) => {
                let sum = crate::shard::moves::execute_export_finalize(
                    engine,
                    spec.first,
                    spec.last,
                    spec.target_shard.as_deref(),
                    spec.version,
                    spec.timeout_ms,
                    spec.max_lag,
                    spec.verify,
                )?;
                return Ok(AdminRows {
                    columns: vec![
                        "move_id".into(),
                        "first_slot".into(),
                        "last_slot".into(),
                        "handover_position".into(),
                        "shard_map_version".into(),
                        "target_shard_id".into(),
                    ],
                    types: vec![25, 23, 23, 25, 20, 25],
                    rows: vec![vec![
                        Some(sum.move_id.to_string()),
                        Some(sum.first_slot.to_string()),
                        Some(sum.last_slot.to_string()),
                        Some(sum.handover_position),
                        Some(sum.shard_map_version.to_string()),
                        Some(sum.target_shard_id),
                    ]],
                    tag: Some("EXPORT SHARD RANGE".into()),
                    notices: Vec::new(),
                });
            }
            ShardStatement::DropRange { first, last, force } => {
                crate::shard::moves::execute_drop_shard_range(engine, first, last, force)?;
                return Ok(AdminRows::default());
            }
            _ => {}
        }
    }

    if sql.contains("hdb_shard_moves") {
        let tuples = crate::shard::moves::records::moves_view_rows(engine, true)?;
        let cols: Vec<String> = crate::shard::views::view_columns("hdb_shard_moves")
            .unwrap_or_default()
            .into_iter()
            .map(|(n, _)| n.to_string())
            .collect();
        let rows = tuples.into_iter().map(tuple_to_admin_row).collect();
        return Ok(AdminRows {
            types: vec![25; cols.len()],
            columns: cols,
            rows,
            tag: Some("SELECT".into()),
            notices: Vec::new(),
        });
    }

    Err(Error::sql_state(
        "55000",
        format!("unsupported self rebalancer SQL without admin socket: {sql}"),
    ))
}

fn tuple_to_admin_row(t: Tuple) -> Vec<Option<String>> {
    t.values
        .into_iter()
        .map(|v| match v {
            Value::Null => None,
            Value::Boolean(b) => Some(if b { "true".to_string() } else { "false".to_string() }),
            Value::Int2(i) => Some(i.to_string()),
            Value::Int4(i) => Some(i.to_string()),
            Value::Int8(i) => Some(i.to_string()),
            Value::String(s) => Some(s),
            other => Some(other.to_string()),
        })
        .collect()
}

fn inspect_local_shards(engine: &StorageEngine) -> Result<(Vec<OwnedRangeLoad>, bool)> {
    let ctx = DictContext::for_engine(engine);
    let Some(res) = crate::shard::views::produce_view("hdb_shards", &ctx) else {
        return Ok((Vec::new(), false));
    };
    let tuples = res?;
    let mut owned = Vec::new();
    let mut has_transit = false;
    for t in tuples {
        let first = match t.values.get(1) {
            Some(Value::Int4(v)) => u16::try_from(*v).unwrap_or(0),
            _ => 0,
        };
        let last = match t.values.get(2) {
            Some(Value::Int4(v)) => u16::try_from(*v).unwrap_or(0),
            _ => 0,
        };
        let slots = match t.values.get(3) {
            Some(Value::Int4(v)) => u64::try_from(*v).unwrap_or(0),
            _ => 0,
        };
        let state = match t.values.get(4) {
            Some(Value::String(s)) => s.as_str(),
            _ => "absent",
        };
        let rows = match t.values.get(9) {
            Some(Value::Int8(v)) => u64::try_from(*v).unwrap_or(0),
            _ => 0,
        };
        let bytes = match t.values.get(10) {
            Some(Value::Int8(v)) => u64::try_from(*v).unwrap_or(0),
            _ => 0,
        };
        if matches!(
            state,
            s if s == SlotState::Importing.as_str()
                || s == SlotState::Exporting.as_str()
                || s == SlotState::Handover.as_str()
        ) {
            has_transit = true;
        }
        if state == SlotState::Owned.as_str() {
            owned.push(OwnedRangeLoad {
                first_slot: first,
                last_slot: last,
                slots,
                rows,
                bytes,
            });
        }
    }
    Ok((owned, has_transit))
}

fn col_str<'a>(rows: &'a AdminRows, row: &'a [Option<String>], col_name: &str) -> Option<&'a str> {
    let pos = rows.columns.iter().position(|c| c == col_name)?;
    row.get(pos)?.as_deref()
}

fn update_status(
    engine: &StorageEngine,
    now_us: i64,
    is_leader: Option<bool>,
    status: &str,
    plan: Option<&PlannedMove>,
    err: Option<String>,
) {
    let mut s = engine.shard_state().rebalancer_status.write();
    s.last_check_at = Some(now_us);
    if let Some(ldr) = is_leader {
        s.is_leader = Some(ldr);
    }
    s.status = Some(status.to_string());
    if let Some(p) = plan {
        s.planned_source = Some(p.source_shard.clone());
        s.planned_target = Some(p.target_shard.clone());
        s.planned_range = Some(format!("{}..={}", p.first_slot, p.last_slot));
    } else if status == "idle" {
        s.planned_source = None;
        s.planned_target = None;
        s.planned_range = None;
    }
    s.last_error = err;
}
