//! Node, shard, and cluster identity (`NANO-NODE.json`, `shard:identity`),
//! atomic `IdentityCell` state, capability reporting, `/ready` & `/health` JSON,
//! and `hdb_wait_for_position`.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::RwLock;
use rocksdb::{WriteBatch, WriteOptions};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::hash::hash_name;
use super::map::{read_map_from_db, ShardMap, ShardMapHolder, ShardMapView, SlotState, SHARD_MAP_KEY};
use crate::config::ShardConfig;
use crate::sql::logical_plan::LogicalExpr;
use crate::sql::Evaluator;
use crate::standby_posture::{current_sequence, format_lsn, replay_sequence};
use crate::storage::StorageEngine;
use crate::{Error, Result, Tuple, Value};

/// Node-local identity file stored in `data_dir` (mode `0600`, never copied to standbys).
pub const NODE_IDENTITY_FILE: &str = "NANO-NODE.json";

/// Replicated cluster & shard identity key in RocksDB (`KeyClass::ShardState`).
pub const SHARD_IDENTITY_KEY: &[u8] = b"shard:identity";

/// How `cluster_id` in `shard:identity` was established.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterIdOrigin {
    Init,
    Generated,
    Joined,
}

impl ClusterIdOrigin {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Init => "init",
            Self::Generated => "generated",
            Self::Joined => "joined",
        }
    }
}

/// JSON payload of `NANO-NODE.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeIdentityRecord {
    pub format: u32,
    pub node_id: Uuid,
}

/// JSON payload of `shard:identity` in RocksDB.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardIdentityRecord {
    pub format: u32,
    pub cluster_id: String,
    pub cluster_id_origin: ClusterIdOrigin,
    pub shard_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard_id_set_at: Option<i64>,
}

impl ShardIdentityRecord {
    pub fn new_generated() -> Self {
        Self {
            format: 1,
            cluster_id: Uuid::new_v4().to_string(),
            cluster_id_origin: ClusterIdOrigin::Generated,
            shard_id: String::new(),
            shard_id_set_at: None,
        }
    }
}

/// Validate `shard_id` syntax (`1..=63` ASCII bytes of `[A-Za-z0-9_.-]`).
pub fn validate_shard_id(shard_id: &str) -> Result<()> {
    if shard_id.is_empty()
        || shard_id.len() > 63
        || !shard_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    {
        return Err(Error::sql_state(
            "22023",
            format!("invalid shard id {shard_id:?}; expected 1 to 63 characters of [A-Za-z0-9_.-]"),
        ));
    }
    Ok(())
}

/// Read `NANO-NODE.json` from `data_dir` if present.
pub fn read_node_identity_file(data_dir: &Path) -> Result<Option<Uuid>> {
    let path = data_dir.join(NODE_IDENTITY_FILE);
    match std::fs::read(&path) {
        Ok(bytes) => {
            let rec: NodeIdentityRecord = serde_json::from_slice(&bytes)
                .map_err(|e| Error::storage(format!("{} is malformed: {e}", path.display())))?;
            if rec.format != 1 || rec.node_id.is_nil() {
                return Err(Error::storage(format!(
                    "{} has invalid format or nil node_id",
                    path.display()
                )));
            }
            Ok(Some(rec.node_id))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::Io(e)),
    }
}

/// Atomically write `NANO-NODE.json` with `0600` permissions (`temp` + `fsync` + `rename`).
pub fn write_node_identity_file(data_dir: &Path, node_id: Uuid) -> Result<()> {
    let target = data_dir.join(NODE_IDENTITY_FILE);
    let nonce: u64 = rand::random();
    let tmp = data_dir.join(format!(".{NODE_IDENTITY_FILE}.tmp.{}.{nonce:016x}", std::process::id()));
    let payload = serde_json::to_vec_pretty(&NodeIdentityRecord { format: 1, node_id })
        .map_err(|e| Error::storage(format!("serialize {NODE_IDENTITY_FILE}: {e}")))?;

    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(&tmp)?;
    file.write_all(&payload)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    drop(file);

    if let Err(e) = std::fs::rename(&tmp, &target) {
        let _ = std::fs::remove_file(&tmp);
        return Err(Error::Io(e));
    }
    if let Ok(dir_handle) = std::fs::File::open(data_dir) {
        let _ = dir_handle.sync_all();
    }
    Ok(())
}

/// Read `shard:identity` from raw RocksDB.
pub fn read_shard_identity_from_db(db: &rocksdb::DB) -> Result<Option<ShardIdentityRecord>> {
    match db
        .get(SHARD_IDENTITY_KEY)
        .map_err(|e| Error::storage(format!("shard identity read failed: {e}")))?
    {
        Some(bytes) => {
            let rec: ShardIdentityRecord =
                serde_json::from_slice(&bytes).map_err(|e| Error::storage(format!("shard identity decode: {e}")))?;
            if rec.format != 1 {
                return Err(Error::storage(format!(
                    "unsupported shard identity format {}",
                    rec.format
                )));
            }
            Ok(Some(rec))
        }
        None => Ok(None),
    }
}

/// Role code stored atomically in [`ShardEngineState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RoleCode {
    Standalone = 0,
    Primary = 1,
    Standby = 2,
}

impl RoleCode {
    pub const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Primary,
            2 => Self::Standby,
            _ => Self::Standalone,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::Primary => "primary",
            Self::Standby => "standby",
        }
    }
}

/// Per-engine lock-free-style shard state (`IdentityCell` + `ShardMapHolder` + reloadable settings).
pub struct ShardEngineState {
    pub node_id: RwLock<Uuid>,
    pub identity: RwLock<ShardIdentityRecord>,
    pub is_sharded: AtomicBool,
    pub shard_map_version: AtomicU64,
    pub authority_epoch: AtomicU64,
    pub role_code: AtomicU8,
    pub writable: AtomicBool,
    pub last_refresh_secs: AtomicU64,
    pub mysql_listener_active: AtomicBool,
    pub move_listener_active: AtomicBool,
    pub move_tls_enabled: AtomicBool,
    pub move_listen_addr: RwLock<Option<String>>,
    pub bound_move_addr: RwLock<Option<std::net::SocketAddr>>,
    pub move_token_file: RwLock<Option<PathBuf>>,
    pub move_tls_cert_path: RwLock<Option<PathBuf>>,
    pub move_tls_key_path: RwLock<Option<PathBuf>>,
    pub move_tls_ca_path: RwLock<Option<PathBuf>>,
    pub max_concurrent_moves: AtomicU64,
    pub drop_retention_secs: AtomicU64,
    pub move_batch_rows: AtomicU64,
    pub verify_write_groups: AtomicBool,
    pub move_copy_rate: AtomicU64,
    pub rebalancer_enabled: AtomicBool,
    pub rebalance_interval_secs: AtomicU64,
    pub rebalance_imbalance_percent: AtomicU8,
    pub rebalance_max_batch_slots: AtomicU64,
    pub rebalance_metric: RwLock<String>,
    pub peers: RwLock<Vec<crate::config::ShardPeerConfig>>,
    pub dirty_seq: AtomicU64,
    pub move_runtime: parking_lot::Mutex<Option<Arc<super::moves::MoveRuntime>>>,
    pub rebalancer_status: RwLock<super::rebalance::RebalancerStatusSnapshot>,
    pub rebalancer_runtime: parking_lot::Mutex<Option<Arc<super::rebalance::RebalancerRuntime>>>,
    pub guard_constructions: AtomicU64,
    pub map: ShardMapHolder,
}

impl Default for ShardEngineState {
    fn default() -> Self {
        Self::new_in_memory(&ShardConfig::default())
    }
}

impl std::fmt::Debug for ShardEngineState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardEngineState")
            .field("is_sharded", &self.is_sharded.load(Ordering::Relaxed))
            .field("shard_map_version", &self.shard_map_version.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl ShardEngineState {
    pub fn new_in_memory(cfg: &ShardConfig) -> Self {
        let node_id = cfg
            .node_id
            .as_deref()
            .and_then(|s| Uuid::parse_str(s.trim()).ok())
            .unwrap_or_else(Uuid::new_v4);
        let mut ident = ShardIdentityRecord::new_generated();
        if let Some(ref cid) = cfg.cluster_id {
            if let Ok(parsed) = Uuid::parse_str(cid.trim()) {
                ident.cluster_id = parsed.to_string();
                ident.cluster_id_origin = ClusterIdOrigin::Init;
            }
        }
        if let Some(ref sid) = cfg.shard_id {
            if !sid.is_empty() {
                ident.shard_id = sid.clone();
                ident.shard_id_set_at = Some(now_unix_secs() as i64);
            }
        }
        let is_sharded = !ident.shard_id.is_empty();
        Self {
            node_id: RwLock::new(node_id),
            identity: RwLock::new(ident),
            is_sharded: AtomicBool::new(is_sharded),
            shard_map_version: AtomicU64::new(0),
            authority_epoch: AtomicU64::new(1),
            role_code: AtomicU8::new(RoleCode::Standalone as u8),
            // Sharded node with map version 0 is not writable until map is set.
            writable: AtomicBool::new(!is_sharded),
            last_refresh_secs: AtomicU64::new(now_unix_secs()),
            mysql_listener_active: AtomicBool::new(false),
            move_listener_active: AtomicBool::new(cfg.move_listen.is_some()),
            move_tls_enabled: AtomicBool::new(cfg.move_tls_enabled),
            move_listen_addr: RwLock::new(cfg.move_listen.clone()),
            bound_move_addr: RwLock::new(None),
            move_token_file: RwLock::new(cfg.move_token_file.clone()),
            move_tls_cert_path: RwLock::new(cfg.move_tls_cert_path.clone()),
            move_tls_key_path: RwLock::new(cfg.move_tls_key_path.clone()),
            move_tls_ca_path: RwLock::new(cfg.move_tls_ca_path.clone()),
            max_concurrent_moves: AtomicU64::new(cfg.max_concurrent_moves.max(1) as u64),
            drop_retention_secs: AtomicU64::new(cfg.drop_retention_secs),
            move_batch_rows: AtomicU64::new(cfg.move_batch_rows.max(1) as u64),
            verify_write_groups: AtomicBool::new(cfg.verify_write_groups || cfg!(test)),
            move_copy_rate: AtomicU64::new(cfg.move_copy_rate),
            rebalancer_enabled: AtomicBool::new(cfg.rebalancer_enabled),
            rebalance_interval_secs: AtomicU64::new(cfg.rebalance_interval_secs.max(1)),
            rebalance_imbalance_percent: AtomicU8::new(cfg.rebalance_imbalance_percent.clamp(1, 100)),
            rebalance_max_batch_slots: AtomicU64::new(u64::from(cfg.rebalance_max_batch_slots.max(1))),
            rebalance_metric: RwLock::new(cfg.rebalance_metric.to_ascii_lowercase()),
            peers: RwLock::new(cfg.peers.clone()),
            dirty_seq: AtomicU64::new(0),
            move_runtime: parking_lot::Mutex::new(None),
            rebalancer_status: RwLock::new(super::rebalance::RebalancerStatusSnapshot::default()),
            rebalancer_runtime: parking_lot::Mutex::new(None),
            guard_constructions: AtomicU64::new(0),
            map: ShardMapHolder::new(),
        }
    }

    /// Ultra-fast check used on every statement hot path (`O(1)`, single relaxed load).
    #[inline]
    pub fn is_sharded_node(&self) -> bool {
        self.is_sharded.load(Ordering::Acquire)
    }

    /// Actual bound `SocketAddr` of the `NSHRD001` move listener, when active.
    pub fn bound_move_addr(&self) -> Option<std::net::SocketAddr> {
        *self.bound_move_addr.read()
    }

    /// Stop any background `MoveRuntime` and `RebalancerRuntime` cleanly before engine shutdown.
    pub fn stop_runtimes(&self) {
        if let Some(reb) = self.rebalancer_runtime.lock().take() {
            reb.stop();
        }
        if let Some(rt) = self.move_runtime.lock().take() {
            rt.stop();
        }
        self.move_listener_active.store(false, Ordering::Release);
    }

    /// Update live reloadable `[shard]` settings without restarting.
    pub fn apply_reloadable_config(&self, cfg: &ShardConfig) {
        self.move_copy_rate.store(cfg.move_copy_rate, Ordering::Release);
        self.verify_write_groups
            .store(cfg.verify_write_groups, Ordering::Release);
        self.rebalancer_enabled.store(cfg.rebalancer_enabled, Ordering::Release);
        self.rebalance_interval_secs
            .store(cfg.rebalance_interval_secs.max(1), Ordering::Release);
        self.rebalance_imbalance_percent
            .store(cfg.rebalance_imbalance_percent.clamp(1, 100), Ordering::Release);
        self.rebalance_max_batch_slots
            .store(u64::from(cfg.rebalance_max_batch_slots.max(1)), Ordering::Release);
        *self.rebalance_metric.write() = cfg.rebalance_metric.to_ascii_lowercase();
    }

    /// Publish a new `ShardMap` into `ShardMapHolder` and refresh `IdentityCell` atomics.
    pub fn publish_map(&self, engine: &StorageEngine, map: ShardMap) -> Arc<ShardMapView> {
        let view = self.map.publish(map);
        self.shard_map_version.store(view.version, Ordering::Release);
        engine.bump_generic_mutation_generation();
        self.refresh_posture(engine);
        view
    }

    /// Recompute `role_code`, `authority_epoch`, and `writable` atomics from live engine/HA state.
    pub fn refresh_posture(&self, engine: &StorageEngine) {
        let epoch = engine.replication_epoch();
        self.authority_epoch.store(epoch, Ordering::Release);

        let role = derive_role_code(engine);
        self.role_code.store(role as u8, Ordering::Release);

        let is_sharded = self.is_sharded.load(Ordering::Acquire);
        let map_view = self.map.load();
        let map_ready = !is_sharded || (map_view.version > 0 && map_view.confirmed);

        let ha_ro = {
            #[cfg(feature = "ha-tier1")]
            {
                crate::replication::ha_state::ha_state().is_read_only()
            }
            #[cfg(not(feature = "ha-tier1"))]
            {
                false
            }
        };

        let is_writable = matches!(role, RoleCode::Primary | RoleCode::Standalone)
            && engine.write_gate().is_open()
            && !engine.write_gate().is_fenced()
            && !engine.is_physical_standby()
            && !ha_ro
            && map_ready;

        self.writable.store(is_writable, Ordering::Release);
        self.last_refresh_secs.store(now_unix_secs(), Ordering::Relaxed);
    }

    /// Fast periodic refresh (re-derives once per second if missed by a call site).
    #[inline]
    pub fn refresh_if_stale(&self, engine: &StorageEngine) {
        let now = now_unix_secs();
        let prev = self.last_refresh_secs.load(Ordering::Relaxed);
        if now != prev {
            self.refresh_posture(engine);
        }
    }
}

fn derive_role_code(engine: &StorageEngine) -> RoleCode {
    if engine.is_physical_standby() {
        return RoleCode::Standby;
    }
    #[cfg(feature = "ha-tier1")]
    {
        use crate::replication::ha_state::{ha_state, HARole};
        match ha_state().get_role() {
            HARole::Primary => return RoleCode::Primary,
            HARole::Standby => return RoleCode::Standby,
            HARole::Standalone => {}
        }
    }
    match engine.config().replication.role.to_ascii_lowercase().as_str() {
        "primary" => RoleCode::Primary,
        "standby" => RoleCode::Standby,
        _ => RoleCode::Standalone,
    }
}

/// Initialize `NANO-NODE.json`, `shard:identity`, and `shard:map` when `StorageEngine` opens.
/// Enforces startup invariants against `[shard]` / `[replication]` config and recovers any
/// crashed `handover` range back to `exporting` before connections are accepted.
pub fn init_engine_shard_state(engine: &StorageEngine, writes: bool) -> Result<()> {
    let cfg = &engine.config().shard;
    cfg.validate()?;

    let configured_node_id: Option<Uuid> = match cfg.node_id.as_deref().or(engine
        .config()
        .replication
        .node_id
        .as_deref())
    {
        Some(s) if !s.trim().is_empty() => Some(
            Uuid::parse_str(s.trim())
                .map_err(|e| Error::config(format!("configured node_id {s:?} is not a valid UUID: {e}")))?,
        ),
        _ => None,
    };

    // 1. Node identity (`NANO-NODE.json`, local to this data directory)
    let write_local_node_file = (writes || engine.is_physical_standby()) && !engine.is_in_memory();
    let node_id = if let Some(data_dir) = engine.data_dir() {
        match (read_node_identity_file(data_dir)?, configured_node_id) {
            (Some(disk_id), Some(cfg_id)) => {
                if disk_id != cfg_id {
                    return Err(Error::config(format!(
                        "configured node_id {cfg_id} disagrees with {NODE_IDENTITY_FILE} ({disk_id}) in {}",
                        data_dir.display()
                    )));
                }
                disk_id
            }
            (Some(disk_id), None) => disk_id,
            (None, Some(cfg_id)) => {
                if write_local_node_file {
                    write_node_identity_file(data_dir, cfg_id)?;
                }
                cfg_id
            }
            (None, None) => {
                let generated = {
                    #[cfg(feature = "ha-tier1")]
                    {
                        use crate::replication::ha_state::{ha_state, HARole};
                        let st = ha_state();
                        if st.get_role() != HARole::Standalone {
                            st.get_config()
                                .map(|c| c.node_id)
                                .filter(|id| !id.is_nil())
                                .unwrap_or_else(Uuid::new_v4)
                        } else {
                            Uuid::new_v4()
                        }
                    }
                    #[cfg(not(feature = "ha-tier1"))]
                    {
                        Uuid::new_v4()
                    }
                };
                if write_local_node_file {
                    write_node_identity_file(data_dir, generated)?;
                }
                generated
            }
        }
    } else {
        configured_node_id.unwrap_or_else(Uuid::new_v4)
    };
    *engine.shard_state().node_id.write() = node_id;

    // 2. Replicated `shard:identity`
    let stored_ident = read_shard_identity_from_db(engine.db().as_ref())?;
    let effective_ident = match stored_ident {
        Some(mut rec) => {
            if let Some(ref cfg_cid) = cfg.cluster_id {
                let normalized_cid = Uuid::parse_str(cfg_cid.trim())
                    .map_err(|e| Error::config(format!("shard.cluster_id {cfg_cid:?} invalid: {e}")))?
                    .to_string();
                if rec.cluster_id != normalized_cid {
                    return Err(Error::config(format!(
                        "configured shard.cluster_id {normalized_cid} disagrees with stored shard:identity ({})",
                        rec.cluster_id
                    )));
                }
            }
            if let Some(ref cfg_sid) = cfg.shard_id {
                if !cfg_sid.is_empty() {
                    validate_shard_id(cfg_sid)?;
                    if !rec.shard_id.is_empty() && rec.shard_id != *cfg_sid {
                        return Err(Error::config(format!(
                            "configured shard.shard_id {:?} disagrees with stored shard:identity ({:?})",
                            cfg_sid, rec.shard_id
                        )));
                    }
                    if rec.shard_id.is_empty() && writes {
                        rec.shard_id = cfg_sid.clone();
                        rec.shard_id_set_at = Some(now_unix_secs() as i64);
                        write_identity_record(engine, &rec)?;
                    }
                }
            }
            rec
        }
        None => {
            let mut rec = match &cfg.cluster_id {
                Some(cid) => {
                    let parsed = Uuid::parse_str(cid.trim())
                        .map_err(|e| Error::config(format!("shard.cluster_id {cid:?} invalid: {e}")))?;
                    ShardIdentityRecord {
                        format: 1,
                        cluster_id: parsed.to_string(),
                        cluster_id_origin: ClusterIdOrigin::Init,
                        shard_id: String::new(),
                        shard_id_set_at: None,
                    }
                }
                None if writes => {
                    let gen = ShardIdentityRecord::new_generated();
                    if !engine.is_in_memory() {
                        tracing::warn!(
                            "shard: initialized unclustered data directory with generated cluster_id {}",
                            gen.cluster_id
                        );
                    }
                    gen
                }
                None => ShardIdentityRecord {
                    format: 1,
                    cluster_id: String::new(),
                    cluster_id_origin: ClusterIdOrigin::Generated,
                    shard_id: String::new(),
                    shard_id_set_at: None,
                },
            };
            if let Some(ref sid) = cfg.shard_id {
                if !sid.is_empty() {
                    validate_shard_id(sid)?;
                    rec.shard_id = sid.clone();
                    rec.shard_id_set_at = Some(now_unix_secs() as i64);
                }
            }
            if writes && !engine.is_in_memory() {
                write_identity_record(engine, &rec)?;
            }
            rec
        }
    };

    let is_sharded = !effective_ident.shard_id.is_empty();
    *engine.shard_state().identity.write() = effective_ident;
    engine.shard_state().is_sharded.store(is_sharded, Ordering::Release);

    // 3. Replicated `shard:map` + `shard:dirty:` seq seed + crash recovery of `handover` -> `exporting` (§12.8)
    let max_dirty = super::moves::records::max_dirty_sequence_in_db(engine.db().as_ref())?;
    engine.shard_state().dirty_seq.store(max_dirty, Ordering::Release);

    if let Some(mut map) = read_map_from_db(engine.db().as_ref())? {
        let had_handover = map.ranges.iter().any(|r| r.state == SlotState::Handover);
        if writes && had_handover {
            for r in &mut map.ranges {
                if r.state == SlotState::Handover {
                    r.state = SlotState::Exporting;
                }
            }
            map.normalize_and_validate()?;
            let encoded = map.encode()?;
            let mut batch = WriteBatch::default();
            batch.put(SHARD_MAP_KEY, &encoded);
            if let Ok(move_recs) = super::moves::records::list_move_records(engine.db().as_ref()) {
                for mut mrec in move_recs {
                    if mrec.side == super::moves::MoveSide::Source && mrec.state == super::moves::MoveState::Handover {
                        mrec.state = super::moves::MoveState::Exporting;
                        mrec.updated_at = now_unix_micros();
                        if let Ok(enc_m) = mrec.encode() {
                            batch.put(super::moves::records::move_record_key(mrec.move_id), enc_m);
                        }
                    }
                }
            }
            let mut opts = WriteOptions::default();
            if !engine.is_in_memory() {
                opts.set_sync(true);
            }
            engine.write_gate().write(engine.db().as_ref(), batch, Some(&opts))?;
        }
        engine.shard_state().publish_map(engine, map);
    } else {
        engine.shard_state().refresh_posture(engine);
    }

    Ok(())
}

/// Reload `shard:identity` and `shard:map` on a physical standby after WAL batch apply.
pub fn reload_engine_shard_state(engine: &StorageEngine) -> Result<()> {
    if let Some(rec) = read_shard_identity_from_db(engine.db().as_ref())? {
        let is_sharded = !rec.shard_id.is_empty();
        *engine.shard_state().identity.write() = rec;
        engine.shard_state().is_sharded.store(is_sharded, Ordering::Release);
    }
    match read_map_from_db(engine.db().as_ref())? {
        Some(map) => {
            engine.shard_state().publish_map(engine, map);
        }
        None => {
            engine.shard_state().publish_map(engine, ShardMap::default());
        }
    }
    Ok(())
}

/// Durably write `ShardIdentityRecord` to `shard:identity` with sync WAL and standby wait.
pub fn write_identity_record(engine: &StorageEngine, record: &ShardIdentityRecord) -> Result<()> {
    let bytes =
        serde_json::to_vec(record).map_err(|e| Error::storage(format!("shard identity serialize error: {e}")))?;
    let mut batch = WriteBatch::default();
    batch.put(SHARD_IDENTITY_KEY, &bytes);
    let mut opts = WriteOptions::default();
    if !engine.is_in_memory() {
        opts.set_sync(true);
    }
    engine.write_gate().write(engine.db().as_ref(), batch, Some(&opts))?;
    crate::storage::replication_wait::wait(crate::storage::replication_wait::barrier(engine.db().as_ref()));
    let is_sharded = !record.shard_id.is_empty();
    *engine.shard_state().identity.write() = record.clone();
    engine.shard_state().is_sharded.store(is_sharded, Ordering::Release);
    engine.shard_state().refresh_posture(engine);
    Ok(())
}

/// Snapshot of all reported node identity fields (used by `hdb_shard_identity`, `/ready`, `/health`,
/// and PostgreSQL `ParameterStatus`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentitySnapshot {
    pub cluster_id: String,
    pub shard_id: String,
    pub node_id: String,
    pub role: &'static str,
    pub authority_epoch: u64,
    pub writable: bool,
    pub commit_position: String,
    pub shard_map_version: u64,
    pub map_confirmed: bool,
    pub capabilities: Vec<String>,
    pub sync_state: String,
    pub min_acks: u32,
}

/// Build the ordered capability list per Section 6.4 (+ `reference_broadcast_v1` for Design B).
pub fn capabilities_for_engine(engine: &StorageEngine) -> Vec<String> {
    let st = engine.shard_state();
    let mut caps = Vec::with_capacity(12);
    caps.push("pgwire3".to_string());
    if st.mysql_listener_active.load(Ordering::Relaxed) {
        caps.push("mysql41".to_string());
    }
    caps.push(hash_name().to_string());
    caps.push("shard_ownership_v1".to_string());
    caps.push("shard_pins_v1".to_string());
    if st.move_listener_active.load(Ordering::Relaxed) || engine.config().shard.move_listen.is_some() {
        caps.push("range_export_v1".to_string());
    }
    #[cfg(feature = "ha-tier1")]
    {
        caps.push("epoch_fencing_v1".to_string());
    }
    caps.push("causal_wait_v1".to_string());
    caps.push("row_security".to_string());
    caps.push("branches".to_string());
    caps.push("time_travel".to_string());
    caps.push("reference_broadcast_v1".to_string());
    caps
}

/// Read a consistent `IdentitySnapshot` for `engine`.
pub fn snapshot_identity(engine: &StorageEngine) -> IdentitySnapshot {
    let st = engine.shard_state();
    st.refresh_posture(engine);

    let ident = st.identity.read().clone();
    let node_id = st.node_id.read().to_string();
    let role = RoleCode::from_u8(st.role_code.load(Ordering::Acquire)).as_str();
    let authority_epoch = st.authority_epoch.load(Ordering::Acquire);
    let writable = st.writable.load(Ordering::Acquire);
    let map_view = st.map.load();

    let seq = if role == "standby" {
        replay_sequence(Some(engine)).unwrap_or_else(|| current_sequence(Some(engine)))
    } else {
        current_sequence(Some(engine))
    };
    let commit_position = format_lsn(seq);

    let (sync_state, min_acks) = {
        #[cfg(feature = "ha-tier1")]
        {
            match crate::replication::ha_state::ha_state().get_config() {
                Some(ha_cfg) => (
                    ha_cfg.sync_mode.as_str().to_string(),
                    u32::try_from(ha_cfg.min_acks).unwrap_or(u32::MAX),
                ),
                None => (
                    engine.config().replication.sync_mode.to_ascii_lowercase(),
                    u32::try_from(engine.config().replication.min_acks).unwrap_or(u32::MAX),
                ),
            }
        }
        #[cfg(not(feature = "ha-tier1"))]
        {
            (
                engine.config().replication.sync_mode.to_ascii_lowercase(),
                u32::try_from(engine.config().replication.min_acks).unwrap_or(u32::MAX),
            )
        }
    };

    IdentitySnapshot {
        cluster_id: ident.cluster_id,
        shard_id: ident.shard_id,
        node_id,
        role,
        authority_epoch,
        writable,
        commit_position,
        shard_map_version: map_view.version,
        map_confirmed: map_view.confirmed,
        capabilities: capabilities_for_engine(engine),
        sync_state,
        min_acks,
    }
}

/// Build the `identity` JSON object included in `/ready` and `/health`.
pub fn identity_json(engine: &StorageEngine) -> serde_json::Value {
    let snap = snapshot_identity(engine);
    identity_json_from_snapshot(&snap)
}

/// Convert an [`IdentitySnapshot`] into the `/ready` & `/health` `identity` JSON object.
pub fn identity_json_from_snapshot(snap: &IdentitySnapshot) -> serde_json::Value {
    serde_json::json!({
        "cluster_id": snap.cluster_id,
        "shard_id": snap.shard_id,
        "node_id": snap.node_id,
        "role": snap.role,
        "authority_epoch": snap.authority_epoch,
        "writable": snap.writable,
        "commit_position": snap.commit_position,
        "shard_map_version": snap.shard_map_version,
        "capabilities": snap.capabilities,
    })
}

impl crate::EmbeddedDatabase {
    /// Snapshot this database handle's cluster/shard/node identity and capabilities.
    pub fn shard_identity_snapshot(&self) -> IdentitySnapshot {
        snapshot_identity(&self.storage)
    }

    /// Build the `/ready` & `/health` `identity` JSON block for this database handle.
    pub fn shard_identity_json(&self) -> serde_json::Value {
        identity_json(&self.storage)
    }
}

/// Parse a PostgreSQL LSN string (`"HI/LO"` hex) or plain decimal sequence number into `u64`.
pub fn parse_lsn_or_sequence(text: &str) -> Result<u64> {
    let trimmed = text.trim();
    if let Some((hi_str, lo_str)) = trimmed.split_once('/') {
        let hi = u64::from_str_radix(hi_str.trim(), 16).map_err(|_| {
            Error::sql_state(
                "22P02",
                format!("invalid LSN position {trimmed:?}; expected 'HI/LO' hex or sequence integer"),
            )
        })?;
        let lo = u64::from_str_radix(lo_str.trim(), 16).map_err(|_| {
            Error::sql_state(
                "22P02",
                format!("invalid LSN position {trimmed:?}; expected 'HI/LO' hex or sequence integer"),
            )
        })?;
        if lo > u64::from(u32::MAX) || hi > u64::from(u32::MAX) {
            return Err(Error::sql_state(
                "22P02",
                format!("LSN component out of 32-bit range in {trimmed:?}"),
            ));
        }
        return Ok((hi << 32) | lo);
    }
    trimmed.parse::<u64>().map_err(|_| {
        Error::sql_state(
            "22P02",
            format!("invalid position {trimmed:?}; expected 'HI/LO' LSN or unsigned integer"),
        )
    })
}

/// Block until the engine's applied/current WAL sequence reaches `target_pos`
/// or `timeout_ms` elapses (`false` on timeout; `57014` if session is cancelled).
pub fn wait_for_position(engine: &StorageEngine, pos_text: &str, timeout_ms: i64) -> Result<bool> {
    if timeout_ms < 0 {
        return Err(Error::sql_state(
            "22023",
            format!("timeout_ms in hdb_wait_for_position must be >= 0, got {timeout_ms}"),
        ));
    }
    let target = parse_lsn_or_sequence(pos_text)?;
    let deadline = Instant::now() + Duration::from_millis(timeout_ms as u64);

    let observed = || -> u64 {
        if engine.is_physical_standby() {
            replay_sequence(Some(engine)).unwrap_or(0)
        } else {
            current_sequence(Some(engine))
        }
    };

    loop {
        if observed() >= target {
            return Ok(true);
        }
        if let Some(scoped) = crate::session_scoped_state_tls() {
            if scoped.take_cancel_request() {
                return Err(Error::query_cancelled("canceling statement due to user request"));
            }
        }
        let now = Instant::now();
        if now >= deadline {
            return Ok(false);
        }
        let remaining = deadline.saturating_duration_since(now);
        std::thread::sleep(remaining.min(Duration::from_millis(5)));
    }
}

/// Evaluate `hdb_wait_for_position(pos_text, timeout_ms)`.
pub(crate) fn eval_wait_for_position(evaluator: &Evaluator, args: &[LogicalExpr], tuple: &Tuple) -> Result<Value> {
    let [pos_expr, timeout_expr] = args else {
        return Err(Error::sql_state(
            "42883",
            "function hdb_wait_for_position(text, integer) requires 2 arguments",
        ));
    };
    let pos_val = evaluator.evaluate(pos_expr, tuple)?;
    let timeout_val = evaluator.evaluate(timeout_expr, tuple)?;
    if matches!(pos_val, Value::Null) || matches!(timeout_val, Value::Null) {
        return Ok(Value::Null);
    }
    let pos_text = match pos_val {
        Value::String(s) => s,
        other => other.to_string(),
    };
    let timeout_ms = match timeout_val {
        Value::Int2(i) => i64::from(i),
        Value::Int4(i) => i64::from(i),
        Value::Int8(i) => i,
        Value::String(s) => s.trim().parse::<i64>().map_err(|_| {
            Error::sql_state(
                "22P02",
                format!("invalid integer timeout {s:?} for hdb_wait_for_position"),
            )
        })?,
        other => {
            return Err(Error::sql_state(
                "42883",
                format!(
                    "function hdb_wait_for_position(text, {}) does not exist",
                    other.data_type()
                ),
            ))
        }
    };
    let Some(engine) = crate::sql::sequences::current_engine() else {
        return Err(Error::sql_state(
            "55000",
            "hdb_wait_for_position requires an attached storage engine",
        ));
    };
    wait_for_position(&engine, &pos_text, timeout_ms).map(Value::Boolean)
}

pub(crate) fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub(crate) fn now_unix_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}
