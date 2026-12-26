//! Online slot-range move runtime (`MoveRuntime`):
//! - `move_listen` TCP/TLS server speaking `NSHRD001`
//! - Target background copy + delta catch-up + prepare + take-over worker
//! - Source `EXPORT ... FINALIZE` freeze/handover barrier coordinator
//! - `ABORT`, in-doubt `FORCE`, and `DROP SHARD RANGE` retained-row cleanup

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

use super::apply::{
    apply_imported_delete, apply_imported_upsert, compute_range_verify_digests, export_sharded_schemas,
    find_live_row_by_pk, purge_range_rows, scan_range_copy_batch, sharded_storage_tables,
    verify_or_create_target_schemas,
};
use super::records::{
    collect_all_dirty_keys, count_dirty_records, delete_dirty_records_through, list_move_records, move_record_key,
    read_move_record, scan_dirty_records, write_move_record, MoveRecord, MoveSide, MoveState,
};
use super::wire::{
    read_move_token, read_request, read_response, verify_move_token, write_frame, MoveRequest, MoveResponse,
};
use crate::shard::guard::slot_for_tuple;
use crate::shard::identity::{now_unix_micros, snapshot_identity};
use crate::shard::map::{install_map_with_extra, ShardMap, SlotRange, SlotState};
use crate::shard::physical_tls::{
    endpoint_host, remote_transport_allowed, ReplicationClientTls, ReplicationServerTls, ReplicationStream,
};
use crate::standby_posture::{current_sequence, format_lsn};
use crate::storage::shard_catalog::{self, TableShardClass};
use crate::storage::StorageEngine;
use crate::{Error, Result, Tuple};

/// Outcome returned by `EXPORT SHARD RANGE ... FINALIZE`.
#[derive(Debug, Clone)]
pub struct FinalizeSummary {
    pub move_id: Uuid,
    pub first_slot: u16,
    pub last_slot: u16,
    pub handover_position: String,
    pub shard_map_version: u64,
    pub target_shard_id: String,
    pub freeze_ms: i64,
    pub no_server_ms: i64,
}

#[derive(Debug, Clone)]
struct HandoverPlan {
    requested_version: Option<u64>,
    require_verify: bool,
    freeze_started_at: Instant,
    handover_position: u64,
}

#[derive(Debug)]
struct ActiveMoveSlot {
    target_catching_up: bool,
    target_map_version: u64,
    last_poll_at: Option<Instant>,
    handover: Option<HandoverPlan>,
    committed_at: Option<Instant>,
    committed_summary: Option<FinalizeSummary>,
    failed_reason: Option<String>,
    done_received: bool,
}

struct HandoverSync {
    state: Mutex<HashMap<Uuid, ActiveMoveSlot>>,
    cv: Condvar,
}

impl HandoverSync {
    fn new() -> Self {
        Self {
            state: Mutex::new(HashMap::new()),
            cv: Condvar::new(),
        }
    }
}

/// Dedicated runtime hosting the `NSHRD001` listener and background target move workers
/// for one `StorageEngine`.
pub struct MoveRuntime {
    shutdown: Arc<AtomicBool>,
    handle: tokio::runtime::Handle,
    sync: Arc<HandoverSync>,
    active_target_workers: Mutex<HashMap<Uuid, Arc<AtomicBool>>>,
    join_handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl std::fmt::Debug for MoveRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MoveRuntime")
            .field("shutdown", &self.shutdown.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl MoveRuntime {
    /// Ensure a `MoveRuntime` is running on `engine` (starting the `move_listen` TCP server
    /// if configured and not yet bound, and resuming any in-progress target moves).
    pub fn ensure_started(engine: &Arc<StorageEngine>) -> Result<Arc<Self>> {
        let st = engine.shard_state();
        {
            let guard = st.move_runtime.lock();
            if let Some(ref existing) = *guard {
                return Ok(Arc::clone(existing));
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| Error::io(format!("failed to build shard move runtime: {e}")))?;
        let handle = rt.handle().clone();
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_thread = Arc::clone(&shutdown);
        let sync = Arc::new(HandoverSync::new());

        // Bind `move_listen` synchronously if configured so ephemeral `:0` port is immediately published!
        let listen_cfg = st.move_listen_addr.read().clone();
        let std_listener = if let Some(ref addr_str) = listen_cfg {
            if !addr_str.trim().is_empty() && !engine.is_physical_standby() && engine.write_gate().is_open() {
                let bound = std::net::TcpListener::bind(addr_str.trim())
                    .map_err(|e| Error::config(format!("failed to bind shard move_listen {addr_str:?}: {e}")))?;
                bound
                    .set_nonblocking(true)
                    .map_err(|e| Error::io(format!("move_listen nonblocking failed: {e}")))?;
                let local_addr = bound
                    .local_addr()
                    .map_err(|e| Error::io(format!("move_listen local_addr failed: {e}")))?;
                *st.bound_move_addr.write() = Some(local_addr);
                st.move_listener_active.store(true, Ordering::Release);
                Some(bound)
            } else {
                None
            }
        } else {
            None
        };

        let join = std::thread::Builder::new()
            .name("helios-shard-move".to_string())
            .spawn(move || {
                rt.block_on(async move {
                    while !shutdown_thread.load(Ordering::Acquire) {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                });
            })
            .map_err(|e| Error::io(format!("failed to spawn shard move runtime thread: {e}")))?;

        let runtime = Arc::new(Self {
            shutdown,
            handle,
            sync,
            active_target_workers: Mutex::new(HashMap::new()),
            join_handle: Mutex::new(Some(join)),
        });

        if let Some(std_l) = std_listener {
            let weak_eng = Arc::downgrade(engine);
            let rt_clone = Arc::clone(&runtime);
            runtime.handle.spawn(async move {
                let Ok(listener) = TcpListener::from_std(std_l) else {
                    return;
                };
                serve_move_listener(listener, weak_eng, rt_clone).await;
            });
        }

        {
            let mut guard = st.move_runtime.lock();
            if let Some(ref raced) = *guard {
                runtime.stop();
                return Ok(Arc::clone(raced));
            }
            *guard = Some(Arc::clone(&runtime));
        }

        // Resume any unfinished target moves after restart/promotion.
        if engine.write_gate().is_open() && !engine.is_physical_standby() {
            if let Ok(records) = list_move_records(engine.db().as_ref()) {
                for rec in records {
                    if rec.side == MoveSide::Target
                        && matches!(
                            rec.state,
                            MoveState::Copying | MoveState::CatchingUp | MoveState::Failed | MoveState::Prepared
                        )
                    {
                        runtime.spawn_target_worker(engine, rec.move_id);
                    }
                }
            }
        }

        Ok(runtime)
    }

    /// Stop listener and background workers cleanly.
    pub fn stop(&self) {
        self.shutdown.store(true, Ordering::Release);
        for (_, cancel) in self.active_target_workers.lock().drain() {
            cancel.store(true, Ordering::Release);
        }
        self.sync.cv.notify_all();
        if let Some(jh) = self.join_handle.lock().take() {
            let _ = jh.join();
        }
    }

    pub fn spawn_target_worker(self: &Arc<Self>, engine: &Arc<StorageEngine>, move_id: Uuid) {
        let mut workers = self.active_target_workers.lock();
        if let Some(existing) = workers.get(&move_id) {
            if !existing.load(Ordering::Acquire) {
                return;
            }
        }
        let cancel = Arc::new(AtomicBool::new(false));
        workers.insert(move_id, Arc::clone(&cancel));
        drop(workers);

        let weak_eng = Arc::downgrade(engine);
        let rt_clone = Arc::clone(self);
        self.handle.spawn(async move {
            run_target_move_loop(weak_eng, rt_clone.clone(), move_id, cancel.clone()).await;
            cancel.store(true, Ordering::Release);
            rt_clone.active_target_workers.lock().remove(&move_id);
        });
    }

    pub fn cancel_target_worker(&self, move_id: Uuid) {
        if let Some(cancel) = self.active_target_workers.lock().remove(&move_id) {
            cancel.store(true, Ordering::Release);
        }
    }
}

impl Drop for MoveRuntime {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        for (_, cancel) in self.active_target_workers.lock().drain() {
            cancel.store(true, Ordering::Release);
        }
        self.sync.cv.notify_all();
        if let Some(jh) = self.join_handle.lock().take() {
            let _ = jh.join();
        }
    }
}

// ============================================================================
// Source `move_listen` server
// ============================================================================

async fn serve_move_listener(listener: TcpListener, weak_eng: Weak<StorageEngine>, runtime: Arc<MoveRuntime>) {
    loop {
        if runtime.shutdown.load(Ordering::Acquire) {
            break;
        }
        let accept_res = tokio::time::timeout(Duration::from_millis(100), listener.accept()).await;
        let Ok(Ok((tcp, peer_addr))) = accept_res else {
            let Some(eng) = weak_eng.upgrade() else {
                break;
            };
            if eng.write_gate().is_fenced() || eng.is_physical_standby() {
                eng.shard_state().move_listener_active.store(false, Ordering::Release);
                break;
            }
            continue;
        };
        let Some(eng) = weak_eng.upgrade() else {
            break;
        };
        if eng.write_gate().is_fenced() || eng.is_physical_standby() {
            eng.shard_state().move_listener_active.store(false, Ordering::Release);
            break;
        }
        let rt_conn = Arc::clone(&runtime);
        let weak_conn = Weak::clone(&weak_eng);
        runtime.handle.spawn(async move {
            let _ = tcp.set_nodelay(true);
            let _ = handle_source_stream(tcp, peer_addr, weak_conn, rt_conn).await;
        });
    }
}

async fn wrap_server_stream(
    tcp: TcpStream,
    peer_addr: SocketAddr,
    engine: &StorageEngine,
) -> Result<ReplicationStream> {
    let st = engine.shard_state();
    let tls_enabled = st.move_tls_enabled.load(Ordering::Acquire);
    let allow_insecure = engine.config().shard.allow_insecure_remote;
    if !remote_transport_allowed(&peer_addr, tls_enabled, allow_insecure) {
        return Err(Error::config(
            "refusing non-loopback NSHRD001 connection without TLS or allow_insecure_remote",
        ));
    }
    if tls_enabled {
        let cert_path = st
            .move_tls_cert_path
            .read()
            .clone()
            .ok_or_else(|| Error::config("shard.move_tls_cert_path is required when move_tls_enabled = true"))?;
        let key_path = st
            .move_tls_key_path
            .read()
            .clone()
            .ok_or_else(|| Error::config("shard.move_tls_key_path is required when move_tls_enabled = true"))?;
        let ca_path = st.move_tls_ca_path.read().clone();
        let server_tls = ReplicationServerTls {
            cert_path,
            key_path,
            ca_path,
            post_quantum: true,
        };
        let acceptor = server_tls.acceptor()?;
        let tls_stream = acceptor
            .accept(tcp)
            .await
            .map_err(|e| Error::io(format!("NSHRD001 TLS accept failed: {e}")))?;
        Ok(ReplicationStream::Tls(Box::new(tokio_rustls::TlsStream::Server(
            tls_stream,
        ))))
    } else {
        Ok(ReplicationStream::Plain(tcp))
    }
}

async fn connect_client_stream(endpoint: &str, engine: &StorageEngine) -> Result<ReplicationStream> {
    let tcp = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(endpoint))
        .await
        .map_err(|_| Error::io(format!("timeout connecting to source move endpoint {endpoint}")))?
        .map_err(|e| Error::io(format!("failed to connect to source move endpoint {endpoint}: {e}")))?;
    let _ = tcp.set_nodelay(true);
    let peer_addr = tcp
        .peer_addr()
        .map_err(|e| Error::io(format!("peer_addr failed: {e}")))?;
    let st = engine.shard_state();
    let tls_enabled = st.move_tls_enabled.load(Ordering::Acquire);
    let allow_insecure = engine.config().shard.allow_insecure_remote;
    if !remote_transport_allowed(&peer_addr, tls_enabled, allow_insecure) {
        return Err(Error::config(format!(
            "cannot connect to non-loopback NSHRD001 peer {endpoint} without TLS or allow_insecure_remote"
        )));
    }
    if tls_enabled {
        let ca_path = st.move_tls_ca_path.read().clone();
        let client_id = match (
            st.move_tls_cert_path.read().clone(),
            st.move_tls_key_path.read().clone(),
        ) {
            (Some(c), Some(k)) => Some((c, k)),
            _ => None,
        };
        let host = endpoint_host(endpoint);
        let client_tls = ReplicationClientTls::new(host, ca_path, client_id, false, true)?;
        let connector = client_tls.connector()?;
        let tls_stream = connector
            .connect(client_tls.server_name(), tcp)
            .await
            .map_err(|e| Error::io(format!("NSHRD001 TLS connect failed: {e}")))?;
        Ok(ReplicationStream::Tls(Box::new(tokio_rustls::TlsStream::Client(
            tls_stream,
        ))))
    } else {
        Ok(ReplicationStream::Plain(tcp))
    }
}

async fn send_resp(stream: &mut ReplicationStream, resp: MoveResponse) -> Result<()> {
    write_frame(stream, resp.kind(), &resp).await
}

async fn handle_source_stream(
    tcp: TcpStream,
    peer_addr: SocketAddr,
    weak_eng: Weak<StorageEngine>,
    runtime: Arc<MoveRuntime>,
) -> Result<()> {
    let Some(eng_init) = weak_eng.upgrade() else {
        return Ok(());
    };
    let mut stream = wrap_server_stream(tcp, peer_addr, &eng_init).await?;
    drop(eng_init);

    // Step 1: Expect `Auth`
    let Some(first_req) = read_request(&mut stream).await? else {
        return Ok(());
    };
    let MoveRequest::Auth { token } = first_req else {
        send_resp(
            &mut stream,
            MoveResponse::Refuse {
                code: "28P01".to_string(),
                text: "NSHRD001 requires Auth frame first".to_string(),
            },
        )
        .await?;
        return Ok(());
    };
    {
        let Some(eng) = weak_eng.upgrade() else {
            return Ok(());
        };
        let token_path = eng.shard_state().move_token_file.read().clone();
        let expected_secret = match token_path {
            Some(ref p) => match read_move_token(p) {
                Ok(s) => Some(s),
                Err(e) => {
                    send_resp(
                        &mut stream,
                        MoveResponse::Refuse {
                            code: "28P01".to_string(),
                            text: format!("source move token configuration error: {e}"),
                        },
                    )
                    .await?;
                    return Ok(());
                }
            },
            None => None,
        };
        if !verify_move_token(expected_secret.as_ref(), &token) {
            send_resp(
                &mut stream,
                MoveResponse::Refuse {
                    code: "28P01".to_string(),
                    text: "invalid NSHRD001 authentication token".to_string(),
                },
            )
            .await?;
            return Ok(());
        }
    }
    send_resp(&mut stream, MoveResponse::AuthOk).await?;

    // Request/response session loop
    while !runtime.shutdown.load(Ordering::Acquire) {
        let Some(req) = read_request(&mut stream).await? else {
            break;
        };
        let Some(engine) = weak_eng.upgrade() else {
            break;
        };
        let resp = match process_source_request(&engine, &runtime, req).await {
            Ok(r) => r,
            Err(e) => MoveResponse::Refuse {
                code: e.raised_sqlstate().unwrap_or("55000").to_string(),
                text: e.to_string(),
            },
        };
        let is_refuse = matches!(resp, MoveResponse::Refuse { .. });
        send_resp(&mut stream, resp).await?;
        if is_refuse {
            break;
        }
    }
    Ok(())
}

async fn process_source_request(
    engine: &Arc<StorageEngine>,
    runtime: &Arc<MoveRuntime>,
    req: MoveRequest,
) -> Result<MoveResponse> {
    match req {
        MoveRequest::Auth { .. } => Err(Error::sql_state("08P01", "duplicate Auth frame")),
        MoveRequest::Heartbeat => Ok(MoveResponse::HeartbeatAck {
            source_position: current_sequence(Some(engine)),
        }),
        MoveRequest::MoveStatus { move_id } => match read_move_record(engine.db().as_ref(), move_id)? {
            Some(rec) => Ok(MoveResponse::MoveStatusOk {
                found: true,
                state: Some(rec.state),
                shard_map_version: rec.shard_map_version_after,
                handover_position: rec.handover_position,
                abort_reason: rec.abort_reason,
            }),
            None => Ok(MoveResponse::MoveStatusOk {
                found: false,
                state: None,
                shard_map_version: None,
                handover_position: None,
                abort_reason: None,
            }),
        },
        MoveRequest::Hello {
            cluster_id,
            shard_id: target_shard_id,
            node_id: target_node_id,
            epoch: target_epoch,
            map_version: target_map_ver,
            move_id,
            first_slot,
            last_slot,
            ..
        } => {
            if engine.is_physical_standby() || !engine.write_gate().is_open() || engine.write_gate().is_fenced() {
                return Err(Error::sql_state("25006", "source node is not a writable primary"));
            }
            let snap = snapshot_identity(engine);
            if snap.cluster_id != cluster_id {
                return Err(Error::sql_state(
                    "55000",
                    format!("cluster_id mismatch: target={} source={}", cluster_id, snap.cluster_id),
                ));
            }
            if snap.shard_id.is_empty() || target_shard_id.is_empty() || snap.shard_id == target_shard_id {
                return Err(Error::sql_state(
                    "55000",
                    format!(
                        "source and target must have distinct non-empty shard_id values (source={:?}, target={:?})",
                        snap.shard_id, target_shard_id
                    ),
                ));
            }

            // Resume of an existing move?
            if let Some(mut existing) = read_move_record(engine.db().as_ref(), move_id)? {
                if existing.first_slot != first_slot || existing.last_slot != last_slot {
                    return Err(Error::sql_state(
                        "55000",
                        "move_id range does not match existing source move record",
                    ));
                }
                if let Some(prev_ep) = existing.peer_epoch {
                    if target_epoch < prev_ep {
                        return Err(Error::sql_state(
                            "55000",
                            format!("target epoch {target_epoch} is stale (< {prev_ep})"),
                        ));
                    }
                }
                existing.peer_node_id = Some(target_node_id);
                existing.peer_epoch = Some(target_epoch);
                existing.updated_at = now_unix_micros();
                write_move_record(engine, &existing)?;
                runtime
                    .sync
                    .state
                    .lock()
                    .entry(move_id)
                    .or_insert_with(|| ActiveMoveSlot {
                        target_catching_up: false,
                        target_map_version: target_map_ver,
                        last_poll_at: Some(Instant::now()),
                        handover: None,
                        committed_at: None,
                        committed_summary: None,
                        failed_reason: None,
                        done_received: existing.target_done,
                    })
                    .target_map_version = target_map_ver;
                return Ok(MoveResponse::HelloOk {
                    cluster_id: snap.cluster_id,
                    shard_id: snap.shard_id,
                    node_id: snap.node_id,
                    epoch: snap.authority_epoch,
                    map_version: snap.shard_map_version,
                    move_id,
                    source_state: existing.state,
                });
            }

            // Fresh move: check concurrency limit & verify every slot in `[first_slot..=last_slot]` is `Owned`.
            let max_moves = engine.shard_state().max_concurrent_moves.load(Ordering::Acquire);
            let active_count = list_move_records(engine.db().as_ref())?
                .iter()
                .filter(|r| r.side == MoveSide::Source && r.state.is_active())
                .count() as u64;
            if active_count >= max_moves {
                return Err(Error::sql_state(
                    "55000",
                    format!("source already has {active_count} active move(s) (max_concurrent_moves={max_moves})"),
                ));
            }

            let view = engine.shard_state().map.load();
            if view.version == 0 || !view.confirmed {
                return Err(Error::sql_state("55000", "source shard map is unset or unconfirmed"));
            }
            for s in first_slot..=last_slot {
                if view.slot_state(s) != SlotState::Owned {
                    return Err(Error::sql_state(
                        "55000",
                        format!(
                            "slot {s} on source is in state {}, expected owned",
                            view.slot_state(s).as_str()
                        ),
                    ));
                }
            }

            // Transition `[first_slot..=last_slot]` -> `Exporting` (same map version!) + write `MoveRecord`.
            let now_us = now_unix_micros();
            let now_pos = current_sequence(Some(engine));
            let next_map = replace_subrange_in_map(
                &view.raw_map,
                first_slot,
                last_slot,
                SlotState::Exporting,
                Some(snap.shard_id.clone()),
                Some(move_id),
                view.version,
            )?;
            let src_rec = MoveRecord {
                move_id,
                side: MoveSide::Source,
                first_slot,
                last_slot,
                state: MoveState::Exporting,
                peer_shard_id: Some(target_shard_id),
                peer_node_id: Some(target_node_id),
                peer_addresses: Vec::new(),
                peer_epoch: Some(target_epoch),
                started_at: now_us,
                updated_at: now_us,
                rows_copied: 0,
                bytes_copied: 0,
                pending_changes_cached: 0,
                source_position: Some(now_pos),
                handover_position: None,
                shard_map_version_after: None,
                standby_acknowledged: false,
                target_done: false,
                last_error: None,
                freeze_ms: None,
                no_server_ms: None,
                copy_ms: None,
                catchup_ms: None,
                handover_ms: None,
                abort_reason: None,
                table_cursors: std::collections::BTreeMap::new(),
                acked_dirty_seq: 0,
            };
            install_map_with_extra(engine, next_map, &[(move_record_key(move_id), src_rec.encode()?)], &[])?;
            // §12.3 step 2: wait for writes already past the gate before allowing copy to open!
            let _ = engine.write_gate().wait_for_writes(Duration::from_secs(5));

            runtime.sync.state.lock().insert(
                move_id,
                ActiveMoveSlot {
                    target_catching_up: false,
                    target_map_version: target_map_ver,
                    last_poll_at: Some(Instant::now()),
                    handover: None,
                    committed_at: None,
                    committed_summary: None,
                    failed_reason: None,
                    done_received: false,
                },
            );

            Ok(MoveResponse::HelloOk {
                cluster_id: snap.cluster_id,
                shard_id: snap.shard_id,
                node_id: snap.node_id,
                epoch: snap.authority_epoch,
                map_version: snap.shard_map_version,
                move_id,
                source_state: MoveState::Exporting,
            })
        }
        MoveRequest::SchemaRequest { move_id } => {
            let _rec = read_move_record(engine.db().as_ref(), move_id)?
                .ok_or_else(|| Error::sql_state("55000", "unknown move_id in SchemaRequest"))?;
            let tables = export_sharded_schemas(engine)?;
            Ok(MoveResponse::Schema { tables })
        }
        MoveRequest::CopyOpen {
            move_id,
            table,
            after_row_id,
            max_rows,
        } => {
            let rec = read_move_record(engine.db().as_ref(), move_id)?
                .ok_or_else(|| Error::sql_state("55000", "unknown move_id in CopyOpen"))?;
            if rec.state == MoveState::Aborted {
                return Err(Error::sql_state("55000", "move was aborted on source"));
            }
            let (rows, last_row_id, reached_end) = scan_range_copy_batch(
                engine,
                &table,
                rec.first_slot,
                rec.last_slot,
                after_row_id,
                max_rows as usize,
            )?;
            if rows.is_empty() && reached_end {
                return Ok(MoveResponse::CopyEnd { table });
            }
            let batch_bytes: u64 = rows.iter().map(|(_, b)| b.len() as u64).sum();
            let rate = engine.shard_state().move_copy_rate.load(Ordering::Relaxed);
            if rate > 0 && batch_bytes > 0 {
                let sleep_ms = (batch_bytes.saturating_mul(1000) / rate).min(2_000);
                if sleep_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
                }
            }
            let src_pos = current_sequence(Some(engine));
            if let Some(mut cur) = read_move_record(engine.db().as_ref(), move_id)? {
                cur.rows_copied = cur.rows_copied.saturating_add(rows.len() as u64);
                cur.bytes_copied = cur.bytes_copied.saturating_add(batch_bytes);
                cur.source_position = Some(src_pos);
                cur.updated_at = now_unix_micros();
                write_move_record(engine, &cur)?;
            }
            Ok(MoveResponse::Rows {
                table,
                rows,
                last_row_id,
            })
        }
        MoveRequest::DeltaPoll {
            move_id,
            ack_through,
            max_entries,
        } => {
            // Snapshot whether handover freeze was ALREADY active BEFORE scanning dirty records
            // so a write committed between `scan_dirty_records` and `Freeze` can never be missed!
            let was_frozen_before_scan = {
                let mut guard = runtime.sync.state.lock();
                let slot = guard.entry(move_id).or_insert_with(|| ActiveMoveSlot {
                    target_catching_up: true,
                    target_map_version: 0,
                    last_poll_at: Some(Instant::now()),
                    handover: None,
                    committed_at: None,
                    committed_summary: None,
                    failed_reason: None,
                    done_received: false,
                });
                slot.target_catching_up = true;
                slot.last_poll_at = Some(Instant::now());
                runtime.sync.cv.notify_all();
                slot.handover.clone()
            };

            let rec = read_move_record(engine.db().as_ref(), move_id)?
                .ok_or_else(|| Error::sql_state("55000", "unknown move_id in DeltaPoll"))?;
            if rec.state == MoveState::Aborted {
                return Err(Error::sql_state("55000", "move was aborted on source"));
            }
            let effective_ack = if ack_through > rec.acked_dirty_seq {
                delete_dirty_records_through(engine, move_id, ack_through)?;
                ack_through
            } else {
                rec.acked_dirty_seq
            };
            let (dirty_batch, remaining_after) = scan_dirty_records(
                engine.db().as_ref(),
                move_id,
                effective_ack,
                (max_entries as usize).max(64),
            )?;

            let mut through = effective_ack;
            let mut seen = Vec::new();
            for (seq, entry) in dirty_batch {
                through = through.max(seq);
                if !seen
                    .iter()
                    .any(|(t, pk): &(String, Vec<crate::Value>)| t == &entry.table && pk == &entry.pk_values)
                {
                    seen.push((entry.table, entry.pk_values));
                }
            }

            let mut upserts = Vec::new();
            let mut deletes = Vec::new();
            for (root_table, pk_vals) in seen {
                match find_live_row_by_pk(engine, &root_table, &pk_vals)? {
                    Some((_leaf, _rid, tuple, _schema)) => {
                        if let TableShardClass::Sharded(info) = shard_catalog::table_shard_class(engine, &root_table)? {
                            let slot = slot_for_tuple(&info, &tuple)?;
                            if slot >= rec.first_slot && slot <= rec.last_slot {
                                let encoded = bincode::serialize(&tuple)
                                    .map_err(|e| Error::storage(format!("delta tuple serialize: {e}")))?;
                                upserts.push((root_table, encoded));
                            } else {
                                deletes.push((root_table, pk_vals));
                            }
                        }
                    }
                    None => {
                        deletes.push((root_table, pk_vals));
                    }
                }
            }

            let src_pos = current_sequence(Some(engine));
            // Only update `acked_dirty_seq` / `source_position` when still in `Exporting` so we NEVER
            // clobber `MoveState::Handover` or `MoveState::Exported` written concurrently by `FINALIZE`!
            if was_frozen_before_scan.is_none() {
                let _map_guard = engine.shard_state().map.map_lock.read();
                if let Some(mut cur) = read_move_record(engine.db().as_ref(), move_id)? {
                    if cur.state == MoveState::Exporting {
                        cur.acked_dirty_seq = cur.acked_dirty_seq.max(effective_ack);
                        cur.source_position = Some(src_pos);
                        cur.updated_at = now_unix_micros();
                        write_move_record(engine, &cur)?;
                    }
                }
            }

            let (is_final, handover_pos, target_ver, require_verify) = match was_frozen_before_scan {
                Some(hp) if remaining_after == 0 => {
                    // Verify handover wasn't aborted or timed out while we scanned
                    let still_active = runtime
                        .sync
                        .state
                        .lock()
                        .get(&move_id)
                        .and_then(|s| s.handover.as_ref())
                        .is_some();
                    if still_active {
                        (
                            true,
                            Some(hp.handover_position),
                            hp.requested_version,
                            hp.require_verify,
                        )
                    } else {
                        (false, None, None, false)
                    }
                }
                _ => (false, None, None, false),
            };

            Ok(MoveResponse::Delta {
                upserts,
                deletes,
                through,
                source_position: src_pos,
                pending: remaining_after,
                is_final,
                handover_position: handover_pos,
                target_map_version: target_ver,
                require_verify,
            })
        }
        MoveRequest::VerifyRequest { move_id } => {
            let rec = read_move_record(engine.db().as_ref(), move_id)?
                .ok_or_else(|| Error::sql_state("55000", "unknown move_id in VerifyRequest"))?;
            let digests = compute_range_verify_digests(engine, rec.first_slot, rec.last_slot)?;
            Ok(MoveResponse::VerifyOk { digests })
        }
        MoveRequest::Prepared { move_id } => {
            // §12.5 Step 5: Commit point!
            let mut rec = read_move_record(engine.db().as_ref(), move_id)?
                .ok_or_else(|| Error::sql_state("55000", "unknown move_id in Prepared"))?;
            let plan = {
                let guard = runtime.sync.state.lock();
                guard.get(&move_id).and_then(|s| s.handover.clone())
            };
            let Some(hp) = plan else {
                return Err(Error::sql_state(
                    "55000",
                    "source handover is no longer active (timed out or aborted)",
                ));
            };
            if rec.state != MoveState::Handover {
                return Err(Error::sql_state(
                    "55000",
                    format!("source move state is {}, expected handover", rec.state.as_str()),
                ));
            }

            let view = engine.shard_state().map.load();
            let next_version = hp.requested_version.unwrap_or(view.version.saturating_add(1));
            let target_shard = rec.peer_shard_id.clone().unwrap_or_default();
            let next_map = replace_subrange_in_map(
                &view.raw_map,
                rec.first_slot,
                rec.last_slot,
                SlotState::Retained,
                if target_shard.is_empty() {
                    None
                } else {
                    Some(target_shard.clone())
                },
                Some(move_id),
                next_version,
            )?;

            let freeze_elapsed_ms = hp.freeze_started_at.elapsed().as_millis() as i64;
            let dirty_keys = collect_all_dirty_keys(engine.db().as_ref(), move_id)?;
            let commit_pos = current_sequence(Some(engine));
            rec.state = MoveState::Exported;
            rec.handover_position = Some(commit_pos);
            rec.shard_map_version_after = Some(next_version);
            rec.freeze_ms = Some(freeze_elapsed_ms);
            rec.updated_at = now_unix_micros();
            rec.pending_changes_cached = 0;

            install_map_with_extra(
                engine,
                next_map,
                &[(move_record_key(move_id), rec.encode()?)],
                &dirty_keys,
            )?;

            let summary = FinalizeSummary {
                move_id,
                first_slot: rec.first_slot,
                last_slot: rec.last_slot,
                handover_position: format_lsn(commit_pos),
                shard_map_version: next_version,
                target_shard_id: target_shard,
                freeze_ms: freeze_elapsed_ms,
                no_server_ms: 0,
            };
            {
                let mut guard = runtime.sync.state.lock();
                if let Some(slot) = guard.get_mut(&move_id) {
                    slot.committed_at = Some(Instant::now());
                    slot.committed_summary = Some(summary);
                }
                runtime.sync.cv.notify_all();
            }

            Ok(MoveResponse::Committed {
                move_id,
                shard_map_version: next_version,
                handover_position: commit_pos,
            })
        }
        MoveRequest::Done { move_id } => {
            if let Some(mut rec) = read_move_record(engine.db().as_ref(), move_id)? {
                rec.target_done = true;
                rec.updated_at = now_unix_micros();
                let no_srv = {
                    let guard = runtime.sync.state.lock();
                    guard
                        .get(&move_id)
                        .and_then(|slot| slot.committed_at.map(|t| t.elapsed().as_millis() as i64))
                        .unwrap_or(0)
                };
                rec.no_server_ms = Some(no_srv);
                rec.handover_ms = Some(rec.freeze_ms.unwrap_or(0).saturating_add(no_srv));
                write_move_record(engine, &rec)?;

                let mut guard = runtime.sync.state.lock();
                if let Some(slot) = guard.get_mut(&move_id) {
                    if let Some(ref mut sum) = slot.committed_summary {
                        sum.no_server_ms = no_srv;
                    }
                    slot.done_received = true;
                }
                runtime.sync.cv.notify_all();
            }
            Ok(MoveResponse::DoneAck)
        }
        MoveRequest::Abort { move_id, reason } => {
            if let Some(rec) = read_move_record(engine.db().as_ref(), move_id)? {
                if matches!(rec.state, MoveState::Exporting | MoveState::Handover) {
                    abort_source_move_internal(engine, runtime, &rec, &reason)?;
                }
            }
            Ok(MoveResponse::AbortAck)
        }
    }
}

// ============================================================================
// Target background move worker (`Copying` -> `CatchingUp` -> `Prepared` -> `Done`)
// ============================================================================

async fn dial_best_source(
    engine: &StorageEngine,
    rec: &MoveRecord,
    resume: bool,
) -> Result<(ReplicationStream, String, MoveResponse)> {
    let snap = snapshot_identity(engine);
    let token = match engine.shard_state().move_token_file.read().clone() {
        Some(ref p) => read_move_token(p)?.to_vec(),
        None => Vec::new(),
    };

    let mut last_err: Option<Error> = None;
    let mut best: Option<(u64, ReplicationStream, String, MoveResponse)> = None;

    for addr in &rec.peer_addresses {
        let ep = addr.trim();
        if ep.is_empty() {
            continue;
        }
        let mut stream = match connect_client_stream(ep, engine).await {
            Ok(s) => s,
            Err(e) => {
                last_err = Some(e);
                continue;
            }
        };
        let auth_req = MoveRequest::Auth { token: token.clone() };
        if let Err(e) = write_frame(&mut stream, auth_req.kind(), &auth_req).await {
            last_err = Some(e);
            continue;
        }
        match read_response(&mut stream).await {
            Ok(MoveResponse::AuthOk) => {}
            Ok(MoveResponse::Refuse { code, text }) => {
                last_err = Some(Error::sql_state(code, text));
                continue;
            }
            Ok(_) => {
                last_err = Some(Error::storage("unexpected frame after Auth"));
                continue;
            }
            Err(e) => {
                last_err = Some(e);
                continue;
            }
        }

        let hello = MoveRequest::Hello {
            cluster_id: snap.cluster_id.clone(),
            shard_id: snap.shard_id.clone(),
            node_id: snap.node_id.clone(),
            role: snap.role.to_string(),
            epoch: snap.authority_epoch,
            map_version: snap.shard_map_version,
            capabilities: snap.capabilities.clone(),
            move_id: rec.move_id,
            first_slot: rec.first_slot,
            last_slot: rec.last_slot,
            resume,
        };
        if let Err(e) = write_frame(&mut stream, hello.kind(), &hello).await {
            last_err = Some(e);
            continue;
        }
        match read_response(&mut stream).await {
            Ok(resp @ MoveResponse::HelloOk { epoch, .. }) => {
                if best.as_ref().is_none_or(|(best_ep, ..)| epoch > *best_ep) {
                    best = Some((epoch, stream, ep.to_string(), resp));
                }
            }
            Ok(MoveResponse::Refuse { code, text }) => {
                last_err = Some(Error::sql_state(code, text));
            }
            Ok(_) => {
                last_err = Some(Error::storage("unexpected frame after Hello"));
            }
            Err(e) => {
                last_err = Some(e);
            }
        }
    }

    if let Some((_, stream, addr, hello_ok)) = best {
        Ok((stream, addr, hello_ok))
    } else {
        Err(last_err.unwrap_or_else(|| Error::sql_state("08006", "no source move endpoint could be reached")))
    }
}

async fn run_target_move_loop(
    weak_eng: Weak<StorageEngine>,
    runtime: Arc<MoveRuntime>,
    move_id: Uuid,
    cancel: Arc<AtomicBool>,
) {
    while !runtime.shutdown.load(Ordering::Acquire) && !cancel.load(Ordering::Acquire) {
        let Some(engine) = weak_eng.upgrade() else {
            break;
        };
        if engine.write_gate().is_fenced() || engine.is_physical_standby() {
            break;
        }
        let Ok(Some(rec)) = read_move_record(engine.db().as_ref(), move_id) else {
            break;
        };
        if matches!(rec.state, MoveState::Done | MoveState::Aborted) {
            break;
        }

        if let Err(err) = run_target_session_once(&engine, &runtime, &cancel, rec).await {
            if cancel.load(Ordering::Acquire) || runtime.shutdown.load(Ordering::Acquire) {
                break;
            }
            if let Ok(Some(mut failed_rec)) = read_move_record(engine.db().as_ref(), move_id) {
                if !matches!(failed_rec.state, MoveState::Done | MoveState::Aborted) {
                    if failed_rec.state != MoveState::Prepared {
                        failed_rec.state = MoveState::Failed;
                    }
                    failed_rec.last_error = Some(err.to_string());
                    failed_rec.updated_at = now_unix_micros();
                    let _ = write_move_record(&engine, &failed_rec);
                } else {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }
}

async fn run_target_session_once(
    engine: &Arc<StorageEngine>,
    runtime: &Arc<MoveRuntime>,
    cancel: &Arc<AtomicBool>,
    mut rec: MoveRecord,
) -> Result<()> {
    let (mut stream, _chosen_addr, hello_ok) = dial_best_source(engine, &rec, true).await?;
    let MoveResponse::HelloOk {
        shard_id: src_shard_id,
        node_id: src_node_id,
        epoch: src_epoch,
        source_state,
        ..
    } = hello_ok
    else {
        return Err(Error::storage("invalid HelloOk"));
    };

    rec.peer_shard_id = Some(src_shard_id);
    rec.peer_node_id = Some(src_node_id);
    rec.peer_epoch = Some(src_epoch);
    rec.last_error = None;
    rec.updated_at = now_unix_micros();

    // §12.8 In-doubt recovery when target was in `Prepared`!
    if rec.state == MoveState::Prepared {
        let status_req = MoveRequest::MoveStatus { move_id: rec.move_id };
        write_frame(&mut stream, status_req.kind(), &status_req).await?;
        match read_response(&mut stream).await? {
            MoveResponse::MoveStatusOk {
                found: true,
                state: Some(MoveState::Exported),
                shard_map_version,
                handover_position,
                ..
            } => {
                complete_target_takeover(
                    engine,
                    &mut rec,
                    shard_map_version.unwrap_or(0),
                    handover_position.unwrap_or(0),
                    Instant::now(),
                )?;
                let done_req = MoveRequest::Done { move_id: rec.move_id };
                let _ = write_frame(&mut stream, done_req.kind(), &done_req).await;
                let _ = read_response(&mut stream).await;
                return Ok(());
            }
            MoveResponse::MoveStatusOk {
                found: true,
                state: Some(MoveState::Exporting),
                ..
            } => {
                // Source timed out before commit point; resume catch-up!
                rec.state = MoveState::CatchingUp;
                write_move_record(engine, &rec)?;
            }
            MoveResponse::MoveStatusOk {
                found: true,
                state: Some(MoveState::Aborted),
                abort_reason,
                ..
            } => {
                abort_target_move_internal(
                    engine,
                    runtime,
                    &rec,
                    abort_reason.as_deref().unwrap_or("aborted on source"),
                )?;
                return Ok(());
            }
            _ => {
                return Err(Error::storage(
                    "source still in handover or unreachable for prepared move",
                ));
            }
        }
    } else if source_state == MoveState::Aborted {
        abort_target_move_internal(engine, runtime, &rec, "aborted on source")?;
        return Ok(());
    }

    // Ensure schemas exist and match
    let schema_req = MoveRequest::SchemaRequest { move_id: rec.move_id };
    write_frame(&mut stream, schema_req.kind(), &schema_req).await?;
    match read_response(&mut stream).await? {
        MoveResponse::Schema { tables } => {
            verify_or_create_target_schemas(engine, &tables)?;
        }
        MoveResponse::Refuse { code, text } => return Err(Error::sql_state(code, text)),
        _ => return Err(Error::storage("unexpected response to SchemaRequest")),
    }

    // Phase 1: Snapshot copy of all physical sharded storage tables
    let storage_tables = sharded_storage_tables(engine)?;
    let all_copied = storage_tables
        .iter()
        .all(|(t, _)| rec.table_cursors.get(t).copied() == Some(u64::MAX));
    if !all_copied {
        rec.state = MoveState::Copying;
        write_move_record(engine, &rec)?;
        let copy_started = Instant::now();
        let batch_rows = (engine.shard_state().move_batch_rows.load(Ordering::Relaxed) as u32).max(1);

        for (table_name, _) in &storage_tables {
            let mut cursor = rec.table_cursors.get(table_name).copied().unwrap_or(0);
            if cursor == u64::MAX {
                continue;
            }
            loop {
                if cancel.load(Ordering::Acquire) || runtime.shutdown.load(Ordering::Acquire) {
                    return Ok(());
                }
                let copy_req = MoveRequest::CopyOpen {
                    move_id: rec.move_id,
                    table: table_name.clone(),
                    after_row_id: cursor,
                    max_rows: batch_rows,
                };
                write_frame(&mut stream, copy_req.kind(), &copy_req).await?;
                match read_response(&mut stream).await? {
                    MoveResponse::Rows { rows, last_row_id, .. } => {
                        let mut added_bytes = 0u64;
                        for (_rid, raw_tuple) in rows {
                            added_bytes = added_bytes.saturating_add(raw_tuple.len() as u64);
                            let tuple: Tuple = crate::storage::row_format_v2::decode_row_auto(&raw_tuple)
                                .map_err(|e| Error::storage(format!("imported row decode failed: {e}")))?;
                            apply_imported_upsert(engine, table_name, tuple)?;
                            rec.rows_copied = rec.rows_copied.saturating_add(1);
                        }
                        rec.bytes_copied = rec.bytes_copied.saturating_add(added_bytes);
                        cursor = last_row_id;
                        rec.table_cursors.insert(table_name.clone(), cursor);
                        rec.updated_at = now_unix_micros();
                        write_move_record(engine, &rec)?;
                        if cursor == u64::MAX {
                            break;
                        }
                    }
                    MoveResponse::CopyEnd { .. } => {
                        rec.table_cursors.insert(table_name.clone(), u64::MAX);
                        rec.updated_at = now_unix_micros();
                        write_move_record(engine, &rec)?;
                        break;
                    }
                    MoveResponse::Refuse { code, text } => return Err(Error::sql_state(code, text)),
                    _ => return Err(Error::storage("unexpected response during CopyOpen")),
                }
            }
        }
        rec.copy_ms = Some(
            rec.copy_ms
                .unwrap_or(0)
                .saturating_add(copy_started.elapsed().as_millis() as i64),
        );
    }

    // Phase 2: Delta catch-up
    rec.state = MoveState::CatchingUp;
    rec.updated_at = now_unix_micros();
    write_move_record(engine, &rec)?;
    let catchup_started = Instant::now();
    let batch_entries = (engine.shard_state().move_batch_rows.load(Ordering::Relaxed) as u32).max(64);

    loop {
        if cancel.load(Ordering::Acquire) || runtime.shutdown.load(Ordering::Acquire) {
            return Ok(());
        }
        let poll_req = MoveRequest::DeltaPoll {
            move_id: rec.move_id,
            ack_through: rec.acked_dirty_seq,
            max_entries: batch_entries,
        };
        write_frame(&mut stream, poll_req.kind(), &poll_req).await?;
        let resp = read_response(&mut stream).await?;
        match resp {
            MoveResponse::Delta {
                upserts,
                deletes,
                through,
                source_position,
                pending,
                is_final,
                handover_position,
                target_map_version,
                require_verify,
            } => {
                for (root_table, raw_tuple) in upserts {
                    let tuple: Tuple = crate::storage::row_format_v2::decode_row_auto(&raw_tuple)
                        .map_err(|e| Error::storage(format!("delta upsert decode failed: {e}")))?;
                    apply_imported_upsert(engine, &root_table, tuple)?;
                }
                for (root_table, pk_vals) in deletes {
                    let _ = apply_imported_delete(engine, &root_table, &pk_vals)?;
                }
                if through > rec.acked_dirty_seq {
                    rec.acked_dirty_seq = through;
                }
                rec.source_position = Some(source_position);
                rec.pending_changes_cached = pending;
                rec.updated_at = now_unix_micros();
                write_move_record(engine, &rec)?;

                if is_final {
                    rec.catchup_ms = Some(catchup_started.elapsed().as_millis() as i64);
                    // Phase 3: Optional `VERIFY` + durable `Prepared` + Commit + Take-over!
                    if require_verify {
                        let vreq = MoveRequest::VerifyRequest { move_id: rec.move_id };
                        write_frame(&mut stream, vreq.kind(), &vreq).await?;
                        match read_response(&mut stream).await? {
                            MoveResponse::VerifyOk { digests: src_digests } => {
                                let dst_digests = compute_range_verify_digests(engine, rec.first_slot, rec.last_slot)?;
                                if src_digests != dst_digests {
                                    return Err(Error::sql_state(
                                        "XX000",
                                        format!(
                                            "VERIFY digest mismatch for range ({}, {}): source={:?} target={:?}",
                                            rec.first_slot, rec.last_slot, src_digests, dst_digests
                                        ),
                                    ));
                                }
                            }
                            MoveResponse::Refuse { code, text } => return Err(Error::sql_state(code, text)),
                            _ => return Err(Error::storage("unexpected response to VerifyRequest")),
                        }
                    }

                    // Step 4: Write `Prepared` durably & wait standby ack before sending `Prepared`!
                    rec.state = MoveState::Prepared;
                    rec.handover_position = handover_position;
                    rec.shard_map_version_after = target_map_version;
                    rec.updated_at = now_unix_micros();
                    write_move_record(engine, &rec)?;
                    let barrier = crate::storage::replication_wait::barrier(engine.db().as_ref());
                    crate::storage::replication_wait::wait(barrier);

                    let prep_sent_at = Instant::now();
                    let prep_req = MoveRequest::Prepared { move_id: rec.move_id };
                    write_frame(&mut stream, prep_req.kind(), &prep_req).await?;
                    match read_response(&mut stream).await? {
                        MoveResponse::Committed {
                            shard_map_version,
                            handover_position: committed_pos,
                            ..
                        } => {
                            // Step 6: Take-over!
                            complete_target_takeover(engine, &mut rec, shard_map_version, committed_pos, prep_sent_at)?;
                            let done_req = MoveRequest::Done { move_id: rec.move_id };
                            let _ = write_frame(&mut stream, done_req.kind(), &done_req).await;
                            let _ = read_response(&mut stream).await;
                            return Ok(());
                        }
                        MoveResponse::Refuse { code, text } => {
                            // Source timed out or refused before commit point; next loop checks MoveStatus!
                            return Err(Error::sql_state(code, text));
                        }
                        _ => return Err(Error::storage("unexpected response after Prepared")),
                    }
                }

                if pending == 0 {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            }
            MoveResponse::Refuse { code, text } => {
                if text.contains("aborted") {
                    abort_target_move_internal(engine, runtime, &rec, &text)?;
                    return Ok(());
                }
                return Err(Error::sql_state(code, text));
            }
            _ => return Err(Error::storage("unexpected response during DeltaPoll")),
        }
    }
}

fn complete_target_takeover(
    engine: &Arc<StorageEngine>,
    rec: &mut MoveRecord,
    committed_version: u64,
    handover_position: u64,
    prep_sent_at: Instant,
) -> Result<()> {
    let my_shard_id = engine.shard_state().identity.read().shard_id.clone();
    let view = engine.shard_state().map.load();
    let final_version = committed_version.max(view.version.saturating_add(1));
    let now_us = now_unix_micros();
    let now_pos = current_sequence(Some(engine));
    let arrival_scn = engine.current_timestamp().saturating_add(1);

    let mut next_map = replace_subrange_in_map(
        &view.raw_map,
        rec.first_slot,
        rec.last_slot,
        SlotState::Owned,
        Some(my_shard_id),
        Some(rec.move_id),
        final_version,
    )?;
    for r in &mut next_map.ranges {
        if r.first >= rec.first_slot && r.last <= rec.last_slot && r.state == SlotState::Owned {
            r.since_position = now_pos;
            r.since_time = now_us;
            r.arrived_at_scn = arrival_scn;
        }
    }

    let elapsed_ms = prep_sent_at.elapsed().as_millis() as i64;
    rec.state = MoveState::Done;
    rec.target_done = true;
    rec.handover_position = Some(handover_position);
    rec.shard_map_version_after = Some(final_version);
    rec.no_server_ms = Some(elapsed_ms);
    rec.handover_ms = Some(elapsed_ms);
    rec.pending_changes_cached = 0;
    rec.updated_at = now_us;

    install_map_with_extra(engine, next_map, &[(move_record_key(rec.move_id), rec.encode()?)], &[])?;
    Ok(())
}

// ============================================================================
// Public SQL execution entrypoints (`IMPORT`, `EXPORT ... FINALIZE`, `ABORT`, `DROP`)
// ============================================================================

/// Execute `IMPORT SHARD RANGE (first, last) FROM '<addrs>'` on the target primary.
pub fn execute_import_range(
    engine: &Arc<StorageEngine>,
    first_slot: u16,
    last_slot: u16,
    addresses: Vec<String>,
) -> Result<Uuid> {
    if addresses.is_empty() || addresses.iter().all(|a| a.trim().is_empty()) {
        return Err(Error::sql_state(
            "22023",
            "IMPORT SHARD RANGE requires at least one source address in FROM",
        ));
    }
    let st = engine.shard_state();
    if !st.is_sharded_node() {
        return Err(Error::sql_state(
            "55000",
            "IMPORT SHARD RANGE requires a sharded node (run ALTER SYSTEM SET SHARD ID first)",
        ));
    }

    let runtime = MoveRuntime::ensure_started(engine)?;

    // Resume with updated addresses if an active target move already owns `(first_slot, last_slot)`!
    for mut existing in list_move_records(engine.db().as_ref())? {
        if existing.side == MoveSide::Target && existing.state.is_active() {
            if existing.first_slot == first_slot && existing.last_slot == last_slot {
                existing.peer_addresses = addresses;
                existing.updated_at = now_unix_micros();
                write_move_record(engine, &existing)?;
                runtime.cancel_target_worker(existing.move_id);
                runtime.spawn_target_worker(engine, existing.move_id);
                return Ok(existing.move_id);
            }
            if ranges_overlap(first_slot, last_slot, existing.first_slot, existing.last_slot) {
                return Err(Error::sql_state(
                    "55000",
                    format!(
                        "range ({first_slot}, {last_slot}) overlaps active move {} ({}, {})",
                        existing.move_id, existing.first_slot, existing.last_slot
                    ),
                ));
            }
        }
    }

    let max_moves = st.max_concurrent_moves.load(Ordering::Acquire);
    let active_target = list_move_records(engine.db().as_ref())?
        .iter()
        .filter(|r| r.side == MoveSide::Target && r.state.is_active())
        .count() as u64;
    if active_target >= max_moves {
        return Err(Error::sql_state(
            "55000",
            format!("target already has {active_target} active move(s) (max_concurrent_moves={max_moves})"),
        ));
    }

    let view = st.map.load();
    if view.version == 0 || !view.confirmed {
        return Err(Error::sql_state(
            "55000",
            "target shard map must be initialized and confirmed before IMPORT SHARD RANGE",
        ));
    }
    for s in first_slot..=last_slot {
        if view.slot_state(s) != SlotState::Absent {
            return Err(Error::sql_state(
                "55000",
                format!(
                    "target slot {s} is in state {}, expected absent",
                    view.slot_state(s).as_str()
                ),
            ));
        }
    }

    let move_id = Uuid::new_v4();
    let now_us = now_unix_micros();
    let mut initial_rec = MoveRecord {
        move_id,
        side: MoveSide::Target,
        first_slot,
        last_slot,
        state: MoveState::Copying,
        peer_shard_id: None,
        peer_node_id: None,
        peer_addresses: addresses,
        peer_epoch: None,
        started_at: now_us,
        updated_at: now_us,
        rows_copied: 0,
        bytes_copied: 0,
        pending_changes_cached: 0,
        source_position: None,
        handover_position: None,
        shard_map_version_after: None,
        standby_acknowledged: false,
        target_done: false,
        last_error: None,
        freeze_ms: None,
        no_server_ms: None,
        copy_ms: None,
        catchup_ms: None,
        handover_ms: None,
        abort_reason: None,
        table_cursors: std::collections::BTreeMap::new(),
        acked_dirty_seq: 0,
    };

    // §12.3 step 1: Synchronous initial handshake + schema verification/creation on `runtime.handle`!
    let eng_for_init = Arc::clone(engine);
    let rec_for_init = initial_rec.clone();
    let (src_shard, src_node, src_epoch) = {
        let (tx, rx) = std::sync::mpsc::channel();
        runtime.handle.spawn(async move {
            let res = (async {
                let (mut stream, _addr, hello_ok) = dial_best_source(&eng_for_init, &rec_for_init, false).await?;
                let MoveResponse::HelloOk {
                    shard_id,
                    node_id,
                    epoch,
                    ..
                } = hello_ok
                else {
                    return Err(Error::storage("unexpected HelloOk"));
                };
                let sreq = MoveRequest::SchemaRequest {
                    move_id: rec_for_init.move_id,
                };
                write_frame(&mut stream, sreq.kind(), &sreq).await?;
                match read_response(&mut stream).await? {
                    MoveResponse::Schema { tables } => {
                        if let Err(schema_err) = verify_or_create_target_schemas(&eng_for_init, &tables) {
                            let abort = MoveRequest::Abort {
                                move_id: rec_for_init.move_id,
                                reason: schema_err.to_string(),
                            };
                            let _ = write_frame(&mut stream, abort.kind(), &abort).await;
                            let _ = read_response(&mut stream).await;
                            return Err(schema_err);
                        }
                    }
                    MoveResponse::Refuse { code, text } => return Err(Error::sql_state(code, text)),
                    _ => return Err(Error::storage("unexpected Schema response")),
                }
                Ok((shard_id, node_id, epoch))
            })
            .await;
            let _ = tx.send(res);
        });
        rx.recv()
            .map_err(|_| Error::storage("move runtime channel closed during IMPORT handshake"))??
    };

    initial_rec.peer_shard_id = Some(src_shard.clone());
    initial_rec.peer_node_id = Some(src_node);
    initial_rec.peer_epoch = Some(src_epoch);

    let view_now = st.map.load();
    let next_map = replace_subrange_in_map(
        &view_now.raw_map,
        first_slot,
        last_slot,
        SlotState::Importing,
        Some(src_shard),
        Some(move_id),
        view_now.version,
    )?;
    install_map_with_extra(
        engine,
        next_map,
        &[(move_record_key(move_id), initial_rec.encode()?)],
        &[],
    )?;

    if let Some(bm) = engine.branch_manager() {
        let live_branches = bm.list_branches().map(|b| b.len()).unwrap_or(0);
        if live_branches > 8 {
            tracing::warn!(
                "shard import {}: {} live branches exist on target; branch freeze copies will be maintained per imported row",
                move_id,
                live_branches
            );
        }
    }

    runtime.spawn_target_worker(engine, move_id);
    Ok(move_id)
}

/// Execute `EXPORT SHARD RANGE (first, last) [TO '<target>'] FINALIZE ...` on the source primary.
#[allow(clippy::too_many_arguments)]
pub fn execute_export_finalize(
    engine: &Arc<StorageEngine>,
    first_slot: u16,
    last_slot: u16,
    expected_target: Option<&str>,
    requested_version: Option<u64>,
    timeout_ms: u64,
    max_lag: u64,
    require_verify: bool,
) -> Result<FinalizeSummary> {
    if engine.write_gate().is_fenced() {
        return Err(Error::sql_state(
            "55006",
            "EXPORT SHARD RANGE FINALIZE cannot run while node is fenced or in switchover",
        ));
    }
    #[cfg(feature = "ha-tier1")]
    {
        if crate::replication::ha_state::ha_state().is_read_only() {
            return Err(Error::sql_state(
                "55006",
                "EXPORT SHARD RANGE FINALIZE cannot run while SWITCHOVER or read-only fence is active",
            ));
        }
    }

    let runtime = MoveRuntime::ensure_started(engine)?;
    let mut rec =
        find_move_by_range(engine.db().as_ref(), first_slot, last_slot, Some(MoveSide::Source))?.ok_or_else(|| {
            Error::sql_state(
                "55000",
                format!("no active source move found for slot range ({first_slot}, {last_slot})"),
            )
        })?;

    if rec.state != MoveState::Exporting {
        return Err(Error::sql_state(
            "55000",
            format!(
                "source move {} is in state {}, expected exporting",
                rec.move_id,
                rec.state.as_str()
            ),
        ));
    }
    if let Some(target_id) = expected_target {
        if rec.peer_shard_id.as_deref() != Some(target_id) {
            return Err(Error::sql_state(
                "55000",
                format!(
                    "move {} targets {:?}, not {:?}",
                    rec.move_id, rec.peer_shard_id, target_id
                ),
            ));
        }
    }

    // Wait briefly (up to min(timeout_ms / 2, 2_000 ms)) if target is finishing initial copy right now!
    let wait_catchup_deadline = Instant::now() + Duration::from_millis(timeout_ms.min(2_000));
    loop {
        let ready = {
            let guard = runtime.sync.state.lock();
            guard.get(&rec.move_id).is_some_and(|s| {
                s.target_catching_up && s.last_poll_at.is_some_and(|t| t.elapsed() < Duration::from_secs(5))
            })
        };
        if ready || Instant::now() >= wait_catchup_deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(15));
    }

    let target_map_ver = {
        let guard = runtime.sync.state.lock();
        let Some(slot) = guard.get(&rec.move_id) else {
            return Err(Error::sql_state("55000", "target is not connected to source move"));
        };
        if !slot.target_catching_up || slot.last_poll_at.is_none_or(|t| t.elapsed() >= Duration::from_secs(10)) {
            return Err(Error::sql_state(
                "55000",
                "target is not yet catching up on source move",
            ));
        }
        slot.target_map_version
    };

    let pending = count_dirty_records(engine.db().as_ref(), rec.move_id)?;
    if pending > max_lag {
        return Err(Error::sql_state(
            "55000",
            format!("pending dirty changes ({pending}) exceed MAX LAG ({max_lag})"),
        ));
    }

    let view = engine.shard_state().map.load();
    if let Some(v) = requested_version {
        if v <= view.version || v <= target_map_ver {
            return Err(Error::sql_state(
                "55000",
                format!(
                    "FINALIZE VERSION {v} must be greater than both source ({}) and target ({target_map_ver}) map versions",
                    view.version
                ),
            ));
        }
    }

    // §12.5 Step 2: Freeze (`Handover`)!
    let freeze_started = Instant::now();
    let next_map = replace_subrange_in_map(
        &view.raw_map,
        first_slot,
        last_slot,
        SlotState::Handover,
        Some(engine.shard_state().identity.read().shard_id.clone()),
        Some(rec.move_id),
        view.version,
    )?;
    rec.state = MoveState::Handover;
    rec.updated_at = now_unix_micros();
    install_map_with_extra(engine, next_map, &[(move_record_key(rec.move_id), rec.encode()?)], &[])?;
    let handover_pos = current_sequence(Some(engine));

    {
        let mut guard = runtime.sync.state.lock();
        if let Some(slot) = guard.get_mut(&rec.move_id) {
            slot.handover = Some(HandoverPlan {
                requested_version,
                require_verify,
                freeze_started_at: freeze_started,
                handover_position: handover_pos,
            });
            slot.committed_summary = None;
            slot.failed_reason = None;
        }
        runtime.sync.cv.notify_all();
    }

    // Wait up to `timeout_ms` for Step 5 (`Committed`)!
    let deadline = Instant::now() + Duration::from_millis(timeout_ms.max(100));
    let mut summary = {
        let mut guard = runtime.sync.state.lock();
        loop {
            if let Some(slot) = guard.get(&rec.move_id) {
                if let Some(ref sum) = slot.committed_summary {
                    break Some(sum.clone());
                }
                if let Some(ref reason) = slot.failed_reason {
                    return Err(Error::sql_state("55000", reason.clone()));
                }
            }
            let now = Instant::now();
            if now >= deadline {
                break None;
            }
            let wait_for = deadline.saturating_duration_since(now);
            let _ = runtime.sync.cv.wait_for(&mut guard, wait_for);
        }
    };

    if summary.is_none() {
        // §12.5 Step 7: Timeout! Revert `Handover` -> `Exporting`; nothing was committed!
        {
            let mut guard = runtime.sync.state.lock();
            if let Some(slot) = guard.get_mut(&rec.move_id) {
                if let Some(ref raced_sum) = slot.committed_summary {
                    summary = Some(raced_sum.clone());
                } else {
                    slot.handover = None;
                }
            }
        }
        if summary.is_none() {
            let cur_view = engine.shard_state().map.load();
            let revert_map = replace_subrange_in_map(
                &cur_view.raw_map,
                first_slot,
                last_slot,
                SlotState::Exporting,
                Some(engine.shard_state().identity.read().shard_id.clone()),
                Some(rec.move_id),
                cur_view.version,
            )?;
            if let Some(mut cur_rec) = read_move_record(engine.db().as_ref(), rec.move_id)? {
                cur_rec.state = MoveState::Exporting;
                cur_rec.updated_at = now_unix_micros();
                install_map_with_extra(
                    engine,
                    revert_map,
                    &[(move_record_key(rec.move_id), cur_rec.encode()?)],
                    &[],
                )?;
            }
            return Err(Error::sql_state(
                "55000",
                format!(
                    "EXPORT SHARD RANGE ({first_slot}, {last_slot}) FINALIZE timed out after {timeout_ms} ms waiting for target Prepared; reverted to exporting"
                ),
            ));
        }
    }

    // Wait briefly (up to 1s) for `Done` ack so `no_server_ms` & `target_done` are immediately populated!
    let done_deadline = Instant::now() + Duration::from_millis(1_000);
    {
        let mut guard = runtime.sync.state.lock();
        while Instant::now() < done_deadline {
            if let Some(slot) = guard.get(&rec.move_id) {
                if slot.done_received {
                    if let Some(ref updated) = slot.committed_summary {
                        summary = Some(updated.clone());
                    }
                    break;
                }
            }
            let rem = done_deadline.saturating_duration_since(Instant::now());
            let _ = runtime.sync.cv.wait_for(&mut guard, rem);
        }
    }

    summary.ok_or_else(|| Error::storage("missing finalize summary"))
}

/// Execute `IMPORT ... ABORT [FORCE]`, `EXPORT ... ABORT`, or `ALTER SHARD MOVE (a, b) ABORT`.
pub fn execute_abort_move(
    engine: &Arc<StorageEngine>,
    first_slot: u16,
    last_slot: u16,
    side_filter: Option<MoveSide>,
    force: bool,
) -> Result<()> {
    let runtime = MoveRuntime::ensure_started(engine)?;
    let rec = find_move_by_range(engine.db().as_ref(), first_slot, last_slot, side_filter)?.ok_or_else(|| {
        Error::sql_state(
            "55000",
            format!("no active move found for slot range ({first_slot}, {last_slot})"),
        )
    })?;

    match rec.side {
        MoveSide::Source => {
            if !matches!(rec.state, MoveState::Exporting | MoveState::Handover) {
                return Err(Error::sql_state(
                    "55000",
                    format!(
                        "cannot abort source move {} in state {} (commit point already passed)",
                        rec.move_id,
                        rec.state.as_str()
                    ),
                ));
            }
            abort_source_move_internal(engine, &runtime, &rec, "aborted by administrator")?;
            Ok(())
        }
        MoveSide::Target => {
            if rec.state == MoveState::Prepared && !force {
                return Err(Error::sql_state(
                    "55000",
                    "target move is in-doubt in state prepared; verify source hdb_shard_moves and specify IMPORT SHARD RANGE ... ABORT FORCE or FINALIZE FORCE",
                ));
            }
            if !matches!(
                rec.state,
                MoveState::Copying | MoveState::CatchingUp | MoveState::Failed | MoveState::Prepared
            ) {
                return Err(Error::sql_state(
                    "55000",
                    format!(
                        "cannot abort target move {} in state {}",
                        rec.move_id,
                        rec.state.as_str()
                    ),
                ));
            }
            // Best-effort notify source if reachable
            let eng_notify = Arc::clone(engine);
            let rec_notify = rec.clone();
            runtime.handle.spawn(async move {
                if let Ok((mut stream, _, _)) = dial_best_source(&eng_notify, &rec_notify, true).await {
                    let req = MoveRequest::Abort {
                        move_id: rec_notify.move_id,
                        reason: "aborted on target".to_string(),
                    };
                    let _ = write_frame(&mut stream, req.kind(), &req).await;
                    let _ = read_response(&mut stream).await;
                }
            });
            abort_target_move_internal(engine, &runtime, &rec, "aborted by administrator")?;
            Ok(())
        }
        MoveSide::Drop => Err(Error::sql_state("55000", "cannot abort a DROP SHARD RANGE job")),
    }
}

/// Execute `IMPORT SHARD RANGE (first, last) FINALIZE FORCE` (in-doubt target resolution per §12.6).
pub fn execute_import_finalize_force(engine: &Arc<StorageEngine>, first_slot: u16, last_slot: u16) -> Result<()> {
    let runtime = MoveRuntime::ensure_started(engine)?;
    let mut rec =
        find_move_by_range(engine.db().as_ref(), first_slot, last_slot, Some(MoveSide::Target))?.ok_or_else(|| {
            Error::sql_state(
                "55000",
                format!("no active target move found for slot range ({first_slot}, {last_slot})"),
            )
        })?;
    if rec.state != MoveState::Prepared {
        return Err(Error::sql_state(
            "55000",
            format!(
                "IMPORT SHARD RANGE FINALIZE FORCE requires target state prepared, got {}",
                rec.state.as_str()
            ),
        ));
    }
    runtime.cancel_target_worker(rec.move_id);
    let ver = rec
        .shard_map_version_after
        .unwrap_or_else(|| engine.shard_state().map.load().version.saturating_add(1));
    let handover_pos = rec.handover_position.unwrap_or(0);
    complete_target_takeover(engine, &mut rec, ver, handover_pos, Instant::now())
}

/// Execute `DROP SHARD RANGE (first, last) [FORCE]` on a node holding `retained` slots (§12.7).
pub fn execute_drop_shard_range(
    engine: &Arc<StorageEngine>,
    first_slot: u16,
    last_slot: u16,
    force: bool,
) -> Result<u64> {
    let st = engine.shard_state();
    let view = st.map.load();
    if view.version == 0 || !view.confirmed {
        return Err(Error::sql_state("55000", "shard map is unset or unconfirmed"));
    }
    let mut retained_move_ids = Vec::new();
    let mut earliest_since_us: i64 = 0;
    for s in first_slot..=last_slot {
        let Some(r) = view.range_for_slot(s) else {
            return Err(Error::sql_state(
                "55000",
                format!("slot {s} is absent; DROP SHARD RANGE requires the entire range to be retained"),
            ));
        };
        if r.state != SlotState::Retained {
            return Err(Error::sql_state(
                "55000",
                format!(
                    "slot {s} is in state {}; DROP SHARD RANGE requires retained",
                    r.state.as_str()
                ),
            ));
        }
        if let Some(mid) = r.move_id {
            if !retained_move_ids.contains(&mid) {
                retained_move_ids.push(mid);
            }
        }
        earliest_since_us = earliest_since_us.max(r.since_time);
    }

    if !force {
        for &mid in &retained_move_ids {
            if let Some(mrec) = read_move_record(engine.db().as_ref(), mid)? {
                if mrec.side == MoveSide::Source && !mrec.target_done {
                    return Err(Error::sql_state(
                        "55000",
                        format!(
                            "cannot drop retained range ({first_slot}, {last_slot}): move {mid} has not yet recorded target_done (use FORCE to override)"
                        ),
                    ));
                }
            }
        }
        let retention_secs = st.drop_retention_secs.load(Ordering::Acquire);
        if retention_secs > 0 && earliest_since_us > 0 {
            let elapsed_us = now_unix_micros().saturating_sub(earliest_since_us);
            let required_us = (retention_secs as i64).saturating_mul(1_000_000);
            if elapsed_us < required_us {
                return Err(Error::sql_state(
                    "55000",
                    format!(
                        "cannot drop retained range ({first_slot}, {last_slot}): shard.drop_retention ({retention_secs}s) has not elapsed since handover (use FORCE to override)"
                    ),
                ));
            }
        }
    }

    let drop_id = Uuid::new_v4();
    let now_us = now_unix_micros();
    let mut drop_rec = MoveRecord {
        move_id: drop_id,
        side: MoveSide::Drop,
        first_slot,
        last_slot,
        state: MoveState::Dropping,
        peer_shard_id: None,
        peer_node_id: None,
        peer_addresses: Vec::new(),
        peer_epoch: None,
        started_at: now_us,
        updated_at: now_us,
        rows_copied: 0,
        bytes_copied: 0,
        pending_changes_cached: 0,
        source_position: None,
        handover_position: None,
        shard_map_version_after: Some(view.version),
        standby_acknowledged: false,
        target_done: true,
        last_error: None,
        freeze_ms: None,
        no_server_ms: None,
        copy_ms: None,
        catchup_ms: None,
        handover_ms: None,
        abort_reason: None,
        table_cursors: std::collections::BTreeMap::new(),
        acked_dirty_seq: 0,
    };
    write_move_record(engine, &drop_rec)?;

    let batch_rows = (st.move_batch_rows.load(Ordering::Relaxed) as usize).max(64);
    let deleted_rows = purge_range_rows(engine, first_slot, last_slot, batch_rows)?;

    // Install `Absent` for `[first_slot..=last_slot]` with NO map version bump (§12.7)!
    let cur_view = st.map.load();
    let next_map = replace_subrange_in_map(
        &cur_view.raw_map,
        first_slot,
        last_slot,
        SlotState::Absent,
        None,
        None,
        cur_view.version,
    )?;
    drop_rec.state = MoveState::Dropped;
    drop_rec.rows_copied = deleted_rows;
    drop_rec.updated_at = now_unix_micros();
    install_map_with_extra(engine, next_map, &[(move_record_key(drop_id), drop_rec.encode()?)], &[])?;

    Ok(deleted_rows)
}

// ============================================================================
// Internal helpers
// ============================================================================

fn abort_source_move_internal(
    engine: &StorageEngine,
    runtime: &MoveRuntime,
    rec: &MoveRecord,
    reason: &str,
) -> Result<()> {
    let view = engine.shard_state().map.load();
    let my_shard = engine.shard_state().identity.read().shard_id.clone();
    let next_map = replace_subrange_in_map(
        &view.raw_map,
        rec.first_slot,
        rec.last_slot,
        SlotState::Owned,
        Some(my_shard),
        None,
        view.version,
    )?;
    let dirty_keys = collect_all_dirty_keys(engine.db().as_ref(), rec.move_id)?;
    let mut updated = rec.clone();
    updated.state = MoveState::Aborted;
    updated.abort_reason = Some(reason.to_string());
    updated.pending_changes_cached = 0;
    updated.updated_at = now_unix_micros();
    install_map_with_extra(
        engine,
        next_map,
        &[(move_record_key(rec.move_id), updated.encode()?)],
        &dirty_keys,
    )?;

    let mut guard = runtime.sync.state.lock();
    if let Some(slot) = guard.get_mut(&rec.move_id) {
        slot.handover = None;
        slot.failed_reason = Some(format!("move aborted: {reason}"));
    }
    runtime.sync.cv.notify_all();
    Ok(())
}

fn abort_target_move_internal(
    engine: &Arc<StorageEngine>,
    runtime: &MoveRuntime,
    rec: &MoveRecord,
    reason: &str,
) -> Result<()> {
    runtime.cancel_target_worker(rec.move_id);

    // §12.6: Transition `importing` -> `retained`, purge partial copy, then `absent` + `aborted`!
    let view1 = engine.shard_state().map.load();
    let map_retained = replace_subrange_in_map(
        &view1.raw_map,
        rec.first_slot,
        rec.last_slot,
        SlotState::Retained,
        rec.peer_shard_id.clone(),
        Some(rec.move_id),
        view1.version,
    )?;
    install_map_with_extra(engine, map_retained, &[], &[])?;

    let batch_rows = (engine.shard_state().move_batch_rows.load(Ordering::Relaxed) as usize).max(64);
    let _ = purge_range_rows(engine, rec.first_slot, rec.last_slot, batch_rows)?;

    let view2 = engine.shard_state().map.load();
    let map_absent = replace_subrange_in_map(
        &view2.raw_map,
        rec.first_slot,
        rec.last_slot,
        SlotState::Absent,
        None,
        None,
        view2.version,
    )?;
    let mut updated = rec.clone();
    updated.state = MoveState::Aborted;
    updated.abort_reason = Some(reason.to_string());
    updated.updated_at = now_unix_micros();
    install_map_with_extra(
        engine,
        map_absent,
        &[(move_record_key(rec.move_id), updated.encode()?)],
        &[],
    )?;
    Ok(())
}

fn find_move_by_range(
    db: &rocksdb::DB,
    first_slot: u16,
    last_slot: u16,
    side_filter: Option<MoveSide>,
) -> Result<Option<MoveRecord>> {
    let mut records = list_move_records(db)?;
    // Prefer newest active move matching `(first_slot, last_slot)`.
    records.reverse();
    for r in &records {
        if r.first_slot == first_slot
            && r.last_slot == last_slot
            && r.state.is_active()
            && side_filter.is_none_or(|s| r.side == s)
        {
            return Ok(Some(r.clone()));
        }
    }
    for r in records {
        if r.first_slot == first_slot && r.last_slot == last_slot && side_filter.is_none_or(|s| r.side == s) {
            return Ok(Some(r));
        }
    }
    Ok(None)
}

fn ranges_overlap(a_lo: u16, a_hi: u16, b_lo: u16, b_hi: u16) -> bool {
    a_lo <= b_hi && b_lo <= a_hi
}

/// Splice `[first_slot..=last_slot]` into `base` with `new_state`, preserving all slots outside `[first_slot..=last_slot]`.
pub fn replace_subrange_in_map(
    base: &ShardMap,
    first_slot: u16,
    last_slot: u16,
    new_state: SlotState,
    owner_shard_id: Option<String>,
    move_id: Option<Uuid>,
    new_version: u64,
) -> Result<ShardMap> {
    let mut next_ranges = Vec::new();
    let now_us = now_unix_micros();

    for r in &base.ranges {
        if r.last < first_slot || r.first > last_slot {
            next_ranges.push(r.clone());
            continue;
        }
        if r.first < first_slot {
            let mut left = r.clone();
            left.last = first_slot - 1;
            next_ranges.push(left);
        }
        if r.last > last_slot {
            let mut right = r.clone();
            right.first = last_slot + 1;
            next_ranges.push(right);
        }
    }

    if new_state != SlotState::Absent {
        // Inherit `since_position` / `since_time` / `arrived_at_scn` when transitioning an existing range in-place.
        let prev = base
            .ranges
            .iter()
            .find(|r| r.first <= first_slot && r.last >= last_slot);
        let (since_pos, since_t, arr_scn) = match (new_state, prev) {
            (SlotState::Exporting | SlotState::Handover, Some(p)) => (p.since_position, p.since_time, p.arrived_at_scn),
            (SlotState::Owned, Some(p)) if p.state == SlotState::Exporting || p.state == SlotState::Handover => {
                (p.since_position, p.since_time, p.arrived_at_scn)
            }
            _ => (0, now_us, 0),
        };
        next_ranges.push(SlotRange {
            first: first_slot,
            last: last_slot,
            state: new_state,
            owner_shard_id,
            since_position: since_pos,
            since_time: since_t,
            arrived_at_scn: arr_scn,
            move_id,
        });
    }

    next_ranges.sort_by_key(|r| r.first);
    let mut out = base.clone();
    out.version = new_version;
    out.ranges = next_ranges;
    if new_version != base.version {
        out.set_at = crate::shard::identity::now_unix_secs() as i64;
    }
    out.normalize_and_validate()?;
    Ok(out)
}
