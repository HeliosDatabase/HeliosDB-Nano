//! PostgreSQL TCP server
//!
//! This module implements a TCP server that listens for PostgreSQL protocol
//! connections and spawns handlers for each connection.

use super::auth::{AuthManager, AuthMethod};
use super::handler::{ConnectionPolicy, PgConnectionHandler};
use super::ssl::{SecureConnection, SslConfig, SslMode, SslNegotiator};
use super::timeouts::ConnectionTimeouts;
use crate::{EmbeddedDatabase, Error, Result};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use tokio::io::BufWriter;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

/// Default PostgreSQL listen address (0.0.0.0:5432)
const DEFAULT_PG_ADDRESS: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 5432);

/// PostgreSQL server configuration
#[derive(Debug, Clone)]
pub struct PgServerConfig {
    /// Listen address
    pub address: SocketAddr,
    /// Authentication method
    pub auth_method: AuthMethod,
    /// Explicit development-only opt-in to unauthenticated non-loopback access.
    /// Defaults to false; enabling this exposes the database to any reachable client.
    pub allow_insecure_trust: bool,
    /// Maximum concurrent connections
    pub max_connections: usize,
    /// SSL/TLS configuration (optional)
    pub ssl_config: Option<SslConfig>,
    /// GH#28: connection-lifetime policy (`authentication_timeout`,
    /// `idle_session_timeout`, `idle_in_transaction_session_timeout`, TCP
    /// keepalive, utilisation warning). PostgreSQL defaults.
    pub timeouts: ConnectionTimeouts,
}

impl Default for PgServerConfig {
    fn default() -> Self {
        Self {
            address: DEFAULT_PG_ADDRESS,
            auth_method: AuthMethod::Trust,
            allow_insecure_trust: false,
            max_connections: 100,
            ssl_config: None,
            timeouts: ConnectionTimeouts::default(),
        }
    }
}

impl PgServerConfig {
    /// Create with custom address
    pub fn with_address(address: SocketAddr) -> Self {
        Self {
            address,
            ..Default::default()
        }
    }

    /// Set authentication method
    pub fn with_auth_method(mut self, method: AuthMethod) -> Self {
        self.auth_method = method;
        self
    }

    /// Permit trust authentication on non-loopback interfaces for isolated development.
    /// The server emits a warning when this override actually permits remote trust.
    pub fn with_allow_insecure_trust(mut self, allow: bool) -> Self {
        self.allow_insecure_trust = allow;
        self
    }

    /// Set maximum connections
    pub fn with_max_connections(mut self, max: usize) -> Self {
        self.max_connections = max;
        self
    }

    /// GH#28: set the connection-lifetime policy.
    pub fn with_timeouts(mut self, timeouts: ConnectionTimeouts) -> Self {
        self.timeouts = timeouts;
        self
    }

    /// Set SSL configuration
    pub fn with_ssl(mut self, ssl_config: SslConfig) -> Self {
        self.ssl_config = Some(ssl_config);
        self
    }

    /// Enable SSL with default test certificates
    pub fn with_ssl_test(mut self) -> Result<Self> {
        let ssl_config = SslConfig::new(SslMode::Allow, "certs/server.crt", "certs/server.key");
        self.ssl_config = Some(ssl_config);
        Ok(self)
    }
}

/// Spec R5.1: how many connections past `max_connections` are read at once, each for at
/// most [`CANCEL_PROBE_TIMEOUT`], to see whether they are a cancel request. PostgreSQL
/// serves those whatever the connection count, and a full server is exactly when an
/// operator needs one: every slot waiting for a table. Past this they are dropped unread,
/// as every connection over the limit used to be.
const CANCEL_PROBES: usize = 64;

/// See [`CANCEL_PROBES`]. A cancel request is 16 bytes sent at once.
const CANCEL_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Environment override for dedicated 1-worker PostgreSQL wire I/O shards:
/// `0` / `off` / `false` / `no` / `disabled` keeps connections on the listener runtime;
/// a positive integer sets the shard count (`1..=64`); unset uses detected L3 cache domains
/// (`2..=16`, falling back to `available_parallelism().clamp(4, 8)`) unless `TOKIO_WORKER_THREADS <= 1`.
const PGWIRE_IO_SHARDS_ENV: &str = "HELIOSDB_NANO_PGWIRE_IO_SHARDS";

#[cfg(target_os = "linux")]
mod linux_ccx {
    use std::collections::BTreeSet;
    use std::sync::OnceLock;

    const MAX_TRACKED_CPUS: usize = 256;
    const MAX_PINNED_DOMAINS: usize = 16;
    #[cfg(not(any(target_arch = "sparc", target_arch = "sparc64")))]
    const SO_INCOMING_CPU_OPT: libc::c_int = 49;
    #[cfg(any(target_arch = "sparc", target_arch = "sparc64"))]
    const SO_INCOMING_CPU_OPT: libc::c_int = 0x0033;

    pub(super) struct Topology {
        pub(super) domains: Vec<Vec<usize>>,
        cpu_to_domain: Vec<Option<usize>>,
    }

    fn parse_cpu_list(spec: &str, allowed: &[bool], out: &mut BTreeSet<usize>) {
        for part in spec.trim().split(',') {
            let tok = part.trim();
            if tok.is_empty() {
                continue;
            }
            if let Some((start_s, end_s)) = tok.split_once('-') {
                if let (Ok(start), Ok(end)) = (start_s.trim().parse::<usize>(), end_s.trim().parse::<usize>()) {
                    let hi = end.min(allowed.len().saturating_sub(1));
                    for cpu in start..=hi {
                        if allowed.get(cpu).copied().unwrap_or(false) {
                            out.insert(cpu);
                        }
                    }
                }
            } else if let Ok(cpu) = tok.parse::<usize>() {
                if allowed.get(cpu).copied().unwrap_or(false) {
                    out.insert(cpu);
                }
            }
        }
    }

    fn read_allowed_cpus() -> Vec<bool> {
        let mut allowed = vec![false; MAX_TRACKED_CPUS];
        // SAFETY: `cpu_set_t` is an opaque C bitset initialized via `zeroed` before `sched_getaffinity`.
        let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        let set_size = std::mem::size_of::<libc::cpu_set_t>();
        // SAFETY: `set` is writable for `set_size` bytes and pid `0` queries the current thread.
        if unsafe { libc::sched_getaffinity(0, set_size, &raw mut set) } != 0 {
            return allowed;
        }
        let cpu_set_cap = usize::try_from(libc::CPU_SETSIZE).unwrap_or(MAX_TRACKED_CPUS);
        let limit = MAX_TRACKED_CPUS.min(cpu_set_cap);
        for (cpu, slot) in allowed.iter_mut().enumerate().take(limit) {
            // SAFETY: `cpu < CPU_SETSIZE` and `set` was initialized by `sched_getaffinity`.
            if unsafe { libc::CPU_ISSET(cpu, &set) } {
                *slot = true;
            }
        }
        allowed
    }

    fn detect_topology() -> Topology {
        let allowed = read_allowed_cpus();
        let mut seen_groups: BTreeSet<Vec<usize>> = BTreeSet::new();
        for (cpu, is_allowed) in allowed.iter().enumerate() {
            if !*is_allowed {
                continue;
            }
            let path = format!("/sys/devices/system/cpu/cpu{cpu}/cache/index3/shared_cpu_list");
            let Ok(spec) = std::fs::read_to_string(&path) else {
                continue;
            };
            let mut members = BTreeSet::new();
            parse_cpu_list(&spec, &allowed, &mut members);
            if !members.is_empty() {
                seen_groups.insert(members.into_iter().collect());
            }
        }
        if seen_groups.len() < 2 {
            return Topology {
                domains: Vec::new(),
                cpu_to_domain: vec![None; MAX_TRACKED_CPUS],
            };
        }
        let domains: Vec<Vec<usize>> = seen_groups.into_iter().take(MAX_PINNED_DOMAINS).collect();
        let mut cpu_to_domain = vec![None; MAX_TRACKED_CPUS];
        for (dom_idx, cpus) in domains.iter().enumerate() {
            for &cpu in cpus {
                if let Some(slot) = cpu_to_domain.get_mut(cpu) {
                    *slot = Some(dom_idx);
                }
            }
        }
        Topology { domains, cpu_to_domain }
    }

    pub(super) fn topology() -> &'static Topology {
        static TOPOLOGY: OnceLock<Topology> = OnceLock::new();
        TOPOLOGY.get_or_init(detect_topology)
    }

    pub(super) fn domain_count() -> usize {
        topology().domains.len()
    }

    pub(super) fn pin_current_thread_to_domain(domain_idx: usize) -> bool {
        let Some(cpus) = topology().domains.get(domain_idx) else {
            return false;
        };
        // SAFETY: `cpu_set_t` is an opaque C bitset initialized to zero before `CPU_SET`.
        let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        let mut added = false;
        let cpu_set_cap = usize::try_from(libc::CPU_SETSIZE).unwrap_or(MAX_TRACKED_CPUS);
        for &cpu in cpus {
            if cpu < cpu_set_cap {
                // SAFETY: `cpu < CPU_SETSIZE` and `set` is uniquely owned here.
                unsafe { libc::CPU_SET(cpu, &mut set) };
                added = true;
            }
        }
        if !added {
            return false;
        }
        // SAFETY: `set` is a valid initialized `cpu_set_t` for pid `0` (current thread).
        unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &raw const set) == 0 }
    }

    pub(super) fn socket_incoming_domain(raw_fd: i32) -> Option<usize> {
        let mut cpu: libc::c_int = -1;
        let mut len = libc::socklen_t::try_from(std::mem::size_of::<libc::c_int>()).ok()?;
        // SAFETY: `raw_fd` is a valid open socket and `cpu` / `len` point to stack storage.
        let rc = unsafe {
            libc::getsockopt(
                raw_fd,
                libc::SOL_SOCKET,
                SO_INCOMING_CPU_OPT,
                (&raw mut cpu).cast::<libc::c_void>(),
                &raw mut len,
            )
        };
        if rc != 0 || cpu < 0 {
            return None;
        }
        let cpu_idx = usize::try_from(cpu).ok()?;
        topology().cpu_to_domain.get(cpu_idx).copied().flatten()
    }
}

#[cfg(not(target_os = "linux"))]
mod linux_ccx {
    pub(super) const fn domain_count() -> usize {
        0
    }

    pub(super) const fn pin_current_thread_to_domain(_domain_idx: usize) -> bool {
        false
    }

    pub(super) const fn socket_incoming_domain(_raw_fd: i32) -> Option<usize> {
        None
    }
}

#[inline]
fn raw_stream_fd(stream: &TcpStream) -> Option<i32> {
    #[cfg(unix)]
    {
        Some(std::os::fd::AsRawFd::as_raw_fd(stream))
    }
    #[cfg(not(unix))]
    {
        let _ = stream;
        None
    }
}

/// RAII ticket maintaining per-shard load counts and dynamic `c = 1` same-CCX pinning.
pub(super) struct ShardAffinityTicket {
    home_domain: usize,
    shard_domain: Arc<std::sync::atomic::AtomicUsize>,
    has_domain_affinity: bool,
    tick: u8,
    total_live: Arc<std::sync::atomic::AtomicUsize>,
    shard_load: Arc<std::sync::atomic::AtomicUsize>,
    shard_last_idle_secs: Arc<std::sync::atomic::AtomicU64>,
    clock_base: std::time::Instant,
}

impl ShardAffinityTicket {
    #[inline]
    pub(super) fn on_message_received(&mut self, raw_fd: Option<i32>) {
        use std::sync::atomic::Ordering;
        if !self.has_domain_affinity {
            return;
        }
        let total = self.total_live.load(Ordering::Relaxed);
        if total > 3 {
            if self.shard_domain.load(Ordering::Relaxed) != self.home_domain
                && linux_ccx::pin_current_thread_to_domain(self.home_domain)
            {
                self.shard_domain.store(self.home_domain, Ordering::Relaxed);
            }
            return;
        }
        let check_now = self.tick < 4 || self.tick.trailing_zeros() >= 6;
        self.tick = self.tick.wrapping_add(1);
        if !check_now {
            return;
        }
        if let Some(fd) = raw_fd {
            if let Some(peer_domain) = linux_ccx::socket_incoming_domain(fd) {
                if self.shard_domain.load(Ordering::Relaxed) != peer_domain
                    && linux_ccx::pin_current_thread_to_domain(peer_domain)
                {
                    self.shard_domain.store(peer_domain, Ordering::Relaxed);
                }
            }
        }
    }
}

impl Drop for ShardAffinityTicket {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering;
        if self.has_domain_affinity
            && self.shard_domain.load(Ordering::Relaxed) != self.home_domain
            && linux_ccx::pin_current_thread_to_domain(self.home_domain)
        {
            self.shard_domain.store(self.home_domain, Ordering::Relaxed);
        }
        let prev = self.shard_load.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            self.shard_last_idle_secs
                .store(self.clock_base.elapsed().as_secs(), Ordering::Release);
        }
        self.total_live.fetch_sub(1, Ordering::AcqRel);
    }
}

const DEFAULT_SHARD_IDLE_RETIRE_SECS: u64 = 10;

struct PgIoShardSlot {
    rt: parking_lot::Mutex<Option<tokio::runtime::Runtime>>,
    has_rt: std::sync::atomic::AtomicBool,
    load: Arc<std::sync::atomic::AtomicUsize>,
    domain: Arc<std::sync::atomic::AtomicUsize>,
    last_idle_secs: Arc<std::sync::atomic::AtomicU64>,
}

/// Pool of lazily-initialized 1-worker multi-thread Tokio runtimes for PostgreSQL wire
/// connections, pinned 1-per-L3-CCX when multi-CCX topology is detected, with idle
/// non-zero shard retirement when concurrency collapses back toward `c = 1`.
struct PgIoShards {
    slots: Box<[PgIoShardSlot]>,
    next: std::sync::atomic::AtomicUsize,
    total_live: Arc<std::sync::atomic::AtomicUsize>,
    has_domain_affinity: bool,
    created_at: std::time::Instant,
    idle_retire_secs: u64,
    /// Threads a shard may have besides its worker ([`Self::new`]).
    blocking_threads: usize,
}

/// Fewest threads a shard may have besides its worker.
const MIN_SHARD_BLOCKING_THREADS: usize = 32;

impl PgIoShards {
    /// `max_connections`: the listener's limit, and so the most sessions one shard can
    /// serve. A session that waits (for a row, a table, a commit another session has
    /// to finish) does it on a thread of its own, and the shard goes on with its other
    /// sessions on another one. The session waited for may be one of them, so there
    /// must be a thread left when all the others wait: a session holds one at most.
    /// Idle threads end by themselves.
    fn new(max_connections: usize) -> Self {
        let domains = linux_ccx::domain_count();
        let count = Self::configured_shard_count(domains);
        let mut shards = Self::with_shard_count_and_idle_secs(
            count,
            domains >= 2 && count == domains,
            DEFAULT_SHARD_IDLE_RETIRE_SECS,
        );
        shards.blocking_threads = max_connections.max(MIN_SHARD_BLOCKING_THREADS);
        shards
    }

    fn with_shard_count_and_idle_secs(count: usize, has_domain_affinity: bool, idle_retire_secs: u64) -> Self {
        let mut vec = Vec::with_capacity(count);
        for idx in 0..count {
            vec.push(PgIoShardSlot {
                rt: parking_lot::Mutex::new(None),
                has_rt: std::sync::atomic::AtomicBool::new(false),
                load: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                domain: Arc::new(std::sync::atomic::AtomicUsize::new(idx)),
                last_idle_secs: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            });
        }
        Self {
            slots: vec.into_boxed_slice(),
            next: std::sync::atomic::AtomicUsize::new(0),
            total_live: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            has_domain_affinity,
            created_at: std::time::Instant::now(),
            idle_retire_secs,
            blocking_threads: MIN_SHARD_BLOCKING_THREADS,
        }
    }

    fn configured_shard_count(detected_domains: usize) -> usize {
        if let Some(raw) = std::env::var_os(PGWIRE_IO_SHARDS_ENV) {
            if let Some(s) = raw.to_str() {
                let trimmed = s.trim();
                if matches!(
                    trimmed.to_ascii_lowercase().as_str(),
                    "0" | "off" | "false" | "no" | "disabled"
                ) {
                    return 0;
                }
                if let Ok(parsed) = trimmed.parse::<usize>() {
                    return parsed.clamp(1, 64);
                }
            }
        }
        if std::env::var("TOKIO_WORKER_THREADS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .is_some_and(|n| n <= 1)
        {
            return 0;
        }
        if (2..=16).contains(&detected_domains) {
            detected_domains
        } else {
            std::thread::available_parallelism().map_or(8, |n| n.get().clamp(4, 8))
        }
    }

    fn min_load_slot(&self, start: usize, min_load: usize) -> usize {
        use std::sync::atomic::Ordering;
        let len = self.slots.len();
        for step in 0..len {
            let cand = (start + step) % len;
            if self
                .slots
                .get(cand)
                .is_some_and(|s| s.load.load(Ordering::Relaxed) == min_load)
            {
                return cand;
            }
        }
        start
    }

    fn maybe_retire_idle_shards(&self, keep_idx: usize) {
        use std::sync::atomic::Ordering;
        let now_secs = self.created_at.elapsed().as_secs();
        for (idx, slot) in self.slots.iter().enumerate() {
            if idx == 0 || idx == keep_idx || !slot.has_rt.load(Ordering::Acquire) {
                continue;
            }
            if slot.load.load(Ordering::Acquire) != 0 {
                continue;
            }
            let idle_since = slot.last_idle_secs.load(Ordering::Acquire);
            if now_secs.saturating_sub(idle_since) < self.idle_retire_secs {
                continue;
            }
            let Some(mut guard) = slot.rt.try_lock() else {
                continue;
            };
            if slot.load.load(Ordering::Acquire) == 0 {
                let latest_idle = slot.last_idle_secs.load(Ordering::Acquire);
                if now_secs.saturating_sub(latest_idle) >= self.idle_retire_secs {
                    if let Some(rt) = guard.take() {
                        slot.has_rt.store(false, Ordering::Release);
                        drop(guard);
                        rt.shutdown_background();
                    }
                }
            }
        }
    }

    fn pick_handle(&self, stream: &TcpStream) -> Option<(tokio::runtime::Handle, ShardAffinityTicket)> {
        use std::sync::atomic::Ordering;
        let len = self.slots.len();
        if len == 0 {
            return None;
        }
        let on_multi_thread = tokio::runtime::Handle::try_current()
            .is_ok_and(|h| matches!(h.runtime_flavor(), tokio::runtime::RuntimeFlavor::MultiThread));
        if !on_multi_thread {
            return None;
        }
        let incoming_dom = if self.has_domain_affinity {
            raw_stream_fd(stream)
                .and_then(linux_ccx::socket_incoming_domain)
                .filter(|&d| d < len)
        } else {
            None
        };
        let total_before = self.total_live.load(Ordering::Relaxed);
        let rr = self.next.fetch_add(1, Ordering::Relaxed) % len;
        let mut min_load = usize::MAX;
        for slot in &self.slots {
            let l = slot.load.load(Ordering::Relaxed);
            if l < min_load {
                min_load = l;
            }
        }
        let idx = if total_before < 3 {
            incoming_dom.unwrap_or_else(|| self.min_load_slot(rr, min_load))
        } else {
            match incoming_dom {
                Some(dom)
                    if self
                        .slots
                        .get(dom)
                        .is_some_and(|s| s.load.load(Ordering::Relaxed) == min_load) =>
                {
                    dom
                }
                _ => self.min_load_slot(rr, min_load),
            }
        };
        let slot = self.slots.get(idx)?;
        let pin_on_start = self.has_domain_affinity;
        let (handle, ticket) = {
            let mut rt_guard = slot.rt.lock();
            if rt_guard.is_none() {
                let mut builder = tokio::runtime::Builder::new_multi_thread();
                builder
                    .worker_threads(1)
                    .max_blocking_threads(self.blocking_threads)
                    .thread_stack_size(crate::stack_guard::STATEMENT_THREAD_STACK)
                    .thread_name(format!("pgwire-io-{idx}"))
                    .enable_all();
                if pin_on_start {
                    let pinned_first = Arc::new(AtomicBool::new(false));
                    let slot_domain = Arc::clone(&slot.domain);
                    builder.on_thread_start(move || {
                        if !pinned_first.swap(true, Ordering::AcqRel) && linux_ccx::pin_current_thread_to_domain(idx) {
                            slot_domain.store(idx, Ordering::Relaxed);
                        }
                    });
                }
                *rt_guard = builder.build().ok();
                if rt_guard.is_some() {
                    slot.has_rt.store(true, Ordering::Release);
                }
            }
            let handle = rt_guard.as_ref()?.handle().clone();
            slot.load.fetch_add(1, Ordering::AcqRel);
            self.total_live.fetch_add(1, Ordering::AcqRel);
            let ticket = ShardAffinityTicket {
                home_domain: idx,
                shard_domain: Arc::clone(&slot.domain),
                has_domain_affinity: self.has_domain_affinity,
                tick: 0,
                total_live: Arc::clone(&self.total_live),
                shard_load: Arc::clone(&slot.load),
                shard_last_idle_secs: Arc::clone(&slot.last_idle_secs),
                clock_base: self.created_at,
            };
            (handle, ticket)
        };
        if total_before <= 2 {
            self.maybe_retire_idle_shards(idx);
        }
        Some((handle, ticket))
    }
}

impl Drop for PgIoShards {
    fn drop(&mut self) {
        let mut rts = Vec::new();
        for slot in &self.slots {
            if let Some(rt) = slot.rt.lock().take() {
                slot.has_rt.store(false, std::sync::atomic::Ordering::Release);
                rts.push(rt);
            }
        }
        if rts.is_empty() {
            return;
        }
        let shutdown_all = |runtimes: Vec<tokio::runtime::Runtime>| {
            for rt in runtimes {
                rt.shutdown_timeout(std::time::Duration::from_secs(2));
            }
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<tokio::runtime::Runtime>>(1);
            match std::thread::Builder::new()
                .name("pgwire-io-stop".to_string())
                .spawn(move || {
                    if let Ok(runtimes) = rx.recv() {
                        shutdown_all(runtimes);
                    }
                }) {
                Ok(join_handle) => {
                    let _ = tx.send(rts);
                    let _ = join_handle.join();
                }
                Err(_) => {
                    for rt in rts {
                        rt.shutdown_background();
                    }
                }
            }
        } else {
            shutdown_all(rts);
        }
    }
}

/// PostgreSQL server
pub struct PgServer {
    config: PgServerConfig,
    database: Arc<EmbeddedDatabase>,
    auth_manager: Arc<AuthManager>,
    ssl_negotiator: Option<Arc<SslNegotiator>>,
    connection_limiter: Arc<Semaphore>,
    /// Spec R5.1: connections read for a cancel request while `max_connections` are in
    /// use ([`CANCEL_PROBES`]).
    cancel_probes: Arc<Semaphore>,
    /// GH#28: edge trigger for the utilisation WARN — `true` while in-use
    /// connections are at or above `max_connections_warn_percent`, so the
    /// line is logged once per crossing, never once per accept.
    utilisation_warned: AtomicBool,
    io_shards: PgIoShards,
}

impl PgServer {
    /// Refuse `AuthMethod::Trust` on a non-loopback listener. v3.26.0
    /// safety gate: silently accepting any client on a public interface
    /// is a footgun, so the server refuses to start in that
    /// configuration. SCRAM-SHA-256 and CleartextPassword stay available
    /// for non-loopback deployments.
    fn enforce_trust_loopback_only(config: &PgServerConfig, effective_method: AuthMethod) -> Result<()> {
        if matches!(effective_method, AuthMethod::Trust) && !config.address.ip().is_loopback() {
            if config.allow_insecure_trust {
                tracing::warn!(address = %config.address,
                    "INSECURE DEVELOPMENT OVERRIDE: trust authentication on a non-loopback listener permits unauthenticated database access. Do not use in production.");
                return Ok(());
            }
            return Err(Error::authentication(format!(
                "AuthMethod::Trust is only permitted on loopback (127.0.0.1, ::1) listeners; \
                 binding to {} requires a non-trust auth method (password, scram-sha-256). \
                 Switch the auth method or bind to 127.0.0.1. For isolated development only, \
                 explicitly opt in with --allow-insecure-trust.",
                config.address
            )));
        }
        Ok(())
    }

    /// Create a new PostgreSQL server
    pub fn new(config: PgServerConfig, database: Arc<EmbeddedDatabase>) -> Result<Self> {
        Self::enforce_trust_loopback_only(&config, config.auth_method)?;

        let auth_manager = Arc::new(AuthManager::new(config.auth_method).with_default_users());

        // Initialize SSL negotiator if SSL is configured
        let ssl_negotiator = if let Some(ref ssl_config) = config.ssl_config {
            Some(Arc::new(SslNegotiator::new(ssl_config.clone())?))
        } else {
            None
        };

        let connection_limiter = Arc::new(Semaphore::new(config.max_connections));
        // v07.2: `pg_settings` / `current_setting('max_connections')` report the
        // limit this listener enforces, as `SHOW max_connections` does.
        database.publish_listener_limit(config.max_connections);
        let io_shards = PgIoShards::new(config.max_connections);

        Ok(Self {
            config,
            database,
            auth_manager,
            ssl_negotiator,
            connection_limiter,
            cancel_probes: Arc::new(Semaphore::new(CANCEL_PROBES)),
            utilisation_warned: AtomicBool::new(false),
            io_shards,
        })
    }

    /// Create server with custom authentication manager
    pub fn with_auth_manager(
        config: PgServerConfig,
        database: Arc<EmbeddedDatabase>,
        auth_manager: AuthManager,
    ) -> Result<Self> {
        Self::with_shared_auth_manager(config, database, Arc::new(auth_manager))
    }

    /// Create server sharing an already-built authentication manager.
    ///
    /// The daemon builds ONE [`AuthManager`] and hands the same `Arc` to both this
    /// listener and the HTTP auth policy, so the wire protocol and the HTTP API can
    /// never disagree about which users/credentials are valid.
    pub fn with_shared_auth_manager(
        config: PgServerConfig,
        database: Arc<EmbeddedDatabase>,
        auth_manager: Arc<AuthManager>,
    ) -> Result<Self> {
        // Apply the trust-loopback gate using the AuthManager's method
        // (the user may have constructed it with a different method
        // than `config.auth_method`).
        let effective_method = auth_manager.method();
        Self::enforce_trust_loopback_only(&config, effective_method)?;

        // Initialize SSL negotiator if SSL is configured
        let ssl_negotiator = if let Some(ref ssl_config) = config.ssl_config {
            Some(Arc::new(SslNegotiator::new(ssl_config.clone())?))
        } else {
            None
        };

        let connection_limiter = Arc::new(Semaphore::new(config.max_connections));
        // v07.2: `pg_settings` / `current_setting('max_connections')` report the
        // limit this listener enforces, as `SHOW max_connections` does.
        database.publish_listener_limit(config.max_connections);
        let io_shards = PgIoShards::new(config.max_connections);

        Ok(Self {
            config,
            database,
            auth_manager,
            ssl_negotiator,
            connection_limiter,
            cancel_probes: Arc::new(Semaphore::new(CANCEL_PROBES)),
            utilisation_warned: AtomicBool::new(false),
            io_shards,
        })
    }

    /// GH#28: WARN once when in-use connections cross
    /// `max_connections_warn_percent` of `max_connections`, and re-arm when
    /// utilisation drops back below it. `Semaphore::available_permits()` is
    /// the single source of truth — no side counter.
    fn maybe_warn_utilisation(&self) {
        self.config.timeouts.maybe_warn_utilisation(
            "PostgreSQL",
            &self.utilisation_warned,
            &self.connection_limiter,
            self.config.max_connections,
        );
    }

    /// Start the server and listen for connections
    ///
    /// This method runs the server loop and does not return unless an error occurs.
    /// Use `tokio::spawn()` to run it in the background.
    pub async fn serve(&self) -> Result<()> {
        #[cfg(unix)]
        if self.config.address.port() != 0 {
            let workers = std::thread::available_parallelism()
                .map(|n| n.get().clamp(2, 8))
                .unwrap_or(4);
            let mut listeners = Vec::with_capacity(workers);
            let mut reuse_ok = true;
            for _ in 0..workers {
                let domain = socket2::Domain::for_address(self.config.address);
                let Ok(sock) = socket2::Socket::new(domain, socket2::Type::STREAM, Some(socket2::Protocol::TCP)) else {
                    reuse_ok = false;
                    break;
                };
                if sock.set_reuse_address(true).is_err()
                    || sock.set_reuse_port(true).is_err()
                    || sock.set_nonblocking(true).is_err()
                    || sock.bind(&self.config.address.into()).is_err()
                    || sock.listen(1024).is_err()
                {
                    reuse_ok = false;
                    break;
                }
                let std_listener = std::net::TcpListener::from(sock);
                match TcpListener::from_std(std_listener) {
                    Ok(l) => listeners.push(l),
                    Err(_) => {
                        reuse_ok = false;
                        break;
                    }
                }
            }
            if reuse_ok && listeners.len() == workers {
                tracing::info!(
                    "PostgreSQL SO_REUSEPORT listener armed on {} ({} accept queues)",
                    self.config.address,
                    workers
                );
                let futs = listeners.into_iter().map(|listener| self.accept_loop(listener, None));
                let _ = futures::future::try_join_all(futs).await?;
                return Ok(());
            }
        }

        let listener = TcpListener::bind(self.config.address)
            .await
            .map_err(|e| Error::network(format!("Failed to bind to {}: {}", self.config.address, e)))?;

        self.serve_with_listener(listener).await
    }

    /// Serve an already-bound listener, allowing startup to fail before readiness.
    pub async fn serve_with_listener(&self, listener: TcpListener) -> Result<()> {
        self.accept_loop(listener, None).await
    }

    /// [`Self::serve_with_listener`], each accepted connection served by the
    /// database `databases` holds at accept time instead of the one this
    /// server was built with.
    ///
    /// Spec P1.3: a physical standby opens its listener before its serving
    /// store exists (a bootstrap copy, or a directory it may not adopt) and
    /// serves an empty placeholder until then; when the store is attached the
    /// start path publishes it here, and every later connection is served by
    /// it. One listener throughout, so a client is never refused in between.
    /// A session already accepted keeps its database (the PostgreSQL wire's
    /// standby guard tells a placeholder session to reconnect).
    pub async fn serve_with_listener_dynamic(
        &self,
        listener: TcpListener,
        databases: tokio::sync::watch::Receiver<Arc<EmbeddedDatabase>>,
    ) -> Result<()> {
        self.accept_loop(listener, Some(databases)).await
    }

    async fn accept_loop(
        &self,
        listener: TcpListener,
        databases: Option<tokio::sync::watch::Receiver<Arc<EmbeddedDatabase>>>,
    ) -> Result<()> {
        let mut effective_config = self.config.clone();
        effective_config.address = listener
            .local_addr()
            .map_err(|e| Error::network(format!("Cannot inspect PostgreSQL listener: {e}")))?;
        Self::enforce_trust_loopback_only(&effective_config, self.auth_manager.method())?;
        let ssl_enabled = self.ssl_negotiator.is_some();
        tracing::info!(
            "PostgreSQL server listening on {} (auth: {:?}, ssl: {})",
            effective_config.address,
            self.auth_manager.method(),
            if ssl_enabled { "enabled" } else { "disabled" }
        );

        loop {
            match listener.accept().await {
                Ok((stream, addr)) => {
                    // TCP_NODELAY (low-latency responses) + SO_KEEPALIVE (GH#28:
                    // half-open peers are reaped by the kernel). Never fatal.
                    if let Err(e) = super::timeouts::apply_socket_options(&stream, &self.config.timeouts) {
                        tracing::warn!("Failed to apply socket options for {}: {}", addr, e);
                    }

                    // Enforce max_connections via semaphore
                    let permit = match Arc::clone(&self.connection_limiter).try_acquire_owned() {
                        Ok(permit) => permit,
                        Err(_) => {
                            tracing::warn!(
                                "Connection limit reached ({}), rejecting {}",
                                self.config.max_connections,
                                addr
                            );
                            // Unless it is a cancel request (`CANCEL_PROBES`).
                            if let Ok(probe) = Arc::clone(&self.cancel_probes).try_acquire_owned() {
                                let ssl_negotiator = self.ssl_negotiator.clone();
                                tokio::spawn(async move {
                                    let _probe = probe;
                                    let _ = tokio::time::timeout(
                                        CANCEL_PROBE_TIMEOUT,
                                        Self::serve_cancel_only(stream, ssl_negotiator),
                                    )
                                    .await;
                                });
                            } else {
                                drop(stream);
                            }
                            continue;
                        }
                    };

                    tracing::debug!("Accepted connection from {}", addr);
                    self.maybe_warn_utilisation();

                    // Spec P5.2 §1: registered BEFORE its database is chosen,
                    // so a termination published after this point (a fence,
                    // a promotion) cannot miss a session served by what the
                    // node was before it.
                    let ticket = super::sessions::registry().admit(Some(addr.to_string()));
                    let ticket_id = ticket.id();
                    let database = match &databases {
                        Some(current) => Arc::clone(&current.borrow()),
                        None => Arc::clone(&self.database),
                    };
                    // Spec P5.2 §8.A: which database serves it — a promotion
                    // waits until no session of the standby's store is left,
                    // and spares the placeholder's.
                    ticket.serve(database.storage.instance_id());
                    let auth_manager = Arc::clone(&self.auth_manager);
                    let ssl_negotiator = self.ssl_negotiator.clone();
                    // GH#28: ONE absolute authentication deadline, computed here
                    // and shared by the pre-startup reads, the TLS accept and the
                    // handler's startup / password / SCRAM round trips.
                    let policy = ConnectionPolicy::at_accept(self.config.timeouts.clone(), self.config.max_connections);

                    // Spawn a new task for each connection. `_permit` is declared
                    // FIRST so it drops LAST — after the handler's `Drop` has
                    // rolled back and released the session — and it is never
                    // cloned or moved: the slot is released exactly once.
                    let task = if let Some((shard_handle, shard_ticket)) = self.io_shards.pick_handle(&stream) {
                        match stream.into_std() {
                            Ok(std_stream) => shard_handle.spawn(async move {
                                let _permit = permit;
                                let stream = match TcpStream::from_std(std_stream) {
                                    Ok(s) => s,
                                    Err(e) => {
                                        tracing::error!("Failed to re-register socket for {}: {}", addr, e);
                                        return;
                                    }
                                };
                                if let Err(e) = Self::handle_connection(
                                    stream,
                                    database,
                                    auth_manager,
                                    ssl_negotiator,
                                    policy,
                                    ticket,
                                    Some(shard_ticket),
                                )
                                .await
                                {
                                    tracing::error!("Connection error from {}: {}", addr, e);
                                }
                            }),
                            Err(e) => {
                                drop(shard_ticket);
                                tracing::error!("Failed to detach accepted socket for {}: {}", addr, e);
                                tokio::spawn(async move {
                                    let _permit = permit;
                                })
                            }
                        }
                    } else {
                        tokio::spawn(async move {
                            let _permit = permit;
                            if let Err(e) = Self::handle_connection(
                                stream,
                                database,
                                auth_manager,
                                ssl_negotiator,
                                policy,
                                ticket,
                                None,
                            )
                            .await
                            {
                                tracing::error!("Connection error from {}: {}", addr, e);
                            }
                        })
                    };
                    // A session that does not end when told is closed with its task.
                    super::sessions::registry().attach_abort(ticket_id, task.abort_handle());
                }
                Err(e) => {
                    tracing::error!("Failed to accept connection: {}", e);
                    // Accept errors (e.g. EMFILE at fd exhaustion) return
                    // immediately — without a pause this loop busy-spins at
                    // 100% CPU exactly when the process is resource-starved.
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
        }
    }

    /// Handle a single connection with optional SSL/TLS
    ///
    /// GH#28: the whole pre-authentication region — both header reads, the
    /// SSL answer and the TLS handshake — runs under the ONE absolute
    /// `authentication_timeout` deadline computed at accept; the same instant
    /// then bounds startup / password / SCRAM inside `handler.handle()`. On
    /// expiry NOTHING is written to the unauthenticated peer (fail closed;
    /// PostgreSQL `_exit(1)`s), the half-built stream is dropped and the
    /// permit goes with the task. No code path resumes the stream after an
    /// expiry: `read_exact` / TLS accept / `write_all` are not cancel-safe.
    async fn handle_connection(
        stream: TcpStream,
        database: Arc<EmbeddedDatabase>,
        auth_manager: Arc<AuthManager>,
        ssl_negotiator: Option<Arc<SslNegotiator>>,
        policy: ConnectionPolicy,
        ticket: super::sessions::SessionTicket,
        shard_ticket: Option<ShardAffinityTicket>,
    ) -> Result<()> {
        let auth_deadline = policy.auth_deadline;
        let negotiate = Self::negotiate(stream, database, auth_manager, ssl_negotiator, policy);
        let negotiated = match auth_deadline {
            Some(at) => match tokio::time::timeout_at(at, negotiate).await {
                Ok(negotiated) => negotiated?,
                Err(_elapsed) => {
                    // DEBUG, not higher: internet scanners produce this at volume.
                    tracing::debug!("authentication_timeout expired before startup completed; closing");
                    return Ok(());
                }
            },
            None => negotiate.await?,
        };
        // A cancel request: done, and the connection ends with no answer.
        let Some(mut handler) = negotiated else {
            return Ok(());
        };
        handler.attach_session_ticket(ticket);
        handler.handle_with_shard_ticket(shard_ticket).await
    }

    /// Pre-startup negotiation: read the 8-byte request header, answer /
    /// perform SSL, and build the handler for the resulting stream (plain or
    /// TLS). All three outcomes yield the same handler type. `None`: it was a cancel
    /// request, which is served here and asks for nothing more.
    async fn negotiate(
        mut stream: TcpStream,
        database: Arc<EmbeddedDatabase>,
        auth_manager: Arc<AuthManager>,
        ssl_negotiator: Option<Arc<SslNegotiator>>,
        policy: ConnectionPolicy,
    ) -> Result<Option<PgConnectionHandler<BufWriter<SecureConnection<TcpStream>>>>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let peer_addr = stream.peer_addr().ok();

        // Read message length + request code; if the client probes GSSENCRequest
        // (80877104) first, decline with 'N' and read the follow-up SSLRequest or
        // StartupMessage header on the same connection.
        let mut len_buf = [0u8; 4];
        let mut code_buf = [0u8; 4];
        let mut code: i32;
        let mut gss_declined = false;
        loop {
            stream
                .read_exact(&mut len_buf)
                .await
                .map_err(|e| Error::network(format!("Failed to read message length: {}", e)))?;
            stream
                .read_exact(&mut code_buf)
                .await
                .map_err(|e| Error::network(format!("Failed to read request code: {}", e)))?;
            code = i32::from_be_bytes(code_buf);
            if !gss_declined && i32::from_be_bytes(len_buf) == 8 && code == super::ssl::GSSENC_REQUEST_CODE {
                gss_declined = true;
                stream
                    .write_all(b"N")
                    .await
                    .map_err(|e| Error::network(format!("Failed to send GSSENC rejection: {}", e)))?;
                stream
                    .flush()
                    .await
                    .map_err(|e| Error::network(format!("Failed to flush stream: {}", e)))?;
                continue;
            }
            break;
        }

        // Spec R5.1: PostgreSQL's cancel, ahead of everything a real connection is asked:
        // a client sends it in the clear on a connection of its own, and is told nothing.
        // What it reaches is a wait for a table lock (`storage::table_locks`).
        if code == super::ssl::CANCEL_REQUEST_CODE {
            Self::serve_cancel_request(&mut stream).await?;
            return Ok(None);
        }
        let is_ssl_request = code == super::ssl::SSL_REQUEST_CODE;

        // Handle SSL negotiation based on configuration
        if let Some(negotiator) = ssl_negotiator {
            if is_ssl_request {
                // Negotiate SSL
                let ssl_accepted = negotiator.negotiate(&mut stream, true).await?;

                if ssl_accepted {
                    // Upgrade connection to TLS
                    if let Some(acceptor) = negotiator.acceptor() {
                        tracing::debug!("Upgrading connection to TLS");
                        let tls_stream = acceptor
                            .accept(stream)
                            .await
                            .map_err(|e| Error::network(format!("TLS handshake failed: {}", e)))?;

                        // Capture the negotiated key-exchange group (PQ
                        // hybrid `X25519MLKEM768` vs classical `X25519`/etc.)
                        // before the stream is wrapped — `.get_ref().1` is
                        // the `&ServerConnection`, which derefs to
                        // `CommonState`.
                        let kx_group = tls_stream
                            .get_ref()
                            .1
                            .negotiated_key_exchange_group()
                            .map(|g| format!("{:?}", g.name()));
                        if let Some(group) = &kx_group {
                            tracing::debug!("PostgreSQL TLS connection negotiated key-exchange group: {}", group);
                        }

                        let secure_conn = SecureConnection::Tls(tls_stream);
                        let handler = PgConnectionHandler::new_with_stream(
                            secure_conn,
                            database,
                            auth_manager,
                            None, // TLS stream starts fresh
                        );
                        return Ok(Some(
                            handler
                                .with_connection_policy(policy)
                                .with_tls_kx_group(kx_group)
                                .with_peer_address(peer_addr),
                        ));
                    }
                } else if negotiator.is_required() {
                    return Err(Error::network("SSL is required but was rejected"));
                }
            } else if negotiator.is_required() {
                return Err(Error::network("SSL is required but no SSL request was received"));
            }
        } else if is_ssl_request {
            // SSL is not configured, but client requested it - reject with 'N'
            tracing::debug!("SSL request received but SSL is not configured, sending rejection");
            stream
                .write_all(b"N")
                .await
                .map_err(|e| Error::network(format!("Failed to send SSL rejection: {}", e)))?;
            stream
                .flush()
                .await
                .map_err(|e| Error::network(format!("Failed to flush stream: {}", e)))?;

            // After rejection, client will send startup message.
            // We haven't consumed any of THAT message yet.
            // So initial_data should be None for the handler.
            let secure_conn = SecureConnection::Plain(stream);
            let handler = PgConnectionHandler::new_with_stream(secure_conn, database, auth_manager, None);
            return Ok(Some(
                handler.with_connection_policy(policy).with_peer_address(peer_addr),
            ));
        }

        // Plain connection with potentially consumed startup header
        let mut initial_data = Vec::with_capacity(8);
        initial_data.extend_from_slice(&len_buf);
        initial_data.extend_from_slice(&code_buf);

        let secure_conn = SecureConnection::Plain(stream);
        let handler = PgConnectionHandler::new_with_stream(secure_conn, database, auth_manager, Some(&initial_data));
        Ok(Some(
            handler.with_connection_policy(policy).with_peer_address(peer_addr),
        ))
    }

    /// Spec R5.1: the rest of a CancelRequest whose 8-byte header has been read, its pid
    /// and key. The backend is told if they match; the peer is told nothing.
    async fn serve_cancel_request<S: tokio::io::AsyncRead + Unpin>(stream: &mut S) -> Result<()> {
        use tokio::io::AsyncReadExt;
        let mut key = [0u8; 8];
        stream
            .read_exact(&mut key)
            .await
            .map_err(|e| Error::network(format!("Failed to read cancel request: {}", e)))?;
        let (pid, secret) = key.split_at(4);
        if let (Ok(pid), Ok(secret)) = (<[u8; 4]>::try_from(pid), <[u8; 4]>::try_from(secret)) {
            crate::session::scoped::request_cancel(i32::from_be_bytes(pid), i32::from_be_bytes(secret));
        }
        Ok(())
    }

    /// A request's 8-byte header: its length and its code.
    async fn read_request_header<S: tokio::io::AsyncRead + Unpin>(stream: &mut S) -> Option<(i32, i32)> {
        use tokio::io::AsyncReadExt;
        let mut header = [0u8; 8];
        stream.read_exact(&mut header).await.ok()?;
        let (len, code) = header.split_at(4);
        let len = <[u8; 4]>::try_from(len).ok()?;
        let code = <[u8; 4]>::try_from(code).ok()?;
        Some((i32::from_be_bytes(len), i32::from_be_bytes(code)))
    }

    /// Spec R5.1: a connection past `max_connections`, served only if it is a cancel
    /// request, and closed either way.
    ///
    /// A client in `sslmode=prefer` (libpq's default, so psycopg's `cancel_safe()`) asks for
    /// TLS first, as PostgreSQL's postmaster expects. With TLS configured here the probe does
    /// the handshake and reads the cancel inside it, which also serves a client that requires
    /// TLS; without, it answers 'N', and the client sends its cancel in the clear. Either way
    /// the probe stays inside [`CANCEL_PROBE_TIMEOUT`].
    async fn serve_cancel_only(mut stream: TcpStream, ssl_negotiator: Option<Arc<SslNegotiator>>) {
        use tokio::io::AsyncWriteExt;
        let Some((mut len, mut code)) = Self::read_request_header(&mut stream).await else {
            return;
        };
        if len == 8 && code == super::ssl::GSSENC_REQUEST_CODE {
            if stream.write_all(b"N").await.is_err() || stream.flush().await.is_err() {
                return;
            }
            let Some(next) = Self::read_request_header(&mut stream).await else {
                return;
            };
            (len, code) = next;
        }
        if len == 8 && code == super::ssl::SSL_REQUEST_CODE {
            if let Some(acceptor) = ssl_negotiator.as_ref().and_then(|negotiator| negotiator.acceptor()) {
                if stream.write_all(b"S").await.is_err() || stream.flush().await.is_err() {
                    return;
                }
                let Ok(mut tls) = acceptor.accept(stream).await else {
                    return;
                };
                if Self::read_request_header(&mut tls).await == Some((16, super::ssl::CANCEL_REQUEST_CODE)) {
                    let _ = Self::serve_cancel_request(&mut tls).await;
                }
                return;
            }
            if stream.write_all(b"N").await.is_err() || stream.flush().await.is_err() {
                return;
            }
            let Some(next) = Self::read_request_header(&mut stream).await else {
                return;
            };
            (len, code) = next;
        }
        if len == 16 && code == super::ssl::CANCEL_REQUEST_CODE {
            let _ = Self::serve_cancel_request(&mut stream).await;
        }
    }

    /// Get server configuration
    pub fn config(&self) -> &PgServerConfig {
        &self.config
    }
}

/// Builder for PostgreSQL server
pub struct PgServerBuilder {
    config: PgServerConfig,
    auth_manager: Option<AuthManager>,
}

impl PgServerBuilder {
    /// Create a new server builder
    pub fn new() -> Self {
        Self {
            config: PgServerConfig::default(),
            auth_manager: None,
        }
    }

    /// Set listen address
    pub fn address(mut self, addr: SocketAddr) -> Self {
        self.config.address = addr;
        self
    }

    /// Set authentication method
    pub fn auth_method(mut self, method: AuthMethod) -> Self {
        self.config.auth_method = method;
        self
    }

    /// Set maximum connections
    pub fn max_connections(mut self, max: usize) -> Self {
        self.config.max_connections = max;
        self
    }

    /// GH#28: set the connection-lifetime policy.
    pub fn timeouts(mut self, timeouts: ConnectionTimeouts) -> Self {
        self.config.timeouts = timeouts;
        self
    }

    /// Set custom authentication manager
    pub fn auth_manager(mut self, manager: AuthManager) -> Self {
        self.auth_manager = Some(manager);
        self
    }

    /// Set SSL configuration
    pub fn ssl_config(mut self, ssl_config: SslConfig) -> Self {
        self.config.ssl_config = Some(ssl_config);
        self
    }

    /// Enable SSL with test certificates
    pub fn ssl_test(mut self) -> Self {
        self.config.ssl_config = Some(SslConfig::new(SslMode::Allow, "certs/server.crt", "certs/server.key"));
        self
    }

    /// Build the server
    pub fn build(self, database: Arc<EmbeddedDatabase>) -> Result<PgServer> {
        if let Some(auth_manager) = self.auth_manager {
            PgServer::with_auth_manager(self.config, database, auth_manager)
        } else {
            PgServer::new(self.config, database)
        }
    }
}

impl Default for PgServerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn test_config_default() {
        let config = PgServerConfig::default();
        assert_eq!(config.address.port(), 5432);
        assert_eq!(config.max_connections, 100);
    }

    #[test]
    fn test_config_builder() {
        let addr: SocketAddr = "127.0.0.1:15432".parse().unwrap();
        let config = PgServerConfig::with_address(addr)
            .with_auth_method(AuthMethod::CleartextPassword)
            .with_max_connections(50);

        assert_eq!(config.address, addr);
        assert_eq!(config.auth_method, AuthMethod::CleartextPassword);
        assert_eq!(config.max_connections, 50);
    }

    #[test]
    fn test_server_builder() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let addr: SocketAddr = "127.0.0.1:15432".parse().unwrap();

        let server = PgServerBuilder::new()
            .address(addr)
            .auth_method(AuthMethod::Trust)
            .max_connections(25)
            .build(db)
            .unwrap();

        assert_eq!(server.config().address, addr);
        assert_eq!(server.config().max_connections, 25);
    }

    #[tokio::test]
    async fn prebound_listener_cannot_bypass_trust_guard() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let server = PgServer::new(PgServerConfig::with_address("127.0.0.1:0".parse().unwrap()), db).unwrap();
        let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(1), server.serve_with_listener(listener)).await;
        assert!(result.expect("guard must fail before accepting clients").is_err());
    }

    #[test]
    fn remote_trust_requires_explicit_opt_in_for_both_constructors() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        for address in ["0.0.0.0:0", "[::]:0", "192.0.2.1:0"] {
            let config = PgServerConfig::with_address(address.parse().unwrap());
            assert!(!config.allow_insecure_trust);
            assert!(PgServer::new(config.clone(), Arc::clone(&db)).is_err());
            let misleading = config.clone().with_auth_method(AuthMethod::ScramSha256);
            assert!(PgServer::with_auth_manager(
                misleading.clone(),
                Arc::clone(&db),
                AuthManager::new(AuthMethod::Trust)
            )
            .is_err());
            assert!(PgServer::new(config.with_allow_insecure_trust(true), Arc::clone(&db)).is_ok());
            assert!(PgServer::with_auth_manager(
                misleading.with_allow_insecure_trust(true),
                Arc::clone(&db),
                AuthManager::new(AuthMethod::Trust)
            )
            .is_ok());
            // A non-trust manager must not be rejected because the config says trust.
            assert!(PgServer::with_auth_manager(
                PgServerConfig::with_address(address.parse().unwrap()),
                Arc::clone(&db),
                AuthManager::new(AuthMethod::ScramSha256)
            )
            .is_ok());
        }
        for address in ["127.0.0.1:0", "[::1]:0"] {
            assert!(PgServer::new(PgServerConfig::with_address(address.parse().unwrap()), Arc::clone(&db)).is_ok());
        }
    }

    #[test]
    fn test_ssl_config() {
        let config = PgServerConfig::default();
        assert!(config.ssl_config.is_none());

        let ssl_config = SslConfig::new(SslMode::Require, "cert.pem", "key.pem");
        let config_with_ssl = PgServerConfig::default().with_ssl(ssl_config);
        assert!(config_with_ssl.ssl_config.is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pg_io_shards_retire_idle_nonzero_slots_and_respawn() {
        use std::sync::atomic::Ordering;

        let shards = PgIoShards::with_shard_count_and_idle_secs(4, false, 0);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let mut clients = Vec::new();
        let mut tickets = Vec::new();
        for _ in 0..4 {
            let client = TcpStream::connect(addr).await.unwrap();
            let (server_stream, _) = listener.accept().await.unwrap();
            let (_h, ticket) = shards.pick_handle(&server_stream).expect("shard handle");
            clients.push(client);
            tickets.push(ticket);
            drop(server_stream);
        }
        assert!(shards.slots.get(1).is_some_and(|s| s.has_rt.load(Ordering::Acquire)));
        assert!(shards.slots.get(2).is_some_and(|s| s.has_rt.load(Ordering::Acquire)));

        tickets.clear();
        clients.clear();
        assert_eq!(shards.total_live.load(Ordering::Acquire), 0);

        let probe_client = TcpStream::connect(addr).await.unwrap();
        let (probe_server, _) = listener.accept().await.unwrap();
        let (_h0, keep_ticket) = shards.pick_handle(&probe_server).expect("keep handle");
        let retired = shards
            .slots
            .iter()
            .enumerate()
            .filter(|(idx, s)| *idx > 0 && !s.has_rt.load(Ordering::Acquire))
            .count();
        assert!(retired >= 2, "expected non-zero idle shards to retire, got {retired}");

        drop(keep_ticket);
        drop(probe_server);
        drop(probe_client);

        for _ in 0..4 {
            let c = TcpStream::connect(addr).await.unwrap();
            let (s, _) = listener.accept().await.unwrap();
            let (_h, t) = shards.pick_handle(&s).expect("respawned shard handle");
            clients.push(c);
            tickets.push(t);
            drop(s);
        }
        assert!(shards.slots.get(1).is_some_and(|s| s.has_rt.load(Ordering::Acquire)));
        assert!(shards.slots.get(2).is_some_and(|s| s.has_rt.load(Ordering::Acquire)));
        tickets.clear();
        clients.clear();
    }

    /// Every session of a shard but one waits for that one: it must still be served.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shard_serves_the_session_all_its_others_wait_for() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        const SESSIONS: usize = 48;
        let config = PgServerConfig::with_address("127.0.0.1:0".parse().unwrap()).with_max_connections(SESSIONS);
        let server = PgServer::new(config, Arc::new(EmbeddedDatabase::new_in_memory().unwrap())).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let Some((shard, _ticket)) = server.io_shards.pick_handle(&stream) else {
            return; // The environment switches the shards off.
        };

        let waiting = Arc::new(AtomicUsize::new(0));
        let released = Arc::new(AtomicBool::new(false));
        let mut waiters = Vec::new();
        for _ in 1..SESSIONS {
            let (waiting, released) = (Arc::clone(&waiting), Arc::clone(&released));
            waiters.push(shard.spawn(async move {
                crate::runtime_offload::off_worker(|| {
                    waiting.fetch_add(1, Ordering::SeqCst);
                    let deadline = Instant::now() + Duration::from_secs(20);
                    while !released.load(Ordering::SeqCst) && Instant::now() < deadline {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    released.load(Ordering::SeqCst)
                })
            }));
        }
        shard.spawn(async move {
            while waiting.load(Ordering::SeqCst) < SESSIONS - 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            released.store(true, Ordering::SeqCst);
        });
        for waiter in waiters {
            assert!(
                waiter.await.unwrap(),
                "a waiting session was not released: the shard had no thread left for the one it waits for"
            );
        }
    }
}
